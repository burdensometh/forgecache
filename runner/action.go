package runner

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/retention"
	"forgecache/spec"
)

func (e Engine) action(ctx context.Context, action spec.ActionSpec, toolchain string, input snapshot, dependencies map[string]artifact, guard *retention.Guard) (result outcome) {
	result.receipt = ActionReceipt{ID: action.ID, Status: StatusFailed}
	r := &result.receipt
	if input.err != nil {
		r.Stage, r.Error = "snapshot", input.err.Error()
		return result
	}
	r.Tree = input.ref.Digest
	// Each direct dependency is projected onto the consumer's selection before
	// binding. The projection digest, not the producer's whole result, enters
	// the action key, so an unselected producer change keeps the key stable.
	// A missing declared path fails here, before any process starts.
	staged := make(map[string]artifact, len(dependencies))
	projected := make(map[string]artifact)
	bindings := make([]spec.Dependency, 0, len(dependencies))
	for name, dep := range dependencies {
		selection := action.Selects[name]
		if len(selection) == 0 {
			staged[name] = dep
			bindings = append(bindings, spec.Dependency{ID: name, Manifest: dep.digest})
			continue
		}
		manifest, err := outputs.Project(dep.manifest, selection)
		if err != nil {
			r.Stage, r.Error = "bind", err.Error()
			return result
		}
		digest, err := manifest.Digest()
		if err != nil {
			r.Stage, r.Error = "bind", err.Error()
			return result
		}
		value := artifact{digest: digest, manifest: manifest}
		staged[name] = value
		projected[name] = value
		bindings = append(bindings, spec.Dependency{ID: name, Manifest: digest})
	}
	bound, err := spec.Bind(action, toolchain, input.ref.Digest, bindings)
	if err == nil {
		r.Key, err = bound.Key()
	}
	if err != nil {
		r.Stage, r.Error = "bind", err.Error()
		return result
	}
	// A narrowed dependency binds to a derived manifest. It must be stored and
	// held by this run's lease before lookup validates the dependency closure,
	// because no producer record references the derived subset.
	if err := e.retainProjections(ctx, projected, guard); err != nil {
		r.Stage, r.Error = "bind", err.Error()
		return result
	}
	err = e.Store.WithAction(ctx, r.Key, func() error {
		record, manifest, err := e.lookup(ctx, r, guard)
		if err != nil {
			return stageError{"lookup", err}
		}
		if r.Lookup == "hit" {
			r.Manifest = record.Manifest
			r.Stdout, r.Stderr = &record.Stdout, &record.Stderr
			result.artifact = artifact{digest: record.Manifest, manifest: manifest}
			r.Status = StatusHit
			return nil
		}
		value, err := e.execute(ctx, r, bound, input, staged, guard)
		if err != nil {
			return err
		}
		r.Manifest = value.digest
		result.artifact = value
		r.Status = StatusExecuted
		return nil
	})
	if err != nil {
		name := "action-lock"
		var step stageError
		if errors.As(err, &step) {
			name = step.name
		}
		r.Stage, r.Error = name, err.Error()
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
			r.Status = StatusCanceled
		}
	}
	return result
}

// retainProjections persists derived selection manifests and holds them with
// the run lease while the consumer checks out and delivers its results. When
// no dependency is narrowed the map is empty: the producer result is already a
// stored, leased manifest.
func (e Engine) retainProjections(ctx context.Context, projected map[string]artifact, guard *retention.Guard) error {
	if len(projected) == 0 {
		return nil
	}
	return e.Store.Update(ctx, func(tx *cache.Tx) error {
		for _, item := range projected {
			ref, err := tx.PutManifest(item.manifest)
			if err != nil {
				return fmt.Errorf("retain selection manifest: %w", err)
			}
			if ref.Digest != item.digest {
				return contract.Corrupt("selection manifest digest changed while storing")
			}
			if err := guard.Keep(tx, ref); err != nil {
				return err
			}
		}
		return nil
	})
}

func (e Engine) lookup(ctx context.Context, receipt *ActionReceipt, guard *retention.Guard) (cache.CacheRecord, outputs.Manifest, error) {
	var record cache.CacheRecord
	var manifest outputs.Manifest
	key := receipt.Key
	receipt.Lookup = "miss"
	err := e.Store.View(ctx, func(tx *cache.Tx) error {
		candidate, err := tx.LoadAction(key)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err == nil {
			manifest, err = tx.CheckResult(candidate, true)
		}
		if cache.Repairable(err) {
			receipt.Lookup, receipt.LookupDetail = "invalid", err.Error()
			return nil
		}
		if err != nil {
			return err
		}
		record = candidate
		receipt.Lookup = "hit"
		return nil
	})
	if err != nil || receipt.Lookup != "hit" {
		return record, manifest, err
	}
	// Collection can acquire the write lock between verification and lease
	// binding. Recheck the index and closure while attaching the live root.
	err = e.Store.Update(ctx, func(tx *cache.Tx) error {
		current, err := tx.LoadAction(key)
		if err != nil {
			return err
		}
		if current.Manifest != record.Manifest || current.CreatedNS != record.CreatedNS {
			return contract.Corrupt("action changed while attaching cache hit")
		}
		if _, err := tx.CheckResult(current, false); err != nil {
			return err
		}
		return guard.Keep(tx, current.Roots()...)
	})
	if cache.Repairable(err) {
		receipt.Lookup, receipt.LookupDetail = "invalid", err.Error()
		return record, manifest, nil
	}
	if err != nil {
		receipt.Lookup, receipt.LookupDetail = "failed", err.Error()
	}
	return record, manifest, err
}

func (e Engine) execute(ctx context.Context, receipt *ActionReceipt, bound spec.BoundAction, input snapshot, dependencies map[string]artifact, guard *retention.Guard) (value artifact, runErr error) {
	sandbox, err := openSandbox(e.Scratch)
	if err != nil {
		return artifact{}, stageError{"sandbox", err}
	}
	defer func() {
		if sandbox != nil {
			if err := sandbox.close(); err != nil {
				runErr = errors.Join(runErr, stageError{"sandbox-cleanup", err})
			}
		}
	}()
	if err := sandbox.prepare(ctx, bound, input.tree, dependencies, e.Store); err != nil {
		return artifact{}, stageError{string(TreeCheckout), err}
	}
	if err := e.at(ctx, TreeCheckout, receipt.ID, receipt.Key); err != nil {
		return artifact{}, stageError{string(TreeCheckout), err}
	}
	executor := e.Process
	if executor == nil {
		executor = LinuxProcess{}
	}
	actionCtx, cancel := context.WithTimeout(ctx, bound.Timeout())
	command := sandbox.command(bound)
	process := executor.Run(actionCtx, command)
	actionErr := actionCtx.Err()
	cancel()
	receipt.Process = &process
	if err := e.at(ctx, ProcessExit, receipt.ID, receipt.Key); err != nil {
		return artifact{}, stageError{string(ProcessExit), err}
	}
	if actionErr != nil {
		return artifact{}, stageError{string(ProcessExit), actionErr}
	}
	if !process.Successful() {
		return artifact{}, stageError{string(ProcessExit), fmt.Errorf("%s", process.Error())}
	}

	err = e.Store.Update(ctx, func(tx *cache.Tx) error {
		manifest, err := outputs.Collect(ctx, sandbox.root, bound.Outputs, tx)
		if err != nil {
			return stageError{string(OutputStored), err}
		}
		ref, err := tx.PutManifest(manifest)
		if err != nil {
			return stageError{string(OutputStored), err}
		}
		if err := e.at(ctx, OutputStored, receipt.ID, receipt.Key); err != nil {
			return stageError{string(OutputStored), err}
		}
		err = sandbox.close()
		sandbox = nil
		if err != nil {
			return stageError{"sandbox-cleanup", err}
		}
		record := cache.CacheRecord{
			Version: contract.Version, Key: receipt.Key, Action: bound, Manifest: ref.Digest,
			CreatedNS: e.now().UnixNano(), Stdout: process.Stdout, Stderr: process.Stderr,
		}
		if err := e.at(ctx, IndexPublish, receipt.ID, receipt.Key); err != nil {
			return stageError{string(IndexPublish), err}
		}
		if err := guard.Keep(tx, ref); err != nil {
			return stageError{string(IndexPublish), err}
		}
		if err := tx.Publish(record); err != nil {
			return stageError{string(IndexPublish), err}
		}
		value = artifact{digest: ref.Digest, manifest: manifest}
		return nil
	})
	if err != nil {
		var step stageError
		if errors.As(err, &step) {
			return artifact{}, err
		}
		return artifact{}, stageError{string(OutputStored), err}
	}
	return value, nil
}
