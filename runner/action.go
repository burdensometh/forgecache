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
	bindings := make([]spec.Dependency, 0, len(dependencies))
	for name, dep := range dependencies {
		bindings = append(bindings, spec.Dependency{ID: name, Manifest: dep.digest})
	}
	bound, err := spec.Bind(action, toolchain, input.ref.Digest, bindings)
	var keyV1 spec.ActionKey
	if err == nil {
		keyV1, err = bound.KeyV1()
	}
	if err == nil {
		r.Key, err = bound.KeyV2()
	}
	if err != nil {
		r.Stage, r.Error = "bind", err.Error()
		return result
	}
	err = e.Store.WithAction(ctx, r.Key, func() error {
		record, manifest, err := e.lookup(ctx, r, keyV1, guard)
		if err != nil {
			return stageError{"lookup", err}
		}
		if r.Lookup == "hit" || r.Lookup == "adopted" {
			r.Manifest = record.Manifest
			r.Stdout, r.Stderr = &record.Stdout, &record.Stderr
			result.artifact = artifact{digest: record.Manifest, manifest: manifest}
			r.Status = StatusHit
			return nil
		}
		value, err := e.execute(ctx, r, bound, input, dependencies, guard)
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

// lookup resolves the action's v2 key against the v2 index. When the v2
// index has no usable record, the equivalent v1 record is deeply validated
// and, if sound, adopted: its v2 equivalent is published and the result is
// served as a hit. A damaged record in either generation is never upgraded
// into a hit; it marks the lookup invalid and the action re-executes.
func (e Engine) lookup(ctx context.Context, receipt *ActionReceipt, keyV1 spec.ActionKey, guard *retention.Guard) (cache.CacheRecord, outputs.Manifest, error) {
	var record cache.CacheRecord
	var manifest outputs.Manifest
	keyV2 := receipt.Key
	receipt.Lookup = "miss"
	adopt := false
	var invalid error
	err := e.Store.View(ctx, func(tx *cache.Tx) error {
		v2, err := probeIndex(tx, tx.LoadActionV2, keyV2)
		if err != nil {
			return err
		}
		if v2.usable {
			record, manifest = v2.record, v2.manifest
			receipt.Lookup = "hit"
			return nil
		}
		v1, err := probeIndex(tx, tx.LoadAction, keyV1)
		if err != nil {
			return err
		}
		if v1.usable {
			record, manifest, adopt = v1.record, v1.manifest, true
			receipt.Lookup = "adopted"
			return nil
		}
		for _, probe := range []indexProbe{v2, v1} {
			if probe.found {
				invalid = probe.err
				break
			}
		}
		return nil
	})
	if err != nil {
		return record, manifest, err
	}
	if receipt.Lookup == "miss" {
		if invalid != nil {
			receipt.Lookup, receipt.LookupDetail = "invalid", invalid.Error()
		}
		return record, manifest, nil
	}
	// Collection can acquire the write lock between verification and lease
	// binding. Recheck the index and closure while attaching the live root.
	err = e.Store.Update(ctx, func(tx *cache.Tx) error {
		if adopt {
			return e.attachAdoption(tx, keyV1, &record, &manifest, guard)
		}
		current, err := tx.LoadActionV2(keyV2)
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

// indexProbe is the outcome of probing one index generation for an action.
type indexProbe struct {
	record   cache.CacheRecord
	manifest outputs.Manifest
	found    bool  // a record exists at the key
	usable   bool  // the record and its result closure validate
	err      error // why the found record is unusable
}

// probeIndex loads one index record and deeply verifies its result closure.
func probeIndex(tx *cache.Tx, load func(spec.ActionKey) (cache.CacheRecord, error), key spec.ActionKey) (indexProbe, error) {
	record, err := load(key)
	if errors.Is(err, fs.ErrNotExist) {
		return indexProbe{}, nil
	}
	if err == nil {
		var manifest outputs.Manifest
		if manifest, err = tx.CheckResult(record, true); err == nil {
			return indexProbe{record: record, manifest: manifest, found: true, usable: true}, nil
		}
	}
	if cache.Repairable(err) {
		return indexProbe{found: true, err: err}, nil
	}
	return indexProbe{}, err
}

// attachAdoption publishes the v2 equivalent of the validated v1 record and
// binds the run lease, unless a valid v2 record appeared concurrently. The
// v1 record is rechecked so a record collected or replaced between the probe
// and this transaction is never upgraded.
func (e Engine) attachAdoption(tx *cache.Tx, keyV1 spec.ActionKey, record *cache.CacheRecord, manifest *outputs.Manifest, guard *retention.Guard) error {
	current, err := tx.LoadAction(keyV1)
	if err != nil {
		return err
	}
	if current.Manifest != record.Manifest || current.CreatedNS != record.CreatedNS {
		return contract.Corrupt("v1 record %s changed while adopting", keyV1)
	}
	upgraded, err := current.Upgrade()
	if err != nil {
		return err
	}
	if existing, err := tx.LoadActionV2(upgraded.Key); err == nil {
		result, err := tx.CheckResult(existing, false)
		if err != nil {
			return err
		}
		if err := guard.Keep(tx, existing.Roots()...); err != nil {
			return err
		}
		*record, *manifest = existing, result
		return nil
	} else if !cache.Repairable(err) {
		return err
	}
	if err := tx.PublishV2(upgraded); err != nil {
		return err
	}
	return guard.Keep(tx, upgraded.Roots()...)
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
			Version: cache.IndexV2, Key: receipt.Key, Action: bound, Manifest: ref.Digest,
			CreatedNS: e.now().UnixNano(), Stdout: process.Stdout, Stderr: process.Stderr,
		}
		if err := e.at(ctx, IndexPublish, receipt.ID, receipt.Key); err != nil {
			return stageError{string(IndexPublish), err}
		}
		if err := guard.Keep(tx, ref); err != nil {
			return stageError{string(IndexPublish), err}
		}
		if err := tx.PublishV2(record); err != nil {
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
