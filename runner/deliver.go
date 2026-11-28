package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/retention"
	"forgecache/spec"
)

// digestSink hashes captured input bytes in memory. It satisfies
// contract.BlobWriter so inputs.Capture can canonicalize a source tree
// without persisting a single byte into the content store.
type digestSink struct {
	limit int64
}

func (s digestSink) PutBlob(reader io.Reader) (contract.Digest, int64, error) {
	hasher := sha256.New()
	size, err := io.Copy(hasher, io.LimitReader(reader, s.limit+1))
	if err != nil {
		return "", 0, err
	}
	if size > s.limit {
		return "", 0, contract.ErrLimit
	}
	return contract.Digest(hex.EncodeToString(hasher.Sum(nil))), size, nil
}

type readInput struct {
	tree   inputs.Tree
	digest spec.TreeDigest
	err    error
}

type verified struct {
	receipt  ActionReceipt
	manifest outputs.Manifest
}

// Deliver resolves every action against already approved cache records and,
// when the whole DAG verifies, materializes the complete outputs without a
// single subprocess. A missing or corrupt record makes that action
// unavailable; its successors are reported blocked and no destination is
// published. Action and content indexes are never mutated.
func (e Engine) Deliver(ctx context.Context, req Request) (receipt Receipt, runErr error) {
	receipt = Receipt{Version: contract.Version, Status: StatusFailed, Actions: []ActionReceipt{}}
	defer func() {
		if runErr != nil {
			receipt.Error = runErr.Error()
		}
	}()
	if e.Store == nil {
		return receipt, fmt.Errorf("cache store is required")
	}
	graph, err := req.Plan.Graph()
	if err != nil {
		return receipt, err
	}
	if req.Jobs < 1 || req.Jobs > 128 {
		return receipt, fmt.Errorf("jobs must be between 1 and 128")
	}
	if err := e.prepareDelivery(&req); err != nil {
		return receipt, err
	}
	source, err := os.OpenRoot(req.Source)
	if err != nil {
		return receipt, err
	}
	defer source.Close()

	// The execution lease is a retention root, not an action or content
	// index: only the run lease record and its guard file are touched. It
	// keeps every verified root live until delivery completes.
	manager := retention.Manager{Store: e.Store, Now: e.Now}
	guard, err := manager.Begin(ctx)
	if err != nil {
		return receipt, err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if err := guard.Close(cleanupCtx); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("close execution lease: %w", err))
		}
	}()

	snapshots := e.digestInputs(ctx, graph, source)
	for _, item := range snapshots {
		if item.err == nil {
			receipt.InputTrees++
		}
	}
	outcomes := e.verifyGraph(ctx, graph, req.Plan.Toolchain, snapshots, guard)

	unavailable := 0
	for _, id := range graph.Order {
		result := outcomes[id]
		receipt.Actions = append(receipt.Actions, result.receipt)
		if result.receipt.Status == StatusHit {
			receipt.CacheHits++
		}
		if !succeeded(result.receipt.Status) {
			unavailable++
		}
	}
	if err := ctx.Err(); err != nil {
		receipt.Status = StatusCanceled
		return receipt, err
	}
	if unavailable > 0 {
		return receipt, fmt.Errorf("%d of %d actions cannot be reused from the cache", unavailable, len(graph.Order))
	}
	if req.Destination != "" {
		err := contract.PublishDir(req.Destination, func(stage string) error {
			for _, id := range graph.Order {
				target := filepath.Join(stage, id)
				if err := os.Mkdir(target, 0755); err != nil {
					return err
				}
				if err := outputs.Materialize(ctx, outcomes[id].manifest, target, e.Store.Reader(ctx)); err != nil {
					return fmt.Errorf("deliver action %s: %w", id, err)
				}
			}
			return ctx.Err()
		})
		if err != nil {
			return receipt, fmt.Errorf("publish delivery: %w", err)
		}
		receipt.Published = true
	}
	receipt.Status = "success"
	return receipt, nil
}

// prepareDelivery validates source and destination without creating scratch
// directories, since a read-only delivery never runs a workspace.
func (e Engine) prepareDelivery(req *Request) error {
	var err error
	req.Source, err = existingDirectory(req.Source)
	if err != nil {
		return fmt.Errorf("source directory: %w", err)
	}
	store, err := existingDirectory(e.Store.Root())
	if err != nil {
		return err
	}
	if req.Destination != "" {
		destination, err := filepath.Abs(req.Destination)
		if err != nil {
			return err
		}
		parent, err := existingDirectory(filepath.Dir(destination))
		if err != nil {
			return fmt.Errorf("destination parent: %w", err)
		}
		req.Destination = filepath.Join(parent, filepath.Base(destination))
		if !contract.AbsDisjoint(req.Destination, store) {
			return fmt.Errorf("destination overlaps the store")
		}
		if _, err := os.Lstat(req.Destination); err == nil {
			return fmt.Errorf("%w: destination already exists: %s", contract.ErrConflict, req.Destination)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	for _, action := range req.Plan.Actions {
		selected := filepath.Join(req.Source, filepath.FromSlash(action.Input))
		if !contract.AbsDisjoint(selected, store) ||
			req.Destination != "" && !contract.AbsDisjoint(selected, req.Destination) {
			return fmt.Errorf("action %s input overlaps a managed directory", action.ID)
		}
	}
	return nil
}

// digestInputs canonicalizes each distinct selected input tree in memory.
// Nothing is written to the store; the source hashes alone enter action keys.
func (e Engine) digestInputs(ctx context.Context, graph spec.Graph, source *os.Root) map[string]readInput {
	result := make(map[string]readInput)
	sink := digestSink{limit: e.Store.MaxBlobBytes()}
	for _, id := range graph.Order {
		name := graph.Actions[id].Input
		if _, exists := result[name]; exists {
			continue
		}
		var item readInput
		item.tree, item.err = inputs.Capture(ctx, source, name, sink)
		if item.err == nil {
			item.digest, item.err = item.tree.Digest()
		}
		result[name] = item
	}
	return result
}

// verifyGraph walks the DAG in dependency order. An action is only resolved
// once all of its dependencies verified; otherwise it is reported blocked.
func (e Engine) verifyGraph(ctx context.Context, graph spec.Graph, toolchain string, inputs map[string]readInput, guard *retention.Guard) map[string]verified {
	done := make(map[string]verified, len(graph.Order))
	for _, id := range graph.Order {
		action := graph.Actions[id]
		input := inputs[action.Input]
		bindings := make([]spec.Dependency, 0, len(action.DependsOn))
		var blockedBy []string
		for _, name := range action.DependsOn {
			dep := done[name]
			if !succeeded(dep.receipt.Status) {
				blockedBy = append(blockedBy, name)
				continue
			}
			bindings = append(bindings, spec.Dependency{ID: name, Manifest: dep.receipt.Manifest})
		}
		if len(blockedBy) > 0 {
			done[id] = verified{receipt: ActionReceipt{
				ID: id, Status: StatusBlocked, Stage: "schedule", BlockedBy: blockedBy,
				Error: "dependency did not complete successfully",
			}}
			continue
		}
		done[id] = e.verifyAction(ctx, action, toolchain, input, bindings, guard)
	}
	return done
}

func (e Engine) verifyAction(ctx context.Context, action spec.ActionSpec, toolchain string, input readInput, bindings []spec.Dependency, guard *retention.Guard) verified {
	receipt := ActionReceipt{ID: action.ID, Status: StatusFailed}
	if input.err != nil {
		receipt.Stage, receipt.Error = "snapshot", input.err.Error()
		return verified{receipt: receipt}
	}
	receipt.Tree = input.digest
	bound, err := spec.Bind(action, toolchain, input.digest, bindings)
	if err == nil {
		receipt.Key, err = bound.Key()
	}
	if err != nil {
		receipt.Stage, receipt.Error = "bind", err.Error()
		return verified{receipt: receipt}
	}
	record, manifest, err := e.resolveCached(ctx, receipt.Key, guard)
	if err != nil {
		receipt.Stage = "lookup"
		receipt.Error = err.Error()
		// A missing or corrupt record is a cache gap the read-only mode may
		// neither execute nor repair: report it as non-reusable rather than
		// as an operational failure of the delivery itself.
		if cache.Repairable(err) {
			receipt.Status = StatusUnavailable
		}
		return verified{receipt: receipt}
	}
	receipt.Lookup = "hit"
	receipt.Manifest = record.Manifest
	receipt.Stdout, receipt.Stderr = &record.Stdout, &record.Stderr
	receipt.Status = StatusHit
	return verified{receipt: receipt, manifest: manifest}
}

// resolveCached deep-verifies an approved action record and pins its full
// reference closure to the live run lease. Read transactions validate first;
// the exclusive recheck closes the window in which collection could reclaim
// an object between verification and lease binding. No index is modified.
func (e Engine) resolveCached(ctx context.Context, key spec.ActionKey, guard *retention.Guard) (cache.CacheRecord, outputs.Manifest, error) {
	var record cache.CacheRecord
	var manifest outputs.Manifest
	err := e.Store.View(ctx, func(tx *cache.Tx) error {
		candidate, err := tx.LoadAction(key)
		if err != nil {
			return err
		}
		manifest, err = tx.CheckResult(candidate, true)
		if err != nil {
			return err
		}
		record = candidate
		return nil
	})
	if err != nil {
		return cache.CacheRecord{}, outputs.Manifest{}, err
	}
	err = e.Store.Update(ctx, func(tx *cache.Tx) error {
		current, err := tx.LoadAction(key)
		if err != nil {
			return err
		}
		if current.Manifest != record.Manifest || current.CreatedNS != record.CreatedNS {
			return contract.Corrupt("action changed while attaching cache hit")
		}
		if _, err := tx.CheckResult(current, true); err != nil {
			return err
		}
		return guard.Keep(tx, current.Roots()...)
	})
	if err != nil {
		return cache.CacheRecord{}, outputs.Manifest{}, err
	}
	return record, manifest, nil
}
