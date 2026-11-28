// Package runner binds snapshots and plans to process execution and cache reuse.
package runner

import (
	"context"
	"errors"
	"fmt"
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

type Boundary string

const (
	TreeCheckout Boundary = "tree-checkout"
	ProcessExit  Boundary = "process-exit"
	OutputStored Boundary = "output-stored"
	IndexPublish Boundary = "index-publish"
)

type Event struct {
	Boundary Boundary
	ID       string
	Key      spec.ActionKey
}

type Engine struct {
	Store   *cache.Store
	Scratch string
	Process Process
	Now     func() time.Time
	Probe   func(context.Context, Event) error
}

type Request struct {
	Plan        spec.Plan
	Source      string
	Destination string
	Jobs        int
	// Checkpoint names a durable, cross-process progress record. When set,
	// re-running with the same name resumes the plan instead of starting over.
	// An existing checkpoint whose plan identity or captured input trees differ
	// is rejected rather than continued or overwritten.
	Checkpoint string
	// Reset discards an existing checkpoint with this name before running.
	Reset bool
}

type ActionReceipt struct {
	ID           string          `json:"id"`
	Status       string          `json:"status"`
	Lookup       string          `json:"lookup,omitempty"`
	LookupDetail string          `json:"lookup_detail,omitempty"`
	Key          spec.ActionKey  `json:"key,omitempty"`
	Tree         spec.TreeDigest `json:"tree,omitempty"`
	Manifest     contract.Digest `json:"manifest,omitempty"`
	Process      *ProcessResult  `json:"process,omitempty"`
	Stdout       *cache.Log      `json:"cached_stdout,omitempty"`
	Stderr       *cache.Log      `json:"cached_stderr,omitempty"`
	Stage        string          `json:"stage,omitempty"`
	Error        string          `json:"error,omitempty"`
	BlockedBy    []string        `json:"blocked_by,omitempty"`
	Reused       bool            `json:"reused,omitempty"`
}

const (
	StatusExecuted = "executed"
	StatusHit      = "hit"
	StatusFailed   = "failed"
	StatusBlocked  = "blocked"
	StatusCanceled = "canceled"
)

type CheckpointReceipt struct {
	Name      string          `json:"name"`
	Plan      contract.Digest `json:"plan"`
	Resumed   bool            `json:"resumed"`
	CreatedNS int64           `json:"created_ns"`
	Complete  bool            `json:"complete"`
}

type Receipt struct {
	Version    int                `json:"version"`
	Status     string             `json:"status"`
	Actions    []ActionReceipt    `json:"actions"`
	Processes  int                `json:"processes"`
	CacheHits  int                `json:"cache_hits"`
	InputTrees int                `json:"input_trees"`
	Published  bool               `json:"published"`
	Checkpoint *CheckpointReceipt `json:"checkpoint,omitempty"`
	Error      string             `json:"error,omitempty"`
}

type snapshot struct {
	tree inputs.Tree
	ref  cache.Ref
	err  error
}

func (e Engine) Run(ctx context.Context, req Request) (receipt Receipt, runErr error) {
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
	if req.Checkpoint != "" && !contract.CheckpointName(req.Checkpoint) {
		return receipt, fmt.Errorf("invalid checkpoint name %q", req.Checkpoint)
	}
	if req.Reset && req.Checkpoint == "" {
		return receipt, fmt.Errorf("reset requires a checkpoint name")
	}
	if err := e.preparePaths(&req); err != nil {
		return receipt, err
	}
	source, err := os.OpenRoot(req.Source)
	if err != nil {
		return receipt, err
	}
	defer source.Close()
	var unlock func()
	if req.Checkpoint != "" {
		unlock, err = e.Store.LockCheckpoint(ctx, req.Checkpoint)
		if err != nil {
			return receipt, err
		}
		defer unlock()
	}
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

	snapshots := e.snapshots(ctx, graph, source, guard)
	for _, item := range snapshots {
		if item.err == nil {
			receipt.InputTrees++
		}
	}
	var checkpoint *checkpointState
	if req.Checkpoint != "" {
		state, resumed, err := e.beginCheckpoint(ctx, req, graph, snapshots, guard)
		if err != nil {
			return receipt, err
		}
		checkpoint = state
		receipt.Checkpoint = &CheckpointReceipt{
			Name: req.Checkpoint, Plan: state.plan, Resumed: resumed, CreatedNS: state.record.CreatedNS,
		}
	}
	outcomes, err := e.schedule(ctx, req, graph, snapshots, checkpoint, guard)
	if err != nil {
		return receipt, fmt.Errorf("record checkpoint progress: %w", err)
	}
	failed := 0
	for _, id := range graph.Order {
		result := outcomes[id].receipt
		receipt.Actions = append(receipt.Actions, result)
		if result.Process != nil && result.Process.Started {
			receipt.Processes++
		}
		if result.Status == StatusHit {
			receipt.CacheHits++
		}
		if !succeeded(result.Status) {
			failed++
		}
	}
	if err := ctx.Err(); err != nil {
		receipt.Status = StatusCanceled
		return receipt, err
	}
	if checkpoint != nil {
		if err := checkpoint.finish(ctx, failed == 0); err != nil {
			return receipt, err
		}
		receipt.Checkpoint.Complete = failed == 0
	}
	if failed > 0 {
		return receipt, fmt.Errorf("%d of %d actions did not complete successfully", failed, len(graph.Order))
	}
	if req.Destination != "" {
		err := contract.PublishDir(req.Destination, func(stage string) error {
			for _, id := range graph.Order {
				target := filepath.Join(stage, id)
				if err := os.Mkdir(target, 0755); err != nil {
					return err
				}
				if err := outputs.Materialize(ctx, outcomes[id].artifact.manifest, target, e.Store.Reader(ctx)); err != nil {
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

func (e *Engine) preparePaths(req *Request) error {
	if e.Scratch == "" {
		return fmt.Errorf("scratch directory is required")
	}
	var err error
	req.Source, err = existingDirectory(req.Source)
	if err != nil {
		return fmt.Errorf("source directory: %w", err)
	}
	e.Scratch, err = canonicalFutureDir(e.Scratch)
	if err != nil {
		return fmt.Errorf("scratch: %w", err)
	}
	store, err := existingDirectory(e.Store.Root())
	if err != nil {
		return err
	}
	if !contract.AbsDisjoint(store, e.Scratch) {
		return fmt.Errorf("store and scratch must be disjoint")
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
		if !contract.AbsDisjoint(req.Destination, store) || !contract.AbsDisjoint(req.Destination, e.Scratch) {
			return fmt.Errorf("destination overlaps store or scratch")
		}
		if _, err := os.Lstat(req.Destination); err == nil {
			return fmt.Errorf("%w: destination already exists: %s", contract.ErrConflict, req.Destination)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	for _, action := range req.Plan.Actions {
		selected := filepath.Join(req.Source, filepath.FromSlash(action.Input))
		if !contract.AbsDisjoint(selected, store) || !contract.AbsDisjoint(selected, e.Scratch) ||
			req.Destination != "" && !contract.AbsDisjoint(selected, req.Destination) {
			return fmt.Errorf("action %s input overlaps a managed directory", action.ID)
		}
	}
	return contract.EnsureDir(e.Scratch, 0700)
}

func existingDirectory(name string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("directory is required")
	}
	name, err := filepath.Abs(name)
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(name)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("not a directory: %s", real)
	}
	return real, nil
}

func canonicalFutureDir(name string) (string, error) {
	name, err := filepath.Abs(name)
	if err != nil {
		return "", err
	}
	var missing []string
	for {
		if _, err := os.Lstat(name); err == nil {
			parent, err := existingDirectory(name)
			if err != nil {
				return "", err
			}
			for i := len(missing) - 1; i >= 0; i-- {
				parent = filepath.Join(parent, missing[i])
			}
			return parent, nil
		} else if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		missing = append(missing, filepath.Base(name))
		name = filepath.Dir(name)
	}
}

func (e Engine) snapshots(ctx context.Context, graph spec.Graph, source *os.Root, guard *retention.Guard) map[string]snapshot {
	result := make(map[string]snapshot)
	for _, id := range graph.Order {
		name := graph.Actions[id].Input
		if _, exists := result[name]; exists {
			continue
		}
		var item snapshot
		item.err = e.Store.Update(ctx, func(tx *cache.Tx) error {
			var err error
			item.tree, err = inputs.Capture(ctx, source, name, tx)
			if err != nil {
				return err
			}
			item.ref, err = tx.PutTree(item.tree)
			if err != nil {
				return err
			}
			return guard.Keep(tx, item.ref)
		})
		result[name] = item
	}
	return result
}

func (e Engine) now() time.Time {
	if e.Now == nil {
		return time.Now()
	}
	return e.Now()
}

func (e Engine) at(ctx context.Context, boundary Boundary, id string, key spec.ActionKey) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.Probe != nil {
		if err := e.Probe(ctx, Event{Boundary: boundary, ID: id, Key: key}); err != nil {
			return err
		}
	}
	return ctx.Err()
}
