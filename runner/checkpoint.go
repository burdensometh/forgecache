package runner

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/retention"
	"forgecache/spec"
)

// ErrCheckpointMismatch marks a resume whose plan or captured inputs no
// longer match the checkpoint. Continuation is refused; -reset-checkpoint is
// the explicit way to start over under the same name.
var ErrCheckpointMismatch = errors.New("checkpoint identity mismatch")

// verifiedAction is a checkpoint completion whose manifest still resolves and
// whose key rebinds identically from the recorded dependency manifests.
type verifiedAction struct {
	record   cache.CheckpointAction
	manifest outputs.Manifest
	bindings []spec.Dependency
}

type checkpointState struct {
	store     *cache.Store
	name      string
	plan      contract.Digest
	toolchain string
	record    cache.Checkpoint
	trees     map[string]contract.Digest
	verified  map[string]verifiedAction
	byID      map[string]*cache.CheckpointAction
}

// beginCheckpoint loads or creates the named checkpoint after input snapshots
// have been captured. On resume it refuses to continue when either the plan
// identity or any captured input tree differs from the recorded run.
func (e Engine) beginCheckpoint(ctx context.Context, req Request, graph spec.Graph, snapshots map[string]snapshot, guard *retention.Guard) (*checkpointState, bool, error) {
	planID, err := req.Plan.Identity()
	if err != nil {
		return nil, false, err
	}
	trees := make(map[string]contract.Digest, len(snapshots))
	for input, item := range snapshots {
		if item.err != nil {
			return nil, false, fmt.Errorf("capture checkpoint input %q: %w", input, item.err)
		}
		trees[input] = item.ref.Digest
	}
	state := &checkpointState{
		store: e.Store, name: req.Checkpoint, plan: planID, toolchain: req.Plan.Toolchain,
		trees: trees, verified: make(map[string]verifiedAction),
	}
	resumed := false
	err = e.Store.Update(ctx, func(tx *cache.Tx) error {
		existing, readErr := tx.ReadCheckpoint(req.Checkpoint)
		switch {
		case errors.Is(readErr, fs.ErrNotExist), req.Reset && readErr == nil:
			created := newCheckpoint(req.Checkpoint, planID, graph, trees, e.now().UnixNano())
			if readErr == nil {
				if err := tx.DeleteCheckpoint(req.Checkpoint); err != nil {
					return err
				}
			}
			if err := tx.CreateCheckpoint(created); err != nil {
				return err
			}
			state.record = created
			state.index()
			return nil
		case readErr != nil:
			return readErr
		default:
			if existing.Plan != planID {
				return fmt.Errorf("%w: checkpoint %q belongs to plan %s, not %s; use -reset-checkpoint to discard it",
					ErrCheckpointMismatch, req.Checkpoint, existing.Plan, planID)
			}
			if err := checkInputIdentity(existing, trees); err != nil {
				return fmt.Errorf("%w: checkpoint %q: %v", ErrCheckpointMismatch, req.Checkpoint, err)
			}
			if err := checkActionIdentity(existing, graph, trees); err != nil {
				return fmt.Errorf("%w: checkpoint %q: %v", ErrCheckpointMismatch, req.Checkpoint, err)
			}
			state.record = existing
			state.index()
			resumed = true
			return state.verify(tx, graph, guard)
		}
	})
	if err != nil {
		return nil, false, err
	}
	return state, resumed, nil
}

func newCheckpoint(name string, plan contract.Digest, graph spec.Graph, trees map[string]contract.Digest, created int64) cache.Checkpoint {
	checkpoint := cache.Checkpoint{
		Version: contract.Version, Name: name, Plan: plan, CreatedNS: created,
		Trees:   make([]cache.CheckpointTree, 0, len(trees)),
		Actions: make([]cache.CheckpointAction, 0, len(graph.Order)),
	}
	for input, tree := range trees {
		checkpoint.Trees = append(checkpoint.Trees, cache.CheckpointTree{Input: input, Tree: tree})
	}
	sort.Slice(checkpoint.Trees, func(i, j int) bool { return checkpoint.Trees[i].Input < checkpoint.Trees[j].Input })
	for _, id := range graph.Order {
		action := graph.Actions[id]
		checkpoint.Actions = append(checkpoint.Actions, cache.CheckpointAction{
			ID: id, Input: action.Input, Tree: trees[action.Input], Status: cache.CheckpointPending,
		})
	}
	sort.Slice(checkpoint.Actions, func(i, j int) bool { return checkpoint.Actions[i].ID < checkpoint.Actions[j].ID })
	return checkpoint
}

func (s *checkpointState) index() {
	s.byID = make(map[string]*cache.CheckpointAction, len(s.record.Actions))
	for i := range s.record.Actions {
		s.byID[s.record.Actions[i].ID] = &s.record.Actions[i]
	}
}

func checkInputIdentity(checkpoint cache.Checkpoint, trees map[string]contract.Digest) error {
	recorded := make(map[string]contract.Digest, len(checkpoint.Trees))
	for _, tree := range checkpoint.Trees {
		recorded[tree.Input] = tree.Tree
	}
	if len(recorded) != len(trees) {
		return fmt.Errorf("the plan now selects %d input trees, not %d", len(trees), len(recorded))
	}
	for input, tree := range trees {
		previous, known := recorded[input]
		if !known {
			return fmt.Errorf("input %q was not part of the recorded run", input)
		}
		if previous != tree {
			return fmt.Errorf("input %q changed from %s to %s", input, previous, tree)
		}
	}
	return nil
}

func checkActionIdentity(checkpoint cache.Checkpoint, graph spec.Graph, trees map[string]contract.Digest) error {
	recorded := make(map[string]cache.CheckpointAction, len(checkpoint.Actions))
	for _, action := range checkpoint.Actions {
		recorded[action.ID] = action
	}
	if len(recorded) != len(graph.Order) {
		return fmt.Errorf("the plan now has %d actions, not %d", len(graph.Order), len(recorded))
	}
	for _, id := range graph.Order {
		action := graph.Actions[id]
		previous, known := recorded[id]
		if !known {
			return fmt.Errorf("action %q was not part of the recorded run", id)
		}
		if previous.Input != action.Input {
			return fmt.Errorf("action %q now reads input %q, not %q", id, action.Input, previous.Input)
		}
		if previous.Tree != trees[action.Input] {
			return fmt.Errorf("action %q recorded a different input tree", id)
		}
	}
	return nil
}

// verify resolves each completed action's manifest and rebinds its key from
// the checkpoint's own dependency manifests. Roots are attached to the live
// execution lease so collection cannot reclaim them mid-run.
func (s *checkpointState) verify(tx *cache.Tx, graph spec.Graph, guard *retention.Guard) error {
	for i := range s.record.Actions {
		action := s.record.Actions[i]
		if !cache.CheckpointSuccess(action.Status) {
			continue
		}
		specAction, known := graph.Actions[action.ID]
		if !known {
			continue
		}
		bindings, complete := s.bindings(specAction)
		if !complete {
			continue
		}
		bound, err := spec.Bind(specAction, s.toolchain, s.trees[specAction.Input], bindings)
		if err != nil {
			continue
		}
		key, err := bound.Key()
		if err != nil || key != action.Key {
			continue
		}
		manifest, err := tx.LoadManifest(action.Manifest)
		if err == nil && !manifest.Matches(specAction.Outputs) {
			err = contract.Corrupt("checkpoint manifest does not match action outputs")
		}
		if err == nil {
			err = tx.CheckRoot(cache.Ref{Kind: cache.Manifest, Digest: action.Manifest}, true)
		}
		if err != nil {
			if cache.Repairable(err) {
				continue
			}
			return err
		}
		root := cache.Ref{Kind: cache.Manifest, Digest: action.Manifest}
		if err := guard.Keep(tx, root); err != nil {
			return err
		}
		s.verified[action.ID] = verifiedAction{record: action, manifest: manifest, bindings: bindings}
	}
	return nil
}

// bindings reconstructs a completed action's dependency manifests from the
// checkpoint. It reports false when a dependency is not itself complete.
func (s *checkpointState) bindings(action spec.ActionSpec) ([]spec.Dependency, bool) {
	result := make([]spec.Dependency, 0, len(action.DependsOn))
	for _, name := range action.DependsOn {
		record, known := s.byID[name]
		if !known || !cache.CheckpointSuccess(record.Status) {
			return nil, false
		}
		result = append(result, spec.Dependency{ID: name, Manifest: record.Manifest})
	}
	return result, true
}

// reuseFor returns a completed artifact without launching a process when the
// recorded manifest still verifies and every dependency observed in this run
// matches the manifest its key was bound to.
func (s *checkpointState) reuseFor(action spec.ActionSpec, done map[string]outcome) (outcome, bool) {
	verified, ok := s.verified[action.ID]
	if !ok {
		return outcome{}, false
	}
	for _, binding := range verified.bindings {
		result, finished := done[binding.ID]
		if finished && succeeded(result.receipt.Status) {
			if result.artifact.digest != binding.Manifest {
				return outcome{}, false
			}
			continue
		}
		record, known := s.byID[binding.ID]
		if !known || !cache.CheckpointSuccess(record.Status) || record.Manifest != binding.Manifest {
			return outcome{}, false
		}
	}
	return outcome{
		receipt: ActionReceipt{
			ID: action.ID, Status: StatusHit, Lookup: "checkpoint", Reused: true,
			Key: verified.record.Key, Tree: s.trees[action.Input], Manifest: verified.record.Manifest,
		},
		artifact: artifact{digest: verified.record.Manifest, manifest: verified.manifest},
	}, true
}

// record commits one action's terminal progress. Reused completions keep their
// original status so repeated resumes leave the same bytes on disk.
func (s *checkpointState) advance(ctx context.Context, result outcome) error {
	entry, known := s.byID[result.receipt.ID]
	if !known {
		return nil
	}
	if result.receipt.Reused && cache.CheckpointSuccess(entry.Status) {
		return nil
	}
	entry.Status = checkpointStatus(result)
	entry.Key = result.receipt.Key
	entry.Manifest = result.receipt.Manifest
	entry.BlockedBy = append([]string{}, result.receipt.BlockedBy...)
	return s.persist(ctx, false)
}

func checkpointStatus(result outcome) string {
	switch result.receipt.Status {
	case StatusExecuted:
		return cache.CheckpointExecuted
	case StatusHit:
		return cache.CheckpointHit
	case StatusBlocked:
		return cache.CheckpointBlocked
	case StatusCanceled:
		return cache.CheckpointCanceled
	default:
		return cache.CheckpointFailed
	}
}

func (s *checkpointState) persist(ctx context.Context, complete bool) error {
	s.record.Complete = complete
	if err := s.record.Validate(); err != nil {
		return err
	}
	return s.store.Update(ctx, func(tx *cache.Tx) error {
		return tx.PutCheckpoint(s.record)
	})
}

// finish marks the plan complete once every action has a durable success.
func (s *checkpointState) finish(ctx context.Context, complete bool) error {
	if s.record.Complete == complete {
		return nil
	}
	return s.persist(ctx, complete)
}
