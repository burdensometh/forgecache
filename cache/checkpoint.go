package cache

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sort"

	"forgecache/internal/contract"
)

// Plan checkpoints record the plan and captured input identity under which a
// run started, plus one durable progress entry per action. They are written
// with the same atomic replace as every other v1 record, so a crash leaves the
// last committed progress and a repeated resume observes the same entries.
const (
	CheckpointPending  = "pending"
	CheckpointHit      = "hit"
	CheckpointExecuted = "executed"
	CheckpointFailed   = "failed"
	CheckpointBlocked  = "blocked"
	CheckpointCanceled = "canceled"
)

func CheckpointSuccess(status string) bool {
	return status == CheckpointHit || status == CheckpointExecuted
}

type CheckpointTree struct {
	Input string          `json:"input"`
	Tree  contract.Digest `json:"tree"`
}

type CheckpointAction struct {
	ID        string          `json:"id"`
	Input     string          `json:"input"`
	Tree      contract.Digest `json:"tree"`
	Key       contract.Digest `json:"key,omitempty"`
	Manifest  contract.Digest `json:"manifest,omitempty"`
	Status    string          `json:"status"`
	BlockedBy []string        `json:"blocked_by,omitempty"`
}

// Checkpoint is a named, resumable plan record. Actions are ordered by id and
// trees by input so repeated progress writes are byte-identical.
type Checkpoint struct {
	Version   int                `json:"version"`
	Name      string             `json:"name"`
	Plan      contract.Digest    `json:"plan"`
	Trees     []CheckpointTree   `json:"trees"`
	Actions   []CheckpointAction `json:"actions"`
	CreatedNS int64              `json:"created_ns"`
	Complete  bool               `json:"complete"`
}

func (c Checkpoint) Validate() error {
	if c.Version != contract.Version || !contract.CheckpointName(c.Name) ||
		!c.Plan.Valid() || c.Trees == nil || len(c.Trees) == 0 ||
		c.Actions == nil || len(c.Actions) == 0 || c.CreatedNS <= 0 {
		return fmt.Errorf("invalid v1 checkpoint")
	}
	trees := make(map[string]contract.Digest, len(c.Trees))
	for i, tree := range c.Trees {
		if tree.Input != "." {
			if err := contract.Relative(tree.Input); err != nil {
				return fmt.Errorf("checkpoint input: %w", err)
			}
		}
		if !tree.Tree.Valid() {
			return fmt.Errorf("checkpoint tree for %q is not a digest", tree.Input)
		}
		if i > 0 && c.Trees[i-1].Input >= tree.Input {
			return fmt.Errorf("checkpoint trees must be ordered and unique")
		}
		trees[tree.Input] = tree.Tree
	}
	success := 0
	for i, action := range c.Actions {
		if !contract.Identifier(action.ID) || i > 0 && c.Actions[i-1].ID >= action.ID {
			return fmt.Errorf("checkpoint actions must be ordered and unique")
		}
		tree, known := trees[action.Input]
		if !known || tree != action.Tree {
			return fmt.Errorf("checkpoint action %q does not match a captured input", action.ID)
		}
		switch action.Status {
		case CheckpointPending:
			if action.Key != "" || action.Manifest != "" || len(action.BlockedBy) != 0 {
				return fmt.Errorf("pending action %q carries results", action.ID)
			}
		case CheckpointHit, CheckpointExecuted:
			if !action.Key.Valid() || !action.Manifest.Valid() || len(action.BlockedBy) != 0 {
				return fmt.Errorf("completed action %q lacks a key or manifest", action.ID)
			}
			success++
		case CheckpointFailed, CheckpointCanceled:
			if len(action.BlockedBy) != 0 {
				return fmt.Errorf("%s action %q carries blockers", action.Status, action.ID)
			}
		case CheckpointBlocked:
			if len(action.BlockedBy) == 0 {
				return fmt.Errorf("blocked action %q lacks a blocker", action.ID)
			}
			for j, name := range action.BlockedBy {
				if !contract.Identifier(name) || j > 0 && action.BlockedBy[j-1] >= name {
					return fmt.Errorf("blocked action %q has unordered blockers", action.ID)
				}
			}
		default:
			return fmt.Errorf("unknown checkpoint action status %q", action.Status)
		}
	}
	if c.Complete && success != len(c.Actions) {
		return fmt.Errorf("checkpoint is complete but has unfinished actions")
	}
	return nil
}

func (c Checkpoint) Encode() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return contract.Marshal(c)
}

func DecodeCheckpointV1(data []byte) (Checkpoint, error) {
	var checkpoint Checkpoint
	if err := contract.Canonical(data, &checkpoint); err != nil {
		return Checkpoint{}, err
	}
	if err := checkpoint.Validate(); err != nil {
		return Checkpoint{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return checkpoint, nil
}

// LockCheckpoint serializes whole runs that share a checkpoint name. The
// returned closer releases the lock and is safe to call once.
func (s *Store) LockCheckpoint(ctx context.Context, name string) (func(), error) {
	if !contract.CheckpointName(name) {
		return nil, fmt.Errorf("invalid checkpoint name %q", name)
	}
	file, err := lockContext(ctx, s.path("locks", "checkpoint-"+name), true)
	if err != nil {
		return nil, err
	}
	return func() { file.Close() }, nil
}

func (tx *Tx) ReadCheckpoint(name string) (Checkpoint, error) {
	if err := tx.check(false); err != nil {
		return Checkpoint{}, err
	}
	if !contract.CheckpointName(name) {
		return Checkpoint{}, fmt.Errorf("invalid checkpoint name %q", name)
	}
	data, err := contract.ReadFile(tx.store.path("checkpoints", name), contract.MaxRecord)
	if errors.Is(err, contract.ErrLimit) {
		return Checkpoint{}, contract.Corrupt("checkpoint %q exceeds maximum record length", name)
	}
	if err != nil {
		return Checkpoint{}, err
	}
	checkpoint, err := DecodeCheckpointV1(data)
	if err == nil && checkpoint.Name != name {
		err = contract.Corrupt("checkpoint path %q holds identity %q", name, checkpoint.Name)
	}
	return checkpoint, err
}

func (tx *Tx) PutCheckpoint(checkpoint Checkpoint) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if err := checkpoint.Validate(); err != nil {
		return err
	}
	data, err := contract.Marshal(checkpoint)
	if err != nil {
		return err
	}
	return contract.WriteFileContext(tx.ctx, tx.store.path("checkpoints", checkpoint.Name), data, 0600)
}

func (tx *Tx) CreateCheckpoint(checkpoint Checkpoint) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if _, err := tx.ReadCheckpoint(checkpoint.Name); err == nil {
		return fmt.Errorf("%w: checkpoint %q already exists", contract.ErrConflict, checkpoint.Name)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return tx.PutCheckpoint(checkpoint)
}

func (tx *Tx) DeleteCheckpoint(name string) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if !contract.CheckpointName(name) {
		return fmt.Errorf("invalid checkpoint name %q", name)
	}
	return contract.RemoveFile(tx.store.path("checkpoints", name))
}

func (tx *Tx) Checkpoints() ([]Checkpoint, error) {
	if err := tx.check(false); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(tx.store.path("checkpoints"))
	if err != nil {
		return nil, err
	}
	result := make([]Checkpoint, 0, len(entries))
	for _, item := range entries {
		if item.IsDir() || !contract.CheckpointName(item.Name()) {
			continue
		}
		checkpoint, err := tx.ReadCheckpoint(item.Name())
		if err != nil {
			return nil, fmt.Errorf("read checkpoint %q: %w", item.Name(), err)
		}
		result = append(result, checkpoint)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}
