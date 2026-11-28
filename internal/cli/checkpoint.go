package cli

import (
	"forgecache/cache"
	"forgecache/internal/contract"
)

type checkpointSummary struct {
	Version   int                `json:"version"`
	Name      string             `json:"name"`
	Plan      contract.Digest    `json:"plan"`
	CreatedNS int64              `json:"created_ns"`
	Complete  bool               `json:"complete"`
	Actions   []checkpointAction `json:"actions"`
}

type checkpointAction struct {
	ID       string          `json:"id"`
	Status   string          `json:"status"`
	Key      contract.Digest `json:"key,omitempty"`
	Manifest contract.Digest `json:"manifest,omitempty"`
}

func summarize(checkpoint cache.Checkpoint) checkpointSummary {
	summary := checkpointSummary{
		Version: checkpoint.Version, Name: checkpoint.Name, Plan: checkpoint.Plan,
		CreatedNS: checkpoint.CreatedNS, Complete: checkpoint.Complete,
		Actions: make([]checkpointAction, 0, len(checkpoint.Actions)),
	}
	for _, action := range checkpoint.Actions {
		summary.Actions = append(summary.Actions, checkpointAction{
			ID: action.ID, Status: action.Status, Key: action.Key, Manifest: action.Manifest,
		})
	}
	return summary
}

func runCheckpoints(a app, args []string) error {
	flags := a.flags("checkpoints", "List named plan checkpoints and their per-action progress.")
	name := flags.String("name", "", "show only this checkpoint")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	if *name != "" && !contract.CheckpointName(*name) {
		return usageErr("invalid -name %q", *name)
	}
	store, err := a.open()
	if err != nil {
		return err
	}
	var result []checkpointSummary
	err = store.View(a.ctx, func(tx *cache.Tx) error {
		if *name != "" {
			checkpoint, err := tx.ReadCheckpoint(*name)
			if err != nil {
				return err
			}
			result = append(result, summarize(checkpoint))
			return nil
		}
		checkpoints, err := tx.Checkpoints()
		if err != nil {
			return err
		}
		result = make([]checkpointSummary, 0, len(checkpoints))
		for _, checkpoint := range checkpoints {
			result = append(result, summarize(checkpoint))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if result == nil {
		result = []checkpointSummary{}
	}
	return a.emit(result, nil)
}

type checkpointRelease struct {
	Name     string `json:"name"`
	Released bool   `json:"released"`
}

func runCheckpointClear(a app, args []string) error {
	flags := a.flags("checkpoint-clear", "Forget a named plan checkpoint. Cached actions remain.")
	name := flags.String("name", "", "checkpoint to remove (required)")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	if *name == "" {
		return usageErr("-name is required")
	}
	if !contract.CheckpointName(*name) {
		return usageErr("invalid -name %q", *name)
	}
	store, err := a.open()
	if err != nil {
		return err
	}
	err = store.Update(a.ctx, func(tx *cache.Tx) error {
		return tx.DeleteCheckpoint(*name)
	})
	if err != nil {
		return err
	}
	return a.emit(checkpointRelease{Name: *name, Released: true}, nil)
}
