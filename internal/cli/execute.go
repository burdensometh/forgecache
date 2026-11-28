package cli

import (
	"fmt"
	"os"

	"forgecache/internal/contract"
	"forgecache/runner"
	"forgecache/spec"
)

func runPlan(a app, args []string) error {
	flags := a.flags("run", "Run a plan. If -out is specified, its parent must exist and the destination must be absent.")
	planPath := flags.String("plan", "", "v1 plan JSON file (required)")
	source := flags.String("source", ".", "base directory for explicitly selected input trees")
	out := flags.String("out", "", "optional new directory for all action artifacts")
	jobs := flags.Int("jobs", a.config.Jobs, "number of parallel actions")
	checkpoint := flags.String("checkpoint", "", "named checkpoint to create or resume")
	reset := flags.Bool("reset-checkpoint", false, "discard an existing checkpoint of the same name before running")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	if *planPath == "" {
		return usageErr("-plan is required")
	}
	if *jobs < 1 || *jobs > 128 {
		return usageErr("-jobs must be between 1 and 128")
	}
	if *checkpoint != "" && !contract.CheckpointName(*checkpoint) {
		return usageErr("invalid -checkpoint name %q", *checkpoint)
	}
	if *reset && *checkpoint == "" {
		return usageErr("-reset-checkpoint requires -checkpoint")
	}
	data, err := contract.ReadFile(*planPath, contract.MaxRecord)
	if err != nil {
		return fmt.Errorf("read plan: %w", err)
	}
	plan, err := spec.DecodePlan(data)
	if err != nil {
		return fmt.Errorf("decode plan: %w", err)
	}
	if _, err := os.Stat(*source); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	store, err := a.open()
	if err != nil {
		return err
	}
	engine := runner.Engine{Store: store, Scratch: a.config.Scratch}
	receipt, err := engine.Run(a.ctx, runner.Request{
		Plan: plan, Source: *source, Destination: *out, Jobs: *jobs,
		Checkpoint: *checkpoint, Reset: *reset,
	})
	return a.emit(receipt, err)
}
