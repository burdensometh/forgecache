package runner_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/retention"
	"forgecache/runner"
	"forgecache/spec"
)

func readCheckpoint(t *testing.T, store *cache.Store, name string) cache.Checkpoint {
	t.Helper()
	var checkpoint cache.Checkpoint
	err := store.View(context.Background(), func(tx *cache.Tx) error {
		var err error
		checkpoint, err = tx.ReadCheckpoint(name)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return checkpoint
}

func checkpointStatusOf(t *testing.T, store *cache.Store, name, id string) cache.CheckpointAction {
	t.Helper()
	for _, action := range readCheckpoint(t, store, name).Actions {
		if action.ID == id {
			return action
		}
	}
	t.Fatalf("checkpoint %q has no action %q", name, id)
	return cache.CheckpointAction{}
}

func TestCheckpointResumeSkipsCompletedProcesses(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	produce := node("generate", "printf payload > build.txt", out("build.txt"))
	consume := node("package", "cp \"$FORGECACHE_DEPS/generate/build.txt\" result", out("result"))
	consume.DependsOn = []string{"generate"}
	req := request(h.source, produce, consume)
	req.Checkpoint = "nightly"
	req.Destination = filepath.Join(h.root, "cold")
	cold, err := h.engine.Run(ctx, req)
	if err != nil || cold.Processes != 2 || !cold.Published || cold.Checkpoint == nil ||
		cold.Checkpoint.Resumed || !cold.Checkpoint.Complete {
		t.Fatalf("cold: %+v, %v", cold, err)
	}
	record := readCheckpoint(t, h.store, "nightly")
	if !record.Complete || len(record.Actions) != 2 {
		t.Fatalf("completed checkpoint: %+v", record)
	}

	// A second run with the same name reuses both actions without a process.
	req.Destination = filepath.Join(h.root, "warm")
	warm, err := h.engine.Run(ctx, req)
	if err != nil || warm.Processes != 0 || warm.CacheHits != 2 || !warm.Published ||
		warm.Checkpoint == nil || !warm.Checkpoint.Resumed || !warm.Checkpoint.Complete {
		t.Fatalf("warm: %+v, %v", warm, err)
	}
	for _, action := range warm.Actions {
		if !action.Reused || action.Lookup != "checkpoint" {
			t.Fatalf("warm action not reused: %+v", action)
		}
	}
	verifyFile(t, filepath.Join(req.Destination, "package", "result"), "payload")

	// Repeated resumes leave the same on-disk progress.
	before, err := os.ReadFile(checkpointPath(h.store.Root(), "nightly"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.engine.Run(ctx, request(h.source, produce, consume)); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(checkpointPath(h.store.Root(), "nightly"))
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("repeated resume changed the checkpoint:\n%s\n%s", before, after)
	}
}

func checkpointPath(root, name string) string {
	return filepath.Join(root, "checkpoints", name)
}

func TestCheckpointRejectsChangedPlan(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	first := node("build", "printf one > result", out("result"))
	req := request(h.source, first)
	req.Checkpoint = "guard"
	if _, err := h.engine.Run(ctx, req); err != nil {
		t.Fatal(err)
	}

	changed := node("build", "printf two > result", out("result"))
	req = request(h.source, changed)
	req.Checkpoint = "guard"
	req.Destination = filepath.Join(h.root, "mismatch")
	run, err := h.engine.Run(ctx, req)
	if !errors.Is(err, runner.ErrCheckpointMismatch) {
		t.Fatalf("changed plan should be refused: %+v, %v", run, err)
	}
	if len(run.Actions) != 0 || run.Processes != 0 {
		t.Fatalf("mismatch ran actions: %+v", run)
	}
	if _, err := os.Stat(req.Destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mismatch created the delivery: %v", err)
	}

	// The recorded checkpoint is untouched and still resumable with the old plan.
	if record := readCheckpoint(t, h.store, "guard"); record.Plan == "" || len(record.Actions) != 1 {
		t.Fatalf("checkpoint lost: %+v", record)
	}
	req = request(h.source, first)
	req.Checkpoint = "guard"
	if resumed, err := h.engine.Run(ctx, req); err != nil || resumed.Processes != 0 {
		t.Fatalf("original plan resume: %+v, %v", resumed, err)
	}

	// The explicit reset discards the old record and runs the new plan.
	req = request(h.source, changed)
	req.Checkpoint = "guard"
	req.Reset = true
	reset, err := h.engine.Run(ctx, req)
	if err != nil || reset.Processes != 1 || reset.Checkpoint == nil || reset.Checkpoint.Resumed {
		t.Fatalf("reset: %+v, %v", reset, err)
	}
	if status := checkpointStatusOf(t, h.store, "guard", "build"); status.Status != cache.CheckpointExecuted {
		t.Fatalf("reset record: %+v", status)
	}
}

func TestCheckpointRejectsChangedInputs(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := request(h.source, node("build", "cp nested/message.txt result", out("result")))
	req.Checkpoint = "inputs"
	if _, err := h.engine.Run(ctx, req); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(h.source, "input", "nested", "message.txt"), []byte("changed\n"), 0644); err != nil {
		t.Fatal(err)
	}
	run, err := h.engine.Run(ctx, req)
	if !errors.Is(err, runner.ErrCheckpointMismatch) {
		t.Fatalf("changed input should be refused: %+v, %v", run, err)
	}
	// The failed run must not have launched a process.
	if run.Processes != 0 {
		t.Fatalf("process ran before identity check: %+v", run)
	}
}

func TestCheckpointResumeFillsFailedBranch(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	marker := filepath.Join(h.root, "flaky-ready")
	good := node("good", "printf ok > good", out("good"))
	flaky := node("flaky", fmt.Sprintf("test -f %q || exit 5; printf built > flaky", marker), out("flaky"))
	after := node("after", "cp \"$FORGECACHE_DEPS/flaky/flaky\" final", out("final"))
	after.DependsOn = []string{"flaky"}
	req := request(h.source, good, flaky, after)
	req.Checkpoint = "branch"
	req.Destination = filepath.Join(h.root, "first")
	failed, err := h.engine.Run(ctx, req)
	if err == nil || failed.Published {
		t.Fatalf("expected branch failure: %+v, %v", failed, err)
	}
	byID := actionsByID(failed)
	if byID["good"].Status != runner.StatusExecuted || byID["flaky"].Status != runner.StatusFailed ||
		byID["after"].Status != runner.StatusBlocked {
		t.Fatalf("first statuses: %+v", byID)
	}
	if status := checkpointStatusOf(t, h.store, "branch", "good"); status.Status != cache.CheckpointExecuted {
		t.Fatalf("good progress: %+v", status)
	}
	if status := checkpointStatusOf(t, h.store, "branch", "flaky"); status.Status != cache.CheckpointFailed {
		t.Fatalf("flaky progress: %+v", status)
	}
	if status := checkpointStatusOf(t, h.store, "branch", "after"); status.Status != cache.CheckpointBlocked ||
		!reflect.DeepEqual(status.BlockedBy, []string{"flaky"}) {
		t.Fatalf("blocked progress: %+v", status)
	}

	// Repair the environment: only flaky and its dependent run, good is reused.
	if err := os.WriteFile(marker, nil, 0644); err != nil {
		t.Fatal(err)
	}
	req.Destination = filepath.Join(h.root, "second")
	resumed, err := h.engine.Run(ctx, req)
	if err != nil || !resumed.Published || resumed.Processes != 2 {
		t.Fatalf("resume: %+v, %v", resumed, err)
	}
	byID = actionsByID(resumed)
	if !byID["good"].Reused || byID["flaky"].Status != runner.StatusExecuted || byID["after"].Status != runner.StatusExecuted {
		t.Fatalf("resume receipts: %+v", byID)
	}
	verifyFile(t, filepath.Join(req.Destination, "after", "final"), "built")
	if record := readCheckpoint(t, h.store, "branch"); !record.Complete {
		t.Fatalf("branch checkpoint should now be complete: %+v", record)
	}
}

func TestCheckpointRepairsMissingArtifact(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	build := node("build", "printf artifact > result", out("result"))
	req := request(h.source, build)
	req.Checkpoint = "repair"
	if _, err := h.engine.Run(ctx, req); err != nil {
		t.Fatal(err)
	}
	// Remove the produced blob so the recorded completion no longer resolves.
	blob := filepath.Join(h.store.Root(), "blobs")
	if err := removeAllBlobs(blob); err != nil {
		t.Fatal(err)
	}
	req.Destination = filepath.Join(h.root, "repaired")
	repaired, err := h.engine.Run(ctx, req)
	if err != nil || repaired.Processes != 1 || !repaired.Published {
		t.Fatalf("repair: %+v, %v", repaired, err)
	}
	if repaired.Actions[0].Reused {
		t.Fatalf("missing artifact should have re-run: %+v", repaired.Actions[0])
	}
	verifyFile(t, filepath.Join(req.Destination, "build", "result"), "artifact")
}

func TestCheckpointConcurrentSameNameRunsSerialize(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := request(h.source, node("build", "sleep 0.05; printf same > output", out("output")))
	req.Checkpoint = "shared"
	const workers = 3
	var group sync.WaitGroup
	results := make([]runner.Receipt, workers)
	errs := make([]error, workers)
	for i := range results {
		group.Add(1)
		go func() {
			defer group.Done()
			results[i], errs[i] = h.engine.Run(ctx, req)
		}()
	}
	group.Wait()
	var processes, hits int
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("run %d: %v: %+v", i, errs[i], results[i])
		}
		processes += results[i].Processes
		hits += results[i].CacheHits
	}
	// Exactly one process runs; later runs reuse the checkpoint completion.
	if processes != 1 || hits != workers-1 {
		t.Fatalf("processes %d hits %d", processes, hits)
	}
}

func TestCheckpointRootsSurviveCollection(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := request(h.source, node("build", "printf artifact > result", out("result")))
	req.Checkpoint = "kept"
	if _, err := h.engine.Run(ctx, req); err != nil {
		t.Fatal(err)
	}
	manager := retention.Manager{Store: h.store}
	report, err := manager.Collect(ctx, retention.Policy{MaxActions: 0, OrphanGrace: 0})
	if err != nil || report.Observed.Referenced == 0 {
		t.Fatalf("checkpoint did not retain objects: %+v, %v", report, err)
	}
	// The completion is still usable and launches no process.
	req.Destination = filepath.Join(h.root, "after-collect")
	resumed, err := h.engine.Run(ctx, req)
	if err != nil || resumed.Processes != 0 || resumed.CacheHits != 1 || !resumed.Published {
		t.Fatalf("resume after collection: %+v, %v", resumed, err)
	}
}

func TestCheckpointCrashLeavesReconcilableProgress(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	first := node("first", "printf one > one", out("one"))
	second := node("second", "printf two > two", out("two"))
	second.DependsOn = []string{"first"}
	req := request(h.source, first, second)
	req.Checkpoint = "crash"
	req.Destination = filepath.Join(h.root, "aborted")
	h.engine.Probe = func(_ context.Context, event runner.Event) error {
		if event.ID == "second" && event.Boundary == runner.ProcessExit {
			return fmt.Errorf("simulated crash")
		}
		return nil
	}
	run, err := h.engine.Run(ctx, req)
	if err == nil || run.Published {
		t.Fatalf("crash: %+v, %v", run, err)
	}
	if status := checkpointStatusOf(t, h.store, "crash", "first"); status.Status != cache.CheckpointExecuted {
		t.Fatalf("first progress: %+v", status)
	}
	if status := checkpointStatusOf(t, h.store, "crash", "second"); status.Status != cache.CheckpointFailed {
		t.Fatalf("second progress: %+v", status)
	}
	if _, err := os.Stat(req.Destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("crash exposed a delivery: %v", err)
	}

	// A restart reconciles from the same committed progress and only reruns
	// the failed action before delivering the whole plan.
	h.engine.Probe = nil
	req.Destination = filepath.Join(h.root, "resumed")
	resumed, err := h.engine.Run(ctx, req)
	if err != nil || !resumed.Published || resumed.Processes != 1 {
		t.Fatalf("resume: %+v, %v", resumed, err)
	}
	byID := actionsByID(resumed)
	if !byID["first"].Reused || byID["second"].Status != runner.StatusExecuted {
		t.Fatalf("resume receipts: %+v", byID)
	}
	verifyFile(t, filepath.Join(req.Destination, "first", "one"), "one")
	verifyFile(t, filepath.Join(req.Destination, "second", "two"), "two")
	if record := readCheckpoint(t, h.store, "crash"); !record.Complete {
		t.Fatalf("checkpoint did not complete: %+v", record)
	}
}

func TestCheckpointRequiresDistinctNameAndReset(t *testing.T) {
	h := newHabitat(t)
	req := request(h.source, node("build", "true"))
	req.Reset = true
	if _, err := h.engine.Run(context.Background(), req); err == nil {
		t.Fatal("reset without a checkpoint name was accepted")
	}
	req = request(h.source, node("build", "true"))
	req.Checkpoint = "../escape"
	if _, err := h.engine.Run(context.Background(), req); err == nil {
		t.Fatal("path-like checkpoint name was accepted")
	}
}

func TestPlanIdentityNormalizesOrder(t *testing.T) {
	a := spec.Plan{Version: 1, Toolchain: "t", Actions: []spec.ActionSpec{
		{ID: "one", Input: ".", Command: []string{"/bin/sh"}, Outputs: []spec.OutputDeclaration{}},
		{ID: "two", Input: ".", Command: []string{"/bin/sh"}, Outputs: []spec.OutputDeclaration{}, DependsOn: []string{"one"}},
	}}
	b := spec.Plan{Version: 1, Toolchain: "t", Actions: []spec.ActionSpec{
		{ID: "two", Input: ".", Command: []string{"/bin/sh"}, Outputs: []spec.OutputDeclaration{}, DependsOn: []string{"one"}, WorkDir: ".", TimeoutMS: spec.DefaultTimeout},
		{ID: "one", Input: ".", Command: []string{"/bin/sh"}, Outputs: []spec.OutputDeclaration{}, TimeoutMS: spec.DefaultTimeout},
	}}
	left, err := a.Identity()
	if err != nil {
		t.Fatal(err)
	}
	right, err := b.Identity()
	if err != nil {
		t.Fatal(err)
	}
	if left != right {
		t.Fatalf("equivalent plans differ: %s vs %s", left, right)
	}
	b.Actions[0].Command = []string{"/bin/true"}
	changed, err := b.Identity()
	if err != nil {
		t.Fatal(err)
	}
	if changed == left {
		t.Fatal("changed command kept the same identity")
	}
}

func actionsByID(receipt runner.Receipt) map[string]runner.ActionReceipt {
	result := make(map[string]runner.ActionReceipt, len(receipt.Actions))
	for _, action := range receipt.Actions {
		result[action.ID] = action
	}
	return result
}

func removeAllBlobs(dir string) error {
	return filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		return os.Remove(path)
	})
}

func TestCheckpointProgressIsReconcilableAcrossCrashes(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	first := node("first", "printf one > one", out("one"))
	second := node("second", "printf two > two", out("two"))
	second.DependsOn = []string{"first"}
	req := request(h.source, first, second)
	req.Checkpoint = "twice"
	req.Destination = filepath.Join(h.root, "deliver")

	crash := func() ([]byte, error) {
		h.engine.Probe = func(_ context.Context, event runner.Event) error {
			if event.ID == "second" && event.Boundary == runner.ProcessExit {
				return fmt.Errorf("simulated crash")
			}
			return nil
		}
		if _, err := h.engine.Run(ctx, req); err == nil {
			t.Fatal("expected the injected crash to fail the run")
		}
		h.engine.Probe = nil
		return os.ReadFile(checkpointPath(h.store.Root(), "twice"))
	}
	left, err := crash()
	if err != nil {
		t.Fatal(err)
	}
	right, err := crash()
	if err != nil {
		t.Fatal(err)
	}
	if string(left) != string(right) {
		t.Fatalf("repeated crash left different progress:\n%s\n%s", left, right)
	}
}

func TestCheckpointClearReleasesRoots(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := request(h.source, node("build", "printf artifact > result", out("result")))
	req.Checkpoint = "transient"
	if _, err := h.engine.Run(ctx, req); err != nil {
		t.Fatal(err)
	}
	manager := retention.Manager{Store: h.store}
	// Even when the action index is evicted, the checkpoint keeps the input
	// tree and result manifest reachable, so no object is planned for removal.
	plan, err := manager.Collect(ctx, retention.Policy{MaxActions: 0, DryRun: true})
	if err != nil || plan.Observed.Referenced == 0 {
		t.Fatalf("checkpoint should reference objects: %+v, %v", plan, err)
	}
	for _, deletion := range plan.Planned {
		if deletion.Kind == "blob" || deletion.Kind == "tree" || deletion.Kind == "manifest" {
			t.Fatalf("checkpoint-protected object was planned for removal: %+v", deletion)
		}
	}
	if err := h.store.Update(ctx, func(tx *cache.Tx) error { return tx.DeleteCheckpoint("transient") }); err != nil {
		t.Fatal(err)
	}
	after, err := manager.Collect(ctx, retention.Policy{MaxActions: 0, DryRun: true})
	if err != nil || after.Observed.Referenced != 0 {
		t.Fatalf("cleared checkpoint should release objects: %+v, %v", after, err)
	}
	var objectDeletions int
	for _, deletion := range after.Planned {
		if deletion.Kind == "blob" || deletion.Kind == "tree" || deletion.Kind == "manifest" {
			objectDeletions++
		}
	}
	if objectDeletions == 0 {
		t.Fatalf("cleared checkpoint left no deletable objects: %+v", after)
	}
}

func TestCheckpointRecordValidation(t *testing.T) {
	valid := cache.Checkpoint{
		Version: 1, Name: "ok", Plan: contract.Sum([]byte("plan")), CreatedNS: 1,
		Trees:   []cache.CheckpointTree{{Input: ".", Tree: contract.Sum([]byte("tree"))}},
		Actions: []cache.CheckpointAction{{ID: "one", Input: ".", Tree: contract.Sum([]byte("tree")), Status: cache.CheckpointPending}},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid checkpoint rejected: %v", err)
	}
	mutations := map[string]func(*cache.Checkpoint){
		"bad-name":        func(c *cache.Checkpoint) { c.Name = "../x" },
		"no-plan":         func(c *cache.Checkpoint) { c.Plan = "" },
		"complete-early":  func(c *cache.Checkpoint) { c.Complete = true },
		"tree-mismatch":   func(c *cache.Checkpoint) { c.Actions[0].Tree = contract.Sum([]byte("other")) },
		"missing-key":     func(c *cache.Checkpoint) { c.Actions[0].Status = cache.CheckpointExecuted },
		"blocked-without": func(c *cache.Checkpoint) { c.Actions[0].Status = cache.CheckpointBlocked },
	}
	for name, mutate := range mutations {
		checkpoint := valid
		checkpoint.Trees = append([]cache.CheckpointTree{}, valid.Trees...)
		checkpoint.Actions = append([]cache.CheckpointAction{}, valid.Actions...)
		mutate(&checkpoint)
		if err := checkpoint.Validate(); err == nil {
			t.Fatalf("%s: invalid checkpoint accepted", name)
		}
	}
}
