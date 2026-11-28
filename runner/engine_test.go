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
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/retention"
	"forgecache/runner"
	"forgecache/spec"
)

type habitat struct {
	root   string
	source string
	store  *cache.Store
	engine runner.Engine
}

func newHabitat(t testing.TB) habitat {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.MkdirAll(filepath.Join(source, "input", "nested"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "input", "nested", "message.txt"), []byte("payload\n"), 0644); err != nil {
		t.Fatal(err)
	}
	store, err := cache.Open(filepath.Join(root, "store"), 0)
	if err != nil {
		t.Fatal(err)
	}
	return habitat{root: root, source: source, store: store, engine: runner.Engine{
		Store: store, Scratch: filepath.Join(root, "scratch"),
	}}
}

func request(source string, actions ...spec.ActionSpec) runner.Request {
	return runner.Request{
		Plan:   spec.Plan{Version: 1, Toolchain: "test-linux-v1", Actions: actions},
		Source: source, Jobs: 4,
	}
}

func node(id, expression string, declarations ...spec.OutputDeclaration) spec.ActionSpec {
	return spec.ActionSpec{
		ID: id, Input: "input", Command: []string{"/bin/sh", "-eu", "-c", expression},
		Outputs: append([]spec.OutputDeclaration{}, declarations...),
	}
}

func out(path string) spec.OutputDeclaration {
	return spec.OutputDeclaration{Path: path, Kind: spec.OutputFile}
}

func verifyFile(t testing.TB, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || string(data) != want {
		t.Fatalf("read %s = %q, want %q: %v", path, data, want, err)
	}
}

func verifyStoreMissing(t *testing.T, store *cache.Store, key spec.ActionKey) {
	t.Helper()
	if !key.Valid() {
		t.Fatalf("bad action key %q", key)
	}
	err := store.View(context.Background(), func(tx *cache.Tx) error {
		_, err := tx.LoadAction(key)
		return err
	})
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("index for %s: expected absent, got %v", key, err)
	}
}

func TestColdWarmAndInputInvalidation(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	produce := node("generate", "cat nested/message.txt > build.txt; chmod +x build.txt", out("build.txt"))
	t.Setenv("HOST_ONLY", "should stay in the parent")
	consume := node("package", "test -z \"${HOST_ONLY-}\"; mkdir -p ../dist/empty; cp -p \"$FORGECACHE_DEPS/generate/build.txt\" ../dist/result", spec.OutputDeclaration{Path: "dist", Kind: spec.OutputDirectory})
	consume.DependsOn = []string{"generate"}
	consume.WorkDir = "nested"
	req := request(h.source, consume, produce)
	req.Destination = filepath.Join(h.root, "cold")
	cold, err := h.engine.Run(ctx, req)
	if err != nil || cold.Processes != 2 || cold.CacheHits != 0 || cold.InputTrees != 1 || !cold.Published {
		t.Fatalf("cold: %+v, %v", cold, err)
	}
	req.Destination = filepath.Join(h.root, "warm")
	warm, err := h.engine.Run(ctx, req)
	if err != nil || warm.Processes != 0 || warm.CacheHits != 2 || !warm.Published {
		t.Fatalf("warm: %+v, %v", warm, err)
	}
	for i := range cold.Actions {
		if cold.Actions[i].Key != warm.Actions[i].Key || cold.Actions[i].Manifest != warm.Actions[i].Manifest {
			t.Fatalf("cold/warm disagree: %+v / %+v", cold.Actions[i], warm.Actions[i])
		}
	}
	delivered := filepath.Join(req.Destination, "package", "dist", "result")
	verifyFile(t, delivered, "payload\n")
	info, err := os.Stat(delivered)
	if err != nil || info.Mode().Perm() != 0755 {
		t.Fatalf("lost mode: %+v, %v", info, err)
	}
	if _, err := os.Stat(filepath.Join(req.Destination, "package", "dist", "empty")); err != nil {
		t.Fatal(err)
	}

	message := filepath.Join(h.source, "input", "nested", "message.txt")
	if err := os.WriteFile(message, []byte("changed\n"), 0644); err != nil {
		t.Fatal(err)
	}
	req.Destination = filepath.Join(h.root, "changed")
	changed, err := h.engine.Run(ctx, req)
	if err != nil || changed.Processes != 2 || changed.Actions[0].Tree == warm.Actions[0].Tree {
		t.Fatalf("changed tree: %+v, %v", changed, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "package", "dist", "result"), "changed\n")
}

func TestSharedBlobVerifiedOncePerPlanAcrossActions(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	// Both actions consume the same input tree and produce the same bytes,
	// so every reference points at one blob. Deep verification must hash that
	// blob once for the whole plan while still returning hits for both.
	first := node("one", "cat nested/message.txt > result", out("result"))
	second := node("two", "cat nested/message.txt > result; :", out("result"))
	req := request(h.source, first, second)
	cold, err := h.engine.Run(ctx, req)
	if err != nil || cold.Processes != 2 {
		t.Fatalf("cold: %+v: %v", cold, err)
	}
	if cold.Actions[0].Manifest != cold.Actions[1].Manifest || cold.Actions[0].Tree != cold.Actions[1].Tree {
		t.Fatalf("actions no longer share content: %+v", cold.Actions)
	}
	warm, err := h.engine.Run(ctx, req)
	if err != nil || warm.Processes != 0 || warm.CacheHits != 2 {
		t.Fatalf("warm: %+v: %v", warm, err)
	}
}

func TestBlobSwapBetweenPlansInvalidatesEveryReference(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	// Both actions emit the same literal bytes, so their result manifests
	// share one output blob that input re-capture will not rewrite.
	first := node("one", "printf artifact > result", out("result"))
	second := node("two", "printf artifact > result; :", out("result"))
	req := request(h.source, first, second)
	if _, err := h.engine.Run(ctx, req); err != nil {
		t.Fatal(err)
	}
	// Replace the shared blob with equal-length bad bytes between plans. Each
	// action must reject its own reference on the new plan; a conclusion
	// shared within a previous plan must not be inherited.
	digest := contract.Sum([]byte("artifact"))
	target := filepath.Join(h.store.Root(), "blobs", string(digest[:2]), string(digest[2:]))
	if err := os.WriteFile(target, []byte("ARTIFACT"), 0600); err != nil {
		t.Fatal(err)
	}
	repaired, err := h.engine.Run(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if repaired.Processes != 2 || repaired.CacheHits != 0 {
		t.Fatalf("repaired: %+v", repaired)
	}
	for _, action := range repaired.Actions {
		if action.Lookup != "invalid" {
			t.Fatalf("action %s inherited a stale conclusion: %+v", action.ID, action)
		}
	}
}

func TestBadResultIsNeverAHit(t *testing.T) {
	for _, remove := range []bool{true, false} {
		t.Run(fmt.Sprint(remove), func(t *testing.T) {
			ctx := context.Background()
			h := newHabitat(t)
			req := request(h.source, node("copy", "printf artifact > result", out("result")))
			first, err := h.engine.Run(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			blob := contract.Sum([]byte("artifact"))
			target := filepath.Join(h.store.Root(), "blobs", string(blob[:2]), string(blob[2:]))
			if remove {
				err = os.Remove(target)
			} else {
				err = os.WriteFile(target, []byte("tampered"), 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			req.Destination = filepath.Join(h.root, "repaired")
			repaired, err := h.engine.Run(ctx, req)
			if err != nil || repaired.Processes != 1 || repaired.CacheHits != 0 ||
				repaired.Actions[0].Lookup != "invalid" || repaired.Actions[0].Key != first.Actions[0].Key {
				t.Fatalf("repaired: %+v: %v", repaired, err)
			}
			verifyFile(t, filepath.Join(req.Destination, "copy", "result"), "artifact")
		})
	}
}

func TestControlledRunBoundaries(t *testing.T) {
	for _, boundary := range []runner.Boundary{runner.TreeCheckout, runner.ProcessExit, runner.OutputStored, runner.IndexPublish} {
		t.Run(string(boundary), func(t *testing.T) {
			ctx := context.Background()
			h := newHabitat(t)
			req := request(h.source, node("build", "printf artifact > result", out("result")))
			req.Destination = filepath.Join(h.root, "failed")
			h.engine.Probe = func(_ context.Context, event runner.Event) error {
				if event.Boundary == boundary {
					return fmt.Errorf("interrupted at %s", boundary)
				}
				return nil
			}
			run, err := h.engine.Run(ctx, req)
			if err == nil || run.Published || run.Actions[0].Stage != string(boundary) {
				t.Fatalf("fault at %s: %+v: %v", boundary, run, err)
			}
			verifyStoreMissing(t, h.store, run.Actions[0].Key)
			if _, err := os.Stat(req.Destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failure exposed a delivery: %v", err)
			}
			scratch, err := os.ReadDir(h.engine.Scratch)
			if err != nil || len(scratch) != 0 {
				t.Fatalf("scratch after failure: %+v: %v", scratch, err)
			}
			h.engine.Probe = nil
			retry, err := h.engine.Run(ctx, req)
			if err != nil || retry.Processes != 1 || !retry.Published {
				t.Fatalf("retry: %+v: %v", retry, err)
			}
		})
	}
}

func TestCancellationAndProcessTimeout(t *testing.T) {
	h := newHabitat(t)
	slow := node("slow", "printf partial > result; sleep 4", out("result"))
	slow.TimeoutMS = 250
	req := request(h.source, slow)
	timed, err := h.engine.Run(context.Background(), req)
	if err == nil || len(timed.Actions) != 1 || timed.Actions[0].Process == nil ||
		timed.Actions[0].Process.State != runner.TimedOut || timed.Processes != 1 {
		t.Fatalf("timeout: %+v, %v", timed, err)
	}
	verifyStoreMissing(t, h.store, timed.Actions[0].Key)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.engine.Probe = func(_ context.Context, event runner.Event) error {
		if event.Boundary == runner.ProcessExit {
			cancel()
		}
		return nil
	}
	req = request(h.source, node("cancel", "printf complete > result", out("result")))
	canceled, err := h.engine.Run(ctx, req)
	if !errors.Is(err, context.Canceled) || canceled.Status != runner.StatusCanceled ||
		canceled.Processes != 1 || canceled.Published {
		t.Fatalf("canceled: %+v, %v", canceled, err)
	}
	verifyStoreMissing(t, h.store, canceled.Actions[0].Key)
}

func TestFailedBranchDoesNotPublishPlan(t *testing.T) {
	h := newHabitat(t)
	bad := node("bad", "printf partial > bad; exit 7", out("bad"))
	downstream := node("blocked", "exit 9")
	downstream.DependsOn = []string{"bad"}
	independent := node("independent", "printf good > good", out("good"))
	req := request(h.source, downstream, independent, bad)
	req.Destination = filepath.Join(h.root, "delivery")
	result, err := h.engine.Run(context.Background(), req)
	if err == nil || result.Published || result.Processes != 2 {
		t.Fatalf("branch failure: %+v, %v", result, err)
	}
	byID := make(map[string]runner.ActionReceipt)
	for _, item := range result.Actions {
		byID[item.ID] = item
	}
	if byID["bad"].Process == nil || byID["bad"].Process.ExitCode == nil || *byID["bad"].Process.ExitCode != 7 ||
		!reflect.DeepEqual(byID["blocked"].BlockedBy, []string{"bad"}) ||
		byID["independent"].Status != runner.StatusExecuted {
		t.Fatalf("branch receipts: %+v", byID)
	}
	verifyStoreMissing(t, h.store, byID["bad"].Key)
	rerun, err := h.engine.Run(context.Background(), request(h.source, independent))
	if err != nil || rerun.CacheHits != 1 {
		t.Fatalf("independent cache: %+v, %v", rerun, err)
	}
}

func TestOverlappingRunAndCollection(t *testing.T) {
	h := newHabitat(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	atCheckout, release := make(chan struct{}), make(chan struct{})
	h.engine.Probe = func(ctx context.Context, event runner.Event) error {
		if event.Boundary != runner.TreeCheckout {
			return nil
		}
		close(atCheckout)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var wg sync.WaitGroup
	var run runner.Receipt
	var runErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		run, runErr = h.engine.Run(ctx, request(h.source, node("build", "cat nested/message.txt > output", out("output"))))
	}()
	defer wg.Wait()
	defer close(release)
	select {
	case <-atCheckout:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	manager := retention.Manager{Store: h.store}
	report, err := manager.Collect(ctx, retention.Policy{MaxActions: 0, Deep: true})
	if err != nil || report.Observed.ActiveLeases != 1 || report.Observed.Referenced != 2 || len(report.Applied) != 0 {
		t.Fatalf("collection with live checkout: %+v, %v", report, err)
	}
	send := make(chan struct{})
	go func() {
		wg.Wait()
		close(send)
	}()
	// Release the callback once and observe the launched process and publication.
	release <- struct{}{}
	select {
	case <-send:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if runErr != nil || run.Processes != 1 {
		t.Fatalf("run after collection: %+v, %v", run, runErr)
	}
	report, err = manager.Collect(ctx, retention.Policy{MaxActions: 0})
	if err != nil || report.Observed.ActiveLeases != 0 || len(report.Applied) != 4 {
		t.Fatalf("collection after lease close: %+v, %v", report, err)
	}
}

func TestConcurrentPlanUsesOneChildPerKey(t *testing.T) {
	h := newHabitat(t)
	req := request(h.source, node("build", "sleep 0.1; printf same > output", out("output")))
	start := make(chan struct{})
	var group sync.WaitGroup
	const workers = 4
	results := make([]runner.Receipt, workers)
	errorsFound := make([]error, workers)
	for i := range results {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			results[i], errorsFound[i] = h.engine.Run(context.Background(), req)
		}()
	}
	close(start)
	group.Wait()
	var processes, hits int
	for i, result := range results {
		if errorsFound[i] != nil {
			t.Fatalf("run %d: %v, %+v", i, errorsFound[i], result)
		}
		processes += result.Processes
		hits += result.CacheHits
	}
	if processes != 1 || hits != workers-1 {
		t.Fatalf("processes %d hits %d", processes, hits)
	}
}

func TestRejectsUnsupportedInputAndOutputEntries(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	link := filepath.Join(h.source, "input", "imposter")
	if err := os.Symlink("nested/message.txt", link); err != nil {
		t.Fatal(err)
	}
	req := request(h.source, node("build", "true"))
	run, err := h.engine.Run(ctx, req)
	if err == nil || run.Processes != 0 || run.Actions[0].Stage != "snapshot" {
		t.Fatalf("linked input: %+v, %v", run, err)
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	req = request(h.source, node("build", "ln -s nested/message.txt output", out("output")))
	run, err = h.engine.Run(ctx, req)
	if err == nil || run.Processes != 1 || run.Actions[0].Stage != string(runner.OutputStored) {
		t.Fatalf("linked output: %+v, %v", run, err)
	}
	verifyStoreMissing(t, h.store, run.Actions[0].Key)
}

func TestBoundedLogRoundTrip(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	work := node("logs", "head -c 70000 /dev/zero; printf stderr >&2")
	req := request(h.source, work)
	cold, err := h.engine.Run(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	log := cold.Actions[0].Process.Stdout
	if len(log.Bytes) != cache.MaxLogBytes || !log.Truncated {
		t.Fatalf("stdout got %d bytes, truncated=%v", len(log.Bytes), log.Truncated)
	}
	warm, err := h.engine.Run(ctx, req)
	if err != nil || warm.CacheHits != 1 || warm.Actions[0].Stdout == nil || warm.Actions[0].Stderr == nil ||
		!reflect.DeepEqual(*warm.Actions[0].Stdout, log) || string(warm.Actions[0].Stderr.Bytes) != "stderr" {
		t.Fatalf("logs did not round trip: hits=%d, error=%v", warm.CacheHits, err)
	}
}
