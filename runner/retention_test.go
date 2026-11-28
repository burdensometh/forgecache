package runner_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"forgecache/cache"
	"forgecache/retention"
	"forgecache/runner"
	"forgecache/spec"
)

func TestRetentionSharedObjectsAndDurablePin(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	now := time.Now().Truncate(time.Second)
	h.engine.Now = func() time.Time { return now }
	a := node("one", "printf common > output", out("output"))
	b := node("two", "printf common > output; :", out("output"))
	result, err := h.engine.Run(ctx, request(h.source, a, b))
	if err != nil || result.Processes != 2 || result.Actions[0].Manifest != result.Actions[1].Manifest ||
		result.Actions[0].Key == result.Actions[1].Key {
		t.Fatalf("shared output: %+v: %v", result, err)
	}
	// Reopen the store to exercise persisted roots from a separate cache handle.
	store, err := cache.Open(h.store.Root(), 0)
	if err != nil {
		t.Fatal(err)
	}
	manager := retention.Manager{Store: store, Now: h.engine.Now}
	_, err = manager.Pin(ctx, "hold-tree", time.Hour, []cache.Ref{{Kind: cache.Tree, Digest: result.Actions[0].Tree}})
	if err != nil {
		t.Fatal(err)
	}
	density, err := manager.Audit(ctx, true)
	if err != nil || !density.Healthy || density.ValidActions != 2 || density.Totals.Shared != 5 {
		t.Fatalf("density: %+v: %v", density, err)
	}

	preview, err := manager.Collect(ctx, retention.Policy{MaxActions: 1, DryRun: true})
	if err != nil || len(preview.Planned) != 1 || len(preview.Applied) != 0 {
		t.Fatalf("preview: %+v: %v", preview, err)
	}
	report, err := manager.Collect(ctx, retention.Policy{MaxActions: 1})
	if err != nil || len(report.Applied) != 1 || report.Applied[0].Reason != "action-capacity" ||
		report.Observed.Referenced != 5 {
		t.Fatalf("evict first shared action: %+v: %v", report, err)
	}
	reopened := runner.Engine{Store: store, Scratch: h.engine.Scratch, Now: h.engine.Now}
	retained := b
	if report.Applied[0].ID == string(result.Actions[1].Key) {
		retained = a
	}
	warm, err := reopened.Run(ctx, request(h.source, retained))
	if err != nil || warm.CacheHits != 1 || warm.Processes != 0 {
		t.Fatalf("retained result: %+v: %v", warm, err)
	}
	report, err = manager.Collect(ctx, retention.Policy{MaxActions: 0})
	if err != nil || len(report.Applied) != 4 || report.Observed.Referenced != 2 {
		t.Fatalf("pin retains just input: %+v: %v", report, err)
	}
	now = now.Add(time.Hour)
	report, err = manager.Collect(ctx, retention.Policy{MaxActions: -1})
	if err != nil || len(report.Applied) != 3 || report.Observed.ActiveLeases != 0 {
		t.Fatalf("pin expiry boundary: %+v: %v", report, err)
	}
}

func TestCollectionCanRestartAfterCommittedDeletion(t *testing.T) {
	h := newHabitat(t)
	ctx := context.Background()
	req := request(h.source, node("build", "printf artifact > output", out("output")))
	first, err := h.engine.Run(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	cut := errors.New("stop after the action index was removed")
	collector := retention.Manager{
		Store: h.store,
		BeforeDelete: func(_ context.Context, artifact retention.Deletion) error {
			if artifact.Kind == "action" {
				return nil
			}
			return cut
		},
	}
	partial, err := collector.Collect(ctx, retention.Policy{MaxActions: 0})
	if !errors.Is(err, cut) || len(partial.Applied) != 1 || partial.Applied[0].Kind != "action" {
		t.Fatalf("partial collection: %+v: %v", partial, err)
	}
	verifyStoreMissing(t, h.store, first.Actions[0].Key)
	collector.BeforeDelete = nil
	_, err = collector.Pin(ctx, "new-pin", time.Hour, []cache.Ref{{Kind: cache.Tree, Digest: first.Actions[0].Tree}})
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := collector.Collect(ctx, retention.Policy{MaxActions: 0})
	if err != nil || resumed.Observed.Referenced != 2 || len(resumed.Applied) != 3 {
		t.Fatalf("resumed with new root: %+v: %v", resumed, err)
	}
}

func TestCollectionCleansOnlyKnownAbortedWrites(t *testing.T) {
	h := newHabitat(t)
	part := filepath.Join(h.store.Root(), "incoming", "blob-previous")
	other := filepath.Join(h.store.Root(), "incoming", "other")
	if err := os.WriteFile(part, []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	manager := retention.Manager{Store: h.store}
	report, err := manager.Collect(context.Background(), retention.Policy{MaxActions: -1})
	if err != nil || report.Staging.Files != 1 || report.Staging.Bytes != 7 {
		t.Fatalf("staging: %+v: %v", report, err)
	}
	verifyFile(t, other, "other")
	if _, err := os.Stat(part); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("part survived: %v", err)
	}
}

// A log object referenced by a live result lease survives collection; once
// every result lets go of it, the regular orphan policy reclaims it.
func TestLiveResultLeaseRetainsLogs(t *testing.T) {
	h := newHabitat(t)
	ctx := context.Background()
	req := request(h.source, node("build", "printf log-line; printf artifact > result", out("result")))
	run, err := h.engine.Run(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	key := run.Actions[0].Key
	digest := cache.LogDigest([]byte("log-line"))
	logPath := filepath.Join(h.store.Root(), "logs", string(digest[:2]), string(digest[2:]))
	if _, err := os.Stat(logPath); err != nil {
		t.Fatalf("log object after publish: %v", err)
	}
	manager := retention.Manager{Store: h.store}
	guard, err := manager.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = h.store.Update(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadAction(key)
		if err != nil {
			return err
		}
		return guard.Keep(tx, record.Roots()...)
	})
	if err != nil {
		t.Fatal(err)
	}
	// The index entry can go while the live result keeps the log object.
	report, err := manager.Collect(ctx, retention.Policy{MaxActions: 0})
	if err != nil || len(report.Applied) != 1 || report.Applied[0].Kind != "action" {
		t.Fatalf("collection with live result: %+v: %v", report, err)
	}
	verifyStoreMissing(t, h.store, key)
	if _, err := os.Stat(logPath); err != nil {
		t.Fatalf("log of a live result was collected: %v", err)
	}
	if err := guard.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Collect(ctx, retention.Policy{MaxActions: 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(logPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("log outlived every result: %v", err)
	}
}

func TestCollectionCanEvictIndexWhileDependencyOutputsAreLeased(t *testing.T) {
	h := newHabitat(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first := node("first", "printf payload > output", out("output"))
	second := node("second", "cat \"$FORGECACHE_DEPS/first/output\" > result", out("result"))
	second.DependsOn = []string{"first"}
	req := request(h.source, first, second)
	req.Destination = filepath.Join(h.root, "delivery")
	ready := make(chan spec.ActionKey, 1)
	release := make(chan struct{})
	defer close(release)
	h.engine.Probe = func(ctx context.Context, event runner.Event) error {
		if event.ID == "second" && event.Boundary == runner.TreeCheckout {
			ready <- event.Key
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	type result struct {
		receipt runner.Receipt
		err     error
	}
	completed := make(chan result, 1)
	go func() {
		receipt, err := h.engine.Run(ctx, req)
		completed <- result{receipt, err}
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	manager := retention.Manager{Store: h.store}
	eviction, err := manager.Collect(ctx, retention.Policy{MaxActions: 0})
	if err != nil || len(eviction.Applied) != 2 || eviction.Applied[0].Kind != "action" ||
		eviction.Observed.Referenced != 4 {
		t.Fatalf("evict only the index during dependency use: %+v: %v", eviction, err)
	}
	select {
	case release <- struct{}{}:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case outcome := <-completed:
		if outcome.err != nil || !outcome.receipt.Published || outcome.receipt.Processes != 2 {
			t.Fatalf("delivery after eviction: %+v: %v", outcome.receipt, outcome.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	verifyFile(t, filepath.Join(req.Destination, "first", "output"), "payload")
	verifyFile(t, filepath.Join(req.Destination, "second", "result"), "payload")
}
