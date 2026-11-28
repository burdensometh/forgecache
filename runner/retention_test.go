package runner_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/outputs"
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
	if err != nil || !density.Healthy || density.ValidActions != 2 || density.Totals.Shared != 4 {
		t.Fatalf("density: %+v: %v", density, err)
	}

	preview, err := manager.Collect(ctx, retention.Policy{MaxActions: 1, DryRun: true})
	if err != nil || len(preview.Planned) != 1 || len(preview.Applied) != 0 {
		t.Fatalf("preview: %+v: %v", preview, err)
	}
	report, err := manager.Collect(ctx, retention.Policy{MaxActions: 1})
	if err != nil || len(report.Applied) != 1 || report.Applied[0].Reason != "action-capacity" ||
		report.Observed.Referenced != 4 {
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
	if err != nil || len(report.Applied) != 3 || report.Observed.Referenced != 2 {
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
	if err != nil || resumed.Observed.Referenced != 2 || len(resumed.Applied) != 2 {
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
	if err != nil || len(eviction.Applied) != 1 || eviction.Applied[0].Kind != "action" ||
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

// A tree or manifest written inside the grace window can share blobs with an
// older evicted record. Those blobs carry the old modification time and must
// still survive, otherwise the young record would be retained but incomplete.
func TestGraceWindowRetainsClosureOfFreshRecords(t *testing.T) {
	h := newHabitat(t)
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Stage an old orphan blob, then age it past the grace window on disk.
	payload := "shared payload\n"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
	old := filepath.Join(h.store.Root(), "blobs", digest[:2], digest[2:])
	if err := os.MkdirAll(filepath.Dir(old), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(old, []byte(payload), 0600); err != nil {
		t.Fatal(err)
	}
	stale := now.Add(-2 * time.Hour)
	if err := os.Chtimes(old, stale, stale); err != nil {
		t.Fatal(err)
	}

	// A fresh tree and manifest both reference that old blob.
	var tree inputs.Tree
	var manifest outputs.Manifest
	err := h.store.Update(ctx, func(tx *cache.Tx) error {
		blob, size, err := tx.PutBlob(strings.NewReader(payload))
		if err != nil {
			return err
		}
		treeRef, err := tx.PutTree(inputs.Tree{Version: 1, Files: []inputs.File{{Path: "input", Blob: blob, Size: size}}})
		if err != nil {
			return err
		}
		manifestRef, err := tx.PutManifest(outputs.Manifest{
			Version: 1, Declarations: []spec.OutputDeclaration{out("output")},
			Entries: []outputs.Entry{{Path: "output", Kind: spec.OutputFile, Blob: blob, Size: size}},
		})
		if err != nil {
			return err
		}
		tree, err = tx.LoadTree(treeRef.Digest)
		if err != nil {
			return err
		}
		manifest, err = tx.LoadManifest(manifestRef.Digest)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	manager := retention.Manager{Store: h.store, Now: func() time.Time { return now }}
	report, err := manager.Collect(ctx, retention.Policy{MaxActions: 0, OrphanGrace: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for _, deletion := range report.Applied {
		if deletion.Kind == "blob" {
			t.Fatalf("grace window removed a shared blob: %+v", report)
		}
	}
	// Both fresh records must still be inspectable and restorable.
	treeOut := filepath.Join(h.root, "tree-out")
	if err := inputs.Checkout(ctx, tree, treeOut, h.store.Reader(ctx)); err != nil {
		t.Fatalf("tree not restorable: %v", err)
	}
	verifyFile(t, filepath.Join(treeOut, "input"), payload)
	manifestOut := filepath.Join(h.root, "manifest-out")
	if err := outputs.Materialize(ctx, manifest, manifestOut, h.store.Reader(ctx)); err != nil {
		t.Fatalf("manifest not restorable: %v", err)
	}
	verifyFile(t, filepath.Join(manifestOut, "output"), payload)

	// Once the records themselves age past grace the blob may be reclaimed,
	// and a repeat run must not report it again after it is gone.
	later := now.Add(2 * time.Hour)
	manager.Now = func() time.Time { return later }
	aged, err := manager.Collect(ctx, retention.Policy{MaxActions: 0, OrphanGrace: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	blobsRemoved := 0
	for _, deletion := range aged.Applied {
		if deletion.Kind == "blob" {
			blobsRemoved++
		}
	}
	if blobsRemoved != 1 {
		t.Fatalf("aged grace should reclaim the blob once: %+v", aged)
	}
	again, err := manager.Collect(ctx, retention.Policy{MaxActions: 0, OrphanGrace: time.Hour})
	if err != nil || len(again.Applied) != 0 {
		t.Fatalf("repeat run reported removed objects: %+v: %v", again, err)
	}
}

func TestGraceDryRunMatchesApply(t *testing.T) {
	h := newHabitat(t)
	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	stale := now.Add(-2 * time.Hour)

	// Write an old blob that stays orphaned, plus a fresh tree that references
	// a different old blob. Only the truly unreferenced, aged blob may go.
	orphan := "orphan\n"
	shared := "shared\n"
	addOldBlob := func(payload string) string {
		t.Helper()
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
		path := filepath.Join(h.store.Root(), "blobs", digest[:2], digest[2:])
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, stale, stale); err != nil {
			t.Fatal(err)
		}
		return digest
	}
	orphanDigest := addOldBlob(orphan)
	sharedDigest := addOldBlob(shared)
	if err := h.store.Update(ctx, func(tx *cache.Tx) error {
		blob, size, err := tx.PutBlob(strings.NewReader(shared))
		if err != nil {
			return err
		}
		_, err = tx.PutTree(inputs.Tree{Version: 1, Files: []inputs.File{{Path: "input", Blob: blob, Size: size}}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	manager := retention.Manager{Store: h.store, Now: func() time.Time { return now }}
	policy := retention.Policy{MaxActions: 0, OrphanGrace: time.Hour}
	preview, err := manager.Collect(ctx, retention.Policy{
		MaxActions: policy.MaxActions, OrphanGrace: policy.OrphanGrace, DryRun: true,
	})
	if err != nil || len(preview.Planned) != 1 || preview.Planned[0].ID != orphanDigest {
		t.Fatalf("dry-run should plan only the aged orphan: %+v: %v", preview, err)
	}
	applied, err := manager.Collect(ctx, policy)
	if err != nil || len(applied.Applied) != 1 || applied.Applied[0].ID != orphanDigest {
		t.Fatalf("apply should match the preview: %+v: %v", applied, err)
	}
	// The aged blob backing the fresh tree must survive, so the tree stays
	// fully restorable. A repeat run must not report the already-deleted blob.
	sharedPath := filepath.Join(h.store.Root(), "blobs", sharedDigest[:2], sharedDigest[2:])
	if _, err := os.Stat(sharedPath); err != nil {
		t.Fatalf("grace-protected blob was reclaimed: %v", err)
	}
	again, err := manager.Collect(ctx, retention.Policy{
		MaxActions: policy.MaxActions, OrphanGrace: policy.OrphanGrace, DryRun: true,
	})
	if err != nil || len(again.Planned) != 0 {
		t.Fatalf("repeat run reported a removed object: %+v: %v", again, err)
	}
}
