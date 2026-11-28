package retention_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/retention"
	"forgecache/runner"
	"forgecache/spec"
)

type fixture struct {
	store  *cache.Store
	engine runner.Engine
	root   string
}

func newFixture(t testing.TB) fixture {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.MkdirAll(filepath.Join(source, "input"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "input", "message.txt"), []byte("payload\n"), 0644); err != nil {
		t.Fatal(err)
	}
	store, err := cache.Open(filepath.Join(root, "store"), 0)
	if err != nil {
		t.Fatal(err)
	}
	return fixture{
		root:   root,
		store:  store,
		engine: runner.Engine{Store: store, Scratch: filepath.Join(root, "scratch")},
	}
}

func actionSpec() spec.ActionSpec {
	return spec.ActionSpec{
		ID: "build", Input: "input",
		Command: []string{"/bin/sh", "-eu", "-c", "printf artifact > result"},
		Outputs: []spec.OutputDeclaration{{Path: "result", Kind: spec.OutputFile}},
	}
}

func runOnce(t *testing.T, f fixture) runner.Receipt {
	t.Helper()
	req := runner.Request{
		Plan:   spec.Plan{Version: 1, Toolchain: "contract-linux-v1", Actions: []spec.ActionSpec{actionSpec()}},
		Source: filepath.Join(f.root, "source"), Jobs: 1,
	}
	receipt, err := f.engine.Run(context.Background(), req)
	if err != nil {
		t.Fatalf("seed run: %v: %+v", err, receipt)
	}
	return receipt
}

func blobPath(t *testing.T, store *cache.Store, digest contract.Digest) string {
	t.Helper()
	path := filepath.Join(store.Root(), "blobs", string(digest[:2]), string(digest[2:]))
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("blob %s not present: %v", digest, err)
	}
	return path
}

func loadRecord(t *testing.T, store *cache.Store, key spec.ActionKey) cache.CacheRecord {
	t.Helper()
	var record cache.CacheRecord
	err := store.View(context.Background(), func(tx *cache.Tx) error {
		var err error
		record, err = tx.LoadAction(key)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return record
}

// resultBlob resolves the digest and declared size of the action's output blob.
func resultBlob(t *testing.T, store *cache.Store, record cache.CacheRecord) (contract.Digest, int64) {
	t.Helper()
	var digest contract.Digest
	var size int64
	err := store.View(context.Background(), func(tx *cache.Tx) error {
		manifest, err := tx.LoadManifest(record.Manifest)
		if err != nil {
			return err
		}
		for _, entry := range manifest.Entries {
			if entry.Kind == spec.OutputFile {
				digest, size = entry.Blob, entry.Size
			}
		}
		return nil
	})
	if err != nil || digest == "" {
		t.Fatalf("resolve result blob: %v digest=%s", err, digest)
	}
	return digest, size
}

// TestEqualLengthTamperingOnlyFailsDeep pins the shallow/deep contract: a blob
// whose bytes change without changing its length passes type-and-size checks,
// so only a deep hash check may invalidate the record.
func TestEqualLengthTamperingOnlyFailsDeep(t *testing.T) {
	f := newFixture(t)
	receipt := runOnce(t, f)
	key := receipt.Actions[0].Key
	record := loadRecord(t, f.store, key)
	blobDigest, blobSize := resultBlob(t, f.store, record)
	path := blobPath(t, f.store, blobDigest)
	if info, err := os.Stat(path); err != nil || info.Size() != blobSize {
		t.Fatalf("blob size before tamper: %+v err=%v", info, err)
	}
	// "tampered" has the same 8-byte length as "artifact".
	if err := os.WriteFile(path, []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	err := f.store.View(ctx, func(tx *cache.Tx) error {
		shallow := tx.CheckRecord(record, false)
		if !shallow.Valid() {
			t.Fatalf("shallow check must accept equal-length bad bytes, got %v", shallow.Err)
		}
		deep := tx.CheckRecord(record, true)
		if deep.Status != cache.ResultInvalid || deep.Err == nil {
			t.Fatalf("deep check must invalidate equal-length bad bytes, got status=%s err=%v", deep.Status, deep.Err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Shallow collection cannot prove the bytes bad, so it plans no eviction.
	manager := retention.Manager{Store: f.store}
	shallowPlan, err := manager.Collect(ctx, retention.Policy{MaxActions: -1, Deep: false, DryRun: true})
	if err != nil || len(shallowPlan.Planned) != 0 {
		t.Fatalf("shallow collect on tampered equal-length blob: %+v: %v", shallowPlan, err)
	}
	deepPlan, err := manager.Collect(ctx, retention.Policy{MaxActions: -1, Deep: true, DryRun: true})
	if err != nil {
		t.Fatalf("deep collect: %v", err)
	}
	var actionDeletion bool
	for _, deletion := range deepPlan.Planned {
		if deletion.Kind == "action" && deletion.ID == string(key) && deletion.Reason == "invalid-result" {
			actionDeletion = true
		}
	}
	if !actionDeletion {
		t.Fatalf("deep collect must evict the invalid index, got %+v", deepPlan.Planned)
	}
}

// TestUnreadableBlobIsNotABadRecord pins the availability contract: permission
// and I/O errors are unreadable evidence, never a confirmed bad record. The
// index must be retained and collection/audit must stop rather than evict.
func TestUnreadableBlobIsNotABadRecord(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses file permissions; availability needs an unprivileged user")
	}
	f := newFixture(t)
	receipt := runOnce(t, f)
	key := receipt.Actions[0].Key
	record := loadRecord(t, f.store, key)
	blobDigest, _ := resultBlob(t, f.store, record)
	path := blobPath(t, f.store, blobDigest)
	if err := os.Chmod(path, 0000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0600) })

	ctx := context.Background()
	err := f.store.View(ctx, func(tx *cache.Tx) error {
		verdict := tx.CheckRecord(record, true)
		if verdict.Status != cache.ResultUnavailable {
			t.Fatalf("permission failure must be unavailable, got %s (%v)", verdict.Status, verdict.Err)
		}
		if errors.Is(verdict.Err, contract.ErrCorrupt) {
			t.Fatalf("permission failure must not be classified corrupt: %v", verdict.Err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Collection cannot explain the retained closure and must stop applying.
	manager := retention.Manager{Store: f.store}
	report, err := manager.Collect(ctx, retention.Policy{MaxActions: -1, Deep: true})
	if err == nil {
		t.Fatalf("collect must stop on an unreadable retained leaf, got report %+v", report)
	}
	for _, applied := range report.Applied {
		if applied.Kind == "action" && applied.ID == string(key) {
			t.Fatalf("unavailable index must not be evicted: %+v", report.Applied)
		}
	}

	// Audit must surface a hard error rather than count the action invalid.
	audit, err := manager.AuditWith(ctx, retention.AuditOptions{Deep: true})
	if err == nil {
		t.Fatalf("audit must fail when retained evidence is unreadable")
	}
	if audit.InvalidActions != 0 {
		t.Fatalf("unreadable evidence is not an invalid action, got %d issues=%+v", audit.InvalidActions, audit.Issues)
	}
}

// TestUnreadableEvidenceStopsAuditBeforeAttribution pins that an audit never
// folds permission or I/O failures into the invalid-record issue list. The
// stored facts are unknown, so the whole audit must abort.
func TestUnreadableEvidenceStopsAuditBeforeAttribution(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses file permissions; availability needs an unprivileged user")
	}
	f := newFixture(t)
	receipt := runOnce(t, f)
	key := receipt.Actions[0].Key
	record := loadRecord(t, f.store, key)
	blobDigest, _ := resultBlob(t, f.store, record)
	path := blobPath(t, f.store, blobDigest)
	if err := os.Chmod(path, 0000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0600) })

	audit, err := retention.Manager{Store: f.store}.AuditWith(context.Background(), retention.AuditOptions{Deep: true})
	if err == nil {
		t.Fatalf("audit must abort on an unreadable leaf, got healthy report: %+v", audit)
	}
	for _, issue := range audit.Issues {
		if issue.Kind == "action" {
			t.Fatalf("unreadable leaf must not be reported as an invalid action: %+v", issue)
		}
	}
}

// TestMissingLeafIsSameInvalidFactEverywhere verifies that the same stored
// fault (a missing leaf) is judged invalid by execution, collection and audit,
// and the concrete location is retained in every error.
func TestMissingLeafIsSameInvalidFactEverywhere(t *testing.T) {
	f := newFixture(t)
	receipt := runOnce(t, f)
	key := receipt.Actions[0].Key
	record := loadRecord(t, f.store, key)
	blobDigest, _ := resultBlob(t, f.store, record)

	ctx := context.Background()
	// First assert the shared transactional contract classifies it identically
	// at both depths.
	if err := os.Remove(blobPath(t, f.store, blobDigest)); err != nil {
		t.Fatal(err)
	}
	err := f.store.View(ctx, func(tx *cache.Tx) error {
		for _, deep := range []bool{false, true} {
			verdict := tx.CheckRecord(record, deep)
			if verdict.Status != cache.ResultInvalid || verdict.Err == nil {
				t.Fatalf("missing leaf must be invalid (deep=%v), got %+v", deep, verdict)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Execution treats the confirmed bad record as an invalid lookup and
	// re-executes rather than serving a hit.
	req := runner.Request{
		Plan:   spec.Plan{Version: 1, Toolchain: "contract-linux-v1", Actions: []spec.ActionSpec{actionSpec()}},
		Source: filepath.Join(f.root, "source"), Jobs: 1,
	}
	retry, err := f.engine.Run(ctx, req)
	if err != nil || retry.CacheHits != 0 || retry.Processes != 1 ||
		retry.Actions[0].Lookup != "invalid" {
		t.Fatalf("execution must re-run a missing-leaf record: %+v: %v", retry, err)
	}

	// A fresh store with the same fault lets audit and collection both observe
	// the invalid fact without the execution path having repaired it.
	f2 := newFixture(t)
	receipt2 := runOnce(t, f2)
	record2 := loadRecord(t, f2.store, receipt2.Actions[0].Key)
	blob2, _ := resultBlob(t, f2.store, record2)
	if err := os.Remove(blobPath(t, f2.store, blob2)); err != nil {
		t.Fatal(err)
	}
	manager := retention.Manager{Store: f2.store}
	collect, err := manager.Collect(ctx, retention.Policy{MaxActions: -1, Deep: true})
	if err != nil {
		t.Fatalf("confirmed invalid index must be collectable: %v", err)
	}
	var evicted bool
	for _, applied := range collect.Applied {
		if applied.Kind == "action" && applied.ID == string(receipt2.Actions[0].Key) &&
			applied.Reason == "invalid-result" {
			evicted = true
		}
	}
	if !evicted {
		t.Fatalf("missing leaf must evict the index, got %+v", collect.Applied)
	}

	f3 := newFixture(t)
	receipt3 := runOnce(t, f3)
	record3 := loadRecord(t, f3.store, receipt3.Actions[0].Key)
	blob3, _ := resultBlob(t, f3.store, record3)
	if err := os.Remove(blobPath(t, f3.store, blob3)); err != nil {
		t.Fatal(err)
	}
	audit, err := retention.Manager{Store: f3.store}.AuditWith(ctx, retention.AuditOptions{Deep: true})
	if err != nil {
		t.Fatalf("audit tolerates confirmed bad records as issues, got hard error: %v", err)
	}
	if audit.InvalidActions != 1 || len(audit.Issues) != 1 {
		t.Fatalf("audit must report one invalid action issue, got %+v", audit)
	}
	issue := audit.Issues[0]
	if issue.Kind != "action" || issue.ID != string(receipt3.Actions[0].Key) || issue.Error == "" {
		t.Fatalf("issue must locate the action and retain its concrete error, got %+v", issue)
	}
}

// TestActiveLeaseWithUnexplainableRootStopsApplication pins that collection
// never reclaims objects behind a live lease whose roots cannot be explained.
func TestActiveLeaseWithUnexplainableRootStopsApplication(t *testing.T) {
	f := newFixture(t)
	receipt := runOnce(t, f)
	record := loadRecord(t, f.store, receipt.Actions[0].Key)

	ctx := context.Background()
	manager := retention.Manager{Store: f.store}
	if _, err := manager.Pin(ctx, "hold", time.Hour,
		[]cache.Ref{{Kind: cache.Manifest, Digest: record.Manifest}}); err != nil {
		t.Fatal(err)
	}
	blobDigest, _ := resultBlob(t, f.store, record)
	if err := os.Remove(blobPath(t, f.store, blobDigest)); err != nil {
		t.Fatal(err)
	}

	report, err := manager.Collect(ctx, retention.Policy{MaxActions: 0})
	if err == nil {
		t.Fatalf("collection must stop when a retained root is unexplainable, got %+v", report)
	}
	if len(report.Applied) != 0 {
		t.Fatalf("no deletion may be committed when a lease root cannot be explained: %+v", report.Applied)
	}
}

// TestDeclarationConflictIsOneSharedFact verifies that a manifest whose
// declarations no longer match the action is classified invalid by the shared
// contract and reported consistently by audit and collection.
func TestDeclarationConflictIsOneSharedFact(t *testing.T) {
	f := newFixture(t)
	receipt := runOnce(t, f)
	key := receipt.Actions[0].Key
	record := loadRecord(t, f.store, key)
	blobDigest, blobSize := resultBlob(t, f.store, record)

	ctx := context.Background()
	// Publish a well-formed but differently declared manifest that still
	// references the same existing blob. It becomes an orphan object, which is
	// harmless for this assertion.
	var conflictDigest contract.Digest
	err := f.store.Update(ctx, func(tx *cache.Tx) error {
		manifest := outputs.Manifest{
			Version:      1,
			Declarations: []spec.OutputDeclaration{{Path: "renamed", Kind: spec.OutputFile}},
			Entries: []outputs.Entry{{
				Path: "renamed", Kind: spec.OutputFile, Blob: blobDigest, Size: blobSize,
			}},
		}
		ref, err := tx.PutManifest(manifest)
		if err != nil {
			return err
		}
		conflictDigest = ref.Digest
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Repoint the index at the conflicting manifest by rewriting its shard file
	// directly, since Publish correctly refuses to commit such a record.
	record.Manifest = conflictDigest
	data, err := contract.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	indexPath := filepath.Join(f.store.Root(), "actions", string(key[:2]), string(key[2:]))
	if err := os.WriteFile(indexPath, data, 0600); err != nil {
		t.Fatal(err)
	}

	err = f.store.View(ctx, func(tx *cache.Tx) error {
		verdict := tx.CheckRecord(record, true)
		if verdict.Status != cache.ResultInvalid || verdict.Err == nil {
			t.Fatalf("declaration conflict must be invalid, got %+v", verdict)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	manager := retention.Manager{Store: f.store}
	collect, err := manager.Collect(ctx, retention.Policy{MaxActions: -1, Deep: true, DryRun: true})
	if err != nil {
		t.Fatalf("collection should plan eviction for a confirmed bad index: %v", err)
	}
	var found bool
	for _, deletion := range collect.Planned {
		if deletion.Kind == "action" && deletion.ID == string(key) && deletion.Reason == "invalid-result" {
			found = true
		}
	}
	if !found {
		t.Fatalf("declaration conflict must plan an action eviction: %+v", collect.Planned)
	}

	audit, err := manager.AuditWith(ctx, retention.AuditOptions{Deep: true})
	if err != nil {
		t.Fatalf("audit reports bad records as issues rather than hard failing: %v", err)
	}
	if audit.InvalidActions != 1 {
		t.Fatalf("one invalid action expected, got %d (%+v)", audit.InvalidActions, audit.Issues)
	}
}
