package cache

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/spec"
)

func TestVerifierHashesUniqueBlobsOnce(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "store"), 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("shared payload that is larger than the other records")
	var records []CacheRecord
	err = store.Update(ctx, func(tx *Tx) error {
		digest, size, err := tx.PutBlob(strings.NewReader(string(payload)))
		if err != nil {
			return err
		}
		treeRef, err := tx.PutTree(inputs.Tree{Version: 1, Files: []inputs.File{
			{Path: "input", Blob: digest, Size: size},
		}})
		if err != nil {
			return err
		}
		decls := []spec.OutputDeclaration{{Path: "output", Kind: spec.OutputFile}}
		manifestRef, err := tx.PutManifest(outputs.Manifest{Version: 1, Declarations: decls, Entries: []outputs.Entry{
			{Path: "output", Kind: spec.OutputFile, Blob: digest, Size: size},
		}})
		if err != nil {
			return err
		}
		for _, name := range []string{"first", "second"} {
			action := spec.ActionSpec{
				ID: "action-" + name, Input: "input",
				Command: []string{"/bin/sh", "-c", name},
				Outputs: decls,
			}
			bound, err := spec.Bind(action, "test", treeRef.Digest, nil)
			if err != nil {
				return err
			}
			key, err := bound.Key()
			if err != nil {
				return err
			}
			record := CacheRecord{
				Version: 1, Key: key, Action: bound, Manifest: manifestRef.Digest, CreatedNS: 1,
				Stdout: Log{Bytes: []byte{}}, Stderr: Log{Bytes: []byte{}},
			}
			if err := tx.Publish(record); err != nil {
				return err
			}
			records = append(records, record)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier := NewVerifier()
	err = store.View(ctx, func(tx *Tx) error {
		for _, record := range records {
			if _, err := verifier.CheckResult(tx, record, true); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Two actions share one input tree and one result manifest, and each
	// closure references the same blob under the same declared size. The
	// physical hash must happen once, not once per reference.
	if verifier.hashes != 1 {
		t.Fatalf("hashed %d blobs, want 1", verifier.hashes)
	}
}

func TestVerifierHonorsDistinctDeclaredSize(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "store"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var record CacheRecord
	err = store.Update(ctx, func(tx *Tx) error {
		blob, size, err := tx.PutBlob(strings.NewReader("payload"))
		if err != nil {
			return err
		}
		treeRef, err := tx.PutTree(inputs.Tree{Version: 1, Files: []inputs.File{
			{Path: "input", Blob: blob, Size: size},
		}})
		if err != nil {
			return err
		}
		// A manifest that reuses the address with a different declared size
		// must not inherit the earlier, size-specific hash conclusion.
		decls := []spec.OutputDeclaration{{Path: "output", Kind: spec.OutputFile}}
		manifestRef, err := tx.PutManifest(outputs.Manifest{Version: 1, Declarations: decls, Entries: []outputs.Entry{
			{Path: "output", Kind: spec.OutputFile, Blob: blob, Size: size + 1},
		}})
		if err != nil {
			return err
		}
		action := spec.ActionSpec{
			ID: "size-check", Input: "input",
			Command: []string{"/bin/sh", "-c", "true"}, Outputs: decls,
		}
		bound, err := spec.Bind(action, "test", treeRef.Digest, nil)
		if err != nil {
			return err
		}
		key, err := bound.Key()
		if err != nil {
			return err
		}
		record = CacheRecord{
			Version: 1, Key: key, Action: bound, Manifest: manifestRef.Digest, CreatedNS: 1,
			Stdout: Log{Bytes: []byte{}}, Stderr: Log{Bytes: []byte{}},
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier := NewVerifier()
	err = store.View(ctx, func(tx *Tx) error {
		_, err := verifier.CheckResult(tx, record, true)
		return err
	})
	if err == nil {
		t.Fatal("manifest with a mismatched declared size was accepted")
	}
}

func TestVerifierDoesNotRetainFailures(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")
	store, err := Open(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	verifier := NewVerifier()
	var digest contract.Digest
	var target string
	var size int64
	err = store.Update(ctx, func(tx *Tx) error {
		value, n, err := tx.PutBlob(strings.NewReader("artifact"))
		if err != nil {
			return err
		}
		digest, size = value, n
		target = filepath.Join(root, "blobs", string(digest[:2]), string(digest[2:]))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	check := func() error {
		return store.View(ctx, func(tx *Tx) error {
			return verifier.checkBlob(tx, digest, size)
		})
	}
	for i := 0; i < 2; i++ {
		if err := check(); err == nil {
			t.Fatalf("attempt %d accepted a corrupted blob", i)
		}
	}
	if verifier.hashes != 2 {
		t.Fatalf("hashed %d times, want 2 (failures must not be cached)", verifier.hashes)
	}
	if err := os.WriteFile(target, []byte("artifact"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := check(); err != nil {
		t.Fatalf("repaired blob was rejected: %v", err)
	}
	if verifier.hashes != 3 {
		t.Fatalf("hashed %d times, want 3", verifier.hashes)
	}
	if err := check(); err != nil {
		t.Fatalf("second success: %v", err)
	}
	if verifier.hashes != 3 {
		t.Fatalf("hashed %d times after a successful check, want 3", verifier.hashes)
	}
}

func TestVerifierSingleFlightUnderConcurrency(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")
	store, err := Open(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	verifier := NewVerifier()
	var digest contract.Digest
	var size int64
	err = store.Update(ctx, func(tx *Tx) error {
		value, n, err := tx.PutBlob(strings.NewReader(strings.Repeat("z", 1<<16)))
		digest, size = value, n
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 8
	var group sync.WaitGroup
	errs := make([]error, workers)
	start := make(chan struct{})
	for i := range errs {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			errs[i] = store.View(ctx, func(tx *Tx) error {
				return verifier.checkBlob(tx, digest, size)
			})
		}()
	}
	close(start)
	group.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d: %v", i, err)
		}
	}
	if verifier.hashes != 1 {
		t.Fatalf("hashed %d blobs under concurrency, want 1", verifier.hashes)
	}
}
