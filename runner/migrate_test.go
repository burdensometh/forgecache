package runner_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/spec"
)

// rewriteIndexAsV1 converts the engine-written v2 record into the equivalent
// historical v1 record and removes the v2 one, simulating a store written by
// the previous tool. It returns the v1 action key.
func rewriteIndexAsV1(t *testing.T, store *cache.Store, keyV2 spec.ActionKey) spec.ActionKey {
	t.Helper()
	var keyV1 spec.ActionKey
	err := store.Update(context.Background(), func(tx *cache.Tx) error {
		record, err := tx.LoadActionV2(keyV2)
		if err != nil {
			return err
		}
		keyV1, err = record.Action.KeyV1()
		if err != nil {
			return err
		}
		legacy := cache.CacheRecord{
			Version: contract.Version, Key: keyV1, Action: record.Action, Manifest: record.Manifest,
			CreatedNS: record.CreatedNS, Stdout: record.Stdout, Stderr: record.Stderr,
		}
		if err := tx.Publish(legacy); err != nil {
			return err
		}
		return tx.DeleteActionV2(keyV2)
	})
	if err != nil {
		t.Fatal(err)
	}
	return keyV1
}

func indexRecordBytes(t *testing.T, store *cache.Store, dir string, key spec.ActionKey) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(store.Root(), dir, string(key[:2]), string(key[2:])))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func v1RecordBytes(t *testing.T, store *cache.Store, key spec.ActionKey) []byte {
	t.Helper()
	return indexRecordBytes(t, store, "actions", key)
}

func v2RecordBytes(t *testing.T, store *cache.Store, key spec.ActionKey) []byte {
	t.Helper()
	return indexRecordBytes(t, store, "actions2", key)
}

func TestEngineAdoptsValidatedV1Record(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := request(h.source, node("build", "printf artifact > output", out("output")))
	first, err := h.engine.Run(ctx, req)
	if err != nil || first.Processes != 1 {
		t.Fatalf("cold: %+v: %v", first, err)
	}
	keyV2 := first.Actions[0].Key
	manifest := first.Actions[0].Manifest
	keyV1 := rewriteIndexAsV1(t, h.store, keyV2)
	before := v1RecordBytes(t, h.store, keyV1)

	req.Destination = filepath.Join(h.root, "adopted")
	adopted, err := h.engine.Run(ctx, req)
	if err != nil || adopted.Processes != 0 || adopted.CacheHits != 1 ||
		adopted.Actions[0].Lookup != "adopted" || adopted.Actions[0].Key != keyV2 ||
		adopted.Actions[0].Manifest != manifest {
		t.Fatalf("adoption: %+v: %v", adopted, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "build", "output"), "artifact")
	if after := v1RecordBytes(t, h.store, keyV1); !bytes.Equal(before, after) {
		t.Fatal("adoption rewrote the historical v1 record")
	}
	// The adopted v2 record addresses the same artifact as its v1 origin.
	err = h.store.View(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadActionV2(keyV2)
		if err != nil {
			return err
		}
		origin, err := tx.LoadAction(keyV1)
		if err != nil {
			return err
		}
		if record.Manifest != origin.Manifest || record.CreatedNS != origin.CreatedNS {
			return fmt.Errorf("v2 record diverged from v1: %+v vs %+v", record, origin)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The published v2 index now serves the hit.
	warm, err := h.engine.Run(ctx, request(h.source, req.Plan.Actions...))
	if err != nil || warm.Processes != 0 || warm.Actions[0].Lookup != "hit" {
		t.Fatalf("v2 hit: %+v: %v", warm, err)
	}
}

func TestBadV1RecordIsNeverAdopted(t *testing.T) {
	for _, damage := range []string{"record", "blob"} {
		t.Run(damage, func(t *testing.T) {
			ctx := context.Background()
			h := newHabitat(t)
			req := request(h.source, node("build", "printf artifact > output", out("output")))
			first, err := h.engine.Run(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			keyV1 := rewriteIndexAsV1(t, h.store, first.Actions[0].Key)
			switch damage {
			case "record":
				path := filepath.Join(h.store.Root(), "actions", string(keyV1[:2]), string(keyV1[2:]))
				if err := os.WriteFile(path, []byte("garbage"), 0600); err != nil {
					t.Fatal(err)
				}
			case "blob":
				blob := contract.Sum([]byte("artifact"))
				path := filepath.Join(h.store.Root(), "blobs", string(blob[:2]), string(blob[2:]))
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			req.Destination = filepath.Join(h.root, "repaired")
			repaired, err := h.engine.Run(ctx, req)
			if err != nil || repaired.Processes != 1 || repaired.CacheHits != 0 ||
				repaired.Actions[0].Lookup != "invalid" {
				t.Fatalf("bad v1 record became a hit: %+v: %v", repaired, err)
			}
			verifyFile(t, filepath.Join(req.Destination, "build", "output"), "artifact")
		})
	}
}

func TestEngineAdoptsV1WhenV2RecordCorrupt(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := request(h.source, node("build", "printf artifact > output", out("output")))
	first, err := h.engine.Run(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	keyV2 := first.Actions[0].Key
	// Publish the equivalent v1 record alongside, then damage the v2 record.
	var keyV1 spec.ActionKey
	err = h.store.Update(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadActionV2(keyV2)
		if err != nil {
			return err
		}
		keyV1, err = record.Action.KeyV1()
		if err != nil {
			return err
		}
		return tx.Publish(cache.CacheRecord{
			Version: contract.Version, Key: keyV1, Action: record.Action, Manifest: record.Manifest,
			CreatedNS: record.CreatedNS, Stdout: record.Stdout, Stderr: record.Stderr,
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(h.store.Root(), "actions2", string(keyV2[:2]), string(keyV2[2:]))
	if err := os.WriteFile(path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	req.Destination = filepath.Join(h.root, "repaired")
	repaired, err := h.engine.Run(ctx, req)
	if err != nil || repaired.Processes != 0 || repaired.CacheHits != 1 ||
		repaired.Actions[0].Lookup != "adopted" {
		t.Fatalf("repair from v1: %+v: %v", repaired, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "build", "output"), "artifact")
	// The corrupt v2 record was converged on the validated v1 content.
	err = h.store.View(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadActionV2(keyV2)
		if err != nil {
			return err
		}
		if record.Manifest != first.Actions[0].Manifest {
			return fmt.Errorf("v2 record manifest %s, want %s", record.Manifest, first.Actions[0].Manifest)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestMigrateActionsAdoptsValidRecordsOnly(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	one := node("one", "printf first > one.txt", out("one.txt"))
	two := node("two", "printf second > two.txt", out("two.txt"))
	result, err := h.engine.Run(ctx, request(h.source, one, two))
	if err != nil || result.Processes != 2 {
		t.Fatalf("cold: %+v: %v", result, err)
	}
	keysV2 := make(map[string]spec.ActionKey)
	keysV1 := make(map[string]spec.ActionKey)
	for _, action := range result.Actions {
		keysV2[action.ID] = action.Key
		keysV1[action.ID] = rewriteIndexAsV1(t, h.store, action.Key)
	}
	// Damage the second record's result closure beyond adoption.
	blob := contract.Sum([]byte("second"))
	if err := os.Remove(filepath.Join(h.store.Root(), "blobs", string(blob[:2]), string(blob[2:]))); err != nil {
		t.Fatal(err)
	}
	before := v1RecordBytes(t, h.store, keysV1["one"])

	dry, err := h.store.MigrateActions(ctx, true, nil)
	if err != nil || !dry.DryRun || dry.Scanned != 2 || dry.Adopted != 1 || dry.Present != 0 || len(dry.Invalid) != 1 {
		t.Fatalf("dry run: %+v: %v", dry, err)
	}
	verifyStoreMissing(t, h.store, keysV2["one"])

	report, err := h.store.MigrateActions(ctx, false, nil)
	if err != nil || report.Scanned != 2 || report.Adopted != 1 || report.Present != 0 || len(report.Invalid) != 1 {
		t.Fatalf("migration: %+v: %v", report, err)
	}
	if report.Invalid[0].Key != keysV1["two"] {
		t.Fatalf("invalid record %+v, want %s", report.Invalid[0], keysV1["two"])
	}
	// The adopted v2 record addresses the same artifact as its v1 origin.
	err = h.store.View(ctx, func(tx *cache.Tx) error {
		origin, err := tx.LoadAction(keysV1["one"])
		if err != nil {
			return err
		}
		record, err := tx.LoadActionV2(keysV2["one"])
		if err != nil {
			return err
		}
		if record.Manifest != origin.Manifest || record.CreatedNS != origin.CreatedNS {
			return fmt.Errorf("v2 record diverged from v1: %+v vs %+v", record, origin)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The damaged record was not upgraded and the historical bytes are intact.
	verifyStoreMissing(t, h.store, keysV2["two"])
	if after := v1RecordBytes(t, h.store, keysV1["one"]); !bytes.Equal(before, after) {
		t.Fatal("migration rewrote the historical v1 record")
	}
	// A re-run finds the v2 index already present and adopts nothing more.
	again, err := h.store.MigrateActions(ctx, false, nil)
	if err != nil || again.Adopted != 0 || again.Present != 1 || len(again.Invalid) != 1 {
		t.Fatalf("idempotent re-run: %+v: %v", again, err)
	}
}

func TestMigrateActionsResumesAfterInterruption(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	var actions []spec.ActionSpec
	for i := 0; i < 3; i++ {
		actions = append(actions, node(fmt.Sprintf("task-%d", i),
			fmt.Sprintf("printf value-%d > out-%d", i, i), out(fmt.Sprintf("out-%d", i))))
	}
	result, err := h.engine.Run(ctx, request(h.source, actions...))
	if err != nil || result.Processes != 3 {
		t.Fatalf("cold: %+v: %v", result, err)
	}
	v1keys := make(map[spec.ActionKey]spec.ActionKey)
	for _, action := range result.Actions {
		v1keys[action.Key] = rewriteIndexAsV1(t, h.store, action.Key)
	}
	cut := errors.New("stop migration")
	calls := 0
	partial, err := h.store.MigrateActions(ctx, false, func(spec.ActionKey) error {
		calls++
		if calls > 1 {
			return cut
		}
		return nil
	})
	if !errors.Is(err, cut) || partial.Adopted != 1 {
		t.Fatalf("partial migration: %+v: %v", partial, err)
	}
	// The restart keeps the committed adoption and completes the rest.
	rest, err := h.store.MigrateActions(ctx, false, nil)
	if err != nil || rest.Adopted != 2 || rest.Present != 1 || len(rest.Invalid) != 0 {
		t.Fatalf("resumed migration: %+v: %v", rest, err)
	}
	err = h.store.View(ctx, func(tx *cache.Tx) error {
		for keyV2, keyV1 := range v1keys {
			origin, err := tx.LoadAction(keyV1)
			if err != nil {
				return err
			}
			record, err := tx.LoadActionV2(keyV2)
			if err != nil {
				return err
			}
			if record.Manifest != origin.Manifest || record.CreatedNS != origin.CreatedNS {
				return fmt.Errorf("v2 record %s diverged from v1 %s", keyV2, keyV1)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	final, err := h.store.MigrateActions(ctx, false, nil)
	if err != nil || final.Adopted != 0 || final.Present != 3 || len(final.Invalid) != 0 {
		t.Fatalf("converged re-run: %+v: %v", final, err)
	}
}

func TestMigrateActionsKeepsExistingV2Record(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := request(h.source, node("build", "printf artifact > output", out("output")))
	first, err := h.engine.Run(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	keyV2 := first.Actions[0].Key
	// A valid v1 record addresses a different artifact for the same action,
	// as if history had recorded another result. The live v2 index must win.
	var keyV1 spec.ActionKey
	var altManifest contract.Digest
	err = h.store.Update(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadActionV2(keyV2)
		if err != nil {
			return err
		}
		digest, size, err := tx.PutBlob(strings.NewReader("different"))
		if err != nil {
			return err
		}
		ref, err := tx.PutManifest(outputs.Manifest{
			Version: 1, Declarations: record.Action.Outputs,
			Entries: []outputs.Entry{{Path: "output", Kind: spec.OutputFile, Blob: digest, Size: size}},
		})
		if err != nil {
			return err
		}
		altManifest = ref.Digest
		keyV1, err = record.Action.KeyV1()
		if err != nil {
			return err
		}
		return tx.Publish(cache.CacheRecord{
			Version: contract.Version, Key: keyV1, Action: record.Action, Manifest: altManifest,
			CreatedNS: record.CreatedNS, Stdout: cache.Log{Bytes: []byte{}}, Stderr: cache.Log{Bytes: []byte{}},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if altManifest == first.Actions[0].Manifest {
		t.Fatal("test requires distinct manifests")
	}
	report, err := h.store.MigrateActions(ctx, false, nil)
	if err != nil || report.Adopted != 0 || report.Present != 1 || len(report.Invalid) != 0 {
		t.Fatalf("migration over a live v2 record: %+v: %v", report, err)
	}
	err = h.store.View(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadActionV2(keyV2)
		if err != nil {
			return err
		}
		if record.Manifest != first.Actions[0].Manifest {
			return fmt.Errorf("v2 record rewritten to %s", record.Manifest)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The engine serves the v2 result, not the divergent v1 one.
	req.Destination = filepath.Join(h.root, "warm")
	warm, err := h.engine.Run(ctx, req)
	if err != nil || warm.Processes != 0 || warm.Actions[0].Lookup != "hit" {
		t.Fatalf("v2 hit: %+v: %v", warm, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "build", "output"), "artifact")
}
