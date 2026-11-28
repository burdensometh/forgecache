package runner_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/retention"
	"forgecache/runner"
	"forgecache/spec"
)

type v1Fixture struct {
	Action    spec.ActionKey  `json:"action"`
	Tree      spec.TreeDigest `json:"tree"`
	Manifest  contract.Digest `json:"manifest"`
	CreatedNS int64           `json:"created_ns"`
	Pin       string          `json:"pin"`
}

func v1Plan() spec.Plan {
	return spec.Plan{
		Version:   1,
		Toolchain: "forgecache-sample-linux-v1",
		Actions: []spec.ActionSpec{{
			ID: "package", Input: ".",
			Command: []string{"/bin/sh", "-eu", "-c", "mkdir -p dist/empty; tr 'a-z' 'A-Z' < note.txt > dist/note.txt; printf '%s\\n' '#!/bin/sh' 'echo hello' > dist/run; chmod 0755 dist/run"},
			Outputs: []spec.OutputDeclaration{{Path: "dist", Kind: spec.OutputDirectory}},
		}},
	}
}

func v1Clock() time.Time {
	return time.Date(2026, time.November, 25, 0, 0, 0, 0, time.UTC)
}

// Explicit authoring entry point. Normal test runs only read a temporary copy.
func TestWriteV1Fixture(t *testing.T) {
	path := os.Getenv("FORGECACHE_WRITE_V1_DIR")
	if path == "" {
		t.Skip("set FORGECACHE_WRITE_V1_DIR to author a new fixture")
	}
	if err := os.Mkdir(path, 0755); err != nil {
		t.Fatal(err)
	}
	store, err := cache.Open(filepath.Join(path, "store"), 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	engine := runner.Engine{Store: store, Scratch: t.TempDir(), Now: v1Clock}
	result, err := engine.Run(ctx, runner.Request{
		Plan: v1Plan(), Source: "../testdata/v1/source", Jobs: 1,
	})
	if err != nil || result.Processes != 1 || result.CacheHits != 0 {
		t.Fatalf("generate %v: %v", result, err)
	}
	node := result.Actions[0]
	manager := retention.Manager{Store: store, Now: v1Clock}
	pin := "sample-pin"
	_, err = manager.Pin(ctx, pin, 300*24*time.Hour, []cache.Ref{{Kind: cache.Tree, Digest: node.Tree}})
	if err != nil {
		t.Fatal(err)
	}
	// The fixtures represent v1 records that predate independent log objects:
	// rewrite the index in the legacy embedded layout and drop the objects.
	downgradeRecordToV1(t, store, node.Key)
	if err := os.RemoveAll(filepath.Join(store.Root(), "logs")); err != nil {
		t.Fatal(err)
	}
	data, err := json.MarshalIndent(v1Fixture{
		Action: node.Key, Tree: node.Tree, Manifest: node.Manifest, CreatedNS: v1Clock().UnixNano(), Pin: pin,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "expected.json"), append(data, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
	// The fixtures represent v1 records that predate the store marker.
	if err := os.Remove(filepath.Join(store.Root(), "format")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

// downgradeRecordToV1 rewrites an action index entry in the legacy embedded
// log layout and removes the independent log objects, mimicking a store
// written before logs became objects of their own.
func downgradeRecordToV1(t *testing.T, store *cache.Store, key spec.ActionKey) {
	t.Helper()
	err := store.Update(context.Background(), func(tx *cache.Tx) error {
		record, err := tx.LoadAction(key)
		if err != nil {
			return err
		}
		legacy, err := cache.EncodeV1(record)
		if err != nil {
			return err
		}
		path := filepath.Join(store.Root(), "actions", string(key[:2]), string(key[2:]))
		if err := contract.WriteFile(path, legacy, 0600); err != nil {
			return err
		}
		for _, ref := range record.Roots() {
			if ref.Kind == cache.Log {
				if err := tx.DeleteObject(ref); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestV1LegacyFixtureReadWrite(t *testing.T) {
	const fixtureDir = "../testdata/v1"
	var expected v1Fixture
	data, err := os.ReadFile(filepath.Join(fixtureDir, "expected.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &expected); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	storeDir := filepath.Join(root, "store")
	copyV1Fixture(t, filepath.Join(fixtureDir, "store"), storeDir)
	store, err := cache.Open(storeDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	err = store.View(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadAction(expected.Action)
		if err != nil {
			return err
		}
		if record.Action.Tree != expected.Tree || record.Manifest != expected.Manifest ||
			record.CreatedNS != expected.CreatedNS {
			t.Fatalf("read v1 action %+v, want %+v", record, expected)
		}
		tree, err := tx.LoadTree(expected.Tree)
		if err != nil {
			return err
		}
		digest, err := tree.Digest()
		if err != nil || digest != expected.Tree {
			t.Fatalf("re-encode tree %q %v", digest, err)
		}
		manifest, err := tx.CheckResult(record, true)
		if err != nil {
			return err
		}
		if len(manifest.Entries) != 4 {
			t.Fatalf("wrong v1 output entries: %+v", manifest)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	manager := retention.Manager{Store: store, Now: v1Clock}
	leases, err := manager.List(ctx)
	if err != nil || len(leases) != 1 || leases[0].ID != expected.Pin || !leases[0].Active {
		t.Fatalf("legacy lease %+v: %v", leases, err)
	}

	engine := runner.Engine{Store: store, Scratch: filepath.Join(root, "scratch"), Now: v1Clock}
	request := runner.Request{
		Plan: v1Plan(), Source: filepath.Join(fixtureDir, "source"), Jobs: 1,
		Destination: filepath.Join(root, "warm"),
	}
	warm, err := engine.Run(ctx, request)
	if err != nil || warm.Processes != 0 || warm.CacheHits != 1 || warm.Actions[0].Key != expected.Action {
		t.Fatalf("v1 CLI engine lookup %+v: %v", warm, err)
	}
	path := filepath.Join(request.Destination, "package", "dist", "note.txt")
	contents, err := os.ReadFile(path)
	if err != nil || string(contents) != "FORGECACHE V1 FIXTURE\n" {
		t.Fatalf("v1 restored bytes %q: %v", contents, err)
	}
	storeRecord := filepath.Join("actions", string(expected.Action[:2]), string(expected.Action[2:]))
	recordPath := filepath.Join(storeDir, storeRecord)
	legacyBytes, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatal(err)
	}
	err = store.Update(ctx, func(tx *cache.Tx) error {
		return tx.DeleteAction(expected.Action)
	})
	if err != nil {
		t.Fatal(err)
	}
	request.Destination = filepath.Join(root, "rewritten")
	cold, err := engine.Run(ctx, request)
	if err != nil || cold.Processes != 1 || cold.Actions[0].Manifest != expected.Manifest {
		t.Fatalf("v1 write %+v: %v", cold, err)
	}
	// New executions publish the current record layout with independent log
	// objects rather than rewriting the legacy embedded form.
	newBytes, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(legacyBytes, newBytes) {
		t.Fatalf("rewritten index unexpectedly kept the legacy layout: %s", newBytes)
	}
	err = store.View(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadAction(expected.Action)
		if err != nil {
			return err
		}
		if record.Version != cache.RecordV2 || record.Manifest != expected.Manifest ||
			record.CreatedNS != expected.CreatedNS {
			t.Fatalf("rewritten record %+v", record)
		}
		if !reflect.DeepEqual(record.Stdout, *warm.Actions[0].Stdout) ||
			!reflect.DeepEqual(record.Stderr, *warm.Actions[0].Stderr) {
			t.Fatalf("rewritten record logs %+v %+v, v1 hit had %+v %+v",
				record.Stdout, record.Stderr, warm.Actions[0].Stdout, warm.Actions[0].Stderr)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The rewritten logs live as independent objects named by their content.
	stdoutDigest := cache.LogDigest(warm.Actions[0].Stdout.Bytes)
	if _, err := os.Stat(filepath.Join(storeDir, "logs", string(stdoutDigest[:2]), string(stdoutDigest[2:]))); err != nil {
		t.Fatalf("log object missing: %v", err)
	}
	// A hit on the current layout returns the same log bytes and truncation
	// meaning as the legacy v1 hit.
	request.Destination = filepath.Join(root, "warm-current")
	current, err := engine.Run(ctx, request)
	if err != nil || current.Processes != 0 || current.CacheHits != 1 {
		t.Fatalf("current layout lookup %+v: %v", current, err)
	}
	if !reflect.DeepEqual(current.Actions[0].Stdout, warm.Actions[0].Stdout) ||
		!reflect.DeepEqual(current.Actions[0].Stderr, warm.Actions[0].Stderr) {
		t.Fatalf("legacy and current hits disagree: %+v / %+v", warm.Actions[0], current.Actions[0])
	}
	warmFiles, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range warmFiles {
		names = append(names, entry.Name())
	}
	if !reflect.DeepEqual(names, []string{"empty", "note.txt", "run"}) {
		t.Fatalf("v1 output layout: %v", names)
	}
}

func copyV1Fixture(t *testing.T, source, destination string) {
	t.Helper()
	err := filepath.WalkDir(source, func(name string, item fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(source, name)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, relative)
		if item.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		data, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0600)
	})
	if err != nil {
		t.Fatal(err)
	}
}
