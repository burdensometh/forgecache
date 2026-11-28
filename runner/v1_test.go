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
	// The fixture represents a store written by the previous tool: the index
	// record is converted to the historical v1 generation.
	keyV1 := rewriteIndexAsV1(t, store, node.Key)
	manager := retention.Manager{Store: store, Now: v1Clock}
	pin := "sample-pin"
	_, err = manager.Pin(ctx, pin, 300*24*time.Hour, []cache.Ref{{Kind: cache.Tree, Digest: node.Tree}})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.MarshalIndent(v1Fixture{
		Action: keyV1, Tree: node.Tree, Manifest: node.Manifest, CreatedNS: v1Clock().UnixNano(), Pin: pin,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "expected.json"), append(data, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
	// The fixtures represent v1 records that predate the store markers and
	// the v2 index generation.
	for _, name := range []string{"format", "format2"} {
		if err := os.Remove(filepath.Join(store.Root(), name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	if err := os.RemoveAll(filepath.Join(store.Root(), "actions2")); err != nil {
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
	recordPath := filepath.Join(storeDir, "actions", string(expected.Action[:2]), string(expected.Action[2:]))
	originalV1, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatal(err)
	}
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

	// The same action semantics produce distinct v1 and v2 identities.
	plan := v1Plan()
	bound, err := spec.Bind(plan.Actions[0], plan.Toolchain, expected.Tree, nil)
	if err != nil {
		t.Fatal(err)
	}
	keyV1, err := bound.KeyV1()
	if err != nil || keyV1 != expected.Action {
		t.Fatalf("v1 key %q, want %q: %v", keyV1, expected.Action, err)
	}
	keyV2, err := bound.KeyV2()
	if err != nil || keyV2 == keyV1 {
		t.Fatalf("v2 key %q must differ from v1 %q: %v", keyV2, keyV1, err)
	}

	engine := runner.Engine{Store: store, Scratch: filepath.Join(root, "scratch"), Now: v1Clock}
	request := runner.Request{
		Plan: plan, Source: filepath.Join(fixtureDir, "source"), Jobs: 1,
		Destination: filepath.Join(root, "warm"),
	}
	warm, err := engine.Run(ctx, request)
	if err != nil || warm.Processes != 0 || warm.CacheHits != 1 ||
		warm.Actions[0].Key != keyV2 || warm.Actions[0].Lookup != "adopted" {
		t.Fatalf("v1 adoption %+v: %v", warm, err)
	}
	path := filepath.Join(request.Destination, "package", "dist", "note.txt")
	contents, err := os.ReadFile(path)
	if err != nil || string(contents) != "FORGECACHE V1 FIXTURE\n" {
		t.Fatalf("v1 restored bytes %q: %v", contents, err)
	}
	// Adoption never rewrites the historical v1 record bytes.
	if current, err := os.ReadFile(recordPath); err != nil || !bytes.Equal(originalV1, current) {
		t.Fatalf("v1 record changed on disk: %v", err)
	}
	// The adopted v2 record addresses the same artifact as the v1 original.
	v2RecordPath := filepath.Join(storeDir, "actions2", string(keyV2[:2]), string(keyV2[2:]))
	adoptedBytes, err := os.ReadFile(v2RecordPath)
	if err != nil {
		t.Fatal(err)
	}
	err = store.View(ctx, func(tx *cache.Tx) error {
		record, err := tx.LoadActionV2(keyV2)
		if err != nil {
			return err
		}
		if record.Manifest != expected.Manifest || record.CreatedNS != expected.CreatedNS {
			t.Fatalf("adopted v2 record %+v, want manifest %s created %d", record, expected.Manifest, expected.CreatedNS)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The next run is served by the v2 index.
	rewarm, err := engine.Run(ctx, runner.Request{Plan: plan, Source: request.Source, Jobs: 1})
	if err != nil || rewarm.Processes != 0 || rewarm.Actions[0].Lookup != "hit" {
		t.Fatalf("v2 hit %+v: %v", rewarm, err)
	}
	// Losing the v2 record re-derives identical bytes from the v1 original.
	err = store.Update(ctx, func(tx *cache.Tx) error {
		return tx.DeleteActionV2(keyV2)
	})
	if err != nil {
		t.Fatal(err)
	}
	readopt, err := engine.Run(ctx, runner.Request{Plan: plan, Source: request.Source, Jobs: 1})
	if err != nil || readopt.Processes != 0 || readopt.Actions[0].Lookup != "adopted" {
		t.Fatalf("re-adoption %+v: %v", readopt, err)
	}
	if current, err := os.ReadFile(v2RecordPath); err != nil || !bytes.Equal(adoptedBytes, current) {
		t.Fatalf("re-adoption wrote different v2 bytes: %v", err)
	}
	// With both index records gone, a cold run re-executes and writes only
	// the v2 index; the historical v1 record is not recreated.
	err = store.Update(ctx, func(tx *cache.Tx) error {
		if err := tx.DeleteAction(expected.Action); err != nil {
			return err
		}
		return tx.DeleteActionV2(keyV2)
	})
	if err != nil {
		t.Fatal(err)
	}
	request.Destination = filepath.Join(root, "rewritten")
	cold, err := engine.Run(ctx, request)
	if err != nil || cold.Processes != 1 || cold.Actions[0].Manifest != expected.Manifest {
		t.Fatalf("cold rewrite %+v: %v", cold, err)
	}
	if _, err := os.Stat(recordPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("v1 record was recreated: %v", err)
	}
	if current, err := os.ReadFile(v2RecordPath); err != nil || !bytes.Equal(adoptedBytes, current) {
		t.Fatalf("v2 index did not round-trip byte for byte: %v", err)
	}
	// The store markers: the v1 layout keeps its exact bytes for old tools,
	// and the v2 marker explicitly identifies the new index generation.
	format, err := os.ReadFile(filepath.Join(storeDir, "format"))
	if err != nil {
		t.Fatal(err)
	}
	const wantV1Layout = `{"version":1,"blob_address":"sha256","action_address":"forgecache/action/v1","tree_address":"forgecache/tree/v1","manifest_address":"forgecache/outputs/v1","sharding":"hex-prefix-2"}`
	if string(format) != wantV1Layout {
		t.Fatalf("v1 layout marker %s", format)
	}
	format2, err := os.ReadFile(filepath.Join(storeDir, "format2"))
	if err != nil {
		t.Fatal(err)
	}
	const wantV2Layout = `{"version":2,"action_address":"forgecache/action/v2","action_index":"actions2","sharding":"hex-prefix-2"}`
	if string(format2) != wantV2Layout {
		t.Fatalf("v2 layout marker %s", format2)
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
