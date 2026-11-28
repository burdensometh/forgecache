package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/spec"
)

// TestCLIMigrateBindAndInspect seeds a v1-only store and walks it through
// bind, dry-run and real migration, and dual-generation inspection.
func TestCLIMigrateBindAndInspect(t *testing.T) {
	root := t.TempDir()
	cfg := filepath.Join(root, "config.json")
	if err := os.WriteFile(cfg, []byte(`{"version":1,"store":"store","scratch":"scratch"}`), 0600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	store, err := cache.Open(filepath.Join(root, "store"), 0)
	if err != nil {
		t.Fatal(err)
	}
	decls := []spec.OutputDeclaration{{Path: "output", Kind: spec.OutputFile}}
	action := spec.ActionSpec{ID: "one", Input: ".", Command: []string{"/bin/sh", "-c", "true"}, Outputs: decls}
	var keyV1, keyV2 spec.ActionKey
	var tree contract.Digest
	err = store.Update(ctx, func(tx *cache.Tx) error {
		digest, size, err := tx.PutBlob(strings.NewReader("payload"))
		if err != nil {
			return err
		}
		treeRef, err := tx.PutTree(inputs.Tree{Version: 1, Files: []inputs.File{{Path: "input", Blob: digest, Size: size}}})
		if err != nil {
			return err
		}
		manifestRef, err := tx.PutManifest(outputs.Manifest{
			Version: 1, Declarations: decls,
			Entries: []outputs.Entry{{Path: "output", Kind: spec.OutputFile, Blob: digest, Size: size}},
		})
		if err != nil {
			return err
		}
		tree = treeRef.Digest
		bound, err := spec.Bind(action, "test-linux-v1", tree, nil)
		if err != nil {
			return err
		}
		if keyV1, err = bound.KeyV1(); err != nil {
			return err
		}
		if keyV2, err = bound.KeyV2(); err != nil {
			return err
		}
		record := cache.CacheRecord{
			Version: contract.Version, Key: keyV1, Action: bound, Manifest: manifestRef.Digest,
			CreatedNS: 42, Stdout: cache.Log{Bytes: []byte{}}, Stderr: cache.Log{Bytes: []byte{}},
		}
		if err := tx.Publish(record); err != nil {
			return err
		}
		// A second v1 record is well-formed but its manifest is missing, so
		// it must never be upgraded into a hit.
		bad := record
		bad.Manifest = contract.Sum([]byte("absent"))
		bad.Action.Command = []string{"/bin/sh", "-c", "false"}
		badKey, err := bad.Action.KeyV1()
		if err != nil {
			return err
		}
		bad.Key = badKey
		data, err := contract.Marshal(bad)
		if err != nil {
			return err
		}
		path := filepath.Join(store.Root(), "actions", string(badKey[:2]), string(badKey[2:]))
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
		return os.WriteFile(path, data, 0600)
	})
	if err != nil {
		t.Fatal(err)
	}
	call := func(code int, args ...string) string {
		t.Helper()
		var stdout, stderr strings.Builder
		actual := Main(ctx, append([]string{"-config", cfg}, args...), &stdout, &stderr)
		if actual != code {
			t.Fatalf("%v exit %d, want %d: stdout=%s stderr=%s", args, actual, code, stdout.String(), stderr.String())
		}
		return stdout.String()
	}
	plan := filepath.Join(root, "plan.json")
	planJSON := fmt.Sprintf(`{"version":1,"toolchain":"test-linux-v1","actions":[{"id":"one","input":".","command":["/bin/sh","-c","true"],"outputs":[{"path":"output","kind":"file"}]}]}`)
	if err := os.WriteFile(plan, []byte(planJSON), 0600); err != nil {
		t.Fatal(err)
	}
	badPlan := filepath.Join(root, "bad-plan.json")
	badPlanJSON := fmt.Sprintf(`{"version":1,"toolchain":"test-linux-v1","actions":[{"id":"two","input":".","command":["/bin/sh","-c","false"],"outputs":[{"path":"output","kind":"file"}]}]}`)
	if err := os.WriteFile(badPlan, []byte(badPlanJSON), 0600); err != nil {
		t.Fatal(err)
	}
	// The damaged record is reported invalid, never present.
	if damaged := call(0, "bind", "-plan", badPlan, "-id", "two", "-tree", string(tree)); !strings.Contains(damaged, `"lookup":"invalid"`) {
		t.Fatalf("bind damaged record: %s", damaged)
	}
	bind := call(0, "bind", "-plan", plan, "-id", "one", "-tree", string(tree))
	if !strings.Contains(bind, `"lookup":"present-v1"`) ||
		!strings.Contains(bind, fmt.Sprintf(`"key":%q`, keyV2)) ||
		!strings.Contains(bind, fmt.Sprintf(`"key_v1":%q`, keyV1)) {
		t.Fatalf("bind before migration: %s", bind)
	}
	dry := call(0, "migrate", "-dry-run")
	if !strings.Contains(dry, `"dry_run":true,"scanned":2,"adopted":1,"present":0`) ||
		!strings.Contains(dry, `"invalid"`) {
		t.Fatalf("dry run: %s", dry)
	}
	if _, err := os.Stat(filepath.Join(root, "store", "actions2", string(keyV2[:2]), string(keyV2[2:]))); !os.IsNotExist(err) {
		t.Fatalf("dry run wrote the v2 index: %v", err)
	}
	migrated := call(0, "migrate")
	if !strings.Contains(migrated, `"scanned":2,"adopted":1,"present":0`) {
		t.Fatalf("migration: %s", migrated)
	}
	again := call(0, "migrate")
	if !strings.Contains(again, `"scanned":2,"adopted":0,"present":1`) {
		t.Fatalf("idempotent migration: %s", again)
	}
	bind = call(0, "bind", "-plan", plan, "-id", "one", "-tree", string(tree))
	if !strings.Contains(bind, `"lookup":"present"`) {
		t.Fatalf("bind after migration: %s", bind)
	}
	inspection := call(0, "inspect", "-action", string(keyV2))
	if !strings.Contains(inspection, `"action":{"version":2,"key":`+fmt.Sprintf("%q", keyV2)) {
		t.Fatalf("inspect v2: %s", inspection)
	}
	legacy := call(0, "inspect", "-action", string(keyV1))
	if !strings.Contains(legacy, `"action":{"version":1,"key":`+fmt.Sprintf("%q", keyV1)) {
		t.Fatalf("inspect v1: %s", legacy)
	}
	// The bad record stayed put and was never upgraded.
	var report struct {
		Invalid []struct {
			Key string `json:"key"`
		} `json:"invalid"`
	}
	if err := json.Unmarshal([]byte(migrated), &report); err != nil || len(report.Invalid) != 1 {
		t.Fatalf("migration invalid list %v: %v", report, err)
	}
}
