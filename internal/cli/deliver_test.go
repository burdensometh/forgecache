package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"forgecache/internal/contract"
	"forgecache/runner"
	"forgecache/spec"
)

// seedApprovedStore runs a two-action plan once so the store holds approved
// action records, then returns the plan and source paths.
func seedApprovedStore(t *testing.T, root string) (planPath, source string) {
	t.Helper()
	source = filepath.Join(root, "source")
	if err := os.MkdirAll(filepath.Join(source, "src"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "src", "hello.c"),
		[]byte("int main(void){return 0;}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	plan := spec.Plan{
		Version:   1,
		Toolchain: "cli-deliver-v1",
		Actions: []spec.ActionSpec{
			{
				ID: "build", Input: "src",
				Command: []string{"/bin/sh", "-eu", "-c", "mkdir -p out; cp hello.c out/hello.c"},
				Outputs: []spec.OutputDeclaration{{Path: "out", Kind: spec.OutputDirectory}},
			},
			{
				ID: "note", Input: "src", DependsOn: []string{"build"},
				Command: []string{"/bin/sh", "-eu", "-c",
					"mkdir -p dist; cp \"$FORGECACHE_DEPS/build/out/hello.c\" dist/hello.c; printf done > dist/done"},
				Outputs: []spec.OutputDeclaration{{Path: "dist", Kind: spec.OutputDirectory}},
			},
		},
	}
	data, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	planPath = filepath.Join(root, "plan.json")
	if err := os.WriteFile(planPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	return planPath, source
}

func TestCLIDeliverReusesWithoutProcesses(t *testing.T) {
	root := t.TempDir()
	cfg := filepath.Join(root, "config.json")
	if err := os.WriteFile(cfg, []byte(`{"version":1,"store":"store","scratch":"scratch"}`), 0600); err != nil {
		t.Fatal(err)
	}
	planPath, source := seedApprovedStore(t, root)
	call := func(code int, args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		actual := Main(context.Background(), append([]string{"-config", cfg}, args...), &stdout, &stderr)
		if actual != code {
			t.Fatalf("%v exit %d want %d: stdout=%s stderr=%s", args, actual, code, stdout.String(), stderr.String())
		}
		return stdout.String()
	}

	cold := call(0, "run", "-plan", planPath, "-source", source, "-out", filepath.Join(root, "cold"))
	var runReceipt runner.Receipt
	if err := json.Unmarshal([]byte(cold), &runReceipt); err != nil {
		t.Fatal(err)
	}
	if runReceipt.Processes != 2 {
		t.Fatalf("seed run processes=%d", runReceipt.Processes)
	}

	storeRoot := filepath.Join(root, "store")
	before := fingerprintTree(t, storeRoot)
	out := filepath.Join(root, "delivered")
	warm := call(0, "deliver", "-plan", planPath, "-source", source, "-out", out)
	var receipt runner.Receipt
	if err := json.Unmarshal([]byte(warm), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Processes != 0 || receipt.CacheHits != 2 || !receipt.Published ||
		len(receipt.Actions) != 2 || receipt.Status != "success" {
		t.Fatalf("deliver receipt: %+v", receipt)
	}
	for _, action := range receipt.Actions {
		if action.Status != runner.StatusHit {
			t.Fatalf("action %s not a hit: %+v", action.ID, action)
		}
	}
	if after := fingerprintTree(t, storeRoot); after != before {
		t.Fatalf("deliver mutated the store")
	}
	if data, err := os.ReadFile(filepath.Join(out, "note", "dist", "done")); err != nil || string(data) != "done" {
		t.Fatalf("delivered artifact: %q %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(out, "build", "out", "hello.c")); err != nil {
		t.Fatalf("upstream artifact missing: %v", err)
	}

	// Re-delivering onto an existing destination is a conflict.
	call(1, "deliver", "-plan", planPath, "-source", source, "-out", out)

	// Verify-only delivery emits a receipt and publishes nothing.
	verifyOnly := call(0, "deliver", "-plan", planPath, "-source", source)
	if !strings.Contains(verifyOnly, `"published":false`) ||
		!strings.Contains(verifyOnly, `"processes":0`) {
		t.Fatalf("verify-only receipt: %s", verifyOnly)
	}
}

func TestCLIDeliverReportsUnavailableAndLeavesDestinationAbsent(t *testing.T) {
	root := t.TempDir()
	cfg := filepath.Join(root, "config.json")
	if err := os.WriteFile(cfg, []byte(`{"version":1,"store":"store","scratch":"scratch"}`), 0600); err != nil {
		t.Fatal(err)
	}
	planPath, source := seedApprovedStore(t, root)
	call := func(code int, args ...string) (string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		actual := Main(context.Background(), append([]string{"-config", cfg}, args...), &stdout, &stderr)
		if actual != code {
			t.Fatalf("%v exit %d want %d: stdout=%s stderr=%s", args, actual, code, stdout.String(), stderr.String())
		}
		return stdout.String(), stderr.String()
	}
	call(0, "run", "-plan", planPath, "-source", source)

	// Make the plan un-reusable by changing its toolchain, which changes every
	// action key; the store then has no matching approved records.
	plan, err := os.ReadFile(planPath)
	if err != nil {
		t.Fatal(err)
	}
	rewritten := strings.Replace(string(plan), "cli-deliver-v1", "cli-deliver-v2", 1)
	if err := os.WriteFile(planPath, []byte(rewritten), 0600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "blocked-out")
	stdout, stderr := call(1, "deliver", "-plan", planPath, "-source", source, "-out", out)
	if !strings.Contains(stdout, `"status":"unavailable"`) ||
		!strings.Contains(stderr, "cannot be reused") {
		t.Fatalf("expected unavailable receipt, stdout=%s stderr=%s", stdout, stderr)
	}
	var receipt runner.Receipt
	if err := json.Unmarshal([]byte(stdout), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Processes != 0 || receipt.Published || receipt.CacheHits != 0 {
		t.Fatalf("failed delivery receipt: %+v", receipt)
	}
	unavailable, blocked := 0, 0
	for _, action := range receipt.Actions {
		switch action.Status {
		case runner.StatusUnavailable:
			unavailable++
		case runner.StatusBlocked:
			blocked++
		default:
			t.Fatalf("action %s should be unavailable or blocked: %+v", action.ID, action)
		}
	}
	if unavailable == 0 {
		t.Fatalf("expected at least one unavailable action: %+v", receipt.Actions)
	}
	if blocked == 0 {
		t.Fatalf("expected the downstream action to be blocked: %+v", receipt.Actions)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("destination must not exist, got %v", err)
	}
}

func TestCLIDeliverRejectsBadFlags(t *testing.T) {
	root := t.TempDir()
	cfg := filepath.Join(root, "config.json")
	if err := os.WriteFile(cfg, []byte(`{"version":1,"store":"store","scratch":"scratch"}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"deliver"},
		{"deliver", "-plan", "missing.json", "-source", root, "-jobs", "0"},
		{"deliver", "-plan", "missing.json", "-source", root, "-jobs", "129"},
	} {
		var stdout, stderr bytes.Buffer
		if code := Main(context.Background(), append([]string{"-config", cfg}, args...), &stdout, &stderr); code != 2 {
			t.Fatalf("%v exit %d, want 2: %s", args, code, stderr.String())
		}
	}
}

func fingerprintTree(t *testing.T, root string) string {
	t.Helper()
	combined := ""
	err := filepath.WalkDir(root, func(name string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(root, name)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		combined += relative + ":" + string(contract.Sum(data)) + "\n"
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return combined
}
