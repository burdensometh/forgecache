package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIIngestPinInspectAndRestore(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "hello"), []byte("forge\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(root, "config.json")
	if err := os.WriteFile(cfg, []byte(`{"version":1,"store":"store","scratch":"scratch"}`), 0600); err != nil {
		t.Fatal(err)
	}
	call := func(code int, args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		actual := Main(context.Background(), append([]string{"-config", cfg}, args...), &stdout, &stderr)
		if actual != code {
			t.Fatalf("%v exit %d, want %d: stdout=%s stderr=%s", args, actual, code, stdout.String(), stderr.String())
		}
		return stdout.String()
	}
	result := call(0, "snapshot", "-source", source, "-pin", "fixture")
	var receipt snapshotReceipt
	if err := json.Unmarshal([]byte(result), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Files != 1 || receipt.Bytes != 6 || receipt.Lease == nil || !receipt.Tree.Valid() {
		t.Fatalf("snapshot receipt %+v", receipt)
	}
	tree := string(receipt.Tree)
	plan := filepath.Join(root, "plan.json")
	if err := os.WriteFile(plan, []byte(`{"version":1,"toolchain":"test","actions":[{"id":"one","input":".","command":["/bin/sh","-c","true"],"outputs":[]}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if output := call(0, "bind", "-plan", plan, "-id", "one", "-tree", tree); !strings.Contains(output, `"lookup":"miss"`) {
		t.Fatalf("bind output: %s", output)
	}
	if output := call(0, "inspect", "-tree", tree, "-deep"); !strings.Contains(output, `"path":"hello"`) {
		t.Fatalf("inspect output: %s", output)
	}
	out := filepath.Join(root, "restored")
	call(0, "restore", "-tree", tree, "-out", out)
	call(1, "restore", "-tree", tree, "-out", out)
	data, err := os.ReadFile(filepath.Join(out, "hello"))
	if err != nil || string(data) != "forge\n" {
		t.Fatalf("restore %q: %v", data, err)
	}
	if dry := call(0, "collect", "-grace", "0s", "-dry-run"); !strings.Contains(dry, `"referenced":2`) {
		t.Fatalf("protected roots: %s", dry)
	}
	if audit := call(0, "audit", "-deep", "-refs"); !strings.Contains(audit, `"owners":[{"kind":"lease","id":"fixture"}]`) {
		t.Fatalf("audit owners: %s", audit)
	}
	call(0, "unpin", "-id", "fixture")
	call(0, "collect", "-grace", "0s")
	call(1, "inspect", "-tree", tree)
	call(2, "inspect", "-tree", "not-valid")
}

func TestCLICheckpointResumeAndListing(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "hello"), []byte("forge\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(root, "config.json")
	if err := os.WriteFile(cfg, []byte(`{"version":1,"store":"store","scratch":"scratch"}`), 0600); err != nil {
		t.Fatal(err)
	}
	plan := filepath.Join(root, "plan.json")
	if err := os.WriteFile(plan, []byte(`{"version":1,"toolchain":"test","actions":[{"id":"one","input":".","command":["/bin/sh","-c","cp hello out"],"outputs":[{"path":"out","kind":"file"}]}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	call := func(code int, args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		actual := Main(context.Background(), append([]string{"-config", cfg}, args...), &stdout, &stderr)
		if actual != code {
			t.Fatalf("%v exit %d, want %d: stdout=%s stderr=%s", args, actual, code, stdout.String(), stderr.String())
		}
		return stdout.String()
	}
	cold := filepath.Join(root, "cold")
	if out := call(0, "run", "-plan", plan, "-source", source, "-checkpoint", "ci", "-out", cold); !strings.Contains(out, `"resumed":false`) || !strings.Contains(out, `"processes":1`) {
		t.Fatalf("cold: %s", out)
	}
	warm := filepath.Join(root, "warm")
	if out := call(0, "run", "-plan", plan, "-source", source, "-checkpoint", "ci", "-out", warm); !strings.Contains(out, `"resumed":true`) || !strings.Contains(out, `"processes":0`) {
		t.Fatalf("warm: %s", out)
	}
	if out := call(0, "checkpoints"); !strings.Contains(out, `"name":"ci"`) || !strings.Contains(out, `"complete":true`) {
		t.Fatalf("checkpoints: %s", out)
	}
	// A changed plan is refused with a non-zero exit.
	other := filepath.Join(root, "other.json")
	if err := os.WriteFile(other, []byte(`{"version":1,"toolchain":"test","actions":[{"id":"one","input":".","command":["/bin/sh","-c","printf changed > out"],"outputs":[{"path":"out","kind":"file"}]}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	call(1, "run", "-plan", other, "-source", source, "-checkpoint", "ci")
	// Reset makes the new plan run under the same name.
	if out := call(0, "run", "-plan", other, "-source", source, "-checkpoint", "ci", "-reset-checkpoint", "-out", filepath.Join(root, "reset")); !strings.Contains(out, `"processes":1`) {
		t.Fatalf("reset: %s", out)
	}
	call(0, "checkpoint-clear", "-name", "ci")
	if out := call(0, "checkpoints"); out != "[]\n" {
		t.Fatalf("cleared checkpoints: %q", out)
	}
	call(2, "run", "-plan", plan, "-source", source, "-reset-checkpoint")
}
