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
