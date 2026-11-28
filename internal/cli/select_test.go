package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"forgecache/runner"
)

// TestCLISelectionBindMatchesRun proves the bind receipt reports the same key
// and lookup state that a run using a dependency selection produces, and that
// the derived projection manifest is retained rather than dropped.
func TestCLISelectionBindMatchesRun(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "input.txt"), []byte("seed\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(root, "config.json")
	if err := os.WriteFile(cfg, []byte(`{"version":1,"store":"store","scratch":"scratch","jobs":1}`), 0600); err != nil {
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
	plan := filepath.Join(root, "plan.json")
	planJSON := `{"version":1,"toolchain":"test","actions":[
		{"id":"producer","input":".","command":["/bin/sh","-eu","-c","mkdir -p out; printf a > out/one; printf b > out/two"],"outputs":[{"path":"out","kind":"directory"}]},
		{"id":"consumer","input":".","depends_on":["producer"],"select":{"producer":["out/one"]},"command":["/bin/sh","-eu","-c","cat \"$FORGECACHE_DEPS/producer/out/one\" > result"],"outputs":[{"path":"result","kind":"file"}]}
	]}`
	if err := os.WriteFile(plan, []byte(planJSON), 0600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "delivery")
	var receipt runner.Receipt
	if err := json.Unmarshal([]byte(call(0, "run", "-plan", plan, "-source", source, "-out", out)), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Processes != 2 || !receipt.Published {
		t.Fatalf("run: %+v", receipt)
	}
	var consumer, producer runner.ActionReceipt
	for _, item := range receipt.Actions {
		switch item.ID {
		case "consumer":
			consumer = item
		case "producer":
			producer = item
		}
	}
	bindOut := call(0, "bind", "-plan", plan, "-id", "consumer", "-tree", string(consumer.Tree),
		"-dependency", "producer="+string(producer.Manifest))
	var bound bindingReceipt
	if err := json.Unmarshal([]byte(bindOut), &bound); err != nil {
		t.Fatal(err)
	}
	if bound.Key != consumer.Key || bound.Lookup != "present" {
		t.Fatalf("bind disagrees with run: %+v vs %+v", bound, consumer)
	}
	if len(bound.Action.Dependencies) != 1 || len(bound.Action.Dependencies[0].Select) != 1 ||
		bound.Action.Dependencies[0].Select[0] != "out/one" {
		t.Fatalf("bind lost the selection: %+v", bound.Action.Dependencies)
	}
	// The derived projection must be a stored manifest, distinct from the
	// producer result, so the bind's lookup could validate it.
	if bound.Action.Dependencies[0].Manifest == producer.Manifest {
		t.Fatal("selection did not project the producer manifest")
	}
	if inspect := call(0, "inspect", "-manifest", string(bound.Action.Dependencies[0].Manifest), "-deep"); inspect == "" {
		t.Fatal("projection manifest is not stored")
	}
}
