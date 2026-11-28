package runner_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"forgecache/spec"
)

// execNode builds an action whose input contains a same-bytes pair: one file
// that is executable and one that is not. The expression reports what the
// checked-out tree looks like so the test can observe the restored bit.
func execNode(id string, exec bool) spec.ActionSpec {
	return spec.ActionSpec{
		ID: id, Input: "input", InputExec: exec,
		Command: []string{"/bin/sh", "-eu", "-c", `[ -x sibling ] && have=x || have=-; [ -x twin ] && twin=x || twin=-; printf '%s %s\n' "$have" "$twin" > result`},
		Outputs: []spec.OutputDeclaration{out("result")},
	}
}

func writeExecInput(t *testing.T, source string) {
	t.Helper()
	input := filepath.Join(source, "input")
	if err := os.WriteFile(filepath.Join(input, "sibling"), []byte("same\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(input, "twin"), []byte("same\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(input, "twin"), 0755); err != nil {
		t.Fatal(err)
	}
}

func TestInputExecutableBitSemantics(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	writeExecInput(t, h.source)

	// Same content, different executable bit under opt-in capture must differ
	// from one another, and both must differ from the default capture.
	legacyReq := request(h.source, execNode("build", false))
	bitReq := request(h.source, execNode("build", true))

	legacy, err := h.engine.Run(ctx, legacyReq)
	if err != nil {
		t.Fatal(err)
	}
	bit, err := h.engine.Run(ctx, bitReq)
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Processes != 1 || bit.Processes != 1 {
		t.Fatalf("cold runs: legacy %+v bit %+v", legacy, bit)
	}
	if legacy.Actions[0].Key == bit.Actions[0].Key {
		t.Fatal("opt-in identity matched the legacy identity")
	}
	if legacy.Actions[0].Tree == bit.Actions[0].Tree {
		t.Fatal("opt-in capture produced the same tree digest as the default")
	}

	// The legacy plan never observes the executable bit: both files check out
	// 0644, so the twin reads as non-executable.
	legacyOut := filepath.Join(h.root, "legacy")
	legacyReq.Destination = legacyOut
	if _, err := h.engine.Run(ctx, legacyReq); err != nil {
		t.Fatal(err)
	}
	verifyFile(t, filepath.Join(legacyOut, "build", "result"), "- -\n")

	// The opt-in plan observes the restored bit: only the twin was executable,
	// so only it checks out runnable.
	bitWarm := bitReq
	bitWarm.Destination = filepath.Join(h.root, "bit")
	warm, err := h.engine.Run(ctx, bitWarm)
	if err != nil || warm.CacheHits != 1 || warm.Processes != 0 {
		t.Fatalf("opt-in warm: %+v: %v", warm, err)
	}
	verifyFile(t, filepath.Join(bitWarm.Destination, "build", "result"), "- x\n")

	// A same-byte executable input must produce a distinct action identity from
	// its non-executable twin even though the tree records equal bytes.
	sibling := filepath.Join(h.source, "input", "sibling")
	beforeInfo, err := os.Stat(sibling)
	if err != nil {
		t.Fatal(err)
	}
	executedOnce := bit
	// Flip the bit on the same bytes and confirm a fresh identity and rerun.
	if err := os.Chmod(sibling, 0755); err != nil {
		t.Fatal(err)
	}
	flipped, err := h.engine.Run(ctx, bitReq)
	if err != nil {
		t.Fatal(err)
	}
	if flipped.Actions[0].Key == executedOnce.Actions[0].Key || flipped.Processes != 1 {
		t.Fatalf("exec-bit change did not change identity: %+v", flipped)
	}

	// Restoring mtime only must not change identity or trigger a rerun. Use a
	// distinct destination because the previous run published one already.
	touched := bitReq
	touched.Destination = filepath.Join(h.root, "touched")
	later := beforeInfo.ModTime().Add(2 * time.Hour)
	if err := os.Chtimes(sibling, later, later); err != nil {
		t.Fatal(err)
	}
	touchedResult, err := h.engine.Run(ctx, touched)
	if err != nil || touchedResult.Processes != 0 || touchedResult.CacheHits != 1 ||
		touchedResult.Actions[0].Key != flipped.Actions[0].Key {
		t.Fatalf("mtime touched identity: %+v: %v", touchedResult, err)
	}
}

// TestInputExecLegacyKeyUnchanged proves that a plan that does not opt in keeps
// the exact canonical bytes and action key of the original v1 contract.
func TestInputExecLegacyKeyUnchanged(t *testing.T) {
	action := spec.ActionSpec{
		ID: "one", Input: "src",
		Command: []string{"/bin/sh", "-c", "true"},
		Outputs: []spec.OutputDeclaration{},
	}
	tree := spec.TreeDigest("095d76e237390fdb579dfc55d622f1a74e146bd1ca4d399ed17c73b7835576a0")
	bound, err := spec.Bind(action, "forgecache-sample-linux-v1", tree, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := bound.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"version":1,"toolchain":"forgecache-sample-linux-v1","tree":"` + string(tree) + `","command":["/bin/sh","-c","true"],"work_dir":".","env":[],"timeout_ms":30000,"outputs":[],"dependencies":[]}`; string(data) != want {
		t.Fatalf("legacy canonical bytes changed:\n got %s\nwant %s", data, want)
	}

	opted := action
	opted.InputExec = true
	bound, err = spec.Bind(opted, "forgecache-sample-linux-v1", tree, nil)
	if err != nil {
		t.Fatal(err)
	}
	optedData, err := bound.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if string(optedData) == string(data) {
		t.Fatal("opting into executable semantics did not change the canonical action")
	}
}
