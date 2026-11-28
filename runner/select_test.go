package runner_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"forgecache/runner"
	"forgecache/spec"
)

// produceTwo writes a declared directory containing two files, then a
// consumer that only selects one of them. The producer is intentionally
// non-deterministic in the unselected file so a rerun always changes it.
func produceTwo(t *testing.T) (spec.ActionSpec, spec.ActionSpec) {
	t.Helper()
	producer := node("producer", `mkdir -p build
printf 'selected' > build/wanted.txt
printf '%s' "$UNSELECTED" > build/other.txt`, spec.OutputDeclaration{Path: "build", Kind: spec.OutputDirectory})
	producer.Env = map[string]string{"UNSELECTED": "one"}
	consumer := node("consumer", `cat "$FORGECACHE_DEPS/producer/build/wanted.txt" > result`, out("result"))
	consumer.DependsOn = []string{"producer"}
	consumer.Selects = map[string][]string{"producer": {"build/wanted.txt"}}
	return producer, consumer
}

func TestSelectionIsolatesUnselectedProducerChanges(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	producer, consumer := produceTwo(t)
	req := request(h.source, producer, consumer)
	req.Destination = filepath.Join(h.root, "cold")

	cold, err := h.engine.Run(ctx, req)
	if err != nil || cold.Processes != 2 || cold.CacheHits != 0 {
		t.Fatalf("cold: %+v, %v", cold, err)
	}
	consumerKey := cold.Actions[1].Key
	verifyFile(t, filepath.Join(req.Destination, "consumer", "result"), "selected")

	// Change only the unselected producer file and rerun. The producer key
	// changes and its process runs again, but the consumer key stays the same
	// and is served from cache without launching a process.
	req.Destination = filepath.Join(h.root, "second")
	req.Plan.Actions[0].Env = map[string]string{"UNSELECTED": "two"}
	second, err := h.engine.Run(ctx, req)
	if err != nil || second.Processes != 1 || second.CacheHits != 1 {
		t.Fatalf("unselected change: %+v, %v", second, err)
	}
	if second.Actions[0].Key == cold.Actions[0].Key {
		t.Fatalf("producer key should change when its own output changes")
	}
	if second.Actions[1].Key != consumerKey || second.Actions[1].Status != runner.StatusHit {
		t.Fatalf("consumer should be a hit with a stable key: %+v (was %s)", second.Actions[1], consumerKey)
	}
	verifyFile(t, filepath.Join(req.Destination, "consumer", "result"), "selected")
}

func TestSelectionChangesDriveConsumerKey(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	producer, consumer := produceTwo(t)
	first, err := h.engine.Run(ctx, request(h.source, producer, consumer))
	if err != nil {
		t.Fatal(err)
	}
	other := node("consumer", `cat "$FORGECACHE_DEPS/producer/build/other.txt" > result`, out("result"))
	other.DependsOn = []string{"producer"}
	other.Selects = map[string][]string{"producer": {"build/other.txt"}}
	req := request(h.source, producer, other)
	req.Destination = filepath.Join(h.root, "other")
	changed, err := h.engine.Run(ctx, req)
	if err != nil || changed.Processes != 1 || changed.CacheHits != 1 {
		t.Fatalf("selection change: %+v, %v", changed, err)
	}
	if changed.Actions[1].Key == first.Actions[1].Key {
		t.Fatal("changing the selected path must change the consumer key")
	}
	verifyFile(t, filepath.Join(req.Destination, "consumer", "result"), "one")
}

func TestSelectionOnlyStagesSelectedPaths(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	producer, _ := produceTwo(t)
	// The consumer asserts the selected path exists and the sibling does not.
	consumer := node("consumer", `test -f "$FORGECACHE_DEPS/producer/build/wanted.txt"
test ! -e "$FORGECACHE_DEPS/producer/build/other.txt"
printf ok > result`, out("result"))
	consumer.DependsOn = []string{"producer"}
	consumer.Selects = map[string][]string{"producer": {"build/wanted.txt"}}
	req := request(h.source, producer, consumer)
	req.Destination = filepath.Join(h.root, "staged")
	result, err := h.engine.Run(ctx, req)
	if err != nil || result.Processes != 2 {
		t.Fatalf("staged selection: %+v, %v", result, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "consumer", "result"), "ok")
}

func TestSelectionDirectoryIncludesSubtree(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	producer := node("producer", `mkdir -p out/nested/deep
printf a > out/top.txt
printf b > out/nested/deep/inner.txt
printf c > outside.txt`, spec.OutputDeclaration{Path: "out", Kind: spec.OutputDirectory}, out("outside.txt"))
	consumer := node("consumer", `test -f "$FORGECACHE_DEPS/producer/out/nested/deep/inner.txt"
test ! -e "$FORGECACHE_DEPS/producer/outside.txt"
find "$FORGECACHE_DEPS/producer" -type f | sort > listing
printf ok > result`, out("result"))
	consumer.DependsOn = []string{"producer"}
	consumer.Selects = map[string][]string{"producer": {"out"}}
	req := request(h.source, producer, consumer)
	req.Destination = filepath.Join(h.root, "tree")
	result, err := h.engine.Run(ctx, req)
	if err != nil || result.Processes != 2 {
		t.Fatalf("directory subtree: %+v, %v", result, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "consumer", "result"), "ok")
}

func TestMissingSelectionFailsBeforeProcess(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	producer, _ := produceTwo(t)
	consumer := node("consumer", "printf should-not-run > result", out("result"))
	consumer.DependsOn = []string{"producer"}
	consumer.Selects = map[string][]string{"producer": {"build/absent.txt"}}
	req := request(h.source, producer, consumer)
	req.Destination = filepath.Join(h.root, "missing")
	result, err := h.engine.Run(ctx, req)
	if err == nil || result.Published {
		t.Fatalf("missing selection should fail: %+v, %v", result, err)
	}
	byID := make(map[string]runner.ActionReceipt)
	for _, item := range result.Actions {
		byID[item.ID] = item
	}
	if byID["consumer"].Status != runner.StatusFailed || byID["consumer"].Process != nil ||
		byID["consumer"].Stage != "bind" {
		t.Fatalf("consumer should fail at bind before running: %+v", byID["consumer"])
	}
	if result.Processes != 1 {
		t.Fatalf("only the producer should run, got %d processes", result.Processes)
	}
	if _, err := os.Stat(filepath.Join(req.Destination, "consumer", "result")); !os.IsNotExist(err) {
		t.Fatalf("consumer delivery should not exist: %v", err)
	}
}

func TestSelectionKeepsFullArtifactWithoutDeclaration(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	producer, _ := produceTwo(t)
	alone := node("alone", `test -f "$FORGECACHE_DEPS/producer/build/other.txt"
printf ok > result`, out("result"))
	alone.DependsOn = []string{"producer"}
	req := request(h.source, producer, alone)
	req.Destination = filepath.Join(h.root, "whole")
	result, err := h.engine.Run(ctx, req)
	if err != nil || result.Processes != 2 {
		t.Fatalf("whole artifact: %+v, %v", result, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "alone", "result"), "ok")
}

func TestSelectionBindingRoundTrips(t *testing.T) {
	tree := spec.TreeDigest("0000000000000000000000000000000000000000000000000000000000000000")
	manifest := spec.TreeDigest("1111111111111111111111111111111111111111111111111111111111111111")
	action := spec.ActionSpec{
		ID: "consumer", Input: ".", Command: []string{"/bin/sh"},
		Outputs:   []spec.OutputDeclaration{},
		DependsOn: []string{"producer"},
		Selects:   map[string][]string{"producer": {"build/wanted.txt", "build/extra.txt"}},
	}
	bound, err := spec.Bind(action, "linux", tree, []spec.Dependency{{ID: "producer", Manifest: manifest}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(bound.Dependencies[0].Select, []string{"build/extra.txt", "build/wanted.txt"}) {
		t.Fatalf("selection not normalized: %+v", bound.Dependencies[0].Select)
	}
	encoded, err := bound.Encode()
	if err != nil {
		t.Fatal(err)
	}
	read, err := spec.DecodeV1(encoded)
	if err != nil || !reflect.DeepEqual(bound, read) {
		t.Fatalf("round trip %+v: %v", read, err)
	}
	changed := bound
	changed.Dependencies = append([]spec.Dependency{}, bound.Dependencies...)
	changed.Dependencies[0].Select = []string{"build/extra.txt"}
	if _, err := changed.Encode(); err != nil {
		t.Fatal(err)
	}
	originalKey, _ := bound.Key()
	changedKey, _ := changed.Key()
	if originalKey == changedKey {
		t.Fatal("selection must participate in the action key")
	}
}
