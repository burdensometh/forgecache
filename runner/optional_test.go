package runner_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"forgecache/internal/contract"
	"forgecache/runner"
	"forgecache/spec"
)

func opt(path string) spec.OutputDeclaration {
	return spec.OutputDeclaration{Path: path, Kind: spec.OutputFile, Optional: true}
}

func TestMissingOptionalOutputColdAndWarm(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	produce := node("produce", "printf artifact > result", out("result"), opt("debug.log"))
	req := request(h.source, produce)
	req.Destination = filepath.Join(h.root, "cold")
	cold, err := h.engine.Run(ctx, req)
	if err != nil || cold.Processes != 1 || cold.CacheHits != 0 || !cold.Published {
		t.Fatalf("cold: %+v, %v", cold, err)
	}
	action := cold.Actions[0]
	if action.Status != runner.StatusExecuted || !reflect.DeepEqual(action.Missing, []string{"debug.log"}) {
		t.Fatalf("cold receipt %+v", action)
	}
	if _, err := os.Lstat(filepath.Join(req.Destination, "produce", "debug.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing optional delivered: %v", err)
	}
	verifyFile(t, filepath.Join(req.Destination, "produce", "result"), "artifact")

	req.Destination = filepath.Join(h.root, "warm")
	warm, err := h.engine.Run(ctx, req)
	if err != nil || warm.Processes != 0 || warm.CacheHits != 1 || !warm.Published {
		t.Fatalf("warm: %+v, %v", warm, err)
	}
	hit := warm.Actions[0]
	if hit.Status != runner.StatusHit || hit.Lookup != "hit" ||
		!reflect.DeepEqual(hit.Missing, []string{"debug.log"}) || hit.Manifest != action.Manifest {
		t.Fatalf("hit receipt does not record the missing optional: %+v", hit)
	}
	if _, err := os.Lstat(filepath.Join(req.Destination, "produce", "debug.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing optional restored: %v", err)
	}
}

func TestEmptyOptionalIsDistinctFromMissing(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	produce := node("produce", "printf artifact > result; : > debug.log", out("result"), opt("debug.log"))
	req := request(h.source, produce)
	req.Destination = filepath.Join(h.root, "cold")
	cold, err := h.engine.Run(ctx, req)
	if err != nil || cold.Processes != 1 {
		t.Fatalf("cold: %+v, %v", cold, err)
	}
	if len(cold.Actions[0].Missing) != 0 {
		t.Fatalf("empty optional reported missing: %+v", cold.Actions[0])
	}
	req.Destination = filepath.Join(h.root, "warm")
	warm, err := h.engine.Run(ctx, req)
	if err != nil || warm.CacheHits != 1 || len(warm.Actions[0].Missing) != 0 {
		t.Fatalf("warm: %+v, %v", warm, err)
	}
	delivered := filepath.Join(req.Destination, "produce", "debug.log")
	info, err := os.Stat(delivered)
	if err != nil || info.Size() != 0 {
		t.Fatalf("empty optional not restored as a zero-length file: %+v, %v", info, err)
	}
	if warm.Actions[0].Manifest == missingOnlyManifest(t, h) {
		t.Fatal("empty optional and missing optional share a manifest")
	}
}

// missingOnlyManifest runs the same declarations without producing the
// optional file and returns the resulting manifest digest.
func missingOnlyManifest(t *testing.T, h habitat) contract.Digest {
	t.Helper()
	produce := node("produce", "printf artifact > result", out("result"), opt("debug.log"))
	result, err := h.engine.Run(context.Background(), request(h.source, produce))
	if err != nil {
		t.Fatal(err)
	}
	return result.Actions[0].Manifest
}

func TestOptionalWrongTypeFailsWithoutIndex(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	produce := node("produce", "printf artifact > result; mkdir debug.log", out("result"), opt("debug.log"))
	run, err := h.engine.Run(ctx, request(h.source, produce))
	if err == nil || run.Processes != 1 {
		t.Fatalf("wrong-type optional: %+v, %v", run, err)
	}
	action := run.Actions[0]
	if action.Status != runner.StatusFailed || action.Stage != string(runner.OutputStored) ||
		!strings.Contains(action.Error, `optional file output "debug.log" has the wrong type`) {
		t.Fatalf("wrong-type receipt %+v", action)
	}
	verifyStoreMissing(t, h.store, action.Key)
}

func TestRequiredOutputStillVerifiedWithOptionalDeclared(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	produce := node("produce", "printf debug > debug.log", out("result"), opt("debug.log"))
	run, err := h.engine.Run(ctx, request(h.source, produce))
	if err == nil || run.Processes != 1 {
		t.Fatalf("missing required: %+v, %v", run, err)
	}
	action := run.Actions[0]
	if action.Status != runner.StatusFailed || action.Stage != string(runner.OutputStored) ||
		!strings.Contains(action.Error, `required output "result"`) {
		t.Fatalf("missing required receipt %+v", action)
	}
	verifyStoreMissing(t, h.store, action.Key)
}

func TestDependencyStagesMissingOptionalResult(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	produce := node("produce", "printf artifact > result", out("result"), opt("debug.log"))
	consume := node("consume",
		"test -f \"$FORGECACHE_DEPS/produce/result\"; test ! -e \"$FORGECACHE_DEPS/produce/debug.log\"; cp \"$FORGECACHE_DEPS/produce/result\" final",
		out("final"))
	consume.DependsOn = []string{"produce"}
	req := request(h.source, consume, produce)
	req.Destination = filepath.Join(h.root, "delivered")
	result, err := h.engine.Run(ctx, req)
	if err != nil || result.Processes != 2 || !result.Published {
		t.Fatalf("dependent run: %+v, %v", result, err)
	}
	verifyFile(t, filepath.Join(req.Destination, "consume", "final"), "artifact")
	warm, err := h.engine.Run(ctx, request(h.source, consume, produce))
	if err != nil || warm.CacheHits != 2 || warm.Processes != 0 {
		t.Fatalf("dependent warm: %+v, %v", warm, err)
	}
}
