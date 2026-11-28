package runner_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/retention"
	"forgecache/runner"
	"forgecache/spec"
)

// processStub fails the test if the read-only path ever launches a process.
type processStub struct {
	t *testing.T
}

func (s processStub) Run(context.Context, runner.ProcessSpec) runner.ProcessResult {
	s.t.Helper()
	s.t.Fatal("read-only delivery must not launch a subprocess")
	return runner.ProcessResult{}
}

// buildWarmPlan executes a two-action DAG once so both records are approved.
func buildWarmPlan(t *testing.T, h habitat) runner.Request {
	t.Helper()
	produce := node("generate", "cat nested/message.txt > build.txt; chmod +x build.txt", out("build.txt"))
	consume := node("package", "mkdir -p dist/empty; cp -p \"$FORGECACHE_DEPS/generate/build.txt\" dist/result",
		spec.OutputDeclaration{Path: "dist", Kind: spec.OutputDirectory})
	consume.DependsOn = []string{"generate"}
	req := request(h.source, consume, produce)
	cold, err := h.engine.Run(context.Background(), req)
	if err != nil || cold.Processes != 2 || cold.CacheHits != 0 {
		t.Fatalf("seed run: %+v, %v", cold, err)
	}
	return req
}

// snapshotStore fingerprints every store file by relative path, content hash
// and permission so read-only operations can prove they mutate nothing.
func snapshotStore(t *testing.T, store *cache.Store) map[string]string {
	t.Helper()
	files := make(map[string]string)
	root := store.Root()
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
		info, err := entry.Info()
		if err != nil {
			return err
		}
		files[relative] = fmt.Sprintf("%s:%o", contract.Sum(data), info.Mode().Perm())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// actionKeys resolves the stable action keys through a no-out, no-process
// delivery.
func actionKeys(t *testing.T, h habitat, req runner.Request) map[string]spec.ActionKey {
	t.Helper()
	seen, err := h.engine.Deliver(context.Background(), runner.Request{
		Plan: req.Plan, Source: req.Source, Jobs: 1,
	})
	if err != nil {
		t.Fatalf("resolve keys: %v", err)
	}
	keys := make(map[string]spec.ActionKey, len(seen.Actions))
	for _, item := range seen.Actions {
		keys[item.ID] = item.Key
	}
	return keys
}

func receiptsByID(receipt runner.Receipt) map[string]runner.ActionReceipt {
	result := make(map[string]runner.ActionReceipt, len(receipt.Actions))
	for _, item := range receipt.Actions {
		result[item.ID] = item
	}
	return result
}

func compareDirs(left, right string) error {
	return filepath.WalkDir(left, func(name string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(left, name)
		if err != nil {
			return err
		}
		other := filepath.Join(right, relative)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		otherInfo, err := os.Lstat(other)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if !otherInfo.IsDir() {
				return fmt.Errorf("%s is not a directory", relative)
			}
			return nil
		}
		if otherInfo.Mode().Perm() != info.Mode().Perm() {
			return fmt.Errorf("mode mismatch for %s", relative)
		}
		a, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(other)
		if err != nil {
			return err
		}
		if string(a) != string(b) {
			return fmt.Errorf("content mismatch for %s", relative)
		}
		return nil
	})
}

func TestDeliverReusesFullGraphWithoutProcesses(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := buildWarmPlan(t, h)

	storeBefore := snapshotStore(t, h.store)
	req.Destination = filepath.Join(h.root, "delivered")
	receipt, err := h.engine.Deliver(ctx, req)
	if err != nil || receipt.Status != "success" || receipt.Processes != 0 ||
		receipt.CacheHits != 2 || receipt.InputTrees != 1 || !receipt.Published {
		t.Fatalf("deliver: %+v, %v", receipt, err)
	}
	if got := snapshotStore(t, h.store); !reflect.DeepEqual(got, storeBefore) {
		t.Fatalf("delivery mutated the store")
	}
	for _, item := range receipt.Actions {
		if item.Status != runner.StatusHit || item.Lookup != "hit" || item.Process != nil ||
			item.Stdout == nil || item.Stderr == nil {
			t.Fatalf("unexpected action receipt: %+v", item)
		}
	}
	delivered := filepath.Join(req.Destination, "package", "dist", "result")
	verifyFile(t, delivered, "payload\n")
	info, err := os.Stat(delivered)
	if err != nil || info.Mode().Perm() != 0755 {
		t.Fatalf("lost mode: %+v, %v", info, err)
	}
	if _, err := os.Stat(filepath.Join(req.Destination, "package", "dist", "empty")); err != nil {
		t.Fatalf("empty directory not delivered: %v", err)
	}
	if _, err := os.Stat(filepath.Join(req.Destination, "generate", "build.txt")); err != nil {
		t.Fatalf("upstream output not delivered: %v", err)
	}

	// A delivery through the same store again must be byte identical.
	again := req
	again.Destination = filepath.Join(h.root, "delivered-again")
	second, err := h.engine.Deliver(ctx, again)
	if err != nil || second.Processes != 0 || !second.Published {
		t.Fatalf("second deliver: %+v, %v", second, err)
	}
	if err := compareDirs(req.Destination, again.Destination); err != nil {
		t.Fatalf("deliveries differ: %v", err)
	}
}

func TestDeliverWithoutOutVerifiesOnlyAndWritesNothing(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := buildWarmPlan(t, h)
	storeBefore := snapshotStore(t, h.store)
	receipt, err := h.engine.Deliver(ctx, req)
	if err != nil || receipt.Processes != 0 || receipt.CacheHits != 2 || receipt.Published {
		t.Fatalf("verify-only deliver: %+v, %v", receipt, err)
	}
	if got := snapshotStore(t, h.store); !reflect.DeepEqual(got, storeBefore) {
		t.Fatalf("verify-only delivery mutated the store")
	}
}

func TestDeliverMissingRecordReportsUnavailableAndBlocked(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := buildWarmPlan(t, h)
	keys := actionKeys(t, h, req)

	// Drop the upstream action index; the downstream action must be blocked.
	err := h.store.Update(ctx, func(tx *cache.Tx) error {
		return tx.DeleteAction(keys["generate"])
	})
	if err != nil {
		t.Fatal(err)
	}
	req.Destination = filepath.Join(h.root, "never-created")
	receipt, deliverErr := h.engine.Deliver(ctx, req)
	if deliverErr == nil || receipt.Published || receipt.Processes != 0 || receipt.CacheHits != 0 {
		t.Fatalf("missing record: %+v, %v", receipt, deliverErr)
	}
	if _, err := os.Stat(req.Destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("destination must stay absent, got %v", err)
	}
	byID := receiptsByID(receipt)
	if byID["generate"].Status != runner.StatusUnavailable || byID["generate"].Stage != "lookup" {
		t.Fatalf("generate receipt: %+v", byID["generate"])
	}
	if byID["package"].Status != runner.StatusBlocked ||
		!reflect.DeepEqual(byID["package"].BlockedBy, []string{"generate"}) {
		t.Fatalf("package receipt: %+v", byID["package"])
	}
}

func TestDeliverCorruptContentIsNotRepairedOrDelivered(t *testing.T) {
	for _, corruption := range []string{"missing-blob", "tampered-blob", "tampered-index"} {
		t.Run(corruption, func(t *testing.T) {
			ctx := context.Background()
			h := newHabitat(t)
			req := buildWarmPlan(t, h)
			keys := actionKeys(t, h, req)

			var indexPath, originalIndex string
			switch corruption {
			case "missing-blob":
				blob := contract.Sum([]byte("payload\n"))
				target := filepath.Join(h.store.Root(), "blobs", string(blob[:2]), string(blob[2:]))
				if err := os.Remove(target); err != nil {
					t.Fatal(err)
				}
			case "tampered-blob":
				blob := contract.Sum([]byte("payload\n"))
				target := filepath.Join(h.store.Root(), "blobs", string(blob[:2]), string(blob[2:]))
				if err := os.WriteFile(target, []byte("tampered"), 0600); err != nil {
					t.Fatal(err)
				}
			case "tampered-index":
				indexPath = filepath.Join(h.store.Root(), "actions",
					string(keys["generate"][:2]), string(keys["generate"][2:]))
				raw, err := os.ReadFile(indexPath)
				if err != nil {
					t.Fatal(err)
				}
				originalIndex = string(raw)
				if err := os.WriteFile(indexPath, append(raw, ' '), 0600); err != nil {
					t.Fatal(err)
				}
			}

			req.Destination = filepath.Join(h.root, "corrupt-delivery")
			receipt, deliverErr := h.engine.Deliver(ctx, req)
			if deliverErr == nil || receipt.Published || receipt.Processes != 0 {
				t.Fatalf("%s: %+v, %v", corruption, receipt, deliverErr)
			}
			if _, err := os.Stat(req.Destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s: destination created", corruption)
			}
			byID := receiptsByID(receipt)
			if byID["generate"].Status != runner.StatusUnavailable {
				t.Fatalf("%s: generate should be unavailable, got %+v", corruption, byID["generate"])
			}
			if byID["package"].Status != runner.StatusBlocked {
				t.Fatalf("%s: package should be blocked, got %+v", corruption, byID["package"])
			}
			if corruption == "tampered-index" {
				raw, err := os.ReadFile(indexPath)
				if err != nil || string(raw) != originalIndex+" " {
					t.Fatalf("%s: index was repaired or rewritten", corruption)
				}
			}
		})
	}
}

func TestDeliverChangedSourceIsUnavailable(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := buildWarmPlan(t, h)
	if err := os.WriteFile(filepath.Join(h.source, "input", "nested", "message.txt"),
		[]byte("changed\n"), 0644); err != nil {
		t.Fatal(err)
	}
	req.Destination = filepath.Join(h.root, "stale")
	receipt, err := h.engine.Deliver(ctx, req)
	if err == nil || receipt.Published || receipt.Processes != 0 {
		t.Fatalf("stale source: %+v, %v", receipt, err)
	}
	byID := receiptsByID(receipt)
	if byID["generate"].Status != runner.StatusUnavailable || byID["generate"].Stage != "lookup" {
		t.Fatalf("stale source receipt: %+v", byID["generate"])
	}
}

func TestDeliverRejectsExistingDestination(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := buildWarmPlan(t, h)
	existing := filepath.Join(h.root, "existing")
	if err := os.Mkdir(existing, 0755); err != nil {
		t.Fatal(err)
	}
	req.Destination = existing
	receipt, err := h.engine.Deliver(ctx, req)
	if err == nil || receipt.Published {
		t.Fatalf("existing destination: %+v, %v", receipt, err)
	}
	if !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}
}

func TestDeliverNeverLaunchesInjectedProcess(t *testing.T) {
	ctx := context.Background()
	h := newHabitat(t)
	req := buildWarmPlan(t, h)
	h.engine.Process = processStub{t: t}
	req.Destination = filepath.Join(h.root, "no-process")
	receipt, err := h.engine.Deliver(ctx, req)
	if err != nil || receipt.Processes != 0 || !receipt.Published {
		t.Fatalf("deliver with process stub: %+v, %v", receipt, err)
	}
}

func TestDeliverSurvivesConcurrentCollection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	h := newHabitat(t)
	req := buildWarmPlan(t, h)
	req.Destination = filepath.Join(h.root, "raced")

	manager := retention.Manager{Store: h.store}
	var wg sync.WaitGroup
	var receipt runner.Receipt
	var deliverErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		receipt, deliverErr = h.engine.Deliver(ctx, req)
	}()
	for i := 0; i < 8; i++ {
		// Dry-run and applied collection both contend for the store lock.
		policy := retention.Policy{MaxActions: -1, OrphanGrace: time.Hour, Deep: i%2 == 0}
		if i%2 == 1 {
			policy.DryRun = true
		}
		if _, err := manager.Collect(ctx, policy); err != nil {
			t.Fatalf("collect %d: %v", i, err)
		}
	}
	wg.Wait()
	if deliverErr != nil || receipt.Processes != 0 || receipt.CacheHits != 2 || !receipt.Published {
		t.Fatalf("raced delivery: %+v, %v", receipt, deliverErr)
	}
	verifyFile(t, filepath.Join(req.Destination, "package", "dist", "result"), "payload\n")
}
