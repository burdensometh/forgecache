package runner_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/retention"
	"forgecache/spec"
)

func BenchmarkSmallActionBatch(b *testing.B) {
	ctx := context.Background()
	h := newHabitat(b)
	const actions = 32
	nodes := make([]spec.ActionSpec, actions)
	for i := range nodes {
		nodes[i] = node(fmt.Sprintf("task-%d", i), fmt.Sprintf("printf value-%d > result", i), out("result"))
	}
	req := request(h.source, nodes...)
	req.Jobs = 8
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Distinguish each cold batch while preserving its shape and file sizes.
		req.Plan.Toolchain = fmt.Sprintf("benchmark-cold-%d", i)
		result, err := h.engine.Run(ctx, req)
		if err != nil || result.Processes != actions {
			b.Fatalf("batch %+v: %v", result, err)
		}
	}
	b.ReportMetric(actions, "actions/op")
}

func BenchmarkSharedInputTree(b *testing.B) {
	ctx := context.Background()
	h := newHabitat(b)
	const files, actions, size = 128, 16, 4096
	folder := filepath.Join(h.source, "input", "shared")
	if err := os.Mkdir(folder, 0755); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < files; i++ {
		content := fmt.Sprintf("%04d", i) + strings.Repeat("x", size-4)
		if err := os.WriteFile(filepath.Join(folder, fmt.Sprintf("%04d", i)), []byte(content), 0600); err != nil {
			b.Fatal(err)
		}
	}
	nodes := make([]spec.ActionSpec, actions)
	for i := range nodes {
		nodes[i] = node(fmt.Sprintf("task-%d", i), fmt.Sprintf("printf %d > result", i), out("result"))
	}
	req := request(h.source, nodes...)
	if _, err := h.engine.Run(ctx, req); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(files * size)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := h.engine.Run(ctx, req)
		if err != nil || result.InputTrees != 1 || result.CacheHits != actions || result.Processes != 0 {
			b.Fatalf("shared tree %+v: %v", result, err)
		}
	}
}

func BenchmarkParallelCacheRead(b *testing.B) {
	ctx := context.Background()
	h := newHabitat(b)
	result, err := h.engine.Run(ctx, request(h.source, node("build", "cat nested/message.txt > output", out("output"))))
	if err != nil {
		b.Fatal(err)
	}
	key := result.Actions[0].Key
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			err := h.store.View(ctx, func(tx *cache.Tx) error {
				record, err := tx.LoadAction(key)
				if err != nil {
					return err
				}
				_, err = tx.CheckResult(record, true)
				return err
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkRetentionScan(b *testing.B) {
	ctx := context.Background()
	h := newHabitat(b)
	const count = 160
	now := time.Now()
	err := h.store.Update(ctx, func(tx *cache.Tx) error {
		digest, size, err := tx.PutBlob(strings.NewReader("shared payload"))
		if err != nil {
			return err
		}
		tree, err := tx.PutTree(inputs.Tree{Version: 1, Files: []inputs.File{{Path: "input", Blob: digest, Size: size}}})
		if err != nil {
			return err
		}
		decls := []spec.OutputDeclaration{out("output")}
		manifest, err := tx.PutManifest(outputs.Manifest{
			Version: 1, Declarations: decls,
			Entries: []outputs.Entry{{Path: "output", Kind: spec.OutputFile, Blob: digest, Size: size}},
		})
		if err != nil {
			return err
		}
		for i := 0; i < count; i++ {
			action := node("seed", fmt.Sprintf("echo %d", i), decls...)
			bound, err := spec.Bind(action, "benchmark-seed", tree.Digest, nil)
			if err != nil {
				return err
			}
			key, err := bound.Key()
			if err != nil {
				return err
			}
			err = tx.Publish(cache.CacheRecord{
				Version: contract.Version, Key: key, Action: bound, Manifest: manifest.Digest, CreatedNS: now.UnixNano(),
				Stdout: cache.Log{Bytes: []byte{}}, Stderr: cache.Log{Bytes: []byte{}},
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	manager := retention.Manager{Store: h.store, Now: func() time.Time { return now }}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		report, err := manager.Collect(ctx, retention.Policy{MaxActions: count - 1, DryRun: true})
		if err != nil || len(report.Planned) != 1 || report.Observed.Shared != 3 {
			b.Fatalf("retention scan %+v: %v", report, err)
		}
	}
}
