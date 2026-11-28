package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/retention"
)

type snapshotReceipt struct {
	Version    int                 `json:"version"`
	Tree       contract.Digest     `json:"tree"`
	Files      int                 `json:"files"`
	Bytes      int64               `json:"bytes"`
	Executable bool                `json:"executable,omitempty"`
	Lease      *retention.RefLease `json:"lease,omitempty"`
}

func runSnapshot(a app, args []string) error {
	flags := a.flags("snapshot", "Capture one quiescent input directory and save its canonical tree and blobs.")
	source := flags.String("source", "", "source directory (required)")
	name := flags.String("input", ".", "subdirectory of the source")
	pin := flags.String("pin", "", "optional durable pin id")
	ttl := flags.Duration("ttl", 24*time.Hour, "lifetime of the optional pin")
	executable := flags.Bool("exec", false, "record each input file's executable bit and restore it on checkout")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	if *source == "" {
		return usageErr("-source is required")
	}
	if *name != "." {
		if err := contract.Relative(*name); err != nil {
			return usageErr("invalid -input: %v", err)
		}
	}
	sourcePath, err := filepath.EvalSymlinks(*source)
	if err != nil {
		return fmt.Errorf("source directory: %w", err)
	}
	sourcePath, err = filepath.Abs(sourcePath)
	if err != nil {
		return err
	}
	selected := filepath.Join(sourcePath, filepath.FromSlash(*name))
	if !contract.AbsDisjoint(a.config.Store, selected) {
		return fmt.Errorf("input must be disjoint from the store")
	}
	root, err := os.OpenRoot(sourcePath)
	if err != nil {
		return err
	}
	defer root.Close()
	store, err := a.open()
	if err != nil {
		return err
	}
	realStore, err := filepath.EvalSymlinks(store.Root())
	if err != nil {
		return err
	}
	if !contract.AbsDisjoint(realStore, selected) {
		return fmt.Errorf("input must be disjoint from the resolved store")
	}
	receipt := snapshotReceipt{Version: contract.Version, Executable: *executable}
	manager := retention.Manager{Store: store}
	err = store.Update(a.ctx, func(tx *cache.Tx) error {
		tree, err := inputs.Capture(a.ctx, root, *name, tx, *executable)
		if err != nil {
			return err
		}
		ref, err := tx.PutTree(tree)
		if err != nil {
			return err
		}
		if *pin != "" {
			lease, err := manager.PinTx(tx, *pin, *ttl, []cache.Ref{ref})
			if err != nil {
				return err
			}
			receipt.Lease = &lease
		}
		receipt.Tree = ref.Digest
		receipt.Files = len(tree.Files)
		for _, entry := range tree.Files {
			receipt.Bytes += entry.Size
		}
		return nil
	})
	if err != nil {
		return err
	}
	return a.emit(receipt, nil)
}
