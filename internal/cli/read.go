package cli

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/outputs"
)

type selector struct {
	kind   string
	digest contract.Digest
}

func pick(action, tree, manifest string) (selector, error) {
	var result selector
	for _, candidate := range []selector{
		{kind: "action", digest: contract.Digest(action)},
		{kind: "tree", digest: contract.Digest(tree)},
		{kind: "manifest", digest: contract.Digest(manifest)},
	} {
		if candidate.digest == "" {
			continue
		}
		if !candidate.digest.Valid() {
			return selector{}, usageErr("invalid %s digest", candidate.kind)
		}
		if result.kind != "" {
			return selector{}, usageErr("select exactly one of -action, -tree or -manifest")
		}
		result = candidate
	}
	if result.kind == "" {
		return selector{}, usageErr("a target digest is required")
	}
	return result, nil
}

type inspection struct {
	Version  int                `json:"version"`
	Kind     string             `json:"kind"`
	Digest   contract.Digest    `json:"digest"`
	Deep     bool               `json:"deep"`
	Action   *cache.CacheRecord `json:"action,omitempty"`
	Tree     *inputs.Tree       `json:"tree,omitempty"`
	Manifest *outputs.Manifest  `json:"manifest,omitempty"`
}

func runInspect(a app, args []string) error {
	flags := a.flags("inspect", "Verify and display a persistent v1 record and its referenced content.")
	action := flags.String("action", "", "action key")
	tree := flags.String("tree", "", "tree digest")
	manifest := flags.String("manifest", "", "output manifest digest")
	deep := flags.Bool("deep", false, "stream and hash contents rather than checking only file type and size")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	target, err := pick(*action, *tree, *manifest)
	if err != nil {
		return err
	}
	store, err := a.open()
	if err != nil {
		return err
	}
	result := inspection{Version: contract.Version, Kind: target.kind, Digest: target.digest, Deep: *deep}
	err = store.View(a.ctx, func(tx *cache.Tx) error {
		return result.resolve(tx)
	})
	if err != nil {
		return err
	}
	return a.emit(result, nil)
}

func (i *inspection) resolve(tx *cache.Tx) error {
	switch i.Kind {
	case "action":
		record, err := tx.LoadActionV2(i.Digest)
		if errors.Is(err, fs.ErrNotExist) {
			record, err = tx.LoadAction(i.Digest)
		}
		if err != nil {
			return err
		}
		manifest, err := tx.CheckResult(record, i.Deep)
		if err != nil {
			return err
		}
		i.Action, i.Manifest = &record, &manifest
	case "tree":
		tree, err := tx.LoadTree(i.Digest)
		if err != nil {
			return err
		}
		if err := tx.CheckRoot(cache.Ref{Kind: cache.Tree, Digest: i.Digest}, i.Deep); err != nil {
			return err
		}
		i.Tree = &tree
	case "manifest":
		manifest, err := tx.LoadManifest(i.Digest)
		if err != nil {
			return err
		}
		if err := tx.CheckRoot(cache.Ref{Kind: cache.Manifest, Digest: i.Digest}, i.Deep); err != nil {
			return err
		}
		i.Manifest = &manifest
	default:
		return fmt.Errorf("unknown inspection target %q", i.Kind)
	}
	return nil
}

type restoreReceipt struct {
	Version     int             `json:"version"`
	Kind        string          `json:"kind"`
	Digest      contract.Digest `json:"digest"`
	Destination string          `json:"destination"`
	Entries     int             `json:"entries"`
}

func runRestore(a app, args []string) error {
	flags := a.flags("restore", "Restore a tree or cached outputs into a new directory.")
	action := flags.String("action", "", "action key")
	tree := flags.String("tree", "", "tree digest")
	manifest := flags.String("manifest", "", "output manifest digest")
	out := flags.String("out", "", "new destination directory (required)")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	target, err := pick(*action, *tree, *manifest)
	if err != nil {
		return err
	}
	if *out == "" {
		return usageErr("-out is required")
	}
	store, err := a.open()
	if err != nil {
		return err
	}
	destination, err := restorePath(*out, store.Root())
	if err != nil {
		return err
	}
	result := inspection{Kind: target.kind, Digest: target.digest}
	receipt := restoreReceipt{
		Version: contract.Version, Kind: target.kind, Digest: target.digest, Destination: destination,
	}
	err = store.View(a.ctx, func(tx *cache.Tx) error {
		if err := result.resolve(tx); err != nil {
			return err
		}
		receipt.Entries = result.entryCount()
		return contract.PublishDir(destination, func(stage string) error {
			if err := result.extract(a.ctx, stage, tx); err != nil {
				return err
			}
			return a.ctx.Err()
		})
	})
	if err != nil {
		return err
	}
	return a.emit(receipt, nil)
}

func restorePath(name, store string) (string, error) {
	destination, err := filepath.Abs(name)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(destination))
	if err != nil {
		return "", err
	}
	resolvedStore, err := filepath.EvalSymlinks(store)
	if err != nil {
		return "", err
	}
	destination = filepath.Join(parent, filepath.Base(destination))
	if !contract.AbsDisjoint(resolvedStore, destination) {
		return "", fmt.Errorf("destination overlaps the store")
	}
	return destination, nil
}

func (i inspection) entryCount() int {
	if i.Tree != nil {
		return len(i.Tree.Files)
	}
	return len(i.Manifest.Entries)
}

func (i inspection) extract(ctx context.Context, stage string, reader contract.BlobReader) error {
	if i.Tree != nil {
		return inputs.Checkout(ctx, *i.Tree, stage, reader)
	}
	return outputs.Materialize(ctx, *i.Manifest, stage, reader)
}
