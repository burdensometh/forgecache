package inputs

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sort"

	"forgecache/internal/contract"
)

// Capture reads files through a rooted handle. The caller owns the source
// snapshot boundary and must keep the selected directory quiescent.
func Capture(ctx context.Context, source *os.Root, relative string, store contract.BlobWriter) (Tree, error) {
	if relative != "." {
		if err := contract.Relative(relative); err != nil {
			return Tree{}, err
		}
	}
	info, err := contract.Inspect(source, relative)
	if err != nil {
		return Tree{}, err
	}
	if !info.IsDir() {
		return Tree{}, fmt.Errorf("input root %q is not a directory", relative)
	}
	root, err := source.OpenRoot(relative)
	if err != nil {
		return Tree{}, err
	}
	defer root.Close()
	rootInfo, err := root.Stat(".")
	if err != nil {
		return Tree{}, err
	}
	if !os.SameFile(info, rootInfo) {
		return Tree{}, fmt.Errorf("input root %q changed during open", relative)
	}
	tree := Tree{Version: contract.Version, Files: []File{}}
	visited := 0
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == "." {
			return nil
		}
		visited++
		if visited > contract.MaxEntries {
			return contract.ErrLimit
		}
		if err := contract.WorkspacePath(name); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := contract.Inspect(root, name)
		if err != nil {
			return err
		}
		item, err := captureFile(ctx, root, name, info, store)
		if err != nil {
			return fmt.Errorf("capture %q: %w", name, err)
		}
		tree.Files = append(tree.Files, item)
		return nil
	})
	if err != nil {
		return Tree{}, err
	}
	sort.Slice(tree.Files, func(i, j int) bool { return tree.Files[i].Path < tree.Files[j].Path })
	return tree, tree.Validate()
}

func captureFile(ctx context.Context, root *os.Root, name string, info fs.FileInfo, store contract.BlobWriter) (File, error) {
	file, err := contract.OpenRegular(root, name, info)
	if err != nil {
		return File{}, err
	}
	defer file.Close()
	digest, size, err := store.PutBlob(contract.ContextReader{Context: ctx, Reader: file})
	if err != nil {
		return File{}, err
	}
	if err := contract.VerifyUnchanged(root, file, name, info, size); err != nil {
		return File{}, err
	}
	return File{Path: name, Blob: digest, Size: size}, nil
}

func Checkout(ctx context.Context, tree Tree, workspace string, store contract.BlobReader) error {
	if err := tree.Validate(); err != nil {
		return err
	}
	for _, entry := range tree.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := contract.ExtractFile(workspace, entry.Path, 0644, func(target io.Writer) error {
			return store.CopyBlob(entry.Blob, entry.Size, target)
		})
		if err != nil {
			return fmt.Errorf("checkout %q: %w", entry.Path, err)
		}
	}
	return nil
}
