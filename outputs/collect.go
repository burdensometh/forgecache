package outputs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"forgecache/internal/contract"
	"forgecache/spec"
)

func Collect(ctx context.Context, root *os.Root, declarations []spec.OutputDeclaration, store contract.BlobWriter) (Manifest, error) {
	if err := spec.ValidateOutputs(declarations); err != nil {
		return Manifest{}, err
	}
	manifest := Manifest{
		Version:      contract.Version,
		Declarations: append([]spec.OutputDeclaration{}, declarations...),
		Entries:      []Entry{},
	}
	for _, decl := range declarations {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		label := "required"
		if decl.Optional {
			label = "optional"
		}
		info, err := contract.Inspect(root, decl.Path)
		if err != nil {
			if decl.Optional && errors.Is(err, fs.ErrNotExist) {
				manifest.Missing = append(manifest.Missing, decl.Path)
				continue
			}
			return Manifest{}, fmt.Errorf("%s output %q: %w", label, decl.Path, err)
		}
		if decl.Kind == spec.OutputFile {
			if !info.Mode().IsRegular() {
				return Manifest{}, fmt.Errorf("%s file output %q has the wrong type", label, decl.Path)
			}
			if err := manifest.add(ctx, root, decl.Path, info, store); err != nil {
				return Manifest{}, err
			}
			continue
		}
		if !info.IsDir() {
			return Manifest{}, fmt.Errorf("%s directory output %q has the wrong type", label, decl.Path)
		}
		err = fs.WalkDir(root.FS(), decl.Path, func(name string, _ fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			info, err := contract.Inspect(root, name)
			if err != nil {
				return err
			}
			return manifest.add(ctx, root, name, info, store)
		})
		if err != nil {
			return Manifest{}, fmt.Errorf("collect directory %q: %w", decl.Path, err)
		}
	}
	manifest.sort()
	return manifest, manifest.Validate()
}

func (m *Manifest) add(ctx context.Context, root *os.Root, name string, info fs.FileInfo, store contract.BlobWriter) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(m.Entries) >= contract.MaxEntries {
		return contract.ErrLimit
	}
	if err := contract.WorkspacePath(name); err != nil {
		return err
	}
	if info.IsDir() {
		m.Entries = append(m.Entries, Entry{Path: name, Kind: spec.OutputDirectory})
		return nil
	}
	file, err := contract.OpenRegular(root, name, info)
	if err != nil {
		return err
	}
	defer file.Close()
	digest, size, err := store.PutBlob(contract.ContextReader{Context: ctx, Reader: file})
	if err != nil {
		return fmt.Errorf("store output %q: %w", name, err)
	}
	if err := contract.VerifyUnchanged(root, file, name, info, size); err != nil {
		return err
	}
	m.Entries = append(m.Entries, Entry{
		Path: name, Kind: spec.OutputFile, Blob: digest, Size: size,
		Executable: info.Mode().Perm()&0111 != 0,
	})
	return nil
}

// Materialize writes into a private staging directory. PublishDir can be used
// by callers when the destination is observable by another process.
func Materialize(ctx context.Context, manifest Manifest, destination string, store contract.BlobReader) error {
	if err := manifest.Validate(); err != nil {
		return err
	}
	for _, entry := range manifest.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Kind == spec.OutputDirectory {
			if err := os.MkdirAll(filepath.Join(destination, filepath.FromSlash(entry.Path)), 0755); err != nil {
				return err
			}
			continue
		}
		mode := fs.FileMode(0644)
		if entry.Executable {
			mode = 0755
		}
		err := contract.ExtractFile(destination, entry.Path, mode, func(target io.Writer) error {
			return store.CopyBlob(entry.Blob, entry.Size, target)
		})
		if err != nil {
			return fmt.Errorf("materialize %q: %w", entry.Path, err)
		}
	}
	return nil
}
