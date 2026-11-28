// Package inputs captures explicitly selected source files and checks out v1 trees.
package inputs

import (
	"fmt"

	"forgecache/internal/contract"
	"forgecache/spec"
)

const treeDomain = "forgecache/tree/v1"

type File struct {
	Path string          `json:"path"`
	Blob contract.Digest `json:"blob"`
	Size int64           `json:"size"`
	// Executable is recorded only when the capturing action opted into input
	// executable-bit semantics. It is omitted for ordinary files and for every
	// tree produced by the default v1 capture, so those digests stay unchanged.
	Executable bool `json:"executable,omitempty"`
}

// Tree stores portable file names and contents. V1 implies parent directories
// from file paths. Files default to mode 0644 on checkout; a file captured with
// executable-bit semantics is restored as 0755. Modification times never enter
// the record and therefore never change its digest.
type Tree struct {
	Version int    `json:"version"`
	Files   []File `json:"files"`
}

func DecodeV1(data []byte) (Tree, error) {
	var tree Tree
	if err := contract.Canonical(data, &tree); err != nil {
		return Tree{}, err
	}
	if err := tree.Validate(); err != nil {
		return Tree{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return tree, nil
}

func (t Tree) Validate() error {
	if t.Version != contract.Version || t.Files == nil || len(t.Files) > contract.MaxEntries {
		return fmt.Errorf("invalid v1 input tree")
	}
	seen := make(map[string]struct{}, len(t.Files))
	for i, entry := range t.Files {
		if err := contract.WorkspacePath(entry.Path); err != nil {
			return err
		}
		if i > 0 && t.Files[i-1].Path >= entry.Path {
			return fmt.Errorf("input paths must be ordered and unique: %q", entry.Path)
		}
		if !entry.Blob.Valid() || entry.Size < 0 {
			return fmt.Errorf("invalid blob reference for %q", entry.Path)
		}
		for _, parent := range contract.ParentDirectories(entry.Path) {
			if _, exists := seen[parent]; exists {
				return fmt.Errorf("input file %q is also a directory", parent)
			}
		}
		seen[entry.Path] = struct{}{}
	}
	return nil
}

func (t Tree) Encode() ([]byte, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	return contract.Marshal(t)
}

func (t Tree) Digest() (spec.TreeDigest, error) {
	data, err := t.Encode()
	if err != nil {
		return "", err
	}
	return DigestBytes(data), nil
}

func DigestBytes(data []byte) spec.TreeDigest {
	return contract.DomainSum(treeDomain, data)
}
