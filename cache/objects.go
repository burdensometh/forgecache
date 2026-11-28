package cache

import (
	"bytes"
	"errors"
	"io/fs"
	"path/filepath"

	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/spec"
)

func (tx *Tx) PutTree(tree inputs.Tree) (Ref, error) {
	data, err := tree.Encode()
	if err != nil {
		return Ref{}, err
	}
	ref := Ref{Kind: Tree, Digest: inputs.DigestBytes(data)}
	return ref, tx.putObject(ref, data)
}

func (tx *Tx) LoadTree(digest contract.Digest) (inputs.Tree, error) {
	data, err := tx.loadObject(Ref{Kind: Tree, Digest: digest}, inputs.DigestBytes)
	if err != nil {
		return inputs.Tree{}, err
	}
	return inputs.DecodeV1(data)
}

func (tx *Tx) PutManifest(manifest outputs.Manifest) (Ref, error) {
	data, err := manifest.Encode()
	if err != nil {
		return Ref{}, err
	}
	ref := Ref{Kind: Manifest, Digest: outputs.DigestBytes(data)}
	return ref, tx.putObject(ref, data)
}

func (tx *Tx) LoadManifest(digest contract.Digest) (outputs.Manifest, error) {
	data, err := tx.loadObject(Ref{Kind: Manifest, Digest: digest}, outputs.DigestBytes)
	if err != nil {
		return outputs.Manifest{}, err
	}
	return outputs.DecodeV1(data)
}

func (tx *Tx) putObject(ref Ref, data []byte) error {
	if err := tx.check(true); err != nil {
		return err
	}
	name, err := tx.store.objectPath(ref)
	if err != nil {
		return err
	}
	old, err := contract.ReadFile(name, contract.MaxRecord)
	switch {
	case err == nil && bytes.Equal(old, data):
		return nil
	case err == nil, errors.Is(err, fs.ErrNotExist), errors.Is(err, contract.ErrLimit), errors.Is(err, contract.ErrCorrupt):
		if err := contract.EnsureDir(filepath.Dir(name), 0700); err != nil {
			return err
		}
		return contract.WriteFileContext(tx.ctx, name, data, 0600)
	default:
		return err
	}
}

func (tx *Tx) loadObject(ref Ref, digest func([]byte) contract.Digest) ([]byte, error) {
	if err := tx.check(false); err != nil {
		return nil, err
	}
	name, err := tx.store.objectPath(ref)
	if err != nil {
		return nil, err
	}
	data, err := contract.ReadFile(name, contract.MaxRecord)
	if errors.Is(err, contract.ErrLimit) {
		return nil, contract.Corrupt("object %s exceeds maximum record length", ref)
	}
	if err != nil {
		return nil, err
	}
	if digest(data) != ref.Digest {
		return nil, contract.Corrupt("object %s does not match its content address", ref)
	}
	return data, nil
}

type Link struct {
	Ref   Ref
	Bytes int64
}

// Links returns direct child references after validating the parent record.
func (tx *Tx) Links(ref Ref) ([]Link, error) {
	switch ref.Kind {
	case Tree:
		tree, err := tx.LoadTree(ref.Digest)
		if err != nil {
			return nil, err
		}
		links := make([]Link, 0, len(tree.Files))
		for _, file := range tree.Files {
			links = append(links, Link{Ref: Ref{Kind: Blob, Digest: file.Blob}, Bytes: file.Size})
		}
		return links, nil
	case Manifest:
		manifest, err := tx.LoadManifest(ref.Digest)
		if err != nil {
			return nil, err
		}
		links := make([]Link, 0, len(manifest.Entries))
		for _, item := range manifest.Entries {
			if item.Kind == spec.OutputFile {
				links = append(links, Link{Ref: Ref{Kind: Blob, Digest: item.Blob}, Bytes: item.Size})
			}
		}
		return links, nil
	default:
		return nil, contract.Corrupt("invalid parent reference: %s", ref)
	}
}

func (tx *Tx) CheckRoot(ref Ref, deep bool) error {
	return tx.checkRoot(ref, deep, nil)
}

// CheckRoot verifies one root's own children. When deep, physical blob hashes
// may be shared with other roots checked through the same verifier.
func (v *Verifier) CheckRoot(tx *Tx, ref Ref, deep bool) error {
	return tx.checkRoot(ref, deep, v)
}

func (tx *Tx) checkRoot(ref Ref, deep bool, verifier *Verifier) error {
	children, err := tx.Links(ref)
	if err != nil {
		return err
	}
	seen := make(map[Ref]int64, len(children))
	for _, link := range children {
		if size, ok := seen[link.Ref]; ok {
			if size != link.Bytes {
				return contract.Corrupt("inconsistent size for %s", link.Ref)
			}
			continue
		}
		if err := tx.checkBlob(link.Ref.Digest, link.Bytes, deep, verifier); err != nil {
			return err
		}
		seen[link.Ref] = link.Bytes
	}
	return nil
}
