package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"forgecache/internal/contract"
)

func (tx *Tx) PutBlob(src io.Reader) (contract.Digest, int64, error) {
	if err := tx.check(true); err != nil {
		return "", 0, err
	}
	tmp, err := os.CreateTemp(tx.store.path("incoming"), "blob-*")
	if err != nil {
		return "", 0, err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	hasher := sha256.New()
	src = contract.ContextReader{Context: tx.ctx, Reader: src}
	size, err := io.Copy(io.MultiWriter(tmp, hasher), io.LimitReader(src, tx.store.maxBlob+1))
	if err != nil {
		return "", 0, err
	}
	if size > tx.store.maxBlob {
		return "", 0, contract.ErrLimit
	}
	digest := contract.Digest(hex.EncodeToString(hasher.Sum(nil)))
	err = tx.CopyBlob(digest, size, nil)
	if err == nil {
		return digest, size, nil
	}
	if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, contract.ErrCorrupt) {
		return "", 0, err
	}
	target := tx.store.shard("blobs", digest)
	if err := contract.EnsureDir(filepath.Dir(target), 0700); err != nil {
		return "", 0, err
	}
	if err := tmp.Sync(); err != nil {
		return "", 0, err
	}
	if err := tmp.Close(); err != nil {
		return "", 0, err
	}
	if err := tx.ctx.Err(); err != nil {
		return "", 0, err
	}
	if err := os.Rename(tmp.Name(), target); err != nil {
		return "", 0, err
	}
	if err := contract.SyncDir(filepath.Dir(target)); err != nil {
		return "", 0, err
	}
	if err := contract.SyncDir(tx.store.path("incoming")); err != nil {
		return "", 0, err
	}
	return digest, size, nil
}

func (tx *Tx) CopyBlob(digest contract.Digest, size int64, target io.Writer) error {
	if err := tx.check(false); err != nil {
		return err
	}
	return tx.store.copyBlob(tx.ctx, digest, size, target)
}

// Reader is usable outside a store transaction while its caller holds a lease
// on the input or manifest being read.
func (s *Store) Reader(ctx context.Context) contract.BlobReader {
	return blobReader{store: s, ctx: ctx}
}

type blobReader struct {
	store *Store
	ctx   context.Context
}

func (r blobReader) CopyBlob(digest contract.Digest, size int64, target io.Writer) error {
	return r.store.copyBlob(r.ctx, digest, size, target)
}

func (s *Store) copyBlob(ctx context.Context, digest contract.Digest, size int64, target io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if size < 0 {
		return contract.Corrupt("invalid blob size %d", size)
	}
	path, err := s.objectPath(Ref{Kind: Blob, Digest: digest})
	if err != nil {
		return err
	}
	file, info, err := contract.OpenStorageFile(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if info.Size() != size {
		return contract.Corrupt("blob %s has unexpected size", digest)
	}
	hasher := sha256.New()
	var output io.Writer = hasher
	if target != nil {
		output = io.MultiWriter(target, hasher)
	}
	reader := contract.ContextReader{Context: ctx, Reader: file}
	count, err := io.Copy(output, io.LimitReader(reader, size))
	if err != nil {
		return err
	}
	if count != size || digest != contract.Digest(hex.EncodeToString(hasher.Sum(nil))) {
		return contract.Corrupt("blob %s does not match its content address", digest)
	}
	return nil
}
