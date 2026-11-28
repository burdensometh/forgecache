// Package cache implements the v1 object store and action index.
package cache

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"forgecache/internal/contract"
	"forgecache/spec"
)

type Store struct {
	root    string
	maxBlob int64
}

const DefaultMaxBlob = 128 << 20

func Open(root string, maxBlob int64) (*Store, error) {
	if maxBlob == 0 {
		maxBlob = DefaultMaxBlob
	}
	if maxBlob < 1 || maxBlob > 1<<40 {
		return nil, fmt.Errorf("invalid maximum blob size")
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := contract.EnsureDir(absolute, 0700); err != nil {
		return nil, err
	}
	rootInfo, err := os.Lstat(absolute)
	if err != nil {
		return nil, err
	}
	if !rootInfo.IsDir() {
		return nil, fmt.Errorf("store root must be a directory")
	}
	store := &Store{root: absolute, maxBlob: maxBlob}
	for _, sub := range []string{"blobs", "trees", "manifests", "actions", "incoming", "locks", "leases", "guards"} {
		if err := contract.EnsureDir(store.path(sub), 0700); err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := store.checkLayout(ctx); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) Root() string {
	return s.root
}

func (s *Store) path(parts ...string) string {
	return filepath.Join(append([]string{s.root}, parts...)...)
}

type Tx struct {
	store *Store
	ctx   context.Context
	write bool
	live  bool
}

func (tx *Tx) check(write bool) error {
	if !tx.live || write && !tx.write {
		return fmt.Errorf("operation requires a live write transaction or a compatible read transaction")
	}
	return tx.ctx.Err()
}

func (s *Store) View(ctx context.Context, run func(*Tx) error) error {
	return s.transaction(ctx, false, run)
}

func (s *Store) Update(ctx context.Context, run func(*Tx) error) error {
	return s.transaction(ctx, true, run)
}

// Transactions serialize root mutation and object recovery across processes.
// Each write has its own durable commit point. The action index is published
// after its references, so interrupted writes can only leave orphan objects.
func (s *Store) transaction(ctx context.Context, write bool, run func(*Tx) error) error {
	lock, err := lockContext(ctx, s.path("locks", "store"), write)
	if err != nil {
		return err
	}
	defer lock.Close()
	tx := &Tx{store: s, ctx: ctx, write: write, live: true}
	defer func() { tx.live = false }()
	return run(tx)
}

func (s *Store) WithAction(ctx context.Context, key spec.ActionKey, run func() error) error {
	if !key.Valid() {
		return fmt.Errorf("invalid action key %q", key)
	}
	file, err := lockContext(ctx, s.path("locks", "action-"+string(key[:2])), true)
	if err != nil {
		return err
	}
	defer file.Close()
	return run()
}

type Kind string

const (
	Blob     Kind = "blob"
	Tree     Kind = "tree"
	Manifest Kind = "manifest"
)

type Ref struct {
	Kind   Kind            `json:"kind"`
	Digest contract.Digest `json:"digest"`
}

func (r Ref) Valid() bool {
	switch r.Kind {
	case Blob, Tree, Manifest:
		return r.Digest.Valid()
	default:
		return false
	}
}

func (r Ref) String() string {
	return string(r.Kind) + ":" + string(r.Digest)
}

func (s *Store) objectPath(ref Ref) (string, error) {
	if !ref.Valid() {
		return "", fmt.Errorf("invalid object reference %s", ref)
	}
	return s.shard(string(ref.Kind)+"s", ref.Digest), nil
}

func (s *Store) shard(base string, digest contract.Digest) string {
	return s.path(base, string(digest[:2]), string(digest[2:]))
}

type Object struct {
	Ref      Ref
	Bytes    int64
	Modified time.Time
}

func (tx *Tx) Objects(visit func(Object) error) error {
	if err := tx.check(false); err != nil {
		return err
	}
	for _, kind := range []Kind{Blob, Manifest, Tree} {
		err := tx.shards(string(kind)+"s", func(digest contract.Digest, info fs.FileInfo) error {
			return visit(Object{Ref: Ref{Kind: kind, Digest: digest}, Bytes: info.Size(), Modified: info.ModTime()})
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (tx *Tx) shards(base string, visit func(contract.Digest, fs.FileInfo) error) error {
	dirs, err := os.ReadDir(tx.store.path(base))
	if err != nil {
		return err
	}
	for _, bucket := range dirs {
		if !bucket.IsDir() || len(bucket.Name()) != 2 {
			continue
		}
		entries, err := os.ReadDir(tx.store.path(base, bucket.Name()))
		if err != nil {
			return err
		}
		for _, item := range entries {
			if err := tx.ctx.Err(); err != nil {
				return err
			}
			digest := contract.Digest(bucket.Name() + item.Name())
			if !digest.Valid() {
				continue
			}
			info, err := item.Info()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return contract.Corrupt("invalid record type at %s/%s", base, digest)
			}
			if err := visit(digest, info); err != nil {
				return err
			}
		}
	}
	return nil
}

func (tx *Tx) DeleteObject(ref Ref) error {
	if err := tx.check(true); err != nil {
		return err
	}
	path, err := tx.store.objectPath(ref)
	if err != nil {
		return err
	}
	return contract.RemoveFile(path)
}

func (tx *Tx) CheckBlob(digest contract.Digest, size int64, deep bool) error {
	return tx.checkBlob(digest, size, deep, nil)
}

func (tx *Tx) checkBlob(digest contract.Digest, size int64, deep bool, verifier *Verifier) error {
	if err := tx.check(false); err != nil {
		return err
	}
	if deep {
		return verifier.checkBlob(tx, digest, size)
	}
	path, err := tx.store.objectPath(Ref{Kind: Blob, Digest: digest})
	if err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return contract.Corrupt("blob %s has unexpected type or size", digest)
	}
	return nil
}
