package cache

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/spec"
)

const MaxLogBytes = 64 << 10

type Log struct {
	Bytes     []byte `json:"bytes"`
	Truncated bool   `json:"truncated"`
}

type CacheRecord struct {
	Version   int              `json:"version"`
	Key       spec.ActionKey   `json:"key"`
	Action    spec.BoundAction `json:"action"`
	Manifest  contract.Digest  `json:"manifest"`
	CreatedNS int64            `json:"created_ns"`
	Stdout    Log              `json:"stdout"`
	Stderr    Log              `json:"stderr"`
}

func (r CacheRecord) Validate() error {
	if r.Version != contract.Version || !r.Key.Valid() || !r.Manifest.Valid() || r.CreatedNS <= 0 {
		return fmt.Errorf("invalid cache record version, digest or creation timestamp")
	}
	for _, log := range []Log{r.Stdout, r.Stderr} {
		if len(log.Bytes) > MaxLogBytes || log.Bytes == nil || log.Truncated && len(log.Bytes) != MaxLogBytes {
			return fmt.Errorf("invalid cache log")
		}
	}
	key, err := r.Action.Key()
	if err != nil {
		return err
	}
	if key != r.Key {
		return fmt.Errorf("record key does not represent its action")
	}
	return nil
}

func DecodeV1(data []byte) (CacheRecord, error) {
	var record CacheRecord
	if err := contract.Canonical(data, &record); err != nil {
		return CacheRecord{}, err
	}
	if err := record.Validate(); err != nil {
		return CacheRecord{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return record, nil
}

func (r CacheRecord) Roots() []Ref {
	roots := []Ref{
		{Kind: Tree, Digest: r.Action.Tree},
		{Kind: Manifest, Digest: r.Manifest},
	}
	for _, dep := range r.Action.Dependencies {
		roots = append(roots, Ref{Kind: Manifest, Digest: dep.Manifest})
	}
	return roots
}

func (tx *Tx) LoadAction(key spec.ActionKey) (CacheRecord, error) {
	if err := tx.check(false); err != nil {
		return CacheRecord{}, err
	}
	if !key.Valid() {
		return CacheRecord{}, fmt.Errorf("invalid action key %q", key)
	}
	path := tx.store.shard("actions", key)
	data, err := contract.ReadFile(path, contract.MaxRecord)
	if errors.Is(err, contract.ErrLimit) {
		return CacheRecord{}, contract.Corrupt("cache record %s exceeds maximum record length", key)
	}
	if err != nil {
		return CacheRecord{}, err
	}
	record, err := DecodeV1(data)
	if err == nil && record.Key != key {
		err = contract.Corrupt("index path %s does not match action identity %s", key, record.Key)
	}
	return record, err
}

func (tx *Tx) Publish(record CacheRecord) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if err := record.Validate(); err != nil {
		return err
	}
	if _, err := tx.CheckResult(record, false); err != nil {
		return err
	}
	data, err := contract.Marshal(record)
	if err != nil {
		return err
	}
	path := tx.store.shard("actions", record.Key)
	if err := contract.EnsureDir(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return contract.WriteFileContext(tx.ctx, path, data, 0600)
}

func (tx *Tx) DeleteAction(key spec.ActionKey) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if !key.Valid() {
		return fmt.Errorf("invalid action key %q", key)
	}
	return contract.RemoveFile(tx.store.shard("actions", key))
}

type IndexEntry struct {
	Key    spec.ActionKey
	Record CacheRecord
	Err    error
	Bytes  int64
}

func (tx *Tx) Actions(visit func(IndexEntry) error) error {
	if err := tx.check(false); err != nil {
		return err
	}
	return tx.shards("actions", func(key contract.Digest, info fs.FileInfo) error {
		record, err := tx.LoadAction(key)
		return visit(IndexEntry{Key: key, Record: record, Err: err, Bytes: info.Size()})
	})
}

func (tx *Tx) CheckResult(record CacheRecord, deep bool) (outputs.Manifest, error) {
	return tx.checkResult(record, deep, nil)
}

// CheckResult verifies one action's own record, result declarations and
// reference closure. When deep, the physical hash of each blob is shared with
// other actions verified through the same verifier; closure membership,
// declared sizes and manifest declarations remain per action.
func (v *Verifier) CheckResult(tx *Tx, record CacheRecord, deep bool) (outputs.Manifest, error) {
	return tx.checkResult(record, deep, v)
}

func (tx *Tx) checkResult(record CacheRecord, deep bool, verifier *Verifier) (outputs.Manifest, error) {
	result, err := tx.LoadManifest(record.Manifest)
	if err != nil {
		return outputs.Manifest{}, fmt.Errorf("result manifest: %w", err)
	}
	if !result.Matches(record.Action.Outputs) {
		return outputs.Manifest{}, contract.Corrupt("result declarations do not match action %s", record.Key)
	}
	visited := make(map[Ref]bool)
	for _, root := range record.Roots() {
		if visited[root] {
			continue
		}
		visited[root] = true
		links, err := tx.Links(root)
		if err != nil {
			return outputs.Manifest{}, fmt.Errorf("reference %s: %w", root, err)
		}
		for _, link := range links {
			if err := tx.checkBlob(link.Ref.Digest, link.Bytes, deep, verifier); err != nil {
				return outputs.Manifest{}, fmt.Errorf("reference %s: %w", link.Ref, err)
			}
		}
	}
	return result, nil
}

func Repairable(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, contract.ErrCorrupt)
}
