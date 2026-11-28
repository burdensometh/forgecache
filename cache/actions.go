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

// IndexV2 is the record version stored in the v2 action index. Historical
// v1 records carry contract.Version.
const IndexV2 = 2

// Index directories of the two generations. The v1 directory and its records
// are read-only for this tool: old tools keep reading their original index.
const (
	indexV1Dir = "actions"
	indexV2Dir = "actions2"
)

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

// Validate checks a historical v1 index record, including that its key
// reproduces from the action under the v1 algorithm.
func (r CacheRecord) Validate() error {
	return r.validate(contract.Version, spec.BoundAction.KeyV1)
}

// ValidateV2 checks a v2 index record against the v2 key algorithm.
func (r CacheRecord) ValidateV2() error {
	return r.validate(IndexV2, spec.BoundAction.KeyV2)
}

func (r CacheRecord) validate(version int, key func(spec.BoundAction) (spec.ActionKey, error)) error {
	if r.Version != version || !r.Key.Valid() || !r.Manifest.Valid() || r.CreatedNS <= 0 {
		return fmt.Errorf("invalid cache record version, digest or creation timestamp")
	}
	for _, log := range []Log{r.Stdout, r.Stderr} {
		if len(log.Bytes) > MaxLogBytes || log.Bytes == nil || log.Truncated && len(log.Bytes) != MaxLogBytes {
			return fmt.Errorf("invalid cache log")
		}
	}
	sum, err := key(r.Action)
	if err != nil {
		return err
	}
	if sum != r.Key {
		return fmt.Errorf("record key does not represent its action")
	}
	return nil
}

func DecodeV1(data []byte) (CacheRecord, error) {
	return decode(data, CacheRecord.Validate)
}

func DecodeV2(data []byte) (CacheRecord, error) {
	return decode(data, CacheRecord.ValidateV2)
}

func decode(data []byte, validate func(CacheRecord) error) (CacheRecord, error) {
	var record CacheRecord
	if err := contract.Canonical(data, &record); err != nil {
		return CacheRecord{}, err
	}
	if err := validate(record); err != nil {
		return CacheRecord{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return record, nil
}

// Upgrade derives the v2 index record for an already validated v1 record.
// The artifact reference, timestamps and logs carry over unchanged, so the
// two index generations always address the same content and re-running the
// upgrade reproduces identical v2 bytes.
func (r CacheRecord) Upgrade() (CacheRecord, error) {
	if err := r.Validate(); err != nil {
		return CacheRecord{}, err
	}
	key, err := r.Action.KeyV2()
	if err != nil {
		return CacheRecord{}, err
	}
	return CacheRecord{
		Version: IndexV2, Key: key, Action: r.Action, Manifest: r.Manifest,
		CreatedNS: r.CreatedNS, Stdout: r.Stdout, Stderr: r.Stderr,
	}, nil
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
	return tx.loadAction(indexV1Dir, DecodeV1, key)
}

func (tx *Tx) LoadActionV2(key spec.ActionKey) (CacheRecord, error) {
	return tx.loadAction(indexV2Dir, DecodeV2, key)
}

func (tx *Tx) loadAction(dir string, decode func([]byte) (CacheRecord, error), key spec.ActionKey) (CacheRecord, error) {
	if err := tx.check(false); err != nil {
		return CacheRecord{}, err
	}
	if !key.Valid() {
		return CacheRecord{}, fmt.Errorf("invalid action key %q", key)
	}
	path := tx.store.shard(dir, key)
	data, err := contract.ReadFile(path, contract.MaxRecord)
	if errors.Is(err, contract.ErrLimit) {
		return CacheRecord{}, contract.Corrupt("cache record %s exceeds maximum record length", key)
	}
	if err != nil {
		return CacheRecord{}, err
	}
	record, err := decode(data)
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
	return tx.publish(indexV1Dir, record)
}

func (tx *Tx) PublishV2(record CacheRecord) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if err := record.ValidateV2(); err != nil {
		return err
	}
	return tx.publish(indexV2Dir, record)
}

func (tx *Tx) publish(dir string, record CacheRecord) error {
	if _, err := tx.CheckResult(record, false); err != nil {
		return err
	}
	data, err := contract.Marshal(record)
	if err != nil {
		return err
	}
	path := tx.store.shard(dir, record.Key)
	if err := contract.EnsureDir(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return contract.WriteFileContext(tx.ctx, path, data, 0600)
}

func (tx *Tx) DeleteAction(key spec.ActionKey) error {
	return tx.deleteAction(indexV1Dir, key)
}

func (tx *Tx) DeleteActionV2(key spec.ActionKey) error {
	return tx.deleteAction(indexV2Dir, key)
}

func (tx *Tx) deleteAction(dir string, key spec.ActionKey) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if !key.Valid() {
		return fmt.Errorf("invalid action key %q", key)
	}
	return contract.RemoveFile(tx.store.shard(dir, key))
}

type IndexEntry struct {
	Key    spec.ActionKey
	Record CacheRecord
	Err    error
	Bytes  int64
}

func (tx *Tx) Actions(visit func(IndexEntry) error) error {
	return tx.actions(indexV1Dir, DecodeV1, visit)
}

func (tx *Tx) ActionsV2(visit func(IndexEntry) error) error {
	return tx.actions(indexV2Dir, DecodeV2, visit)
}

func (tx *Tx) actions(dir string, decode func([]byte) (CacheRecord, error), visit func(IndexEntry) error) error {
	if err := tx.check(false); err != nil {
		return err
	}
	return tx.shards(dir, func(key contract.Digest, info fs.FileInfo) error {
		record, err := tx.loadAction(dir, decode, key)
		return visit(IndexEntry{Key: key, Record: record, Err: err, Bytes: info.Size()})
	})
}

func (tx *Tx) CheckResult(record CacheRecord, deep bool) (outputs.Manifest, error) {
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
			if err := tx.CheckBlob(link.Ref.Digest, link.Bytes, deep); err != nil {
				return outputs.Manifest{}, fmt.Errorf("reference %s: %w", link.Ref, err)
			}
		}
	}
	return result, nil
}

func Repairable(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, contract.ErrCorrupt)
}
