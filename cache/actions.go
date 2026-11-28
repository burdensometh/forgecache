package cache

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/spec"
)

const MaxLogBytes = 64 << 10

// Action index record layouts. RecordV1 embeds captured logs in the index
// entry; RecordV2 references independent log objects. Both remain readable.
const (
	RecordV1 = 1
	RecordV2 = 2
)

// CapturedLog is the bounded prefix of one output stream of an action.
type CapturedLog struct {
	Bytes     []byte `json:"bytes"`
	Truncated bool   `json:"truncated"`
}

func (l CapturedLog) validate() error {
	if len(l.Bytes) > MaxLogBytes || l.Bytes == nil || l.Truncated && len(l.Bytes) != MaxLogBytes {
		return fmt.Errorf("invalid cache log")
	}
	return nil
}

// CacheRecord is the resolved in-memory form of an action index entry. Its
// logs always carry their captured bytes; Version records the on-disk layout
// the entry was decoded from or is published with.
type CacheRecord struct {
	Version   int              `json:"version"`
	Key       spec.ActionKey   `json:"key"`
	Action    spec.BoundAction `json:"action"`
	Manifest  contract.Digest  `json:"manifest"`
	CreatedNS int64            `json:"created_ns"`
	Stdout    CapturedLog      `json:"stdout"`
	Stderr    CapturedLog      `json:"stderr"`
}

// recordV2 is the current on-disk index layout: each captured log is an
// independent content-addressed object and the entry carries references.
type recordV2 struct {
	Version   int              `json:"version"`
	Key       spec.ActionKey   `json:"key"`
	Action    spec.BoundAction `json:"action"`
	Manifest  contract.Digest  `json:"manifest"`
	CreatedNS int64            `json:"created_ns"`
	Stdout    logRef           `json:"stdout"`
	Stderr    logRef           `json:"stderr"`
}

// logRef names a log object by content address, size and truncation flag.
type logRef struct {
	Digest    contract.Digest `json:"digest"`
	Size      int64           `json:"size"`
	Truncated bool            `json:"truncated"`
}

func (r logRef) validate() error {
	if !r.Digest.Valid() || r.Size < 0 || r.Size > MaxLogBytes || r.Truncated && r.Size != MaxLogBytes {
		return fmt.Errorf("invalid log reference")
	}
	return nil
}

func (r CacheRecord) Validate() error {
	if r.Version != RecordV1 && r.Version != RecordV2 {
		return fmt.Errorf("unsupported cache record version %d", r.Version)
	}
	if !r.Key.Valid() || !r.Manifest.Valid() || r.CreatedNS <= 0 {
		return fmt.Errorf("invalid cache record digest or creation timestamp")
	}
	if err := r.Stdout.validate(); err != nil {
		return err
	}
	if err := r.Stderr.validate(); err != nil {
		return err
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

// DecodeV1 reads the legacy index layout with embedded logs.
func DecodeV1(data []byte) (CacheRecord, error) {
	var record CacheRecord
	if err := contract.Canonical(data, &record); err != nil {
		return CacheRecord{}, err
	}
	if record.Version != RecordV1 {
		return CacheRecord{}, contract.Corrupt("unsupported cache record version %d", record.Version)
	}
	if err := record.Validate(); err != nil {
		return CacheRecord{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return record, nil
}

// EncodeV1 renders a record in the legacy embedded-log layout. It exists to
// author and verify fixtures for the still-supported v1 read path.
func EncodeV1(record CacheRecord) ([]byte, error) {
	legacy := record
	legacy.Version = RecordV1
	if err := legacy.Validate(); err != nil {
		return nil, err
	}
	return contract.Marshal(legacy)
}

func (r CacheRecord) Roots() []Ref {
	roots := []Ref{
		{Kind: Tree, Digest: r.Action.Tree},
		{Kind: Manifest, Digest: r.Manifest},
	}
	for _, dep := range r.Action.Dependencies {
		roots = append(roots, Ref{Kind: Manifest, Digest: dep.Manifest})
	}
	if r.Version >= RecordV2 {
		roots = append(roots,
			Ref{Kind: Log, Digest: LogDigest(r.Stdout.Bytes)},
			Ref{Kind: Log, Digest: LogDigest(r.Stderr.Bytes)},
		)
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
	record, err := tx.decodeRecord(data)
	if err == nil && record.Key != key {
		err = contract.Corrupt("index path %s does not match action identity %s", key, record.Key)
	}
	return record, err
}

func (tx *Tx) decodeRecord(data []byte) (CacheRecord, error) {
	var probe struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return CacheRecord{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	switch probe.Version {
	case RecordV1:
		return DecodeV1(data)
	case RecordV2:
		return tx.decodeV2(data)
	default:
		return CacheRecord{}, contract.Corrupt("unsupported cache record version %d", probe.Version)
	}
}

func (tx *Tx) decodeV2(data []byte) (CacheRecord, error) {
	var wire recordV2
	if err := contract.Canonical(data, &wire); err != nil {
		return CacheRecord{}, err
	}
	record := CacheRecord{
		Version: RecordV2, Key: wire.Key, Action: wire.Action,
		Manifest: wire.Manifest, CreatedNS: wire.CreatedNS,
	}
	var err error
	if record.Stdout, err = tx.loadLog(wire.Stdout); err != nil {
		return CacheRecord{}, err
	}
	if record.Stderr, err = tx.loadLog(wire.Stderr); err != nil {
		return CacheRecord{}, err
	}
	if err := record.Validate(); err != nil {
		return CacheRecord{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return record, nil
}

// Publish stores the record's logs as independent objects and only then
// publishes the index entry naming them. A record whose logs cannot be
// persisted completely is never published.
func (tx *Tx) Publish(record CacheRecord) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if err := record.Validate(); err != nil {
		return err
	}
	stdout, err := tx.putLog(record.Stdout.Bytes)
	if err != nil {
		return err
	}
	stderr, err := tx.putLog(record.Stderr.Bytes)
	if err != nil {
		return err
	}
	if _, err := tx.CheckResult(record, false); err != nil {
		return err
	}
	data, err := contract.Marshal(recordV2{
		Version: RecordV2, Key: record.Key, Action: record.Action, Manifest: record.Manifest,
		CreatedNS: record.CreatedNS,
		Stdout:    logRef{Digest: stdout, Size: int64(len(record.Stdout.Bytes)), Truncated: record.Stdout.Truncated},
		Stderr:    logRef{Digest: stderr, Size: int64(len(record.Stderr.Bytes)), Truncated: record.Stderr.Truncated},
	})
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
