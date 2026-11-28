package cache

import (
	"errors"
	"fmt"
	"io/fs"

	"forgecache/internal/contract"
	"forgecache/outputs"
)

// ResultStatus is the single contract every entry point uses to decide whether
// an action result is usable. The same stored fact must receive the same
// classification from execution, collection and audit.
type ResultStatus string

const (
	// ResultOK means the index record and its full closure satisfied the check.
	ResultOK ResultStatus = "ok"
	// ResultInvalid means the record itself or a referenced leaf is missing or
	// corrupt, so the index is a confirmed bad record that may be evicted.
	ResultInvalid ResultStatus = "invalid"
	// ResultUnavailable means the evidence could not be read (permission or
	// other I/O failure). Nothing is proven bad, so the record must be retained.
	ResultUnavailable ResultStatus = "unavailable"
)

// ResultVerdict pairs the classification with its concrete error. Every
// classified error keeps the location reported by the underlying check, such
// as the manifest, root reference or leaf blob that failed.
type ResultVerdict struct {
	Status ResultStatus
	Err    error
	// Manifest is populated only when the result declarations were confirmed.
	Manifest outputs.Manifest
}

// Valid reports whether the result may be served as a cache hit.
func (v ResultVerdict) Valid() bool {
	return v.Status == ResultOK
}

// ClassifyResultError maps a stored-result check error onto the shared
// usability contract. Missing leaves (fs.ErrNotExist) and corrupt records
// (contract.ErrCorrupt) are confirmed invalid; permission and other I/O
// failures are unavailable evidence, never evidence of a bad record.
func ClassifyResultError(err error) ResultStatus {
	switch {
	case err == nil:
		return ResultOK
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, contract.ErrCorrupt):
		return ResultInvalid
	default:
		return ResultUnavailable
	}
}

// ResultChecker walks root closures for scans that visit many records. It
// memoizes resolved links and checked blobs so shared objects are verified
// once, while every decision goes through Tx.CheckBlob and
// ClassifyResultError rather than being re-implemented by each caller.
type ResultChecker struct {
	tx    *Tx
	deep  bool
	links map[Ref][]Link
	blobs map[Ref]int64
}

// NewResultChecker builds a memoizing checker. Deep selects blob hashing;
// shallow scans retain type-and-size checks only.
func NewResultChecker(tx *Tx, deep bool) *ResultChecker {
	return &ResultChecker{
		tx:    tx,
		deep:  deep,
		links: make(map[Ref][]Link),
		blobs: make(map[Ref]int64),
	}
}

// Deep reports whether this checker hashes blob contents rather than relying
// on type and size alone.
func (c *ResultChecker) Deep() bool { return c.deep }

// Reach resolves the full closure of the given tree/manifest roots and marks
// every referenced blob with the requested depth. The returned error keeps
// its concrete location (root or leaf) and its original cause, so callers
// classify it with ClassifyResultError.
func (c *ResultChecker) Reach(roots []Ref) (map[Ref]bool, error) {
	seen := make(map[Ref]bool, len(roots))
	for _, root := range roots {
		if seen[root] {
			continue
		}
		links, ok := c.links[root]
		if !ok {
			var err error
			links, err = c.tx.Links(root)
			if err != nil {
				return nil, fmt.Errorf("root %s: %w", root, err)
			}
			c.links[root] = links
		}
		seen[root] = true
		for _, link := range links {
			if size, known := c.blobs[link.Ref]; known {
				if size != link.Bytes {
					return nil, contract.Corrupt("root %s: inconsistent size for %s", root, link.Ref)
				}
			} else {
				if err := c.tx.CheckBlob(link.Ref.Digest, link.Bytes, c.deep); err != nil {
					return nil, fmt.Errorf("root %s blob %s: %w", root, link.Ref, err)
				}
				c.blobs[link.Ref] = link.Bytes
			}
			seen[link.Ref] = true
		}
	}
	return seen, nil
}

// CheckBlob validates an individual blob through the shared depth policy and
// memoizes the answer for later closure walks.
func (c *ResultChecker) CheckBlob(digest contract.Digest, size int64) error {
	ref := Ref{Kind: Blob, Digest: digest}
	if prior, ok := c.blobs[ref]; ok {
		if prior != size {
			return contract.Corrupt("inconsistent size for %s", ref)
		}
		return nil
	}
	if err := c.tx.CheckBlob(digest, size, c.deep); err != nil {
		return err
	}
	c.blobs[ref] = size
	return nil
}

// Known reports the roots and their directly linked leaves whose facts have
// already been established, without touching storage. It lets scans attribute
// retained objects after a missing or unreadable leaf prevented full Reach.
func (c *ResultChecker) Known(roots []Ref) map[Ref]bool {
	refs := make(map[Ref]bool)
	for _, root := range roots {
		refs[root] = true
		for _, link := range c.links[root] {
			refs[link.Ref] = true
		}
	}
	return refs
}

// Visited reports whether an object reference was already checked or reached.
func (c *ResultChecker) Visited(ref Ref) bool {
	if ref.Kind == Blob {
		_, ok := c.blobs[ref]
		return ok
	}
	_, ok := c.links[ref]
	return ok
}

// CheckRecord applies the shared result contract: the result manifest must
// load, its declarations must match the action, and every root (input tree,
// result and dependency manifests) must resolve to blobs that pass the
// checker's shallow or deep policy.
//
// Shallow checks compare file type and size only, so equal-length bad bytes
// remain an accepted record. Deep checks stream and hash every blob, so only
// a deep check can invalidate such tampering. The verdict preserves the
// concrete location (manifest, reference or leaf blob) named by the error.
func (c *ResultChecker) CheckRecord(record CacheRecord) ResultVerdict {
	manifest, err := c.tx.LoadManifest(record.Manifest)
	if err == nil && !manifest.Matches(record.Action.Outputs) {
		err = contract.Corrupt("result declarations do not match action %s", record.Key)
	}
	if err != nil {
		return ResultVerdict{
			Status: ClassifyResultError(err),
			Err:    fmt.Errorf("action %s result manifest %s: %w", record.Key, record.Manifest, err),
		}
	}
	if _, err := c.Reach(record.Roots()); err != nil {
		return ResultVerdict{Status: ClassifyResultError(err), Err: err}
	}
	return ResultVerdict{Status: ResultOK, Manifest: manifest}
}

// VerifyEntry classifies a loaded index entry. An entry whose own record could
// not be decoded is judged on that record error; a decodable record is judged
// on its full result closure.
func (c *ResultChecker) VerifyEntry(entry IndexEntry) ResultVerdict {
	if entry.Err != nil {
		err := fmt.Errorf("action %s index: %w", entry.Key, entry.Err)
		return ResultVerdict{Status: ClassifyResultError(entry.Err), Err: err}
	}
	return c.CheckRecord(entry.Record)
}

// CheckRecord runs the shared result contract on a standalone transaction
// without a pre-existing scan context.
func (tx *Tx) CheckRecord(record CacheRecord, deep bool) ResultVerdict {
	return NewResultChecker(tx, deep).CheckRecord(record)
}

// CheckResult preserves the historical manifest-returning API on top of the
// shared contract. It returns the raw check error so callers classify it with
// ClassifyResultError rather than re-implementing the decision.
func (tx *Tx) CheckResult(record CacheRecord, deep bool) (outputs.Manifest, error) {
	verdict := tx.CheckRecord(record, deep)
	if verdict.Err != nil {
		return outputs.Manifest{}, verdict.Err
	}
	return verdict.Manifest, nil
}
