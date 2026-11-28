package cache

import (
	"sync"

	"forgecache/internal/contract"
)

// Verifier shares successful deep blob hashing between actions of one plan
// execution. Actions still load and validate their own records, declaration
// lists and declared sizes; only the physical byte-for-byte hash of a
// content-addressed blob is shared. Physical hashing therefore grows with the
// number of unique (digest, size) pairs rather than with the number of
// references, while a blob declared with a different size is verified on its
// own.
//
// Only successes are retained: a blob repaired after a failed check in the
// same plan is hashed again, and a verifier is never reused across runs, so a
// blob replaced between plans cannot inherit an earlier conclusion.
type Verifier struct {
	mu      sync.Mutex
	entries map[blobKey]*verifyEntry
	hashes  int
}

type blobKey struct {
	digest contract.Digest
	size   int64
}

type verifyEntry struct {
	done chan struct{}
	err  error
}

// NewVerifier returns a verifier scoped to a single plan execution.
func NewVerifier() *Verifier {
	return &Verifier{entries: make(map[blobKey]*verifyEntry)}
}

// checkBlob verifies a blob once per digest and declared size. Concurrent
// callers for the same pair wait for the single in-flight hash instead of
// starting their own.
func (v *Verifier) checkBlob(tx *Tx, digest contract.Digest, size int64) error {
	if v == nil {
		return tx.CopyBlob(digest, size, nil)
	}
	key := blobKey{digest: digest, size: size}
	for {
		v.mu.Lock()
		if entry, ok := v.entries[key]; ok {
			v.mu.Unlock()
			select {
			case <-entry.done:
				if entry.err == nil {
					return nil
				}
				// The in-flight check failed under its own caller's
				// context or found corruption. Failures are not memoized,
				// so retry under this caller's transaction instead of
				// inheriting another action's conclusion.
				if err := tx.ctx.Err(); err != nil {
					return err
				}
				continue
			case <-tx.ctx.Done():
				return tx.ctx.Err()
			}
		}
		entry := &verifyEntry{done: make(chan struct{})}
		v.entries[key] = entry
		v.hashes++
		v.mu.Unlock()
		err := tx.CopyBlob(digest, size, nil)
		v.mu.Lock()
		entry.err = err
		if err != nil {
			// A later action may repair this address; do not hand a stale
			// failure to future verification attempts.
			delete(v.entries, key)
		}
		v.mu.Unlock()
		close(entry.done)
		return err
	}
}
