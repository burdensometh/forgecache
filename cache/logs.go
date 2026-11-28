package cache

import (
	"errors"
	"fmt"
	"io/fs"

	"forgecache/internal/contract"
)

// LogDigest addresses a log object by the SHA-256 of its raw bytes, the same
// content-addressing rule blobs follow.
func LogDigest(data []byte) contract.Digest {
	return contract.Sum(data)
}

// putLog stores captured output as an independent, content-addressed object.
func (tx *Tx) putLog(data []byte) (contract.Digest, error) {
	if err := tx.check(true); err != nil {
		return "", err
	}
	if len(data) > MaxLogBytes {
		return "", fmt.Errorf("%w: captured log exceeds %d bytes", contract.ErrLimit, MaxLogBytes)
	}
	ref := Ref{Kind: Log, Digest: LogDigest(data)}
	return ref.Digest, tx.putObject(ref, data)
}

// loadLog resolves an index log reference into the captured bytes, verifying
// the object against its content address and the reference's size.
func (tx *Tx) loadLog(ref logRef) (CapturedLog, error) {
	if err := ref.validate(); err != nil {
		return CapturedLog{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	data, err := tx.loadObject(Ref{Kind: Log, Digest: ref.Digest}, LogDigest)
	if errors.Is(err, fs.ErrNotExist) {
		// A published record whose log object is gone is incomplete, not
		// absent: report it as corrupt so callers repair it by re-execution.
		return CapturedLog{}, contract.Corrupt("log object %s is missing", ref.Digest)
	}
	if err != nil {
		return CapturedLog{}, err
	}
	if int64(len(data)) != ref.Size {
		return CapturedLog{}, contract.Corrupt("log object %s does not match its referenced size", ref.Digest)
	}
	return CapturedLog{Bytes: data, Truncated: ref.Truncated}, nil
}
