// Package contract contains the primitives shared by the version-one records.
package contract

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	Version      = 1
	DigestLength = sha256.Size * 2
	MaxRecord    = 16 << 20
	MaxPath      = 4096
)

var (
	ErrCorrupt  = errors.New("corrupt storage record")
	ErrConflict = errors.New("conflicting state")
	ErrLimit    = errors.New("resource limit exceeded")
)

type Digest string

func (d Digest) Valid() bool {
	if len(d) != DigestLength {
		return false
	}
	for _, c := range d {
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func Sum(data []byte) Digest {
	hash := sha256.Sum256(data)
	return Digest(hex.EncodeToString(hash[:]))
}

func DomainSum(domain string, payload []byte) Digest {
	hasher := sha256.New()
	io.WriteString(hasher, domain)
	hasher.Write([]byte{0})
	hasher.Write(payload)
	return Digest(hex.EncodeToString(hasher.Sum(nil)))
}

func Marshal(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxRecord {
		return nil, ErrLimit
	}
	return data, nil
}

func Decode(data []byte, target any) error {
	if len(data) > MaxRecord {
		return ErrLimit
	}
	if !utf8.Valid(data) {
		return fmt.Errorf("invalid UTF-8")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		if err == nil {
			return fmt.Errorf("unexpected extra JSON value")
		}
		return err
	}
	return nil
}

func Canonical(data []byte, target any) error {
	if err := Decode(data, target); err != nil {
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	reencoded, err := Marshal(target)
	if err != nil {
		return err
	}
	if !bytes.Equal(reencoded, data) {
		return fmt.Errorf("%w: noncanonical v1 encoding", ErrCorrupt)
	}
	return nil
}

// Relative accepts the portable slash-separated path subset stored by v1.
func Relative(name string) error {
	if name == "" || name == "." || len(name) > MaxPath || path.Clean(name) != name ||
		strings.HasPrefix(name, "/") || strings.ContainsAny(name, "\\:") || !utf8.ValidString(name) {
		return fmt.Errorf("invalid relative path %q", name)
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == "." || segment == ".." || len(segment) > 255 {
			return fmt.Errorf("invalid segment in %q", name)
		}
		for _, c := range segment {
			if unicode.IsControl(c) {
				return fmt.Errorf("control character in path %q", name)
			}
		}
	}
	return nil
}

func WorkspacePath(name string) error {
	if err := Relative(name); err != nil {
		return err
	}
	if Within(".forgecache", name) {
		return fmt.Errorf("reserved workspace path %q", name)
	}
	return nil
}

func Within(parent, child string) bool {
	return child == parent || strings.HasPrefix(child, parent+"/")
}

func Identifier(name string) bool {
	if name == "" || len(name) > 80 {
		return false
	}
	for i, c := range name {
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			continue
		}
		if i > 0 && (c == '-' || c == '_') {
			continue
		}
		return false
	}
	return true
}

// CheckpointName accepts the portable, case-preserving names a CI job uses to
// address a resumable plan. The first byte is alphanumeric and the name never
// names a directory itself.
func CheckpointName(name string) bool {
	if name == "" || len(name) > 128 || name == "." || name == ".." {
		return false
	}
	for i, c := range name {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case i > 0 && (c == '-' || c == '_' || c == '.'):
		default:
			return false
		}
	}
	return true
}
