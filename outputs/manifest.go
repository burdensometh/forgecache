// Package outputs captures declared artifacts and materializes verified manifests.
package outputs

import (
	"fmt"
	"sort"

	"forgecache/internal/contract"
	"forgecache/spec"
)

const outputDomain = "forgecache/outputs/v1"

type Entry struct {
	Path       string          `json:"path"`
	Kind       string          `json:"kind"`
	Blob       contract.Digest `json:"blob,omitempty"`
	Size       int64           `json:"size,omitempty"`
	Executable bool            `json:"executable,omitempty"`
}

type Manifest struct {
	Version      int                      `json:"version"`
	Declarations []spec.OutputDeclaration `json:"declarations"`
	Entries      []Entry                  `json:"entries"`
	// Missing lists declared optional outputs that were absent when the
	// result was collected. It stays distinct from zero-length file entries
	// and is omitted entirely when every optional output was produced.
	Missing []string `json:"missing,omitempty"`
}

func (m Manifest) Validate() error {
	if m.Version != contract.Version || m.Entries == nil || len(m.Entries) > contract.MaxEntries {
		return fmt.Errorf("invalid v1 output manifest")
	}
	if err := spec.ValidateOutputs(m.Declarations); err != nil {
		return err
	}
	declared := make(map[string]spec.OutputDeclaration, len(m.Declarations))
	for i, decl := range m.Declarations {
		if i > 0 && m.Declarations[i-1].Path >= decl.Path {
			return fmt.Errorf("declarations must be ordered by path")
		}
		declared[decl.Path] = decl
	}
	absent := make(map[string]bool, len(m.Missing))
	for i, name := range m.Missing {
		if i > 0 && m.Missing[i-1] >= name {
			return fmt.Errorf("missing outputs must be ordered and unique: %q", name)
		}
		decl, exists := declared[name]
		if !exists {
			return fmt.Errorf("missing output %q is not declared", name)
		}
		if !decl.Optional {
			return fmt.Errorf("required output %q cannot be missing", name)
		}
		absent[name] = true
	}
	parents := make(map[string]bool, len(m.Entries))
	found := 0
	for i, entry := range m.Entries {
		if err := contract.WorkspacePath(entry.Path); err != nil {
			return err
		}
		if i > 0 && m.Entries[i-1].Path >= entry.Path {
			return fmt.Errorf("entries must be ordered and unique: %q", entry.Path)
		}
		switch entry.Kind {
		case spec.OutputDirectory:
			if entry.Blob != "" || entry.Size != 0 || entry.Executable {
				return fmt.Errorf("directory has file fields: %q", entry.Path)
			}
		case spec.OutputFile:
			if !entry.Blob.Valid() || entry.Size < 0 {
				return fmt.Errorf("invalid blob reference for %q", entry.Path)
			}
		default:
			return fmt.Errorf("invalid entry kind %q", entry.Kind)
		}
		if decl, exists := declared[entry.Path]; exists {
			if decl.Kind != entry.Kind {
				return fmt.Errorf("declaration kind mismatch at %q", entry.Path)
			}
			if absent[entry.Path] {
				return fmt.Errorf("output %q is both stored and missing", entry.Path)
			}
			found++
		} else {
			contained := false
			for _, ancestor := range contract.ParentDirectories(entry.Path) {
				if !parents[ancestor] {
					return fmt.Errorf("undeclared or missing parent %q for %q", ancestor, entry.Path)
				}
				if declared[ancestor].Kind == spec.OutputDirectory {
					contained = true
					break
				}
			}
			if !contained {
				return fmt.Errorf("entry is outside declared outputs: %q", entry.Path)
			}
		}
		if entry.Kind == spec.OutputDirectory {
			parents[entry.Path] = true
		}
	}
	if found+len(absent) != len(declared) {
		return fmt.Errorf("missing required output")
	}
	return nil
}

func (m Manifest) Matches(declarations []spec.OutputDeclaration) bool {
	if len(m.Declarations) != len(declarations) {
		return false
	}
	for i, decl := range declarations {
		if m.Declarations[i] != decl {
			return false
		}
	}
	return true
}

func (m Manifest) Encode() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return contract.Marshal(m)
}

func DecodeV1(data []byte) (Manifest, error) {
	var manifest Manifest
	if err := contract.Canonical(data, &manifest); err != nil {
		return Manifest{}, err
	}
	if err := manifest.Validate(); err != nil {
		return Manifest{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return manifest, nil
}

func DigestBytes(data []byte) contract.Digest {
	return contract.DomainSum(outputDomain, data)
}

func (m *Manifest) sort() {
	sort.Slice(m.Declarations, func(i, j int) bool {
		return m.Declarations[i].Path < m.Declarations[j].Path
	})
	sort.Slice(m.Entries, func(i, j int) bool { return m.Entries[i].Path < m.Entries[j].Path })
	sort.Strings(m.Missing)
}
