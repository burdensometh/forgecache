// Package outputs captures declared artifacts and materializes verified manifests.
package outputs

import (
	"fmt"
	"sort"
	"strings"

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
}

func (m Manifest) Validate() error {
	if m.Version != contract.Version || m.Entries == nil || len(m.Entries) > contract.MaxEntries {
		return fmt.Errorf("invalid v1 output manifest")
	}
	if err := spec.ValidateOutputs(m.Declarations); err != nil {
		return err
	}
	declared := make(map[string]string, len(m.Declarations))
	for i, decl := range m.Declarations {
		if i > 0 && m.Declarations[i-1].Path >= decl.Path {
			return fmt.Errorf("declarations must be ordered by path")
		}
		declared[decl.Path] = decl.Kind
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
		if kind, exists := declared[entry.Path]; exists {
			if kind != entry.Kind {
				return fmt.Errorf("declaration kind mismatch at %q", entry.Path)
			}
			found++
		} else {
			contained := false
			for _, ancestor := range contract.ParentDirectories(entry.Path) {
				if !parents[ancestor] {
					return fmt.Errorf("undeclared or missing parent %q for %q", ancestor, entry.Path)
				}
				if declared[ancestor] == spec.OutputDirectory {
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
	if found != len(declared) {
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

// Project returns the subset of a producer manifest requested by a consumer
// selection. The result keeps only the selected paths and the entries that
// realize them: a selected file contributes its single entry, a selected
// directory contributes its whole subtree (including nested directories).
//
// A selected path that the producer does not provide fails here, before a
// consumer process is started. An empty selection is the whole-artifact
// default and returns the manifest unchanged.
func Project(manifest Manifest, selection []string) (Manifest, error) {
	if err := spec.ValidateSelection(selection); err != nil {
		return Manifest{}, err
	}
	selection = spec.NormalizeSelection(selection)
	if len(selection) == 0 {
		return manifest, nil
	}
	byPath := make(map[string]Entry, len(manifest.Entries))
	for _, entry := range manifest.Entries {
		byPath[entry.Path] = entry
	}
	chosen := make(map[string]Entry, len(selection))
	var declarations []spec.OutputDeclaration
	for _, name := range selection {
		entry, exists := byPath[name]
		if !exists {
			return Manifest{}, fmt.Errorf("dependency does not provide selected path %q", name)
		}
		chosen[name] = entry
		declarations = append(declarations, spec.OutputDeclaration{Path: name, Kind: entry.Kind})
		if entry.Kind != spec.OutputDirectory {
			continue
		}
		prefix := name + "/"
		for _, descendant := range manifest.Entries {
			if strings.HasPrefix(descendant.Path, prefix) {
				chosen[descendant.Path] = descendant
			}
		}
	}
	sort.Slice(declarations, func(i, j int) bool { return declarations[i].Path < declarations[j].Path })
	entries := make([]Entry, 0, len(chosen))
	for _, entry := range chosen {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	projected := Manifest{Version: contract.Version, Declarations: declarations, Entries: entries}
	if err := projected.Validate(); err != nil {
		return Manifest{}, err
	}
	return projected, nil
}

func (m Manifest) Encode() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return contract.Marshal(m)
}

// Digest identifies the encoded manifest, matching how the store addresses
// stored manifests.
func (m Manifest) Digest() (contract.Digest, error) {
	data, err := m.Encode()
	if err != nil {
		return "", err
	}
	return DigestBytes(data), nil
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
}
