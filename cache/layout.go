package cache

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"forgecache/internal/contract"
)

type layout struct {
	Version         int    `json:"version"`
	BlobAddress     string `json:"blob_address"`
	ActionAddress   string `json:"action_address"`
	TreeAddress     string `json:"tree_address"`
	ManifestAddress string `json:"manifest_address"`
	Sharding        string `json:"sharding"`
}

var v1Layout = layout{
	Version:         contract.Version,
	BlobAddress:     "sha256",
	ActionAddress:   "forgecache/action/v1",
	TreeAddress:     "forgecache/tree/v1",
	ManifestAddress: "forgecache/outputs/v1",
	Sharding:        "hex-prefix-2",
}

// layoutV2 identifies the v2 action index generation. Object addressing is
// unchanged, so the marker only names the new index directory and its key
// algorithm. It lives in a separate marker file: the v1 "format" marker
// keeps its exact bytes so old tools keep opening the store.
type layoutV2 struct {
	Version       int    `json:"version"`
	ActionAddress string `json:"action_address"`
	ActionIndex   string `json:"action_index"`
	Sharding      string `json:"sharding"`
}

var v2Layout = layoutV2{
	Version:       IndexV2,
	ActionAddress: "forgecache/action/v2",
	ActionIndex:   indexV2Dir,
	Sharding:      "hex-prefix-2",
}

// A missing marker is supported for pre-marker v1 stores. A present marker is
// authoritative and must be validated before normal operations can proceed.
func (s *Store) checkLayout(ctx context.Context) error {
	err := s.checkMarker(ctx, "format", func(data []byte) error {
		var current layout
		if err := contract.Canonical(data, &current); err != nil {
			return err
		}
		if current != v1Layout {
			return fmt.Errorf("unsupported store layout: %+v", current)
		}
		return nil
	}, v1Layout)
	if err != nil {
		return err
	}
	return s.checkMarker(ctx, "format2", func(data []byte) error {
		var current layoutV2
		if err := contract.Canonical(data, &current); err != nil {
			return err
		}
		if current != v2Layout {
			return fmt.Errorf("unsupported v2 index layout: %+v", current)
		}
		return nil
	}, v2Layout)
}

func (s *Store) checkMarker(ctx context.Context, name string, validate func([]byte) error, initial any) error {
	path := s.path(name)
	read := func() error {
		data, err := contract.ReadFile(path, contract.MaxRecord)
		if err != nil {
			return err
		}
		return validate(data)
	}
	if err := read(); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return s.Update(ctx, func(_ *Tx) error {
		if err := read(); !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		data, err := contract.Marshal(initial)
		if err != nil {
			return err
		}
		return contract.WriteFile(path, data, 0600)
	})
}
