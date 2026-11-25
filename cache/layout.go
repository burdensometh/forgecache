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

// A missing marker is supported for pre-marker v1 stores. A present marker is
// authoritative and must be validated before normal operations can proceed.
func (s *Store) checkLayout(ctx context.Context) error {
	path := s.path("format")
	read := func() error {
		data, err := contract.ReadFile(path, contract.MaxRecord)
		if err != nil {
			return err
		}
		var current layout
		if err := contract.Canonical(data, &current); err != nil {
			return err
		}
		if current != v1Layout {
			return fmt.Errorf("unsupported store layout: %+v", current)
		}
		return nil
	}
	if err := read(); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return s.Update(ctx, func(_ *Tx) error {
		if err := read(); !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		data, err := contract.Marshal(v1Layout)
		if err != nil {
			return err
		}
		return contract.WriteFile(path, data, 0600)
	})
}
