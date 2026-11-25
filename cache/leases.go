package cache

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"syscall"

	"forgecache/internal/contract"
)

func (tx *Tx) ReadLease(id string) ([]byte, error) {
	if err := tx.check(false); err != nil {
		return nil, err
	}
	if !contract.Identifier(id) {
		return nil, fmt.Errorf("invalid lease id %q", id)
	}
	return contract.ReadFile(tx.store.path("leases", id), contract.MaxRecord)
}

func (tx *Tx) WriteLease(id string, value []byte) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if !contract.Identifier(id) || len(value) > contract.MaxRecord {
		return fmt.Errorf("invalid lease id or size")
	}
	return contract.WriteFileContext(tx.ctx, tx.store.path("leases", id), value, 0600)
}

func (tx *Tx) DeleteLease(id string) error {
	if err := tx.check(true); err != nil {
		return err
	}
	if !contract.Identifier(id) {
		return fmt.Errorf("invalid lease id %q", id)
	}
	return contract.RemoveFile(tx.store.path("leases", id))
}

func (tx *Tx) LeaseIDs() ([]string, error) {
	if err := tx.check(false); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(tx.store.path("leases"))
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(entries))
	for _, item := range entries {
		if contract.Identifier(item.Name()) {
			if !item.Type().IsRegular() {
				return nil, contract.Corrupt("invalid lease record type: %s", item.Name())
			}
			ids = append(ids, item.Name())
		}
	}
	return ids, nil
}

func (tx *Tx) ClaimGuard(id string) (*os.File, error) {
	if err := tx.check(true); err != nil {
		return nil, err
	}
	if !contract.Identifier(id) {
		return nil, fmt.Errorf("invalid guard id %q", id)
	}
	return lockContext(tx.ctx, tx.store.path("guards", id), true)
}

func (tx *Tx) GuardActive(id string) (bool, error) {
	if err := tx.check(false); err != nil {
		return false, err
	}
	if !contract.Identifier(id) {
		return false, fmt.Errorf("invalid guard id %q", id)
	}
	file, err := os.Open(tx.store.path("guards", id))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	for {
		err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return true, nil
		}
		return false, err
	}
}

func (tx *Tx) DeleteGuard(id string) error {
	if err := tx.check(true); err != nil {
		return err
	}
	active, err := tx.GuardActive(id)
	if err != nil {
		return err
	}
	if active {
		return fmt.Errorf("%w: active guard %q", contract.ErrConflict, id)
	}
	return contract.RemoveFile(tx.store.path("guards", id))
}
