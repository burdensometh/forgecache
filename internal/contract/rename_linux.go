package contract

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// Serialize cooperating ForgeCache publishers within a destination parent.
// The parent is a trusted path and must not be mutated during publication.
func renameNew(source, target string) error {
	dir, err := os.Open(filepath.Dir(target))
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	if _, err := os.Lstat(target); err == nil {
		return fmt.Errorf("%w: destination already exists: %s", ErrConflict, target)
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.Rename(source, target)
}
