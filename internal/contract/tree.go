package contract

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
)

const MaxEntries = 100000

type BlobWriter interface {
	PutBlob(io.Reader) (Digest, int64, error)
}

type BlobReader interface {
	CopyBlob(Digest, int64, io.Writer) error
}

// Inspect resolves declared paths without accepting symlink parents.
func Inspect(root *os.Root, name string) (fs.FileInfo, error) {
	if name == "." {
		return root.Lstat(name)
	}
	if err := Relative(name); err != nil {
		return nil, err
	}
	for i, c := range name {
		if c != '/' {
			continue
		}
		prefix := name[:i]
		info, err := root.Lstat(prefix)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("path parent %q is not a directory", prefix)
		}
	}
	return root.Lstat(name)
}

// OpenRegular compares the inspected inode to the opened inode and uses a
// nonblocking open so a concurrent replacement with a pipe cannot block it.
func OpenRegular(root *os.Root, name string, expected fs.FileInfo) (*os.File, error) {
	if !expected.Mode().IsRegular() {
		return nil, fmt.Errorf("unsupported file type at %q", name)
	}
	file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() || !os.SameFile(expected, info) {
		file.Close()
		return nil, fmt.Errorf("file changed during open: %q", name)
	}
	return file, nil
}

func VerifyUnchanged(root *os.Root, file *os.File, name string, before fs.FileInfo, size int64) error {
	after, err := file.Stat()
	if err != nil {
		return err
	}
	current, err := Inspect(root, name)
	if err != nil {
		return err
	}
	if !os.SameFile(after, current) || before.Size() != after.Size() || size != after.Size() ||
		before.Mode() != after.Mode() || !before.ModTime().Equal(after.ModTime()) {
		return fmt.Errorf("file changed during capture: %q", name)
	}
	return nil
}

func ExtractFile(destination, name string, mode fs.FileMode, write func(io.Writer) error) error {
	target := filepath.Join(destination, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
		return err
	}
	file, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := write(file); err != nil {
		return err
	}
	if err := file.Chmod(mode); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return file.Close()
}

func ParentDirectories(name string) []string {
	var ancestors []string
	for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
		ancestors = append(ancestors, parent)
	}
	return ancestors
}

func Corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

func AbsDisjoint(left, right string) bool {
	left = filepath.Clean(left)
	right = filepath.Clean(right)
	return !pathContains(left, right) && !pathContains(right, left)
}

func pathContains(parent, child string) bool {
	relative, err := filepath.Rel(parent, child)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}
