package contract

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

func ReadBounded(reader io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err == nil && int64(len(data)) > limit {
		err = ErrLimit
	}
	return data, err
}

func ReadFile(path string, limit int64) ([]byte, error) {
	file, _, err := OpenStorageFile(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return ReadBounded(file, limit)
}

func OpenStorageFile(path string) (*os.File, fs.FileInfo, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, syscall.ELOOP) {
		return nil, nil, Corrupt("unexpected link at %s", path)
	}
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		file.Close()
		return nil, nil, Corrupt("not a regular file: %s", path)
	}
	return file, info, nil
}

func SyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func EnsureDir(path string, mode fs.FileMode) error {
	info, err := os.Stat(path)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("not a directory: %s", path)
		}
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(path)
	if err := EnsureDir(parent, mode); err != nil {
		return err
	}
	if err := os.Mkdir(path, mode); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	info, err = os.Stat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("not a directory: %s", path)
	}
	return SyncDir(parent)
}

// ReplaceFile builds a same-directory temporary and publishes it with rename.
func ReplaceFile(path string, mode fs.FileMode, write func(io.Writer) error) error {
	return replaceBefore(path, mode, write, nil)
}

func replaceBefore(path string, mode fs.FileMode, write func(io.Writer) error, beforeCommit func() error) error {
	parent := filepath.Dir(path)
	tmp, err := os.CreateTemp(parent, ".forgecache-write-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := write(tmp); err != nil {
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if beforeCommit != nil {
		if err := beforeCommit(); err != nil {
			return err
		}
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	return SyncDir(parent)
}

func WriteFile(path string, data []byte, mode fs.FileMode) error {
	return ReplaceFile(path, mode, func(file io.Writer) error {
		_, err := file.Write(data)
		return err
	})
}

func WriteFileContext(ctx context.Context, path string, data []byte, mode fs.FileMode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return replaceBefore(path, mode, func(file io.Writer) error {
		_, err := file.Write(data)
		return err
	}, ctx.Err)
}

func RemoveFile(path string) error {
	if err := os.Remove(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	return SyncDir(filepath.Dir(path))
}

type ContextReader struct {
	Context context.Context
	Reader  io.Reader
}

func (r ContextReader) Read(p []byte) (int, error) {
	if err := r.Context.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// PublishDir stages an entire directory and only then makes it visible.
// An existing directory is an error, even when it is empty.
func PublishDir(destination string, populate func(string) error) error {
	parent := filepath.Dir(destination)
	if _, err := os.Lstat(destination); err == nil {
		return fmt.Errorf("%w: destination already exists: %s", ErrConflict, destination)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	stage, err := os.MkdirTemp(parent, ".forgecache-result-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	if err := populate(stage); err != nil {
		return err
	}
	if err := SyncDirTree(stage); err != nil {
		return err
	}
	if err := renameNew(stage, destination); err != nil {
		return err
	}
	return SyncDir(parent)
}

func SyncDirTree(path string) error {
	var directories []string
	err := filepath.WalkDir(path, func(name string, entry fs.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			directories = append(directories, name)
		}
		return err
	})
	if err != nil {
		return err
	}
	for i := len(directories) - 1; i >= 0; i-- {
		if err := SyncDir(directories[i]); err != nil {
			return err
		}
	}
	return nil
}
