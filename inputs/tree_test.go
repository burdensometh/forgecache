package inputs

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"forgecache/internal/contract"
)

func TestTreeExecutableRoundTripAndLegacyEncoding(t *testing.T) {
	plain := File{Path: "a", Blob: digestOf("x"), Size: 1}
	runnable := File{Path: "b", Blob: digestOf("x"), Size: 1, Executable: true}
	legacy := Tree{Version: 1, Files: []File{plain}}
	encoded, err := legacy.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"version":1,"files":[{"path":"a","blob":"` + string(digestOf("x")) + `","size":1}]}`; string(encoded) != want {
		t.Fatalf("plain tree encoding changed legacy bytes:\n got %s\nwant %s", encoded, want)
	}
	withBits := Tree{Version: 1, Files: []File{plain, runnable}}
	data, err := withBits.Encode()
	if err != nil {
		t.Fatal(err)
	}
	read, err := DecodeV1(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(read.Files) != 2 || read.Files[0].Executable || !read.Files[1].Executable {
		t.Fatalf("executable bit did not round trip: %+v", read.Files)
	}
	plainDigest, err := legacy.Digest()
	if err != nil {
		t.Fatal(err)
	}
	bitDigest, err := withBits.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if plainDigest == bitDigest {
		t.Fatal("executable bit did not affect the tree digest")
	}
}

func TestCaptureAndCheckoutExecutableBits(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	payload := []byte("#!/bin/sh\nexit 0\n")
	if err := os.WriteFile(filepath.Join(source, "run"), payload, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(source, "run"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "plain"), payload, 0644); err != nil {
		t.Fatal(err)
	}
	dir, err := os.OpenRoot(source)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	store := &memoryBlobs{data: map[string][]byte{}}
	plainTree, err := Capture(ctx, dir, ".", store, false)
	if err != nil {
		t.Fatal(err)
	}
	bitTree, err := Capture(ctx, dir, ".", store, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range plainTree.Files {
		if entry.Executable {
			t.Fatalf("default capture recorded an executable bit: %+v", entry)
		}
	}
	modes := map[string]bool{}
	for _, entry := range bitTree.Files {
		modes[entry.Path] = entry.Executable
	}
	if modes["run"] != true || modes["plain"] != false {
		t.Fatalf("captured modes: %+v", modes)
	}
	plainDigest, _ := plainTree.Digest()
	bitDigest, _ := bitTree.Digest()
	if plainDigest == bitDigest {
		t.Fatal("opt-in capture did not produce a distinct tree digest")
	}

	out := filepath.Join(root, "out")
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	if err := Checkout(ctx, bitTree, out, store); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]os.FileMode{"run": 0755, "plain": 0644} {
		info, err := os.Stat(filepath.Join(out, name))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != want {
			t.Fatalf("%s mode = %v, want %v", name, info.Mode().Perm(), want)
		}
	}

	// Modification time alone must not change the tree digest.
	later := nowPlus()
	if err := os.Chtimes(filepath.Join(source, "run"), later, later); err != nil {
		t.Fatal(err)
	}
	touched, err := Capture(ctx, dir, ".", store, true)
	if err != nil {
		t.Fatal(err)
	}
	touchedDigest, _ := touched.Digest()
	if touchedDigest != bitDigest {
		t.Fatal("mtime change altered the tree digest")
	}
}

type memoryBlobs struct {
	data map[string][]byte
}

func (m *memoryBlobs) PutBlob(reader io.Reader) (contract.Digest, int64, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return "", 0, err
	}
	digest := digestOf(string(data))
	m.data[string(digest)] = data
	return digest, int64(len(data)), nil
}

func (m *memoryBlobs) CopyBlob(digest contract.Digest, size int64, target io.Writer) error {
	data, ok := m.data[string(digest)]
	if !ok {
		return os.ErrNotExist
	}
	_, err := target.Write(data)
	return err
}

func digestOf(value string) contract.Digest {
	return contract.Sum([]byte(value))
}

func nowPlus() time.Time {
	return time.Now().Add(time.Hour)
}
