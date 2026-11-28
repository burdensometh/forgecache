package outputs

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"forgecache/internal/contract"
	"forgecache/spec"
)

type blobSink struct {
	blobs map[contract.Digest][]byte
}

func newBlobSink() *blobSink {
	return &blobSink{blobs: make(map[contract.Digest][]byte)}
}

func (s *blobSink) PutBlob(reader io.Reader) (contract.Digest, int64, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return "", 0, err
	}
	digest := contract.Sum(data)
	s.blobs[digest] = data
	return digest, int64(len(data)), nil
}

func (s *blobSink) CopyBlob(digest contract.Digest, size int64, writer io.Writer) error {
	data, exists := s.blobs[digest]
	if !exists || int64(len(data)) != size {
		return contract.Corrupt("blob %s unavailable in test sink", digest)
	}
	_, err := writer.Write(data)
	return err
}

func workspace(t *testing.T, files map[string]string) *os.Root {
	t.Helper()
	dir := t.TempDir()
	for name, contents := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(contents), 0644); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	return root
}

func optional(path, kind string) spec.OutputDeclaration {
	return spec.OutputDeclaration{Path: path, Kind: kind, Optional: true}
}

func TestCollectMissingOptionalOutputs(t *testing.T) {
	declarations := []spec.OutputDeclaration{
		{Path: "result", Kind: spec.OutputFile},
		optional("debug.log", spec.OutputFile),
		optional("extra", spec.OutputDirectory),
	}
	root := workspace(t, map[string]string{"result": "payload"})
	manifest, err := Collect(context.Background(), root, declarations, newBlobSink())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(manifest.Missing, []string{"debug.log", "extra"}) {
		t.Fatalf("missing outputs %+v", manifest.Missing)
	}
	if len(manifest.Entries) != 1 || manifest.Entries[0].Path != "result" {
		t.Fatalf("entries %+v", manifest.Entries)
	}
	encoded, err := manifest.Encode()
	if err != nil {
		t.Fatal(err)
	}
	read, err := DecodeV1(encoded)
	if err != nil || !reflect.DeepEqual(read.Missing, manifest.Missing) {
		t.Fatalf("round trip %+v: %v", read, err)
	}
}

func TestCollectOptionalWrongTypeFails(t *testing.T) {
	table := map[string]struct {
		decl  spec.OutputDeclaration
		files map[string]string
	}{
		"file as directory":     {optional("o", spec.OutputFile), map[string]string{"o/inner": "x"}},
		"directory as file":     {optional("o", spec.OutputDirectory), map[string]string{"o": "x"}},
		"parent not directory":  {optional("o/inner", spec.OutputFile), map[string]string{"o": "x"}},
		"required still absent": {spec.OutputDeclaration{Path: "o", Kind: spec.OutputFile}, nil},
	}
	for name, item := range table {
		t.Run(name, func(t *testing.T) {
			root := workspace(t, item.files)
			if _, err := Collect(context.Background(), root, []spec.OutputDeclaration{item.decl}, newBlobSink()); err == nil {
				t.Fatal("collect accepted an invalid optional output")
			}
		})
	}
}

func TestCollectEmptyOptionalIsNotMissing(t *testing.T) {
	declarations := []spec.OutputDeclaration{optional("empty", spec.OutputFile)}
	sink := newBlobSink()
	root := workspace(t, map[string]string{"empty": ""})
	manifest, err := Collect(context.Background(), root, declarations, sink)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Missing) != 0 || len(manifest.Entries) != 1 {
		t.Fatalf("empty file collected as %+v", manifest)
	}
	entry := manifest.Entries[0]
	if entry.Kind != spec.OutputFile || entry.Size != 0 || entry.Blob != contract.Sum(nil) {
		t.Fatalf("empty file entry %+v", entry)
	}
	destination := t.TempDir()
	if err := Materialize(context.Background(), manifest, destination, sink); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(destination, "empty"))
	if err != nil || info.Size() != 0 {
		t.Fatalf("materialized empty file %+v: %v", info, err)
	}
}

func TestMaterializeSkipsMissingOutputs(t *testing.T) {
	declarations := []spec.OutputDeclaration{
		{Path: "result", Kind: spec.OutputFile},
		optional("debug.log", spec.OutputFile),
	}
	sink := newBlobSink()
	root := workspace(t, map[string]string{"result": "payload"})
	manifest, err := Collect(context.Background(), root, declarations, sink)
	if err != nil {
		t.Fatal(err)
	}
	destination := t.TempDir()
	if err := Materialize(context.Background(), manifest, destination, sink); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(destination, "debug.log")); !os.IsNotExist(err) {
		t.Fatalf("missing optional materialized: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(destination, "result"))
	if err != nil || string(data) != "payload" {
		t.Fatalf("required output %q: %v", data, err)
	}
}

func TestManifestMissingValidation(t *testing.T) {
	file := Entry{Path: "result", Kind: spec.OutputFile, Blob: contract.Sum([]byte("x")), Size: 1}
	base := func() Manifest {
		return Manifest{
			Version: contract.Version,
			Declarations: []spec.OutputDeclaration{
				optional("debug", spec.OutputFile),
				{Path: "result", Kind: spec.OutputFile},
			},
			Entries: []Entry{file},
			Missing: []string{"debug"},
		}
	}
	valid := base()
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid manifest with missing optional: %v", err)
	}
	required := base()
	required.Declarations[0].Optional = false
	if err := required.Validate(); err == nil {
		t.Fatal("required output accepted as missing")
	}
	undeclared := base()
	undeclared.Missing = []string{"other"}
	if err := undeclared.Validate(); err == nil {
		t.Fatal("undeclared output accepted as missing")
	}
	duplicated := base()
	duplicated.Missing = []string{"debug", "debug"}
	if err := duplicated.Validate(); err == nil {
		t.Fatal("duplicate missing entries accepted")
	}
	stored := base()
	stored.Entries = append(stored.Entries, Entry{Path: "debug", Kind: spec.OutputFile, Blob: contract.Sum(nil)})
	if err := stored.Validate(); err == nil {
		t.Fatal("output both stored and missing accepted")
	}
	unaccounted := base()
	unaccounted.Missing = nil
	if err := unaccounted.Validate(); err == nil {
		t.Fatal("optional output neither stored nor missing accepted")
	}
}
