package outputs

import (
	"reflect"
	"testing"

	"forgecache/internal/contract"
	"forgecache/spec"
)

func sampleManifest() Manifest {
	return Manifest{
		Version:      1,
		Declarations: []spec.OutputDeclaration{{Path: "dist", Kind: spec.OutputDirectory}},
		Entries: []Entry{
			{Path: "dist", Kind: spec.OutputDirectory},
			{Path: "dist/empty", Kind: spec.OutputDirectory},
			{Path: "dist/nested", Kind: spec.OutputDirectory},
			{Path: "dist/nested/inner.txt", Kind: spec.OutputFile, Blob: contract.Sum([]byte("inner")), Size: 5},
			{Path: "dist/note.txt", Kind: spec.OutputFile, Blob: contract.Sum([]byte("note")), Size: 4},
			{Path: "dist/run", Kind: spec.OutputFile, Blob: contract.Sum([]byte("run")), Size: 3, Executable: true},
		},
	}
}

func TestProjectWholeArtifact(t *testing.T) {
	manifest := sampleManifest()
	projected, err := Project(manifest, nil)
	if err != nil || !reflect.DeepEqual(projected, manifest) {
		t.Fatalf("empty selection should keep manifest: %v", err)
	}
}

func TestProjectFileAndDirectory(t *testing.T) {
	manifest := sampleManifest()
	file, err := Project(manifest, []string{"dist/note.txt"})
	if err != nil {
		t.Fatal(err)
	}
	want := Manifest{
		Version:      1,
		Declarations: []spec.OutputDeclaration{{Path: "dist/note.txt", Kind: spec.OutputFile}},
		Entries: []Entry{
			{Path: "dist/note.txt", Kind: spec.OutputFile, Blob: contract.Sum([]byte("note")), Size: 4},
		},
	}
	if !reflect.DeepEqual(file, want) {
		t.Fatalf("file projection %+v", file)
	}
	subtree, err := Project(manifest, []string{"dist/nested"})
	if err != nil {
		t.Fatal(err)
	}
	wantTree := Manifest{
		Version:      1,
		Declarations: []spec.OutputDeclaration{{Path: "dist/nested", Kind: spec.OutputDirectory}},
		Entries: []Entry{
			{Path: "dist/nested", Kind: spec.OutputDirectory},
			{Path: "dist/nested/inner.txt", Kind: spec.OutputFile, Blob: contract.Sum([]byte("inner")), Size: 5},
		},
	}
	if !reflect.DeepEqual(subtree, wantTree) {
		t.Fatalf("subtree projection %+v", subtree)
	}
}

func TestProjectDigestStableAcrossUnselectedChanges(t *testing.T) {
	before := sampleManifest()
	after := sampleManifest()
	after.Entries[3].Blob = contract.Sum([]byte("different inner"))
	beforeDigest, err := mustProjectDigest(before, []string{"dist/note.txt"})
	if err != nil {
		t.Fatal(err)
	}
	afterDigest, err := mustProjectDigest(after, []string{"dist/note.txt"})
	if err != nil {
		t.Fatal(err)
	}
	if beforeDigest != afterDigest {
		t.Fatalf("unselected change altered projection: %s vs %s", beforeDigest, afterDigest)
	}
	changed, err := mustProjectDigest(after, []string{"dist/nested/inner.txt"})
	if err != nil {
		t.Fatal(err)
	}
	want, _ := mustProjectDigest(before, []string{"dist/nested/inner.txt"})
	if changed == want {
		t.Fatal("selected change should alter projection digest")
	}
}

func mustProjectDigest(manifest Manifest, selection []string) (contract.Digest, error) {
	projected, err := Project(manifest, selection)
	if err != nil {
		return "", err
	}
	return projected.Digest()
}

func TestProjectMissingPath(t *testing.T) {
	if _, err := Project(sampleManifest(), []string{"dist/absent"}); err == nil {
		t.Fatal("missing selected path should fail")
	}
}
