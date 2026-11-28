package spec

import (
	"reflect"
	"strings"
	"testing"

	"forgecache/internal/contract"
)

func TestSelectionNormalizationAndKey(t *testing.T) {
	input := contract.Sum([]byte("tree"))
	output := contract.Sum([]byte("manifest"))
	base := ActionSpec{
		ID: "consumer", Input: ".", Command: []string{"/bin/sh"},
		Outputs:   []OutputDeclaration{},
		DependsOn: []string{"producer"},
		Selects:   map[string][]string{"producer": {"build/wanted.txt", "build/extra.txt"}},
	}
	first, err := Bind(base, "linux", input, []Dependency{{ID: "producer", Manifest: output}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first.Dependencies[0].Select, []string{"build/extra.txt", "build/wanted.txt"}) {
		t.Fatalf("selection not normalized: %+v", first.Dependencies[0].Select)
	}
	// Reordered input yields the same bound action and key.
	reordered := base
	reordered.Selects = map[string][]string{"producer": {"build/extra.txt", "build/wanted.txt"}}
	second, err := Bind(reordered, "linux", input, []Dependency{{ID: "producer", Manifest: output}})
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("equivalent selections differ: %+v %+v %v", first, second, err)
	}
	// A different selection changes the key.
	changed := base
	changed.Selects = map[string][]string{"producer": {"build/extra.txt"}}
	third, err := Bind(changed, "linux", input, []Dependency{{ID: "producer", Manifest: output}})
	if err != nil {
		t.Fatal(err)
	}
	originalKey, _ := first.Key()
	changedKey, _ := third.Key()
	if originalKey == changedKey {
		t.Fatal("selection must participate in the action key")
	}
	// A binding that disagrees with the plan selection is rejected.
	if _, err := Bind(base, "linux", input, []Dependency{{ID: "producer", Manifest: output, Select: []string{"build/wanted.txt"}}}); err == nil {
		t.Fatal("binding selection out of sync with the plan was accepted")
	}
}

func TestActionCanonicalOrderAndRead(t *testing.T) {
	input := contract.Sum([]byte("tree"))
	output := contract.Sum([]byte("manifest"))
	action := ActionSpec{
		ID: "one", Input: "src",
		Command:   []string{"/bin/sh", "-eu", "-c", "printf a"},
		Env:       map[string]string{"Z": "last", "A": "first"},
		Outputs:   []OutputDeclaration{{Path: "z", Kind: OutputFile}, {Path: "a", Kind: OutputFile}},
		DependsOn: []string{"right", "left"},
	}
	a, err := Bind(action, "linux-fixture", input, []Dependency{{ID: "left", Manifest: output}, {ID: "right", Manifest: output}})
	if err != nil {
		t.Fatal(err)
	}
	action.ID, action.Input, action.WorkDir, action.TimeoutMS = "one-alias", "other", ".", DefaultTimeout
	action.Env = map[string]string{"A": "first", "Z": "last"}
	action.Outputs[0], action.Outputs[1] = action.Outputs[1], action.Outputs[0]
	action.DependsOn[0], action.DependsOn[1] = action.DependsOn[1], action.DependsOn[0]
	b, err := Bind(action, "linux-fixture", input, []Dependency{{ID: "right", Manifest: output}, {ID: "left", Manifest: output}})
	if err != nil || !reflect.DeepEqual(a, b) {
		t.Fatalf("equivalence %+v %+v %v", a, b, err)
	}
	encoded, err := a.Encode()
	if err != nil {
		t.Fatal(err)
	}
	read, err := DecodeV1(encoded)
	if err != nil || !reflect.DeepEqual(a, read) {
		t.Fatalf("read %+v: %v", read, err)
	}
	if _, err := DecodeV1(append(encoded, '\n')); err == nil {
		t.Fatal("v1 storage decoder accepted noncanonical JSON")
	}
	original, err := a.Key()
	if err != nil {
		t.Fatal(err)
	}
	b.Command[1], b.Command[2] = b.Command[2], b.Command[1]
	reordered, err := b.Key()
	if err != nil || original == reordered {
		t.Fatalf("argv reorder: %q %q %v", original, reordered, err)
	}
}

func TestPlanValidation(t *testing.T) {
	table := map[string]string{
		"duplicate-field":   `{"version":1,"version":1,"toolchain":"x","actions":[]}`,
		"missing-action":    `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["b"]}]}`,
		"cycle":             `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["b"]},{"id":"b","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["a"]}]}`,
		"overlap":           `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":"d","kind":"directory"},{"path":"d/f","kind":"file"}]}]}`,
		"escape":            `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"../s","command":["/bin/sh"],"outputs":[]}]}`,
		"reserved-dir":      `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":".forgecache/deps","kind":"directory"}]}]}`,
		"no-outs":           `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"]}]}`,
		"select-undeclared": `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"select":{"b":["x"]}}]}`,
		"select-escape":     `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["b"],"select":{"b":["../x"]}},{"id":"b","input":"s","command":["/bin/sh"],"outputs":[]}]}`,
		"select-overlap":    `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["b"],"select":{"b":["d","d/f"]}},{"id":"b","input":"s","command":["/bin/sh"],"outputs":[]}]}`,
		"select-reserved":   `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["b"],"select":{"b":[".forgecache/x"]}},{"id":"b","input":"s","command":["/bin/sh"],"outputs":[]}]}`,
	}
	for name, input := range table {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodePlan([]byte(input)); err == nil {
				t.Fatal("invalid plan was accepted")
			}
		})
	}
	const plan = `{"version":1,"toolchain":"x","actions":[{"id":"z","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["a"]},{"id":"b","input":"s","command":["/bin/sh"],"outputs":[]},{"id":"a","input":"s","command":["/bin/sh"],"outputs":[]}]}`
	parsed, err := DecodePlan([]byte(plan))
	if err != nil {
		t.Fatal(err)
	}
	graph, err := parsed.Graph()
	if err != nil || strings.Join(graph.Order, ",") != "a,b,z" {
		t.Fatalf("order %+v: %v", graph.Order, err)
	}
}
