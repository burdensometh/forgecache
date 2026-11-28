package spec

import (
	"reflect"
	"strings"
	"testing"

	"forgecache/internal/contract"
)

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

func TestOptionalOutputsBindIntoIdentity(t *testing.T) {
	input := contract.Sum([]byte("tree"))
	base := ActionSpec{
		ID: "one", Input: "src",
		Command: []string{"/bin/sh", "-eu", "-c", "printf a"},
		Outputs: []OutputDeclaration{{Path: "report", Kind: OutputFile}},
	}
	required, err := Bind(base, "linux-fixture", input, nil)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := required.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "optional") {
		t.Fatalf("required-only v1 action encoding changed: %s", encoded)
	}
	base.Outputs = append(base.Outputs, OutputDeclaration{Path: "debug", Kind: OutputFile, Optional: true})
	optional, err := Bind(base, "linux-fixture", input, nil)
	if err != nil {
		t.Fatal(err)
	}
	requiredKey, err := required.Key()
	if err != nil {
		t.Fatal(err)
	}
	optionalKey, err := optional.Key()
	if err != nil {
		t.Fatal(err)
	}
	if requiredKey == optionalKey {
		t.Fatalf("optional declaration did not change the action key %q", optionalKey)
	}
	base.Outputs[1].Optional = false
	again, err := Bind(base, "linux-fixture", input, nil)
	if err != nil {
		t.Fatal(err)
	}
	againKey, err := again.Key()
	if err != nil || againKey == optionalKey {
		t.Fatalf("explicitly required output kept optional key %q: %v", againKey, err)
	}
	read, err := DecodeV1(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(read.Outputs) != 1 || read.Outputs[0].Optional {
		t.Fatalf("v1 record without the field decoded as optional: %+v", read.Outputs)
	}
}

func TestOptionalOutputValidation(t *testing.T) {
	table := map[string]string{
		"duplicate":    `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":"o","kind":"file"},{"path":"o","kind":"file","optional":true}]}]}`,
		"overlap":      `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":"d","kind":"directory"},{"path":"d/f","kind":"file","optional":true}]}]}`,
		"reserved-dir": `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":".forgecache/o","kind":"file","optional":true}]}]}`,
		"bad-kind":     `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":"o","kind":"link","optional":true}]}]}`,
	}
	for name, input := range table {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodePlan([]byte(input)); err == nil {
				t.Fatal("invalid plan was accepted")
			}
		})
	}
	const plan = `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":"o","kind":"file","optional":true},{"path":"d","kind":"directory","optional":true}]}]}`
	parsed, err := DecodePlan([]byte(plan))
	if err != nil {
		t.Fatal(err)
	}
	outputs := parsed.Actions[0].Outputs
	if !outputs[0].Optional || !outputs[1].Optional {
		t.Fatalf("optional declarations did not decode: %+v", outputs)
	}
}

func TestPlanValidation(t *testing.T) {
	table := map[string]string{
		"duplicate-field": `{"version":1,"version":1,"toolchain":"x","actions":[]}`,
		"missing-action":  `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["b"]}]}`,
		"cycle":           `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["b"]},{"id":"b","input":"s","command":["/bin/sh"],"outputs":[],"depends_on":["a"]}]}`,
		"overlap":         `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":"d","kind":"directory"},{"path":"d/f","kind":"file"}]}]}`,
		"escape":          `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"../s","command":["/bin/sh"],"outputs":[]}]}`,
		"reserved-dir":    `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"],"outputs":[{"path":".forgecache/deps","kind":"directory"}]}]}`,
		"no-outs":         `{"version":1,"toolchain":"x","actions":[{"id":"a","input":"s","command":["/bin/sh"]}]}`,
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
