// Package spec defines the input contract and its stable action identity.
package spec

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"forgecache/internal/contract"
)

const (
	MaxTimeout     = 3600000
	DefaultTimeout = 30000
	MaxActions     = 1024
	MaxOutputs     = 256
	MaxArgs        = 256
	MaxEnv         = 128
)

type TreeDigest = contract.Digest
type ActionKey = contract.Digest

type OutputDeclaration struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
}

const (
	OutputFile      = "file"
	OutputDirectory = "directory"
)

// ActionSpec is the caller-facing contract. Inputs and id are plan-local;
// the input tree and the named dependency manifests enter the action key.
//
// Selects optionally narrows what each direct dependency exposes. The key
// lists dependency IDs, and the value lists the artifact paths that must be
// staged under $FORGECACHE_DEPS/<ID>. A dependency without a selection
// exposes its complete artifact. The selection is part of the action
// identity: only the selected paths and their contents matter, so a change
// in an unselected output does not invalidate the consumer.
type ActionSpec struct {
	ID        string              `json:"id"`
	Input     string              `json:"input"`
	Command   []string            `json:"command"`
	WorkDir   string              `json:"work_dir,omitempty"`
	Env       map[string]string   `json:"env,omitempty"`
	TimeoutMS int                 `json:"timeout_ms,omitempty"`
	Outputs   []OutputDeclaration `json:"outputs"`
	DependsOn []string            `json:"depends_on,omitempty"`
	Selects   map[string][]string `json:"select,omitempty"`
}

type EnvVar struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Dependency is a direct dependency binding. Manifest identifies the
// manifest this consumer materializes from. For a dependency without a
// selection that is the producer's complete result. With a selection it is
// the projection of that result onto the selected paths, so the action key
// reacts to selected content only. Select records the requested paths.
type Dependency struct {
	ID       string          `json:"id"`
	Manifest contract.Digest `json:"manifest"`
	Select   []string        `json:"select,omitempty"`
}

type BoundAction struct {
	Version      int                 `json:"version"`
	Toolchain    string              `json:"toolchain"`
	Tree         TreeDigest          `json:"tree"`
	Command      []string            `json:"command"`
	WorkDir      string              `json:"work_dir"`
	Env          []EnvVar            `json:"env"`
	TimeoutMS    int                 `json:"timeout_ms"`
	Outputs      []OutputDeclaration `json:"outputs"`
	Dependencies []Dependency        `json:"dependencies"`
}

const actionDomain = "forgecache/action/v1"

func Bind(action ActionSpec, toolchain string, tree TreeDigest, deps []Dependency) (BoundAction, error) {
	if err := action.Validate(); err != nil {
		return BoundAction{}, err
	}
	env := make([]EnvVar, 0, len(action.Env))
	for name, value := range action.Env {
		env = append(env, EnvVar{Name: name, Value: value})
	}
	sort.Slice(env, func(i, j int) bool { return env[i].Name < env[j].Name })
	outputs := append([]OutputDeclaration{}, action.Outputs...)
	sort.Slice(outputs, func(i, j int) bool { return outputs[i].Path < outputs[j].Path })
	dependencies := append([]Dependency{}, deps...)
	sort.Slice(dependencies, func(i, j int) bool { return dependencies[i].ID < dependencies[j].ID })
	if len(dependencies) != len(action.DependsOn) {
		return BoundAction{}, fmt.Errorf("dependency bindings do not match action %q", action.ID)
	}
	names := append([]string{}, action.DependsOn...)
	sort.Strings(names)
	for i, name := range names {
		if dependencies[i].ID != name {
			return BoundAction{}, fmt.Errorf("missing dependency binding %q", name)
		}
		selection := action.Selects[name]
		if len(selection) == 0 {
			selection = nil
		}
		if err := bindSelect(&dependencies[i], selection); err != nil {
			return BoundAction{}, fmt.Errorf("dependency %q: %w", name, err)
		}
	}
	workDir := action.WorkDir
	if workDir == "" {
		workDir = "."
	}
	timeout := action.TimeoutMS
	if timeout == 0 {
		timeout = DefaultTimeout
	}
	bound := BoundAction{
		Version: contract.Version, Toolchain: toolchain, Tree: tree,
		Command: append([]string{}, action.Command...), WorkDir: workDir, Env: env,
		TimeoutMS: timeout, Outputs: outputs, Dependencies: dependencies,
	}
	return bound, bound.Validate()
}

// bindSelect normalizes a dependency's selection. A caller may omit the
// binding's Select and inherit the plan-level selection; when it supplies
// both, they must agree. The plan-level selection is authoritative.
func bindSelect(binding *Dependency, selection []string) error {
	if err := ValidateSelection(selection); err != nil {
		return err
	}
	normalized := NormalizeSelection(selection)
	switch {
	case binding.Select == nil:
		binding.Select = normalized
	case len(normalized) == 0:
		if len(binding.Select) != 0 {
			return fmt.Errorf("selection %v was not declared by the plan", binding.Select)
		}
		binding.Select = nil
	default:
		if !sameStrings(binding.Select, normalized) {
			return fmt.Errorf("selection does not match the plan")
		}
		binding.Select = normalized
	}
	return nil
}

// NormalizeSelection returns the sorted, deduplicated selection. An empty
// result means "the whole artifact" and is returned as nil.
func NormalizeSelection(selection []string) []string {
	if len(selection) == 0 {
		return nil
	}
	normalized := append([]string{}, selection...)
	sort.Strings(normalized)
	out := normalized[:0]
	for _, name := range normalized {
		if len(out) == 0 || out[len(out)-1] != name {
			out = append(out, name)
		}
	}
	return out
}

func sameStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func (a ActionSpec) Validate() error {
	if !contract.Identifier(a.ID) {
		return fmt.Errorf("invalid action id %q", a.ID)
	}
	if a.Input != "." {
		if err := contract.Relative(a.Input); err != nil {
			return fmt.Errorf("input: %w", err)
		}
	}
	if err := validateCommand(a.Command); err != nil {
		return err
	}
	if a.WorkDir != "" && a.WorkDir != "." {
		if err := contract.WorkspacePath(a.WorkDir); err != nil {
			return fmt.Errorf("work directory: %w", err)
		}
	}
	if a.TimeoutMS < 0 || a.TimeoutMS > MaxTimeout {
		return fmt.Errorf("timeout_ms must be between 0 and %d", MaxTimeout)
	}
	if err := ValidateOutputs(a.Outputs); err != nil {
		return err
	}
	if len(a.Env) > MaxEnv {
		return fmt.Errorf("too many environment variables")
	}
	for name, value := range a.Env {
		if err := validateEnv(name, value); err != nil {
			return err
		}
	}
	seen := make(map[string]bool, len(a.DependsOn))
	for _, name := range a.DependsOn {
		if !contract.Identifier(name) || name == a.ID || seen[name] {
			return fmt.Errorf("invalid or repeated dependency %q", name)
		}
		seen[name] = true
	}
	for name, selection := range a.Selects {
		if !seen[name] {
			return fmt.Errorf("selection names undeclared dependency %q", name)
		}
		if err := ValidateSelection(selection); err != nil {
			return fmt.Errorf("dependency %q selection: %w", name, err)
		}
	}
	return nil
}

// ValidateSelection checks a dependency selection. An empty selection is the
// "whole artifact" default and is always valid. Selected paths use the same
// workspace-path rules as output declarations, and may not overlap: a
// selected directory already exposes everything beneath it.
func ValidateSelection(selection []string) error {
	if len(selection) > MaxOutputs {
		return fmt.Errorf("too many selected paths")
	}
	seen := make(map[string]bool, len(selection))
	for _, name := range selection {
		if err := contract.WorkspacePath(name); err != nil {
			return fmt.Errorf("selected path: %w", err)
		}
		if seen[name] {
			return fmt.Errorf("duplicate selected path %q", name)
		}
		seen[name] = true
	}
	for name := range seen {
		for prefix := name; strings.Contains(prefix, "/"); {
			prefix = prefix[:strings.LastIndexByte(prefix, '/')]
			if seen[prefix] {
				return fmt.Errorf("overlapping selected paths %q and %q", prefix, name)
			}
		}
	}
	return nil
}

func (a BoundAction) Validate() error {
	if a.Version != contract.Version || !a.Tree.Valid() || !validText(a.Toolchain, 128) || a.Toolchain == "" {
		return fmt.Errorf("invalid action version, tree, or toolchain")
	}
	if err := validateCommand(a.Command); err != nil {
		return err
	}
	if a.WorkDir != "." {
		if err := contract.WorkspacePath(a.WorkDir); err != nil {
			return err
		}
	}
	if a.TimeoutMS <= 0 || a.TimeoutMS > MaxTimeout {
		return fmt.Errorf("invalid bound timeout")
	}
	if a.Env == nil || a.Outputs == nil || a.Dependencies == nil || len(a.Env) > MaxEnv || len(a.Dependencies) >= MaxActions {
		return fmt.Errorf("invalid v1 collections")
	}
	if err := validateOutputs(a.Outputs); err != nil {
		return err
	}
	for i, output := range a.Outputs {
		if i > 0 && a.Outputs[i-1].Path >= output.Path {
			return fmt.Errorf("outputs must be ordered")
		}
	}
	for i, variable := range a.Env {
		if i > 0 && a.Env[i-1].Name >= variable.Name {
			return fmt.Errorf("environment must be ordered and unique")
		}
		if err := validateEnv(variable.Name, variable.Value); err != nil {
			return err
		}
	}
	for i, dep := range a.Dependencies {
		if !contract.Identifier(dep.ID) || !dep.Manifest.Valid() ||
			i > 0 && a.Dependencies[i-1].ID >= dep.ID {
			return fmt.Errorf("invalid or unordered dependency %q", dep.ID)
		}
		if err := ValidateSelection(dep.Select); err != nil {
			return fmt.Errorf("dependency %q selection: %w", dep.ID, err)
		}
		for j := 1; j < len(dep.Select); j++ {
			if dep.Select[j-1] >= dep.Select[j] {
				return fmt.Errorf("dependency %q selection must be ordered and unique", dep.ID)
			}
		}
	}
	return nil
}

func (a BoundAction) Encode() ([]byte, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	return contract.Marshal(a)
}

func DecodeV1(data []byte) (BoundAction, error) {
	var action BoundAction
	if err := contract.Canonical(data, &action); err != nil {
		return BoundAction{}, err
	}
	if err := action.Validate(); err != nil {
		return BoundAction{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return action, nil
}

func (a BoundAction) Key() (ActionKey, error) {
	data, err := a.Encode()
	if err != nil {
		return "", err
	}
	return contract.DomainSum(actionDomain, data), nil
}

func (a BoundAction) Timeout() time.Duration {
	return time.Duration(a.TimeoutMS) * time.Millisecond
}

func validateCommand(argv []string) error {
	if len(argv) == 0 || len(argv) > MaxArgs || argv[0] == "" {
		return fmt.Errorf("command requires executable and at most %d arguments", MaxArgs)
	}
	if !filepath.IsAbs(argv[0]) || filepath.Clean(argv[0]) != argv[0] {
		return fmt.Errorf("command executable must be a clean absolute path: %q", argv[0])
	}
	for i, arg := range argv {
		if !validText(arg, 8192) {
			return fmt.Errorf("invalid command argument %d", i)
		}
	}
	return nil
}

func validateEnv(name, value string) error {
	if name == "" || len(name) > 128 || strings.HasPrefix(name, "FORGECACHE_") || !validText(value, 8192) {
		return fmt.Errorf("invalid environment variable %q", name)
	}
	switch name {
	case "HOME", "PATH", "PWD", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL", "TZ":
		return fmt.Errorf("reserved environment variable %q", name)
	}
	for i, char := range name {
		if char == '_' || char >= 'A' && char <= 'Z' || i > 0 && char >= '0' && char <= '9' {
			continue
		}
		return fmt.Errorf("invalid environment variable %q", name)
	}
	return nil
}

func ValidateOutputs(outputs []OutputDeclaration) error {
	if outputs == nil {
		return fmt.Errorf("missing output declarations")
	}
	return validateOutputs(outputs)
}

func validateOutputs(outputs []OutputDeclaration) error {
	if len(outputs) > MaxOutputs {
		return fmt.Errorf("too many output declarations")
	}
	seen := make(map[string]bool, len(outputs))
	for _, output := range outputs {
		if err := contract.WorkspacePath(output.Path); err != nil {
			return fmt.Errorf("output: %w", err)
		}
		if output.Kind != OutputFile && output.Kind != OutputDirectory {
			return fmt.Errorf("invalid output kind %q", output.Kind)
		}
		if seen[output.Path] {
			return fmt.Errorf("duplicate output %q", output.Path)
		}
		seen[output.Path] = true
	}
	for name := range seen {
		for prefix := name; strings.Contains(prefix, "/"); {
			prefix = prefix[:strings.LastIndexByte(prefix, '/')]
			if seen[prefix] {
				return fmt.Errorf("overlapping outputs %q and %q", prefix, name)
			}
		}
	}
	return nil
}

func validText(value string, max int) bool {
	return len(value) <= max && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}
