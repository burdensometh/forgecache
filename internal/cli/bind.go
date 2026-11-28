package cli

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/spec"
)

type dependencyFlags map[string]contract.Digest

var _ flag.Value = (*dependencyFlags)(nil)

func (d dependencyFlags) String() string {
	parts := make([]string, 0, len(d))
	for name, digest := range d {
		parts = append(parts, name+"="+string(digest))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func (d *dependencyFlags) Set(value string) error {
	name, hash, ok := strings.Cut(value, "=")
	digest := contract.Digest(hash)
	if !ok || !contract.Identifier(name) || !digest.Valid() {
		return fmt.Errorf("expected action-id=manifest-digest")
	}
	if _, exists := (*d)[name]; exists {
		return fmt.Errorf("dependency %q was supplied twice", name)
	}
	(*d)[name] = digest
	return nil
}

type bindingReceipt struct {
	Version int              `json:"version"`
	ID      string           `json:"id"`
	Key     spec.ActionKey   `json:"key"`
	Lookup  string           `json:"lookup"`
	Detail  string           `json:"detail,omitempty"`
	Action  spec.BoundAction `json:"action"`
}

func runBind(a app, args []string) error {
	flags := a.flags("bind", "Resolve a plan action against a recorded tree and manifests without running a process.")
	planFile := flags.String("plan", "", "v1 plan JSON file (required)")
	id := flags.String("id", "", "id of the action to bind (required)")
	tree := flags.String("tree", "", "already captured input tree digest (required)")
	dependencies := make(dependencyFlags)
	flags.Var(&dependencies, "dependency", "repeatable dependency action-id=manifest-digest")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	treeDigest := contract.Digest(*tree)
	if *planFile == "" || !contract.Identifier(*id) || !treeDigest.Valid() {
		return usageErr("valid -plan, -id and -tree flags are required")
	}
	data, err := contract.ReadFile(*planFile, contract.MaxRecord)
	if err != nil {
		return err
	}
	plan, err := spec.DecodePlan(data)
	if err != nil {
		return err
	}
	graph, err := plan.Graph()
	if err != nil {
		return err
	}
	selected, exists := graph.Actions[*id]
	if !exists {
		return fmt.Errorf("plan contains no action %q", *id)
	}
	refs := make([]spec.Dependency, 0, len(dependencies))
	for name, digest := range dependencies {
		refs = append(refs, spec.Dependency{ID: name, Manifest: digest})
	}
	bound, err := spec.Bind(selected, plan.Toolchain, treeDigest, refs)
	if err != nil {
		return err
	}
	key, err := bound.Key()
	if err != nil {
		return err
	}
	store, err := a.open()
	if err != nil {
		return err
	}
	receipt := bindingReceipt{Version: contract.Version, ID: *id, Key: key, Action: bound}
	err = store.View(a.ctx, func(tx *cache.Tx) error {
		return receipt.resolve(tx)
	})
	if err != nil {
		return err
	}
	return a.emit(receipt, nil)
}

func (r *bindingReceipt) resolve(tx *cache.Tx) error {
	if err := tx.CheckRoot(cache.Ref{Kind: cache.Tree, Digest: r.Action.Tree}, false); err != nil {
		return fmt.Errorf("input tree: %w", err)
	}
	for _, dep := range r.Action.Dependencies {
		if err := tx.CheckRoot(cache.Ref{Kind: cache.Manifest, Digest: dep.Manifest}, false); err != nil {
			return fmt.Errorf("dependency %s: %w", dep.ID, err)
		}
	}
	record, err := tx.LoadAction(r.Key)
	if errors.Is(err, fs.ErrNotExist) {
		r.Lookup = "miss"
		return nil
	}
	if err == nil {
		verdict := tx.CheckRecord(record, false)
		err = verdict.Err
	}
	switch cache.ClassifyResultError(err) {
	case cache.ResultInvalid:
		r.Lookup, r.Detail = "invalid", err.Error()
		return nil
	case cache.ResultUnavailable:
		return err
	}
	r.Lookup = "present"
	return nil
}
