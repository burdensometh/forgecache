package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/internal/contract"
	"forgecache/outputs"
	"forgecache/spec"
)

type SandboxRun struct {
	path      string
	workspace string
	root      *os.Root
}

type artifact struct {
	digest   contract.Digest
	manifest outputs.Manifest
}

func openSandbox(base string) (*SandboxRun, error) {
	scratch, err := os.MkdirTemp(base, "run-*")
	if err != nil {
		return nil, err
	}
	workspace := filepath.Join(scratch, "workspace")
	for _, path := range []string{workspace, filepath.Join(scratch, "home"), filepath.Join(scratch, "tmp")} {
		if err := os.Mkdir(path, 0700); err != nil {
			os.RemoveAll(scratch)
			return nil, err
		}
	}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		os.RemoveAll(scratch)
		return nil, err
	}
	return &SandboxRun{path: scratch, workspace: workspace, root: root}, nil
}

func (s *SandboxRun) prepare(ctx context.Context, bound spec.BoundAction, tree inputs.Tree, deps map[string]artifact, store *cache.Store) error {
	reader := store.Reader(ctx)
	if err := inputs.Checkout(ctx, tree, s.workspace, reader); err != nil {
		return err
	}
	if err := os.MkdirAll(s.dependencies(), 0755); err != nil {
		return err
	}
	for _, dep := range bound.Dependencies {
		result := deps[dep.ID]
		if result.digest != dep.Manifest {
			return fmt.Errorf("dependency %s changed after action binding", dep.ID)
		}
		destination := filepath.Join(s.dependencies(), dep.ID)
		if err := os.Mkdir(destination, 0755); err != nil {
			return err
		}
		if err := outputs.Materialize(ctx, result.manifest, destination, reader); err != nil {
			return fmt.Errorf("stage dependency %s: %w", dep.ID, err)
		}
	}
	info, err := contract.Inspect(s.root, bound.WorkDir)
	if err != nil {
		return fmt.Errorf("working directory %q: %w", bound.WorkDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("working directory %q is not a directory", bound.WorkDir)
	}
	return nil
}

func (s *SandboxRun) dependencies() string {
	return filepath.Join(s.workspace, ".forgecache", "deps")
}

func (s *SandboxRun) command(bound spec.BoundAction) ProcessSpec {
	dependencyPath := ".forgecache/deps"
	if bound.WorkDir != "." {
		dependencyPath = strings.Repeat("../", strings.Count(bound.WorkDir, "/")+1) + dependencyPath
	}
	env := []string{
		"HOME=" + filepath.Join(s.path, "home"),
		"TMPDIR=" + filepath.Join(s.path, "tmp"),
		"PATH=/usr/bin:/bin",
		"LANG=C", "LC_ALL=C", "TZ=UTC",
		"FORGECACHE_DEPS=" + dependencyPath,
	}
	for _, item := range bound.Env {
		env = append(env, item.Name+"="+item.Value)
	}
	return ProcessSpec{
		Command:   append([]string{}, bound.Command...),
		Directory: filepath.Join(s.workspace, filepath.FromSlash(bound.WorkDir)),
		Env:       env,
	}
}

func (s *SandboxRun) close() error {
	closeErr := s.root.Close()
	rmErr := os.RemoveAll(s.path)
	if closeErr != nil {
		return closeErr
	}
	return rmErr
}
