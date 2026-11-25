package cli

import (
	"fmt"
	"path/filepath"
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/retention"
)

type Config struct {
	Version      int      `json:"version"`
	Store        string   `json:"store"`
	Scratch      string   `json:"scratch"`
	Jobs         int      `json:"jobs"`
	MaxBlobBytes int64    `json:"max_blob_bytes"`
	Retention    Settings `json:"retention"`
}

type Settings struct {
	MaxActions  int    `json:"max_actions"`
	MaxAge      string `json:"max_age"`
	OrphanGrace string `json:"orphan_grace"`
}

func defaults() Config {
	return Config{
		Version:      contract.Version,
		Store:        ".forgecache/store",
		Scratch:      ".forgecache/scratch",
		Jobs:         4,
		MaxBlobBytes: cache.DefaultMaxBlob,
		Retention:    Settings{MaxActions: 1024, MaxAge: "168h", OrphanGrace: "1h"},
	}
}

func loadConfig(name string) (Config, error) {
	cfg := defaults()
	base, err := filepath.Abs(".")
	if err != nil {
		return Config{}, err
	}
	if name != "" {
		name, err = filepath.Abs(name)
		if err != nil {
			return Config{}, err
		}
		data, err := contract.ReadFile(name, contract.MaxRecord)
		if err != nil {
			return Config{}, err
		}
		if err := contract.DecodeDocument(data, &cfg); err != nil {
			return Config{}, err
		}
		base = filepath.Dir(name)
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	cfg.Store = resolveUnder(base, cfg.Store)
	cfg.Scratch = resolveUnder(base, cfg.Scratch)
	if !contract.AbsDisjoint(cfg.Store, cfg.Scratch) {
		return Config{}, fmt.Errorf("store and scratch directories must be disjoint")
	}
	return cfg, nil
}

func (c Config) validate() error {
	if c.Version != contract.Version {
		return fmt.Errorf("expected config version %d", contract.Version)
	}
	if c.Store == "" || c.Scratch == "" {
		return fmt.Errorf("store and scratch paths are required")
	}
	if c.Jobs < 1 || c.Jobs > 128 {
		return fmt.Errorf("jobs must be between 1 and 128")
	}
	if c.MaxBlobBytes < 1 || c.MaxBlobBytes > 1<<40 {
		return fmt.Errorf("max_blob_bytes must be between 1 and %d", int64(1<<40))
	}
	_, err := c.Retention.policy()
	return err
}

func (s Settings) policy() (retention.Policy, error) {
	maxAge, err := time.ParseDuration(s.MaxAge)
	if err != nil || maxAge < 0 {
		return retention.Policy{}, fmt.Errorf("invalid retention max_age %q", s.MaxAge)
	}
	grace, err := time.ParseDuration(s.OrphanGrace)
	if err != nil || grace < 0 {
		return retention.Policy{}, fmt.Errorf("invalid retention orphan_grace %q", s.OrphanGrace)
	}
	if s.MaxActions < -1 {
		return retention.Policy{}, fmt.Errorf("invalid retention max_actions %d", s.MaxActions)
	}
	return retention.Policy{MaxActions: s.MaxActions, MaxAge: maxAge, OrphanGrace: grace}, nil
}

func resolveUnder(base, name string) string {
	if filepath.IsAbs(name) {
		return filepath.Clean(name)
	}
	return filepath.Join(base, name)
}
