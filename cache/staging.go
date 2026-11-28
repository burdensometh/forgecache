package cache

import (
	"os"
	"path/filepath"
	"strings"

	"forgecache/internal/contract"
)

type StagingReport struct {
	Files  int   `json:"files"`
	Bytes  int64 `json:"bytes"`
	Guards int   `json:"guards"`
}

// PruneStaging reconciles aborted writes after action and object collection.
// A live store writer always holds the same exclusive store lock.
func (tx *Tx) PruneStaging() (StagingReport, error) {
	var report StagingReport
	if err := tx.check(true); err != nil {
		return report, err
	}
	for _, base := range []string{"incoming", "leases", "checkpoints", ""} {
		prefix := ".forgecache-write-"
		if base == "incoming" {
			prefix = "blob-"
		}
		if err := tx.pruneTemps(tx.store.path(base), prefix, &report); err != nil {
			return report, err
		}
	}
	for _, base := range []string{"actions", "trees", "manifests"} {
		path := tx.store.path(base)
		buckets, err := os.ReadDir(path)
		if err != nil {
			return report, err
		}
		for _, bucket := range buckets {
			if !bucket.IsDir() || len(bucket.Name()) != 2 {
				continue
			}
			if err := tx.pruneTemps(filepath.Join(path, bucket.Name()), ".forgecache-write-", &report); err != nil {
				return report, err
			}
		}
	}
	err := tx.pruneGuardLocks(&report)
	return report, err
}

func (tx *Tx) pruneTemps(path, prefix string, report *StagingReport) error {
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, item := range entries {
		if err := tx.ctx.Err(); err != nil {
			return err
		}
		if !strings.HasPrefix(item.Name(), prefix) || !item.Type().IsRegular() {
			continue
		}
		info, err := item.Info()
		if err != nil {
			return err
		}
		if err := contract.RemoveFile(filepath.Join(path, item.Name())); err != nil {
			return err
		}
		report.Files++
		report.Bytes += info.Size()
	}
	return nil
}

func (tx *Tx) pruneGuardLocks(report *StagingReport) error {
	leases, err := tx.LeaseIDs()
	if err != nil {
		return err
	}
	existing := make(map[string]bool, len(leases))
	for _, lease := range leases {
		existing[lease] = true
	}
	guards, err := os.ReadDir(tx.store.path("guards"))
	if err != nil {
		return err
	}
	for _, item := range guards {
		if err := tx.ctx.Err(); err != nil {
			return err
		}
		id := item.Name()
		if existing[id] || !contract.Identifier(id) || !item.Type().IsRegular() {
			continue
		}
		active, err := tx.GuardActive(id)
		if err != nil {
			return err
		}
		if active {
			continue
		}
		if err := tx.DeleteGuard(id); err != nil {
			return err
		}
		report.Guards++
	}
	return nil
}
