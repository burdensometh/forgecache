package cache

import (
	"context"
	"fmt"

	"forgecache/internal/contract"
	"forgecache/spec"
)

// Adoption reports how one v1 index record was carried into the v2
// generation.
type Adoption struct {
	KeyV2     spec.ActionKey `json:"key_v2"`
	Published bool           `json:"published"`
	Present   bool           `json:"present"`
}

// AdoptV1 upgrades one v1 index record to the v2 generation. The v1 record
// is deeply validated first: a record that does not decode, whose key does
// not match its action, or whose reference closure is damaged is never
// upgraded into a v2 hit. When the v2 index already holds a valid record for
// the action, that record wins and the v1 record is left untouched, so a
// re-run never rewrites the v2 index to address different content. The v1
// record's own bytes are never modified.
func (s *Store) AdoptV1(ctx context.Context, keyV1 spec.ActionKey, dryRun bool) (Adoption, error) {
	if !keyV1.Valid() {
		return Adoption{}, fmt.Errorf("invalid action key %q", keyV1)
	}
	var validated CacheRecord
	err := s.View(ctx, func(tx *Tx) error {
		record, err := tx.LoadAction(keyV1)
		if err != nil {
			return err
		}
		if _, err := tx.CheckResult(record, true); err != nil {
			return err
		}
		validated = record
		return nil
	})
	if err != nil {
		return Adoption{}, err
	}
	upgraded, err := validated.Upgrade()
	if err != nil {
		return Adoption{}, err
	}
	adoption := Adoption{KeyV2: upgraded.Key}
	if dryRun {
		return adoption, s.View(ctx, func(tx *Tx) error {
			return tx.classifyV2(upgraded.Key, &adoption)
		})
	}
	// Serialize with concurrent executions and adoptions of the same action.
	err = s.WithAction(ctx, upgraded.Key, func() error {
		return s.Update(ctx, func(tx *Tx) error {
			if err := tx.classifyV2(upgraded.Key, &adoption); err != nil {
				return err
			}
			if adoption.Present {
				return nil
			}
			current, err := tx.LoadAction(keyV1)
			if err != nil {
				return err
			}
			if current.Manifest != validated.Manifest || current.CreatedNS != validated.CreatedNS {
				return contract.Corrupt("v1 record %s changed while adopting", keyV1)
			}
			if err := tx.PublishV2(upgraded); err != nil {
				return err
			}
			adoption.Published = true
			return nil
		})
	})
	return adoption, err
}

// classifyV2 reports whether the v2 index already holds a valid record for
// key. A missing or repairable record is treated as absent so adoption can
// converge the index on the validated v1 content.
func (tx *Tx) classifyV2(key spec.ActionKey, adoption *Adoption) error {
	_, err := tx.LoadActionV2(key)
	switch {
	case err == nil:
		adoption.Present = true
		return nil
	case Repairable(err):
		return nil
	default:
		return err
	}
}

// Migration summarizes one MigrateActions pass. With DryRun set, Adopted
// counts the records that a real run would publish.
type Migration struct {
	DryRun  bool             `json:"dry_run"`
	Scanned int              `json:"scanned"`
	Adopted int              `json:"adopted"`
	Present int              `json:"present"`
	Invalid []MigrationFault `json:"invalid"`
}

// MigrationFault is a v1 record that could not be upgraded. The record is
// left in place for inspection or retention eviction.
type MigrationFault struct {
	Key   spec.ActionKey `json:"key"`
	Error string         `json:"error"`
}

// MigrateActions upgrades every valid v1 index record to the v2 generation.
// Each record is adopted in its own committed transaction, so an interrupted
// pass keeps completed adoptions and a restart simply re-scans: records that
// already have a valid v2 index entry are reported as present and never
// rewritten. probe, when set, runs before each adoption and can abort the
// pass; it exists to exercise interrupted migrations.
func (s *Store) MigrateActions(ctx context.Context, dryRun bool, probe func(spec.ActionKey) error) (Migration, error) {
	report := Migration{DryRun: dryRun, Invalid: []MigrationFault{}}
	var keys []spec.ActionKey
	err := s.View(ctx, func(tx *Tx) error {
		return tx.Actions(func(entry IndexEntry) error {
			keys = append(keys, entry.Key)
			return nil
		})
	})
	if err != nil {
		return report, err
	}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		report.Scanned++
		if probe != nil {
			if err := probe(key); err != nil {
				return report, err
			}
		}
		adoption, err := s.AdoptV1(ctx, key, dryRun)
		if err != nil {
			if Repairable(err) {
				report.Invalid = append(report.Invalid, MigrationFault{Key: key, Error: err.Error()})
				continue
			}
			return report, err
		}
		if adoption.Present {
			report.Present++
		} else {
			report.Adopted++
		}
	}
	return report, nil
}
