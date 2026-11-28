package retention

import (
	"context"
	"fmt"
	"time"

	"forgecache/cache"
)

type Issue struct {
	Kind  string `json:"kind"`
	ID    string `json:"id"`
	Error string `json:"error"`
}

type AuditReport struct {
	AsOfNS              int64              `json:"as_of_ns"`
	Deep                bool               `json:"deep"`
	Healthy             bool               `json:"healthy"`
	Totals              Totals             `json:"totals"`
	ValidActions        int                `json:"valid_actions"`
	InvalidActions      int                `json:"invalid_actions"`
	InactiveLeases      int                `json:"inactive_leases"`
	InvalidLeases       int                `json:"invalid_leases"`
	InvalidCheckpoints  int                `json:"invalid_checkpoints"`
	OrphanObjects       int                `json:"orphan_objects"`
	OrphanBytes         int64              `json:"orphan_bytes"`
	UnattributedObjects int                `json:"unattributed_objects"`
	UnattributedBytes   int64              `json:"unattributed_bytes"`
	OwnershipComplete   bool               `json:"ownership_complete"`
	Issues              []Issue            `json:"issues"`
	References          []ObjectReferences `json:"references,omitempty"`
}

func (r *AuditReport) note(kind, id string, err error) {
	r.Issues = append(r.Issues, Issue{Kind: kind, ID: id, Error: err.Error()})
	r.Healthy = false
}

// Audit reconciles every index entry, lease and object under a read lock.
// It reports orphans separately because these can arise from ordinary crashes.
func (m Manager) Audit(ctx context.Context, deep bool) (AuditReport, error) {
	return m.AuditWith(ctx, AuditOptions{Deep: deep})
}

type AuditOptions struct {
	Deep       bool
	References bool
}

func (m Manager) AuditWith(ctx context.Context, options AuditOptions) (AuditReport, error) {
	report := AuditReport{Deep: options.Deep, Healthy: true, Issues: []Issue{}}
	owned := newOwners(options.References)
	err := m.Store.View(ctx, func(tx *cache.Tx) error {
		now := m.now()
		report.AsOfNS = now.UnixNano()
		markers := newClosure(tx, options.Deep)
		if err := auditLeases(tx, now, markers, owned, &report); err != nil {
			return err
		}
		if err := auditActions(tx, markers, owned, &report); err != nil {
			return err
		}
		if err := auditCheckpoints(tx, markers, owned, &report); err != nil {
			return err
		}
		return auditObjects(tx, markers, owned, &report)
	})
	if err != nil {
		report.Healthy = false
	}
	report.OwnershipComplete = err == nil && owned.complete
	return report, err
}

func auditLeases(tx *cache.Tx, now time.Time, markers *closure, owned *owners, report *AuditReport) error {
	ids, err := tx.LeaseIDs()
	if err != nil {
		return err
	}
	for _, id := range ids {
		lease, err := loadLease(tx, id)
		if err != nil {
			if !cache.Repairable(err) {
				return err
			}
			report.InvalidLeases++
			report.note("lease", id, err)
			owned.complete = false
			continue
		}
		active, err := isActive(tx, lease, now)
		if err != nil {
			return err
		}
		if !active {
			report.InactiveLeases++
			continue
		}
		report.Totals.ActiveLeases++
		refs, err := markers.reach(lease.Roots)
		if err != nil {
			if !cache.Repairable(err) {
				return err
			}
			report.InvalidLeases++
			report.note("lease", id, err)
			refs = markers.knownReach(lease.Roots)
			owned.complete = false
		}
		owned.add(Owner{Kind: "lease", ID: id}, refs)
	}
	return nil
}

func auditActions(tx *cache.Tx, markers *closure, owned *owners, report *AuditReport) error {
	return tx.Actions(func(entry cache.IndexEntry) error {
		report.Totals.Actions++
		if entry.Err != nil {
			if !cache.Repairable(entry.Err) {
				return entry.Err
			}
			report.InvalidActions++
			report.note("action", string(entry.Key), entry.Err)
			owned.complete = false
			return nil
		}
		record := entry.Record
		refs, err := markers.reach(record.Roots())
		if err == nil {
			produced, loadErr := tx.LoadManifest(record.Manifest)
			err = loadErr
			if err == nil && !produced.Matches(record.Action.Outputs) {
				err = fmt.Errorf("manifest declarations differ from action")
			}
		}
		if err != nil {
			report.InvalidActions++
			report.note("action", string(entry.Key), err)
			refs = markers.knownReach(record.Roots())
			owned.complete = false
		} else {
			report.ValidActions++
		}
		owned.add(Owner{Kind: "action", ID: string(entry.Key)}, refs)
		return nil
	})
}

func auditCheckpoints(tx *cache.Tx, markers *closure, owned *owners, report *AuditReport) error {
	checkpoints, err := tx.Checkpoints()
	if err != nil {
		if cache.Repairable(err) {
			report.InvalidCheckpoints++
			report.note("checkpoint", "", err)
			owned.complete = false
			return nil
		}
		return err
	}
	for _, checkpoint := range checkpoints {
		refs, err := markers.reach(checkpointRefsOf(checkpoint))
		if err != nil {
			if !cache.Repairable(err) {
				return err
			}
			report.InvalidCheckpoints++
			report.note("checkpoint", checkpoint.Name, err)
			refs = markers.knownReach(checkpointRefsOf(checkpoint))
			owned.complete = false
		}
		owned.add(Owner{Kind: "checkpoint", ID: checkpoint.Name}, refs)
	}
	return nil
}

func checkpointRefsOf(checkpoint cache.Checkpoint) []cache.Ref {
	var roots []cache.Ref
	for _, tree := range checkpoint.Trees {
		roots = append(roots, cache.Ref{Kind: cache.Tree, Digest: tree.Tree})
	}
	for _, action := range checkpoint.Actions {
		if cache.CheckpointSuccess(action.Status) {
			roots = append(roots, cache.Ref{Kind: cache.Manifest, Digest: action.Manifest})
		}
	}
	return roots
}

func auditObjects(tx *cache.Tx, markers *closure, owned *owners, report *AuditReport) error {
	return tx.Objects(func(object cache.Object) error {
		owned.observe(report, object)
		var err error
		if object.Ref.Kind == cache.Blob {
			if _, visited := markers.blobs[object.Ref]; !visited && report.Deep {
				err = tx.CheckBlob(object.Ref.Digest, object.Bytes, true)
			}
		} else if _, visited := markers.links[object.Ref]; !visited {
			_, err = markers.reach([]cache.Ref{object.Ref})
		}
		if err != nil {
			if !cache.Repairable(err) {
				return err
			}
			report.note(string(object.Ref.Kind), string(object.Ref.Digest), err)
		}
		return nil
	})
}

func (c *closure) knownReach(roots []cache.Ref) map[cache.Ref]bool {
	refs := make(map[cache.Ref]bool)
	for _, root := range roots {
		refs[root] = true
		for _, link := range c.links[root] {
			refs[link.Ref] = true
		}
	}
	return refs
}

func isActive(tx *cache.Tx, lease RefLease, now time.Time) (bool, error) {
	if lease.Kind == runKind {
		return tx.GuardActive(lease.ID)
	}
	return lease.ExpiresNS > now.UnixNano(), nil
}
