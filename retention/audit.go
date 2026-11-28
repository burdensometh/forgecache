package retention

import (
	"context"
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
		// One shared checker and therefore one shared contract for leases,
		// actions and unreachable objects.
		checker := cache.NewResultChecker(tx, options.Deep)
		if err := auditLeases(tx, now, checker, owned, &report); err != nil {
			return err
		}
		if err := auditActions(tx, checker, owned, &report); err != nil {
			return err
		}
		return auditObjects(tx, checker, owned, &report)
	})
	if err != nil {
		report.Healthy = false
	}
	report.OwnershipComplete = err == nil && owned.complete
	return report, err
}

func auditLeases(tx *cache.Tx, now time.Time, checker *cache.ResultChecker, owned *owners, report *AuditReport) error {
	ids, err := tx.LeaseIDs()
	if err != nil {
		return err
	}
	for _, id := range ids {
		lease, err := loadLease(tx, id)
		if err != nil {
			if cache.ClassifyResultError(err) != cache.ResultInvalid {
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
		refs, err := checker.Reach(lease.Roots)
		if err != nil {
			if cache.ClassifyResultError(err) != cache.ResultInvalid {
				return err
			}
			report.InvalidLeases++
			report.note("lease", id, err)
			refs = checker.Known(lease.Roots)
			owned.complete = false
		}
		owned.add(Owner{Kind: "lease", ID: id}, refs)
	}
	return nil
}

// auditActions judges every index entry through the same result contract used
// by execution and collection. Confirmed invalid records are reported as
// issues; unreadable evidence aborts the audit because the stored facts could
// not be established.
func auditActions(tx *cache.Tx, checker *cache.ResultChecker, owned *owners, report *AuditReport) error {
	return tx.Actions(func(entry cache.IndexEntry) error {
		report.Totals.Actions++
		verdict := checker.VerifyEntry(entry)
		switch verdict.Status {
		case cache.ResultOK:
			report.ValidActions++
		case cache.ResultInvalid:
			report.InvalidActions++
			report.note("action", string(entry.Key), verdict.Err)
			owned.complete = false
		default:
			return verdict.Err
		}
		if entry.Err == nil && verdict.Status != cache.ResultOK {
			// The shared check may have stopped at the manifest before walking
			// the closure. Establish every leaf fact that still resolves so the
			// ownership reconciliation keeps its historical coverage. A further
			// confirmed-bad leaf is already covered by the action issue, but
			// unreadable evidence must still abort the audit.
			if _, reachErr := checker.Reach(entry.Record.Roots()); reachErr != nil &&
				cache.ClassifyResultError(reachErr) != cache.ResultInvalid {
				return reachErr
			}
		}
		// Attribute every fact established so far. For a valid record the
		// checker resolved the full closure while verifying it; for an invalid
		// one Known returns the roots and links reached before the fault,
		// matching the historical unattributed-objects accounting.
		owned.add(Owner{Kind: "action", ID: string(entry.Key)}, checker.Known(entry.Record.Roots()))
		return nil
	})
}

func auditObjects(tx *cache.Tx, checker *cache.ResultChecker, owned *owners, report *AuditReport) error {
	return tx.Objects(func(object cache.Object) error {
		owned.observe(report, object)
		if checker.Visited(object.Ref) {
			return nil
		}
		var err error
		if object.Ref.Kind == cache.Blob {
			if checker.Deep() {
				err = checker.CheckBlob(object.Ref.Digest, object.Bytes)
			}
		} else {
			_, err = checker.Reach([]cache.Ref{object.Ref})
		}
		if err != nil {
			if cache.ClassifyResultError(err) != cache.ResultInvalid {
				return err
			}
			report.note(string(object.Ref.Kind), string(object.Ref.Digest), err)
		}
		return nil
	})
}

func isActive(tx *cache.Tx, lease RefLease, now time.Time) (bool, error) {
	if lease.Kind == runKind {
		return tx.GuardActive(lease.ID)
	}
	return lease.ExpiresNS > now.UnixNano(), nil
}
