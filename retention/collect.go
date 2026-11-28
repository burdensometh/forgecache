package retention

import (
	"context"
	"fmt"
	"sort"
	"time"

	"forgecache/cache"
	"forgecache/spec"
)

type Policy struct {
	MaxActions  int
	MaxAge      time.Duration
	OrphanGrace time.Duration
	DryRun      bool
	Deep        bool
}

type Deletion struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Reason string `json:"reason"`
	Bytes  int64  `json:"bytes,omitempty"`
}

type Totals struct {
	Actions         int   `json:"actions"`
	ActiveLeases    int   `json:"active_leases"`
	Objects         int   `json:"objects"`
	Bytes           int64 `json:"bytes"`
	Referenced      int   `json:"referenced"`
	ReferencedBytes int64 `json:"referenced_bytes"`
	Shared          int   `json:"shared"`
	SharedBytes     int64 `json:"shared_bytes"`
	GraceObjects    int   `json:"grace_objects"`
}

type Report struct {
	AsOfNS         int64               `json:"as_of_ns"`
	DryRun         bool                `json:"dry_run"`
	Deep           bool                `json:"deep"`
	Observed       Totals              `json:"observed"`
	Planned        []Deletion          `json:"planned"`
	Applied        []Deletion          `json:"applied"`
	ReclaimedBytes int64               `json:"reclaimed_bytes"`
	Staging        cache.StagingReport `json:"staging"`
}

type candidate struct {
	deletion Deletion
	key      spec.ActionKey
	object   cache.Ref
	lease    LeaseStatus
}

type actionRoot struct {
	item  cache.IndexEntry
	reach map[cache.Ref]bool
}

func (m Manager) Collect(ctx context.Context, policy Policy) (Report, error) {
	if policy.MaxActions < -1 || policy.MaxAge < 0 || policy.OrphanGrace < 0 {
		return Report{}, fmt.Errorf("invalid collection policy")
	}
	report := Report{
		DryRun: policy.DryRun, Deep: policy.Deep, Planned: []Deletion{}, Applied: []Deletion{},
	}
	transaction := m.Store.Update
	if policy.DryRun {
		transaction = m.Store.View
	}
	err := transaction(ctx, func(tx *cache.Tx) error {
		now := m.now()
		report.AsOfNS = now.UnixNano()
		plan, err := discover(tx, now, policy, &report.Observed)
		if err != nil {
			return err
		}
		for _, item := range plan {
			report.Planned = append(report.Planned, item.deletion)
		}
		if !policy.DryRun {
			return m.sweep(ctx, tx, plan, &report)
		}
		return nil
	})
	return report, err
}

func discover(tx *cache.Tx, now time.Time, policy Policy, total *Totals) ([]candidate, error) {
	leases, err := listLeases(tx, now)
	if err != nil {
		return nil, err
	}
	var plan []candidate
	checker := cache.NewResultChecker(tx, policy.Deep)
	reachable := make(map[cache.Ref]int)
	for _, lease := range leases {
		if !lease.Active {
			reason := "pin-expired"
			if lease.Kind == runKind {
				reason = "owner-gone"
			}
			plan = append(plan, candidate{
				lease: lease, deletion: Deletion{Kind: "lease", ID: lease.ID, Reason: reason},
			})
			continue
		}
		total.ActiveLeases++
		// A retained root that cannot be explained stops the sweep: its objects
		// must not be reclaimed while a live owner still pins them. Permission
		// and I/O errors are unavailable evidence, not evictable bad records.
		refs, err := checker.Reach(lease.Roots)
		if err != nil {
			return nil, fmt.Errorf("active lease %s retained root: %w", lease.ID, err)
		}
		mergeReachable(reachable, refs)
	}

	var actions []actionRoot
	err = tx.Actions(func(entry cache.IndexEntry) error {
		total.Actions++
		reason, refs, err := inspectAction(entry, checker, now, policy)
		if err != nil {
			return err
		}
		if reason != "" {
			plan = append(plan, evict(entry, reason))
		} else {
			actions = append(actions, actionRoot{item: entry, reach: refs})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(actions, func(i, j int) bool {
		left, right := actions[i].item, actions[j].item
		if left.Record.CreatedNS != right.Record.CreatedNS {
			return left.Record.CreatedNS > right.Record.CreatedNS
		}
		return left.Key < right.Key
	})
	for i, action := range actions {
		if policy.MaxActions >= 0 && i >= policy.MaxActions {
			plan = append(plan, evict(action.item, "action-capacity"))
		} else {
			mergeReachable(reachable, action.reach)
		}
	}
	err = tx.Objects(func(object cache.Object) error {
		total.Objects++
		total.Bytes += object.Bytes
		owners := reachable[object.Ref]
		switch {
		case owners > 0:
			total.Referenced++
			total.ReferencedBytes += object.Bytes
			if owners > 1 {
				total.Shared++
				total.SharedBytes += object.Bytes
			}
		case policy.OrphanGrace > 0 && object.Modified.After(now.Add(-policy.OrphanGrace)):
			total.GraceObjects++
		default:
			plan = append(plan, candidate{
				object: object.Ref,
				deletion: Deletion{
					Kind: string(object.Ref.Kind), ID: string(object.Ref.Digest),
					Reason: "unreferenced", Bytes: object.Bytes,
				},
			})
		}
		return nil
	})
	return plan, err
}

// inspectAction applies the shared result contract. Only confirmed invalid
// records (bad index, declaration conflict, missing or corrupt leaf) become
// eviction candidates; an unreadable record (permission/I/O) aborts the sweep
// so a retained index is never treated as a bad record.
func inspectAction(entry cache.IndexEntry, checker *cache.ResultChecker, now time.Time, policy Policy) (string, map[cache.Ref]bool, error) {
	// An index that cannot itself be decoded is judged on that stored fact.
	if entry.Err != nil {
		switch cache.ClassifyResultError(entry.Err) {
		case cache.ResultInvalid:
			return "invalid-index", nil, nil
		default:
			return "", nil, fmt.Errorf("action %s index: %w", entry.Key, entry.Err)
		}
	}
	record := entry.Record
	// Age expiry historically precedes closure verification; an expired but
	// damaged record is still just an expired record.
	if policy.MaxAge > 0 && record.CreatedNS <= now.Add(-policy.MaxAge).UnixNano() {
		return "action-expired", nil, nil
	}
	verdict := checker.CheckRecord(record)
	switch verdict.Status {
	case cache.ResultInvalid:
		return "invalid-result", nil, nil
	case cache.ResultUnavailable:
		return "", nil, fmt.Errorf("action %s: %w", entry.Key, verdict.Err)
	}
	// The checker has already resolved this closure; reuse the memoized facts.
	refs, err := checker.Reach(record.Roots())
	if err != nil {
		return "", nil, fmt.Errorf("action %s: %w", entry.Key, err)
	}
	return "", refs, nil
}

func evict(entry cache.IndexEntry, reason string) candidate {
	return candidate{
		key:      entry.Key,
		deletion: Deletion{Kind: "action", ID: string(entry.Key), Reason: reason, Bytes: entry.Bytes},
	}
}

func mergeReachable(target map[cache.Ref]int, refs map[cache.Ref]bool) {
	for ref := range refs {
		target[ref]++
	}
}

func (m Manager) sweep(ctx context.Context, tx *cache.Tx, plan []candidate, report *Report) error {
	for _, item := range plan {
		if err := ctx.Err(); err != nil {
			return err
		}
		if m.BeforeDelete != nil {
			if err := m.BeforeDelete(ctx, item.deletion); err != nil {
				return fmt.Errorf("before deleting %s %s: %w", item.deletion.Kind, item.deletion.ID, err)
			}
		}
		var err error
		switch item.deletion.Kind {
		case "lease":
			if item.lease.Kind == runKind {
				err = tx.DeleteGuard(item.lease.ID)
			}
			if err == nil {
				err = tx.DeleteLease(item.lease.ID)
			}
		case "action":
			err = tx.DeleteAction(item.key)
		default:
			err = tx.DeleteObject(item.object)
		}
		if err != nil {
			return fmt.Errorf("delete %s %s: %w", item.deletion.Kind, item.deletion.ID, err)
		}
		report.Applied = append(report.Applied, item.deletion)
		report.ReclaimedBytes += item.deletion.Bytes
	}
	staging, err := tx.PruneStaging()
	report.Staging = staging
	report.ReclaimedBytes += staging.Bytes
	return err
}
