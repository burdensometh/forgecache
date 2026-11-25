package retention

import "forgecache/cache"

// Owner denotes a durable action index or a currently active lease.
type Owner struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

type ObjectReferences struct {
	Object cache.Ref `json:"object"`
	Bytes  int64     `json:"bytes"`
	Owners []Owner   `json:"owners"`
}

type owners struct {
	counts   map[cache.Ref]int
	details  map[cache.Ref][]Owner
	complete bool
}

func newOwners(details bool) *owners {
	result := &owners{counts: make(map[cache.Ref]int), complete: true}
	if details {
		result.details = make(map[cache.Ref][]Owner)
	}
	return result
}

func (o *owners) add(owner Owner, refs map[cache.Ref]bool) {
	for ref := range refs {
		o.counts[ref]++
		if o.details != nil {
			o.details[ref] = append(o.details[ref], owner)
		}
	}
}

func (o *owners) observe(report *AuditReport, object cache.Object) {
	report.Totals.Objects++
	report.Totals.Bytes += object.Bytes
	count := o.counts[object.Ref]
	if count > 0 {
		report.Totals.Referenced++
		report.Totals.ReferencedBytes += object.Bytes
		if count > 1 {
			report.Totals.Shared++
			report.Totals.SharedBytes += object.Bytes
		}
	} else if o.complete {
		report.OrphanObjects++
		report.OrphanBytes += object.Bytes
	} else {
		report.UnattributedObjects++
		report.UnattributedBytes += object.Bytes
	}
	if o.details != nil {
		records := o.details[object.Ref]
		if records == nil {
			records = []Owner{}
		}
		report.References = append(report.References, ObjectReferences{
			Object: object.Ref, Bytes: object.Bytes, Owners: records,
		})
	}
}
