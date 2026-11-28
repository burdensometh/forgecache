package cli

import (
	"fmt"
	"strings"
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
	"forgecache/retention"
)

func runPin(a app, args []string) error {
	flags := a.flags("pin", "Retain roots with a renewable pin. Give tree:DIGEST and/or manifest:DIGEST after the flags.")
	id := flags.String("id", "", "durable pin name (required)")
	ttl := flags.Duration("ttl", 24*time.Hour, "pin lifetime")
	if err := parse(flags, args, true); err != nil {
		return err
	}
	if *id == "" || flags.NArg() == 0 {
		return usageErr("-id and at least one root are required")
	}
	refs := make([]cache.Ref, 0, flags.NArg())
	for _, item := range flags.Args() {
		ref, err := parseRef(item)
		if err != nil {
			return err
		}
		refs = append(refs, ref)
	}
	manager, err := a.retention()
	if err != nil {
		return err
	}
	receipt, err := manager.CreatePin(a.ctx, *id, *ttl, refs)
	if err != nil {
		return err
	}
	return a.emit(receipt, nil)
}

func runRenew(a app, args []string) error {
	flags := a.flags("renew", "Extend an existing renewable pin's expiry using its original credential, keeping the same roots.")
	id := flags.String("id", "", "durable pin name (required)")
	secret := flags.String("secret", "", "renewal credential returned when the pin was created (required)")
	ttl := flags.Duration("ttl", 24*time.Hour, "new pin lifetime measured from now")
	request := flags.String("request", "", "idempotency key: reuse for retries of one renewal, change for a new renewal (required)")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	if *id == "" || *secret == "" || *request == "" {
		return usageErr("-id, -secret and -request are required")
	}
	manager, err := a.retention()
	if err != nil {
		return err
	}
	lease, err := manager.Renew(a.ctx, *id, retention.Renewal{
		Secret: *secret, TTL: *ttl, Request: *request,
	})
	if err != nil {
		return err
	}
	return a.emit(lease, nil)
}

func parseRef(value string) (cache.Ref, error) {
	kind, digest, ok := strings.Cut(value, ":")
	ref := cache.Ref{Kind: cache.Kind(kind), Digest: contract.Digest(digest)}
	if !ok || !ref.Valid() || ref.Kind == cache.Blob {
		return cache.Ref{}, usageErr("expected tree:DIGEST or manifest:DIGEST, got %q", value)
	}
	return ref, nil
}

func runUnpin(a app, args []string) error {
	flags := a.flags("unpin", "Release a named durable pin. Repeating the operation is harmless.")
	id := flags.String("id", "", "durable pin name (required)")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	if *id == "" {
		return usageErr("-id is required")
	}
	manager, err := a.retention()
	if err != nil {
		return err
	}
	if err := manager.Unpin(a.ctx, *id); err != nil {
		return err
	}
	return a.emit(struct {
		ID       string `json:"id"`
		Released bool   `json:"released"`
	}{ID: *id, Released: true}, nil)
}

func runLeases(a app, args []string) error {
	flags := a.flags("leases", "List retained roots and whether each lease is currently active.")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	manager, err := a.retention()
	if err != nil {
		return err
	}
	items, err := manager.List(a.ctx)
	if err != nil {
		return err
	}
	return a.emit(items, nil)
}

func runCollect(a app, args []string) error {
	policy, err := a.config.Retention.policy()
	if err != nil {
		return err
	}
	flags := a.flags("collect", "Plan and apply retention under the store lock, or report the plan without deleting.")
	flags.IntVar(&policy.MaxActions, "keep-actions", policy.MaxActions, "number of newest valid records to keep (-1 for all)")
	flags.DurationVar(&policy.MaxAge, "max-age", policy.MaxAge, "expire index records at this age (0 disables age expiry)")
	flags.DurationVar(&policy.OrphanGrace, "grace", policy.OrphanGrace, "minimum age of an unreachable object")
	flags.BoolVar(&policy.DryRun, "dry-run", false, "report prospective changes without applying them")
	flags.BoolVar(&policy.Deep, "deep", false, "hash referenced blob bytes while marking")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	if policy.MaxActions < -1 || policy.MaxAge < 0 || policy.OrphanGrace < 0 {
		return usageErr("invalid collection policy")
	}
	manager, err := a.retention()
	if err != nil {
		return err
	}
	report, err := manager.Collect(a.ctx, policy)
	return a.emit(report, err)
}

func runAudit(a app, args []string) error {
	flags := a.flags("audit", "Check index, leases, objects and reference density without deleting data.")
	deep := flags.Bool("deep", false, "hash every individual blob, including orphans")
	details := flags.Bool("refs", false, "list objects and the owners observed for each")
	if err := parse(flags, args, false); err != nil {
		return err
	}
	manager, err := a.retention()
	if err != nil {
		return err
	}
	report, err := manager.AuditWith(a.ctx, retention.AuditOptions{Deep: *deep, References: *details})
	if err == nil && !report.Healthy {
		err = fmt.Errorf("found %d integrity issues", len(report.Issues))
	}
	return a.emit(report, err)
}
