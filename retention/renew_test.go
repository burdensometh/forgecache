package retention

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"time"

	"forgecache/cache"
	"forgecache/inputs"
	"forgecache/internal/contract"
)

// newTestStore opens an empty store and stores one tree root, returning the
// manager and the root ref that pins can retain.
func newTestStore(t *testing.T, clock func() time.Time) (Manager, cache.Ref) {
	t.Helper()
	store, err := cache.Open(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	manager := Manager{Store: store, Now: clock}
	var ref cache.Ref
	err = store.Update(context.Background(), func(tx *cache.Tx) error {
		digest, size, err := tx.PutBlob(strings.NewReader("payload\n"))
		if err != nil {
			return err
		}
		ref, err = tx.PutTree(inputs.Tree{
			Version: contract.Version,
			Files:   []inputs.File{{Path: "message.txt", Blob: digest, Size: size}},
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return manager, ref
}

func controlledClock() (func() time.Time, *time.Time) {
	now := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
	return func() time.Time { return now }, &now
}

func TestCreatePinIssuesRenewableV2RecordAndOneTimeSecret(t *testing.T) {
	clock, _ := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	receipt, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Lease.Version != v2Version || receipt.Lease.ID != "hold" ||
		receipt.Lease.Kind != pinKind || len(receipt.Lease.Roots) != 1 ||
		receipt.Lease.RenewSecretHash == "" || receipt.Lease.RenewEpoch == "" ||
		receipt.Lease.RenewNonce == "" {
		t.Fatalf("unexpected v2 receipt: %+v", receipt)
	}
	if receipt.RenewSecret == "" || receipt.Lease.RenewSecretHash == "" {
		t.Fatalf("secret must be returned once and its digest persisted")
	}
	if receipt.Lease.RenewSecretHash != secretDigest("hold", receipt.RenewSecret) {
		t.Fatalf("stored hash does not match the returned credential")
	}

	// The persisted record must carry exactly the v2 canonical field set.
	var stored RefLease
	err = manager.Store.View(ctx, func(tx *cache.Tx) error {
		raw, err := tx.ReadLease("hold")
		if err != nil {
			return err
		}
		stored, err = DecodeLease(raw)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if stored.RenewSecretHash != receipt.Lease.RenewSecretHash ||
		stored.RenewNonce != receipt.Lease.RenewNonce {
		t.Fatalf("persisted lease differs from receipt: %+v", stored)
	}
	if !strings.Contains(mustReadLease(t, manager, "hold"), "renew_secret_hash") {
		t.Fatalf("v2 fields missing from the durable record")
	}

	// Creating the same active pin again conflicts and never rotates the secret.
	if _, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root}); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("duplicate create: %v", err)
	}
	if got := mustReadLease(t, manager, "hold"); !strings.Contains(got, string(receipt.Lease.RenewSecretHash)) {
		t.Fatalf("failed create must not rewrite the existing pin")
	}
}

func TestRenewExtendsExpiryAndPreservesRoots(t *testing.T) {
	clock, now := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	receipt, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	originalExpiry := receipt.Lease.ExpiresNS
	originalRoots := receipt.Lease.Roots

	*now = now.Add(30 * time.Minute)
	renewed, err := manager.Renew(ctx, "hold", Renewal{
		Secret: receipt.RenewSecret, TTL: time.Hour, Request: "renewal-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if renewed.ExpiresNS <= originalExpiry {
		t.Fatalf("expiry was not extended: old=%d new=%d", originalExpiry, renewed.ExpiresNS)
	}
	wantExpiry := now.Add(time.Hour).UnixNano()
	if renewed.ExpiresNS != wantExpiry {
		t.Fatalf("expiry = %d, want %d", renewed.ExpiresNS, wantExpiry)
	}
	if len(renewed.Roots) != 1 || renewed.Roots[0] != root {
		t.Fatalf("renewal changed the retained roots: %+v", renewed.Roots)
	}
	if renewed.Roots[0] != originalRoots[0] || renewed.RenewEpoch != receipt.Lease.RenewEpoch {
		t.Fatalf("renewal must preserve roots and pin incarnation")
	}
}

func TestRenewRetryWithSameRequestAppliesOnce(t *testing.T) {
	clock, now := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	receipt, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	renewal := Renewal{Secret: receipt.RenewSecret, TTL: time.Hour, Request: "same-request"}

	first, err := manager.Renew(ctx, "hold", renewal)
	if err != nil {
		t.Fatal(err)
	}
	// Time advances before the retry: a re-application would push expiry further.
	*now = now.Add(15 * time.Minute)
	retry, err := manager.Renew(ctx, "hold", renewal)
	if err != nil {
		t.Fatal(err)
	}
	if retry.ExpiresNS != first.ExpiresNS || retry.RenewNonce != first.RenewNonce {
		t.Fatalf("identical retry changed state:\nfirst=%+v\nretry=%+v", first, retry)
	}
	if retry.RenewNonce != contract.Sum([]byte("same-request")) {
		t.Fatalf("nonce does not derive from the idempotency request")
	}

	// A different request is a distinct renewal and does take effect once more.
	second, err := manager.Renew(ctx, "hold", Renewal{
		Secret: receipt.RenewSecret, TTL: time.Hour, Request: "next-request",
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.ExpiresNS <= first.ExpiresNS || second.RenewNonce == first.RenewNonce {
		t.Fatalf("a new request must perform a new renewal: %+v", second)
	}
}

func TestRenewalRequiresTheOriginalCredential(t *testing.T) {
	clock, _ := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	owner, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	// A second, distinct pin proves credentials cannot be shared across names.
	other, err := manager.CreatePin(ctx, "other", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}

	wrongSecrets := []string{owner.RenewSecret + "x", other.RenewSecret}
	for _, bad := range wrongSecrets {
		_, err := manager.Renew(ctx, "hold", Renewal{Secret: bad, TTL: time.Hour, Request: "attack"})
		if !errors.Is(err, contract.ErrConflict) {
			t.Fatalf("secret %q: expected conflict, got %v", bad, err)
		}
	}
	if _, err := manager.Renew(ctx, "hold", Renewal{Secret: "", TTL: time.Hour, Request: "attack"}); err == nil {
		t.Fatal("empty credential must be rejected before touching the pin")
	}
	// The failed attempts must leave the original pin untouched.
	leases, err := manager.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, lease := range leases {
		if lease.ID == "hold" && (lease.RenewNonce != owner.Lease.RenewNonce ||
			lease.ExpiresNS != owner.Lease.ExpiresNS) {
			t.Fatalf("rejected renewal mutated the pin: %+v", lease)
		}
	}
}

func TestExpiredPinCanBeRebuiltAndOldRenewalsAreRejected(t *testing.T) {
	clock, now := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	first, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	oldEpoch, oldSecret := first.Lease.RenewEpoch, first.RenewSecret

	// After expiry the same name is rebuilt as a brand-new incarnation.
	*now = now.Add(2 * time.Hour)
	if _, err := manager.Renew(ctx, "hold", Renewal{
		Secret: oldSecret, TTL: time.Hour, Request: "late",
	}); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("renewal past expiry: %v", err)
	}
	rebuilt, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt.Lease.RenewEpoch == oldEpoch || rebuilt.RenewSecret == oldSecret {
		t.Fatalf("rebuilt pin must mint a new incarnation and credential")
	}

	// The old credential and any in-flight old request cannot affect the new pin.
	if _, err := manager.Renew(ctx, "hold", Renewal{
		Secret: oldSecret, TTL: time.Hour, Request: "late",
	}); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("old credential must not renew the rebuilt pin: %v", err)
	}
	current, err := manager.Renew(ctx, "hold", Renewal{
		Secret: rebuilt.RenewSecret, TTL: time.Hour, Request: "late",
	})
	if err != nil {
		t.Fatal(err)
	}
	if current.RenewEpoch != rebuilt.Lease.RenewEpoch {
		t.Fatalf("valid renewal targeted the wrong incarnation")
	}
}

func TestLegacyV1PinIsReadNormallyButCannotBeRenewed(t *testing.T) {
	clock, _ := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	// PinTx still writes the original v1 record without any renewal fields.
	v1, err := manager.Pin(ctx, "legacy", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	if v1.Version != contract.Version || v1.RenewSecretHash != "" || v1.RenewEpoch != "" {
		t.Fatalf("PinTx must keep producing plain v1 pins: %+v", v1)
	}
	raw := mustReadLease(t, manager, "legacy")
	if strings.Contains(raw, "renew_") {
		t.Fatalf("v1 record gained renewal fields: %s", raw)
	}
	leases, err := manager.List(ctx)
	if err != nil || len(leases) != 1 || !leases[0].Active || leases[0].ID != "legacy" {
		t.Fatalf("legacy pin listing: %+v: %v", leases, err)
	}
	if _, err := manager.Renew(ctx, "legacy", Renewal{
		Secret: "anything", TTL: time.Hour, Request: "r",
	}); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("v1 pin renewal: %v", err)
	}
}

func TestExpiredLegacyV1PinCanBeRebuiltAsRenewable(t *testing.T) {
	clock, now := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	if _, err := manager.Pin(ctx, "hold", time.Hour, []cache.Ref{root}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(2 * time.Hour)
	// The same name now belongs to a fresh renewable incarnation.
	rebuilt, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt.Lease.Version != v2Version || rebuilt.Lease.RenewEpoch == "" || rebuilt.RenewSecret == "" {
		t.Fatalf("expired v1 pin must be replaceable by a v2 pin: %+v", rebuilt)
	}
	rebuiltAt := *now
	extended, err := manager.Renew(ctx, "hold", Renewal{
		Secret: rebuilt.RenewSecret, TTL: time.Hour, Request: "r",
	})
	if err != nil {
		t.Fatal(err)
	}
	if extended.RenewEpoch != rebuilt.Lease.RenewEpoch ||
		extended.ExpiresNS != rebuiltAt.Add(time.Hour).UnixNano() {
		t.Fatalf("renewal did not extend the rebuilt incarnation: %+v", extended)
	}
}

func TestRenewedExpiryGovernsCrossProcessCollection(t *testing.T) {
	clock, now := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	receipt, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{root})
	if err != nil {
		t.Fatal(err)
	}
	// Another process opens the same store and only sees durable state.
	reopened := Manager{Store: mustReopen(t, manager.Store.Root()), Now: clock}
	*now = now.Add(30 * time.Minute)
	if _, err := reopened.Renew(ctx, "hold", Renewal{
		Secret: receipt.RenewSecret, TTL: time.Hour, Request: "extend",
	}); err != nil {
		t.Fatal(err)
	}

	// Past the original (t=1h) but not the renewed (t=1.5h) expiry the closure
	// stays protected, proving collection follows the new expiry across processes.
	*now = now.Add(45 * time.Minute)
	report, err := reopened.Collect(ctx, Policy{MaxActions: -1, OrphanGrace: 0})
	if err != nil {
		t.Fatal(err)
	}
	if report.Observed.ActiveLeases != 1 {
		t.Fatalf("renewed pin should still be active in a new process: %+v", report.Observed)
	}
	for _, planned := range report.Planned {
		if planned.Kind == "lease" && planned.ID == "hold" {
			t.Fatalf("renewed pin was scheduled for expiry: %+v", planned)
		}
	}

	// After the renewed expiry the pin is reclaimed under the original v1 rules.
	*now = now.Add(45 * time.Minute)
	report, err = reopened.Collect(ctx, Policy{MaxActions: -1, OrphanGrace: 0})
	if err != nil {
		t.Fatal(err)
	}
	if report.Observed.ActiveLeases != 0 {
		t.Fatalf("pin should expire at the renewed boundary: %+v", report.Observed)
	}
	err = reopened.Store.View(ctx, func(tx *cache.Tx) error {
		_, err := tx.ReadLease("hold")
		return err
	})
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expired lease not removed: %v", err)
	}
}

func TestCreatePinRejectsUnknownRootsAndBadInputs(t *testing.T) {
	clock, _ := controlledClock()
	manager, root := newTestStore(t, clock)
	ctx := context.Background()

	missing := cache.Ref{Kind: cache.Tree, Digest: contract.Sum([]byte("absent"))}
	if _, err := manager.CreatePin(ctx, "hold", time.Hour, []cache.Ref{missing}); err == nil {
		t.Fatal("expected failure retaining an unknown root")
	}
	if _, err := manager.CreatePin(ctx, "hold", 0, []cache.Ref{root}); err == nil {
		t.Fatal("expected non-positive TTL to be rejected")
	}
	if _, err := manager.CreatePin(ctx, "hold", MaxLeaseTTL+time.Nanosecond, []cache.Ref{root}); err == nil {
		t.Fatal("expected over-limit TTL to be rejected")
	}
	if _, err := manager.Renew(ctx, "hold", Renewal{TTL: time.Hour}); err == nil {
		t.Fatal("expected missing credential and request to be rejected")
	}
}

func mustReadLease(t *testing.T, manager Manager, id string) string {
	t.Helper()
	var raw string
	err := manager.Store.View(context.Background(), func(tx *cache.Tx) error {
		data, err := tx.ReadLease(id)
		raw = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func mustReopen(t *testing.T, root string) *cache.Store {
	t.Helper()
	store, err := cache.Open(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	return store
}
