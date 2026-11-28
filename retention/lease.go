// Package retention owns durable pins, execution leases, and cache reclamation.
package retention

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sort"
	"strings"
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
)

const (
	MaxLeaseTTL = 365 * 24 * time.Hour
	v2Version   = 2
	// secretBytes is the length of the random renewal credential returned once
	// when a v2 pin is established. Only its digest is persisted.
	secretBytes = 32
)

// RefLease is the durable lease record. The first six fields define the v1
// contract. Renewal-capable v2 pins append RenewSecretHash, RenewEpoch and
// RenewNonce; v1 pins and run leases omit them entirely.
type RefLease struct {
	Version         int             `json:"version"`
	ID              string          `json:"id"`
	Kind            string          `json:"kind"`
	CreatedNS       int64           `json:"created_ns"`
	ExpiresNS       int64           `json:"expires_ns,omitempty"`
	Roots           []cache.Ref     `json:"roots"`
	RenewSecretHash contract.Digest `json:"renew_secret_hash,omitempty"`
	RenewEpoch      string          `json:"renew_epoch,omitempty"`
	RenewNonce      contract.Digest `json:"renew_nonce,omitempty"`
}

const (
	pinKind   = "pin"
	runKind   = "run"
	runPrefix = "run-"
)

type Manager struct {
	Store        *cache.Store
	Now          func() time.Time
	BeforeDelete func(context.Context, Deletion) error
}

func (m Manager) now() time.Time {
	if m.Now == nil {
		return time.Now()
	}
	return m.Now()
}

func (l RefLease) Validate() error {
	if l.Version != contract.Version && l.Version != v2Version {
		return fmt.Errorf("unsupported lease version %d", l.Version)
	}
	if !contract.Identifier(l.ID) || l.CreatedNS <= 0 ||
		l.Roots == nil || len(l.Roots) > 4*contract.MaxEntries {
		return fmt.Errorf("invalid lease")
	}
	switch l.Kind {
	case pinKind:
		if strings.HasPrefix(l.ID, runPrefix) || l.ExpiresNS <= l.CreatedNS || len(l.Roots) == 0 {
			return fmt.Errorf("invalid durable pin")
		}
		if l.Version == v2Version {
			if !l.RenewSecretHash.Valid() || !contract.Identifier(l.RenewEpoch) || !l.RenewNonce.Valid() {
				return fmt.Errorf("invalid renewable v2 pin")
			}
		} else if l.RenewSecretHash != "" || l.RenewEpoch != "" || l.RenewNonce != "" {
			return fmt.Errorf("v1 pin must not carry renewal fields")
		}
	case runKind:
		if !strings.HasPrefix(l.ID, runPrefix) || l.ExpiresNS != 0 {
			return fmt.Errorf("invalid execution lease")
		}
		if l.Version != contract.Version ||
			l.RenewSecretHash != "" || l.RenewEpoch != "" || l.RenewNonce != "" {
			return fmt.Errorf("execution leases remain v1 without renewal fields")
		}
	default:
		return fmt.Errorf("unknown lease kind %q", l.Kind)
	}
	for i, ref := range l.Roots {
		if !ref.Valid() || ref.Kind == cache.Blob ||
			i > 0 && l.Roots[i-1].String() >= ref.String() {
			return fmt.Errorf("invalid or unordered retained root %s", ref)
		}
	}
	return nil
}

// DecodeLease reads a v1 lease or a renewal-capable v2 pin, enforcing the
// byte-exact canonical encoding and the invariants of whichever version the
// record claims.
func DecodeLease(data []byte) (RefLease, error) {
	var lease RefLease
	if err := contract.Canonical(data, &lease); err != nil {
		return RefLease{}, err
	}
	if err := lease.Validate(); err != nil {
		return RefLease{}, fmt.Errorf("%w: %w", contract.ErrCorrupt, err)
	}
	return lease, nil
}

func loadLease(tx *cache.Tx, id string) (RefLease, error) {
	data, err := tx.ReadLease(id)
	if err != nil {
		return RefLease{}, err
	}
	lease, err := DecodeLease(data)
	if err == nil && lease.ID != id {
		err = contract.Corrupt("lease %q contains identity %q", id, lease.ID)
	}
	return lease, err
}

func saveLease(tx *cache.Tx, lease RefLease) error {
	if err := lease.Validate(); err != nil {
		return err
	}
	data, err := contract.Marshal(lease)
	if err != nil {
		return err
	}
	return tx.WriteLease(lease.ID, data)
}

func rootsOf(sets ...[]cache.Ref) []cache.Ref {
	seen := make(map[cache.Ref]bool)
	result := []cache.Ref{}
	for _, refs := range sets {
		for _, ref := range refs {
			if !seen[ref] {
				result = append(result, ref)
				seen[ref] = true
			}
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].String() < result[j].String() })
	return result
}

func (m Manager) Pin(ctx context.Context, id string, ttl time.Duration, refs []cache.Ref) (RefLease, error) {
	var lease RefLease
	err := m.Store.Update(ctx, func(tx *cache.Tx) error {
		var err error
		lease, err = m.PinTx(tx, id, ttl, refs)
		return err
	})
	return lease, err
}

// PinTx lets an importer establish retention within the creating transaction.
func (m Manager) PinTx(tx *cache.Tx, id string, ttl time.Duration, refs []cache.Ref) (RefLease, error) {
	if ttl <= 0 || ttl > MaxLeaseTTL {
		return RefLease{}, fmt.Errorf("pin TTL must be positive and at most %s", MaxLeaseTTL)
	}
	now := m.now()
	lease := RefLease{
		Version: contract.Version, ID: id, Kind: pinKind, CreatedNS: now.UnixNano(),
		ExpiresNS: now.Add(ttl).UnixNano(), Roots: rootsOf(refs),
	}
	if err := lease.Validate(); err != nil {
		return RefLease{}, err
	}
	current, err := loadLease(tx, id)
	switch {
	case err == nil && current.ExpiresNS > now.UnixNano():
		return RefLease{}, fmt.Errorf("%w: pin %q already exists", contract.ErrConflict, id)
	case err == nil, errors.Is(err, fs.ErrNotExist):
	default:
		return RefLease{}, err
	}
	closure := newClosure(tx, false)
	if _, err := closure.reach(lease.Roots); err != nil {
		return RefLease{}, err
	}
	if err := saveLease(tx, lease); err != nil {
		return RefLease{}, err
	}
	return lease, nil
}

func (m Manager) Unpin(ctx context.Context, id string) error {
	if strings.HasPrefix(id, runPrefix) {
		return fmt.Errorf("execution leases are released by their owner")
	}
	return m.Store.Update(ctx, func(tx *cache.Tx) error {
		return tx.DeleteLease(id)
	})
}

type LeaseStatus struct {
	RefLease
	Active bool `json:"active"`
}

func (m Manager) List(ctx context.Context) ([]LeaseStatus, error) {
	var result []LeaseStatus
	err := m.Store.View(ctx, func(tx *cache.Tx) error {
		var err error
		result, err = listLeases(tx, m.now())
		return err
	})
	return result, err
}

func listLeases(tx *cache.Tx, now time.Time) ([]LeaseStatus, error) {
	ids, err := tx.LeaseIDs()
	if err != nil {
		return nil, err
	}
	result := make([]LeaseStatus, 0, len(ids))
	for _, id := range ids {
		lease, err := loadLease(tx, id)
		if err != nil {
			return nil, fmt.Errorf("read lease %q: %w", id, err)
		}
		active, err := isActive(tx, lease, now)
		if err != nil {
			return nil, fmt.Errorf("inspect lease %q: %w", id, err)
		}
		result = append(result, LeaseStatus{RefLease: lease, Active: active})
	}
	return result, nil
}

// Guard holds an OS lock through process shutdown and final result delivery.
// Its persistent record is changed only under the cache write lock.
type Guard struct {
	id    string
	lock  *os.File
	store *cache.Store
}

func (m Manager) Begin(ctx context.Context) (*Guard, error) {
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, err
	}
	id := runPrefix + hex.EncodeToString(salt[:])
	guard := &Guard{id: id, store: m.Store}
	err := m.Store.Update(ctx, func(tx *cache.Tx) error {
		if _, err := tx.ReadLease(id); !errors.Is(err, fs.ErrNotExist) {
			if err == nil {
				err = contract.ErrConflict
			}
			return err
		}
		var err error
		guard.lock, err = tx.ClaimGuard(id)
		if err != nil {
			return err
		}
		return saveLease(tx, RefLease{
			Version: contract.Version, ID: id, Kind: runKind,
			CreatedNS: m.now().UnixNano(), Roots: []cache.Ref{},
		})
	})
	if err != nil {
		if guard.lock != nil {
			guard.lock.Close()
		}
		return nil, err
	}
	return guard, nil
}

// Keep must be called with a transaction belonging to this guard's store,
// before releasing the transaction that resolved or created these roots.
func (g *Guard) Keep(tx *cache.Tx, refs ...cache.Ref) error {
	if g.lock == nil {
		return fmt.Errorf("execution guard is closed")
	}
	lease, err := loadLease(tx, g.id)
	if err != nil {
		return err
	}
	updated := rootsOf(lease.Roots, refs)
	if len(updated) == len(lease.Roots) {
		return nil
	}
	lease.Roots = updated
	return saveLease(tx, lease)
}

func (g *Guard) Close(ctx context.Context) error {
	if g.lock == nil {
		return nil
	}
	defer func() {
		g.lock.Close()
		g.lock = nil
	}()
	return g.store.Update(ctx, func(tx *cache.Tx) error {
		if err := g.lock.Close(); err != nil {
			return err
		}
		if err := tx.DeleteGuard(g.id); err != nil {
			return err
		}
		return tx.DeleteLease(g.id)
	})
}
