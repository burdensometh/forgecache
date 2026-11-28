package retention

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"forgecache/cache"
	"forgecache/internal/contract"
)

// PinReceipt is returned once when a renewable pin is established. The lease is
// also durable, but RenewSecret exists only in this response: the store keeps
// just its digest, so the credential cannot be recovered from disk afterwards.
type PinReceipt struct {
	Lease       RefLease `json:"lease"`
	RenewSecret string   `json:"renew_secret"`
}

// Renewal describes one extension attempt. Request is the caller-supplied
// idempotency key: retries of the same logical renewal reuse the same value,
// while each distinct renewal uses a fresh one.
type Renewal struct {
	Secret  string
	TTL     time.Duration
	Request string
}

func randomToken(size int) (string, error) {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func randomDigest() (contract.Digest, error) {
	token, err := randomToken(32)
	if err != nil {
		return "", err
	}
	return contract.Digest(token), nil
}

// secretDigest binds the credential to the pin name so a credential minted for
// another pin can never authenticate this one, even if the names collide later.
func secretDigest(id, secret string) contract.Digest {
	return contract.Sum(append([]byte("renew:"+id+"\x00"), secret...))
}

func validTTL(ttl time.Duration) error {
	if ttl <= 0 || ttl > MaxLeaseTTL {
		return fmt.Errorf("pin TTL must be positive and at most %s", MaxLeaseTTL)
	}
	return nil
}

func (m Manager) CreatePin(ctx context.Context, id string, ttl time.Duration, refs []cache.Ref) (PinReceipt, error) {
	var receipt PinReceipt
	err := m.Store.Update(ctx, func(tx *cache.Tx) error {
		var err error
		receipt, err = m.CreatePinTx(tx, id, ttl, refs)
		return err
	})
	return receipt, err
}

// CreatePinTx establishes a v2 pin inside an existing write transaction, for
// example while an importer is publishing the roots it retains.
func (m Manager) CreatePinTx(tx *cache.Tx, id string, ttl time.Duration, refs []cache.Ref) (PinReceipt, error) {
	if err := validTTL(ttl); err != nil {
		return PinReceipt{}, err
	}
	now := m.now()
	secret, err := randomToken(secretBytes)
	if err != nil {
		return PinReceipt{}, err
	}
	epoch, err := randomToken(16)
	if err != nil {
		return PinReceipt{}, err
	}
	nonce, err := randomDigest()
	if err != nil {
		return PinReceipt{}, err
	}
	lease := RefLease{
		Version: v2Version, ID: id, Kind: pinKind, CreatedNS: now.UnixNano(),
		ExpiresNS:       now.Add(ttl).UnixNano(),
		Roots:           rootsOf(refs),
		RenewSecretHash: secretDigest(id, secret),
		RenewEpoch:      epoch,
		RenewNonce:      nonce,
	}
	if err := lease.Validate(); err != nil {
		return PinReceipt{}, err
	}
	current, err := loadLease(tx, id)
	switch {
	case err == nil && current.ExpiresNS > now.UnixNano():
		return PinReceipt{}, fmt.Errorf("%w: pin %q already exists", contract.ErrConflict, id)
	case err == nil, errors.Is(err, fs.ErrNotExist):
		// An expired record is replaced by a fresh pin incarnation below.
	default:
		return PinReceipt{}, err
	}
	closure := newClosure(tx, false)
	if _, err := closure.reach(lease.Roots); err != nil {
		return PinReceipt{}, err
	}
	if err := saveLease(tx, lease); err != nil {
		return PinReceipt{}, err
	}
	return PinReceipt{Lease: lease, RenewSecret: secret}, nil
}

// Renew extends an existing active v2 pin while keeping its original roots.
// Retries carrying the same Renewal.Request are idempotent: the first accepted
// request updates the expiry and every identical retry returns that committed
// lease unchanged, so a retry can take effect at most once.
func (m Manager) Renew(ctx context.Context, id string, renewal Renewal) (RefLease, error) {
	var lease RefLease
	err := m.Store.Update(ctx, func(tx *cache.Tx) error {
		var err error
		lease, err = m.RenewTx(tx, id, renewal)
		return err
	})
	return lease, err
}

// RenewTx is the in-transaction form of Renew.
func (m Manager) RenewTx(tx *cache.Tx, id string, renewal Renewal) (RefLease, error) {
	if err := validTTL(renewal.TTL); err != nil {
		return RefLease{}, err
	}
	if renewal.Secret == "" || renewal.Request == "" {
		return RefLease{}, fmt.Errorf("renewal credential and idempotency request are required")
	}
	if !contract.Identifier(id) {
		return RefLease{}, fmt.Errorf("invalid pin id %q", id)
	}
	now := m.now()
	current, err := loadLease(tx, id)
	if err != nil {
		return RefLease{}, err
	}
	if current.Version != v2Version || current.Kind != pinKind {
		return RefLease{}, fmt.Errorf("%w: pin %q is not renewable", contract.ErrConflict, id)
	}
	if current.ExpiresNS <= now.UnixNano() {
		return RefLease{}, fmt.Errorf("%w: pin %q has expired", contract.ErrConflict, id)
	}
	if current.RenewSecretHash != secretDigest(id, renewal.Secret) {
		return RefLease{}, fmt.Errorf("%w: renewal credential does not match pin %q", contract.ErrConflict, id)
	}
	requestNonce := contract.Sum([]byte(renewal.Request))
	if current.RenewNonce == requestNonce {
		// Same logical renewal retried after it already committed.
		return current, nil
	}
	updated := current
	updated.ExpiresNS = now.Add(renewal.TTL).UnixNano()
	updated.RenewNonce = requestNonce
	// Roots are intentionally retained: renewal extends protection of the
	// existing roots and never widens or shrinks the retained closure.
	if err := updated.Validate(); err != nil {
		return RefLease{}, err
	}
	if err := saveLease(tx, updated); err != nil {
		return RefLease{}, err
	}
	return updated, nil
}
