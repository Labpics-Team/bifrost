package schemas

import (
	"errors"
	"time"
)

// ErrKeyNotFound distinguishes an absent or expired entry from a failed read.
// Stores may wrap it; callers use errors.Is instead of matching error text.
var ErrKeyNotFound = errors.New("key not found")

// KVStore is a minimal interface for a key-value store used by Bifrost internals.
// The concrete implementation (e.g. framework/kvstore.Store) is injected by the
// caller and must satisfy this interface. Passing nil disables KV-backed features.
type KVStore interface {
	// Get returns ErrKeyNotFound for an absent or expired entry. A nil value
	// with a nil error also means absence for stores that use that convention.
	// Other errors do not establish that the entry is absent.
	Get(key string) (any, error)
	SetWithTTL(key string, value any, ttl time.Duration) error
	SetNXWithTTL(key string, value any, ttl time.Duration) (bool, error)
	Delete(key string) (bool, error)
}

// VersionedKVStore optionally supports decisions based on a previously read
// value. A nonzero version identifies one stored generation; replacing, deleting
// and recreating a value must never reuse it, even when the value is unchanged.
// Compare operations are atomic at the backing store. Version zero matches only
// an absent or expired entry. An expired generation cannot be refreshed.
//
// Native session affinity uses this capability to stop late requests changing a
// newer binding. A KVStore without it retains first-writer bindings until their
// TTL: affinity never emulates compare-and-swap with a read followed by a write.
// A replicated local store provides only local atomicity; its replication model
// still determines consistency between nodes.
type VersionedKVStore interface {
	KVStore
	GetWithVersion(key string) (value any, version uint64, err error)
	CompareAndSwapWithTTL(key string, version uint64, value any, ttl time.Duration) (bool, error)
	CompareAndDelete(key string, version uint64) (bool, error)
}

const (
	DefaultSessionStickyTTL = time.Hour
)
