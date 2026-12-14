package schemas

import "time"

// KVStore is a minimal interface for a key-value store used by Bifrost internals.
// The concrete implementation (e.g. framework/kvstore.Store) is injected by the
// caller and must satisfy this interface. Passing nil disables KV-backed features.
type KVStore interface {
	Get(key string) (any, error)
	// GetWithVersion returns an opaque, nonzero version of the live value. A
	// replacement or refresh changes the version, even when the value is equal.
	GetWithVersion(key string) (value any, version uint64, err error)
	// CompareAndSwap changes only the observed version. Version zero requires
	// an absent key; a nil value deletes it. A mismatch leaves the TTL unchanged.
	CompareAndSwap(key string, version uint64, value any, ttl time.Duration) (bool, error)
	SetWithTTL(key string, value any, ttl time.Duration) error
	SetNXWithTTL(key string, value any, ttl time.Duration) (bool, error)
	Delete(key string) (bool, error)
}

const (
	DefaultSessionStickyTTL = time.Hour
)
