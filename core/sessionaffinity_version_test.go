package bifrost

import (
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

type changedAfterReadKV struct {
	*clockKVStore
	afterRead func(string)
}

func (s *changedAfterReadKV) GetWithVersion(key string) (any, uint64, error) {
	value, version, err := s.clockKVStore.GetWithVersion(key)
	if s.afterRead != nil {
		change := s.afterRead
		s.afterRead = nil
		change(key)
	}
	return value, version, err
}

func TestSessionAffinityStaleEligibilityReadKeepsNewBinding(t *testing.T) {
	for _, kind := range []string{SessionStateKindRoute, SessionStateKindKey} {
		t.Run(kind, func(t *testing.T) {
			kv := &changedAfterReadKV{clockKVStore: newClockKVStore()}
			a := testAffinity(kv)
			ctx := sessionCtx("s")
			provider := ""
			old, newer := "missing/m", "openai/m"
			if kind == SessionStateKindKey {
				provider, old, newer = "openai", "removed-key", "key-b"
			}
			key := SessionStateKey(ctx, kind, provider, "m")
			_ = kv.SetWithTTL(key, old, time.Hour)
			kv.afterRead = func(key string) { _ = kv.SetWithTTL(key, newer, time.Hour) }
			if kind == SessionStateKindRoute {
				a.ResolveRoute(ctx, routeOf("", "m"), []schemas.Route{routeOf(schemas.OpenAI, "m")})
			} else {
				a.ResolveKey(ctx, schemas.OpenAI, "m", sessionTestPool)
			}
			if got, _ := SessionStateString(kv, key); got != newer {
				t.Fatalf("cleanup deleted a newer eligible binding: got %q; want %q", got, newer)
			}
		})
	}
}
