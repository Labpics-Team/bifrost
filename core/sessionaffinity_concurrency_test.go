package bifrost

import (
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestSessionAffinityLateKeyOutcomeKeepsNewBinding(t *testing.T) {
	route := routeOf(schemas.OpenAI, "m")
	for _, tc := range []struct {
		name    string
		outcome schemas.RouteOutcome
	}{
		{"failure", schemas.RouteOutcome{Err: &schemas.BifrostError{}}},
		{"success on old key", servedBy(route, "key-a", false)},
		{"success on another key", servedBy(route, "key-c", false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := newClockKVStore()
			a := testAffinity(kv)
			a.Observe(sessionCtx("s"), route, servedBy(route, "key-a", false))
			older, newer := sessionCtx("s"), sessionCtx("s")
			a.ResolveKey(older, route.Provider, route.Model, sessionTestPool)
			a.ResolveKey(newer, route.Provider, route.Model, sessionTestPool)
			a.Observe(newer, route, servedBy(route, "key-b", false))
			a.Observe(older, route, tc.outcome)
			key := SessionStateKey(older, SessionStateKindKey, string(route.Provider), route.Model)
			if got, _ := SessionStateString(kv, key); got != "key-b" {
				t.Fatalf("late outcome changed the newer binding to %q; want key-b", got)
			}
		})
	}
}

func TestSessionAffinityLateRouteOutcomeKeepsNewBinding(t *testing.T) {
	requested := routeOf("", "m")
	first, second, third := routeOf(schemas.OpenAI, "m"), routeOf(schemas.Azure, "m"), routeOf(schemas.Groq, "m")
	chain := []schemas.Route{first, second, third}
	for _, tc := range []struct {
		name    string
		outcome schemas.RouteOutcome
	}{
		{"failure", schemas.RouteOutcome{Err: &schemas.BifrostError{}}},
		{"success on old route", servedBy(first, "key-a", false)},
		{"success on another fallback", servedBy(third, "key-c", true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := newClockKVStore()
			a := testAffinity(kv)
			a.Observe(sessionCtx("s"), requested, servedBy(first, "key-a", false))
			older, newer := sessionCtx("s"), sessionCtx("s")
			a.ResolveRoute(older, requested, chain)
			a.ResolveRoute(newer, requested, chain)
			a.Observe(newer, requested, servedBy(second, "key-b", true))
			a.Observe(older, requested, tc.outcome)
			key := SessionStateKey(older, SessionStateKindRoute, "", requested.Model)
			if got, _ := SessionStateString(kv, key); got != RouteStateValue(second) {
				t.Fatalf("late outcome changed the newer route to %q; want %s", got, RouteStateValue(second))
			}
		})
	}
}

func TestSessionAffinityDoesNotMistakeReboundKeyForOldBinding(t *testing.T) {
	route := routeOf(schemas.OpenAI, "m")
	for _, transition := range []string{"move away and back", "expire and rebind", "successful refresh"} {
		t.Run(transition, func(t *testing.T) {
			kv := newClockKVStore()
			a := testAffinity(kv)
			seed := sessionCtx("s")
			seed.SetValue(schemas.BifrostContextKeySessionTTL, time.Minute)
			a.Observe(seed, route, servedBy(route, "key-a", false))
			older := sessionCtx("s")
			a.ResolveKey(older, route.Provider, route.Model, sessionTestPool)
			if transition == "expire and rebind" {
				kv.advance(2 * time.Minute)
			} else if transition == "move away and back" {
				move := sessionCtx("s")
				a.ResolveKey(move, route.Provider, route.Model, sessionTestPool)
				a.Observe(move, route, servedBy(route, "key-b", false))
			}
			newer := sessionCtx("s")
			a.ResolveKey(newer, route.Provider, route.Model, sessionTestPool)
			a.Observe(newer, route, servedBy(route, "key-a", false))
			a.Observe(older, route, schemas.RouteOutcome{Err: &schemas.BifrostError{}})
			key := SessionStateKey(older, SessionStateKindKey, string(route.Provider), route.Model)
			if got, _ := SessionStateString(kv, key); got != "key-a" {
				t.Fatalf("late failure deleted the new incarnation of key-a: got %q", got)
			}
		})
	}
}

func TestSessionAffinityLateSuccessDoesNotReviveRetiredBinding(t *testing.T) {
	route := routeOf(schemas.OpenAI, "m")
	for _, retired := range []string{"expired", "failed"} {
		t.Run(retired, func(t *testing.T) {
			kv := newClockKVStore()
			a := testAffinity(kv)
			seed := sessionCtx("s")
			seed.SetValue(schemas.BifrostContextKeySessionTTL, time.Minute)
			a.Observe(seed, route, servedBy(route, "key-a", false))
			older, newer := sessionCtx("s"), sessionCtx("s")
			a.ResolveKey(older, route.Provider, route.Model, sessionTestPool)
			a.ResolveKey(newer, route.Provider, route.Model, sessionTestPool)
			if retired == "expired" {
				kv.advance(2 * time.Minute)
			} else {
				a.Observe(newer, route, schemas.RouteOutcome{Err: &schemas.BifrostError{}})
			}
			a.Observe(older, route, servedBy(route, "key-a", false))
			key := SessionStateKey(older, SessionStateKindKey, string(route.Provider), route.Model)
			if got, found := SessionStateString(kv, key); found {
				t.Fatalf("late success resurrected %s binding: %q", retired, got)
			}
			fresh := sessionCtx("s")
			a.ResolveKey(fresh, route.Provider, route.Model, sessionTestPool)
			a.Observe(fresh, route, servedBy(route, "key-b", false))
			if got, _ := SessionStateString(kv, key); got != "key-b" {
				t.Fatalf("fresh request could not bind after retirement: %q", got)
			}
		})
	}
}

func TestSessionAffinityLateFallbackKeepsNewKeyBinding(t *testing.T) {
	kv := newClockKVStore()
	a := testAffinity(kv)
	primary, fallback := routeOf(schemas.OpenAI, "m"), routeOf(schemas.Azure, "m")
	a.Observe(sessionCtx("s"), fallback, servedBy(fallback, "key-a", false))
	older := sessionCtx("s")
	older.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
	if _, ok := a.ResolveKey(older, fallback.Provider, fallback.Model, sessionTestPool); ok {
		t.Fatal("fallback must keep ordinary key selection")
	}
	newer := sessionCtx("s")
	a.ResolveKey(newer, fallback.Provider, fallback.Model, sessionTestPool)
	a.Observe(newer, fallback, servedBy(fallback, "key-b", false))
	a.Observe(older, primary, servedBy(fallback, "key-c", true))
	key := SessionStateKey(older, SessionStateKindKey, string(fallback.Provider), fallback.Model)
	if got, _ := SessionStateString(kv, key); got != "key-b" {
		t.Fatalf("late fallback replaced the newer key binding: %q", got)
	}
}

func TestSessionAffinitySameRouteFallbackUsesItsOwnSnapshot(t *testing.T) {
	route := routeOf(schemas.OpenAI, "m")
	for _, concurrent := range []bool{false, true} {
		t.Run(map[bool]string{false: "fresh fallback snapshot", true: "newer outcome after fallback began"}[concurrent], func(t *testing.T) {
			kv := newClockKVStore()
			a := testAffinity(kv)
			a.Observe(sessionCtx("s"), route, servedBy(route, "key-a", false))
			ctx := sessionCtx("s")
			a.ResolveKey(ctx, route.Provider, route.Model, sessionTestPool)
			refresh := sessionCtx("s")
			a.ResolveKey(refresh, route.Provider, route.Model, sessionTestPool)
			a.Observe(refresh, route, servedBy(route, "key-a", false))
			ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
			if _, ok := a.ResolveKey(ctx, route.Provider, route.Model, sessionTestPool); ok {
				t.Fatal("fallback must keep ordinary key selection")
			}
			want := "key-b"
			if concurrent {
				newer := sessionCtx("s")
				a.ResolveKey(newer, route.Provider, route.Model, sessionTestPool)
				a.Observe(newer, route, servedBy(route, "key-c", false))
				want = "key-c"
			}
			a.Observe(ctx, route, servedBy(route, "key-b", true))
			key := SessionStateKey(ctx, SessionStateKindKey, string(route.Provider), route.Model)
			if got, _ := SessionStateString(kv, key); got != want {
				t.Fatalf("same-route fallback bound %q; want %q", got, want)
			}
		})
	}
}

func TestSessionAffinityPinnedFallbackSnapshotsBeforeDispatch(t *testing.T) {
	route := routeOf(schemas.OpenAI, "m")
	for _, pin := range []schemas.BifrostContextKey{schemas.BifrostContextKeyAPIKeyID, schemas.BifrostContextKeyAPIKeyName} {
		for _, concurrent := range []bool{false, true} {
			t.Run(string(pin)+map[bool]string{false: "/alone", true: "/concurrent success"}[concurrent], func(t *testing.T) {
				kv := newClockKVStore()
				a := testAffinity(kv)
				a.Observe(sessionCtx("s"), route, servedBy(route, "key-a", false))
				pool := append([]schemas.Key(nil), sessionTestPool...)
				for i := range pool {
					pool[i].Value = *schemas.NewSecretVar("sk-" + pool[i].ID)
					pool[i].Models = schemas.WhiteList{"*"}
				}
				account := NewMockAccount()
				account.SetKeysForProvider(route.Provider, pool)
				client := &Bifrost{account: account, sessionAffinity: a, logger: NewDefaultLogger(schemas.LogLevelError)}
				ctx := sessionCtx("s")
				ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
				if pin == schemas.BifrostContextKeyAPIKeyID {
					ctx.SetValue(pin, "key-b")
				} else {
					ctx.SetValue(pin, "Key B")
				}
				selected, rotate, err := client.selectKeyFromProviderForModelWithPool(ctx, schemas.ChatCompletionRequest, route.Provider, route.Model, schemas.OpenAI)
				if err != nil || rotate || len(selected) != 1 || selected[0].ID != "key-b" {
					t.Fatalf("pin changed: pool=%v rotate=%v err=%v", selected, rotate, err)
				}
				want := "key-b"
				if concurrent {
					newer := sessionCtx("s")
					a.ResolveKey(newer, route.Provider, route.Model, pool)
					a.Observe(newer, route, servedBy(route, "key-c", false))
					want = "key-c"
				}
				ctx.SetValue(schemas.BifrostContextKeySelectedKeyID, selected[0].ID)
				client.observeSessionOutcome(ctx, routeOf(schemas.Azure, "m"), &route, true, false, nil)
				key := SessionStateKey(ctx, SessionStateKindKey, string(route.Provider), route.Model)
				if got, _ := SessionStateString(kv, key); got != want {
					t.Fatalf("pinned fallback bound %q; want %q", got, want)
				}
			})
		}
	}
}
