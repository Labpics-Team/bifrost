package adaptive

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/kvstore"
)

func TestAdaptiveNativeAffinityPrecedesSharedHealth(t *testing.T) {
	c, now := providerController()
	kv, err := kvstore.New(kvstore.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	native := bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError))
	affinity := c.SessionAffinity(native)
	ctx := func() *schemas.BifrostContext {
		v := testContext()
		v.SetValue(schemas.BifrostContextKeySessionID, "adaptive-session")
		return v
	}
	requested := schemas.Route{Model: "m"}
	p1 := schemas.Route{Provider: "p1", Model: "m"}
	p2 := schemas.Route{Provider: "p2", Model: "m"}
	chain := []schemas.Route{p2, p1}
	routeBinding := bifrost.SessionStateKey(ctx(), bifrost.SessionStateKindRoute, "", "m")
	keyBinding := bifrost.SessionStateKey(ctx(), bifrost.SessionStateKindKey, "p1", "m")
	if err := kv.SetWithTTL(routeBinding, bifrost.RouteStateValue(p1), time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := kv.SetWithTTL(keyBinding, "a", time.Hour); err != nil {
		t.Fatal(err)
	}
	if selected := affinity.ResolveRoute(ctx(), requested, chain); selected[0] != p1 {
		t.Fatal("healthy route affinity lost")
	}
	if key, ok := affinity.ResolveKey(ctx(), "p1", "m", testKeys); !ok || key.ID != "a" {
		t.Fatal("healthy key affinity lost")
	}
	observe(c, "p1", "m", "a", responseError(401))
	heldCtx := ctx()
	if key, ok := affinity.ResolveKey(heldCtx, "p1", "m", testKeys); !ok || key.ID != "a" {
		t.Fatal("another session displaced the warm key")
	}
	if key, _ := bifrost.SessionStateString(kv, keyBinding); key != "a" {
		t.Fatal("selection changed the native binding before a served outcome")
	}
	key, err := c.SelectKey(testContext(), testKeys, "p1", "m")
	if err != nil || key.ID != "b" {
		t.Fatalf("healthy sibling not selected: %v %v", key.ID, err)
	}
	affinity.Observe(heldCtx, requested, schemas.RouteOutcome{Served: &p1, KeyID: key.ID})
	if key, _ := bifrost.SessionStateString(kv, keyBinding); key != "b" {
		t.Fatal("native outcome did not move the binding to the served key")
	}
	observe(c, "p1", "m", "b", responseError(401))
	if selected := affinity.ResolveRoute(ctx(), requested, chain); selected[0] != p1 || len(selected) != 2 {
		t.Fatalf("shared health displaced a warm route or pruned a fallback: %+v", selected)
	}
	if _, found := bifrost.SessionStateString(kv, routeBinding); !found {
		t.Fatal("native route binding cleared without a session outcome")
	}
	// The same admissible route can be a session preference without
	// becoming a fallback or arming a TTFT deadline for a new session.
	for _, warm := range []bool{false, true} {
		caller := ctx()
		if !warm {
			caller.SetValue(schemas.BifrostContextKeySessionID, "first-turn")
		}
		req := routeRequest("")
		if err := c.Route(caller, req); err != nil {
			t.Fatal(err)
		}
		p, _, fallbacks := req.GetRequestFields()
		if p != "p2" || !req.PrimaryInferred || len(fallbacks) != 0 {
			t.Fatalf("expected only an inferred primary for new work: %s inferred=%v %+v", p, req.PrimaryInferred, fallbacks)
		}
		got := affinity.ResolveRoute(caller, requested, []schemas.Route{p2})
		if warm && (len(got) != 2 || got[0] != p1) || !warm && (len(got) != 1 || got[0] != p2) {
			t.Fatalf("warm=%v got %+v", warm, got)
		}
	}
	// A due recovery check must not steal a healthy session.
	if err := kv.SetWithTTL(routeBinding, bifrost.RouteStateValue(p2), time.Hour); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(time.Minute)
	probeCtx := ctx()
	req := routeRequest("")
	if err := c.Route(probeCtx, req); err != nil {
		t.Fatal(err)
	}
	provider, _, _ := req.GetRequestFields()
	if provider != "p1" {
		t.Fatalf("due recovery not selected: %s", provider)
	}
	lease, ok := probeCtx.Value(probeContextKey{}).(probeReservation)
	if !ok {
		t.Fatal("expected reserved recovery check")
	}
	if selected := affinity.ResolveRoute(probeCtx, requested, []schemas.Route{p1, p2}); selected[0] != p2 {
		t.Fatal("recovery check displaced healthy route")
	}
	if probeCtx.Value(probeContextKey{}) != nil || c.reservationCurrentLocked(lease, *now) {
		t.Fatal("unused check was not released")
	}
	fresh := ctx()
	fresh.SetValue(schemas.BifrostContextKeySessionID, "new-session")
	req = routeRequest("")
	if err := c.Route(fresh, req); err != nil {
		t.Fatal(err)
	}
	if provider, _, _ := req.GetRequestFields(); provider != "p1" {
		t.Fatal("fresh session cannot perform recovery")
	}
	if selected := affinity.ResolveRoute(fresh, requested, []schemas.Route{p1, p2}); selected[0] != p1 {
		t.Fatal("fresh session displaced reserved check")
	}
	key, err = c.SelectKey(fresh, testKeys, "p1", "m")
	if err != nil {
		t.Fatal(err)
	}
	observeWithContext(c, fresh, "p1", "m", key.ID, nil)
	if c.holdLocked(routeID{"p1", "m", key.ID}, *now) != nil {
		t.Fatal("fresh successful check did not release its hold")
	}
}

func TestAdaptiveNativeAffinityDoesNotPromoteADeniedFallback(t *testing.T) {
	c, _ := providerController()
	kv, err := kvstore.New(kvstore.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	ctx := accessForDirections(t, schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}})
	ctx.SetValue(schemas.BifrostContextKeySessionID, "revoked-route")
	requested := schemas.Route{Model: "m"}
	allowed := schemas.Route{Provider: "p2", Model: "m"}
	denied := schemas.Route{Provider: "p1", Model: "m"}
	binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m")
	if err := kv.SetWithTTL(binding, bifrost.RouteStateValue(denied), time.Hour); err != nil {
		t.Fatal(err)
	}
	affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
	got := affinity.ResolveRoute(ctx, requested, []schemas.Route{allowed, denied})
	if len(got) != 2 || got[0] != allowed || got[1] != denied {
		t.Fatalf("denied route promoted or explicit fallback altered: %+v", got)
	}
}

func TestAdaptiveNativeAffinityDoesNotPromoteARoutingRestrictedFallback(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		c, _ := providerController()
		c.enabled.Store(enabled)
		kv, err := kvstore.New(kvstore.Config{})
		if err != nil {
			t.Fatal(err)
		}
		ctx := accessForDirections(t,
			schemas.ProviderPermit{Provider: "p1", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
			schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
		)
		ctx.SetValue(schemas.BifrostContextKeyRoutingAllowedProviders, []schemas.ModelProvider{"p2"})
		ctx.SetValue(schemas.BifrostContextKeySessionID, "restricted-route")
		requested := schemas.Route{Model: "m"}
		primary := schemas.Route{Provider: "p2", Model: "m"}
		fallback := schemas.Route{Provider: "p1", Model: "m"}
		binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m")
		if err := kv.SetWithTTL(binding, bifrost.RouteStateValue(fallback), time.Hour); err != nil {
			kv.Close()
			t.Fatal(err)
		}
		affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
		got := affinity.ResolveRoute(ctx, requested, []schemas.Route{primary, fallback})
		kv.Close()
		if len(got) != 2 || got[0] != primary || got[1] != fallback {
			t.Errorf("restricted route promoted or explicit fallback altered (adaptive=%v): %+v", enabled, got)
		}
	}
}

func TestAdaptiveNativeAffinitySkipsAnEmptyKeyGrant(t *testing.T) {
	for _, keyless := range []bool{false, true} {
		c, _ := providerController()
		c.enabled.Store(false)
		c.keyless = func(p schemas.ModelProvider) bool { return p == "p1" && keyless }
		kv, err := kvstore.New(kvstore.Config{})
		if err != nil {
			t.Fatal(err)
		}
		ctx := accessForDirections(t,
			schemas.ProviderPermit{Provider: "p1", AllowedModels: []string{"m"}, KeyIDs: []string{}},
			schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
		)
		ctx.SetValue(schemas.BifrostContextKeySessionID, "empty-key-grant")
		primary := schemas.Route{Provider: "p2", Model: "m"}
		fallback := schemas.Route{Provider: "p1", Model: "m"}
		binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m")
		if err := kv.SetWithTTL(binding, bifrost.RouteStateValue(fallback), time.Hour); err != nil {
			kv.Close()
			t.Fatal(err)
		}
		affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
		got := affinity.ResolveRoute(ctx, schemas.Route{Model: "m"}, []schemas.Route{primary, fallback})
		kv.Close()
		want := primary
		if keyless {
			want = fallback
		}
		if len(got) != 2 || got[0] != want {
			t.Errorf("empty key grant (keyless=%v): wanted %v first, got %v", keyless, want, got)
		}
	}
}

func TestAdaptiveNativeAffinityKeepsHealthyBindingAfterFiltering(t *testing.T) {
	for _, adaptiveProviders := range []bool{true, false} {
		c, _ := providerController()
		cfg := c.Config()
		cfg.DirectionSelectionEnabled = adaptiveProviders
		if err := c.Apply(cfg); err != nil {
			t.Fatal(err)
		}
		kv, err := kvstore.New(kvstore.Config{})
		if err != nil {
			t.Fatal(err)
		}
		defer kv.Close()
		affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
		ctx := testContext()
		ctx.SetValue(schemas.BifrostContextKeySessionID, "healthy-bound-fallback")
		requested := schemas.Route{Model: "m"}
		p1 := schemas.Route{Provider: "p1", Model: "m"}
		p2 := schemas.Route{Provider: "p2", Model: "m"}
		binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m")
		if err := kv.SetWithTTL(binding, bifrost.RouteStateValue(p2), time.Hour); err != nil {
			t.Fatal(err)
		}
		failProvider(c, "p1")
		if got := affinity.ResolveRoute(ctx, requested, []schemas.Route{p1, p2}); len(got) != 2 || got[0] != p2 || got[1] != p1 {
			t.Fatalf("healthy session binding discarded (adaptive providers=%v): %+v", adaptiveProviders, got)
		}
	}
}

func TestAdaptiveNativeAffinityRespectsConfiguredKeyWeightsMode(t *testing.T) {
	c, _ := providerController()
	cfg := c.Config()
	cfg.RouteSelectionEnabled = false
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	kv, err := kvstore.New(kvstore.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
	ctx := testContext()
	ctx.SetValue(schemas.BifrostContextKeySessionID, "static-key-selection")
	binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m")
	if err := kv.SetWithTTL(binding, "a", time.Hour); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		observe(c, "p1", "m", "a", responseError(503))
	}
	if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); !ok || key.ID != "a" {
		t.Fatalf("disabled adaptive key selection still overrides affinity: %s %v", key.ID, ok)
	}
	observe(c, "p1", "m", "a", responseError(401))
	if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); !ok || key.ID != "a" {
		t.Fatal("a different session changed the binding")
	}
}

// Exercise the native hook order: provider routing, route affinity, key affinity,
// selection, then observation of the key that actually served the request.
func TestAdaptiveProviderRecoveryPreservesConfiguredKeySelection(t *testing.T) {
	t.Run("a zero-weight key cannot redirect a check to a recently failed sibling", func(t *testing.T) {
		c, _, keys := staticProviderRecovery(t)
		// Only a is due, but b is the only key a provider check could reach.
		observe(c, "p1", "m", "b", responseError(503))
		ctx := testContext()
		req := routeRequest("")
		if err := c.Route(ctx, req); err != nil {
			t.Fatal(err)
		}
		if p, _, _ := req.GetRequestFields(); p != "p2" || ctx.Value(probeContextKey{}) != nil {
			t.Fatalf("zero-weight key diverted traffic from the healthy provider to %s", p)
		}
		if key, err := c.SelectKey(ctx, keys, "p1", "m"); err != nil || key.ID != "b" {
			t.Fatalf("static selection changed during cooldown: %s %v", key.ID, err)
		}
	})
	for _, tc := range []struct {
		name string
		held bool
	}{
		{name: "session binding"},
		{name: "held key check", held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, now := providerController()
			cfg := c.Config()
			cfg.RouteSelectionEnabled = false
			if err := c.Apply(cfg); err != nil {
				t.Fatal(err)
			}
			keys := append([]schemas.Key(nil), testKeys...)
			keys[0].Weight, keys[1].Weight = 1, 1
			if tc.held {
				keys[0].Weight = 0
			}
			c.SetCatalog(c.providers,
				func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return keys, nil },
				c.supports)
			for range 3 {
				observe(c, "p1", "m", "a", responseError(503))
			}
			if tc.held {
				observe(c, "p1", "m", "a", responseError(401))
			}
			observe(c, "p1", "m", "b", nil)
			for _, key := range keys {
				observe(c, "p2", "m", key.ID, nil)
			}
			before := *c.routes[routeID{"p1", "m", "a"}]
			*now = now.Add(time.Minute)

			kv, err := kvstore.New(kvstore.Config{})
			if err != nil {
				t.Fatal(err)
			}
			defer kv.Close()
			affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
			ctx := testContext()
			ctx.SetValue(schemas.BifrostContextKeySessionID, "provider-recovery-static-keys")
			p1 := schemas.Route{Provider: "p1", Model: "m"}
			if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m"), bifrost.RouteStateValue(p1), time.Hour); err != nil {
				t.Fatal(err)
			}
			if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m"), "b", time.Hour); err != nil {
				t.Fatal(err)
			}
			req := routeRequest("")
			if err := c.Route(ctx, req); err != nil {
				t.Fatal(err)
			}
			provider, model, fallbacks := req.GetRequestFields()
			chain := []schemas.Route{{Provider: provider, Model: model}}
			for _, fb := range fallbacks {
				chain = append(chain, schemas.Route{Provider: fb.Provider, Model: fb.Model, KeyID: fb.KeyID})
			}
			resolved := affinity.ResolveRoute(ctx, schemas.Route{Model: "m"}, chain)
			if resolved[0] != p1 {
				t.Fatalf("provider recovery was starved: %+v", resolved)
			}
			key, bound := affinity.ResolveKey(ctx, "p1", "m", keys)
			if !bound || key.ID != "b" {
				t.Fatal("a recovery check displaced the session's key")
			}
			want := "b"
			if tc.held {
				if ctx.Value(probeContextKey{}) != nil {
					t.Fatal("held sibling retained its unused reservation")
				}
				if c.holdLocked(routeID{"p1", "m", "a"}, *now) == nil {
					t.Fatal("skipped check released the actual hold")
				}
				// A new session can perform the same check without displacing b.
				ctx = testContext()
				ctx.SetValue(schemas.BifrostContextKeySessionID, "fresh-recovery")
				req = routeRequest("")
				if err := c.Route(ctx, req); err != nil {
					t.Fatal(err)
				}
				if provider, _, _ := req.GetRequestFields(); provider != "p1" {
					t.Fatal("fresh request could not claim the released check")
				}
				key, err = c.SelectKey(ctx, keys, "p1", "m")
				if err != nil {
					t.Fatal(err)
				}
				want = "a"
			}
			if key.ID != want {
				t.Fatalf("recovery selected key %s, want %s", key.ID, want)
			}
			attempt := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p1", Model: "m", KeyID: key.ID, KeyName: key.Name, Key: key})
			if attempt == nil {
				t.Fatal("actual provider attempt was not observed")
			}
			defer attempt.End()

			for range 10 {
				requireRecoveryCheck(t, c, testContext(), false)
			}
			attempt.Observe(&schemas.BifrostResponse{}, nil)
			attempt.End()
			if tc.held {
				if c.holdLocked(routeID{"p1", "m", "a"}, *now) != nil {
					t.Fatal("successful held-key check did not release the hold")
				}
				return
			}
			after := c.routes[routeID{"p1", "m", "a"}]
			if after.Samples != before.Samples || after.LastSeen != before.LastSeen || after.ErrorRate != before.ErrorRate {
				t.Fatal("an outcome on b changed health observations for a")
			}
			requireRecoveryCheck(t, c, testContext(), false)
			*now = now.Add(29 * time.Second)
			requireRecoveryCheck(t, c, testContext(), false)
			*now = now.Add(2 * time.Second)
			requireRecoveryCheck(t, c, testContext(), true)
		})
	}
}

func TestAdaptivePlacedReplayRechecksItsOwnKey(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"resp_done","object":"response","model":"m","status":"completed","output":[]}`)
	}))
	defer server.Close()
	account := &distributionAccount{
		keys: []schemas.Key{
			{ID: "a", Name: "A", Value: *schemas.NewSecretVar("fixture-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
			{ID: "b", Name: "B", Value: *schemas.NewSecretVar("fixture-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
		},
		config: schemas.ProviderConfig{
			NetworkConfig:            schemas.NetworkConfig{BaseURL: server.URL, DefaultRequestTimeoutInSeconds: 5},
			ConcurrencyAndBufferSize: schemas.ConcurrencyAndBufferSize{Concurrency: 1, BufferSize: 1},
		},
	}
	kv, err := kvstore.New(kvstore.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	c, now := testController()
	c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{schemas.OpenAI} }, account.GetKeysForProvider,
		func(schemas.ModelProvider, schemas.Key, string) bool { return true })
	logger := bifrost.NewDefaultLogger(schemas.LogLevelError)
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account: account, KVStore: kv, Logger: logger, LLMPlugins: []schemas.LLMPlugin{distributionRouter{c}},
		KeySelector: c.SelectKey, ProviderAttemptObserver: c, SessionAffinity: c.SessionAffinity(bifrost.NewSessionAffinity(kv, logger)),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	hold := func(id string) {
		a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{Provider: schemas.OpenAI, ProviderRevision: c.providerRevisions[schemas.OpenAI], Model: "m", KeyID: id})
		a.Observe(nil, responseError(401))
		a.End()
	}
	request := func(provider schemas.ModelProvider, placed bool, want string) {
		t.Helper()
		ctx := testContext()
		defer ctx.Cancel()
		ctx.SetValue(schemas.BifrostContextKeySessionID, "recover")
		if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, string(schemas.OpenAI), "m"), "a", time.Hour); err != nil {
			t.Fatal(err)
		}
		req := &schemas.BifrostResponsesRequest{Provider: provider, Model: "m",
			Input: []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}}}
		if placed {
			req.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_stored")}
		}
		_, e := client.ResponsesRequest(ctx, req)
		key, _ := ctx.Value(schemas.BifrostContextKeySelectedKeyID).(string)
		if (e == nil) != (want != "") || key != want {
			t.Fatalf("provider=%q placed=%v key=%q error=%v, want key=%q", provider, placed, key, e, want)
		}
	}
	hold("a")
	request(schemas.OpenAI, true, "a") // A hold never vetoes the session.
	request(schemas.OpenAI, false, "a")
	*now = now.Add(time.Minute)
	request(schemas.OpenAI, true, "a") // A named provider skips adaptive route selection.
	hold("a")
	*now = now.Add(time.Minute)
	request("", true, "a") // Adaptive routing has already reserved a.

	hold("a")
	hold("b")
	*now = now.Add(time.Minute)
	other := testContext()
	if !c.reserveCondition(other, routeID{schemas.OpenAI, "m", "a"}) {
		t.Fatal("fixture could not reserve a")
	}
	lease := other.Value(probeContextKey{}).(probeReservation)
	request("", true, "a") // The lease limits optional checks, not session traffic.
	if !c.reservationCurrentLocked(lease, *now) || !c.reserveCondition(testContext(), routeID{schemas.OpenAI, "m", "b"}) {
		t.Fatal("blocked continuation stole a or stranded b's unused check")
	}
}

func BenchmarkAdaptiveSessionAffinity(b *testing.B) {
	for _, mode := range []string{"native", "disabled", "adaptive"} {
		b.Run(mode, func(b *testing.B) {
			c, _ := providerController()
			kv, err := kvstore.New(kvstore.Config{})
			if err != nil {
				b.Fatal(err)
			}
			defer kv.Close()
			native := bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError))
			affinity := native
			if mode != "native" {
				c.enabled.Store(mode == "adaptive")
				affinity = c.SessionAffinity(native)
			}
			ctx := testContext()
			ctx.SetValue(schemas.BifrostContextKeySessionID, "benchmark-session")
			requested := schemas.Route{Model: "m"}
			chain := []schemas.Route{{Provider: "p1", Model: "m"}, {Provider: "p2", Model: "m"}}
			if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m"), bifrost.RouteStateValue(chain[1]), time.Hour); err != nil {
				b.Fatal(err)
			}
			if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p2", "m"), "a", time.Hour); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				ctx.ClearValue(schemas.BifrostContextKeyRoutingEngineLogs)
				ctx.ClearValue(schemas.BifrostContextKeyRoutingEnginesUsed)
				resolved := affinity.ResolveRoute(ctx, requested, chain)
				key, found := affinity.ResolveKey(ctx, resolved[0].Provider, resolved[0].Model, testKeys)
				if !found || key.ID != "a" || resolved[0] != chain[1] {
					b.Fatal("session binding changed")
				}
			}
		})
	}
}

func TestAdaptiveNativeAffinityKeepsRecoveringKeyDuringLiveRequest(t *testing.T) {
	c, now := providerController()
	for range 3 {
		observe(c, "p1", "m", "a", responseError(503))
	}
	*now = c.routes[routeID{"p1", "m", "a"}].FailedUntil
	kv, err := kvstore.New(kvstore.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
	ctx := testContext()
	ctx.SetValue(schemas.BifrostContextKeySessionID, "recovering-key")
	if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m"), "a", time.Hour); err != nil {
		t.Fatal(err)
	}
	a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{Provider: "p1", Model: "m", KeyID: "a"})
	defer a.End()
	if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); !ok || key.ID != "a" {
		t.Fatalf("recovering key lost native affinity while a real request was in flight: %s %v", key.ID, ok)
	}
}

func TestAdaptiveNativeAffinityKeepsWarmKeyBesideHeldSibling(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		c, now := providerController()
		cfg := c.Config()
		cfg.RouteSelectionEnabled = enabled
		if err := c.Apply(cfg); err != nil {
			t.Fatal(err)
		}
		kv, err := kvstore.New(kvstore.Config{})
		if err != nil {
			t.Fatal(err)
		}
		defer kv.Close()
		affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
		ctx := testContext()
		ctx.SetValue(schemas.BifrostContextKeySessionID, "warm")
		binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m")
		if err := kv.SetWithTTL(binding, "b", time.Hour); err != nil {
			t.Fatal(err)
		}
		observe(c, "p1", "m", "a", modelRefusal())
		for _, delay := range []time.Duration{0, time.Minute} {
			*now = now.Add(delay)
			if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); !ok || key.ID != "b" {
				t.Fatalf("adaptive keys=%v delay=%s: warm key displaced by held sibling: %s %v", enabled, delay, key.ID, ok)
			}
		}
	}
}

func TestAdaptiveNativeAffinityUsesOwnOutcomeAfterTemporaryFailures(t *testing.T) {
	for _, status := range []int{429, 503} {
		for _, adaptiveKeys := range []bool{false, true} {
			c, _ := providerController()
			cfg := c.Config()
			cfg.RouteSelectionEnabled = adaptiveKeys
			if err := c.Apply(cfg); err != nil {
				t.Fatal(err)
			}
			kv, err := kvstore.New(kvstore.Config{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { kv.Close() })
			affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
			newContext := func() *schemas.BifrostContext {
				ctx := testContext()
				ctx.SetValue(schemas.BifrostContextKeySessionID, "continuing")
				return ctx
			}
			ctx := newContext()
			requested := schemas.Route{Model: "m"}
			bound := schemas.Route{Provider: "p1", Model: "m"}
			routeBinding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m")
			keyBinding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m")
			if err := kv.SetWithTTL(routeBinding, bifrost.RouteStateValue(bound), time.Hour); err != nil {
				t.Fatal(err)
			}
			if err := kv.SetWithTTL(keyBinding, "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			// Other traffic must not invalidate this session's last served route.
			for range 3 {
				for _, key := range testKeys {
					observe(c, "p1", "m", key.ID, responseError(status))
				}
			}
			req := routeRequest("")
			if err := c.Route(ctx, req); err != nil {
				t.Fatal(err)
			}
			provider, model, fallbacks := req.GetRequestFields()
			chain := []schemas.Route{{Provider: provider, Model: model}}
			for _, fallback := range fallbacks {
				chain = append(chain, schemas.Route{Provider: fallback.Provider, Model: fallback.Model, KeyID: fallback.KeyID})
			}
			if got := affinity.ResolveRoute(ctx, requested, chain); got[0] != bound {
				t.Fatalf("status=%d adaptive=%v: native continuation lost from generated chain: %v", status, adaptiveKeys, got)
			}
			if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); !ok || key.ID != "a" {
				t.Fatalf("status=%d adaptive=%v: temporary health overrode the session", status, adaptiveKeys)
			}
			// A real unserved turn, including max_retries=0, must still let
			// native affinity release the binding rather than pin a failed key forever.
			affinity.Observe(ctx, requested, schemas.RouteOutcome{Err: responseError(status)})
			if _, ok := affinity.ResolveKey(newContext(), "p1", "m", testKeys); ok {
				t.Fatal("an actually failed session cannot select another key")
			}
			if _, found := bifrost.SessionStateString(kv, routeBinding); found {
				t.Fatal("actual failure did not release native route preference")
			}
		}
	}
}
