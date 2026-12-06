package adaptive

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/kvstore"
)

func TestAdaptiveNativeAffinityCannotKeepFailedRouteOrKey(t *testing.T) {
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
	if key, ok := affinity.ResolveKey(ctx(), "p1", "m", testKeys); ok && key.ID == "a" {
		t.Fatal("held key retained by affinity")
	}
	if value, found := bifrost.SessionStateString(kv, keyBinding); !found || value != "a" {
		t.Fatal("eligibility alone changed a binding before another key served")
	}
	observe(c, "p1", "m", "b", responseError(401))
	if selected := affinity.ResolveRoute(ctx(), requested, chain); selected[0] != p2 || len(selected) != 2 {
		t.Fatalf("failed route promoted or fallback pruned: %+v", selected)
	}
	if value, found := bifrost.SessionStateString(kv, routeBinding); !found || value != bifrost.RouteStateValue(p1) {
		t.Fatal("eligibility alone changed a route before another provider served")
	}
	// A recovery check cannot take a warm session off its healthy provider.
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
	if selected := affinity.ResolveRoute(probeCtx, requested, []schemas.Route{p1, p2}); selected[0] != p2 {
		t.Fatal("recovery displaced the healthy session provider")
	}
	lease := probeCtx.Value(probeContextKey{}).(probeReservation)
	attempt := c.BeginProviderAttempt(probeCtx, schemas.ProviderAttemptInfo{Provider: "p2", Model: "m", KeyID: "a"})
	if attempt == nil {
		t.Fatal("healthy session lost observation")
	}
	defer attempt.End()
	if probeCtx.Value(probeContextKey{}) != nil || c.reservationCurrentLocked(lease, *now) {
		t.Fatal("unused recovery reservation blocked another request")
	}
}

func TestAdaptiveStatefulRequestKeepsKnownPlacementThroughHold(t *testing.T) {
	c, _ := providerController()
	cfg := c.Config()
	cfg.RerouteFailedDirections, cfg.AppendFallbacksToPinned = true, true
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	failProvider(c, "p1")
	previous := "stored-response"
	req := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Provider: "p1", Model: "m", Params: &schemas.ResponsesParameters{PreviousResponseID: &previous}}}
	ctx := testContext()
	ctx.SetValue(schemas.BifrostContextKeySessionID, "stored-session")
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	if provider, _, fallbacks := req.GetRequestFields(); provider != "p1" || len(fallbacks) != 0 {
		t.Fatalf("inferred alternative moved stored state: %s %+v", provider, fallbacks)
	}
	kv, err := kvstore.New(kvstore.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m"), "a", time.Hour); err != nil {
		t.Fatal(err)
	}
	affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
	if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); !ok || key.ID != "a" {
		t.Fatalf("health moved stored state to an unproven credential: %s %v", key.ID, ok)
	}
}

func TestAdaptiveNativeAffinityKeepsWarmKeyDuringRechecks(t *testing.T) {
	for _, held := range []bool{false, true} {
		c, now := providerController()
		observe(c, "p1", "m", "a", nil)
		observe(c, "p1", "m", "b", nil)
		if held {
			observe(c, "p1", "m", "a", responseError(429))
		}
		*now = now.Add(time.Minute)
		kv, err := kvstore.New(kvstore.Config{})
		if err != nil {
			t.Fatal(err)
		}
		defer kv.Close()
		ctx := testContext()
		ctx.SetValue(schemas.BifrostContextKeySessionID, "warm-session")
		if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m"), "b", time.Hour); err != nil {
			t.Fatal(err)
		}
		affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
		if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); !ok || key.ID != "b" {
			t.Fatalf("held=%v: a recheck displaced the warm key: %s %v", held, key.ID, ok)
		}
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
	if key, ok := affinity.ResolveKey(ctx, "p1", "m", testKeys); ok && key.ID == "a" {
		t.Fatal("configured weights mode followed a held credential")
	}
}

// Exercise the native hook order: provider routing, route affinity, key affinity,
// selection, then observation of the key that actually served the request.
func TestAdaptiveProviderRecoveryPreservesConfiguredKeySelection(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		sticky, zeroWeight, held bool
	}{
		{name: "session binding", sticky: true},
		{name: "configured weights", zeroWeight: true},
		{name: "held key check", zeroWeight: true, held: true},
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
			if tc.zeroWeight {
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
				r := c.routes[routeID{"p2", "m", key.ID}]
				r.observeWorkload(workload{RequestType: schemas.ChatCompletionRequest}, 10, *now)
			}
			// The working peer is measurably faster. A refused zero-weight key
			// no longer dilutes p1's score when its working key is what serves.
			serving := c.routes[routeID{"p1", "m", "b"}]
			serving.observeWorkload(workload{RequestType: schemas.ChatCompletionRequest}, 100, *now)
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
			if tc.sticky {
				if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m"), bifrost.RouteStateValue(p1), time.Hour); err != nil {
					t.Fatal(err)
				}
				if err := kv.SetWithTTL(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "p1", "m"), "b", time.Hour); err != nil {
					t.Fatal(err)
				}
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
			if !bound {
				key, err = c.SelectKey(ctx, keys, "p1", "m")
				if err != nil {
					t.Fatal(err)
				}
			}
			want := "b"
			if tc.held {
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

			pick := func(want schemas.ModelProvider) {
				t.Helper()
				req := routeRequest("")
				if err := c.Route(testContext(), req); err != nil {
					t.Fatal(err)
				}
				if got, _, _ := req.GetRequestFields(); got != want {
					t.Fatalf("selected provider %s, want %s", got, want)
				}
			}
			for range 10 {
				pick("p2")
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
			pick("p2")
			*now = now.Add(29 * time.Second)
			pick("p2")
			*now = now.Add(2 * time.Second)
			pick("p1")
		})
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

type affinityHookAccount struct {
	keys    []schemas.Key
	baseURL string
}

func (a *affinityHookAccount) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	return []schemas.ModelProvider{schemas.OpenAI}, nil
}
func (a *affinityHookAccount) GetKeysForProvider(context.Context, schemas.ModelProvider) ([]schemas.Key, error) {
	return a.keys, nil
}
func (a *affinityHookAccount) GetConfigForProvider(schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	return &schemas.ProviderConfig{
		NetworkConfig:            schemas.NetworkConfig{BaseURL: a.baseURL, DefaultRequestTimeoutInSeconds: 5, MaxRetries: 0, AllowPrivateNetwork: true},
		ConcurrencyAndBufferSize: schemas.ConcurrencyAndBufferSize{Concurrency: 1, BufferSize: 8},
	}, nil
}

type affinityStateHook struct {
	controller *Controller
	phase      string
}

func (p *affinityStateHook) GetName() string { return "affinity-" + p.phase }
func (p *affinityStateHook) Cleanup() error  { return nil }
func (p *affinityStateHook) PreRequestHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	switch p.phase {
	case "adaptive":
		return p.controller.Route(ctx, req)
	case "pre-request":
		req.ResponsesRequest.Params.PreviousResponseID = schemas.Ptr("stored-response")
	case "repair":
		req.ResponsesRequest.Params.PreviousResponseID = nil
	}
	return nil
}
func (p *affinityStateHook) PreLLMHook(_ *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if p.phase == "pre-llm" {
		copy := *req
		request := *req.ResponsesRequest
		params := *request.Params
		params.PreviousResponseID = schemas.Ptr("stored-response")
		request.Params = &params
		copy.ResponsesRequest = &request
		req = &copy
	}
	return req, nil, nil
}
func (p *affinityStateHook) PostLLMHook(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	return resp, err, nil
}

// Run the real core hook pipeline and provider worker. The held key remains in
// the account's eligible pool: health alone cannot make stored state portable.
func TestAdaptiveAffinityFollowsHookState(t *testing.T) {
	for _, phase := range []string{"pre-request", "pre-llm", "repair", "portable"} {
		for _, streaming := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%v", phase, streaming), func(t *testing.T) {
				var aHits, bHits atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.Header.Get("Authorization") {
					case "Bearer sk-a":
						aHits.Add(1)
					case "Bearer sk-b":
						bHits.Add(1)
					default:
						t.Errorf("unexpected synthetic credential")
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = w.Write([]byte("{\"error\":{\"message\":\"rate limited\",\"type\":\"rate_limit_error\"}}"))
				}))
				defer server.Close()
				account := &affinityHookAccount{baseURL: server.URL}
				for _, id := range []string{"a", "b"} {
					account.keys = append(account.keys, schemas.Key{ID: id, Name: id, Value: *schemas.NewSecretVar("sk-" + id), Models: schemas.WhiteList{"*"}, Weight: 1})
				}
				c, _ := testController()
				cfg := c.Config()
				cfg.DirectionSelectionEnabled = false
				if err := c.Apply(cfg); err != nil {
					t.Fatal(err)
				}
				for _, key := range account.keys {
					c.syncKey(schemas.OpenAI, key)
				}
				failed := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{Provider: schemas.OpenAI, Model: "m", KeyID: "a", KeyName: "a", Key: account.keys[0]})
				if failed == nil {
					t.Fatal("failed attempt was not observed")
				}
				failed.Observe(nil, responseError(401))
				failed.End()
				if c.holdLocked(routeID{schemas.OpenAI, "m", "a"}, c.now()) == nil {
					t.Fatal("refusal did not establish the fixture hold")
				}
				kv, err := kvstore.New(kvstore.Config{})
				if err != nil {
					t.Fatal(err)
				}
				defer kv.Close()
				ctx := testContext()
				defer ctx.Cancel()
				ctx.SetValue(schemas.BifrostContextKeySessionID, "hook-placement")
				binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, string(schemas.OpenAI), "m")
				if err := kv.SetWithTTL(binding, "a", time.Hour); err != nil {
					t.Fatal(err)
				}
				routing := &affinityStateHook{controller: c, phase: "adaptive"}
				mutating := &affinityStateHook{phase: phase}
				plugins := []schemas.LLMPlugin{routing, mutating}
				if phase == "repair" {
					plugins = []schemas.LLMPlugin{mutating, routing}
				}
				client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
					Account: account, InitialPoolSize: 2, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError),
					LLMPlugins: plugins, KeySelector: c.SelectKey, KVStore: kv,
					SessionAffinity: c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError))),
				})
				if err != nil {
					t.Fatal(err)
				}
				defer client.Shutdown()
				request := &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "m",
					Params: &schemas.ResponsesParameters{},
					Input:  []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}},
				}
				if phase == "repair" {
					request.Params.PreviousResponseID = schemas.Ptr("stored-response")
				}
				var upstreamErr *schemas.BifrostError
				if streaming {
					ch, err := client.ResponsesStreamRequest(ctx, request)
					upstreamErr = err
					if ch != nil {
						for chunk := range ch {
							if chunk.BifrostError != nil {
								upstreamErr = chunk.BifrostError
							}
						}
					}
				} else {
					_, upstreamErr = client.ResponsesRequest(ctx, request)
				}
				if upstreamErr == nil || upstreamErr.StatusCode == nil || *upstreamErr.StatusCode != http.StatusTooManyRequests {
					t.Fatalf("wanted the original provider refusal, got %+v", upstreamErr)
				}
				wantA, wantB := int32(1), int32(0)
				if phase == "portable" {
					wantA, wantB = 0, 1
				}
				if aHits.Load() != wantA || bHits.Load() != wantB {
					t.Fatalf("upstream A/B calls=%d/%d, want %d/%d", aHits.Load(), bHits.Load(), wantA, wantB)
				}
				if value, found := bifrost.SessionStateString(kv, binding); !found || value != "a" {
					t.Fatalf("failed request changed its known origin: %q, found=%v", value, found)
				}
			})
		}
	}
}
