package adaptive

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/grant"
	"github.com/maximhq/bifrost/framework/modelcatalog"
)

func providerController() (*Controller, *time.Time) {
	c, now := testController()
	c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1", "p2"} }, func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return testKeys, nil }, func(schemas.ModelProvider, schemas.Key, string) bool { return true })
	return c, now
}
func routeRequest(provider schemas.ModelProvider, fallbacks ...schemas.Fallback) *schemas.BifrostRequest {
	return &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Provider: provider, Model: "m", Fallbacks: fallbacks}}
}
func failProvider(c *Controller, provider schemas.ModelProvider) {
	for _, k := range testKeys {
		observe(c, provider, "m", k.ID, responseError(401))
	}
}

func TestAdaptiveProviderChoosesHealthyAndPreservesNamedTraffic(t *testing.T) {
	c, _ := providerController()
	failProvider(c, "p1")
	r := routeRequest("")
	c.Route(testContext(), r)
	p, _, _ := r.GetRequestFields()
	if p != "p2" {
		t.Fatalf("chose %s", p)
	}
	fallbacks := []schemas.Fallback{{Provider: "p3", Model: "other", KeyID: "explicit"}}
	r = routeRequest("p1", fallbacks...)
	c.Route(testContext(), r)
	p, _, f := r.GetRequestFields()
	if p != "p1" || !reflect.DeepEqual(f, fallbacks) {
		t.Fatal("changed explicitly named route with default settings")
	}
	ctx := testContext()
	ctx.SetValue(schemas.BifrostContextKeyRoutingAllowedProviders, []schemas.ModelProvider{"p1"})
	r = routeRequest("")
	c.Route(ctx, r)
	p, _, f = r.GetRequestFields()
	if p != "p1" || len(f) != 0 {
		t.Fatal("adaptive routing escaped governance allowlist")
	}
}

func TestAdaptiveProviderRedirectAndFallbackPin(t *testing.T) {
	c, _ := providerController()
	cfg := c.Config()
	cfg.RerouteFailedDirections = true
	cfg.RerouteTarget = "fallbacks"
	c.Apply(cfg)
	failProvider(c, "p1")
	continuation := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{
		Provider: "p1", Model: "m", Params: &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_stored")},
		Fallbacks: []schemas.Fallback{{Provider: "p2", Model: "other", KeyID: "a"}},
	}}
	c.Route(testContext(), continuation)
	if p, m, _ := continuation.GetRequestFields(); p != "p1" || m != "m" {
		t.Fatalf("adaptive redirect moved stored history to %s/%s", p, m)
	}
	r := routeRequest("p1", schemas.Fallback{Provider: "p2", Model: "other", KeyID: "a"})
	ctx := testContext()
	c.Route(ctx, r)
	p, m, f := r.GetRequestFields()
	if p != "p2" || m != "other" || len(f) != 1 || f[0].Provider != "p1" || ctx.Value(schemas.BifrostContextKeyRoutingPinnedAPIKeyID) != "a" {
		t.Fatalf("incorrect redirect: %s %s %+v", p, m, f)
	}
	ctx = testContext()
	ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "a")
	r = routeRequest("p1")
	c.Route(ctx, r)
	p, _, _ = r.GetRequestFields()
	if p != "p2" || ctx.Value(schemas.BifrostContextKeyAPIKeyID) != "a" {
		t.Fatal("caller pin did not follow the first provider")
	}
	meta, _ := ctx.Value(schemas.BifrostContextKeyLoadBalancerAttempt).(map[string]string)
	if meta[alb+"decision"] != "pinned_rerouted" || meta[alb+"rerouted"] != "true" || meta[alb+"requested_provider"] != "p1" {
		t.Fatalf("redirect was not recorded: %+v", meta)
	}
	ctx = testContext()
	ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, "a")
	r = routeRequest("p1")
	c.Route(ctx, r)
	p, _, f = r.GetRequestFields()
	if p != "p2" || len(f) != 1 || f[0].KeyID != "a" || ctx.Value(schemas.BifrostContextKeyRoutingPinnedAPIKeyID) != "" {
		t.Fatalf("rule pin did not stay with its provider: %v %v", p, f)
	}
	cfg.RerouteFailedDirections, cfg.AppendFallbacksToPinned = false, true
	c.Apply(cfg)
	pinned := schemas.Fallback{Provider: "p2", Model: "m", KeyID: "a"}
	unpinned := schemas.Fallback{Provider: "p2", Model: "m"}
	ctx = testContext()
	ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "a")
	r = routeRequest("p2", pinned, unpinned)
	c.Route(ctx, r)
	if _, _, chain := r.GetRequestFields(); !slices.Equal(chain, []schemas.Fallback{unpinned}) {
		t.Fatalf("explicit fallback lost its own key scope: %v", chain)
	}
	first := schemas.Fallback{Provider: "p2", Model: "m", KeyID: "a"}
	second := schemas.Fallback{Provider: "p2", Model: "m", KeyID: "b"}
	r = routeRequest("p1", first, second, first)
	c.Route(testContext(), r)
	if _, _, chain := r.GetRequestFields(); !slices.Equal(chain, []schemas.Fallback{first, second}) {
		t.Fatalf("generated provider duplicated a configured fallback: %v", chain)
	}
}

func accessForDirections(t *testing.T, permits ...schemas.ProviderPermit) *schemas.BifrostContext {
	t.Helper()
	ctx := testContext()
	permit := grant.NewPermit(grant.PermitVirtualKey, "vk", "test", true, false, permits, nil)
	g := grant.New()
	if !g.SetAccess(grant.NewAccess([]schemas.Permit{permit}, "", nil, "", nil)) || !ctx.SetGrant(g) {
		t.Fatal("could not install test grant")
	}
	return ctx
}

func TestAdaptiveRedirectUsesAllowedFallbackOnItsOwnModel(t *testing.T) {
	c, _ := providerController()
	cfg := c.Config()
	cfg.RerouteFailedDirections = true
	cfg.RerouteTarget = "fallbacks"
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	failProvider(c, "p1")
	ctx := accessForDirections(t,
		schemas.ProviderPermit{Provider: "p1", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
		schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"cheaper"}, KeyIDs: []string{"b"}},
		schemas.ProviderPermit{Provider: "p3", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
	)
	ctx.SetValue(schemas.BifrostContextKeyGovernanceRoutingAllowedProviders, []schemas.ModelProvider{"p1", "p3"})
	denied := schemas.Fallback{Provider: "p2", Model: "cheaper", KeyID: "a"}
	allowed := schemas.Fallback{Provider: "p2", Model: "cheaper", KeyID: "b"}
	req := routeRequest("p1", denied, allowed, schemas.Fallback{Provider: "p3", Model: "m"})
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	provider, model, chain := req.GetRequestFields()
	if provider != allowed.Provider || model != allowed.Model || ctx.Value(schemas.BifrostContextKeyRoutingPinnedAPIKeyID) != allowed.KeyID {
		t.Fatalf("did not choose authorized fallback on its own model: %s/%s %+v", provider, model, chain)
	}
}

func TestAdaptiveDirectionHealthOnlyUsesGrantedKeys(t *testing.T) {
	c, _ := providerController()
	cfg := c.Config()
	cfg.RerouteFailedDirections = true
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	ctx := accessForDirections(t,
		schemas.ProviderPermit{Provider: "p1", AllowedModels: []string{"m"}, KeyIDs: []string{"a"}},
		schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
	)
	observe(c, "p1", "m", "a", responseError(401))
	observe(c, "p1", "m", "b", nil)
	req := routeRequest("p1")
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	if provider, _, _ := req.GetRequestFields(); provider != "p2" {
		t.Fatalf("healthy outside-grant key masked the only allowed held key: got %s", provider)
	}
}

func TestAdaptiveRedirectKeepsFormerDirectionLast(t *testing.T) {
	c, _ := providerController()
	cfg := c.Config()
	cfg.RerouteFailedDirections = true
	cfg.RerouteTarget = "fallbacks"
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	failProvider(c, "p1")
	former := schemas.Fallback{Provider: "p1", Model: "m"}
	explicit := schemas.Fallback{Provider: "p1", Model: "other", KeyID: "a"}
	req := routeRequest("p1", former, schemas.Fallback{Provider: "p2", Model: "m"}, explicit, former)
	if err := c.Route(testContext(), req); err != nil {
		t.Fatal(err)
	}
	provider, _, chain := req.GetRequestFields()
	if provider != "p2" || !slices.Equal(chain, []schemas.Fallback{explicit, former}) {
		t.Fatalf("expected distinct explicit fallback then failed original: %s %+v", provider, chain)
	}
}

func TestAdaptiveGeneratedDirectionUsesCatalogModelForHealthAndDispatch(t *testing.T) {
	c, now := providerController()
	cfg := c.Config()
	cfg.AppendFallbacksToPinned = true
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	catalog := modelcatalog.NewTestCatalog(nil)
	catalog.UpsertLive(schemas.OpenAI, "a", false, []string{"gpt-4o"})
	catalog.UpsertLive(schemas.OpenRouter, "a", false, []string{"openai/gpt-4o"})
	c.SetCatalog(catalog.GetProvidersForModel,
		func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return testKeys, nil },
		func(provider schemas.ModelProvider, _ schemas.Key, model string) bool {
			return provider != schemas.OpenRouter || model == "openai/gpt-4o"
		},
	)
	c.SetModelRefiner(catalog.RefineModelForProvider)
	req := routeRequest(schemas.OpenAI)
	req.SetModel("gpt-4o")
	if err := c.Route(testContext(), req); err != nil {
		t.Fatal(err)
	}
	want := schemas.Fallback{Provider: schemas.OpenRouter, Model: "openai/gpt-4o", Inferred: true}
	if _, _, chain := req.GetRequestFields(); !slices.Equal(chain, []schemas.Fallback{want}) {
		t.Fatalf("expected dispatch to the refined model whose keys were checked: %+v", chain)
	}
	// A failure observed under the dispatched name removes that same direction.
	for _, key := range testKeys {
		observe(c, want.Provider, want.Model, key.ID, responseError(401))
	}
	req.SetFallbacks(nil)
	if err := c.Route(testContext(), req); err != nil {
		t.Fatal(err)
	}
	if _, _, chain := req.GetRequestFields(); len(chain) != 0 {
		t.Fatalf("fallback ignored health recorded for its dispatched model: %+v", chain)
	}
	*now = now.Add(time.Minute)
	ctx := testContext()
	req.SetProvider("")
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	provider, model, chain := req.GetRequestFields()
	if provider != want.Provider || model != want.Model || len(chain) != 1 || chain[0].Provider != schemas.OpenAI {
		t.Fatalf("recovery check did not dispatch on its observed model with healthy fallback: %s/%s %+v", provider, model, chain)
	}
	lease, ok := ctx.Value(probeContextKey{}).(probeReservation)
	if !ok || lease.Provider != provider || lease.Model != model {
		t.Fatalf("recovery admission doesn't describe dispatched route: %+v", lease)
	}
	key, err := c.SelectKey(ctx, testKeys, provider, model)
	if err != nil || key.ID != lease.KeyID {
		t.Fatalf("recovery key %s did not match %s: %v", key.ID, lease.KeyID, err)
	}
	observeWithContext(c, ctx, provider, model, key.ID, nil)
	for _, route := range c.Status() {
		if route.Provider == provider && route.Model == model && route.KeyID == key.ID && route.State == "held" {
			t.Fatalf("successful check could not settle the observed hold: %+v", route)
		}
	}
}

func TestAdaptiveDeniedNamedProviderDoesNotGainAnInferredFallback(t *testing.T) {
	c, _ := providerController()
	cfg := c.Config()
	cfg.AppendFallbacksToPinned = true
	cfg.RerouteFailedDirections = true
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	ctx := accessForDirections(t, schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}})
	req := routeRequest("p1")
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	provider, _, chain := req.GetRequestFields()
	if provider != "p1" || len(chain) != 0 {
		t.Fatalf("adaptive routing changed a governance refusal: %s %+v", provider, chain)
	}
}

func TestAdaptiveGeneratedDirectionUsesExactAccessOverCoarseAllowlist(t *testing.T) {
	c, _ := providerController()
	c.SetModelRefiner(func(provider schemas.ModelProvider, model string) (string, error) {
		if provider == "p2" {
			return "catalog/" + model, nil
		}
		return model, nil
	})
	ctx := accessForDirections(t, schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"catalog/m"}, KeyIDs: []string{"*"}})
	ctx.SetValue(schemas.BifrostContextKeyGovernanceRoutingAllowedProviders, []schemas.ModelProvider{})
	req := routeRequest("")
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	provider, model, chain := req.GetRequestFields()
	if provider != "p2" || model != "catalog/m" || len(chain) != 0 {
		t.Fatalf("expected only exact authorized route, got %s %s %+v", provider, model, chain)
	}
}

func TestAdaptiveRoutingDoesNotIgnoreAnIndependentProviderRestriction(t *testing.T) {
	t.Run("empty restriction", func(t *testing.T) {
		c, _ := providerController()
		ctx := accessForDirections(t, schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}})
		ctx.SetValue(schemas.BifrostContextKeyRoutingAllowedProviders, []schemas.ModelProvider{})
		req := routeRequest("")
		if err := c.Route(ctx, req); err != nil {
			t.Fatal(err)
		}
		if provider, _, _ := req.GetRequestFields(); provider != "" {
			t.Fatalf("adaptive routing escaped the empty provider allowlist: %q", provider)
		}
	})
	t.Run("redirect a named provider only to an independently allowed fallback", func(t *testing.T) {
		c, _ := providerController()
		cfg := c.Config()
		cfg.RerouteFailedDirections = true
		cfg.RerouteTarget = "fallbacks"
		if err := c.Apply(cfg); err != nil {
			t.Fatal(err)
		}
		failProvider(c, "p1")
		ctx := accessForDirections(t,
			schemas.ProviderPermit{Provider: "p1", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
			schemas.ProviderPermit{Provider: "p2", AllowedModels: []string{"cheaper"}, KeyIDs: []string{"*"}},
			schemas.ProviderPermit{Provider: "p3", AllowedModels: []string{"m"}, KeyIDs: []string{"*"}},
		)
		ctx.SetValue(schemas.BifrostContextKeyRoutingAllowedProviders, []schemas.ModelProvider{"p3"})
		outsideRestriction := schemas.Fallback{Provider: "p2", Model: "cheaper"}
		req := routeRequest("p1", outsideRestriction, schemas.Fallback{Provider: "p3", Model: "m"})
		if err := c.Route(ctx, req); err != nil {
			t.Fatal(err)
		}
		if provider, model, chain := req.GetRequestFields(); provider != "p3" || model != "m" ||
			len(chain) != 2 || chain[0] != outsideRestriction || chain[1].Provider != "p1" {
			t.Fatalf("redirect crossed provider restriction or changed explicit fallbacks: %s/%s %+v", provider, model, chain)
		}
	})
}

func TestAdaptiveProviderDueCheckIsReservedAcrossRequests(t *testing.T) {
	c, now := providerController()
	failProvider(c, "p1")
	*now = now.Add(time.Minute)
	ctx := testContext()
	r := routeRequest("")
	c.Route(ctx, r)
	p, _, f := r.GetRequestFields()
	if p != "p1" || len(f) != 1 || f[0].Provider != "p2" {
		t.Fatalf("due route not checked with healthy fallback: %s %+v", p, f)
	}
	// p1 has two held keys, so it gets at most one request per due key.
	for i := 0; i < 2; i++ {
		r = routeRequest("")
		c.Route(testContext(), r)
	}
	p, _, _ = r.GetRequestFields()
	if p != "p2" {
		t.Fatal("held provider receives a burst of rechecks")
	}
	k, err := c.SelectKey(ctx, testKeys, "p1", "m")
	if err != nil || k.ID == "" {
		t.Fatalf("reserved key not selected: %v", err)
	}
}

func TestAdaptiveProviderRecoversFromTransientFailureOnRealTraffic(t *testing.T) {
	c, now := providerController()
	for _, key := range testKeys {
		for i := 0; i < 3; i++ {
			observe(c, "p1", "m", key.ID, responseError(503))
		}
		observe(c, "p2", "m", key.ID, nil)
	}
	r := routeRequest("")
	c.Route(testContext(), r)
	if p, _, _ := r.GetRequestFields(); p != "p2" {
		t.Fatalf("failed provider received ordinary traffic: %s", p)
	}
	*now = now.Add(31 * time.Second)
	// Every formerly failed key gets one real attempt even though the healthy
	// provider keeps succeeding. Its success updates the score used next time.
	for range testKeys {
		ctx := testContext()
		r = routeRequest("")
		c.Route(ctx, r)
		p, _, fallbacks := r.GetRequestFields()
		if p != "p1" {
			t.Fatalf("recovered provider starved behind p2: %s", p)
		}
		if len(fallbacks) == 0 || fallbacks[0].Provider != "p2" {
			t.Fatal("recheck lost healthy fallback")
		}
		key, err := c.SelectKey(ctx, testKeys, p, "m")
		if err != nil {
			t.Fatal(err)
		}
		observeWithContext(c, ctx, p, "m", key.ID, nil)
	}
	for _, r := range c.Status() {
		if r.Provider == "p1" && (r.Samples != 4 || r.ErrorRate >= 1 || r.State != "recovering") {
			t.Fatalf("successful recovery not observed: %+v", r)
		}
	}
}

func TestAdaptiveProviderRecoveryPreservesNativeRouting(t *testing.T) {
	for _, provider := range []schemas.ModelProvider{"", "p1"} {
		name := "bare model"
		if provider != "" {
			name = "named provider"
		}
		t.Run(name, func(t *testing.T) {
			c, now := providerController()
			keys := testKeys[:1]
			c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1", "p2"} }, func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return keys, nil }, func(schemas.ModelProvider, schemas.Key, string) bool { return true })
			cfg := c.Config()
			cfg.RerouteFailedDirections = true
			c.Apply(cfg)
			for range 3 {
				observe(c, "p1", "m", keys[0].ID, responseError(503))
			}
			*now = now.Add(31 * time.Second)

			ctx := testContext()
			probe := routeRequest(provider)
			if err := c.Route(ctx, probe); err != nil {
				t.Fatal(err)
			}
			p, model, fallbacks := probe.GetRequestFields()
			if p != "p1" {
				t.Fatalf("recovering provider was skipped: %s", p)
			}
			if provider == "" && (len(fallbacks) != 1 || fallbacks[0].Provider != "p2") {
				t.Fatalf("due check lost its healthy fallback: %+v", fallbacks)
			}
			if provider != "" && len(fallbacks) != 0 {
				t.Fatalf("recovering named provider added unrequested fallbacks: %+v", fallbacks)
			}
			key, err := c.SelectKey(ctx, keys, p, model)
			if err != nil {
				t.Fatal(err)
			}
			attempt := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: p, Model: model, KeyID: key.ID, KeyName: key.Name})
			if attempt == nil {
				t.Fatal("recovery attempt was not observed")
			}
			defer attempt.End()

			other := routeRequest(provider)
			otherCtx := testContext()
			if err := c.Route(otherCtx, other); err != nil {
				t.Fatal(err)
			}
			p, _, fallbacks = other.GetRequestFields()
			if otherCtx.Value(probeContextKey{}) != nil {
				t.Fatal("parallel request took a second recovery lease")
			}
			if provider == "" && (len(fallbacks) != 1 || fallbacks[0].Provider == p) {
				t.Fatalf("ordinary traffic lost a usable provider: %s %+v", p, fallbacks)
			}
			if provider != "" && (p != "p1" || len(fallbacks) != 0) {
				t.Fatalf("recovering named provider was redirected or given unrequested fallbacks: %s %+v", p, fallbacks)
			}

			attempt.Observe(&schemas.BifrostResponse{}, nil)
			attempt.End()
			for _, status := range c.Status() {
				if status.Provider == "p1" && (status.State != "recovering" || status.Score <= 0) {
					t.Fatalf("successful check did not restore a normal traffic score: %+v", status)
				}
			}
			recoveryCtx := testContext()
			recovered := routeRequest(provider)
			if err := c.Route(recoveryCtx, recovered); err != nil {
				t.Fatal(err)
			}
			if recoveryCtx.Value(probeContextKey{}) != nil {
				t.Fatal("successful recovery was replaced with another checking request")
			}
			p, _, fallbacks = recovered.GetRequestFields()
			if p != "p1" && (len(fallbacks) != 1 || fallbacks[0].Provider != "p1") {
				t.Fatalf("successful check did not return the provider to ordinary traffic: %s %+v", p, fallbacks)
			}
		})
	}
}

func TestAdaptiveProviderUnavailablePoolStillSendsNativeAttempt(t *testing.T) {
	for _, status := range []int{401, 503} {
		for _, provider := range []schemas.ModelProvider{"", "p1"} {
			name := "bare model"
			if provider != "" {
				name = "named provider"
			}
			if status == 401 {
				name += "/held"
			} else {
				name += "/failed"
			}
			t.Run(name, func(t *testing.T) {
				c, now := providerController()
				keys := testKeys[:1]
				c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1"} }, func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return keys, nil }, func(schemas.ModelProvider, schemas.Key, string) bool { return true })
				cfg := c.Config()
				cfg.RerouteFailedDirections = true
				c.Apply(cfg)
				for range 3 {
					observe(c, "p1", "m", keys[0].ID, responseError(status))
				}
				*now = now.Add(time.Minute)
				probe := routeRequest(provider)
				if err := c.Route(testContext(), probe); err != nil {
					t.Fatal(err)
				}
				// Even while the only direction's check is reserved, the native
				// fail-open path must still send an attempt instead of refusing it.
				ctx := testContext()
				r := routeRequest(provider)
				if err := c.Route(ctx, r); err != nil {
					t.Fatal(err)
				}
				p, model, _ := r.GetRequestFields()
				if p != "p1" {
					t.Fatalf("all-unavailable pool lost its provider: %s", p)
				}
				key, err := c.SelectKey(ctx, keys, p, model)
				if err != nil || key.ID != keys[0].ID {
					t.Fatalf("all-unavailable pool refused native key selection: %s %v", key.ID, err)
				}
				attempt := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: p, Model: model, KeyID: key.ID, KeyName: key.Name})
				if attempt == nil {
					t.Fatal("native fail-open attempt was not observed")
				}
				attempt.Observe(nil, responseError(status))
				attempt.End()
			})
		}
	}
}

func TestAdaptivePruningFollowsNativeNamedProviderSettings(t *testing.T) {
	for _, test := range []struct {
		name                                  string
		append, redirect, failPrimary, pruned bool
		due                                   bool
	}{
		{"only prune keeps named fallback", false, false, false, false, false},
		{"no redirect keeps named fallback", false, true, false, false, false},
		{"append allows prune", true, false, false, true, false},
		{"actual redirect allows prune", false, true, true, true, false},
		{"due check keeps named fallback", false, true, true, false, true},
		{"due check with append allows prune", true, true, true, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, now := providerController()
			cfg := c.Config()
			cfg.PruneFailedFallbacks = true
			cfg.AppendFallbacksToPinned = test.append
			cfg.RerouteFailedDirections = test.redirect
			c.Apply(cfg)
			failProvider(c, "failed")
			if test.failPrimary {
				failProvider(c, "p1")
			}
			if test.due {
				*now = now.Add(time.Minute)
			}
			r := routeRequest("p1", schemas.Fallback{Provider: "failed", Model: "m"})
			c.Route(testContext(), r)
			provider, _, fallbacks := r.GetRequestFields()
			hasFailed := false
			hasHealthy := false
			for _, fb := range fallbacks {
				if fb.Provider == "failed" {
					hasFailed = true
				}
				if fb.Provider == "p2" {
					hasHealthy = true
				}
			}
			if hasFailed == test.pruned {
				t.Fatalf("fallback pruning contradicted named-provider policy: %+v", fallbacks)
			}
			if test.due && (provider != "p1" || !hasHealthy) {
				t.Fatalf("named provider check lost its healthy alternative: %s %+v", provider, fallbacks)
			}
		})
	}
}

func BenchmarkAdaptiveProviderRouting(b *testing.B) {
	c, _ := providerController()
	ctx := testContext()
	b.Run("named_default", func(b *testing.B) {
		r := routeRequest("p1")
		b.ReportAllocs()
		for b.Loop() {
			c.Route(ctx, r)
		}
	})
	b.Run("unnamed_two_providers", func(b *testing.B) {
		for _, provider := range []schemas.ModelProvider{"p1", "p2"} {
			for _, key := range testKeys {
				observe(c, provider, "m", key.ID, nil)
			}
		}
		r := routeRequest("")
		b.ReportAllocs()
		for b.Loop() {
			r.SetProvider("")
			r.SetFallbacks(nil)
			ctx.ClearValue(schemas.BifrostContextKeyRoutingEngineLogs)
			ctx.ClearValue(schemas.BifrostContextKeyRoutingEnginesUsed)
			c.Route(ctx, r)
		}
	})
	b.Run("unconfigured", func(b *testing.B) {
		c.enabled.Store(false)
		r := routeRequest("")
		b.ReportAllocs()
		for b.Loop() {
			c.Route(ctx, r)
		}
	})
}

func TestAdaptiveKeylessProviderUsesObservedHealth(t *testing.T) {
	c, _ := providerController()
	c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1", "p2"} }, func(_ context.Context, p schemas.ModelProvider) ([]schemas.Key, error) {
		return testKeys, nil
	}, func(schemas.ModelProvider, schemas.Key, string) bool { return true }, func(p schemas.ModelProvider) bool { return p == "p1" })
	for i := 0; i < 3; i++ {
		a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{Provider: "p1", Model: "m"})
		if a == nil {
			t.Fatal("keyless provider was not observed")
		}
		a.Observe(nil, responseError(503))
		a.End()
	}
	r := routeRequest("")
	c.Route(testContext(), r)
	if p, _, _ := r.GetRequestFields(); p != "p2" {
		t.Fatalf("failing keyless provider ignored observed health: %s", p)
	}
}

func TestAdaptiveUnknownHealthPreservesExplicitDirections(t *testing.T) {
	for _, provider := range []schemas.ModelProvider{"", "p1"} {
		t.Run(string(provider), func(t *testing.T) {
			c, _ := providerController()
			cfg := c.Config()
			cfg.PruneFailedFallbacks = true
			cfg.AppendFallbacksToPinned = true
			cfg.RerouteFailedDirections = true
			if err := c.Apply(cfg); err != nil {
				t.Fatal(err)
			}
			failProvider(c, "failed")
			c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1", "p2"} }, func(_ context.Context, p schemas.ModelProvider) ([]schemas.Key, error) {
				switch p {
				case "p1", "unknown":
					return nil, errors.New("catalog unavailable")
				case "empty":
					return nil, nil
				default:
					return testKeys, nil
				}
			}, func(schemas.ModelProvider, schemas.Key, string) bool { return true })
			unknown := schemas.Fallback{Provider: "unknown", Model: "other", KeyID: "explicit"}
			req := routeRequest(provider, unknown, schemas.Fallback{Provider: "failed", Model: "m"}, schemas.Fallback{Provider: "empty", Model: "m"})
			if err := c.Route(testContext(), req); err != nil {
				t.Fatal(err)
			}
			selected, _, fallbacks := req.GetRequestFields()
			if provider == "p1" && selected != provider {
				t.Fatalf("catalog error redirected a named provider: %s", selected)
			}
			if !slices.Contains(fallbacks, unknown) {
				t.Fatalf("catalog error removed the explicit fallback or its key/model: %+v", fallbacks)
			}
			if slices.ContainsFunc(fallbacks, func(fb schemas.Fallback) bool { return fb.Provider == "failed" || fb.Provider == "empty" }) {
				t.Fatalf("known unavailable fallback was retained: %+v", fallbacks)
			}
		})
	}
}

func TestAdaptiveLeavesLargePayloadExtensionToNativeSelection(t *testing.T) {
	largeText := strings.Repeat("x", int(schemas.DefaultLargePayloadRequestThresholdBytes)+1)
	for _, test := range []struct {
		name                     string
		extension, reader, large bool
		stream, metadata         bool
	}{
		{name: "extension", extension: true, reader: true},
		{name: "extension without reader", extension: true},
		{name: "native large parsed request", large: true},
		{name: "native streaming response", stream: true},
		{name: "metadata without extension mode", metadata: true},
		{name: "reader without extension mode", reader: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := providerController()
			cfg := c.Config()
			cfg.RerouteFailedDirections = true
			if err := c.Apply(cfg); err != nil {
				t.Fatal(err)
			}
			failProvider(c, "p1")
			observe(c, "key-pool", "m", "a", responseError(401))
			ctx, req := testContext(), routeRequest("p1")
			if test.extension {
				ctx.SetValue(schemas.BifrostContextKeyLargePayloadMode, true)
			}
			reader := strings.NewReader("unparsed body")
			if test.reader {
				ctx.SetValue(schemas.BifrostContextKeyLargePayloadReader, reader)
			}
			if test.metadata {
				ctx.SetValue(schemas.BifrostContextKeyLargePayloadMetadata, &schemas.LargePayloadMetadata{Model: "m"})
			}
			if test.large {
				req.ChatRequest.Input = []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: &largeText}}}
			}
			if test.stream {
				req.RequestType = schemas.ChatCompletionStreamRequest
			}
			before := c.Status()
			if err := c.Route(ctx, req); err != nil {
				t.Fatal(err)
			}
			provider, _, _ := req.GetRequestFields()
			wantProvider, wantKey := schemas.ModelProvider("p2"), "b"
			if test.extension {
				wantProvider, wantKey = "p1", "a"
			}
			if provider != wantProvider {
				t.Errorf("provider=%s, want %s", provider, wantProvider)
			}
			// Native configured weights deterministically choose a. Adaptive
			// selection must instead skip its hold and choose healthy b.
			keys := []schemas.Key{{ID: "a", Name: "A", Weight: 1}, {ID: "b", Name: "B", Weight: 0}}
			key, err := c.SelectKey(ctx, keys, "key-pool", "m")
			if err != nil || key.ID != wantKey {
				t.Errorf("key=%s, want %s: %v", key.ID, wantKey, err)
			}
			attempt := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "key-pool", Model: "m", KeyID: "b", KeyName: "B"})
			if test.extension && attempt != nil {
				t.Error("extension attempt entered adaptive admission/observation")
			} else if !test.extension && attempt == nil {
				t.Error("native attempt lost adaptive observation")
			}
			if attempt != nil {
				attempt.Observe(&schemas.BifrostResponse{}, nil)
				attempt.End()
			}
			if ctx.Value(probeContextKey{}) != nil || reader.Len() != len("unparsed body") {
				t.Error("request unexpectedly reserved a check or consumed the body")
			}
			if test.extension && !reflect.DeepEqual(before, c.Status()) {
				t.Error("extension request changed adaptive state")
			}
		})
	}
}

// Ranking must let a provider earn traffic back from live outcomes even when
// its healthy alternative never fails.
func TestAdaptiveProviderRecoveryContinuesUntilHealthy(t *testing.T) {
	for _, tc := range []struct {
		name             string
		status, failures int
	}{
		{"hold", 401, 1}, {"transient", 503, 3}, {"degraded", 500, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, now := providerController()
			for _, key := range testKeys {
				for range tc.failures {
					observe(c, "p1", "m", key.ID, responseError(tc.status))
				}
				observe(c, "p2", "m", key.ID, nil)
			}
			for range 40 {
				*now = now.Add(time.Minute)
				ctx := testContext()
				req := routeRequest("")
				if err := c.Route(ctx, req); err != nil {
					t.Fatal(err)
				}
				provider, _, _ := req.GetRequestFields()
				key, err := c.SelectKey(ctx, testKeys, provider, "m")
				if err != nil {
					t.Fatal(err)
				}
				observeWithContext(c, ctx, provider, "m", key.ID, nil)
			}
			for _, row := range c.Status() {
				if row.Provider == "p1" && row.State != "healthy" {
					t.Fatalf("provider never earned traffic back: %+v", row)
				}
			}
		})
	}
}

func TestAdaptiveRecoveryObservationUsesOneLiveLease(t *testing.T) {
	c, now := providerController()
	keys := testKeys[:1]
	c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1", "p2"} },
		func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return keys, nil },
		func(schemas.ModelProvider, schemas.Key, string) bool { return true })
	observe(c, "p1", "m", "a", responseError(503))
	observe(c, "p2", "m", "a", nil)
	*now = now.Add(31 * time.Second)
	check := testContext()
	requireRecoveryCheck(t, c, check, true)
	for range 10 {
		requireRecoveryCheck(t, c, testContext(), false)
	}
	key, err := c.SelectKey(check, keys, "p1", "m")
	if err != nil {
		t.Fatal(err)
	}
	observeWithContext(c, check, "p1", "m", key.ID, nil)
	requireRecoveryCheck(t, c, testContext(), false)
	*now = now.Add(29 * time.Second)
	requireRecoveryCheck(t, c, testContext(), false)
	*now = now.Add(2 * time.Second)
	requireRecoveryCheck(t, c, testContext(), true)
}

func TestAdaptiveIgnoredAttemptsDoNotPostponeRecovery(t *testing.T) {
	for _, ignored := range []string{"caller cancellation", "caller fault", "no observation"} {
		t.Run(ignored, func(t *testing.T) {
			c, now := providerController()
			observe(c, "p1", "m", "a", responseError(429))
			observe(c, "p2", "m", "a", nil)
			before := *c.routes[routeID{"p1", "m", "a"}]
			for range 3 {
				*now = now.Add(20 * time.Second)
				parent, cancel := context.WithCancel(context.Background())
				ctx := schemas.NewBifrostContext(parent, schemas.NoDeadline)
				a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p1", Model: "m", KeyID: "a", KeyName: "A"})
				if a == nil {
					cancel()
					t.Fatal("attempt was not tracked")
				}
				switch ignored {
				case "caller cancellation":
					a.Observe(nil, responseError(429))
					cancel()
				case "caller fault":
					a.Observe(nil, responseError(400))
				}
				a.End()
				cancel()
			}
			after := c.routes[before.routeID]
			if after.Samples != before.Samples || after.ErrorRate != before.ErrorRate || !after.LastSeen.Equal(*now) {
				t.Fatalf("ignored traffic must update activity without changing health: %+v", after)
			}
			ctx := testContext()
			req := routeRequest("")
			if err := c.Route(ctx, req); err != nil {
				t.Fatal(err)
			}
			provider, _, fallbacks := req.GetRequestFields()
			if provider != "p1" || len(fallbacks) != 1 || fallbacks[0].Provider != "p2" {
				t.Fatalf("activity postponed a stale observation's recheck: %s %+v", provider, fallbacks)
			}
			key, err := c.SelectKey(ctx, testKeys, provider, "m")
			if err != nil || key.ID != "a" {
				t.Fatalf("recheck did not select the stale key: %s %v", key.ID, err)
			}
			requireRecoveryCheck(t, c, testContext(), false)
			observeWithContext(c, ctx, "p1", "m", key.ID, nil)
			*now = now.Add(20 * time.Second)
			requireRecoveryCheck(t, c, testContext(), false)
		})
	}
}

func staticProviderRecovery(t *testing.T) (*Controller, *time.Time, []schemas.Key) {
	t.Helper()
	c, now := providerController()
	cfg := c.Config()
	cfg.RouteSelectionEnabled = false
	if err := c.Apply(cfg); err != nil {
		t.Fatal(err)
	}
	keys := []schemas.Key{{ID: "a", Name: "A", Weight: 0}, {ID: "b", Name: "B", Weight: 1}}
	c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1", "p2"} },
		func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return keys, nil },
		func(schemas.ModelProvider, schemas.Key, string) bool { return true })
	for _, key := range keys {
		for range 3 {
			observe(c, "p1", "m", key.ID, responseError(503))
		}
		observe(c, "p2", "m", key.ID, nil)
	}
	*now = now.Add(31 * time.Second)
	return c, now, keys
}

// A provider can receive ordinary traffic while its priority check is leased.
func requireRecoveryCheck(t *testing.T, c *Controller, ctx *schemas.BifrostContext, want bool) {
	t.Helper()
	req := routeRequest("")
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	p, model, fallbacks := req.GetRequestFields()
	lease, checking := ctx.Value(probeContextKey{}).(probeReservation)
	if checking != want || checking && (p != "p1" || lease.Provider != p || lease.Model != model) {
		t.Fatalf("selected %s/%s with lease %+v, want p1 check=%t", p, model, lease, want)
	}
	if p != "p2" && (len(fallbacks) != 1 || fallbacks[0].Provider != "p2") {
		t.Fatalf("healthy alternative lost: %s %+v", p, fallbacks)
	}
}

func beginStaticRecoveryAttempt(t *testing.T, c *Controller, ctx *schemas.BifrostContext, keys []schemas.Key) schemas.ProviderAttempt {
	t.Helper()
	key, err := c.SelectKey(ctx, keys, "p1", "m")
	if err != nil || key.ID != "b" {
		t.Fatalf("provider recovery changed configured key selection: key=%s error=%v", key.ID, err)
	}
	a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p1", Model: "m", KeyID: key.ID, KeyName: key.Name})
	if a == nil {
		t.Fatal("selected key lost its real attempt observer")
	}
	return a
}

func TestAdaptiveProviderRecoveryPreservesStaticKeyAndAdmission(t *testing.T) {
	t.Run("zero weight and last resort", func(t *testing.T) {
		c, _, keys := staticProviderRecovery(t)
		observe(c, "p1", "m", "a", nil)
		observe(c, "p1", "m", "b", responseError(503))
		// Static selection still sends requests to b during its cooldown.
		// A success on a zero-weight sibling cannot mask that failure.
		ctx := testContext()
		if d := c.direction(ctx, nil, "p1", "m", ""); d.score != 0 || d.lastResort == 0 {
			t.Fatalf("zero-weight key changed ordinary availability: %+v", d)
		}
		if k, err := c.SelectKey(ctx, keys, "p1", "m"); err != nil || k.ID != "b" {
			t.Fatalf("configured key lost: %s %v", k.ID, err)
		}
		// Once b is held, the only unheld key can serve again.
		observe(c, "p1", "m", "b", responseError(401))
		if d := c.direction(ctx, nil, "p1", "m", ""); d.score == 0 {
			t.Fatal("provider lost its only available key")
		}
		if k, err := c.SelectKey(ctx, keys, "p1", "m"); err != nil || k.ID != "a" {
			t.Fatalf("only unheld key lost: %s %v", k.ID, err)
		}
	})

	c, now, keys := staticProviderRecovery(t)
	ctx := testContext()
	requireRecoveryCheck(t, c, ctx, true)
	a := beginStaticRecoveryAttempt(t, c, ctx, keys)
	defer a.End()

	// Both keys failed, but concurrent requests share one provider check.
	results := make(chan error, 8)
	for range cap(results) {
		go func() {
			ctx := testContext()
			req := routeRequest("")
			err := c.Route(ctx, req)
			if lease := ctx.Value(probeContextKey{}); err == nil && lease != nil {
				err = fmt.Errorf("active provider check admitted another check: %+v", lease)
			}
			results <- err
		}()
	}
	for range cap(results) {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}

	a.Observe(&schemas.BifrostResponse{}, nil)
	a.End()
	status := make(map[string]RouteStatus)
	for _, row := range c.Status() {
		if row.Provider == "p1" && row.Model == "m" {
			status[row.KeyID] = row
		}
	}
	if got := status["a"]; got.Samples != 3 || got.ErrorRate != 1 || got.State != "recovering" {
		t.Fatalf("unattempted key received recovery: %+v", got)
	}
	if got := status["b"]; got.Samples != 4 || got.ErrorRate >= 1 || got.State != "recovering" || got.Inflight != 0 {
		t.Fatalf("actual static key did not receive its successful observation: %+v", got)
	}
	requireRecoveryCheck(t, c, testContext(), false)
	*now = now.Add(29 * time.Second)
	requireRecoveryCheck(t, c, testContext(), false)
	*now = now.Add(2 * time.Second)
	requireRecoveryCheck(t, c, testContext(), true)
}

func TestAdaptiveProviderRecoveryStaleCompletionKeepsNewAdmission(t *testing.T) {
	c, now, keys := staticProviderRecovery(t)
	oldCtx := testContext()
	requireRecoveryCheck(t, c, oldCtx, true)
	old := beginStaticRecoveryAttempt(t, c, oldCtx, keys)
	defer old.End()

	*now = now.Add(5*time.Minute + time.Second)
	currentCtx := testContext()
	requireRecoveryCheck(t, c, currentCtx, true)
	current := beginStaticRecoveryAttempt(t, c, currentCtx, keys)
	defer current.End()
	old.Observe(&schemas.BifrostResponse{}, nil)
	old.End()

	// A stale completion must not turn the new five-minute admission into
	// a thirty-second cooldown while the replacement call is still running.
	*now = now.Add(31 * time.Second)
	requireRecoveryCheck(t, c, testContext(), false)
	current.End()
	*now = now.Add(31 * time.Second)
	requireRecoveryCheck(t, c, testContext(), true)
}

func TestAdaptiveProviderRecoveryAbandonedAttemptReleasesAdmission(t *testing.T) {
	for _, name := range []string{"cancelled", "no response", "empty model", "fallback provider", "different model"} {
		t.Run(name, func(t *testing.T) {
			c, now, keys := staticProviderRecovery(t)
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := schemas.NewBifrostContext(parent, schemas.NoDeadline)
			requireRecoveryCheck(t, c, ctx, true)
			info := schemas.ProviderAttemptInfo{Provider: "p1", Model: "m", KeyID: "b", KeyName: "B"}
			switch name {
			case "empty model":
				info.Model = ""
			case "fallback provider":
				info.Provider = "p2"
			case "different model":
				info.Model = "other"
			}
			a := c.BeginProviderAttempt(ctx, info)
			if name == "empty model" {
				if a != nil {
					t.Fatal("invalid route unexpectedly began an observation")
				}
			} else {
				if a == nil {
					t.Fatal("actual route lost its attempt observer")
				}
				defer a.End()
				switch name {
				case "cancelled":
					a.Observe(&schemas.BifrostResponse{}, nil)
					cancel()
					a.End()
				case "no response":
					a.End()
				}
			}
			requireRecoveryCheck(t, c, testContext(), false)
			*now = now.Add(31 * time.Second)
			// A fallback on another provider/model may still be running.
			// It must release the original admission at dispatch, not at End.
			requireRecoveryCheck(t, c, testContext(), true)
			observed := 0
			for _, row := range c.Status() {
				if row.Provider != "p1" || row.Model != "m" {
					continue
				}
				observed++
				if row.Samples != 3 || row.ErrorRate != 1 || row.State != "recovering" || row.Inflight != 0 {
					t.Fatalf("abandoned or different attempt changed original key health: %+v", row)
				}
			}
			if observed != len(keys) {
				t.Fatalf("lost original key observations: got %d, want %d", observed, len(keys))
			}
		})
	}
}

func TestAdaptiveProviderRecoveryCapacityPreservesLiveChecks(t *testing.T) {
	c, now := testController()
	reserve := func(model string) (probeReservation, bool) {
		ctx := testContext()
		c.mu.Lock()
		defer c.mu.Unlock()
		ok := c.reserveProviderCheckLocked(ctx, routeID{Provider: "p1", Model: model}, *now)
		lease, _ := ctx.Value(probeContextKey{}).(probeReservation)
		return lease, ok
	}
	leases := make([]probeReservation, maxRoutes)
	for i := range leases {
		var ok bool
		leases[i], ok = reserve(fmt.Sprint(i))
		if !ok {
			t.Fatalf("admission refused before its capacity at %d", i)
		}
	}
	if _, ok := reserve("overflow"); ok || len(c.providerChecks) > maxRoutes {
		t.Fatal("provider admission exceeded its memory bound")
	}
	if err := c.maintain(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, lease := range leases {
		if !c.reservationCurrentLocked(lease, *now) {
			t.Fatalf("capacity pressure or maintenance evicted a live check for %s", lease.Model)
		}
	}
	*now = now.Add(5*time.Minute + time.Second)
	current, ok := reserve("overflow")
	if !ok {
		t.Fatal("expired admissions prevented a new real check")
	}
	if err := c.maintain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(c.providerChecks) != 1 || !c.reservationCurrentLocked(current, *now) {
		t.Fatal("maintenance did not discard expired checks while retaining the live one")
	}
	*now = now.Add(5*time.Minute + time.Second)
	if err := c.maintain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(c.providerChecks) != 0 {
		t.Fatal("expired provider admissions were retained without further traffic")
	}
}

func TestAdaptivePinnedRequestChecksOnlyItsKey(t *testing.T) {
	for field, pin := range map[schemas.BifrostContextKey]string{
		schemas.BifrostContextKeyAPIKeyID:              "a",
		schemas.BifrostContextKeyAPIKeyName:            "A",
		schemas.BifrostContextKeyRoutingPinnedAPIKeyID: "a",
	} {
		c, now := providerController()
		cfg := c.Config()
		cfg.RerouteFailedDirections = true
		c.Apply(cfg)
		observe(c, "p1", "m", "b", responseError(429))
		*now = now.Add(time.Minute)
		observe(c, "p1", "m", "a", responseError(429))
		ctx := testContext()
		ctx.SetValue(field, pin)
		req := routeRequest("p1")
		c.Route(ctx, req)
		if p, _, _ := req.GetRequestFields(); p != "p2" || ctx.Value(probeContextKey{}) != nil {
			t.Fatalf("%s diverted to an unreachable check on %s", field, p)
		}
		*now = now.Add(time.Minute)
		ctx = testContext()
		ctx.SetValue(field, pin)
		req = routeRequest("p1")
		c.Route(ctx, req)
		if lease, ok := ctx.Value(probeContextKey{}).(probeReservation); !ok || lease.KeyID != "a" {
			t.Fatalf("%s lost its own check: %+v", field, lease)
		}
	}
}
