package adaptive

import (
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestAdaptiveAllHeldRateLimitsDistributeNativeAttempts(t *testing.T) {
	c, now := testController()
	keys := []schemas.Key{{ID: "a", Weight: 1}, {ID: "b", Weight: 1}, {ID: "revoked", Weight: 1}}
	for _, k := range keys[:2] {
		observe(c, "p", "m", k.ID, nil)
		observe(c, "p", "m", k.ID, responseError(429))
	}
	observe(c, "p", "m", "revoked", responseError(401))
	counts := map[string]int{}
	probes := map[string]int{}
	holds := map[string]string{}
	for _, k := range keys {
		holds[k.ID] = c.holdLocked(routeID{"p", "m", k.ID}, *now).ID
	}
	var pending []schemas.ProviderAttempt
	for i := range 200 {
		c.draw = func() float64 { return (float64(i) + 0.5) / 200 }
		ctx := testContext()
		key, err := c.SelectKey(ctx, keys, "p", "m")
		if err != nil {
			t.Fatal(err)
		}
		counts[key.ID]++
		if _, ok := ctx.Value(probeContextKey{}).(probeReservation); ok {
			probes[key.ID]++
		}
		a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p", Model: "m", Key: key, KeyID: key.ID})
		if a == nil {
			t.Fatal("native fail-open lost actual attempt")
		}
		pending = append(pending, a)
	}
	defer func() {
		for _, a := range pending {
			a.End()
		}
	}()
	if counts["a"] < 40 || counts["b"] < 40 || counts["revoked"] != 0 {
		t.Fatalf("all-held dispatch suppressed useful alternatives or preferred known refusal: %v", counts)
	}
	for _, k := range keys {
		if probes[k.ID] > 1 || c.holdLocked(routeID{"p", "m", k.ID}, *now).ID != holds[k.ID] {
			t.Fatalf("ordinary traffic rewrote the hold or multiplied priority checks: %v", probes)
		}
	}
	t.Logf("200 native attempts, no waits or gateway refusals: %v, priority checks: %v", counts, probes)
}

func TestAdaptiveRecoveryDoesNotLoseShareAtFifthSuccess(t *testing.T) {
	c, now := testController()
	for range 3 {
		observe(c, "p", "m", "a", responseError(503))
	}
	*now = now.Add(recoveryInterval + time.Second)
	id := routeID{"p", "m", "a"}
	prev := c.keyWeightLocked(id, *now, 0)
	for i := 1; i <= 5; i++ {
		observe(c, "p", "m", "a", nil)
		next := c.keyWeightLocked(id, *now, 0)
		if next <= prev {
			t.Fatalf("success %d reduced the route's share: %f -> %f", i, prev, next)
		}
		prev = next
	}
	r := c.routes[id]
	if r.ErrorRate != 0 || c.stateLocked(r, *now) != "healthy" || prev != 1 {
		t.Fatalf("five real successful outcomes did not finish recovery: %+v score=%f", r, prev)
	}
	observe(c, "p", "m", "a", responseError(503))
	if c.keyWeightLocked(id, *now, 0) >= prev {
		t.Fatal("new refusal ignored after recovery")
	}
}

func providersWithLatencyGap(slower schemas.ModelProvider) (*Controller, *time.Time) {
	c, now := providerController()
	for _, p := range []schemas.ModelProvider{"p1", "p2"} {
		a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{Provider: p, Model: "m", KeyID: "a"})
		*now = now.Add(100 * time.Millisecond)
		if p == slower {
			*now = now.Add(time.Millisecond)
		}
		a.Observe(&schemas.BifrostResponse{}, nil)
		a.End()
	}
	return c, now
}

func TestAdaptiveSharesTrafficAcrossUsableProviders(t *testing.T) {
	c, _ := providersWithLatencyGap("p1")
	// Sweep equal slices of the draw interval. The 1 ms difference keeps
	// fallback order deterministic and must not cost p1 its traffic.
	share := func(stage string, low, high int) {
		t.Helper()
		hits := 0
		for i := range 100 {
			c.draw = func() float64 { return (float64(i) + 0.5) / 100 }
			ctx, req := testContext(), routeRequest("")
			if err := c.Route(ctx, req); err != nil {
				t.Fatal(err)
			}
			p, _, f := req.GetRequestFields()
			if ctx.Value(probeContextKey{}) != nil || len(f) != 1 || f[0].Provider == p {
				t.Fatalf("%s: ordinary primary or fallback lost: %s %+v", stage, p, f)
			}
			if p == "p1" {
				hits++
			}
		}
		if hits < low || hits > high {
			t.Fatalf("%s: p1 got %d/100 primaries, want %d..%d", stage, hits, low, high)
		}
	}

	share("healthy", 49, 51)
	observe(c, "p1", "m", "b", responseError(401))
	share("held sibling", 49, 51)
	observe(c, "p1", "m", "a", responseError(503))
	share("one outage", 1, 48)
	observe(c, "p1", "m", "a", responseError(429))
	for range 50 {
		req := routeRequest("")
		if err := c.Route(testContext(), req); err != nil {
			t.Fatal(err)
		}
		if provider, _, fallbacks := req.GetRequestFields(); provider != "p2" || len(fallbacks) != 0 {
			t.Fatal("held provider remained in ordinary rotation")
		}
	}
}

func TestAdaptiveDirectionScoreDoesNotUseKeyUtilization(t *testing.T) {
	c, _ := providerController()
	ctx := testContext()
	for _, key := range testKeys {
		observe(c, "p1", "m", key.ID, nil)
		observe(c, "p2", "m", key.ID, nil)
	}
	before := c.direction(ctx, nil, "p1", "m", "").score
	var attempts []schemas.ProviderAttempt
	for range 100 {
		a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{Provider: "p1", Model: "m", KeyID: "a"})
		if a == nil {
			t.Fatal("attempt lost")
		}
		attempts = append(attempts, a)
	}
	defer func() {
		for _, a := range attempts {
			a.End()
		}
	}()
	if after := c.direction(ctx, nil, "p1", "m", "").score; after != before {
		t.Fatalf("key utilization became a second provider-level penalty: %f -> %f", before, after)
	}
	id := routeID{"p1", "m", "a"}
	if c.keyWeightLocked(id, c.now(), 0) >= before {
		t.Fatal("key selection lost the native utilization signal")
	}
}

func TestAdaptiveAllFailedDirectionsKeepNativeScope(t *testing.T) {
	c, _ := providerController()
	for _, k := range testKeys {
		observe(c, "p1", "m", k.ID, responseError(401))
		observe(c, "p2", "m", k.ID, responseError(429))
	}
	for _, tc := range []struct {
		name     string
		provider schemas.ModelProvider
		allowed  []schemas.ModelProvider
		want     schemas.ModelProvider
	}{
		{"bare model", "", nil, "p2"},
		{"named provider", "p1", nil, "p1"},
		{"restricted provider", "", []schemas.ModelProvider{"p1"}, "p1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 20 {
				ctx := testContext()
				if tc.allowed != nil {
					ctx.SetValue(schemas.BifrostContextKeyRoutingAllowedProviders, tc.allowed)
				}
				req := routeRequest(tc.provider)
				if err := c.Route(ctx, req); err != nil {
					t.Fatal(err)
				}
				if p, _, f := req.GetRequestFields(); p != tc.want || len(f) != 0 {
					t.Fatalf("native scope changed: %s %+v, want %s without inferred failing fallbacks", p, f, tc.want)
				}
			}
		})
	}
}

func TestAdaptiveKeylessLastResortDistinguishesConfirmedRefusal(t *testing.T) {
	c, now := testController()
	for _, p := range []schemas.ModelProvider{"revoked", "temporary"} {
		id := routeID{Provider: p, Model: "m"}
		c.routes[id] = &route{routeID: id, Samples: 3, ErrorRate: 1, FailureClass: schemas.FailureClassRateLimit, FailedUntil: now.Add(time.Minute)}
	}
	c.routes[routeID{Provider: "revoked", Model: "m"}].FailureClass = schemas.FailureClassCredential
	if got := c.lastResortScoreLocked(routeID{Provider: "revoked", Model: "m"}, *now); got != 0 {
		t.Fatalf("keyless credential refusal presented as possible capacity: %f", got)
	}
	if got := c.lastResortScoreLocked(routeID{Provider: "temporary", Model: "m"}, *now); got <= 0 {
		t.Fatalf("keyless temporary refusal lost native last resort: %f", got)
	}
}
