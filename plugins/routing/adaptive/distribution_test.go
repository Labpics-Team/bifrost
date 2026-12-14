package adaptive

import (
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestAdaptiveRateLimitsWithoutHintDoNotSuppressNativeAttempts(t *testing.T) {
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
		if h := c.holdLocked(routeID{"p", "m", k.ID}, *now); h != nil {
			holds[k.ID] = h.ID
		}
	}
	var pending []schemas.ProviderAttempt
	for range 200 {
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
		h := c.holdLocked(routeID{"p", "m", k.ID}, *now)
		if probes[k.ID] > 1 || (h != nil && h.ID != holds[k.ID]) || (h == nil && holds[k.ID] != "") {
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
	prev := c.keyWeightLocked(id, *now)
	for i := 1; i <= 5; i++ {
		observe(c, "p", "m", "a", nil)
		next := c.keyWeightLocked(id, *now)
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
	if c.keyWeightLocked(id, *now) >= prev {
		t.Fatal("new refusal ignored after recovery")
	}
}

func TestAdaptiveDirectionWeightUsesOutstandingWork(t *testing.T) {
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
	if after := c.direction(ctx, nil, "p1", "m", "").score; after >= before || after <= 0 {
		t.Fatalf("outstanding work did not reduce the direction weight: %f -> %f", before, after)
	}
	id := routeID{"p1", "m", "a"}
	if c.keyWeightLocked(id, c.now()) >= before {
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
