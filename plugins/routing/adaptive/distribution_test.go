package adaptive

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestAdaptiveRateLimitsKeepNativeAttemptsEligible(t *testing.T) {
	c, now := testController()
	keys := []schemas.Key{{ID: "a", Weight: 1}, {ID: "b", Weight: 1}, {ID: "revoked", Weight: 1}}
	for _, k := range keys[:2] {
		observe(c, "p", "m", k.ID, nil)
		observe(c, "p", "m", k.ID, responseError(429))
	}
	observe(c, "p", "m", "revoked", responseError(401))
	counts := map[string]int{}
	probes := map[string]int{}
	hold := c.holdLocked(routeID{"p", "m", "revoked"}, *now).ID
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
			t.Fatal("native dispatch lost actual attempt")
		}
		pending = append(pending, a)
	}
	defer func() {
		for _, a := range pending {
			a.End()
		}
	}()
	if counts["a"] < 40 || counts["b"] < 40 || counts["revoked"] != 0 {
		t.Fatalf("dispatch suppressed possible capacity or preferred known refusal: %v", counts)
	}
	if len(probes) != 0 || len(c.conditions) != 1 || c.holdLocked(routeID{"p", "m", "revoked"}, *now).ID != hold {
		t.Fatalf("rate limits created holds/checks or changed the credential refusal: %v", probes)
	}
	t.Logf("200 native attempts, no waits or gateway refusals: %v, priority checks: %v", counts, probes)
}

// Count useful work over successive changes in capacity. A temporary
// failure on A clears just as B starts refusing traffic. Both have refused
// their latest attempt, so waiting on A would waste a whole window.
func TestAdaptiveSustainedCapacityThroughRecovery(t *testing.T) {
	for _, scope := range []string{"key", "provider", "keyless"} {
		t.Run(scope, func(t *testing.T) {
			c, now := providerController()
			a, b := routeID{"p1", "m", "a"}, routeID{"p1", "m", "b"}
			switch scope {
			case "provider":
				b.Provider = "p2"
				for range 3 {
					observe(c, a.Provider, "m", "b", responseError(503))
				}
				observe(c, b.Provider, "m", "a", responseError(429))
			case "keyless":
				c.keyless = func(schemas.ModelProvider) bool { return true }
				a.KeyID, b.Provider, b.KeyID = "", "p2", ""
			}
			for range 3 {
				observe(c, a.Provider, "m", a.KeyID, responseError(503))
			}
			observe(c, b.Provider, "m", b.KeyID, responseError(429))
			pick := func(ctx *schemas.BifrostContext) routeID {
				if scope == "key" {
					k, err := c.SelectKey(ctx, testKeys, "p1", "m")
					if err != nil {
						t.Fatal(err)
					}
					return routeID{"p1", "m", k.ID}
				}
				req := routeRequest("")
				if err := c.Route(ctx, req); err != nil {
					t.Fatal(err)
				}
				p, _, _ := req.GetRequestFields()
				if p == b.Provider {
					return b
				}
				if p != a.Provider {
					t.Fatalf("unavailable provider %s", p)
				}
				return a
			}
			for window := range 8 {
				const size = 100
				served := 0
				for i := range size {
					// Permute the same evenly spaced draws in every window.
					c.draw = func() float64 { return (float64(i*37%size) + 0.5) / size }
					ctx := testContext()
					id := pick(ctx)
					var err *schemas.BifrostError
					if (id == a) == (window%2 == 0) {
						served++
					} else {
						err = responseError(429)
					}
					*now = now.Add(25 * time.Millisecond)
					observeWithContext(c, ctx, id.Provider, "m", id.KeyID, err)
					ctx.Cancel()
				}
				if served <= size/2 {
					t.Fatalf("window %d served %d/%d, failed to beat an even split", window, served, size)
				}
			}
		})
	}
}

// Compare identical work to a stratified, health-blind split. Each virtual
// completion updates the real selector. Do not compare CI wall clock times.
func TestAdaptiveUsefulThroughput(t *testing.T) {
	for _, size := range []int{1, 2, 3, 5} {
		keys := make([]schemas.Key, size)
		for i := range keys {
			keys[i] = schemas.Key{ID: string(rune('a' + i)), Weight: 1}
		}
		for _, slow := range []bool{false, true} {
			rng := rand.New(rand.NewPCG(42, uint64(size)))
			c, now := testController()
			// A window has enough capacity on one key alone. During a
			// slowdown the others still serve, but take longer to do it.
			const demand = 120
			var earlyLoss, lateLoss int
			for window := range size * 2 {
				good := keys[window%size].ID
				useful := 0
				start := *now
				for i, x := range rng.Perm(demand) {
					c.draw = func() float64 { return (float64(x) + 0.5) / demand }
					ctx := testContext()
					key, err := c.SelectKey(ctx, keys, "p", "m")
					if err != nil {
						t.Fatal(err)
					}
					a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p", Model: "m", Key: key, KeyID: key.ID})
					latency := time.Millisecond
					if key.ID != good && slow {
						latency *= 8
					}
					*now = now.Add(latency)
					if key.ID == good || slow {
						useful++
						a.Observe(&schemas.BifrostResponse{}, nil)
					} else {
						if i < demand/3 {
							earlyLoss++
						}
						if i >= demand*2/3 {
							lateLoss++
						}
						a.Observe(nil, responseError(429))
					}
					a.End()
					ctx.Cancel()
				}
				even := demand / size
				elapsed := now.Sub(start)
				evenTime := time.Duration(even+8*(demand-even)) * time.Millisecond
				t.Logf("%d keys slow=%t best=%s: %d/%d served in %s, even split %d first choices", size, slow, good, useful, demand, elapsed, even)
				switch {
				case size == 1:
					if useful != demand || elapsed != evenTime {
						t.Fatal("the sole healthy key lost capacity")
					}
				case slow:
					if useful != demand || elapsed >= evenTime {
						t.Fatalf("healthy capacity or latency advantage lost (even split %s)", evenTime)
					}
				case useful <= even:
					t.Fatalf("did not recover capacity after %s became available", good)
				}
			}
			if lateLoss > 0 && lateLoss >= earlyLoss {
				t.Fatalf("%d keys: lost %d requests early and %d late after capacity changes", size, earlyLoss, lateLoss)
			}
		}
	}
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
	observe(c, "p1", "m", "a", responseError(429))
	share("one rate limit", 1, 48)
	for range 7 {
		observe(c, "p1", "m", "a", nil)
	}
	share("healthy with residual error", 45, 50)
	for range 8 {
		observe(c, "p1", "m", "a", responseError(429))
	}
	share("persistent rate limits", 1, 10)
}

// A slowdown observed by both baselines must have the same effect as
// the same slowdown observed by one. Sweep the selector, not the formula.
func TestAdaptiveLatencyCountsOnce(t *testing.T) {
	for _, keyless := range []bool{false, true} {
		for _, factor := range []float64{2, 4, 9} {
			share := func(own, peer float64) int {
				c, _ := providerController()
				c.keyless = func(schemas.ModelProvider) bool { return keyless }
				ids := []string{"a", "b"}
				if keyless {
					ids = []string{""}
				}
				for _, id := range ids {
					for _, provider := range []schemas.ModelProvider{"p1", "p2"} {
						observe(c, provider, "m", id, nil)
						r := c.routes[routeID{provider, "m", id}]
						if provider == "p1" {
							r.LatencyMS, r.BaselineLatencyMS = 100*factor, own
						} else {
							r.LatencyMS, r.BaselineLatencyMS = peer, peer
						}
					}
				}
				n := 0
				for i := range 40 {
					c.draw = func() float64 { return (float64(i) + 0.5) / 40 }
					req := routeRequest("")
					if err := c.Route(testContext(), req); err != nil {
						t.Fatal(err)
					}
					if p, _, _ := req.GetRequestFields(); p == "p1" {
						n++
					}
				}
				return n
			}
			own, peer, both := share(100, 100*factor), share(100*factor, 100), share(100, 100)
			if own != peer || both != own || both <= 0 || both >= 20 {
				t.Fatalf("keyless=%v factor=%v local=%d peer=%d both=%d", keyless, factor, own, peer, both)
			}
		}
	}
}

func TestAdaptiveProviderWeightUsesLiveModelLoad(t *testing.T) {
	c, now := providersWithLatencyGap("p2")
	ctx := testContext()
	before := c.direction(ctx, nil, "p1", "m", "")
	other := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p1", Model: "other", KeyID: "a"})
	defer other.End()
	if got := c.direction(ctx, nil, "p1", "m", "").weight(); got != before.weight() {
		t.Fatalf("load on another model changed weight: %f -> %f", before.weight(), got)
	}

	// The same draw shifts to p2 only while the faster p1 is busy.
	c.draw = func() float64 { return 0.49 }
	pick := func(want schemas.ModelProvider) {
		t.Helper()
		req := routeRequest("")
		if err := c.Route(testContext(), req); err != nil {
			t.Fatal(err)
		}
		if p, _, _ := req.GetRequestFields(); p != want {
			t.Fatalf("selected %s, want %s", p, want)
		}
	}
	pick("p1")
	a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{Provider: "p1", Model: "m", KeyID: "b"})
	defer a.End()
	pick("p2")
	busy := c.direction(ctx, nil, "p1", "m", "")
	if busy.score != before.score || busy.weight() >= before.weight() || c.keyWeightLocked(routeID{"p1", "m", "b"}, *now, 0) >= before.score {
		t.Fatalf("load should change provider and key weights without changing health: %+v", busy)
	}
	a.End()
	pick("p1")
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
				p, _, f := req.GetRequestFields()
				if p != tc.want || len(f) != 0 {
					t.Fatalf("native scope changed: %s %+v, want %s", p, f, tc.want)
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
