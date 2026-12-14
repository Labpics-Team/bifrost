package adaptive

import (
	"fmt"
	"slices"
	"strings"

	"github.com/maximhq/bifrost/core/schemas"
)

// SessionAffinity decorates the native Bifrost affinity policy with adaptive
// eligibility. A session is a preference, not an explicit caller or rule pin.
func (c *Controller) SessionAffinity(native schemas.SessionAffinity) schemas.SessionAffinity {
	return &adaptiveAffinity{Controller: c, SessionAffinity: native}
}

type adaptiveAffinity struct {
	*Controller
	schemas.SessionAffinity
}

func (a *adaptiveAffinity) ResolveRoute(ctx *schemas.BifrostContext, requested schemas.Route, chain []schemas.Route) (result []schemas.Route) {
	if ctx == nil || requested.Provider != "" || len(chain) < 2 {
		return a.SessionAffinity.ResolveRoute(ctx, requested, chain)
	}
	adaptive := a.Enabled() && supportsRequest(ctx)
	access := routingAccess(ctx)
	allowed := ctx.RoutingAllowedProviders(access == nil)
	if !adaptive && access == nil && allowed == nil {
		return a.SessionAffinity.ResolveRoute(ctx, requested, chain)
	}
	// An optional recovery check must not displace a healthy native session.
	// Release a ticket if the native policy restores another route.
	if lease, ok := ctx.Value(probeContextKey{}).(probeReservation); ok && adaptive {
		defer func() {
			if len(result) > 0 && (result[0].Provider != lease.Provider || result[0].Model != lease.Model) {
				a.releaseUnusedProbe(ctx, lease)
			}
		}()
	}
	// Only restrict affinity, not the caller's fallback chain. Unknown health
	// is not a failure and stays eligible.
	var eligible []schemas.Route
	for i, route := range chain {
		// Hooks own the primary. Filter only routes affinity could promote,
		// so native affinity sees the same first choice and remembers what
		// this request actually follows.
		if i == 0 {
			continue
		}
		excluded := allowed != nil && !slices.Contains(allowed, route.Provider)
		if !excluded {
			if adaptive {
				d := a.direction(ctx, access, route.Provider, route.Model, route.KeyID)
				excluded = d.denied || (d.known && d.score == 0)
			} else {
				keys, restricted, permitted := directionAccess(access, route.Provider, route.Model, strings.TrimSpace(route.KeyID))
				hasNoSelectableKey := restricted && len(keys) == 0 && (a.keyless == nil || !a.keyless(route.Provider))
				excluded = !permitted || hasNoSelectableKey
			}
		}
		if excluded {
			if eligible == nil {
				eligible = make([]schemas.Route, 0, len(chain)-1)
				eligible = append(eligible, chain[:i]...)
			}
			continue
		}
		if eligible != nil {
			eligible = append(eligible, route)
		}
	}
	if eligible == nil {
		return a.SessionAffinity.ResolveRoute(ctx, requested, chain)
	}
	resolved := a.SessionAffinity.ResolveRoute(ctx, requested, eligible)
	if len(resolved) == 0 || len(eligible) == 0 || resolved[0] == eligible[0] {
		return chain
	}
	// The native policy moved a still-eligible session route to the front.
	// Keep all explicitly configured fallbacks in their original order.
	at := slices.Index(chain, resolved[0])
	if at < 1 {
		return chain
	}
	out := make([]schemas.Route, 0, len(chain))
	out = append(out, chain[at])
	out = append(out, chain[:at]...)
	out = append(out, chain[at+1:]...)
	return out
}

func (a *adaptiveAffinity) ResolveKey(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string, keys []schemas.Key) (schemas.Key, bool) {
	// Ask native affinity against the actual pool, not a filtered singleton.
	// A singleton has special semantics in core and would lose the preference.
	key, bound := a.SessionAffinity.ResolveKey(ctx, provider, model, keys)
	if !bound || !a.Enabled() || !supportsRequest(ctx) {
		return key, bound
	}
	a.syncKey(provider, key)
	id := routeID{provider, model, key.ID}
	now := a.now()
	a.mu.Lock()
	held := a.blockedLocked(id, now)
	a.mu.Unlock()
	if held {
		// Native Observe will settle the binding from the actual outcome.
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, fmt.Sprintf("Session preference for %s on %s/%s is unavailable; selecting an eligible key", key.Name, provider, model))
		return schemas.Key{}, false
	}
	if lease, ok := ctx.Value(probeContextKey{}).(probeReservation); ok && !lease.providerOnly && lease.routeID != id {
		a.releaseUnusedProbe(ctx, lease)
	}
	return key, true
}

// A failed turn is not proof that the session's opaque provider state is lost.
// Native resolution filters actual refusals and configuration changes. Only
// a served replacement may settle a different binding from an outcome.
func (a *adaptiveAffinity) Observe(ctx *schemas.BifrostContext, requested schemas.Route, outcome schemas.RouteOutcome) {
	if ctx != nil && a.Enabled() && supportsRequest(ctx) && outcome.Served == nil {
		return
	}
	a.SessionAffinity.Observe(ctx, requested, outcome)
}
