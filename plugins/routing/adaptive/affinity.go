package adaptive

import (
	"fmt"
	"slices"
	"strings"

	bifrost "github.com/maximhq/bifrost/core"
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
	placed := bifrost.IsPlacedReplay(ctx)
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
				// A continuation may be the only traffic that can recheck
				// its own key. ResolveKey still has to claim that exact check.
				excluded = d.denied || (d.known && d.lastResort == 0 && !(placed && d.due != nil && route.KeyID == ""))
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
	lease, checking := ctx.Value(probeContextKey{}).(probeReservation)
	a.mu.Lock()
	held := a.holdLocked(id, now) != nil
	admitted := held && checking && lease.routeID == id && a.reservationCurrentLocked(lease, now)
	a.mu.Unlock()
	if held {
		// A placed replay cannot enter SelectKey, which normally claims
		// due checks. Respect an existing admission or claim this key only.
		if bifrost.IsPlacedReplay(ctx) {
			return key, admitted || a.reserveCondition(ctx, id)
		}
		// Native Observe will settle the binding from the actual outcome.
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, fmt.Sprintf("Session preference for %s on %s/%s is unavailable; selecting an eligible key", key.Name, provider, model))
		return schemas.Key{}, false
	}
	if checking && !lease.providerOnly && lease.routeID != id {
		a.releaseUnusedProbe(ctx, lease)
	}
	return key, true
}

func (a *adaptiveAffinity) Observe(ctx *schemas.BifrostContext, requested schemas.Route, outcome schemas.RouteOutcome) {
	// Dispatch consumes its ticket. A continuation refused before dispatch
	// must leave a sibling's unused check available for the next request.
	if ctx != nil && outcome.Served == nil && (outcome.Err == nil || bifrost.IsPlacedReplay(ctx)) {
		if lease, ok := ctx.Value(probeContextKey{}).(probeReservation); ok {
			a.releaseUnusedProbe(ctx, lease)
		}
	}
	a.SessionAffinity.Observe(ctx, requested, outcome)
}
