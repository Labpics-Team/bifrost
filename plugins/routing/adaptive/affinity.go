package adaptive

import (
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

type affinityRequiredContextKey struct{}

func requiresAffinity(ctx *schemas.BifrostContext) bool {
	required, _ := ctx.Value(affinityRequiredContextKey{}).(bool)
	return required
}

func (a *adaptiveAffinity) ResolveRoute(ctx *schemas.BifrostContext, requested schemas.Route, chain []schemas.Route) []schemas.Route {
	if ctx == nil || requested.Provider != "" || len(chain) < 2 {
		return a.SessionAffinity.ResolveRoute(ctx, requested, chain)
	}
	adaptive := a.Enabled() && supportsRequest(ctx) && !requiresAffinity(ctx)
	access := routingAccess(ctx)
	allowed := ctx.RoutingAllowedProviders(access == nil)
	if !adaptive && access == nil && allowed == nil {
		return a.SessionAffinity.ResolveRoute(ctx, requested, chain)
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
	if !a.Enabled() || !supportsRequest(ctx) || requiresAffinity(ctx) {
		return a.SessionAffinity.ResolveKey(ctx, provider, model, keys)
	}
	for _, key := range keys {
		a.syncKey(provider, key)
	}
	now := a.now()
	adaptiveKeys := a.Config().RouteSelectionEnabled
	a.mu.Lock()
	var eligible []schemas.Key
	for i, key := range keys {
		id := routeID{provider, model, key.ID}
		hold := a.holdLocked(id, now)
		r := a.routes[id]
		// Health may retire a failed binding. Load and optional rechecks may
		// not move a healthy session away from its warm cache and provider state.
		if hold != nil || adaptiveKeys && r != nil && r.failed(now) {
			if eligible == nil {
				eligible = make([]schemas.Key, 0, len(keys)-1)
				eligible = append(eligible, keys[:i]...)
			}
			continue
		}
		if eligible != nil {
			eligible = append(eligible, key)
		}
	}
	a.mu.Unlock()
	if eligible == nil {
		eligible = keys
	}
	return a.SessionAffinity.ResolveKey(ctx, provider, model, eligible)
}
