package adaptive

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

type direction struct {
	provider       schemas.ModelProvider
	model          string
	score          float64
	lastResort     float64 // Used only when no direction has ordinary weight.
	due            *condition
	recover        *route
	eligible       bool
	recentlyUsable bool
	known          bool
	denied         bool
}
type probeContextKey struct{}

// Provider admission has no key identity. Configured weights and native
// affinity select the actual key later; only that key receives an observation.
type providerCheck struct {
	token uint64
	until time.Time
}

func (c *Controller) reserveProviderCheckLocked(ctx *schemas.BifrostContext, id routeID, now time.Time) bool {
	id.KeyID = ""
	if c.providerChecks[id].until.After(now) {
		return false
	}
	if _, exists := c.providerChecks[id]; !exists && len(c.providerChecks) >= maxRoutes {
		c.pruneProviderChecksLocked(now)
		if len(c.providerChecks) >= maxRoutes {
			return false // Never evict a live lease to admit another check.
		}
	}
	if c.providerChecks == nil {
		c.providerChecks = make(map[routeID]providerCheck)
	}
	c.probeSequence++
	c.providerChecks[id] = providerCheck{token: c.probeSequence, until: now.Add(5 * time.Minute)}
	c.setProbeReservationLocked(ctx, probeReservation{routeID: id, token: c.probeSequence, providerOnly: true})
	return true
}

func (c *Controller) finishProviderCheckLocked(reserved probeReservation, now time.Time) {
	if reserved.providerOnly && c.reservationCurrentLocked(reserved, now) {
		c.providerChecks[reserved.routeID] = providerCheck{until: now.Add(recoveryInterval)}
	}
}

func (c *Controller) pruneProviderChecksLocked(now time.Time) {
	for id, check := range c.providerChecks {
		if !check.until.After(now) {
			delete(c.providerChecks, id)
		}
	}
}

// releaseUnusedProbe relinquishes an admission that never reached dispatch.
func (c *Controller) releaseUnusedProbe(ctx *schemas.BifrostContext, reserved probeReservation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if current, ok := ctx.Value(probeContextKey{}).(probeReservation); !ok || current != reserved {
		return
	}
	c.releaseUnusedProbeLocked(reserved)
	ctx.ClearValue(probeContextKey{})
}

// Caller holds mu. A superseded lease cannot clear the current check.
func (c *Controller) releaseUnusedProbeLocked(reserved probeReservation) {
	if !c.reservationCurrentLocked(reserved, c.now()) {
		return
	}
	if reserved.providerOnly {
		delete(c.providerChecks, reserved.routeID)
	} else if hold := c.holdLocked(reserved.routeID, c.now()); hold != nil {
		copy := *hold
		copy.ProbeID = 0
		copy.ProbeUntil = time.Time{}
		c.conditions[hold.routeID] = &copy
	} else if r := c.routes[reserved.routeID]; r != nil {
		r.ProbeID = 0
		r.ProbeUntil = time.Time{}
	}
}

func (c *Controller) setProbeReservationLocked(ctx *schemas.BifrostContext, reserved probeReservation) {
	if previous, ok := ctx.Value(probeContextKey{}).(probeReservation); ok && previous != reserved {
		c.releaseUnusedProbeLocked(previous)
	}
	ctx.SetValue(probeContextKey{}, reserved)
}

func (c *Controller) reserveProbe(ctx *schemas.BifrostContext, d direction) bool {
	if d.due != nil {
		return c.reserveCondition(ctx, routeID{d.provider, d.model, d.due.KeyID})
	}
	if d.recover == nil {
		return false
	}
	if !c.lifeMu.TryLock() {
		return false
	}
	defer c.lifeMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	r := d.recover
	now := c.now()
	if c.routes[r.routeID] != r || !c.recoveryDueLocked(r, now) {
		return false
	}
	if !c.config.load().RouteSelectionEnabled && r.KeyID != "" {
		return c.reserveProviderCheckLocked(ctx, r.routeID, now)
	}
	c.probeSequence++
	// Only older checks are superseded. Ordinary recovery traffic keeps its
	// lifecycle epoch and its real outcomes, even while a check is replaced.
	r.ProbeID = c.probeSequence
	r.ProbeUntil = now.Add(5 * time.Minute)
	c.setProbeReservationLocked(ctx, probeReservation{routeID: r.routeID, token: r.ProbeID})
	return true
}

// SetModelRefiner installs the native model catalog's provider identifier resolver
// before requests begin. Only directions adaptive routing generates need it.
func (c *Controller) SetModelRefiner(refine func(schemas.ModelProvider, string) (string, error)) {
	c.refineModel = refine
}

func routingAccess(ctx *schemas.BifrostContext) schemas.Access {
	if grant := ctx.Grant(); grant != nil {
		return grant.Access()
	}
	return nil
}

// directionAccess resolves native pair admission and the key restriction once.
func directionAccess(access schemas.Access, provider schemas.ModelProvider, model, keyID string) (keys []string, restricted, permitted bool) {
	if access == nil {
		return nil, false, true
	}
	if !access.IsModelAllowed(string(provider), model) {
		return nil, false, false
	}
	keys, restricted = access.KeysForModel(string(provider), model)
	return keys, restricted, !restricted || keyID == "" || slices.Contains(keys, keyID)
}

func (c *Controller) direction(ctx *schemas.BifrostContext, access schemas.Access, provider schemas.ModelProvider, model, keyID string) direction {
	d := direction{provider: provider, model: model}
	keyID = strings.TrimSpace(keyID)
	keyIDs, restricted, permitted := directionAccess(access, provider, model, keyID)
	if !permitted {
		d.denied = true
		return d
	}
	if c.keyless != nil && c.keyless(provider) {
		if keyID != "" {
			d.denied = true
			return d
		}
		// Core does not select a configured key for a keyless provider.
		// Evaluate the same unkeyed route the worker observes.
		now := c.now()
		c.mu.Lock()
		defer c.mu.Unlock()
		d.known, d.eligible = true, true
		id := routeID{Provider: provider, Model: model}
		d.score = c.keyWeightLocked(id, now)
		d.lastResort = c.lastResortScoreLocked(id, now)
		r := c.routes[id]
		d.recentlyUsable = d.score > 0 && (r == nil || r.Consecutive == 0)
		if r != nil {
			if c.recoveryDueLocked(r, now) {
				d.recover = r
			}
		}
		return d
	}
	if c.keys == nil || c.supports == nil {
		return d
	}
	keys, err := c.keys(ctx, provider)
	if err != nil {
		return d
	}
	// A successful empty lookup is unavailable; a failed lookup is unknown.
	d.known = true
	for _, key := range keys {
		c.syncKey(provider, key)
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	count, unheld := 0, 0
	total, unheldScore, heldScore := 0.0, 0.0, 0.0
	var earliest *condition
	var earliestScore float64
	for _, key := range keys {
		if key.Enabled != nil && !*key.Enabled || keyID != "" && key.ID != keyID ||
			restricted && !slices.Contains(keyIDs, key.ID) || !c.supports(provider, key, model) {
			continue
		}
		count++
		id := routeID{provider, model, key.ID}
		weight := c.keyWeightLocked(id, now)
		total += weight
		r := c.routes[id]
		d.recentlyUsable = d.recentlyUsable || weight > 0 && (r == nil || r.Consecutive == 0)
		if r != nil {
			if c.recoveryDueLocked(r, now) && (d.recover == nil || r.LastSeen.Before(d.recover.LastSeen)) {
				d.recover = r
			}
		}
		// Mirror core's key-pool last resort: an unheld candidate is
		// tried before all-held fail-open. Static key mode keeps the
		// earliest-hold choice; adaptive key mode may distribute its
		// attempts across the temporary refusals.
		h := c.holdLocked(id, now)
		fallbackScore := c.lastResortScoreLocked(id, now)
		if !c.blockedLocked(id, now) {
			unheld++
			unheldScore += fallbackScore
		} else {
			heldScore += fallbackScore
			if earliest == nil || h.HoldUntil.Before(earliest.HoldUntil) {
				earliest, earliestScore = h, fallbackScore
			}
			if h.HoldClass != schemas.FailureClassRateLimit && !h.HoldUntil.After(now) && !h.ProbeUntil.After(now) {
				d.due = h
			}
		}
	}
	if count > 0 {
		d.eligible = true
		d.score = total / float64(count)
		switch {
		case unheld > 0:
			d.lastResort = unheldScore / float64(count)
		case c.config.load().RouteSelectionEnabled:
			d.lastResort = heldScore / float64(count)
		default:
			d.lastResort = earliestScore
		}
	}
	return d
}

func pinnedKey(ctx *schemas.BifrostContext) bool {
	id, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
	name, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyName).(string)
	rule, _ := ctx.Value(schemas.BifrostContextKeyRoutingPinnedAPIKeyID).(string)
	if strings.TrimSpace(id) != "" || strings.TrimSpace(name) != "" || strings.TrimSpace(rule) != "" {
		return true
	}
	skipKeySelection, _ := ctx.Value(schemas.BifrostContextKeySkipKeySelection).(bool)
	return skipKeySelection || ctx.Value(schemas.BifrostContextKeyDirectKey) != nil
}

func sameDirection(a, b schemas.Fallback) bool {
	return a.Provider == b.Provider && a.Model == b.Model && strings.TrimSpace(a.KeyID) == strings.TrimSpace(b.KeyID)
}

// Route runs after native CEL and virtual-key routing. The catalog supplies
// generated directions and the request's native Access supplies pair/key admission.
func (c *Controller) Route(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	cfg := c.Config()
	if !c.enabled.Load() || !cfg.DirectionSelectionEnabled || c.providers == nil {
		return nil
	}
	provider, model, fallbacks := req.GetRequestFields()
	if model == "" {
		return nil
	}
	named := provider != ""
	if named && !cfg.AppendFallbacksToPinned && !cfg.RerouteFailedDirections {
		return nil
	}
	if !supportsRequest(ctx) || pinnedKey(ctx) {
		return nil
	}
	// Exact per-direction access supersedes the model-scoped governance
	// projection. Independent provider restrictions apply to every new pick.
	access := routingAccess(ctx)
	allowed := ctx.RoutingAllowedProviders(access == nil)
	var current direction
	if named {
		current = c.direction(ctx, access, provider, model, "")
		if current.denied {
			return nil // An explicit governance refusal belongs to the native attempt.
		}
	}
	var directions []direction
	for _, p := range c.providers(model) {
		if p == provider || (allowed != nil && !slices.Contains(allowed, p)) {
			continue
		}
		resolved := model
		if c.refineModel != nil {
			var err error
			resolved, err = c.refineModel(p, model)
			if err != nil {
				continue // A generated route must have a single dispatch model.
			}
		}
		d := c.direction(ctx, access, p, resolved, "")
		if d.eligible {
			directions = append(directions, d)
		}
	}
	// Shuffle only equal scores so a new key/provider starts with a fair share.
	rand.Shuffle(len(directions), func(i, j int) { directions[i], directions[j] = directions[j], directions[i] })
	slices.SortStableFunc(directions, func(a, b direction) int {
		switch {
		case a.score > b.score:
			return -1
		case a.score < b.score:
			return 1
		default:
			return 0
		}
	})
	original := schemas.Fallback{Provider: provider, Model: model}
	selected := original
	redirected := false
	checking := false
	if !named {
		if len(directions) == 0 {
			return nil
		}
		selected.Provider, selected.Model = directions[0].provider, directions[0].model
		if at := weightedIndex(directions, func(d direction) float64 { return d.score }); at >= 0 {
			selected.Provider, selected.Model = directions[at].provider, directions[at].model
		} else {
			// All directions are currently failed. Native fail-open
			// still dispatches one primary. Prefer possible capacity
			// over a confirmed hard refusal, without adding fallbacks
			// or changing a named-provider request.
			if at := weightedIndex(directions, func(d direction) float64 { return d.lastResort }); at >= 0 {
				selected.Provider, selected.Model = directions[at].provider, directions[at].model
			}
		}
		// Sample usable directions instead of sending all new work to one winner.
		// Real held-key checks still have priority on unbound requests.
		// A due hold, failure cooldown or stale unhealthy observation gets one real recheck,
		// with healthy directions behind it. Only adaptive key selection or
		// a held-key check may reserve a particular credential.
		for _, d := range directions {
			if c.reserveProbe(ctx, d) {
				selected.Provider, selected.Model = d.provider, d.model
				checking = true
				break
			}
		}
	} else if cfg.RerouteFailedDirections && current.known && current.score == 0 {
		checking = c.reserveProbe(ctx, current)
		if !checking {
			if cfg.RerouteTarget == "fallbacks" {
				for _, fb := range fallbacks {
					if allowed != nil && !slices.Contains(allowed, fb.Provider) {
						continue
					}
					if c.direction(ctx, access, fb.Provider, fb.Model, fb.KeyID).score > 0 {
						selected = fb
						redirected = true
						break
					}
				}
			}
			if !redirected {
				for _, d := range directions {
					if d.score > 0 {
						selected.Provider, selected.Model = d.provider, d.model
						redirected = true
						break
					}
				}
			}
		}
	}
	if named && !redirected && !checking && !cfg.AppendFallbacksToPinned {
		return nil
	}
	chain := make([]schemas.Fallback, 0, len(fallbacks)+len(directions)+1)
	appendUnique := func(fb schemas.Fallback) {
		if sameDirection(fb, selected) {
			return
		}
		if !slices.ContainsFunc(chain, func(x schemas.Fallback) bool {
			return sameDirection(x, fb)
		}) {
			chain = append(chain, fb)
		}
	}
	// A due check can add healthy alternatives without changing the native
	// permission to prune a named request's explicitly configured fallbacks.
	prune := cfg.PruneFailedFallbacks && (!named || cfg.AppendFallbacksToPinned || redirected)
	for _, fb := range fallbacks {
		if redirected && sameDirection(fb, original) {
			// The original stays last even when the caller also listed it.
			// Do not erase a separate keyed fallback.
			continue
		}
		if prune {
			if d := c.direction(ctx, access, fb.Provider, fb.Model, fb.KeyID); d.known && d.score == 0 {
				continue
			}
		}
		appendUnique(fb)
	}
	// When every direction just refused work, an inferred second attempt is
	// not evidence of more capacity. Keep explicitly configured alternatives
	// and the full affinity chain for sessions; do not amplify unbound traffic.
	infer := named || checking || schemas.IsSessionAffinityActive(ctx) || slices.ContainsFunc(directions, func(d direction) bool { return d.recentlyUsable })
	if infer && (!named || checking || cfg.AppendFallbacksToPinned) {
		for _, d := range directions {
			if d.score > 0 {
				appendUnique(schemas.Fallback{Provider: d.provider, Model: d.model, Inferred: true})
			}
		}
	}
	if redirected {
		appendUnique(original)
	}
	req.SetProvider(selected.Provider)
	req.SetModel(selected.Model)
	req.SetFallbacks(chain)
	if selected.KeyID != "" {
		ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, selected.KeyID)
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, fmt.Sprintf("Adaptive routing selected %s/%s from observed key health; %d fallback(s)", selected.Provider, selected.Model, len(chain)))
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineLoadbalancing)
	return nil
}
