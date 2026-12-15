package adaptive

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
)

type direction struct {
	provider    schemas.ModelProvider
	model       string
	score       float64
	reliability float64
	inflight    int
	lastResort  float64 // Used only when no direction is accepting work.
	accepting   bool
	latency     float64
	due         *condition
	recover     *route
	eligible    bool
	known       bool
	denied      bool
}

func (d direction) weight() float64 {
	return d.score * loadFactor(d.inflight)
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
		d.score = c.healthScoreLocked(id, now, 0)
		d.reliability = c.routes[id].reliability()
		d.accepting = d.score > 0 && c.routes[id].accepting()
		d.lastResort = c.lastResortScoreLocked(id, now)
		if r := c.routes[id]; r != nil {
			d.latency = r.LatencyMS
			d.inflight = r.Inflight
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
	eligible := func(key schemas.Key) bool {
		return (key.Enabled == nil || *key.Enabled) && (keyID == "" || key.ID == keyID) &&
			(!restricted || slices.Contains(keyIDs, key.ID)) && c.supports(provider, key, model)
	}
	adaptive := c.config.load().RouteSelectionEnabled
	// Match SelectKey's static pool, including its uniform fallback when
	// all unheld weights are zero. Scaling keeps large finite weights safe.
	maxWeight := 0.0
	if !adaptive {
		for _, key := range keys {
			if eligible(key) {
				maxWeight = max(maxWeight, c.configuredWeightLocked(routeID{provider, model, key.ID}, key.Weight, now))
			}
		}
	}
	usable, unheld, measured := 0.0, 0.0, 0.0
	for _, key := range keys {
		if !eligible(key) {
			continue
		}
		d.eligible = true
		id := routeID{provider, model, key.ID}
		if h := c.holdLocked(id, now); h != nil {
			if !h.HoldUntil.After(now) && !h.ProbeUntil.After(now) {
				d.due = h
			}
			continue
		}
		share := 1.0
		if maxWeight > 0 {
			share = c.configuredWeightLocked(id, key.Weight, now) / maxWeight
			if share == 0 {
				continue
			}
		}
		// A provider check cannot observe a key static selection will skip.
		r := c.routes[id]
		if c.recoveryDueLocked(r, now) && (d.recover == nil || r.LastObserved.Before(d.recover.LastObserved)) {
			d.recover = r
		}
		// A temporary cooldown still allows affinity and native fail-open.
		unheld += share
		d.lastResort += share * c.lastResortScoreLocked(id, now)
		score := c.healthScoreLocked(id, now, 0)
		if adaptive && score == 0 {
			continue
		}
		usable += share
		d.score += share * score
		if score > 0 {
			d.reliability += share * r.reliability()
			d.accepting = d.accepting || r.accepting()
		}
		if r != nil {
			d.inflight += r.Inflight
			if score > 0 && r.LatencyMS > 0 {
				d.latency += share * r.LatencyMS
				measured += share
			}
		}
	}
	// Keys can share an upstream quota. Average usable health but count
	// each outstanding attempt once across the provider/model.
	if usable > 0 {
		d.score /= usable
		d.reliability /= usable
	}
	if unheld > 0 {
		d.lastResort /= unheld
	}
	if measured > 0 {
		d.latency /= measured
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
	ctx.ClearValue(affinityOnlyKey{})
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
	baseline := 0.0
	for _, d := range directions {
		if d.latency > 0 && d.score > 0 && (baseline == 0 || d.latency < baseline) {
			baseline = d.latency
		}
	}
	if baseline > 0 {
		for i := range directions {
			// One slowdown can show up against both the local history
			// and peers. As for a key, apply only the stronger signal.
			d := &directions[i]
			d.score = min(d.score, d.reliability*latencyFactor(d.latency/baseline))
		}
	}
	// Break ties for fallback and check order.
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
		// Ranking orders fallbacks. Sharing the primary keeps a small
		// difference in latency or past failures from starving a provider.
		weight := direction.weight
		if !slices.ContainsFunc(directions, func(d direction) bool { return d.accepting }) {
			weight = func(d direction) float64 { return d.lastResort }
		}
		at := weightedIndex(directions, weight, c.draw())
		if at < 0 {
			at = 0 // Even an entirely held pool keeps its native fail-open attempt.
		}
		selected.Provider, selected.Model = directions[at].provider, directions[at].model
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
	} else if cfg.RerouteFailedDirections && current.known && current.score == 0 && !bifrost.RequiresSessionPlacement(ctx, req) {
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
			if d := c.direction(ctx, access, fb.Provider, fb.Model, fb.KeyID); d.known && d.score == 0 && !bifrost.RequiresSessionPlacement(ctx, req) {
				continue
			}
		}
		appendUnique(fb)
	}
	if !named || checking || cfg.AppendFallbacksToPinned {
		var affinityOnly []schemas.Route
		for _, d := range directions {
			// A temporary failure may already have cleared. Don't add a
			// rejected credential to new work just to test it again.
			if d.score > 0 || !prune && d.lastResort > 0 {
				appendUnique(schemas.Fallback{Provider: d.provider, Model: d.model, Inferred: true})
			} else if !named && d.provider != selected.Provider {
				affinityOnly = append(affinityOnly, schemas.Route{Provider: d.provider, Model: d.model})
			}
		}
		if len(affinityOnly) > 0 {
			// A stored reference may require a wire only a held provider
			// can serve. Core chooses the first compatible route and drops
			// inferred backups before it sends the request.
			if bifrost.RequiresSessionPlacement(ctx, req) {
				for _, d := range affinityOnly {
					appendUnique(schemas.Fallback{Provider: d.Provider, Model: d.Model, Inferred: true})
				}
			} else {
				ctx.SetValue(affinityOnlyKey{}, affinityOnly)
			}
		}
	}
	if redirected {
		appendUnique(original)
	}
	req.SetProvider(selected.Provider)
	req.SetModel(selected.Model)
	req.PrimaryInferred = (redirected || !named) && !slices.ContainsFunc(fallbacks, func(fb schemas.Fallback) bool {
		return !fb.Inferred && sameDirection(fb, selected)
	})
	req.SetFallbacks(chain)
	if selected.KeyID != "" {
		ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, selected.KeyID)
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, fmt.Sprintf("Adaptive routing selected %s/%s from observed key health; %d fallback(s)", selected.Provider, selected.Model, len(chain)))
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineLoadbalancing)
	return nil
}
