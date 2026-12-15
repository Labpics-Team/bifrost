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
	provider   schemas.ModelProvider
	model      string
	score      float64
	lastResort float64 // Used only when no direction has ordinary weight.
	latency    float64
	due        *condition
	recover    *route
	eligible   bool
	known      bool
	denied     bool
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
		d.lastResort = c.lastResortScoreLocked(id, now)
		if r := c.routes[id]; r != nil {
			d.latency = r.LatencyMS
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
	// A pin does not change the provider's health. It restricts which
	// optional checks can actually reach the selected credential.
	pinID, pinName := primaryPin(ctx)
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
	var heldScore, heldCount float64
	for _, key := range keys {
		if !eligible(key) {
			continue
		}
		d.eligible = true
		canCheck := (pinID == "" || key.ID == pinID) && (pinName == "" || key.Name == pinName)
		id := routeID{provider, model, key.ID}
		if h := c.holdLocked(id, now); h != nil {
			heldScore += c.lastResortScoreLocked(id, now)
			heldCount++
			if canCheck && !h.HoldUntil.After(now) && !h.ProbeUntil.After(now) {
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
		if canCheck && c.recoveryDueLocked(r, now) && (d.recover == nil || r.LastObserved.Before(d.recover.LastObserved)) {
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
		if r != nil {
			if score > 0 && r.LatencyMS > 0 {
				d.latency += share * r.LatencyMS
				measured += share
			}
		}
	}
	// Utilization belongs to key selection, never provider selection.
	if usable > 0 {
		d.score /= usable
	}
	if unheld > 0 {
		d.lastResort /= unheld
	} else if heldCount > 0 {
		d.lastResort = heldScore / heldCount
	}
	if measured > 0 {
		d.latency /= measured
	}
	return d
}

func primaryPin(ctx *schemas.BifrostContext) (string, string) {
	for _, field := range []schemas.BifrostContextKey{schemas.BifrostContextKeyRoutingPinnedAPIKeyID, schemas.BifrostContextKeyAPIKeyID} {
		if id, _ := ctx.Value(field).(string); strings.TrimSpace(id) != "" {
			return strings.TrimSpace(id), ""
		}
	}
	name, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyName).(string)
	return "", strings.TrimSpace(name)
}

func sameDirection(a, b schemas.Fallback) bool {
	return a.Provider == b.Provider && a.Model == b.Model && strings.TrimSpace(a.KeyID) == strings.TrimSpace(b.KeyID)
}

// Route runs after native CEL and virtual-key routing. The catalog supplies
// generated directions and the request's native Access supplies pair/key admission.
func (c *Controller) Route(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	cfg := c.Config()
	ctx.ClearValue(schemas.BifrostContextKeyLoadBalancerAttempt)
	if !c.enabled.Load() || c.providers == nil {
		return nil
	}
	provider, model, fallbacks := req.GetRequestFields()
	if model == "" {
		return nil
	}
	// Caller-supplied secrets cannot be forwarded to a different endpoint.
	skip, _ := ctx.Value(schemas.BifrostContextKeySkipKeySelection).(bool)
	if !supportsRequest(ctx) || skip || ctx.Value(schemas.BifrostContextKeyDirectKey) != nil {
		return nil
	}
	named := provider != ""
	metadata := map[string]string{
		alb + "requested_provider": string(provider),
		alb + "requested_model":    model,
		alb + "decision":           "no_candidates",
	}
	defer func() { ctx.SetValue(schemas.BifrostContextKeyLoadBalancerAttempt, metadata) }()
	if !cfg.DirectionSelectionEnabled {
		metadata[alb+"decision"] = "disabled"
		return nil
	}
	if named {
		metadata[alb+"decision"] = "pinned"
		if !cfg.AppendFallbacksToPinned && !cfg.RerouteFailedDirections {
			return nil
		}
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
			directions[i].score *= latencyFactor(directions[i].latency / baseline)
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
	// A rule pin belongs to its provider. Caller pins stay with the
	// first attempt and core clears them on fallback.
	rulePin, _ := ctx.Value(schemas.BifrostContextKeyRoutingPinnedAPIKeyID).(string)
	original := schemas.Fallback{Provider: provider, Model: model, KeyID: strings.TrimSpace(rulePin)}
	placed := bifrost.RequiresSessionPlacement(ctx, req)
	selected := original
	redirected := false
	checking := false
	if !named {
		if len(directions) == 0 {
			return nil
		}
		// Ranking orders fallbacks. Sharing the primary keeps a small
		// difference in latency or past failures from starving a provider.
		weight := func(d direction) float64 { return d.score }
		if directions[0].score == 0 {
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
			if !placed && c.reserveProbe(ctx, d) {
				selected.Provider, selected.Model = d.provider, d.model
				checking = true
				break
			}
		}
	} else if cfg.RerouteFailedDirections && current.known && current.score == 0 && !placed {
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
						selected = schemas.Fallback{Provider: d.provider, Model: d.model}
						redirected = true
						break
					}
				}
			}
		}
	}
	switch {
	case redirected:
		metadata[alb+"decision"] = "pinned_rerouted"
		metadata[alb+"rerouted"] = "true"
		metadata[alb+"reroute_target"] = cfg.RerouteTarget
	case named && checking:
		metadata[alb+"decision"] = "pinned_recheck"
	case named && current.known && current.score == 0 && cfg.RerouteFailedDirections && !placed:
		metadata[alb+"decision"] = "pinned_no_alternative"
	case !named && checking:
		metadata[alb+"decision"] = "recheck"
	case !named:
		metadata[alb+"decision"] = "selected"
	}
	if named && !redirected && !checking && !cfg.AppendFallbacksToPinned {
		return nil
	}
	primary := selected
	if primary.KeyID == "" {
		primary.KeyID, _ = ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
	}
	chain := make([]schemas.Fallback, 0, len(fallbacks)+len(directions)+1)
	appendUnique := func(fb schemas.Fallback) {
		matches := func(other schemas.Fallback) bool {
			if fb.Inferred {
				return fb.Provider == other.Provider && fb.Model == other.Model
			}
			return sameDirection(fb, other)
		}
		if matches(primary) {
			return
		}
		if !slices.ContainsFunc(chain, matches) {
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
			if d := c.direction(ctx, access, fb.Provider, fb.Model, fb.KeyID); d.known && d.score == 0 && !placed {
				continue
			}
		}
		appendUnique(fb)
	}
	if !named || checking || cfg.AppendFallbacksToPinned {
		for _, d := range directions {
			// Native affinity must still be able to find the stored owner.
			if d.score > 0 || placed && schemas.IsSessionAffinityActive(ctx) {
				appendUnique(schemas.Fallback{Provider: d.provider, Model: d.model, Inferred: true})
			}
		}
	}
	if redirected {
		appendUnique(original)
	}
	if selected.Model != model {
		metadata[alb+"refined_model"] = selected.Model
	}
	req.SetProvider(selected.Provider)
	req.SetModel(selected.Model)
	req.SetFallbacks(chain)
	if redirected {
		ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, selected.KeyID)
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, fmt.Sprintf("Adaptive routing selected %s/%s from observed key health; %d fallback(s)", selected.Provider, selected.Model, len(chain)))
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineLoadbalancing)
	return nil
}
