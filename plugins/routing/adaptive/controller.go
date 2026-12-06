package adaptive

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/keyselectors"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
)

const (
	maxRoutes            = 8192
	maxOptionalIncidents = 2 * maxRoutes
	idleTTL              = 24 * time.Hour
	decay                = 0.2
)

type routeID struct {
	Provider schemas.ModelProvider `json:"provider"`
	Model    string                `json:"model"`
	KeyID    string                `json:"key_id"`
}

type route struct {
	routeID
	KeyRevision       string               `json:"key_revision"`
	Epoch             uint64               `json:"-"`
	KeyName           string               `json:"key_name"`
	Samples           uint64               `json:"samples"`
	ErrorRate         float64              `json:"error_rate"`
	LatencyMS         float64              `json:"latency_ms"`
	LatencySamples    uint64               `json:"latency_samples,omitempty"`
	BaselineLatencyMS float64              `json:"baseline_latency_ms,omitempty"`
	Inflight          int                  `json:"inflight"`
	Consecutive       int                  `json:"consecutive_failures"`
	Recoveries        int                  `json:"recoveries"`
	LastSeen          time.Time            `json:"last_seen"`
	ProbeUntil        time.Time            `json:"-"`
	ProbeID           uint64               `json:"-"`
	Recovering        bool                 `json:"recovering"`
	FailedUntil       time.Time            `json:"failed_until,omitempty"`
	FailureClass      schemas.FailureClass `json:"failure_class,omitempty"`
	measurements      [maxWorkloads]measurement
	measurementCount  uint8
}

type RouteStatus struct {
	Provider        schemas.ModelProvider `json:"provider"`
	Model           string                `json:"model"`
	KeyID           string                `json:"key_id"`
	KeyName         string                `json:"key_name"`
	State           string                `json:"state"`
	Score           float64               `json:"score"`
	Samples         uint64                `json:"samples"`
	ErrorRate       float64               `json:"error_rate"`
	LatencyMS       float64               `json:"latency_ms"`
	LatencySamples  uint64                `json:"latency_samples"`
	LoadFactor      float64               `json:"load_factor"`
	Inflight        int                   `json:"inflight"`
	LastSeen        time.Time             `json:"last_seen"`
	HoldUntil       *time.Time            `json:"hold_until,omitempty"`
	FailureClass    schemas.FailureClass  `json:"failure_class,omitempty"`
	CheckInProgress bool                  `json:"check_in_progress,omitempty"`
	IncidentID      string                `json:"incident_id,omitempty"`
	HoldScope       string                `json:"hold_scope,omitempty"`
	ConditionID     string                `json:"condition_id,omitempty"`
}

// Controller keeps bounded telemetry separately from durable unresolved conditions.
type Controller struct {
	store          configstore.ConfigStore
	keyless        func(schemas.ModelProvider) bool
	providerExists func(schemas.ModelProvider) bool
	// lifeMu serializes durable transitions. mu is never held over database IO.
	lifeMu             sync.Mutex
	conditions         map[routeID]*condition
	releasedHolds      map[routeID]releasedHold
	keyStates          map[routeID]*keyState
	providerRevisions  map[schemas.ModelProvider]string
	providerChecks     map[routeID]providerCheck
	pendingResets      map[routeID]uint64
	pendingDiagnostics map[routeID]pendingDiagnostic
	resetSequence      uint64
	incidents          map[routeID]*Incident
	revision           uint64
	probeSequence      uint64
	persistence        PersistenceStatus
	stateStore         *configstore.AdaptiveRoutingStore
	enabled            atomic.Bool
	startOnce          sync.Once
	stop               context.CancelFunc
	wg                 sync.WaitGroup
	config             configValue
	mu                 sync.Mutex
	routes             map[routeID]*route
	now                func() time.Time
	keys               func(context.Context, schemas.ModelProvider) ([]schemas.Key, error)
	providers          func(string) []schemas.ModelProvider
	refineModel        func(schemas.ModelProvider, string) (string, error)
	supports           func(schemas.ModelProvider, schemas.Key, string) bool
	eligible           func(schemas.ModelProvider, schemas.Key, schemas.RequestType, string) bool
}

func New(config Config) *Controller {
	c := &Controller{routes: make(map[routeID]*route), conditions: make(map[routeID]*condition), releasedHolds: make(map[routeID]releasedHold), keyStates: make(map[routeID]*keyState), incidents: make(map[routeID]*Incident), persistence: PersistenceStatus{Healthy: true}, now: time.Now}
	c.providerRevisions = make(map[schemas.ModelProvider]string)
	c.pendingResets = make(map[routeID]uint64)
	c.config.store(config)
	c.enabled.Store(true)
	return c
}

// SetCatalog is called once before the server accepts requests. The callbacks
// read the live native catalog and eligible configured key pool.
func (c *Controller) SetCatalog(providers func(string) []schemas.ModelProvider, keys func(context.Context, schemas.ModelProvider) ([]schemas.Key, error), supports func(schemas.ModelProvider, schemas.Key, string) bool, keyless ...func(schemas.ModelProvider) bool) {
	c.providers, c.keys, c.supports = providers, keys, supports
	if len(keyless) > 0 {
		c.keyless = keyless[0]
	}
}

func (c *Controller) Config() Config { return c.config.load() }
func (c *Controller) SetProviderExists(exists func(schemas.ModelProvider) bool) {
	c.providerExists = exists
}

// SetEligibility shares core's native request-specific credential admission.
func (c *Controller) SetEligibility(eligible func(schemas.ModelProvider, schemas.Key, schemas.RequestType, string) bool) {
	c.eligible = eligible
}

func (c *Controller) keyEligible(provider schemas.ModelProvider, key schemas.Key, w workload, model string) bool {
	if c.eligible != nil {
		return c.eligible(provider, key, w.RequestType, model)
	}
	return (key.Enabled == nil || *key.Enabled) && c.supports != nil && c.supports(provider, key, model)
}
func (c *Controller) Enabled() bool { return c.enabled.Load() }

// supportsRequest leaves the unparsed-body extension on upstream selection.
// Native parsed requests and streaming responses remain adaptive at any size.
func supportsRequest(ctx *schemas.BifrostContext) bool {
	largePayload, _ := ctx.Value(schemas.BifrostContextKeyLargePayloadMode).(bool)
	return !largePayload
}

func (c *Controller) Apply(config Config) error {
	if err := config.Validate(); err != nil {
		return err
	}
	c.config.store(config)
	c.enabled.Store(true)
	return nil
}

func (c *Controller) routeLocked(id routeID, name string, now time.Time) *route {
	if r := c.routes[id]; r != nil {
		r.KeyName = name
		return r
	}
	if len(c.routes) >= maxRoutes {
		var oldest *route
		for _, r := range c.routes {
			if r.Inflight == 0 && (oldest == nil || r.LastSeen.Before(oldest.LastSeen)) {
				oldest = r
			}
		}
		if oldest == nil {
			return nil
		}
		delete(c.routes, oldest.routeID)
		delete(c.pendingDiagnostics, oldest.routeID)
	}
	r := &route{routeID: id, KeyName: name, LastSeen: now}
	c.routes[id] = r
	return r
}

func (c *Controller) wholeKeyHoldLocked(id routeID, now time.Time) *condition {
	return c.conditions[routeID{Provider: id.Provider, KeyID: id.KeyID}]
}

func (c *Controller) holdLocked(id routeID, now time.Time) *condition {
	if whole := c.wholeKeyHoldLocked(id, now); whole != nil {
		return whole
	}
	return c.conditions[id]
}

func (c *Controller) weightLocked(id routeID, now time.Time) float64 {
	return c.keyWeightLocked(id, now, 0)
}

// SelectKey receives core's already filtered pool. Caller/rule pins keep
// native precedence; the affinity decorator limits session preferences to
// eligible keys and yields reserved recovery checks to this hook.
func (c *Controller) SelectKey(ctx *schemas.BifrostContext, keys []schemas.Key, provider schemas.ModelProvider, model string) (schemas.Key, error) {
	if len(keys) == 0 {
		return schemas.Key{}, fmt.Errorf("no eligible keys for %s/%s", provider, model)
	}
	if !c.enabled.Load() || !supportsRequest(ctx) {
		return keyselectors.WeightedRandom(ctx, keys, provider, model)
	}
	for _, key := range keys {
		c.syncKey(provider, key)
	}
	now := c.now()
	c.mu.Lock()
	reserved, hasReservation := ctx.Value(probeContextKey{}).(probeReservation)
	if hasReservation && !reserved.providerOnly && reserved.Provider == provider && reserved.Model == model {
		if c.reservationCurrentLocked(reserved, now) {
			for _, key := range keys {
				if key.ID == reserved.KeyID {
					c.mu.Unlock()
					return key, nil
				}
			}
		}
		c.cancelProbeLocked(reserved)
		ctx.ClearValue(probeContextKey{})
	}
	var due []routeID
	var recovering []*route
	for _, key := range keys {
		id := routeID{provider, model, key.ID}
		if h := c.holdLocked(id, now); h != nil && !h.HoldUntil.After(now) && !h.ProbeUntil.After(now) {
			due = append(due, id)
		} else if h == nil && c.config.load().RouteSelectionEnabled {
			if r := c.routes[id]; c.recoveryDueLocked(r, now) {
				recovering = append(recovering, r)
			}
		}
	}
	sort.SliceStable(recovering, func(i, j int) bool {
		a, b := recovering[i], recovering[j]
		if a.needsRecovery(now) != b.needsRecovery(now) {
			return a.needsRecovery(now)
		}
		return a.LastSeen.Before(b.LastSeen)
	})
	c.mu.Unlock()
	for _, id := range due {
		if c.reserveCondition(ctx, id) {
			for _, key := range keys {
				if key.ID == id.KeyID {
					return key, nil
				}
			}
		}
	}
	for _, r := range recovering {
		if c.reserveProbe(ctx, direction{provider: provider, model: model, recover: r}) {
			for _, key := range keys {
				if key.ID == r.KeyID {
					return key, nil
				}
			}
		}
	}
	c.mu.Lock()
	adaptive := c.config.load().RouteSelectionEnabled
	work := requestWorkload(ctx)
	baseline := 0.0
	if adaptive {
		for _, key := range keys {
			e := c.estimateLocked(routeID{provider, model, key.ID}, work, now, 0)
			if e.latency > 0 && e.weight > 0 && (baseline == 0 || e.latency < baseline) {
				baseline = e.latency
			}
		}
	}
	weight := func(key schemas.Key) float64 {
		id := routeID{provider, model, key.ID}
		if c.holdLocked(id, now) != nil {
			return 0
		}
		if !adaptive {
			return configuredWeight(key)
		}
		return c.estimateLocked(id, work, now, baseline).weight
	}
	selected := weightedKeyIndex(keys, weight)
	if selected < 0 && adaptive {
		// If transient failures exhaust adaptive weight, try the configured
		// weights without including a key that the provider refused.
		adaptive = false
		selected = weightedKeyIndex(keys, weight)
	}
	if selected < 0 {
		var earliest *condition
		unheld := 0
		for i, key := range keys {
			h := c.holdLocked(routeID{provider, model, key.ID}, now)
			if h == nil {
				unheld++
				if rand.IntN(unheld) == 0 {
					selected = i
				}
			} else if unheld == 0 && (earliest == nil || h.HoldUntil.Before(earliest.HoldUntil)) {
				earliest = h
				selected = i
			}
		}
		if unheld != 0 {
			c.mu.Unlock()
			return keys[selected], nil
		}
		// Hold membership and early admission use the same snapshot. Never
		// wait for the lifecycle writer while selecting a key.
		id := routeID{provider, model, keys[selected].ID}
		if !earliest.ProbeUntil.After(now) && c.lifeMu.TryLock() {
			c.admitConditionLocked(ctx, id, earliest, now)
			c.lifeMu.Unlock()
		}
		c.mu.Unlock()
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, "Every eligible key is held; native fail-open sends a real attempt.")
		return keys[selected], nil
	}
	key := keys[selected]
	c.mu.Unlock()
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, fmt.Sprintf("Selected key %s for %s/%s by %s; held keys were skipped.", key.Name, provider, model, map[bool]string{true: "observed health, relative latency and load", false: "configured weight"}[adaptive]))
	return key, nil
}

func configuredWeight(key schemas.Key) float64 {
	if key.Weight > 0 && !math.IsInf(key.Weight, 0) && !math.IsNaN(key.Weight) {
		return key.Weight
	}
	return 0
}

// weightedKeyIndex excludes zero-weight keys even if a float draw rounds to
// the end of the total. It returns -1 when no key has positive weight.
func weightedKeyIndex(keys []schemas.Key, weight func(schemas.Key) float64) int {
	total, maxWeight := 0.0, 0.0
	for _, key := range keys {
		w := weight(key)
		total += w
		maxWeight = max(maxWeight, w)
	}
	if total == 0 {
		return -1
	}
	scale := 1.0
	if math.IsInf(total, 1) {
		scale = 1 / maxWeight
		total = 0
		for _, key := range keys {
			total += weight(key) * scale
		}
	}
	draw := rand.Float64() * total
	selected := -1
	for i, key := range keys {
		w := weight(key) * scale
		if w == 0 {
			continue
		}
		selected = i
		draw -= w
		if draw < 0 {
			break
		}
	}
	return selected
}

// BeginProviderAttempt observes actual provider calls, including retries and
// streaming teardown. Direct caller credentials never enter managed-key health.
func (c *Controller) BeginProviderAttempt(ctx *schemas.BifrostContext, info schemas.ProviderAttemptInfo) schemas.ProviderAttempt {
	if lease, ok := ctx.Value(probeContextKey{}).(probeReservation); ok &&
		(lease.Provider != info.Provider || lease.Model != info.Model || !lease.providerOnly && lease.KeyID != info.KeyID) {
		c.mu.Lock()
		c.cancelProbeLocked(lease)
		c.mu.Unlock()
		ctx.ClearValue(probeContextKey{})
	}
	var providerProbe *probeReservation
	if lease, ok := ctx.Value(probeContextKey{}).(probeReservation); ok && lease.providerOnly {
		ctx.ClearValue(probeContextKey{})
		providerProbe = new(probeReservation)
		*providerProbe = lease
		// Every early return and a different actual route release admission.
		// A stale ticket never suppresses an otherwise current observation.
		defer func() {
			if providerProbe != nil {
				c.mu.Lock()
				c.finishProviderCheckLocked(*providerProbe, c.now())
				c.mu.Unlock()
			}
		}()
	}
	if !c.enabled.Load() || info.Model == "" || ctx.Value(schemas.BifrostContextKeyDirectKey) != nil || !supportsRequest(ctx) {
		return nil
	}
	c.mu.Lock()
	currentProvider := info.ProviderRevision == c.providerRevisions[info.Provider]
	c.mu.Unlock()
	if !currentProvider {
		return nil
	}
	keyless := info.KeyID == "" && c.keyless != nil && c.keyless(info.Provider)
	if info.KeyID == "" && !keyless {
		return nil
	}
	key := info.Key
	if key.ID == "" {
		key = schemas.Key{ID: info.KeyID}
		if c.keys != nil {
			if keys, err := c.keys(ctx, info.Provider); err == nil {
				for _, k := range keys {
					if k.ID == info.KeyID {
						key = k
						break
					}
				}
			}
		}
	}
	var accepted *keyState
	if !keyless {
		accepted = c.syncKeyState(info.Provider, key)
		if accepted == nil {
			return nil
		}
	}
	now := c.now()
	id := routeID{info.Provider, info.Model, info.KeyID}
	c.mu.Lock()
	defer c.mu.Unlock()
	if info.ProviderRevision != c.providerRevisions[info.Provider] {
		return nil
	}
	k := c.keyStates[routeID{Provider: id.Provider, KeyID: id.KeyID}]
	if !keyless && k != accepted {
		return nil
	}
	probeID := uint64(0)
	if lease, ok := ctx.Value(probeContextKey{}).(probeReservation); ok && lease.routeID == id {
		// Selection and dispatch are separate boundaries. Consume the ticket
		// once, checking its original identity before adopting current epochs.
		// Native retries in this context can then observe their own attempts.
		ctx.ClearValue(probeContextKey{})
		if !c.reservationCurrentLocked(lease, now) {
			return nil
		}
		probeID = lease.token
	}
	if keyless {
		k = c.keyLocked(id)
		k.revision = keylessRevision(info.ProviderRevision)
	}
	r := c.routeLocked(id, info.KeyName, now)
	if r == nil {
		return nil
	}
	r.KeyRevision = k.revision
	r.Inflight++
	r.LastSeen = now
	work := requestWorkload(ctx)
	if info.RequestType != "" {
		work.RequestType = info.RequestType
	}
	a := &attempt{controller: c, ctx: ctx, route: r, start: now, key: k, keyEpoch: k.epoch, modelEpoch: r.Epoch, probeID: probeID, providerRevision: info.ProviderRevision, workload: work, streaming: bifrost.IsStreamRequestType(work.RequestType)}
	if providerProbe != nil && providerProbe.Provider == id.Provider && providerProbe.Model == id.Model && c.reservationCurrentLocked(*providerProbe, now) {
		a.providerProbe = providerProbe
		providerProbe = nil
	}
	for _, scope := range []routeID{{Provider: id.Provider, KeyID: id.KeyID}, id} {
		if i := c.incidentLocked(scope); i != nil && i.State == "recovering" && r.Samples == 0 {
			r.Recovering = true
		}
	}
	if h := c.holdLocked(id, now); h != nil {
		a.holdID = h.ID
	}
	return a
}

type attempt struct {
	controller                    *Controller
	ctx                           *schemas.BifrostContext
	route                         *route
	start                         time.Time
	mu                            sync.Mutex
	done                          bool
	first                         time.Duration
	failure                       schemas.FailureClass
	retryAfter                    int64
	observed                      bool
	hasResponse                   bool
	ignore                        bool
	key                           *keyState
	keyEpoch, modelEpoch, probeID uint64
	holdID                        string
	providerRevision              string
	providerProbe                 *probeReservation
	workload                      workload
	streaming                     bool
}

func (a *attempt) Observe(result *schemas.BifrostResponse, err *schemas.BifrostError) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return
	}
	if err == nil {
		err = passthroughResponseError(result)
	}
	if result != nil {
		a.observed = true
		if !a.hasResponse && (!a.streaming && err == nil || a.streaming && hasOutput(result)) {
			now := a.controller.now()
			a.first = now.Sub(a.start)
			// Stream Latency can be inter-chunk time. First output is measured
			// from this attempt's start, never from a preceding metadata event.
			if !a.streaming {
				if extra := result.GetExtraFields(); extra != nil && extra.Latency > 0 {
					a.first = time.Duration(extra.Latency) * time.Millisecond
				}
			}
			a.hasResponse = true
			c := a.controller
			stateChanged := false
			c.mu.Lock()
			injected, _ := a.ctx.Value(schemas.BifrostContextKeyInjectedToolsExecuted).(bool)
			// An injected tool can hide the first model turn and spend time in
			// local/MCP execution before the next visible stream. That wall time
			// is not evidence that the upstream key became slower.
			if c.attemptCurrentLocked(a) && a.ctx.Err() == nil && a.failure == "" && (!a.streaming || !injected) {
				before := c.stateLocked(a.route, now)
				a.route.observeWorkload(a.workload, float64(a.first)/float64(time.Millisecond), now)
				stateChanged = before != c.stateLocked(a.route, now)
			}
			c.mu.Unlock()
			if stateChanged {
				// First output changes live health before End. Persist that change
				// through maintenance, without delaying the response on database IO.
				c.deferDiagnostic(a, requestID(a.ctx), now, true, a.route.KeyID != "")
			}
		}
	}
	if err != nil {
		failure := bifrost.ClassifyFailure(err)
		// A transport can report RequestTimedOut after the caller's own
		// deadline expires. Only an independently observed timeout is evidence
		// against the provider.
		if failure == schemas.FailureClassTimeout && a.ctx.Err() != nil {
			failure = schemas.FailureClassCancelled
		}
		ignore := err.IsBifrostError && failure == schemas.FailureClassUnknown
		// Cleanup can emit cancellation after a real upstream refusal. Keep
		// that refusal; the later caller/local event cannot undo its evidence.
		if a.failure == "" || failure != schemas.FailureClassCancelled && !ignore {
			a.failure = failure
			a.retryAfter = err.ExtraFields.RetryAfter
			a.ignore = ignore
		}
		a.observed = true
	}
}

func (a *attempt) End() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return
	}
	a.done = true
	now := a.controller.now()
	failure := a.failure
	// A caller's deadline or abandoned stream says nothing about this key.
	// It also cannot erase an upstream failure already observed before it.
	// Provider/first-token timeouts arrive as classified provider errors above.
	if a.ctx.Err() != nil && failure == "" {
		failure = schemas.FailureClassCancelled
	}
	if !a.observed || a.ignore {
		failure = schemas.FailureClassCancelled
	}
	a.controller.complete(a, failure, a.retryAfter, now)
}

func holdDuration(class schemas.FailureClass, failures int, retryAfter int64) time.Duration {
	var cap time.Duration
	switch class {
	case schemas.FailureClassCredential, schemas.FailureClassRegionBlocked:
		cap = 15 * time.Minute
	case schemas.FailureClassQuota, schemas.FailureClassModelAccess:
		cap = 5 * time.Minute
	case schemas.FailureClassModelGone:
		cap = 30 * time.Minute
	case schemas.FailureClassRateLimit:
		cap = 2 * time.Minute
	default:
		return 30 * time.Second
	}
	if retryAfter > 0 {
		return max(10*time.Second, time.Duration(min(retryAfter, int64((24*time.Hour)/time.Millisecond)))*time.Millisecond)
	}
	return time.Duration(float64(min(30*time.Second*time.Duration(1<<min(max(0, failures-1), 12)), cap)) * (0.9 + rand.Float64()*0.2))
}

func (c *Controller) complete(a *attempt, failure schemas.FailureClass, retryAfter int64, now time.Time) {
	r := a.route
	c.mu.Lock()
	if a.providerProbe != nil {
		c.finishProviderCheckLocked(*a.providerProbe, now)
	}
	r.Inflight--
	if !c.attemptCurrentLocked(a) {
		c.mu.Unlock()
		return
	}
	r.LastSeen = now
	if r.ProbeID == a.probeID && a.probeID != 0 {
		// End admission, retaining the generation to reject older outcomes.
		r.ProbeUntil = time.Time{}
	}
	if failure == schemas.FailureClassCancelled || failure == schemas.FailureClassCallerFault {
		c.mu.Unlock()
		if a.holdID != "" {
			c.completeConditions(a, failure, retryAfter, now)
		}
		return
	}
	// Ordinary traffic also supplies a fresh provider observation. Extend an
	// existing cooldown without creating admission state for healthy providers.
	providerID := routeID{Provider: r.Provider, Model: r.Model}
	if check, exists := c.providerChecks[providerID]; exists && check.token == 0 {
		c.providerChecks[providerID] = providerCheck{until: now.Add(recoveryInterval)}
	}
	before := c.stateLocked(r, now)
	cooldownElapsed := !r.FailedUntil.IsZero() && !r.failed(now)
	r.Samples++
	sample := 0.0
	if failure != "" {
		sample = 1
	}
	if r.Samples == 1 {
		r.ErrorRate = sample
	} else {
		r.ErrorRate += decay * (sample - r.ErrorRate)
	}
	if failure == "" {
		r.Consecutive = 0
		r.Recoveries++
		r.FailedUntil = time.Time{}
		if r.Recoveries >= 5 {
			r.Recovering = false
			r.FailureClass = ""
		}
	} else {
		r.Consecutive++
		r.Recoveries = 0
		r.FailureClass = failure
		if (!failure.IsPerKey() || r.KeyID == "") && r.Consecutive >= 3 {
			r.FailedUntil = now.Add(recoveryInterval)
			r.Recovering = true
		}
	}
	after := c.stateLocked(r, now)
	// A real outcome may arrive after expiry but before maintenance records
	// the transition. Capture expiry before a success clears FailedUntil.
	incidentNeedsUpdate := cooldownElapsed
	scopes := [3]routeID{r.routeID, {Provider: r.Provider, KeyID: r.KeyID}, {Provider: r.Provider, Model: r.Model}}
	for _, scope := range scopes {
		if i := c.incidents[scope]; i != nil {
			// A model's history must match its own state. Whole-key and provider
			// incidents aggregate several models/keys and can legitimately differ.
			incidentNeedsUpdate = incidentNeedsUpdate || i.Status == "waiting_for_traffic" || scope == r.routeID && i.State != after
			i.LastSeen = now
			if request := requestID(a.ctx); request != "" {
				i.LastRequestID = request
			}
		}
	}
	keyName := r.KeyName
	c.mu.Unlock()
	if r.KeyID != "" && (failure.IsPerKey() || a.holdID != "") {
		c.completeConditions(a, failure, retryAfter, now)
	}
	if before != after || incidentNeedsUpdate {
		c.updateHealthIncident(a, requestID(a.ctx), now)
	}
	if r.KeyID != "" && (before != after || incidentNeedsUpdate || failure.IsPerKey() || a.holdID != "") {
		c.updateProviderIncident(a, requestID(a.ctx), now)
	}
	if failure != "" {
		a.ctx.AppendRoutingEngineLog(schemas.RoutingEngineLoadbalancing, schemas.LogLevelInfo, fmt.Sprintf("Attempt on %s/%s key %s failed as %s.", r.Provider, r.Model, keyName, failure))
	}
}

func (c *Controller) stateLocked(r *route, now time.Time) string {
	switch {
	case c.holdLocked(r.routeID, now) != nil:
		return "held"
	case r.failed(now):
		return "failed"
	case r.recovering():
		return "recovering"
	case r.Samples == 0:
		return "unknown"
	case r.ErrorRate > 0.05 || r.latencyRatio(now) >= degradedLatencyRatio:
		return "degraded"
	}
	return "healthy"
}

func (c *Controller) statusLocked(r *route, now time.Time) RouteStatus {
	load := 1 / (1 + float64(max(0, r.Inflight)))
	score := r.healthWeight() * latencyFactor(r.latencyRatio(now)) * load
	if c.holdLocked(r.routeID, now) != nil || r.failed(now) {
		score = 0
	}
	status := RouteStatus{Provider: r.Provider, Model: r.Model, KeyID: r.KeyID, KeyName: r.KeyName, State: c.stateLocked(r, now), Score: 100 * score, Samples: r.Samples, ErrorRate: r.ErrorRate, LatencyMS: r.LatencyMS, LatencySamples: r.LatencySamples, LoadFactor: load, Inflight: r.Inflight, LastSeen: r.LastSeen, FailureClass: r.FailureClass}
	if h := c.holdLocked(r.routeID, now); h != nil {
		status.applyHold(h, now)
	} else {
		status.CheckInProgress = r.ProbeID != 0 && r.ProbeUntil.After(now)
		if incident := c.incidents[r.routeID]; incident != nil {
			status.IncidentID = incident.ID
		}
	}
	return status
}

func (status *RouteStatus) applyHold(h *condition, now time.Time) {
	until := h.HoldUntil
	status.HoldUntil = &until
	status.FailureClass = h.HoldClass
	status.CheckInProgress = h.ProbeID != 0 && h.ProbeUntil.After(now)
	status.IncidentID = h.IncidentID
	status.ConditionID = h.ID
	status.HoldScope = "key"
	if h.Model != "" {
		status.HoldScope = "key_model"
	}
}

func (c *Controller) Status() []RouteStatus {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([]RouteStatus, 0, len(c.routes)+len(c.conditions))
	seen := make(map[routeID]bool)
	// This is a health summary, independent of the next request's workload.
	// Selection additionally compares only matching workloads in its own pool.
	for id, r := range c.routes {
		result = append(result, c.statusLocked(r, now))
		seen[id] = true
		if c.wholeKeyHoldLocked(id, now) != nil {
			seen[routeID{Provider: id.Provider, KeyID: id.KeyID}] = true
		}
	}
	for id, h := range c.conditions {
		if !seen[id] {
			status := RouteStatus{Provider: id.Provider, Model: id.Model, KeyID: id.KeyID, KeyName: h.KeyName, State: "held", LastSeen: h.HeldAt}
			status.applyHold(h, now)
			result = append(result, status)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.Provider != b.Provider {
			return a.Provider < b.Provider
		}
		if a.Model != b.Model {
			return a.Model < b.Model
		}
		return a.KeyID < b.KeyID
	})
	return result
}
