package bifrost

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// Session state keeps a request that carries a session id on what served that session before.
// The session id is chosen by the caller, so two callers can send the same one; every piece of
// session state is therefore keyed under who the request's grant identity attributes it to,
// the virtual key and user, or under the deployment as a whole when neither is known. State
// lives in the schemas.KVStore the Bifrost instance was given, so it is shared wherever that
// store is.

const (
	sessionStateKeyPrefix = "session:v2:"

	// SessionStateKindRoute is the state kind of a session's route binding: the provider and
	// model that served the session for what the caller asked for.
	SessionStateKindRoute = "route"
	// SessionStateKindKey is the state kind of a session's key binding within one provider and
	// model.
	SessionStateKindKey = "key"

	// sessionAffinityResolvedKey is where the shipped affinity remembers, for the life of one
	// request, what it settled at resolve time, so that the outcome can tell a move from a bind
	// that lost a race.
	sessionAffinityResolvedKey schemas.BifrostContextKey = "bifrost-session-affinity-resolved"
)

// sessionResolution is what sessionAffinity settled for a request before it was dispatched.
type sessionResolution struct {
	route              string // the route binding the request followed, as routeString spells it
	routeVersion       uint64
	keyRoute           schemas.Route // the route ResolveKey answered for
	keyID              string        // the key binding the request followed on keyRoute
	keyVersion         uint64
	lastModelKey       string
	lastModelVersion   uint64
	borrowed           bool          // a first continuation on a different model followed the prior model's key
	reselectKey        bool          // the primary refused and an untried alternative remains
	fallbackKeyRoute   schemas.Route // the last fallback's binding was observed, not followed
	fallbackKeyVersion uint64
	reference          storedPlacement // exact owner of an earlier response or tool turn
	referenceTarget    schemas.Route   // offered model on the provider that holds the state
	referenceKey       string
	referenceVersion   uint64
	scope              replayScope // fixed before selecting the route or arming a fallback timer
	unavailable        bool        // a referenced placement is no longer offered
	local              bool        // a plugin answered without dispatch
}

// sessionAffinity is the session affinity Bifrost ships, installed when the configuration
// registers none. It knows nothing beyond what requests show it: a session stays on the
// provider that last served it, when routing still offers that provider, and on the key that
// last served it within a provider, while that key stays eligible. Bindings are written when
// a request is served, so a fallback that served becomes the session's new home and a key that
// only ever failed is never bound. Outcomes update the version the request observed;
// a late result cannot undo a concurrent session move or successful refresh.
type sessionAffinity struct {
	kv     schemas.KVStore
	logger schemas.Logger
}

// NewSessionAffinity builds the affinity Bifrost ships over kv, the one Init installs when the
// configuration registers none. It is returned as the interface so a deployment that registers
// its own can embed it and delegate: decide first from what it knows, then let this one keep
// the bindings. Without a store it declines every request. The logger may not be nil.
func NewSessionAffinity(kv schemas.KVStore, logger schemas.Logger) schemas.SessionAffinity {
	return &sessionAffinity{kv: kv, logger: logger}
}

// ResolveRoute implements schemas.SessionAffinity: for a request that left the provider to
// routing, the route that last served the session for that model, provider and model together,
// moves to the front of the chain when the chain offers it. A request that named its provider
// is left as it is.
func (a *sessionAffinity) ResolveRoute(ctx *schemas.BifrostContext, requested schemas.Route, chain []schemas.Route) []schemas.Route {
	if a == nil || ctx == nil {
		return chain
	}
	if len(chain) == 0 {
		return chain
	}
	// A caller that named the provider is asking for it, not for whatever served the session
	// last. Such a request is never reordered; only its key within that provider is the
	// session's to keep.
	if requested.Provider != "" {
		return chain
	}
	var key, bound string
	var version uint64
	if a.kv != nil && schemas.IsSessionAffinityActive(ctx) {
		key = SessionStateKey(ctx, SessionStateKindRoute, string(requested.Provider), requested.Model)
		bound, version = a.binding(key)
	}
	r, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	if r.reference.Provider != "" {
		bound = RouteStateValue(r.referenceTarget)
	}
	if bound == "" {
		return chain
	}
	boundRoute, ok := ParseRouteState(bound)
	if !ok {
		// Nothing can follow a binding that names no route, and keeping it would refuse the
		// next served request's first-writer bind until it expired.
		a.forget(key, version, "unreadable route binding")
		return chain
	}
	// A binding names a route, provider and model together, and only that route counts as the
	// session's. A chain offering the provider on another model does not offer it: following the
	// provider alone would move a session bound to vertex/opus-4-8 onto a vertex/opus-4-7
	// fallback entry, an older model than the primary routing proposed, and keep it there.
	// Rules may offer the same model twice with different pins. Prefer
	// the route that can use this response's key while it is offered.
	at := -1
	for i, route := range chain {
		if route.Provider != boundRoute.Provider || route.Model != boundRoute.Model {
			continue
		}
		if at < 0 {
			at = i
		}
		if route.KeyID == "" || r.reference.KeyID == "" || route.KeyID == r.reference.KeyID {
			at = i
			break
		}
	}
	if at < 0 {
		if r.scope == placedInput {
			a.remember(ctx, func(r *sessionResolution) { r.unavailable = true })
			return chain
		}
		// The chain is what this request may use, so a binding outside it is stale. Dropping it
		// lets the next served request bind afresh and the session converge there, instead of
		// scattering across routing's picks until the binding expires.
		a.forget(key, version, fmt.Sprintf("route binding to %s", bound))
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Session was last served by %s for %s, which this request cannot use, so the routing decision stands and the session rebinds on its next served request", bound, requested.Model))
		// Refusing a stale binding, and dropping it, is as much a decision as following one: the
		// engine is listed so a trail entry is never attributed to an engine the request does not
		// record. The paths that write no entry, an unreadable binding and no binding at all, stay
		// silent at both levels.
		schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
		return chain
	}
	a.remember(ctx, func(r *sessionResolution) {
		r.route = RouteStateValue(chain[at])
		r.routeVersion = version
	})
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
	if at == 0 {
		// The session and routing agree, so the chain is left as it is. Say so anyway: a trail that
		// falls silent here cannot be told apart from one where the session was never consulted,
		// and the key level below reports every reuse whether or not it changed anything.
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Session stays on %s for %s, which routing also proposed", bound, requested.Model))
		return chain
	}
	resolved := make([]schemas.Route, 0, len(chain))
	resolved = append(resolved, chain[at])
	resolved = append(resolved, chain[:at]...)
	resolved = append(resolved, chain[at+1:]...)
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Session stays on %s for %s; routing proposed %s", bound, requested.Model, RouteStateValue(chain[0])))
	return resolved
}

// ResolveKey implements schemas.SessionAffinity: the key that last served the session on this
// provider and model is used while it is still eligible. Only the primary provider of a
// request answers from a binding; a fallback provider serves because the primary could not,
// and what it serves with is settled by the outcome. A pool of one key has nothing to choose, so
// it never answers from a binding; a binding to a key that left the pool is still dropped there,
// as from a larger pool, so the key coming back does not take the session back.
func (a *sessionAffinity) ResolveKey(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string, eligible []schemas.Key) (schemas.Key, bool) {
	if a == nil || a.kv == nil || ctx == nil || len(eligible) == 0 {
		return schemas.Key{}, false
	}
	key := SessionStateKey(ctx, SessionStateKindKey, string(provider), model)
	boundID, version := a.binding(key)
	if fallbackIndex, _ := ctx.Value(schemas.BifrostContextKeyFallbackIndex).(int); fallbackIndex > 0 {
		// Fallbacks choose freely, but may replace only the binding that preceded
		// their attempt. A concurrent success may already have moved it elsewhere.
		a.remember(ctx, func(r *sessionResolution) {
			r.fallbackKeyRoute = schemas.Route{Provider: provider, Model: model}
			r.fallbackKeyVersion = version
		})
		return schemas.Key{}, false
	}
	resolved, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	if resolved.reference.Provider != "" {
		boundID = resolved.reference.KeyID
	} else if model != "" {
		// Keep only a pointer. Removing the old model's binding must also
		// remove its influence on future switches.
		resolved.lastModelKey = SessionStateKey(ctx, "last-model", string(provider))
		previous, v := a.binding(resolved.lastModelKey)
		resolved.lastModelVersion = v
		if resolved.scope != portableInput && len(eligible) > 1 && previous != "" && previous != model &&
			!slices.ContainsFunc(eligible, func(k schemas.Key) bool { return k.ID == boundID }) {
			if prior, _ := a.binding(SessionStateKey(ctx, SessionStateKindKey, string(provider), previous)); prior != "" {
				boundID, resolved.borrowed = prior, true
			}
		}
		ctx.SetValue(sessionAffinityResolvedKey, resolved)
	}
	if boundID == "" || (len(eligible) == 1 && eligible[0].ID == boundID && !IsPlacedReplay(ctx)) {
		return schemas.Key{}, false
	}
	for _, candidate := range eligible {
		if candidate.ID != boundID {
			continue
		}
		a.remember(ctx, func(r *sessionResolution) {
			r.keyRoute = schemas.Route{Provider: provider, Model: model}
			r.keyID = candidate.ID
			r.keyVersion = version
		})
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Session reused key %s for %s/%s", candidate.Name, provider, model))
		schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
		return candidate, len(eligible) > 1
	}
	// A replacement key can have access to the same history. Only a
	// successful continuation may replace the preference we observed.
	if IsPlacedReplay(ctx) {
		a.remember(ctx, func(r *sessionResolution) {
			r.keyRoute = schemas.Route{Provider: provider, Model: model}
			r.keyVersion = version
		})
	} else {
		a.forget(key, version, fmt.Sprintf("ineligible key binding on %s/%s", provider, model))
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("The key this session last used for %s/%s is no longer eligible, so one is being picked", provider, model))
	return schemas.Key{}, false
}

// A cached answer has no serving route, even if a previous attempt on
// this context selected a key. Only mark a successful short circuit.
func markLocalAnswer(ctx *schemas.BifrostContext) {
	if schemas.IsSessionAffinityActive(ctx) || ctx.Value(schemas.BifrostContextKeyHTTPRequestType) == schemas.WebSocketResponsesRequest {
		r, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
		r.local = true
		ctx.SetValue(sessionAffinityResolvedKey, r)
	}
}

// IsLocalAnswer distinguishes a plugin answer from a turn that consumed a provider attempt.
func IsLocalAnswer(ctx *schemas.BifrostContext) bool {
	r, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	return r.local
}

// IsPlacedReplay protects both signed input and references from history edits
// and local answers. Only placedInput requires the original route.
func IsPlacedReplay(ctx *schemas.BifrostContext) bool {
	resolved, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	return resolved.scope != portableInput
}

// Save primary evidence before a fallback replaces the attempt trail.
// This never grants a retry. Only the next turn can make a fresh pick.
func recordSessionRefusal(ctx *schemas.BifrostContext, poolSize int, err *schemas.BifrostError) {
	if index, _ := ctx.Value(schemas.BifrostContextKeyFallbackIndex).(int); index > 0 || hasWorkToPreserve(ctx, err) || cancelledByCaller(err) {
		return
	}
	r, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	trail, _ := ctx.Value(schemas.BifrostContextKeyAttemptTrail).([]schemas.KeyAttemptRecord)
	if len(trail) == 0 || trail[0].KeyID != r.keyID {
		return
	}
	first := trail[0]
	// A terminal Responses object has no HTTP failure in the retry loop.
	if len(trail) == 1 && first.FailureClass == "" && !err.IsBifrostError {
		first.FailureClass, first.StatusCode = ClassifyFailure(err), err.StatusCode
	}
	if !first.FailureClass.IsPerKey() &&
		!(first.FailureClass == schemas.FailureClassTransient && first.StatusCode != nil && *first.StatusCode >= 500) {
		return
	}
	tried := make(map[string]bool)
	for _, attempt := range trail {
		tried[attempt.KeyID] = true
	}
	if len(tried) < poolSize {
		r.reselectKey = true
		ctx.SetValue(sessionAffinityResolvedKey, r)
	}
}

// Observe updates the binding the request actually followed. A stored
// response has a separate preference from the latest turn of its session.
func (a *sessionAffinity) Observe(ctx *schemas.BifrostContext, requested schemas.Route, outcome schemas.RouteOutcome) {
	if a == nil || a.kv == nil || ctx == nil {
		return
	}
	ttl := sessionTTLFromContext(ctx)
	resolved, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)

	if resolved.local || cancelledByCaller(outcome.Err) {
		return
	}
	// A real refusal on B can retire the cross-model suggestion, never
	// A's working key. A late failure cannot clear a newer success.
	if resolved.borrowed && resolved.keyID != "" && outcome.Served == nil {
		if !hasWorkToPreserve(ctx, outcome.Err) && (resolved.reselectKey || historyRefused(outcome.Err)) {
			a.forget(resolved.lastModelKey, resolved.lastModelVersion, "prior model")
		}
		return
	}
	if outcome.Served == nil && resolved.scope != portableInput && (!resolved.reselectKey || outcome.Err == nil || hasWorkToPreserve(ctx, outcome.Err)) {
		return
	}
	if resolved.referenceKey != "" && !outcome.DirectKey {
		// A successful continuation can establish an unknown branch after
		// a restart. A refusal can only clear its credential, never the route.
		owner := resolved.reference
		if outcome.Served != nil && owner.Provider == "" {
			owner = storedPlacement{Route: *outcome.Served, RequestedModel: requested.Model}
		}
		if owner.Provider != "" {
			owner.KeyID = outcome.KeyID
			if raw, err := sonic.MarshalString(owner); err == nil {
				a.settle(resolved.referenceKey, raw, "", resolved.referenceVersion, ttl)
			}
			return
		}
	}
	if resolved.reference.Provider != "" {
		return
	}
	if resolved.keyID != "" && (outcome.Served == nil || *outcome.Served != resolved.keyRoute) {
		if a.forget(SessionStateKey(ctx, SessionStateKindKey, string(resolved.keyRoute.Provider), resolved.keyRoute.Model), resolved.keyVersion, fmt.Sprintf("key binding to %s on %s/%s", resolved.keyID, resolved.keyRoute.Provider, resolved.keyRoute.Model)) {
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("The key this session followed for %s/%s failed, so the session forgets it and a key is picked normally next time", resolved.keyRoute.Provider, resolved.keyRoute.Model))
		}
	}
	if outcome.Served == nil {
		if resolved.scope == portableInput && resolved.route != "" && requested.Provider == "" {
			if a.forget(SessionStateKey(ctx, SessionStateKindRoute, string(requested.Provider), requested.Model), resolved.routeVersion, fmt.Sprintf("route binding to %s", resolved.route)) {
				ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("The provider this session followed for %s failed, so the session forgets it and the next request follows the routing decision", requested.Model))
			}
		}
		return
	}
	served := *outcome.Served

	// Only a request that left the provider to routing binds a route; one that named it has
	// nothing to remember at that level, even when a fallback served.
	if requested.Provider == "" {
		routeKey := SessionStateKey(ctx, SessionStateKindRoute, string(requested.Provider), requested.Model)
		if outcome.DirectKey && outcome.Fallback {
			// Binding the fallback would put it first on the next request, and send the caller's
			// key to a provider it may not be for. A binding the request followed did not serve,
			// so it is dropped as for a failure, and the next request follows the routing decision.
			if resolved.route != "" {
				a.forget(routeKey, resolved.routeVersion, fmt.Sprintf("route binding to %s", resolved.route))
			}
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Fallback %s served %s without the caller's own key, so the session does not bind to it and the next request follows the routing decision", RouteStateValue(served), requested.Model))
			schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
		} else {
			a.settle(routeKey, RouteStateValue(served), resolved.route, resolved.routeVersion, ttl)
		}
	}
	if outcome.KeyID != "" {
		key := SessionStateKey(ctx, SessionStateKindKey, string(served.Provider), served.Model)
		followed := ""
		var version uint64
		if outcome.Fallback && resolved.fallbackKeyRoute == served {
			version = resolved.fallbackKeyVersion
		} else if resolved.keyRoute == served {
			followed = resolved.keyID
			version = resolved.keyVersion
		}
		if a.settle(key, outcome.KeyID, followed, version, ttl) {
			if outcome.Fallback && served.Model != "" {
				// A fallback can seed an absent preference, never supersede a newer primary.
				a.settle(SessionStateKey(ctx, "last-model", string(served.Provider)), served.Model, "", 0, ttl)
			} else if resolved.lastModelKey != "" {
				a.settle(resolved.lastModelKey, served.Model, "", resolved.lastModelVersion, ttl)
			}
		}
	}
}

// settle updates only the version this request saw. The first outcome wins
// among overlapping requests; a late outcome cannot move, delete or revive it.
// A successful refresh also advances the version, protecting it from an older failure.
func (a *sessionAffinity) settle(key, value, followed string, version uint64, ttl time.Duration) bool {
	changed, err := a.kv.CompareAndSwap(key, version, value, ttl)
	if err != nil {
		a.logger.Warn("error binding session to %s: %s", value, err.Error())
		return false
	}
	if changed && followed != "" && followed != value {
		a.logger.Debug("session moved from %s to %s", followed, value)
	}
	return changed
}

// cancelledByCaller reports whether the request ended because the caller abandoned it, which
// core records as schemas.RequestCancelled, as opposed to a deadline (schemas.RequestTimedOut).
func cancelledByCaller(err *schemas.BifrostError) bool {
	return err != nil && err.Error != nil && err.Error.Type != nil && *err.Error.Type == schemas.RequestCancelled
}

// forget retires only the binding this request observed.
func (a *sessionAffinity) forget(key string, version uint64, what string) bool {
	if a.kv == nil || key == "" {
		return false
	}
	changed, err := a.kv.CompareAndSwap(key, version, nil, 0)
	if err != nil {
		a.logger.Warn("error dropping failed session %s: %s", what, err.Error())
	}
	return changed
}

func (a *sessionAffinity) binding(key string) (string, uint64) {
	raw, version, err := a.kv.GetWithVersion(key)
	if err != nil {
		return "", 0
	}
	value, _ := sessionStateValue(raw)
	return value, version
}

// remember records part of what this request resolved, for Observe.
func (a *sessionAffinity) remember(ctx *schemas.BifrostContext, update func(*sessionResolution)) {
	resolution, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	update(&resolution)
	ctx.SetValue(sessionAffinityResolvedKey, resolution)
}

// RouteStateValue spells a route as a route binding stores it. Provider names carry no slash,
// so the first one separates the provider from the model.
func RouteStateValue(route schemas.Route) string {
	return string(route.Provider) + "/" + route.Model
}

// ParseRouteState reads a route back from what RouteStateValue wrote. ok is false when the
// value names no provider.
func ParseRouteState(value string) (schemas.Route, bool) {
	provider, model, found := strings.Cut(value, "/")
	if !found || provider == "" {
		return schemas.Route{}, false
	}
	return schemas.Route{Provider: schemas.ModelProvider(provider), Model: model}, true
}

type storedPlacement struct {
	schemas.Route
	RequestedModel string
}

// An explicit model switch can use the same project's state. Preserve the
// provider and the new target. Changing an alias's destination is not a switch.
func (p storedPlacement) target(requested string, req *schemas.BifrostRequest) schemas.Route {
	if p.Provider == "" || p.RequestedModel == "" || p.RequestedModel == requested {
		return p.Route
	}
	provider, model, fallbacks := req.GetRequestFields()
	// The catalog can spell the same model differently on each provider.
	// An arbitrary backup offered by the caller is not an alias.
	if req.PrimaryInferred && provider != p.Provider {
		for _, fb := range fallbacks {
			if fb.Inferred && fb.Provider == p.Provider {
				model = fb.Model
				break
			}
		}
	}
	p.Model = model
	return p.Route
}

// A session can branch. A later turn on B does not move a response stored on A.
// Remember only stored IDs in the existing scoped, expiring session store. No
// wire content or secret is retained. The route still needs current admission.
func (bifrost *Bifrost) rememberStoredResponse(ctx *schemas.BifrostContext, model string, served schemas.Route, reply *schemas.BifrostResponsesResponse) {
	if reply == nil || reply.Store == nil || !*reply.Store || !nonempty(reply.ID) || reply.Error != nil ||
		!schemas.IsSessionAffinityActive(ctx) || bifrost.kvStore == nil || served.Provider == "" {
		return
	}
	if _, direct := ctx.Value(schemas.BifrostContextKeyDirectKey).(schemas.Key); direct {
		return
	}
	if IsLocalAnswer(ctx) {
		return
	}
	owner, err := sonic.MarshalString(storedPlacement{Route: served, RequestedModel: model})
	if err == nil {
		_, err = bifrost.kvStore.SetNXWithTTL(SessionStateKey(ctx, "response", *reply.ID), owner, sessionTTLFromContext(ctx))
	}
	if err != nil {
		bifrost.logger.Warn("could not remember stored response placement: %v", err)
	}
}

func (bifrost *Bifrost) storedResponseOwner(ctx *schemas.BifrostContext, model string, req *schemas.BifrostRequest) sessionResolution {
	// A store:false ID is scoped to the live socket, even for a client
	// without a session header. Never publish this placement to shared state.
	if pref, _ := ctx.Value(schemas.BifrostContextKeyWebSocketPreference).(schemas.WebSocketKeyPreference); pref.SocketOnly != nil {
		return sessionResolution{reference: storedPlacement{Route: *pref.SocketOnly, RequestedModel: pref.RequestedModel}}
	}
	if bifrost.kvStore == nil || !schemas.IsSessionAffinityActive(ctx) {
		return sessionResolution{}
	}
	var id *string
	var conversation *schemas.ResponsesResponseConversation
	switch {
	case req.ResponsesRequest != nil && req.ResponsesRequest.Params != nil:
		id, conversation = req.ResponsesRequest.Params.PreviousResponseID, req.ResponsesRequest.Params.Conversation
	case req.CompactionRequest != nil:
		id = req.CompactionRequest.PreviousResponseID
	case req.CountTokensRequest != nil && req.CountTokensRequest.Params != nil:
		id, conversation = req.CountTokensRequest.Params.PreviousResponseID, req.CountTokensRequest.Params.Conversation
	}
	kind := "response"
	if !nonempty(id) && conversation != nil {
		kind, id = "conversation", conversation.ResponsesResponseConversationStr
		if c := conversation.ResponsesResponseConversationStruct; c != nil {
			id = &c.ID
		}
	}
	if !nonempty(id) {
		return sessionResolution{}
	}
	key := SessionStateKey(ctx, kind, *id)
	value, version, err := bifrost.kvStore.GetWithVersion(key)
	var owner storedPlacement
	if raw, ok := sessionStateValue(value); err == nil && ok && sonic.UnmarshalString(raw, &owner) == nil {
		return sessionResolution{reference: owner, referenceKey: key, referenceVersion: version}
	}
	// Older deployments addressed stored replies by model as well as ID.
	// Read that address only on a miss. Observe writes the new one on success.
	if kind == "response" && model != "" {
		if raw, ok := SessionStateString(bifrost.kvStore, SessionStateKey(ctx, kind, model, *id)); ok && sonic.UnmarshalString(raw, &owner.Route) == nil {
			owner.RequestedModel = model
			return sessionResolution{reference: owner, referenceKey: key}
		}
	}
	return sessionResolution{referenceKey: key}
}

// resolveSessionRoute asks the session affinity to settle the chain the routing hooks
// produced for req and applies its answer: the first route becomes the primary, the rest its
// fallbacks. A request no hook could route is left for validation to refuse.
func (bifrost *Bifrost) resolveSessionRoute(ctx *schemas.BifrostContext, requested schemas.Route, req *schemas.BifrostRequest) *schemas.BifrostError {
	// A context can carry what an earlier request on it followed. It is forgotten before anything
	// else, so whichever way this request goes, including the returns below that never ask the
	// affinity, Observe cannot take the earlier request's choices for this one's.
	ctx.ClearValue(sessionAffinityResolvedKey)
	if scope := sessionReplayScope(ctx, req); scope != portableInput {
		resolved := bifrost.storedResponseOwner(ctx, requested.Model, req)
		resolved.referenceTarget = resolved.reference.target(requested.Model, req)
		resolved.scope = scope
		ctx.SetValue(sessionAffinityResolvedKey, resolved)
	}
	bifrost.applySessionRoute(ctx, requested, req)
	resolved, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	provider, model, fallbacks := req.GetRequestFields()
	target := resolved.referenceTarget
	if resolved.unavailable || target.Provider != "" && (target.Provider != provider || target.Model != model) {
		return providerUtils.NewBifrostBadRequestError("The route that served this session is unavailable for its stored history. " + resumeHistory)
	}
	if resolved.scope != portableInput && len(fallbacks) != 0 {
		pin, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
		name, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyName).(string)
		pin = strings.TrimSpace(pin)
		named := strings.TrimSpace(name) != ""
		if pin == "" && named {
			pin = bifrost.callerKeyID(ctx, provider)
		}
		_, direct := ctx.Value(schemas.BifrostContextKeyDirectKey).(schemas.Key)
		seen := map[string]bool{pin: true}
		var compatible []schemas.Fallback
		for _, fb := range fallbacks {
			if fb.Inferred {
				continue
			}
			if fb.Provider != provider || fb.Model != model {
				if resolved.scope == signedInput {
					compatible = append(compatible, fb)
				}
				continue
			}
			// Without a pin, core already walks this pool. A second walk
			// would forget which credentials refused this history.
			key := strings.TrimSpace(fb.KeyID)
			if (pin != "" || named || direct) && key != "" && !seen[key] {
				seen[key] = true
				compatible = append(compatible, fb)
			}
		}
		if len(compatible) != len(fallbacks) {
			req.SetFallbacks(compatible)
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, "Kept only configured fallbacks compatible with the supplied history.")
		}
	}
	return nil
}

func (bifrost *Bifrost) applySessionRoute(ctx *schemas.BifrostContext, requested schemas.Route, req *schemas.BifrostRequest) {
	pref, _ := ctx.Value(schemas.BifrostContextKeyWebSocketPreference).(schemas.WebSocketKeyPreference)
	active := schemas.IsSessionAffinityActive(ctx) || pref.SocketOnly != nil
	field := genAIContextField(ctx, responseInput(req))
	if !active {
		// A request that carries a session but switched affinity off is routed as if it had none.
		// Say so: the session id is on the log record either way, so a trail that stayed silent
		// here reads as though affinity was consulted and had nothing to add.
		if sessionIDFromContext(ctx) != "" {
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Request carries a session but asked not to follow it, so the routing decision stands for %s", requested.Model))
		}
		if field == "" {
			return
		}
	}
	provider, model, fallbacks := req.GetRequestFields()
	if provider == "" {
		return
	}
	// A key the caller pinned belongs to one provider. When that provider heads the chain, the
	// request names it as firmly as a provider-prefixed model does, and the session does not move it:
	// the promoted provider has no such key, so that attempt would fail at key selection and the
	// fallback would run without the pin. A pin on another provider's key is left to the session,
	// which may well be moving the request to that provider.
	if bifrost.callerPinsKeyOf(ctx, provider) {
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Request pins the caller's key on %s, so the session keeps the routing decision for %s", provider, requested.Model))
		return
	}
	// Every route carries the key pinned for it: the primary's is the routing pin
	// RunPreRequestHooks committed, each fallback's is its own. A pin names a key of one
	// provider, so it must follow that provider through the reorder: looked up among another
	// provider's keys it can only fail, and the attempt would die before the provider was called.
	primaryKeyPin := routingKeyPinFromContext(ctx)
	chain := make([]schemas.Route, 0, 1+len(fallbacks))
	chain = append(chain, schemas.Route{Provider: provider, Model: model, KeyID: primaryKeyPin})
	for _, fallback := range fallbacks {
		chain = append(chain, schemas.Route{Provider: fallback.Provider, Model: fallback.Model, KeyID: strings.TrimSpace(fallback.KeyID)})
	}
	resolved := chain
	if active {
		resolved = bifrost.sessionAffinity.ResolveRoute(ctx, requested, chain)
	}
	if _, direct := ctx.Value(schemas.BifrostContextKeyDirectKey).(schemas.Key); field != "" && !direct && len(resolved) > 1 {
		if i := slices.IndexFunc(resolved, func(route schemas.Route) bool {
			return bifrost.routeCarriesGenAIContext(ctx, req, route, field)
		}); i > 0 {
			resolved = resolved[i:]
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, "Skipped routes unable to carry "+field+".")
		}
	}
	if len(resolved) == 0 || slices.Equal(resolved, chain) {
		return
	}
	req.SetProvider(resolved[0].Provider)
	req.SetModel(resolved[0].Model)
	// A demoted primary keeps its pin as a fallback pin, which the fallback loop re-applies
	// after clearing the previous attempt's context; a promoted fallback brings its own.
	// Only the exact targets named by the caller or configuration are
	// explicit. This also covers a catalog choice listed as a backup.
	explicit := make(map[schemas.Route]bool, len(chain))
	if !req.PrimaryInferred {
		explicit[chain[0]] = true
	}
	for i, fb := range fallbacks {
		if !fb.Inferred {
			explicit[chain[i+1]] = true
		}
	}
	next := make([]schemas.Fallback, 0, len(resolved)-1)
	for _, route := range resolved[1:] {
		next = append(next, schemas.Fallback{Provider: route.Provider, Model: route.Model, KeyID: route.KeyID, Inferred: !explicit[route]})
	}
	req.PrimaryInferred = !explicit[resolved[0]]
	req.SetFallbacks(next)
	if resolved[0].KeyID == primaryKeyPin {
		return
	}
	setRoutingPin(ctx, resolved[0].KeyID)
	moved := fmt.Sprintf("Session moved the request from %s to %s", provider, resolved[0].Provider)
	if resolved[0].KeyID != "" {
		moved += ", which brings the key pinned for it"
	} else {
		moved += ", so a key is picked normally there"
	}
	if primaryKeyPin != "" {
		moved += fmt.Sprintf("; the key pinned for %s applies if %s is tried as a fallback", provider, provider)
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, moved)
}

// routingKeyPinFromContext returns the key a matched routing rule pinned for the primary attempt,
// as the routing plugin recorded it and RunPreRequestHooks committed it, or "" when none did.
func routingKeyPinFromContext(ctx *schemas.BifrostContext) string {
	pin, _ := ctx.Value(schemas.BifrostContextKeyRoutingPinnedAPIKeyID).(string)
	return strings.TrimSpace(pin)
}

// callerPinsKeyOf reports whether the caller pinned the request, by key id or name, to one of
// provider's keys. A routing rule's pin takes the primary attempt over entirely: RunPreRequestHooks
// commits it into the same api-key-id and key selection reads that id before any name, so with a
// rule pin present the caller's pins say nothing about the primary, and the session moves the rule's
// pin with its route as usual.
func (bifrost *Bifrost) callerPinsKeyOf(ctx *schemas.BifrostContext, provider schemas.ModelProvider) bool {
	return bifrost.callerKeyID(ctx, provider) != ""
}

func (bifrost *Bifrost) callerKeyID(ctx *schemas.BifrostContext, provider schemas.ModelProvider) string {
	if routingKeyPinFromContext(ctx) != "" {
		return ""
	}
	id, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
	id = strings.TrimSpace(id)
	name, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyName).(string)
	name = strings.TrimSpace(name)
	if id == "" && name == "" {
		return ""
	}
	keys, err := bifrost.account.GetKeysForProvider(ctx, provider)
	if err != nil {
		return ""
	}
	for _, key := range keys {
		// Key selection matches the id first and the name only when no id was given.
		if (id != "" && key.ID == id) || (id == "" && key.Name == name) {
			return key.ID
		}
	}
	return ""
}

// setRoutingPin makes keyID the pin the primary attempt reads, in the routing pin and in the
// api-key-id it is committed into, or clears both when keyID is empty so the attempt selects a
// key normally. It runs after the hooks' blocked phase, where the reserved key is writable, as
// it is when RunPreRequestHooks commits the pin. A caller's own pins are not touched: with no
// routing pin the api-key-id is the caller's, and it is left as it is.
func setRoutingPin(ctx *schemas.BifrostContext, keyID string) {
	if keyID == "" {
		ctx.ClearValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID)
		ctx.ClearValue(schemas.BifrostContextKeyAPIKeyID)
		return
	}
	ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, keyID)
	ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, keyID)
}

// observeSessionOutcome tells the session affinity how a request ended: the route that served
// it and the key that route used, or nothing served and the error it ended in, and whether the
// request carried a direct key, which the caller reads before the first fallback clears it.
func (bifrost *Bifrost) observeSessionOutcome(ctx *schemas.BifrostContext, requested schemas.Route, served *schemas.Route, fallback, directKey bool, err *schemas.BifrostError) {
	if !schemas.IsSessionAffinityActive(ctx) {
		return
	}
	if IsLocalAnswer(ctx) {
		bifrost.sessionAffinity.Observe(ctx, requested, schemas.RouteOutcome{})
		return
	}
	outcome := schemas.RouteOutcome{Served: served, Fallback: fallback, DirectKey: directKey, Err: err}
	// The primary attempt of a request that carried a direct key served on the caller's own key,
	// which is no key of the pool: a key binding naming it could never be followed.
	if served != nil && !(directKey && !fallback) {
		outcome.KeyID, _ = ctx.Value(schemas.BifrostContextKeySelectedKeyID).(string)
	}
	bifrost.sessionAffinity.Observe(ctx, requested, outcome)
}

// SessionStateKey builds the store key for one piece of session state: its kind, the request's
// session, who that session belongs to, and whatever further parts tell instances of that kind
// apart (a provider and model for a key binding). The session and its owner come from ctx: the
// session id, and the virtual key and user the grant identity attributes the request to. A
// request nothing governs, or whose identity is not settled, is scoped to the deployment.
// Everything but the kind is hashed, so the key is bounded in size and carries no
// caller-supplied text. Any component that keeps per-session state keys it this way, so one
// session id means one thing everywhere.
func SessionStateKey(ctx *schemas.BifrostContext, kind string, parts ...string) string {
	virtualKeyID, userID := sessionIdentityParts(ctx)
	h := sha256.New()
	for _, part := range append([]string{virtualKeyID, userID, sessionIDFromContext(ctx)}, parts...) {
		_, _ = h.Write([]byte(part))
		_, _ = h.Write([]byte{0})
	}
	return sessionStateKeyPrefix + kind + ":" + hex.EncodeToString(h.Sum(nil))
}

// sessionIdentityParts is who the request is attributed to, as far as its grant identity has
// settled it: the virtual key it was made with and the user behind it, either possibly empty.
func sessionIdentityParts(ctx *schemas.BifrostContext) (virtualKeyID, userID string) {
	if ctx == nil {
		return "", ""
	}
	grant := ctx.Grant()
	if grant == nil {
		return "", ""
	}
	identity := grant.Identity()
	if identity == nil {
		return "", ""
	}
	if key := identity.VirtualKey(); key != nil {
		virtualKeyID = key.ID
	}
	if user := identity.User(); user != nil {
		userID = user.ID
	}
	return virtualKeyID, userID
}

// sessionIDFromContext returns the request's session id, or "" when it carries none.
func sessionIDFromContext(ctx *schemas.BifrostContext) string {
	if ctx == nil {
		return ""
	}
	sessionID, _ := ctx.Value(schemas.BifrostContextKeySessionID).(string)
	return sessionID
}

// sessionTTLFromContext returns how long session state written for this request stays alive:
// the request's own TTL when it set one, otherwise schemas.DefaultSessionStickyTTL.
func sessionTTLFromContext(ctx *schemas.BifrostContext) time.Duration {
	if ctx != nil {
		if ttl, ok := ctx.Value(schemas.BifrostContextKeySessionTTL).(time.Duration); ok && ttl > 0 {
			return ttl
		}
	}
	return schemas.DefaultSessionStickyTTL
}

// SessionStateString reads the string under key. A missing key, a read error and an empty
// value all read as not found. Values come back as strings from a local store and as JSON
// bytes from one that replicated them, so both are accepted.
func SessionStateString(kv schemas.KVStore, key string) (string, bool) {
	raw, err := kv.Get(key)
	if err != nil {
		return "", false
	}
	return sessionStateValue(raw)
}

func sessionStateValue(raw any) (string, bool) {
	var value string
	switch v := raw.(type) {
	case string:
		value = v
	case []byte:
		if err := sonic.Unmarshal(v, &value); err != nil {
			value = string(v)
		}
	}
	if value == "" {
		return "", false
	}
	return value, true
}
