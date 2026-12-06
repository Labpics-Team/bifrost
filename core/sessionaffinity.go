package bifrost

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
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
	// An unavailable known placement is reported before dispatch for provider state.
	sessionAffinityErrorKey schemas.BifrostContextKey = "bifrost-session-affinity-error"
)

// sessionResolution is what sessionAffinity settled for a request before it was dispatched.
type sessionResolution struct {
	route            string
	routeObserved    sessionBinding
	keyID            string
	keyObservedRoute schemas.Route
	keyObserved      sessionBinding
}

type sessionBinding struct {
	value      string
	version    uint64
	readFailed bool
}

// sessionAffinity is the session affinity Bifrost ships, installed when the configuration
// registers none. It knows nothing beyond what requests show it: a session stays on the
// provider that last served it, when routing still offers that provider, and on the key that
// last served it within a provider, while that key stays eligible. Bindings are written when
// a request is served, so a fallback that served becomes the session's new home and a key that
// only ever failed is never bound. A failure retains the known placement: another
// request may still carry state that needs it. Only a served request can replace
// the observed generation; otherwise the binding remains until its TTL.
type sessionAffinity struct {
	kv        schemas.KVStore
	versioned schemas.VersionedKVStore
	logger    schemas.Logger
}

// NewSessionAffinity builds the affinity Bifrost ships over kv, the one Init installs when the
// configuration registers none. It is returned as the interface so a deployment that registers
// its own can embed it and delegate: decide first from what it knows, then let this one keep
// the bindings. Without a store it declines every request. The logger may not be nil.
func NewSessionAffinity(kv schemas.KVStore, logger schemas.Logger) schemas.SessionAffinity {
	versioned, _ := kv.(schemas.VersionedKVStore)
	if kv != nil && versioned == nil {
		logger.Warn("session store does not support atomic versioned updates; bindings remain first-writer until their TTL")
	}
	return &sessionAffinity{kv: kv, versioned: versioned, logger: logger}
}

// ResolveRoute implements schemas.SessionAffinity: for a request that left the provider to
// routing, the route that last served the session for that model, provider and model together,
// moves to the front of the chain when the chain offers it. A request that named its provider
// is left as it is.
func (a *sessionAffinity) ResolveRoute(ctx *schemas.BifrostContext, requested schemas.Route, chain []schemas.Route) []schemas.Route {
	if a == nil || a.kv == nil || ctx == nil {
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
	key := SessionStateKey(ctx, SessionStateKindRoute, string(requested.Provider), requested.Model)
	binding := a.binding(key)
	if binding.readFailed {
		a.remember(ctx, func(r *sessionResolution) { r.routeObserved = binding })
		setSessionAffinityUnavailable(ctx, "The session's stored provider binding could not be read")
		return chain
	}
	bound := binding.value
	if bound == "" && binding.version == 0 {
		return chain
	}
	boundRoute, ok := ParseRouteState(bound)
	if !ok {
		// The next served request can replace this generation. Selection itself
		// must not delete a binding another request may already have replaced.
		a.remember(ctx, func(r *sessionResolution) { r.routeObserved = binding })
		setSessionAffinityUnavailable(ctx, "The session's stored provider binding is not readable")
		return chain
	}
	// A binding names a route, provider and model together, and only that route counts as the
	// session's. A chain offering the provider on another model does not offer it: following the
	// provider alone would move a session bound to vertex/opus-4-8 onto a vertex/opus-4-7
	// fallback entry, an older model than the primary routing proposed, and keep it there.
	at := slices.IndexFunc(chain, func(route schemas.Route) bool {
		return route.Provider == boundRoute.Provider && route.Model == boundRoute.Model
	})
	if at < 0 {
		// The chain is what this request may use. A successful replacement
		// changes the observed generation; a cancelled or failed detour does not.
		a.remember(ctx, func(r *sessionResolution) { r.routeObserved = binding })
		if setSessionAffinityUnavailable(ctx, "The provider and model that served this session are not available in this request's routing chain") {
			return chain
		}
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Session was last served by %s for %s, which this request cannot use, so the routing decision stands and the session rebinds on its next served request", bound, requested.Model))
		// Refusing a stale binding is as much a decision as following one: the
		// engine is listed so a trail entry is never attributed to an engine the request does not
		// record. The paths that write no entry, an unreadable binding and no binding at all, stay
		// silent at both levels.
		schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
		return chain
	}
	a.remember(ctx, func(r *sessionResolution) {
		r.route, r.routeObserved = bound, binding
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
// and what it serves with is settled by the outcome. A pool of one key still
// reports an existing binding, so a decorator can keep the eligible key and a
// served request refreshes its TTL. A binding outside the pool is remembered for
// conditional replacement after success, without changing it during selection.
func (a *sessionAffinity) ResolveKey(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string, eligible []schemas.Key) (schemas.Key, bool) {
	if a == nil || a.kv == nil || ctx == nil {
		return schemas.Key{}, false
	}
	key := SessionStateKey(ctx, SessionStateKindKey, string(provider), model)
	binding := a.binding(key)
	if binding.readFailed {
		a.remember(ctx, func(r *sessionResolution) {
			r.keyObservedRoute = schemas.Route{Provider: provider, Model: model}
			r.keyObserved = binding
		})
		setSessionAffinityUnavailable(ctx, "The session's stored key binding could not be read")
		return schemas.Key{}, false
	}
	boundID := binding.value
	fallbackIndex, _ := ctx.Value(schemas.BifrostContextKeyFallbackIndex).(int)
	if boundID == "" && binding.version == 0 {
		return schemas.Key{}, false
	}
	if fallbackIndex > 0 {
		a.remember(ctx, func(r *sessionResolution) {
			r.keyObservedRoute = schemas.Route{Provider: provider, Model: model}
			r.keyObserved = binding
		})
		return schemas.Key{}, false
	}
	for _, candidate := range eligible {
		if candidate.ID != boundID {
			continue
		}
		a.remember(ctx, func(r *sessionResolution) {
			r.keyID = candidate.ID
			r.keyObservedRoute = schemas.Route{Provider: provider, Model: model}
			r.keyObserved = binding
		})
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Session reused key %s for %s/%s", candidate.Name, provider, model))
		schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
		return candidate, true
	}
	a.remember(ctx, func(r *sessionResolution) {
		r.keyObservedRoute = schemas.Route{Provider: provider, Model: model}
		r.keyObserved = binding
	})
	if setSessionAffinityUnavailable(ctx, "The key that served this session is not eligible for this request") {
		return schemas.Key{}, false
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("The key this session last used for %s/%s is no longer eligible, so one is being picked", provider, model))
	return schemas.Key{}, false
}

// Observe binds a served request to the route and key that served it. Every
// replacement compares the generation seen during selection, so a late outcome
// cannot change a newer binding. A failed request retains the known placement:
// it says nothing about the state another request in the session may still need.
// A direct-key request served by a fallback does not change the route binding,
// since that fallback used the gateway's keys rather than the caller's key.
func (a *sessionAffinity) Observe(ctx *schemas.BifrostContext, requested schemas.Route, outcome schemas.RouteOutcome) {
	if a == nil || a.kv == nil || ctx == nil {
		return
	}
	ttl := sessionTTLFromContext(ctx)
	resolved, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	origin, _ := outcome.Origin.(*sessionOrigin)
	if origin != nil && outcome.Served != nil && origin.requested == requested && origin.served == *outcome.Served {
		ttl, resolved = origin.ttl, origin.resolved
	} else {
		origin = nil
	}

	if outcome.Served == nil {
		if !cancelledByCaller(outcome.Err) && (resolved.route != "" || resolved.keyID != "") {
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, "Session keeps its known provider and key after an unsuccessful request; only a served request can replace that placement")
		}
		return
	}
	served := *outcome.Served

	// Only a request that left the provider to routing binds a route; one that named it has
	// nothing to remember at that level, even when a fallback served.
	if requested.Provider == "" {
		var routeKey string
		if origin != nil {
			routeKey = origin.routeKey
		} else {
			routeKey = SessionStateKey(ctx, SessionStateKindRoute, string(requested.Provider), requested.Model)
		}
		if outcome.DirectKey && outcome.Fallback {
			// The fallback says nothing about where the caller's own key works.
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Fallback %s served %s without the caller's own key, so the session does not change its provider binding", RouteStateValue(served), requested.Model))
			schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
		} else {
			a.settle(routeKey, RouteStateValue(served), resolved.routeObserved, ttl)
		}
	}
	if outcome.KeyID != "" {
		var key string
		if origin != nil {
			key = origin.keyKey
		} else {
			key = SessionStateKey(ctx, SessionStateKindKey, string(served.Provider), served.Model)
		}
		var observed sessionBinding
		if resolved.keyObservedRoute.Provider == served.Provider && resolved.keyObservedRoute.Model == served.Model {
			observed = resolved.keyObserved
		}
		a.settle(key, outcome.KeyID, observed, ttl)
	}
}

// settle writes what served only if the binding still has the generation this
// request observed. Parallel first requests converge on the first served result.
func (a *sessionAffinity) settle(key, value string, observed sessionBinding, ttl time.Duration) {
	if observed.version == 0 || a.versioned == nil {
		if _, err := a.kv.SetNXWithTTL(key, value, ttl); err != nil {
			a.logger.Warn("error binding session to %s: %s", value, err.Error())
		}
		return
	}
	changed, err := a.versioned.CompareAndSwapWithTTL(key, observed.version, value, ttl)
	if err != nil {
		a.logger.Warn("error rebinding session to %s: %s", value, err.Error())
	} else if changed && observed.value != value {
		a.logger.Debug("session moved from %s to %s", observed.value, value)
	}
}

// cancelledByCaller reports whether the request ended because the caller abandoned it, which
// core records as schemas.RequestCancelled, as opposed to a deadline (schemas.RequestTimedOut).
func cancelledByCaller(err *schemas.BifrostError) bool {
	return err != nil && err.Error != nil && err.Error.Type != nil && *err.Error.Type == schemas.RequestCancelled
}

// binding keeps failed reads distinct from absence. A store outage cannot grant
// permission to choose another origin for stored or signed provider state.
func (a *sessionAffinity) binding(key string) sessionBinding {
	if key == "" {
		return sessionBinding{}
	}
	var raw any
	var version uint64
	var err error
	if a.versioned != nil {
		raw, version, err = a.versioned.GetWithVersion(key)
	} else {
		raw, err = a.kv.Get(key)
	}
	if errors.Is(err, schemas.ErrKeyNotFound) {
		return sessionBinding{}
	}
	if err != nil {
		return sessionBinding{readFailed: true}
	}
	value := sessionStateValue(raw)
	// A nonzero generation or a non-nil value identifies an existing entry.
	// If it cannot name a placement, it is not evidence of a cold session.
	return sessionBinding{value: value, version: version, readFailed: value == "" && (version != 0 || raw != nil)}
}

// remember records part of what this request resolved, for Observe.
func (a *sessionAffinity) remember(ctx *schemas.BifrostContext, update func(*sessionResolution)) {
	resolution, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	update(&resolution)
	ctx.SetValue(sessionAffinityResolvedKey, resolution)
}

// SessionAffinity predates error returns. Remember an unavailable placement even
// while the request is portable: a later hook can add stored provider state.
// Core exposes that refusal only when the current request requires placement.
func setSessionAffinityUnavailable(ctx *schemas.BifrostContext, message string) bool {
	if ctx == nil {
		return false
	}
	err := &schemas.BifrostError{
		IsBifrostError: false, StatusCode: schemas.Ptr(409), Type: schemas.Ptr(schemas.SessionAffinityUnavailable), AllowFallbacks: schemas.Ptr(false),
		Error:       &schemas.ErrorField{Type: schemas.Ptr(schemas.SessionAffinityUnavailable), Message: message + "; stored or signed provider state cannot be moved automatically. Restore its original placement or start a new conversation without that state"},
		ExtraFields: schemas.BifrostErrorExtraFields{ErrorType: schemas.ErrorTypePolicyAccessDenied},
	}
	ctx.SetValue(sessionAffinityErrorKey, err)
	return ctx.RequestRequiresAffinity()
}

func logSessionAffinityPlacementError(ctx *schemas.BifrostContext, err *schemas.BifrostError) {
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelError, err.Error.Message)
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineSessionAffinity)
}

func sessionAffinityPlacementError(ctx *schemas.BifrostContext) *schemas.BifrostError {
	if !ctx.RequestRequiresAffinity() {
		return nil
	}
	err, _ := ctx.Value(sessionAffinityErrorKey).(*schemas.BifrostError)
	return err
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

// resolveSessionRoute asks the session affinity to settle the chain the routing hooks
// produced for req and applies its answer: the first route becomes the primary, the rest its
// fallbacks. A request no hook could route is left for validation to refuse.
func (bifrost *Bifrost) resolveSessionRoute(ctx *schemas.BifrostContext, requested schemas.Route, req *schemas.BifrostRequest) {
	// A context can carry what an earlier request on it followed. It is forgotten before anything
	// else, so whichever way this request goes, including the returns below that never ask the
	// affinity, Observe cannot take the earlier request's choices for this one's.
	ctx.ClearValue(sessionAffinityResolvedKey)
	ctx.ClearValue(sessionAffinityErrorKey)
	requestRequiresAffinity(ctx, req)
	if !schemas.IsSessionAffinityActive(ctx) {
		// A request that carries a session but switched affinity off is routed as if it had none.
		// Say so: the session id is on the log record either way, so a trail that stayed silent
		// here reads as though affinity was consulted and had nothing to add.
		if sessionIDFromContext(ctx) != "" {
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineSessionAffinity, schemas.LogLevelInfo, fmt.Sprintf("Request carries a session but asked not to follow it, so the routing decision stands for %s", requested.Model))
		}
		return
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
	resolved := bifrost.sessionAffinity.ResolveRoute(ctx, requested, chain)
	if len(resolved) == 0 || slices.Equal(resolved, chain) {
		return
	}
	req.SetProvider(resolved[0].Provider)
	req.SetModel(resolved[0].Model)
	// A demoted primary keeps its pin as a fallback pin, which the fallback loop re-applies
	// after clearing the previous attempt's context; a promoted fallback brings its own.
	// The session only reorders the chain the hooks produced, so a chain Bifrost inferred stays inferred.
	inferred := len(fallbacks) > 0 && fallbacks[0].Inferred
	next := make([]schemas.Fallback, 0, len(resolved)-1)
	for _, route := range resolved[1:] {
		next = append(next, schemas.Fallback{Provider: route.Provider, Model: route.Model, KeyID: route.KeyID, Inferred: inferred})
	}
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
	if routingKeyPinFromContext(ctx) != "" {
		return false
	}
	id, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
	id = strings.TrimSpace(id)
	name, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyName).(string)
	name = strings.TrimSpace(name)
	if id == "" && name == "" {
		return false
	}
	keys, err := bifrost.account.GetKeysForProvider(ctx, provider)
	if err != nil {
		return false
	}
	for _, key := range keys {
		// Key selection matches the id first and the name only when no id was given.
		if (id != "" && key.ID == id) || (id == "" && key.Name == name) {
			return true
		}
	}
	return false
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
	value := sessionStateValue(raw)
	return value, value != ""
}

func sessionStateValue(raw any) string {
	var value string
	switch v := raw.(type) {
	case string:
		value = v
	case []byte:
		if err := sonic.Unmarshal(v, &value); err != nil {
			value = string(v)
		}
	}
	return value
}

// sessionOrigin is a worker-owned receipt for one native attempt. Identity and
// store generations are frozen before dispatch; only stream progress is atomic.
// It retains no request, channel message, body or credential value.
type sessionOrigin struct {
	requested        schemas.Route
	served           schemas.Route
	keyID            string
	routeKey         string
	keyKey           string
	resolved         sessionResolution
	ttl              time.Duration
	unarySuccess     bool
	nativeUsefulSeen atomic.Bool
	outputMarked     atomic.Bool
	failed           atomic.Bool
	completed        atomic.Bool
}

// explicitSessionKeyPin includes routing-rule pins, which pre-request hooks commit
// into the same API key ID used by ordinary selection.
func explicitSessionKeyPin(ctx *schemas.BifrostContext) bool {
	id, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
	name, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyName).(string)
	return strings.TrimSpace(id) != "" || strings.TrimSpace(name) != ""
}

func newSessionOrigin(ctx *schemas.BifrostContext, affinity schemas.SessionAffinity, provider schemas.ModelProvider, model, keyID string) *sessionOrigin {
	if affinity == nil || !schemas.IsSessionAffinityActive(ctx) {
		return nil
	}
	// The shipped policy cannot bind without a store. Explicit custom policies
	// and decorators still receive outcomes even when Bifrost has no KV store.
	if native, ok := affinity.(*sessionAffinity); ok && (native == nil || native.kv == nil) {
		return nil
	}
	requested := requestedRouteFromContext(ctx)
	resolved, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	if explicitSessionKeyPin(ctx) {
		// An explicit selection did not follow this binding. An earlier selection
		// on a reused context cannot grant it permission to refresh or replace it.
		resolved.keyID = ""
		resolved.keyObservedRoute = schemas.Route{}
		resolved.keyObserved = sessionBinding{}
	}
	origin := &sessionOrigin{
		requested: requested,
		served:    schemas.Route{Provider: provider, Model: model},
		keyID:     keyID,
		keyKey:    SessionStateKey(ctx, SessionStateKindKey, string(provider), model),
		resolved:  resolved,
		ttl:       sessionTTLFromContext(ctx),
	}
	if requested.Provider == "" {
		origin.routeKey = SessionStateKey(ctx, SessionStateKindRoute, string(requested.Provider), requested.Model)
	}
	return origin
}

// A raw HTTP redirect or error remains a raw response on the wire, but is not
// evidence that this credential successfully served the request.
func nativeResponseSucceeded(response *schemas.BifrostResponse, err *schemas.BifrostError) bool {
	if err != nil || response == nil {
		return false
	}
	if raw := response.PassthroughResponse; raw != nil {
		return raw.StatusCode >= 200 && raw.StatusCode < 300 && raw.GetProviderError() == nil
	}
	return true
}

func (origin *sessionOrigin) observeNativeStream(result *schemas.BifrostResponse, err *schemas.BifrostError) bool {
	if origin == nil {
		return false
	}
	// The passthrough producer records HasOutput in frame order. A coalesced
	// output-then-error read can contain both useful output and a later error.
	useful := !origin.failed.Load() && err == nil && result.HasStreamOutput()
	if useful {
		origin.nativeUsefulSeen.Store(true)
	}
	if (err != nil && !providerUtils.IsStreamControlSkip(err)) || (result != nil && result.PassthroughResponse.GetProviderError() != nil) {
		origin.failed.Store(true)
	}
	// Hooks may buffer a useful event and return it on a later successful event.
	// An error recovered by a hook cannot use that earlier suppressed evidence.
	return useful || (origin.nativeUsefulSeen.Load() && !origin.failed.Load())
}

func (origin *sessionOrigin) markStreamOutput(nativeEligible, nativeCompleted bool, response *schemas.BifrostResponse, err *schemas.BifrostError) *schemas.BifrostResponse {
	if origin == nil {
		return response
	}
	if providerUtils.IsStreamControlSkip(err) {
		return response
	}
	rawSuccess := response == nil || response.PassthroughResponse == nil ||
		(response.PassthroughResponse.StatusCode >= 200 && response.PassthroughResponse.StatusCode < 300)
	if err != nil || !rawSuccess || (response != nil && response.PassthroughResponse.GetProviderError() != nil) {
		origin.failed.Store(true)
	}
	if nativeCompleted && err == nil && response != nil && response.PassthroughResponse != nil && !response.PassthroughResponse.OutputTracked && nativeResponseSucceeded(response, nil) && !origin.failed.Load() {
		origin.completed.Store(true)
	}
	if nativeEligible && err == nil && rawSuccess && response.HasStreamOutput() && origin.outputMarked.CompareAndSwap(false, true) {
		// Post-hooks may retain their response. Mark a private outer copy, never
		// mutate the shared object or copy any payload. The client chunk carries
		// this exact capability even when raw logging fields are stripped.
		marked := *response
		marked.StreamOrigin = origin
		return &marked
	}
	return response
}

func (bifrost *Bifrost) observeSessionOrigin(ctx *schemas.BifrostContext, requested schemas.Route, origin *sessionOrigin, fallback, directKey bool) {
	outcome := schemas.RouteOutcome{Served: &origin.served, Fallback: fallback, DirectKey: directKey, Origin: origin}
	if !(directKey && !fallback) {
		outcome.KeyID = origin.keyID
	}
	bifrost.sessionAffinity.Observe(ctx, requested, outcome)
}

func (bifrost *Bifrost) finishSessionUnary(ctx *schemas.BifrostContext, requested schemas.Route, served *schemas.Route, origin *sessionOrigin, fallback, directKey bool, response *schemas.BifrostResponse, err *schemas.BifrostError) {
	if !schemas.IsSessionAffinityActive(ctx) {
		return
	}
	if served != nil && nativeResponseSucceeded(response, err) && ctx.Err() == nil && origin != nil && origin.unarySuccess {
		bifrost.observeSessionOrigin(ctx, requested, origin, fallback, directKey)
		return
	}
	bifrost.observeSessionOutcome(ctx, requested, nil, fallback, directKey, err)
}

// finishSessionStream forwards only a session-participating winner. Origin is
// committed after its marked native output enters the client channel. Unknown
// raw formats can establish origin at a successful EOF; startup alone cannot.
// The relay keeps one queued chunk and stops on the existing request cancellation.
func (bifrost *Bifrost) finishSessionStream(ctx *schemas.BifrostContext, source chan *schemas.BifrostStreamChunk, requested schemas.Route, served *schemas.Route, origin *sessionOrigin, fallback, directKey bool, err *schemas.BifrostError) chan *schemas.BifrostStreamChunk {
	if !schemas.IsSessionAffinityActive(ctx) {
		return source
	}
	if err != nil || served == nil || source == nil || origin == nil {
		bifrost.observeSessionOutcome(ctx, requested, nil, fallback, directKey, err)
		return source
	}
	output := make(chan *schemas.BifrostStreamChunk, 1)
	go func() {
		defer close(output)
		bound := false
		var finalErr *schemas.BifrostError
		defer func() {
			if !bound {
				bifrost.observeSessionOutcome(ctx, requested, nil, fallback, directKey, finalErr)
			}
		}()
		bind := func() {
			if !bound {
				bifrost.observeSessionOrigin(ctx, requested, origin, fallback, directKey)
				bound = true
			}
		}
		for {
			select {
			case chunk, ok := <-source:
				if !ok {
					// Observe before close(output): an owned outer stream cancels
					// its context as soon as it sees that close.
					if ctx.Err() == nil && finalErr == nil && origin.completed.Load() && !origin.failed.Load() {
						bind()
					}
					return
				}
				if chunk != nil {
					if chunk.BifrostError != nil {
						finalErr = chunk.BifrostError
					} else if err := chunk.BifrostPassthroughResponse.GetProviderError(); err != nil {
						finalErr = err
					}
				}
				select {
				case output <- chunk:
					if chunk != nil && chunk.BifrostError == nil && chunk.StreamOrigin == origin {
						bind()
					}
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return output
}
