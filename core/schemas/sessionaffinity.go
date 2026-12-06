package schemas

// Route is one provider and model a request can be sent to, with the provider key pinned for
// that attempt when a routing rule named one. An empty KeyID leaves the key to selection.
// The pin belongs to the route: an implementation that reorders a chain moves each route
// whole, so a pin stays with the provider it was decided for wherever that provider ends up.
type Route struct {
	Provider ModelProvider
	Model    string
	KeyID    string
}

// RouteOutcome is how a request ended.
type RouteOutcome struct {
	// Served is the route that answered, nil when no route did.
	Served *Route
	// KeyID is the pool key Served used, empty when it served on the caller's direct key or on no key.
	KeyID string
	// Fallback reports that Served was not the first route of the dispatched chain.
	Fallback bool
	// DirectKey reports that the request carried the caller's own key, which only the first route is tried with.
	DirectKey bool
	// Err is the failure the request ended in, nil when it was served.
	Err    *BifrostError
	Origin any `json:"-"` // Internal receipt; decorators forward it, custom policies use Served/KeyID.
}

// IsSessionAffinityActive reports whether a request takes part in session affinity: it carries
// a session id and has not switched affinity off (BifrostContextKeySessionAffinity). Core
// consults it before every SessionAffinity call, so an implementation never sees a request
// that does not take part.
func IsSessionAffinityActive(ctx *BifrostContext) bool {
	if ctx == nil {
		return false
	}
	if enabled, ok := ctx.Value(BifrostContextKeySessionAffinity).(bool); ok && !enabled {
		return false
	}
	sessionID, _ := ctx.Value(BifrostContextKeySessionID).(string)
	return sessionID != ""
}

// SessionAffinity keeps a request that carries a session id on what served that session
// before. Core asks it at three points and applies the answers; the policy behind them
// belongs to the implementation. The one Bifrost ships keeps a session on the provider and
// key that last served it, as far as the request's own outcome shows. An
// unsuccessful request retains known placement; only a served replacement or
// expiry changes it, and every update compares the observed generation. A
// deployment that knows more, such as the health of its providers and keys,
// registers its own through BifrostConfig.SessionAffinity.
//
// Core asks only for requests IsSessionAffinityActive reports as taking part: ones that carry
// a session id and have not switched affinity off. Every method receives the request context,
// which carries the session id (BifrostContextKeySessionID), the session TTL
// (BifrostContextKeySessionTTL) and the identity that scopes the session to its caller.
type SessionAffinity interface {
	// ResolveRoute is asked once every routing hook has run, with the route the caller asked
	// for and the chain the hooks produced: chain[0] is the primary, the rest its fallbacks in
	// order. It answers with the chain to dispatch. The chain unchanged, or nil, leaves the
	// request as the hooks left it.
	ResolveRoute(ctx *BifrostContext, requested Route, chain []Route) []Route
	// ResolveKey is asked once the eligible key pool for a provider attempt has been built. It
	// answers with the key the session's state settles on, or with ok=false to leave the choice
	// to ordinary key selection. A pool of one key is offered too, so a binding to a key that
	// left the pool can be remembered for replacement after success and an existing
	// binding refreshed; its selection answer is ignored, since that one key is used.
	// A returned key is used for transient retry. A rate limit or per-key refusal
	// lets a portable request continue on another eligible key; explicit caller and
	// rule pins remain fixed. Stored or signed provider state requires the existing
	// placement unless the provider positively resolves compatible keys.
	// Stored-object lookup observes this preference before dispatch, but keeps its native
	// lookup order; a successful read can confirm another key from the eligible pool.
	ResolveKey(ctx *BifrostContext, provider ModelProvider, model string, eligible []Key) (key Key, ok bool)
	// Observe is told a confirmed native outcome once. Unary success excludes plugin-only
	// answers and native failures recovered by hooks. A stream succeeds on the first useful
	// native output handed to its client channel, or successful EOF for an opaque raw stream.
	// Later stream failure does not revoke output already handed off.
	Observe(ctx *BifrostContext, requested Route, outcome RouteOutcome)
}

// A request keeps its placement requirement even when a hook or same-key repair
// removes the state that established it. Core and routing share this one value.
type requestAffinityContextKey struct{}

// RequestRequiresAffinity reports whether this logical request has carried
// stored or signed provider state. It is independent of session participation.
func (ctx *BifrostContext) RequestRequiresAffinity() bool {
	if ctx == nil {
		return false
	}
	required, _ := ctx.Value(requestAffinityContextKey{}).(bool)
	return required
}

// RequireRequestAffinity retains the requirement through every attempt and hook.
// The typed key also permits routing plugins to record it during restricted writes.
func (ctx *BifrostContext) RequireRequestAffinity() {
	if ctx != nil && !ctx.RequestRequiresAffinity() {
		ctx.SetValue(requestAffinityContextKey{}, true)
	}
}

// ResetRequestAffinity starts a new logical request. It also masks a requirement
// inherited by a fresh child context without changing the parent's requirement.
func (ctx *BifrostContext) ResetRequestAffinity() {
	if ctx != nil {
		ctx.SetValue(requestAffinityContextKey{}, false)
	}
}
