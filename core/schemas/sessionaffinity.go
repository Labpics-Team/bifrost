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
	// Err is the failure that prevented native success, nil when it was served.
	// A stream reports its first irreversible failure, not a later error or cancellation.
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
	// Later stream failure does not revoke output already handed off. Otherwise,
	// the first failure that rules out native success is observed before its chunk
	// is handed to the caller; cancellation observation waits for native cleanup.
	// The outcome is read-only and borrowed for this synchronous call. An
	// implementation retaining data after it returns must copy what it needs.
	Observe(ctx *BifrostContext, requested Route, outcome RouteOutcome)
}

// A request keeps the placement constraints observed at each hook boundary.
// One unchanged continuation can be resolved by a provider lookup; other state
// or a different continuation keeps the original placement.
type requestAffinityContextKey struct{}

type requestAffinityRequirement struct {
	previousResponseID string
}

// Requirements are immutable after construction. The empty reference denotes
// state that cannot be placed by a previous-response lookup.
var requiredRequestAffinity = &requestAffinityRequirement{}

// RequestAffinity reports the accumulated constraint of this logical request.
// Native-body classification and the current typed request are recorded by core.
func (ctx *BifrostContext) RequestAffinity() RequestAffinity {
	if ctx == nil {
		return RequestAffinityPortable
	}
	requirement, _ := ctx.Value(requestAffinityContextKey{}).(*requestAffinityRequirement)
	if requirement == nil {
		return RequestAffinityPortable
	}
	if requirement.previousResponseID != "" {
		return RequestAffinityContinuation
	}
	return RequestAffinityRequired
}

// RequestRequiresAffinity reports whether this logical request has carried
// stored or signed provider state. It is independent of session participation.
func (ctx *BifrostContext) RequestRequiresAffinity() bool {
	return ctx.RequestAffinity() != RequestAffinityPortable
}

// RequestAllowsContinuationPlacement reports whether a lookup for this exact
// reference can cover the accumulated constraint. Core also classifies the
// current payload; the absence of a recorded constraint alone proves nothing.
func (ctx *BifrostContext) RequestAllowsContinuationPlacement(previousResponseID string) bool {
	if previousResponseID == "" {
		return false
	}
	if ctx == nil {
		return true
	}
	requirement, _ := ctx.Value(requestAffinityContextKey{}).(*requestAffinityRequirement)
	return requirement == nil || requirement.previousResponseID == previousResponseID
}

// RequireRequestAffinity retains state that a continuation lookup cannot place.
// The typed key permits core to record it while plugin writes are restricted.
func (ctx *BifrostContext) RequireRequestAffinity() {
	if ctx != nil {
		ctx.SetValue(requestAffinityContextKey{}, requiredRequestAffinity)
	}
}

// RequireRequestContinuation retains one reference without weakening prior
// state. Different references or any other state require the original placement.
// The existing context update is atomic across concurrent and scoped writers.
func (ctx *BifrostContext) RequireRequestContinuation(previousResponseID string) {
	if ctx == nil {
		return
	}
	if previousResponseID == "" {
		ctx.RequireRequestAffinity()
		return
	}
	ctx.updateValue(requestAffinityContextKey{}, func(current any) any {
		requirement, _ := current.(*requestAffinityRequirement)
		if requirement == nil {
			return &requestAffinityRequirement{previousResponseID: previousResponseID}
		}
		if requirement.previousResponseID == previousResponseID {
			return requirement
		}
		return requiredRequestAffinity
	})
}

// ResetRequestAffinity starts a new logical request. It also masks a requirement
// inherited by a fresh child context without changing the parent's requirement.
func (ctx *BifrostContext) ResetRequestAffinity() {
	if ctx != nil {
		ctx.ClearValue(requestAffinityContextKey{})
	}
}
