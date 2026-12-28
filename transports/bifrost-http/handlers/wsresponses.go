package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"net/http"
	"reflect"

	"strconv"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/fasthttp/router"
	ws "github.com/fasthttp/websocket"
	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/providers/openai"
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/plugins/governance"
	"github.com/maximhq/bifrost/plugins/maxim"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/integrations"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	bfws "github.com/maximhq/bifrost/transports/v2/bifrost-http/websocket"
	"github.com/valyala/fasthttp"
)

// wsWriter abstracts a WebSocket write target. Both *ws.Conn (pre-session)
// and *bfws.Session (post-session, mutex-protected) satisfy this interface.
type wsWriter interface {
	WriteMessage(messageType int, data []byte) error
}

// WSResponsesHandler handles WebSocket connections for the Responses API WebSocket Mode.
// Clients connect via `GET /v1/responses` with a WS upgrade and send `response.create` events.
// Each event is routed through the standard Bifrost inference pipeline (PreLLMHook, key selection,
// provider call, PostLLMHook) via the HTTP bridge, with native WS upstream as an optimization.
type WSResponsesHandler struct {
	client        *bifrost.Bifrost
	config        *lib.Config
	handlerStore  lib.HandlerStore
	pool          *bfws.Pool
	sessions      *bfws.SessionManager
	upgrader      ws.FastHTTPUpgrader
	resolveAccess func(*schemas.BifrostContext) (schemas.Access, error)
}

// NewWSResponsesHandler creates a new WebSocket Responses handler. resolveAccess records on a
// context's grant what its caller may reach. It asks governance alone, so checking a caller runs no
// other plugin.
func NewWSResponsesHandler(client *bifrost.Bifrost, config *lib.Config, pool *bfws.Pool, resolveAccess func(*schemas.BifrostContext) (schemas.Access, error)) *WSResponsesHandler {
	maxConns := config.WebSocketConfig.MaxConnections

	return &WSResponsesHandler{
		client:        client,
		config:        config,
		handlerStore:  config,
		pool:          pool,
		sessions:      bfws.NewSessionManager(maxConns),
		resolveAccess: resolveAccess,
		upgrader: ws.FastHTTPUpgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			CheckOrigin: func(ctx *fasthttp.RequestCtx) bool {
				origin := string(ctx.Request.Header.Peek("Origin"))
				if origin == "" {
					return true
				}
				return IsOriginAllowed(origin, config.ClientConfig.AllowedOrigins)
			},
		},
	}
}

// Close gracefully shuts down all active WebSocket responses sessions.
func (h *WSResponsesHandler) Close() {
	if h == nil || h.sessions == nil {
		return
	}
	h.sessions.CloseAll()
}

// RegisterRoutes registers the WebSocket Responses endpoint at the base path
// and all OpenAI integration paths.
func (h *WSResponsesHandler) RegisterRoutes(r *router.Router, middlewares ...schemas.BifrostHTTPMiddleware) {
	handler := lib.ChainMiddlewares(h.handleUpgrade, middlewares...)
	// Base path (outside integration prefix)
	r.GET("/v1/responses", handler)
	// OpenAI integration paths (/openai/v1/responses, /openai/responses, /openai/openai/responses)
	for _, path := range integrations.OpenAIWSResponsesPaths("/openai") {
		r.GET(path, handler)
	}
}

// endSession tears down a client's session when its connection ends, normally or after a
// recovered panic. The upstream a session pins between turns was borrowed from the pool, so it goes
// back through the pool exactly once before the session is removed: Session.Close only closes it,
// which would leave it counted in flight, and a pool at its limit then refuses every later borrow.
// Session.Close owns a direct socket with private headers, which never borrowed a pool slot.
func (h *WSResponsesHandler) endSession(conn *ws.Conn) {
	if session := h.sessions.Get(conn); session != nil {
		if upstream := session.Upstream(); upstream != nil && !upstream.Direct() {
			session.SetUpstream(nil)
			if h.pool != nil {
				h.pool.Discard(upstream)
			}
		}
	}
	h.sessions.Remove(conn)
}

// handleUpgrade upgrades the HTTP connection to WebSocket and starts the event loop. While auth is
// enforced on inference, a caller holding no usable credential is refused with a plain 401 first, so
// it never takes a connection slot.
func (h *WSResponsesHandler) handleUpgrade(ctx *fasthttp.RequestCtx) {
	// Captured once, for the check below and for each event's context.
	sessionHeaders := captureSessionHeaders(ctx)
	if refusal := h.refuseUnusableCredential(sessionHeaders); refusal != nil {
		SendBifrostError(ctx, refusal)
		return
	}
	err := h.upgrader.Upgrade(ctx, func(conn *ws.Conn) {
		defer conn.Close()
		defer recoverWebSocketSession(conn)

		session, sessionErr := h.sessions.Create(conn)
		if sessionErr != nil {
			writeWSError(conn, 429, "websocket_connection_limit_reached", sessionErr.Error())
			return
		}
		defer h.endSession(conn)

		h.eventLoop(conn, session, sessionHeaders)
	})
	if err != nil {
		logger.Warn("websocket upgrade failed for /v1/responses: %v", err)
	}
}

// enforceAuthOnInference reads the setting under the config lock, because saving client settings
// overwrites the live struct while connections are being served.
func (h *WSResponsesHandler) enforceAuthOnInference() bool {
	h.config.Mu.RLock()
	defer h.config.Mu.RUnlock()
	return h.config.ClientConfig.EnforceAuthOnInference
}

// refuseUnusableCredential returns the 401 for a handshake that presented no credential, or one that
// does not exist or may no longer be used, while auth is enforced on inference. It returns nil when
// the connection may be accepted. The model arrives with each event, so what the credential may
// reach is checked by the shared routing/governance pipeline for every turn.
func (h *WSResponsesHandler) refuseUnusableCredential(setupHeaders *sessionHeaders) *schemas.BifrostError {
	if !h.enforceAuthOnInference() {
		return nil
	}
	ctx, cancel := createBifrostContextFromHeaders(h.handlerStore, setupHeaders)
	defer cancel()
	if !governance.PresentedAnyCredential(ctx) {
		return newBifrostError(fasthttp.StatusUnauthorized, "invalid_request_error", "authentication is required: provide a virtual key (x-bf-vk), API key, or user token")
	}
	if _, err := h.resolveAccess(ctx); err != nil || !governance.PresentedCredentialResolved(ctx) {
		return newBifrostError(fasthttp.StatusUnauthorized, "invalid_request_error", realtimeUnresolvedCredentialMessage)
	}
	return nil
}

// sessionHeaders holds request headers and credentials captured during session setup.
type sessionHeaders struct {
	authorization string
	virtualKey    string
	apiKey        string
	googAPIKey    string
	xiAPIKey      string
	baggage       string
	headers       map[string][]string
	query         map[string]string // lowercased query params of the upgrade request
	clientIP      string            // forwarded client IP, else the TCP peer; stored only when capture_client_ip is on

	// Who the auth middleware resolved the upgrade request to, such as the user behind an
	// identity-provider bearer token. A token like that is not a credential the headers alone
	// can name, so without these the connection would settle as anonymous.
	userID         string
	userName       string
	userEmail      string
	authCredential schemas.Credential
}

// captureSessionHeaders copies all request headers for use after the setup request ends.
func captureSessionHeaders(ctx *fasthttp.RequestCtx) *sessionHeaders {
	capturedHeaders := &sessionHeaders{
		authorization: string(ctx.Request.Header.Peek("Authorization")),
		virtualKey:    string(ctx.Request.Header.Peek("x-bf-vk")),
		apiKey:        string(ctx.Request.Header.Peek("x-api-key")),
		googAPIKey:    string(ctx.Request.Header.Peek("x-goog-api-key")),
		xiAPIKey:      string(ctx.Request.Header.Peek("xi-api-key")),
		baggage:       string(ctx.Request.Header.Peek("baggage")),
		headers:       make(map[string][]string),
	}

	for key, value := range ctx.Request.Header.All() {
		k := strings.ToLower(string(key))
		capturedHeaders.headers[k] = append(capturedHeaders.headers[k], string(value))
	}
	if queryArgs := ctx.Request.URI().QueryArgs(); queryArgs.Len() > 0 {
		capturedHeaders.query = make(map[string]string, queryArgs.Len())
		for key, value := range queryArgs.All() {
			capturedHeaders.query[strings.ToLower(string(key))] = string(value)
		}
	}
	// Same order as ConvertToBifrostContext: the forwarding headers first, then the TCP peer.
	if clientIP := lib.ClientForwardedIP(ctx); clientIP != "" {
		capturedHeaders.clientIP = clientIP
	} else if ip := ctx.RemoteIP(); ip != nil && !ip.IsUnspecified() {
		capturedHeaders.clientIP = ip.String()
	}
	capturedHeaders.userID, _ = ctx.UserValue(schemas.BifrostContextKeyUserID).(string)
	capturedHeaders.userName, _ = ctx.UserValue(schemas.BifrostContextKeyUserName).(string)
	capturedHeaders.userEmail, _ = ctx.UserValue(schemas.BifrostContextKeyUserEmail).(string)
	capturedHeaders.authCredential, _ = ctx.UserValue(schemas.BifrostContextKeyAuthCredential).(schemas.Credential)
	return capturedHeaders
}

// eventLoop reads events from the client WebSocket and processes them.
func (h *WSResponsesHandler) eventLoop(conn *ws.Conn, session *bfws.Session, setupHeaders *sessionHeaders) {
	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if isExpectedResponsesClientClose(err, session) {
				return
			}
			logger.Warn("websocket read error: %v", err)
			return
		}

		// Parse the event type
		var envelope struct {
			Type string `json:"type"`
		}
		if err := sonic.Unmarshal(message, &envelope); err != nil {
			writeWSError(session, 400, "invalid_request_error", "failed to parse event JSON")
			continue
		}

		switch schemas.WebSocketEventType(envelope.Type) {
		case schemas.WSEventResponseCreate:
			h.handleResponseCreate(session, setupHeaders, message)
		case schemas.WSEventResponseInterrupt:
			// Read only after its turn ends; OpenAI ignores it too, and an error here fails the client's next turn.
		default:
			writeWSError(session, 400, "invalid_request_error", "unsupported event type: "+envelope.Type)
		}
	}
}

// Keep the envelope and provider extensions for native forwarding. Fields
// shared with the bridge use the HTTP decoder and the same plugin pipeline.
type responsesFrame struct {
	raw, params map[string]json.RawMessage
	prewarm     bool
}

func (h *WSResponsesHandler) decodeResponsesEvent(message []byte) (*schemas.BifrostResponsesRequest, *responsesFrame, error) {
	var event struct {
		ResponsesRequest
		Generate *bool `json:"generate"`
	}
	if err := sonic.Unmarshal(message, &event); err != nil {
		return nil, nil, errorf("failed to parse response.create event")
	}
	provider, model := schemas.ParseModelString(event.Model, "")
	if model == "" {
		return nil, nil, errModelFormat
	}
	frame := &responsesFrame{prewarm: event.Generate != nil && !*event.Generate}
	if err := sonic.Unmarshal(message, &frame.raw); err != nil {
		return nil, nil, err
	}
	extra := extraParamsFromFields(frame.raw, responsesParamsKnownFields)
	delete(extra, "type")
	delete(extra, "generate")
	delete(extra, "stream_id")
	fallbacks, err := parseFallbacks(event.Fallbacks)
	if err != nil {
		return nil, nil, err
	}
	base := &requestBase{Provider: provider, ModelName: model, Fallbacks: fallbacks, ExtraParams: extra}
	var req *schemas.BifrostResponsesRequest
	if frame.prewarm && len(event.Input.ResponsesRequestInputArray) == 0 && event.Input.ResponsesRequestInputStr == nil {
		// An empty input is valid for a native warm-up with tools or instructions.
		event.ExtraParams = extra
		req = &schemas.BifrostResponsesRequest{Provider: provider, Model: model, Input: []schemas.ResponsesMessage{}, Params: &event.ResponsesParameters, Fallbacks: fallbacks}
	} else if req, err = event.toBifrost(base); err != nil {
		return nil, nil, err
	}
	frame.params, err = wsParamFields(req.Params)
	return req, frame, err
}

// handleResponseCreate processes a response.create event.
// Strategy: try native WS upstream for providers that support it, otherwise use HTTP bridge.
// A transport failure after dispatch leaves execution uncertain.
func (h *WSResponsesHandler) handleResponseCreate(session *bfws.Session, setupHeaders *sessionHeaders, message []byte) {
	bifrostReq, frame, err := h.decodeResponsesEvent(message)
	if err != nil {
		writeWSError(session, 400, "invalid_request_error", err.Error())
		return
	}

	bifrostCtx, cancel := createBifrostContextFromHeaders(h.handlerStore, setupHeaders)
	if bifrostCtx == nil {
		writeWSError(session, 500, "server_error", "failed to create request context")
		return
	}
	bifrostCtx.SetValue(schemas.BifrostContextKeyHTTPRequestType, schemas.WebSocketResponsesRequest)
	bifrostCtx.SetValue(schemas.BifrostContextKeyIntegrationType, string(schemas.OpenAI))
	if parentRequestID, _ := bifrostCtx.Value(schemas.BifrostContextKeyParentRequestID).(string); parentRequestID == "" {
		bifrostCtx.SetValue(schemas.BifrostContextKeyParentRequestID, session.ID())
	}
	defer cancel()
	// Resolve a connection-local continuation before a rule can move
	// the primary and close the only socket that knows this response.
	if bifrostReq.Params != nil && bifrostReq.Params.PreviousResponseID != nil {
		if pref := session.ResponsesPreference(bifrostReq.Provider, bifrostReq.Model, bifrostReq.Params.PreviousResponseID); pref.SocketOnly != nil {
			bifrostCtx.SetValue(schemas.BifrostContextKeyWebSocketPreference, pref)
		}
	}
	stream, failure := h.client.ResponsesStreamWithTransport(bifrostCtx, bifrostReq, func(ctx *schemas.BifrostContext, hooks *bifrost.WSStreamHooks) bool {
		return h.tryNativeWSUpstream(session, ctx, hooks, frame)
	})
	if failure != nil {
		writeWSBifrostError(session, failure)
		completeTrace(bifrostCtx)
	} else if stream != nil {
		relayResponsesStream(session, bifrostCtx, bifrostReq, stream)
	}
}

// isServedResponsesTurn reports whether a terminal event means a key produced the turn's output.
func isServedResponsesTurn(t schemas.ResponsesStreamResponseType) bool {
	return t == schemas.ResponsesStreamResponseTypeCompleted || t == schemas.ResponsesStreamResponseTypeIncomplete
}

// tryNativeWSUpstream attempts to forward the event to a native WS upstream connection.
// Returns true if the event was handled (successfully or with error sent to client).
// Returns false if the provider doesn't support WS and we should fall back to HTTP bridge.
func (h *WSResponsesHandler) tryNativeWSUpstream(
	session *bfws.Session,
	ctx *schemas.BifrostContext,
	hooks *bifrost.WSStreamHooks,
	frame *responsesFrame,
) bool {
	prewarm := frame.prewarm
	bifrostReq := hooks.Request
	req := bifrostReq.ResponsesRequest
	reject := func(code, message string) bool {
		failure := newBifrostError(400, code, message)
		ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
		_, _ = hooks.PostHookRunner(ctx, nil, failure)
		writeWSBifrostError(session, failure)
		return true
	}
	// The bridge drops generate:false and would bill a real generation.
	// End any admission already acquired before discovering this.
	bridge := func() bool {
		return prewarm && reject("unsupported_transport", "Preparing a response without generation requires an upstream WebSocket.")
	}
	wsProvider, ok := h.client.GetProviderByKey(req.Provider).(schemas.WebSocketCapableProvider)
	if !ok || !wsProvider.SupportsWebSocketMode() {
		return bridge()
	}

	var proxyConfig *schemas.ProxyConfig
	var disableStore bool
	if providerCfg, cfgErr := h.config.GetProviderConfigRaw(req.Provider); cfgErr == nil && providerCfg != nil {
		proxyConfig = providerCfg.ProxyConfig
		disableStore = providerCfg.OpenAIConfig != nil && providerCfg.OpenAIConfig.DisableStore
	}

	var previous *string
	if req.Params != nil {
		previous = req.Params.PreviousResponseID
	}
	if enabled, configured := ctx.Value(schemas.BifrostContextKeySessionAffinity).(bool); !configured || enabled {
		pref := session.ResponsesPreference(req.Provider, req.Model, previous)
		ctx.SetValue(schemas.BifrostContextKeyWebSocketPreference, pref)
	}
	key, err := h.client.SelectKeyForProviderRequestType(ctx, schemas.WebSocketResponsesRequest, req.Provider, req.Model)
	if err != nil {
		// No frame went out. Let core evaluate any permitted fallbacks.
		if len(req.Fallbacks) > 0 && !prewarm {
			return false
		}
		return reject("invalid_request_error", err.Error())
	}

	model := req.Model
	if alias := key.Aliases.ResolveConfig(model); alias != nil {
		ctx.SetValue(schemas.BifrostContextKeyResolvedAlias, &schemas.ResolvedAlias{Key: model, Config: alias})
		model = alias.ModelID
	}
	// A provider's storage policy applies only to its own frame.
	// An eligible fallback shares Params and must see the caller's choice.
	store := schemas.Ptr(!disableStore)
	if !disableStore && req.Params != nil && req.Params.Store != nil {
		store = req.Params.Store
	}
	rawEvent, err := frame.upstreamEvent(req, model, store)
	if err != nil {
		return reject("invalid_request_error", "Failed to prepare response.create event")
	}

	wsURL := wsProvider.WebSocketResponsesURL(key)
	upstream := session.Upstream()

	// Validate the pinned upstream matches the current request's provider/key.
	closeUpstream := func() {
		if !upstream.Direct() {
			h.pool.Discard(upstream)
		}
		session.SetUpstream(nil)
	}
	headers := mergeWebSocketHeaders(ctx, wsProvider.WebSocketHeaders(key))
	forwarded := hasWebSocketForwardedHeaders(ctx)
	if upstream != nil && (upstream.IsClosed() || upstream.Provider() != req.Provider || upstream.KeyID() != key.ID ||
		forwarded && !upstream.Direct() || !upstream.MatchesHandshake(wsURL, headers)) {
		closeUpstream()
		upstream = nil
	}
	if upstream == nil {
		if forwarded {
			// The upgrade headers are fixed for the client connection. Keep
			// socket-local response IDs usable without pooling these headers.
			upstream, err = bfws.DialUpstream(wsURL, headers, req.Provider, key.ID, proxyConfig)
		} else {
			poolKey := bfws.PoolKey{Provider: req.Provider, KeyID: key.ID, Endpoint: wsURL}
			upstream, err = h.pool.Get(poolKey, headers, proxyConfig)
		}
		if err != nil {
			logger.Warn("failed to get upstream WS connection for %s: %v", req.Provider, err)
			return bridge()
		}
		session.SetUpstream(upstream)
	}

	ctx.SetValue(schemas.BifrostContextKeySelectedKeyID, key.ID)
	ctx.SetValue(schemas.BifrostContextKeySelectedKeyName, key.Name)
	recordUpstreamProcessingRegion(ctx, wsProvider)

	// Retrieve tracer and traceID up front: they drive both chunk accumulation and
	// the llm.call span this path is responsible for. Without an llm.call span,
	// span-based observability connectors export the turn unattributed (issue #6265).
	tracer, _ := ctx.Value(schemas.BifrostContextKeyTracer).(schemas.Tracer)
	traceID, _ := ctx.Value(schemas.BifrostContextKeyTraceID).(string)

	// llm.call span for this realtime turn. Started lazily once the native path is
	// committed (first upstream event, or a terminal error), so a fallback to the
	// HTTP bridge does not leave a dangling span alongside the one core starts.
	var (
		llmSpanHandle  schemas.SpanHandle
		llmSpanStarted bool
		llmSpanEnded   bool
	)
	startLLMSpan := func() {
		if llmSpanStarted || tracer == nil || traceID == "" {
			return
		}
		llmSpanStarted = true
		otelOp := schemas.OTelOperationName(schemas.WebSocketResponsesRequest)
		spanID, handle := tracer.StartSpanID(ctx, otelOp+" "+req.Model, schemas.SpanKindLLMCall)
		llmSpanHandle = handle
		if span := tracer.SpanFromHandle(handle); span != nil {
			span.SetAttribute(schemas.AttrProviderName, schemas.OTelProviderName(req.Provider))
			span.SetAttribute(schemas.AttrBifrostProviderName, string(req.Provider))
			span.SetAttribute(schemas.AttrRequestModel, req.Model)
			span.SetAttribute(schemas.AttrOperationName, otelOp)
			span.SetAttribute(schemas.AttrLegacyRequestType, string(schemas.WebSocketResponsesRequest))
		}
		tracer.PopulateLLMRequestAttributes(handle, bifrostReq)
		// Nest per-chunk post-hook spans under the llm.call span.
		if spanID != "" {
			ctx.SetValue(schemas.BifrostContextKeySpanID, spanID)
		}
	}
	// endLLMSpan populates response attributes and ends the span. It must run
	// before the terminal post-hook flush so the exported trace carries the span.
	endLLMSpan := func(resp *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) {
		if !llmSpanStarted || llmSpanEnded || tracer == nil {
			return
		}
		llmSpanEnded = true
		tracer.PopulateLLMResponseAttributes(ctx, llmSpanHandle, resp, bifrostErr)
		// Error attributes are stamped by PopulateLLMResponseAttributes above.
		if bifrostErr != nil {
			tracer.EndSpan(llmSpanHandle, schemas.SpanStatusError, "request failed")
			return
		}
		tracer.EndSpan(llmSpanHandle, schemas.SpanStatusOk, "")
	}

	var attempt schemas.ProviderAttempt
	finalizeTerminalPostHooks := func(bifrostErr *schemas.BifrostError) {
		if bifrostErr == nil {
			return
		}
		if attempt != nil {
			attempt.Observe(nil, bifrostErr)
		}
		ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
		// Attribute the errored turn to an llm.call span, then end it before the flush.
		startLLMSpan()
		endLLMSpan(nil, bifrostErr)
		if _, postErr := hooks.PostHookRunner(ctx, nil, bifrostErr); postErr != nil {
			logger.Warn("failed to finalize WS post-hooks for %s: %v", req.Provider, postErr)
		}
	}

	// After dispatch a lost socket is not evidence that the upstream
	// did nothing. A second POST can repeat a tool or a background job.
	interrupted := func() {
		closeUpstream()
		const message = "Upstream WebSocket interrupted. Check for completed work before resubmitting."
		finalizeTerminalPostHooks(newBifrostError(502, "upstream_connection_error", message))
		writeWSError(session, 502, "upstream_connection_error", message)
	}
	if !prewarm && hooks.BeginAttempt != nil {
		attempt = hooks.BeginAttempt(key)
		if attempt != nil {
			defer attempt.End()
		}
	}
	if err := upstream.WriteMessage(ws.TextMessage, rawEvent); err != nil {
		logger.Warn("upstream WS write failed for %s: %v", req.Provider, err)
		interrupted()
		return true
	}

	streamIdleTimeout := resolveWSStreamIdleTimeout(h.config, req.Provider)

	// Read response events from upstream and relay to client, running post-hooks per chunk
	receivedAny := false
	for {
		if err := upstream.SetReadDeadline(time.Now().Add(streamIdleTimeout)); err != nil {
			// Fail closed: if we can't arm the idle timeout, don't risk hanging forever.
			logger.Warn("failed to set upstream WS read deadline for %s: %v, treating as terminal", req.Provider, err)
			closeUpstream()
			finalizeTerminalPostHooks(newBifrostError(502, "upstream_connection_error", "failed to arm upstream read deadline"))
			writeWSError(session, 502, "upstream_connection_error", "upstream websocket connection error")
			return true
		}

		msgType, data, readErr := upstream.ReadMessage()
		if readErr != nil {
			if isWSReadTimeout(readErr) {
				logger.Warn("upstream WS idle timeout for %s after %s", req.Provider, streamIdleTimeout)
				closeUpstream()
				finalizeTerminalPostHooks(newBifrostError(504, "upstream_timeout", "upstream websocket stream timed out"))
				writeWSError(session, 504, "upstream_timeout", "upstream websocket stream timed out")
				return true
			}

			logger.Warn("upstream WS read failed for %s: %v", req.Provider, readErr)
			interrupted()
			return true
		}

		if err := upstream.SetReadDeadline(time.Time{}); err != nil {
			logger.Warn("failed to clear upstream WS read deadline for %s: %v", req.Provider, err)
		}

		streamResp := parseUpstreamWSEvent(data, req.Provider, req.Model)
		// Only a standalone protocol rejection can take the HTTP recovery path.
		// A failed job may include both an error and a completed tool call.
		if !prewarm && !receivedAny && !req.HasConversationReference() && streamResp != nil && streamResp.Type == schemas.ResponsesStreamResponseTypeError && streamResp.Response == nil &&
			providerUtils.GetJSONField(data, "error.code").String() == "invalid_encrypted_content" && openai.IsResponsesRefusal(streamResp, data) {
			logger.Warn("upstream WS refused replayed encrypted reasoning for %s/%s, retrying through the HTTP bridge", req.Provider, req.Model)
			closeUpstream()
			return false
		}

		// A post-hook can hide a completed action from the client.
		// Seeing the action here already rules out trying another transport.
		receivedAny = true
		isTerminal := streamResp != nil && isTerminalStreamType(streamResp.Type)
		var failure *schemas.BifrostError
		if isTerminal {
			failure = openai.ResponsesStreamFailure(streamResp)
			if failure != nil {
				if status := int(providerUtils.GetJSONField(data, "status").Int()); status >= 400 && status < 600 {
					failure.StatusCode = &status
				}
			}
			ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
		}

		if streamResp != nil {
			// Commit to the native path: start the llm.call span on the first event.
			startLLMSpan()

			resp := &schemas.BifrostResponse{ResponsesStreamResponse: streamResp}
			if attempt != nil {
				// An output limit ends a span but is not a provider failure.
				attempt.Observe(resp, failure)
			}

			if tracer != nil && traceID != "" {
				tracer.AddStreamingChunk(traceID, resp)
			}

			// End the llm.call span before the terminal post-hook flush so the
			// exported trace carries provider/model/usage for this turn. Failed
			// terminal events (response.failed/error/incomplete) end the span with
			// error status carrying the provider's error, not as a success.
			var terminalErr *schemas.BifrostError
			if isTerminal {
				terminalErr = failure
				if terminalErr == nil {
					terminalErr = buildWSTurnSpanError(streamResp)
				}
				region, _ := schemas.ProcessingRegionFromContext(ctx)
				endLLMSpan(buildWSTurnSpanResponse(streamResp, req, region), terminalErr)
			}

			processed, postErr := hooks.PostHookRunner(ctx, resp, terminalErr)
			if (postErr == nil || postErr == terminalErr) && processed != nil && processed.ResponsesStreamResponse != nil {
				// A retained terminal error already travels inside this event.
				postErr = nil
				output := processed.ResponsesStreamResponse
				if isTerminalStreamType(output.Type) != isTerminal {
					postErr = newBifrostError(500, "server_error", "A plugin changed the response stream boundary")
				} else if data, err = wsClientEvent(data, output); err != nil {
					postErr = newBifrostError(500, "server_error", "Failed to encode the processed response event")
				}
			} else if postErr == nil {
				if !isTerminal {
					continue
				}
				postErr = newBifrostError(500, "server_error", "A plugin did not return a terminal response")
			}
			if postErr != nil {
				// The provider has already seen this turn. A plugin decision
				// is neither a provider failure nor a reason to resend it.
				if !isTerminal {
					closeUpstream()
					ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
					endLLMSpan(nil, postErr)
					_, _ = hooks.PostHookRunner(ctx, nil, postErr)
				}
				writeWSBifrostError(session, postErr)
				return true
			}
		}

		var refused bool
		if isTerminal {
			data, refused = wsTurnRefusal(streamResp, data, failure)
		}
		if writeErr := session.WriteMessage(msgType, data); writeErr != nil {
			closeUpstream()
			// Only finalize post-hooks if they haven't already run for this chunk.
			// When isTerminal && streamResp != nil, PostHookRunner already ran above (line 366),
			// so calling finalizeTerminalPostHooks again would double-fire the end-of-stream signal.
			if streamResp == nil || !isTerminal {
				finalizeTerminalPostHooks(newBifrostError(499, schemas.RequestCancelled, "client websocket connection interrupted"))
			}
			return true
		}

		if isTerminal {
			session.MarkResponsesTurnCompleted()
			served := isServedResponsesTurn(streamResp.Type)
			route := schemas.Route{Provider: req.Provider, Model: req.Model, KeyID: key.ID}
			if served {
				var local string
				stored := false
				if reply := streamResp.Response; reply != nil && reply.ID != nil {
					session.SetLastResponseID(*reply.ID)
					// An explicit reference belongs to this connection even
					// without a session ID or confirmation of durable storage.
					stored = reply.Store != nil && *reply.Store && *store
					if !stored || !schemas.IsSessionAffinityActive(ctx) {
						local = *reply.ID
					}
				}
				requested, _ := ctx.Value(schemas.BifrostContextKeyRequestedModel).(string)
				session.SetResponsesTurn(route, &local, requested, stored)
			} else if refused {
				session.RefuseResponsesTurn(route, hooks.ReferenceKey, previous)
			}
			return true
		}
	}
}

// A provider refusal releases only the socket preference for the next turn.
// A stored reference may be WebSocket-only. Keep the protocol and the
// provider's error, even when the response mentions encrypted content.
func wsTurnRefusal(event *schemas.BifrostResponsesStreamResponse, data []byte, failure *schemas.BifrostError) ([]byte, bool) {
	if failure == nil || !openai.IsResponsesRefusal(event, data) {
		return data, false
	}
	path := ""
	if event.Error != nil {
		path = "error."
	} else if event.Response != nil && event.Response.Error != nil {
		path = "response.error."
	}
	if failure.Error.Param == nil {
		failure.Error.Param = providerUtils.GetJSONField(data, path+"param").Value()
	}
	if bifrost.ExplainHistoryRefusal(failure) {
		if annotated, err := providerUtils.SetJSONField(data, path+"message", failure.Error.Message); err == nil {
			data = annotated
		}
		return data, true
	}
	class := bifrost.ClassifyFailure(failure)
	return data, class.IsPerKey() || class == schemas.FailureClassTransient
}

func resolveWSStreamIdleTimeout(config *lib.Config, provider schemas.ModelProvider) time.Duration {
	idleTimeoutSeconds := schemas.DefaultStreamIdleTimeoutInSeconds
	if config != nil {
		if providerCfg, err := config.GetProviderConfigRaw(provider); err == nil && providerCfg != nil &&
			providerCfg.NetworkConfig != nil && providerCfg.NetworkConfig.StreamIdleTimeoutInSeconds > 0 {
			idleTimeoutSeconds = providerCfg.NetworkConfig.StreamIdleTimeoutInSeconds
		}
	}
	if idleTimeoutSeconds <= 0 {
		idleTimeoutSeconds = schemas.DefaultStreamIdleTimeoutInSeconds
	}
	return time.Duration(idleTimeoutSeconds) * time.Second
}

func isWSReadTimeout(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func isExpectedResponsesClientClose(err error, session *bfws.Session) bool {
	if err == nil {
		return true
	}
	if !ws.IsUnexpectedCloseError(err, ws.CloseGoingAway, ws.CloseNormalClosure) {
		return true
	}
	if session != nil && session.HasCompletedResponsesTurn() && isResponsesEOFClose(err) {
		return true
	}
	return false
}

func isResponsesEOFClose(err error) bool {
	var closeErr *ws.CloseError
	if !errors.As(err, &closeErr) {
		return false
	}
	return closeErr.Code == ws.CloseAbnormalClosure || closeErr.Code == ws.CloseNoStatusReceived
}

func newBifrostError(statusCode int, errType, message string) *schemas.BifrostError {
	return &schemas.BifrostError{
		StatusCode: schemas.Ptr(statusCode),
		Error: &schemas.ErrorField{
			Type:    schemas.Ptr(errType),
			Message: message,
		},
	}
}

// parseUpstreamWSEvent attempts to parse a raw upstream WS event into a BifrostResponsesStreamResponse.
// It populates ExtraFields so downstream plugins (logging, tracing) can identify the request type.
// Returns nil if the data cannot be parsed (non-fatal, the raw bytes are still relayed).
func parseUpstreamWSEvent(data []byte, provider schemas.ModelProvider, model string) *schemas.BifrostResponsesStreamResponse {
	var streamResp schemas.BifrostResponsesStreamResponse
	if err := sonic.Unmarshal(data, &streamResp); err != nil {
		// shell_call_output_content.delta sends `delta` as an object, which the string
		// field rejects; the event is relayed either way, this keeps it in the logs.
		streamResp = schemas.BifrostResponsesStreamResponse{}
		if err := schemas.UnmarshalResponsesStreamObjectDelta(data, &streamResp); err != nil {
			return nil
		}
	}
	if streamResp.Type == "" {
		return nil
	}
	streamResp.ExtraFields.RequestType = schemas.ResponsesStreamRequest
	streamResp.ExtraFields.Provider = provider
	streamResp.ExtraFields.OriginalModelRequested = model
	// Use SequenceNumber as ChunkIndex so each event gets a unique index.
	// Without this, all chunks default to ChunkIndex=0 and the accumulator's
	// dedup (ResponsesChunksSeen) drops every chunk after the first — losing
	// output text, token usage, and cost data from the logs.
	streamResp.ExtraFields.ChunkIndex = streamResp.SequenceNumber
	return &streamResp
}

// A post-hook can replace an event or edit its fields in place. Keep native
// extensions when only text changed. Never send the old text after an edit.
func wsClientEvent(data []byte, processed *schemas.BifrostResponsesStreamResponse) ([]byte, error) {
	before := parseUpstreamWSEvent(data, "", "")
	after := *processed
	after.ExtraFields = before.ExtraFields
	if after.Response != nil {
		r := *after.Response
		r.ExtraFields = schemas.BifrostResponseExtraFields{}
		after.Response = &r
	}
	if reflect.DeepEqual(before, &after) {
		return data, nil
	}
	raw, err := schemas.SyncRawResponseText(string(data), schemas.RawResponseFormatOpenAIResponsesStreamEvent, before, &after)
	if text, ok := raw.(string); err == nil && ok && reflect.DeepEqual(parseUpstreamWSEvent([]byte(text), "", ""), &after) {
		return []byte(text), nil
	}
	// A structural change, such as a removed output, needs the new shape.
	body, err := sonic.Marshal(&after)
	if err != nil {
		return nil, err
	}
	return providerUtils.DeleteJSONField(body, "extra_fields")
}

// buildWSTurnSpanResponse builds the response used to populate the llm.call span's
// usage/model/cost attributes from a terminal upstream event. The response.completed
// event carries the final usage on streamResp.Response. Returns nil if the terminal
// event has no response payload, in which case the span keeps only its request attributes.
// region is the processing region of the upstream connection the turn was sent to.
func buildWSTurnSpanResponse(streamResp *schemas.BifrostResponsesStreamResponse, req *schemas.BifrostResponsesRequest, region schemas.ProcessingRegion) *schemas.BifrostResponse {
	if streamResp == nil || streamResp.Response == nil {
		return nil
	}
	resp := &schemas.BifrostResponse{ResponsesResponse: streamResp.Response}
	// Populate ExtraFields so cost calculation and alias resolution have provider/model.
	resp.PopulateExtraFields(schemas.WebSocketResponsesRequest, req.Provider, req.Model, req.Model)
	// The span is ended before the post-hooks stamp the turn's region, and it is priced from this
	// response alone, so it carries the region of the upstream connection itself.
	resp.ApplyProcessingRegion(region)
	return resp
}

// isFailedTerminalStreamType returns true if a terminal event signals failure
// rather than a normal completion.
func isFailedTerminalStreamType(t schemas.ResponsesStreamResponseType) bool {
	switch t {
	case schemas.ResponsesStreamResponseTypeFailed,
		schemas.ResponsesStreamResponseTypeIncomplete,
		schemas.ResponsesStreamResponseTypeError:
		return true
	}
	return false
}

// buildWSTurnSpanError returns a BifrostError describing a failed terminal event
// (response.failed / response.error / response.incomplete), or nil for a normal
// completion. It lets the llm.call span end with error status carrying the
// provider's error code and message. Error details are read from the response.error
// object, the top-level error event, or incomplete_details.reason, in that order.
func buildWSTurnSpanError(streamResp *schemas.BifrostResponsesStreamResponse) *schemas.BifrostError {
	if streamResp == nil || !isFailedTerminalStreamType(streamResp.Type) {
		return nil
	}
	code := "upstream_error"
	message := "upstream websocket response failed"
	switch {
	case streamResp.Response != nil && streamResp.Response.Error != nil:
		if streamResp.Response.Error.Code != "" {
			code = streamResp.Response.Error.Code
		}
		if streamResp.Response.Error.Message != "" {
			message = streamResp.Response.Error.Message
		}
	case streamResp.Error != nil:
		if streamResp.Error.Code != "" {
			code = streamResp.Error.Code
		}
		if streamResp.Error.Message != "" {
			message = streamResp.Error.Message
		}
	case streamResp.Message != nil && *streamResp.Message != "":
		message = *streamResp.Message
		if streamResp.Code != nil && *streamResp.Code != "" {
			code = *streamResp.Code
		}
	case streamResp.Response != nil && streamResp.Response.IncompleteDetails != nil && streamResp.Response.IncompleteDetails.Reason != "":
		code = "incomplete"
		message = streamResp.Response.IncompleteDetails.Reason
	}
	return newBifrostError(502, code, message)
}

// isTerminalStreamType returns true if the event type signals the end of a response stream.
func isTerminalStreamType(t schemas.ResponsesStreamResponseType) bool {
	switch t {
	case schemas.ResponsesStreamResponseTypeCompleted,
		schemas.ResponsesStreamResponseTypeFailed,
		schemas.ResponsesStreamResponseTypeIncomplete,
		schemas.ResponsesStreamResponseTypeError:
		return true
	}
	return false
}

// createBifrostContextFromHeaders builds a BifrostContext from captured session setup headers.
func createBifrostContextFromHeaders(handlerStore lib.HandlerStore, setupHeaders *sessionHeaders) (*schemas.BifrostContext, context.CancelFunc) {
	ctx, cancel := schemas.NewBifrostContextWithCancel(context.Background())
	if setupHeaders == nil {
		return ctx, cancel
	}

	if len(setupHeaders.headers) > 0 {
		requestHeaders := make(map[string]string, len(setupHeaders.headers))
		for name, values := range setupHeaders.headers {
			if len(values) > 0 {
				requestHeaders[name] = values[len(values)-1]
			}
		}
		ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, requestHeaders)
		lib.ApplySessionHeaders(ctx, requestHeaders)
	}
	if len(setupHeaders.query) > 0 {
		ctx.SetValue(schemas.BifrostContextKeyRequestQuery, setupHeaders.query)
	}
	schemas.ExtractAndSetUserAgentFromHeaders(setupHeaders.headers, ctx)

	if sessionID := lib.ParseSessionIDFromBaggage(setupHeaders.baggage); sessionID != "" {
		ctx.SetValue(schemas.BifrostContextKeyParentRequestID, sessionID)
	}

	if setupHeaders.virtualKey != "" {
		ctx.SetValue(schemas.BifrostContextKeyVirtualKey, setupHeaders.virtualKey)
	}

	// Virtual key via Authorization: Bearer or a provider key header, matched case-insensitively
	// like ConvertToBifrostContext.
	if len(setupHeaders.authorization) > len("bearer ") && strings.EqualFold(setupHeaders.authorization[:len("bearer ")], "bearer ") {
		token := strings.TrimSpace(setupHeaders.authorization[len("bearer "):])
		if isVirtualKeyValue(token) {
			ctx.SetValue(schemas.BifrostContextKeyVirtualKey, token)
		}
	}
	for _, value := range []string{
		setupHeaders.apiKey,
		setupHeaders.googAPIKey,
		setupHeaders.xiAPIKey,
		lastHeaderValue(setupHeaders.headers, "api-key"),
		lastHeaderValue(setupHeaders.headers, "ocp-apim-subscription-key"),
	} {
		if isVirtualKeyValue(value) {
			ctx.SetValue(schemas.BifrostContextKeyVirtualKey, value)
		}
	}
	// The caller's own provider key, under the same gate as on HTTP, set before the identity
	// settles so governance sees a resolved credential.
	var directKey string
	if v := setupHeaders.headers["x-bf-direct-key"]; len(v) > 0 {
		directKey = v[0]
	}
	if key, ok := lib.DirectKeyFromHeaders(handlerStore, directKey, setupHeaders.authorization, setupHeaders.apiKey, setupHeaders.googAPIKey); ok {
		ctx.SetValue(schemas.BifrostContextKeyDirectKey, key)
	}
	// What the auth middleware resolved at upgrade is part of what the connection presented, and
	// it must be on the context before the identity settles: realtime admission reads that identity
	// before the session starts.
	if setupHeaders.userID != "" {
		ctx.SetValue(schemas.BifrostContextKeyUserID, setupHeaders.userID)
	}
	if setupHeaders.userName != "" {
		ctx.SetValue(schemas.BifrostContextKeyUserName, setupHeaders.userName)
	}
	if setupHeaders.userEmail != "" {
		ctx.SetValue(schemas.BifrostContextKeyUserEmail, setupHeaders.userEmail)
	}
	if setupHeaders.authCredential.Kind != "" {
		ctx.SetValue(schemas.BifrostContextKeyAuthCredential, setupHeaders.authCredential)
	}
	// The headers captured at upgrade are all this connection will ever present, so the identity is
	// settled here the way the HTTP path settles it, a connection that presented nothing included:
	// governance refuses a request nobody settled, and a keyless connection is not that.
	lib.SettleIdentity(ctx)

	// Forward x-bf-* headers
	matcher := (*lib.HeaderMatcher)(nil)
	if handlerStore != nil {
		matcher = handlerStore.GetHeaderMatcher()
		// Same gate as ConvertToBifrostContext: without it the logging plugin ignores the
		// per-request storage headers below on every turn of the session.
		ctx.SetValue(schemas.BifrostContextKeyAllowPerRequestStorageOverride, handlerStore.ShouldAllowPerRequestStorageOverride())
		ctx.SetValue(schemas.BifrostContextKeyAllowPerRequestRawOverride, handlerStore.ShouldAllowPerRequestRawOverride())
		if handlerStore.ShouldCaptureClientIP() && setupHeaders.clientIP != "" {
			ctx.SetValue(schemas.BifrostContextKeyClientIP, setupHeaders.clientIP)
		}
	}
	extraHeaders := make(map[string][]string)
	dimensions := make(map[string]string)
	maximTags := make(map[string]string)
	for k, values := range setupHeaders.headers {
		for _, v := range values {
			switch {
			case k == "x-bf-vk":
				// Already handled above
			case k == "x-bf-api-key":
				if keyName := strings.TrimSpace(v); keyName != "" {
					ctx.SetValue(schemas.BifrostContextKeyAPIKeyName, keyName)
				}
			case k == "x-bf-api-key-id":
				if keyID := strings.TrimSpace(v); keyID != "" {
					ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, keyID)
				}
			case k == "x-bf-send-back-raw-request":
				if b, err := strconv.ParseBool(v); err == nil {
					ctx.SetValue(schemas.BifrostContextKeySendBackRawRequest, b)
				}
			case k == "x-bf-send-back-raw-response":
				if b, err := strconv.ParseBool(v); err == nil {
					ctx.SetValue(schemas.BifrostContextKeySendBackRawResponse, b)
				}
			case k == "x-bf-session-ttl":
				if ttl := lib.ParseSessionTTL(v); ttl > 0 {
					ctx.SetValue(schemas.BifrostContextKeySessionTTL, ttl)
				}
			case k == "x-bf-session-affinity":
				switch strings.ToLower(strings.TrimSpace(v)) {
				case "on", "true", "1":
					ctx.SetValue(schemas.BifrostContextKeySessionAffinity, true)
				case "off", "false", "0":
					ctx.SetValue(schemas.BifrostContextKeySessionAffinity, false)
				}
			case strings.HasPrefix(k, "x-bf-dim-"):
				if name := strings.TrimPrefix(k, "x-bf-dim-"); name != "" && name != "path" && name != "method" {
					dimensions[name] = v
				}
			case strings.HasPrefix(k, "x-bf-maxim-"):
				switch name := strings.TrimPrefix(k, "x-bf-maxim-"); name {
				case string(maxim.GenerationIDKey), string(maxim.TraceIDKey), string(maxim.SessionIDKey),
					string(maxim.TraceNameKey), string(maxim.GenerationNameKey), string(maxim.LogRepoIDKey):
					ctx.SetValue(schemas.BifrostContextKey(name), v)
				default:
					maximTags[name] = v
				}
			case k == "x-bf-disable-content-logging":
				if b, err := strconv.ParseBool(v); err == nil {
					ctx.SetValue(schemas.BifrostContextKeyDisableContentLogging, b)
				}
			case k == "x-bf-store-raw-request-response":
				if b, err := strconv.ParseBool(v); err == nil {
					ctx.SetValue(schemas.BifrostContextKeyStoreRawRequestResponse, b)
				}
			case strings.HasPrefix(k, "x-bf-eh-"):
				addForwardedHeader(extraHeaders, matcher, strings.TrimPrefix(k, "x-bf-eh-"), v)
			case matcher != nil && matcher.HasAllowlist() && matcher.MatchesAllow(k):
				if !strings.HasPrefix(k, "x-bf-") && !isSecurityDeniedExtraHeader(k) && !matcher.MatchesDeny(k) {
					extraHeaders[k] = append(extraHeaders[k], v)
				}
			}
		}
	}
	if len(extraHeaders) > 0 {
		ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, extraHeaders)
	}
	if len(dimensions) > 0 {
		ctx.SetValue(schemas.BifrostContextKeyDimensions, dimensions)
	}
	if len(maximTags) > 0 {
		ctx.SetValue(schemas.BifrostContextKey(maxim.TagsKey), maximTags)
	}

	return ctx, cancel
}

// isVirtualKeyValue reports whether a credential header value is a Bifrost virtual key.
func isVirtualKeyValue(value string) bool {
	return strings.HasPrefix(strings.ToLower(value), governance.VirtualKeyPrefix)
}

// lastHeaderValue returns the last value of a lowercased captured header, or "".
func lastHeaderValue(headers map[string][]string, name string) string {
	if values := headers[name]; len(values) > 0 {
		return values[len(values)-1]
	}
	return ""
}

func addForwardedHeader(extraHeaders map[string][]string, matcher *lib.HeaderMatcher, name string, value string) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || isSecurityDeniedExtraHeader(name) {
		return
	}
	if matcher != nil && !matcher.ShouldAllow(name) {
		return
	}
	extraHeaders[name] = append(extraHeaders[name], value)
}

func isSecurityDeniedExtraHeader(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if strings.HasPrefix(name, "sec-websocket-") {
		return true
	}
	switch name {
	case "authorization", "proxy-authorization", "cookie", "host", "content-length", "connection", "transfer-encoding",
		"upgrade", "origin", "x-api-key", "x-goog-api-key", "xi-api-key", "x-bf-api-key", "x-bf-api-key-id", "x-bf-vk":
		return true
	default:
		return false
	}
}

func mergeWebSocketHeaders(ctx *schemas.BifrostContext, providerHeaders map[string]string) http.Header {
	merged := http.Header{}
	for key, value := range providerHeaders {
		merged.Set(key, value)
	}
	if extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string); ok {
		for key, values := range extraHeaders {
			if len(values) == 0 || isSecurityDeniedExtraHeader(key) {
				continue
			}
			merged.Del(key)
			for _, value := range values {
				merged.Add(key, value)
			}
		}
	}
	return merged
}

func hasWebSocketForwardedHeaders(ctx *schemas.BifrostContext) bool {
	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		return false
	}
	for key, values := range extraHeaders {
		if len(values) > 0 && !isSecurityDeniedExtraHeader(key) {
			return true
		}
	}
	return false
}

// relayResponsesStream forwards the HTTP bridge result on the client socket.
func relayResponsesStream(session *bfws.Session, ctx *schemas.BifrostContext, req *schemas.BifrostResponsesRequest, stream <-chan *schemas.BifrostStreamChunk) {
	defer completeTrace(ctx)

	// Relay streaming chunks as WS messages
	for chunk := range stream {
		if chunk == nil {
			continue
		}

		chunkJSON, err := sonic.Marshal(chunk)
		if err != nil {
			logger.Warn("failed to marshal stream chunk: %v", err)
			continue
		}

		if writeErr := session.WriteMessage(ws.TextMessage, chunkJSON); writeErr != nil {
			return
		}

		// Track terminal responses for session chaining and close classification.
		if chunk.BifrostResponsesStreamResponse != nil && !bifrost.IsLocalAnswer(ctx) &&
			isTerminalStreamType(chunk.BifrostResponsesStreamResponse.Type) {
			session.MarkResponsesTurnCompleted()
			if chunk.BifrostResponsesStreamResponse.Response != nil &&
				chunk.BifrostResponsesStreamResponse.Response.ID != nil &&
				*chunk.BifrostResponsesStreamResponse.Response.ID != "" {
				session.SetLastResponseID(*chunk.BifrostResponsesStreamResponse.Response.ID)
			}
			if keyID, _ := ctx.Value(schemas.BifrostContextKeySelectedKeyID).(string); keyID != "" &&
				isServedResponsesTurn(chunk.BifrostResponsesStreamResponse.Type) {
				ri := chunk.BifrostResponsesStreamResponse.ExtraFields.RoutingInfo
				if ri.Provider == "" {
					ri.Provider, ri.Model = req.Provider, req.Model
				}
				session.SetResponsesTurn(schemas.Route{Provider: ri.Provider, Model: ri.Model, KeyID: keyID}, nil, "", false)
			}
		}
	}
}

// writeWSError sends a JSON error event to a WebSocket write target.
// Accepts either a raw *ws.Conn (pre-session) or a *bfws.Session (mutex-protected).
func writeWSError(w wsWriter, status int, code, message string) {
	data, err := wsErrorEvent(status, code, message)
	if err != nil {
		return
	}
	w.WriteMessage(ws.TextMessage, data)
}

// wsErrorEvent encodes the JSON error event writeWSError sends.
func wsErrorEvent(status int, code, message string) ([]byte, error) {
	return sonic.Marshal(schemas.WebSocketErrorEvent{
		Type:   schemas.WSEventError,
		Status: status,
		Error: &schemas.WebSocketErrorBody{
			Code:    code,
			Message: message,
		},
	})
}

// writeWSBifrostError converts a BifrostError to a WS error event.
func writeWSBifrostError(w wsWriter, bifrostErr *schemas.BifrostError) {
	status, code, msg := wsBifrostErrorFields(bifrostErr)
	writeWSError(w, status, code, msg)
}

// wsBifrostErrorFields is the status, code and message a BifrostError is sent as on a WS error event.
func wsBifrostErrorFields(bifrostErr *schemas.BifrostError) (int, string, string) {
	status := 500
	if bifrostErr.StatusCode != nil && *bifrostErr.StatusCode > 0 {
		status = *bifrostErr.StatusCode
	}
	code := "server_error"
	msg := "internal server error"
	if bifrostErr.Error != nil {
		if bifrostErr.Error.Code != nil && *bifrostErr.Error.Code != "" {
			code = *bifrostErr.Error.Code
		} else if bifrostErr.Error.Type != nil && *bifrostErr.Error.Type != "" {
			code = *bifrostErr.Error.Type
		}
		if bifrostErr.Error.Message != "" {
			msg = bifrostErr.Error.Message
		}
	}
	return status, code, msg
}

// Check only input on native dispatch. Hooks can edit nested fields in place.
func (f *responsesFrame) upstreamEvent(admitted *schemas.BifrostResponsesRequest, nativeModel string, store *bool) ([]byte, error) {
	m := maps.Clone(f.raw)
	var before ResponsesRequestInput
	raw := m["input"]
	if len(raw) > 0 {
		if err := sonic.Unmarshal(raw, &before); err != nil {
			return nil, err
		}
	}
	originalInput := before.messages()
	changed := len(originalInput) != len(admitted.Input)
	for i := 0; !changed && i < len(originalInput); i++ {
		changed = !reflect.DeepEqual(&originalInput[i], &admitted.Input[i])
	}
	if changed {
		var original []json.RawMessage
		if len(raw) > 0 && raw[0] == '[' {
			if err := sonic.Unmarshal(raw, &original); err != nil {
				return nil, err
			}
		}
		// Inserting or removing instructions can also move an item.
		// Match its typed contents, consuming identical items in order.
		untouched := make(map[string][]json.RawMessage, len(original))
		for i, raw := range original {
			if i >= len(originalInput) {
				break
			}
			value, err := schemas.MarshalSorted(&originalInput[i])
			if err != nil {
				return nil, err
			}
			untouched[string(value)] = append(untouched[string(value)], raw)
		}
		items := make([]json.RawMessage, len(admitted.Input))
		for i := range admitted.Input {
			value, err := schemas.MarshalSorted(&admitted.Input[i])
			if err != nil {
				return nil, err
			}
			items[i] = value
			if matches := untouched[string(value)]; len(matches) > 0 {
				items[i] = matches[0]
				untouched[string(value)] = matches[1:]
			}
		}
		data, err := sonic.Marshal(items)
		if err != nil {
			return nil, err
		}
		m["input"] = data
	}
	current, err := wsParamFields(admitted.Params)
	if err != nil {
		return nil, err
	}
	for k := range f.params {
		if _, ok := current[k]; !ok {
			delete(m, k)
		}
	}
	for k, value := range current {
		if !bytes.Equal(f.params[k], value) {
			m[k] = value
		}
	}
	modelBytes, err := sonic.Marshal(nativeModel)
	if err != nil {
		return nil, err
	}
	m["model"] = json.RawMessage(modelBytes)
	delete(m, "fallbacks")

	if store != nil {
		storeBytes, err := sonic.Marshal(*store)
		if err != nil {
			return nil, err
		}
		m["store"] = json.RawMessage(storeBytes)
	}

	return sonic.Marshal(m)
}

func wsParamFields(p *schemas.ResponsesParameters) (map[string]json.RawMessage, error) {
	if p == nil {
		return nil, nil
	}
	fields, err := schemas.ConvertViaJSON[map[string]json.RawMessage](p)
	if err != nil {
		return nil, err
	}
	for k, v := range p.ExtraParams {
		switch k {
		case "type", "generate", "stream_id", "input", "model", "store", "fallbacks":
			continue
		}
		fields[k], err = schemas.MarshalSorted(v)
		if err != nil {
			return nil, err
		}
	}
	return fields, nil
}

// completeTrace flushes the trace so the log entry is persisted to the log store.
func completeTrace(ctx *schemas.BifrostContext) {
	if ctx == nil {
		return
	}
	tracer, ok := ctx.Value(schemas.BifrostContextKeyTracer).(schemas.Tracer)
	if !ok || tracer == nil {
		return
	}
	traceID, ok := ctx.Value(schemas.BifrostContextKeyTraceID).(string)
	if !ok || traceID == "" {
		return
	}
	tracer.CompleteAndFlushTrace(traceID)
}

var errModelFormat = errorf("model should be in provider/model format")

func errorf(msg string) error {
	return &simpleError{msg: msg}
}

type simpleError struct {
	msg string
}

func (e *simpleError) Error() string {
	return e.msg
}

// recordUpstreamProcessingRegion records on ctx the processing region of the upstream connection a
// WebSocket or realtime turn is sent to, read from the provider instance that built the URL the
// connection was dialed to. Turns are priced for that region even if the provider's configuration
// changes while the connection stays open.
func recordUpstreamProcessingRegion(ctx *schemas.BifrostContext, provider any) {
	ctx.SetValue(schemas.BifrostContextKeyProcessingRegion, schemas.ProviderProcessingRegion(provider))
}
