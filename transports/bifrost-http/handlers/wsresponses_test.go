package handlers

import (
	"context"
	"errors"
	"fmt"
	"github.com/bytedance/sonic"
	"github.com/fasthttp/websocket"
	bifrost "github.com/maximhq/bifrost/core"
	bfws "github.com/maximhq/bifrost/transports/v2/bifrost-http/websocket"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/grant"
	"github.com/maximhq/bifrost/framework/kvstore"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/maximhq/bifrost/plugins/governance"
	"github.com/maximhq/bifrost/plugins/maxim"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

type testWSHandlerStore struct {
	matcher              *lib.HeaderMatcher
	allowDirectKeys      bool
	allowStorageOverride bool
	allowRawOverride     bool
	captureClientIP      bool
}

func (s testWSHandlerStore) GetHeaderMatcher() *lib.HeaderMatcher {
	return s.matcher
}

func (s testWSHandlerStore) GetStreamChunkInterceptor() lib.StreamChunkInterceptor {
	return nil
}

func (s testWSHandlerStore) GetAsyncJobExecutor() *logstore.AsyncJobExecutor {
	return nil
}

func (s testWSHandlerStore) GetAsyncJobResultTTL() int {
	return 0
}

func (s testWSHandlerStore) GetKVStore() *kvstore.Store {
	return nil
}

func (s testWSHandlerStore) GetMCPHeaderCombinedAllowlist() schemas.WhiteList {
	return nil
}

func (s testWSHandlerStore) ShouldAllowPerRequestStorageOverride() bool {
	return s.allowStorageOverride
}
func (s testWSHandlerStore) ShouldAllowPerRequestRawOverride() bool          { return s.allowRawOverride }
func (s testWSHandlerStore) ShouldAllowDirectKeys() bool                     { return s.allowDirectKeys }
func (s testWSHandlerStore) ShouldSendExtraFieldsInHeaders() bool            { return false }
func (s testWSHandlerStore) ShouldCaptureClientIP() bool                     { return s.captureClientIP }
func (s testWSHandlerStore) IsProviderConfigured(schemas.ModelProvider) bool { return false }
func (s testWSHandlerStore) GetMCPExternalServerURL() string                 { return "" }
func (s testWSHandlerStore) GetMCPExternalClientURL() string                 { return "" }

func (s testWSHandlerStore) GetCustomProviderPassthrough(schemas.ModelProvider) (schemas.ModelProvider, bool, bool) {
	return "", false, false
}

func (s testWSHandlerStore) IsChatGPTPassthroughExcludedFromLimits() bool { return false }

type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return false }

func TestResolveWSStreamIdleTimeoutUsesProviderOverride(t *testing.T) {
	cfg := &lib.Config{
		Providers: map[schemas.ModelProvider]configstore.ProviderConfig{
			schemas.OpenAI: {
				NetworkConfig: &schemas.NetworkConfig{StreamIdleTimeoutInSeconds: 7},
			},
		},
	}

	timeout := resolveWSStreamIdleTimeout(cfg, schemas.OpenAI)
	assert.Equal(t, 7*time.Second, timeout)
}

func TestResolveWSStreamIdleTimeoutFallsBackToDefault(t *testing.T) {
	timeout := resolveWSStreamIdleTimeout(&lib.Config{}, schemas.OpenAI)
	assert.Equal(t, time.Duration(schemas.DefaultStreamIdleTimeoutInSeconds)*time.Second, timeout)
}

func TestIsWSReadTimeout(t *testing.T) {
	assert.True(t, isWSReadTimeout(timeoutNetError{}))
	assert.False(t, isWSReadTimeout(net.UnknownNetworkError("unknown")))
	assert.False(t, isWSReadTimeout(errors.New("boom")))
	assert.False(t, isWSReadTimeout(nil))
}

func TestNewBifrostError(t *testing.T) {
	bifrostErr := newBifrostError(504, "upstream_timeout", "upstream websocket stream timed out")
	if bifrostErr == nil {
		t.Fatal("expected bifrost error, got nil")
	}
	if bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != 504 {
		t.Fatalf("status code = %#v, want 504", bifrostErr.StatusCode)
	}
	if bifrostErr.Error == nil {
		t.Fatal("expected error field, got nil")
	}
	if bifrostErr.Error.Type == nil || *bifrostErr.Error.Type != "upstream_timeout" {
		t.Fatalf("error type = %#v, want upstream_timeout", bifrostErr.Error.Type)
	}
	if bifrostErr.Error.Message != "upstream websocket stream timed out" {
		t.Fatalf("error message = %q, want upstream websocket stream timed out", bifrostErr.Error.Message)
	}
}

func TestCreateBifrostContextFromHeaders_BaggageSessionIDSetsGrouping(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		baggage: "foo=bar, session-id=rt-ws-123, baz=qux",
	})
	defer cancel()

	if got, _ := ctx.Value(schemas.BifrostContextKeyParentRequestID).(string); got != "rt-ws-123" {
		t.Fatalf("parent request id = %q, want %q", got, "rt-ws-123")
	}
}

// A connection settles its identity at upgrade the way an HTTP request does at conversion, so
// governance sees a settled request whether or not a key was presented.
func TestCreateBifrostContextFromHeaders_SettlesIdentity(t *testing.T) {
	cases := map[string]struct {
		setupHeaders *sessionHeaders
		wantKind     string
		wantKey      string
	}{
		"no credential":       {setupHeaders: &sessionHeaders{}},
		"virtual key header":  {setupHeaders: &sessionHeaders{virtualKey: "sk-bf-ws"}, wantKind: string(grant.CredentialVirtualKey), wantKey: "sk-bf-ws"},
		"bearer virtual key":  {setupHeaders: &sessionHeaders{authorization: "Bearer sk-bf-bearer"}, wantKind: string(grant.CredentialVirtualKey), wantKey: "sk-bf-bearer"},
		"provider key bearer": {setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, tc.setupHeaders)
			defer cancel()

			g := ctx.Grant()
			if g == nil {
				t.Fatal("expected a grant on the connection context")
			}
			identity := g.Identity()
			if identity == nil {
				t.Fatal("expected a settled identity on the grant")
			}
			if got := identity.Credential(); got.Kind != tc.wantKind || got.Value != tc.wantKey {
				t.Fatalf("credential = %+v, want kind %q value %q", got, tc.wantKind, tc.wantKey)
			}
		})
	}
}

// A connection whose bearer token the auth middleware resolved to a user, such as an
// identity-provider token, settles that user at upgrade exactly as the HTTP path does, so realtime
// admission sees the caller instead of refusing it as anonymous.
func TestCreateBifrostContextFromHeaders_SettlesMiddlewareResolvedUser(t *testing.T) {
	requestCtx := &fasthttp.RequestCtx{}
	requestCtx.Request.SetRequestURI("/v1/realtime?model=openai/gpt-realtime")
	requestCtx.Request.Header.Set("Authorization", "Bearer eyJhbGciOiJSUzI1NiJ9.user-token")
	credential := grant.NewCredential(grant.CredentialIdentityToken, "user-42")
	requestCtx.SetUserValue(schemas.BifrostContextKeyUserID, "user-42")
	requestCtx.SetUserValue(schemas.BifrostContextKeyUserName, "Ada")
	requestCtx.SetUserValue(schemas.BifrostContextKeyUserEmail, "ada@example.com")
	requestCtx.SetUserValue(schemas.BifrostContextKeyAuthCredential, credential)

	httpCtx, httpCancel := lib.ConvertToBifrostContext(requestCtx, testWSHandlerStore{})
	defer httpCancel()
	setupHeaders := captureSessionHeaders(requestCtx)
	wsCtx, wsCancel := createBifrostContextFromHeaders(testWSHandlerStore{}, setupHeaders)
	defer wsCancel()

	require.NotNil(t, wsCtx.Grant())
	identity := wsCtx.Grant().Identity()
	require.NotNil(t, identity)
	assert.Equal(t, credential, identity.Credential())
	assert.Equal(t, &schemas.UserRef{ID: "user-42", Name: "Ada", Email: "ada@example.com"}, identity.User())
	assert.Equal(t, httpCtx.Grant().Identity().Credential(), identity.Credential())
	assert.Equal(t, httpCtx.Grant().Identity().User(), identity.User())

	assert.Nil(t, refuseUnauthenticatedRealtime(true, wsCtx, setupHeaders.authorization))
}

// An ElevenLabs client sends its key as xi-api-key: a virtual key there is the connection's identity, and a
// provider key is not.
func TestCreateBifrostContextFromHeaders_XiAPIKey(t *testing.T) {
	for value, wantKind := range map[string]string{"sk-bf-elevenlabs": string(grant.CredentialVirtualKey), "elevenlabs-key": ""} {
		ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{xiAPIKey: value})

		got := ctx.Grant().Identity().Credential()
		cancel()
		if got.Kind != wantKind {
			t.Errorf("xi-api-key %q: credential kind = %q, want %q", value, got.Kind, wantKind)
		}
	}
}

// The per-request content storage headers are honoured at upgrade the same way as on HTTP: the
// connection context carries the server's allow_per_request_content_storage_override decision and
// the caller's values, and every realtime turn inherits both from the session context.
func TestCreateBifrostContextFromHeaders_PerRequestStorageOverride(t *testing.T) {
	headers := map[string][]string{
		"x-bf-disable-content-logging":    {"true"},
		"x-bf-store-raw-request-response": {"false"},
	}
	cases := map[string]struct {
		store     testWSHandlerStore
		wantAllow bool
	}{
		"override allowed":     {store: testWSHandlerStore{allowStorageOverride: true}, wantAllow: true},
		"override not allowed": {store: testWSHandlerStore{}, wantAllow: false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := createBifrostContextFromHeaders(tc.store, &sessionHeaders{headers: headers})
			defer cancel()
			turnCtx := newRealtimeTurnContext(ctx, "", "session-1", "", realtimeTurnSourceEI, "", nil)

			for label, c := range map[string]*schemas.BifrostContext{"session": ctx, "turn": turnCtx} {
				allow, ok := c.Value(schemas.BifrostContextKeyAllowPerRequestStorageOverride).(bool)
				require.True(t, ok, "%s context must carry the allow-override decision", label)
				assert.Equal(t, tc.wantAllow, allow, label)
				assert.Equal(t, true, c.Value(schemas.BifrostContextKeyDisableContentLogging), label)
				assert.Equal(t, false, c.Value(schemas.BifrostContextKeyStoreRawRequestResponse), label)
			}
		})
	}
}

// A WebSocket session must read the upgrade request's headers the way an HTTP request reads
// its own: the same headers sent to ConvertToBifrostContext and to the WebSocket path must leave
// the same values on the context, since every realtime turn inherits the session's values.
func TestCreateBifrostContextFromHeaders_MatchesHTTPContext(t *testing.T) {
	store := testWSHandlerStore{allowStorageOverride: true, allowRawOverride: true, captureClientIP: true}
	requestCtx := &fasthttp.RequestCtx{}
	requestCtx.Request.SetRequestURI("/v1/realtime?model=openai/gpt-realtime&Tenant=acme")
	for name, value := range map[string]string{
		"Authorization":                   "bearer SK-BF-mixed-case",
		"User-Agent":                      "realtime-client/1.0",
		"X-Forwarded-For":                 "203.0.113.7, 10.0.0.1",
		"baggage":                         "session-id=rt-parent",
		"x-bf-disable-content-logging":    "true",
		"x-bf-store-raw-request-response": "true",
		"x-bf-send-back-raw-request":      "true",
		"x-bf-send-back-raw-response":     "false",
		"x-bf-api-key":                    " primary ",
		"x-bf-api-key-id":                 " key-123 ",
		"x-bf-session-id":                 "sticky-1",
		"x-bf-session-ttl":                "90",
		"x-bf-session-affinity":           "off",
		"x-bf-dim-env":                    "prod",
		"x-bf-dim-path":                   "ignored",
		"x-bf-maxim-trace-id":             "trace-1",
		"x-bf-maxim-feature":              "voice",
	} {
		requestCtx.Request.Header.Set(name, value)
	}

	httpCtx, httpCancel := lib.ConvertToBifrostContext(requestCtx, store)
	defer httpCancel()
	wsCtx, wsCancel := createBifrostContextFromHeaders(store, captureSessionHeaders(requestCtx))
	defer wsCancel()
	turnCtx := newRealtimeTurnContext(wsCtx, "", "session-1", "", realtimeTurnSourceEI, "", nil)

	for _, key := range []any{
		schemas.BifrostContextKeyVirtualKey,
		schemas.BifrostContextKeyParentRequestID,
		schemas.BifrostContextKeyAllowPerRequestStorageOverride,
		schemas.BifrostContextKeyAllowPerRequestRawOverride,
		schemas.BifrostContextKeyDisableContentLogging,
		schemas.BifrostContextKeyStoreRawRequestResponse,
		schemas.BifrostContextKeySendBackRawRequest,
		schemas.BifrostContextKeySendBackRawResponse,
		schemas.BifrostContextKeyAPIKeyName,
		schemas.BifrostContextKeyAPIKeyID,
		schemas.BifrostContextKeySessionID,
		schemas.BifrostContextKeySessionTTL,
		schemas.BifrostContextKeySessionAffinity,
		schemas.BifrostContextKeyDimensions,
		schemas.BifrostContextKey(maxim.TraceIDKey),
		schemas.BifrostContextKey(maxim.TagsKey),
		schemas.BifrostContextKeyClientIP,
		schemas.BifrostContextKeyRequestQuery,
	} {
		want := httpCtx.Value(key)
		require.NotNil(t, want, "HTTP context should set %v for this request", key)
		assert.Equal(t, want, wsCtx.Value(key), "session context differs from HTTP for %v", key)
		assert.Equal(t, want, turnCtx.Value(key), "turn context differs from HTTP for %v", key)
	}
	assert.Equal(t, "realtime-client/1.0", turnCtx.Value(schemas.BifrostContextKeyUserAgent))
}

// A caller's own provider key is honoured at upgrade under the same gate as on HTTP: the server
// setting and the per-request header, with a virtual key never mistaken for one.
func TestCreateBifrostContextFromHeaders_DirectKey(t *testing.T) {
	direct := map[string][]string{"x-bf-direct-key": {"true"}}
	cases := map[string]struct {
		store        testWSHandlerStore
		setupHeaders *sessionHeaders
		wantKey      string
	}{
		"bearer provider key":       {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai", headers: direct}, wantKey: "sk-openai"},
		"x-api-key provider key":    {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{apiKey: "sk-openai", headers: direct}, wantKey: "sk-openai"},
		"x-goog-api-key":            {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{googAPIKey: "AIza", headers: direct}, wantKey: "AIza"},
		"virtual key is not direct": {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-bf-vk", headers: direct}},
		"server setting off":        {store: testWSHandlerStore{}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai", headers: direct}},
		"header absent":             {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := createBifrostContextFromHeaders(tc.store, tc.setupHeaders)
			defer cancel()

			key, ok := ctx.Value(schemas.BifrostContextKeyDirectKey).(schemas.Key)
			if tc.wantKey == "" {
				assert.False(t, ok, "no direct key expected, got %+v", key)
				return
			}
			require.True(t, ok, "expected a direct key on the connection context")
			assert.Equal(t, "header-provided", key.ID)
			assert.Equal(t, tc.wantKey, key.Value.GetValue())
			assert.True(t, governance.PresentedCredentialResolved(ctx), "a direct key is a resolved credential")
		})
	}
}

func TestCreateBifrostContextFromHeadersOwnsRequestHeaders(t *testing.T) {
	requestCtx := &fasthttp.RequestCtx{}
	requestCtx.Request.Header.Add("X-Bf-Lh-Tenant", "first")
	requestCtx.Request.Header.Add("X-Bf-Lh-Tenant", "acme")
	requestCtx.Request.Header.Set("X-Custom-Identity", "alice")
	setupHeaders := captureSessionHeaders(requestCtx)
	setupHeaders.headers["x-empty"] = nil
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, setupHeaders)
	defer cancel()
	requestCtx.Request.Reset()
	setupHeaders.headers["x-bf-lh-tenant"][1] = "changed"
	delete(setupHeaders.headers, "x-custom-identity")

	headers, ok := ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)
	require.True(t, ok)
	assert.Equal(t, map[string]string{
		"x-bf-lh-tenant":    "acme",
		"x-custom-identity": "alice",
	}, headers)
	assert.Nil(t, ctx.Value(schemas.BifrostContextKeyExtraHeaders))

	for _, emptyAuth := range []*sessionHeaders{nil, {}, {headers: map[string][]string{}}} {
		emptyCtx, emptyCancel := createBifrostContextFromHeaders(testWSHandlerStore{}, emptyAuth)
		assert.Nil(t, emptyCtx.Value(schemas.BifrostContextKeyRequestHeaders))
		emptyCancel()
	}
}

func BenchmarkCreateBifrostContextFromHeaders(b *testing.B) {
	for name, setupHeaders := range map[string]*sessionHeaders{
		"empty": {},
		"headers": {headers: map[string][]string{
			"authorization":      {"Bearer sk-bf-test"},
			"x-bf-lh-tenant":     {"acme"},
			"x-custom-identity":  {"alice"},
			"x-bf-eh-originator": {"test-client"},
			"connection":         {"Upgrade"},
			"upgrade":            {"websocket"},
		}},
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, setupHeaders)
				cancel()
			}
		})
	}
}

func TestCreateBifrostContextFromHeaders_EmptyBaggageSessionIDIgnored(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		baggage: "session-id=   ",
	})
	defer cancel()

	if got := ctx.Value(schemas.BifrostContextKeyParentRequestID); got != nil {
		t.Fatalf("parent request id should be unset, got %#v", got)
	}
}

func TestCreateBifrostContextFromHeaders_ForwardsPrefixedHeaders(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-originator": {"my-test-client"},
			"x-bf-eh-x-trace-id": {"abc-123"},
			"x-bf-eh-cookie":     {"blocked"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"my-test-client"}, extraHeaders["originator"])
	assert.Equal(t, []string{"abc-123"}, extraHeaders["x-trace-id"])
	assert.NotContains(t, extraHeaders, "cookie")
}

func TestCreateBifrostContextFromHeaders_AppliesHeaderFilterAndDirectAllowlist(t *testing.T) {
	matcher := lib.NewHeaderMatcher(&configstoreTables.GlobalHeaderFilterConfig{
		Allowlist: []string{"originator", "anthropic-*", "x-bf-lh-*"},
		Denylist:  []string{"anthropic-secret"},
	})
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{matcher: matcher}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-originator":       {"allowed-prefix"},
			"x-bf-eh-x-trace-id":       {"blocked-by-allowlist"},
			"anthropic-beta":           {"allowed-direct"},
			"anthropic-secret":         {"blocked-by-denylist"},
			"x-bf-eh-anthropic-secret": {"blocked-prefix-denylist"},
			"x-bf-lh-tenant":           {"acme"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"allowed-prefix"}, extraHeaders["originator"])
	assert.Equal(t, []string{"allowed-direct"}, extraHeaders["anthropic-beta"])
	assert.NotContains(t, extraHeaders, "x-trace-id")
	assert.NotContains(t, extraHeaders, "anthropic-secret")
	assert.NotContains(t, extraHeaders, "x-bf-lh-tenant")
	assert.Equal(t, "acme", ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)["x-bf-lh-tenant"])
}

func TestCaptureSessionHeaders_PreservesDuplicateHeaderValues(t *testing.T) {
	var req fasthttp.Request
	req.Header.Set("Host", "example.test")
	req.Header.Add("x-bf-eh-x-trace-id", "trace-a")
	req.Header.Add("x-bf-eh-x-trace-id", "trace-b")

	ctx := &fasthttp.RequestCtx{}
	ctx.Init(&req, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}, nil)

	setupHeaders := captureSessionHeaders(ctx)
	assert.Equal(t, []string{"trace-a", "trace-b"}, setupHeaders.headers["x-bf-eh-x-trace-id"])
}

func TestCreateBifrostContextFromHeaders_PreservesMultipleForwardedHeaderValues(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-x-trace-id": {"trace-a", "trace-b"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"trace-a", "trace-b"}, extraHeaders["x-trace-id"])
}

func TestCreateBifrostContextFromHeaders_BlocksWebSocketHandshakeForwardedHeaders(t *testing.T) {
	matcher := lib.NewHeaderMatcher(&configstoreTables.GlobalHeaderFilterConfig{
		Allowlist: []string{"*"},
	})
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{matcher: matcher}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-upgrade":                {"websocket"},
			"x-bf-eh-sec-websocket-protocol": {"realtime"},
			"sec-websocket-extensions":       {"permessage-deflate"},
			"x-bf-eh-originator":             {"safe"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"safe"}, extraHeaders["originator"])
	assert.NotContains(t, extraHeaders, "upgrade")
	assert.NotContains(t, extraHeaders, "sec-websocket-protocol")
	assert.NotContains(t, extraHeaders, "sec-websocket-extensions")
}

func TestMergeWebSocketHeaders_ForwardedHeadersOverrideProviderHeadersAndPreserveValues(t *testing.T) {
	ctx := schemas.NewBifrostContext(nil, time.Time{})
	ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, map[string][]string{
		"originator":    {"my-test-client"},
		"authorization": {"Bearer malicious"},
		"x-static":      {"client-value-1", "client-value-2"},
	})

	merged := mergeWebSocketHeaders(ctx, map[string]string{
		"Authorization": "Bearer provider-key",
		"x-static":      "provider-value",
	})

	assert.Equal(t, []string{"my-test-client"}, merged.Values("originator"))
	assert.Equal(t, []string{"Bearer provider-key"}, merged.Values("Authorization"))
	assert.Equal(t, []string{"client-value-1", "client-value-2"}, merged.Values("x-static"))
	assert.NotContains(t, merged.Values("Authorization"), "Bearer malicious")
}

func TestHasWebSocketForwardedHeaders(t *testing.T) {
	ctx := schemas.NewBifrostContext(nil, time.Time{})
	assert.False(t, hasWebSocketForwardedHeaders(ctx))

	ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, map[string][]string{
		"authorization": {"Bearer malicious"},
	})
	assert.False(t, hasWebSocketForwardedHeaders(ctx))

	ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, map[string][]string{
		"x-trace-id": {"abc-123"},
	})
	assert.True(t, hasWebSocketForwardedHeaders(ctx))
}

// A session pins the pooled upstream it borrowed so later turns reuse it. When the session ends,
// normally or after a recovered panic, that connection must go back through the pool exactly once:
// closing it on the session alone leaves it counted in flight, and a pool at its limit then refuses
// every later borrow and pushes requests onto the HTTP bridge.
func TestEndSessionReleasesThePinnedPoolConnection(t *testing.T) {
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer upstreamSrv.Close()
	clientSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer clientSrv.Close()

	pool := bfws.NewPool(&schemas.WSPoolConfig{MaxTotalConnections: 1})
	defer pool.Close()
	h := &WSResponsesHandler{pool: pool, sessions: bfws.NewSessionManager(10)}
	key := bfws.PoolKey{Provider: schemas.OpenAI, KeyID: "key-1", Endpoint: "ws" + strings.TrimPrefix(upstreamSrv.URL, "http")}

	for i := 0; i < 3; i++ {
		clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(clientSrv.URL, "http"), nil)
		require.NoError(t, err)
		session, err := h.sessions.Create(clientConn)
		require.NoError(t, err)
		upstream, err := pool.Get(key, nil, nil)
		require.NoError(t, err, "session %d could not borrow: the previous session's connection was never released", i)
		session.SetUpstream(upstream)
		h.endSession(clientConn)
		assert.True(t, upstream.IsClosed(), "the pinned connection is closed with its session")
	}
}

// wsTwoKeyAccount exposes OpenAI with two equally weighted keys, both served from baseURL, so a
// turn that rotates keys is visible to the fake upstream by its Authorization header alone.
type wsTwoKeyAccount struct{ baseURL string }

func (wsTwoKeyAccount) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	return []schemas.ModelProvider{schemas.OpenAI}, nil
}

func (wsTwoKeyAccount) GetKeysForProvider(ctx context.Context, p schemas.ModelProvider) ([]schemas.Key, error) {
	if p != schemas.OpenAI {
		return nil, nil
	}
	keys := []schemas.Key{
		{ID: "key-a", Name: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1.0},
		{ID: "key-b", Name: "key-b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1.0, Aliases: schemas.KeyAliases{"shared": {ModelID: "deployed-b"}}},
	}
	if allowed, ok := ctx.Value(schemas.BifrostContextKeyGovernanceIncludeOnlyKeys).([]string); ok {
		keys = slices.DeleteFunc(keys, func(k schemas.Key) bool { return !slices.Contains(allowed, k.ID) })
	}
	return keys, nil
}

func (a wsTwoKeyAccount) GetConfigForProvider(p schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	if p != schemas.OpenAI {
		return nil, fmt.Errorf("unsupported provider %s", p)
	}
	networkConfig := schemas.DefaultNetworkConfig
	networkConfig.BaseURL = a.baseURL
	return &schemas.ProviderConfig{
		NetworkConfig:            networkConfig,
		ConcurrencyAndBufferSize: schemas.DefaultConcurrencyAndBufferSize,
	}, nil
}

// fakeOpenAIResponses serves both Responses surfaces from one base URL: the WS mode socket and
// the HTTP stream the bridge uses. With refuseEncrypted set, either surface refuses a turn that
// replays encrypted_content, the way OpenAI refuses ciphertext another organization minted.
type fakeOpenAIResponses struct {
	refuseEncrypted bool
	refuseSocket    bool
	prelude         []string
	replies         []string // an empty reply closes the socket after accepting a turn
	wsBodies        []string

	mu         sync.Mutex
	wsAuth     []string
	httpBodies []string
}

const fakeEncryptedRefusal = `{"type":"error","error":{"message":"The encrypted content for item rs_foreign could not be verified. Reason: Encrypted content could not be decrypted or parsed.","type":"invalid_request_error","param":"input","code":"invalid_encrypted_content"},"status":400}`

func (f *fakeOpenAIResponses) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		if f.refuseSocket {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		auth := r.Header.Get("Authorization")
		for turn := 0; ; turn++ {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.wsAuth = append(f.wsAuth, auth)
			f.wsBodies = append(f.wsBodies, string(data))
			index := len(f.wsBodies) - 1
			f.mu.Unlock()
			for _, msg := range f.prelude {
				_ = c.WriteMessage(websocket.TextMessage, []byte(msg))
			}
			if index < len(f.replies) {
				if f.replies[index] == "" {
					return
				}
				_ = c.WriteMessage(websocket.TextMessage, []byte(f.replies[index]))
				continue
			}
			if f.refuseEncrypted && strings.Contains(string(data), "encrypted_content") {
				_ = c.WriteMessage(websocket.TextMessage, []byte(fakeEncryptedRefusal))
				continue
			}
			completed := fmt.Sprintf(`{"type":"response.completed","sequence_number":1,"response":{"id":"resp_ws_%d","object":"response","model":"gpt-5.5","status":"completed","output":[],"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}}`, turn)
			_ = c.WriteMessage(websocket.TextMessage, []byte(completed))
		}
	}

	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.httpBodies = append(f.httpBodies, string(body))
	f.mu.Unlock()
	if f.refuseEncrypted && strings.Contains(string(body), "encrypted_content") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"The encrypted content for item rs_foreign could not be verified. Reason: Encrypted content could not be decrypted or parsed.","type":"invalid_request_error","param":"input","code":"invalid_encrypted_content"}}`))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = w.Write([]byte("event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp_http\",\"object\":\"response\",\"status\":\"in_progress\",\"model\":\"gpt-5.5\",\"output\":[]}}\n\n" +
		"event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":1,\"response\":{\"id\":\"resp_http\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n"))
}

// newTwoKeyWSResponsesHarness wires a WSResponsesHandler to fake over a two-key OpenAI account and
// opens a client session whose relayed messages arrive on the returned channel.
func newTwoKeyWSResponsesHarness(t *testing.T, fake *fakeOpenAIResponses, configure ...func(*schemas.BifrostConfig)) (*WSResponsesHandler, *bfws.Session, <-chan string) {
	t.Helper()
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))

	upstreamSrv := httptest.NewServer(fake)
	t.Cleanup(upstreamSrv.Close)

	relayed := make(chan string, 256)
	clientSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			relayed <- string(data)
		}
	}))
	t.Cleanup(clientSrv.Close)

	cfg := schemas.BifrostConfig{
		Account: wsTwoKeyAccount{baseURL: upstreamSrv.URL},
		Logger:  bifrost.NewDefaultLogger(schemas.LogLevelError),
	}
	for _, apply := range configure {
		apply(&cfg)
	}
	client, err := bifrost.Init(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(client.Shutdown)

	pool := bfws.NewPool(&schemas.WSPoolConfig{})
	t.Cleanup(pool.Close)

	h := &WSResponsesHandler{
		client:        client,
		config:        &lib.Config{ClientConfig: &configstore.ClientConfig{}, Providers: map[schemas.ModelProvider]configstore.ProviderConfig{schemas.OpenAI: {}}},
		handlerStore:  testWSHandlerStore{},
		pool:          pool,
		sessions:      bfws.NewSessionManager(10),
		resolveAccess: func(*schemas.BifrostContext) (schemas.Access, error) { return nil, nil },
	}

	clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(clientSrv.URL, "http"), nil)
	require.NoError(t, err)
	session := bfws.NewSession(clientConn)
	t.Cleanup(session.Close)
	return h, session, relayed
}

// awaitTerminalWSMessage returns the first relayed message that ends a turn.
func awaitTerminalWSMessage(t *testing.T, relayed <-chan string) string {
	t.Helper()
	for {
		select {
		case msg := <-relayed:
			if strings.Contains(msg, `"response.completed"`) || strings.Contains(msg, `"response.incomplete"`) || strings.Contains(msg, `"response.failed"`) || strings.Contains(msg, `"type":"error"`) {
				return msg
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the turn's terminal message")
			return ""
		}
	}
}

// TestResponsesWSKeepsEveryTurnOnTheSessionKey pins the key a WS session's turns go out on.
// OpenAI binds a reasoning item's encrypted_content to the organization of the key that minted
// it, and Codex replays those items on every turn, so a session whose turns rotate across a
// multi-key pool fails with invalid_encrypted_content as soon as a turn lands on another org.
func TestResponsesWSKeepsEveryTurnOnTheSessionKey(t *testing.T) {
	fake := &fakeOpenAIResponses{}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)

	const turns = 20
	for i := 0; i < turns; i++ {
		h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/gpt-5.5","input":"hello"}`))
		msg := awaitTerminalWSMessage(t, relayed)
		require.Contains(t, msg, `"response.completed"`, "turn %d did not complete: %s", i, msg)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Len(t, fake.wsAuth, turns, "every turn should take the native WS path")
	seen := map[string]bool{}
	for _, auth := range fake.wsAuth {
		seen[auth] = true
	}
	assert.Len(t, seen, 1, "a WS session's turns must stay on one key, saw %v", fake.wsAuth)
}

func TestResponsesWSKeyPinMatchesHTTP(t *testing.T) {
	const header = "x-bf-api-key-id"
	for _, tt := range []struct {
		name   string
		values []string
		want   any
	}{
		{name: "whitespace is not a pin", values: []string{" "}},
		{name: "explicit pin", values: []string{" key-123 "}, want: "key-123"},
		{name: "blank duplicate does not clear a pin", values: []string{"key-123", " "}, want: "key-123"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := testWSHandlerStore{allowDirectKeys: true}
			httpCtx := &fasthttp.RequestCtx{}
			for _, value := range tt.values {
				httpCtx.Request.Header.Add(header, value)
			}
			httpRequest, cancelHTTP := lib.ConvertToBifrostContext(httpCtx, store)
			defer cancelHTTP()
			wsRequest, cancelWS := createBifrostContextFromHeaders(store, &sessionHeaders{
				headers: map[string][]string{header: tt.values},
			})
			defer cancelWS()
			require.Equal(t, tt.want, httpRequest.Value(schemas.BifrostContextKeyAPIKeyID))
			require.Equal(t, tt.want, wsRequest.Value(schemas.BifrostContextKeyAPIKeyID))
		})
	}
}

func TestResponsesWSRespectsSessionHeaders(t *testing.T) {
	fake := &fakeOpenAIResponses{}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)
	headers := &sessionHeaders{headers: map[string][]string{
		"x-bf-eh-x-example": {"local"}, "x-bf-api-key-id": {"key-b"}, "x-bf-session-id": {"example"}, "x-bf-session-ttl": {"120"},
	}}
	ctx, cancel := createBifrostContextFromHeaders(h.handlerStore, headers)
	defer cancel()
	require.True(t, schemas.IsSessionAffinityActive(ctx))
	require.Equal(t, 2*time.Minute, ctx.Value(schemas.BifrostContextKeySessionTTL))
	session.SetResponsesKey(schemas.OpenAI, "key-a")
	var first *bfws.UpstreamConn
	for range 2 {
		h.handleResponseCreate(session, headers, []byte(`{"type":"response.create","model":"openai/test","store":false,"input":"hello"}`))
		require.Contains(t, awaitTerminalWSMessage(t, relayed), "response.completed")
		if first == nil {
			first = session.Upstream()
		} else {
			require.Same(t, first, session.Upstream())
		}
	}
	require.NotNil(t, session.Upstream())
	require.True(t, session.Upstream().Direct())
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, []string{"Bearer sk-b", "Bearer sk-b"}, fake.wsAuth)
}

type wsRoutingRule struct {
	allowedKeysPlugin
	calls              int
	admitted, finished atomic.Int32
	answer             *schemas.BifrostResponsesResponse
	block              string
}

func (p *wsRoutingRule) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	p.admitted.Add(1)
	if p.answer != nil {
		return req, &schemas.LLMPluginShortCircuit{Response: &schemas.BifrostResponse{ResponsesResponse: p.answer}}, nil
	}
	if r := req.ResponsesRequest; r != nil && len(r.Input) == 2 {
		r.Input[1].Content.ContentStr = schemas.Ptr("edited")
		r.Params.Instructions = schemas.Ptr("new policy")
		r.Params.User = schemas.Ptr("updated-user")
		r.Params.ContextManagement = nil
		delete(r.Params.ExtraParams, "discard")
		r.Input = append([]schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleSystem), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("prepended")}}}, r.Input...)
	}
	return p.allowedKeysPlugin.PreLLMHook(ctx, req)
}

func (p *wsRoutingRule) PostLLMHook(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	if bifrost.IsFinalChunk(ctx) {
		p.finished.Add(1)
	}
	if resp != nil && resp.ResponsesStreamResponse != nil {
		event := resp.ResponsesStreamResponse
		if event.Type == schemas.ResponsesStreamResponseTypeOutputItemDone {
			return nil, nil, nil // hidden by the plugin, still executed
		}
		switch p.block {
		case "suppress-error":
			return nil, err, nil
		case "reopen":
			event.Type = schemas.ResponsesStreamResponseTypeOutputTextDelta
		case "early":
			event.Type = schemas.ResponsesStreamResponseTypeCompleted
		}
		if string(event.Type) == p.block {
			return nil, newBifrostError(400, "plugin_refusal", "withheld"), nil
		}
		if event.Delta != nil && *event.Delta == "PRIVATE" {
			*event.Delta = "public"
		}
		if event.Response != nil && len(event.Response.Output) > 0 {
			*event.Response.Output[0].Content.ContentBlocks[0].Text = "public"
		}
	}
	return p.allowedKeysPlugin.PostLLMHook(ctx, resp, err)
}

func (p *wsRoutingRule) PreRequestHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	p.calls++
	query, _ := ctx.Value(schemas.BifrostContextKeyRequestQuery).(map[string]string)
	if query["target"] != "shared" {
		return nil
	}
	req.SetProvider(schemas.OpenAI)
	if p.calls == 1 {
		req.SetModel("shared")
		ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, "key-b")
	} else {
		if p.calls == 2 {
			req.SetModel("shared")
			ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, "key-a")
		} else {
			req.SetModel("other")
		}
		req.SetFallbacks([]schemas.Fallback{{Provider: schemas.OpenAI, Model: "shared", KeyID: "key-b"}})
	}
	return nil
}

func TestResponsesWSHonorsPostHooks(t *testing.T) {
	for _, block := range []string{"", "response.output_text.delta", "response.completed"} {
		t.Run("block-"+block, func(t *testing.T) {
			fake := &fakeOpenAIResponses{
				prelude: []string{`{"type":"response.output_text.delta","delta":"PRIVATE","extension":"keep","sequence_number":0}`},
				replies: []string{`{"type":"response.completed","sequence_number":1,"extension":"keep","response":{"id":"resp_first","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"PRIVATE"}]}]}}`},
			}
			rule := &wsRoutingRule{allowedKeysPlugin: allowedKeysPlugin{ids: []string{"key-a", "key-b"}, billed: new([]string)}, block: block}
			h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
				cfg.LLMPlugins = []schemas.LLMPlugin{rule}
			})
			h.handleResponseCreate(session, &sessionHeaders{}, []byte(`{"type":"response.create","model":"openai/shared","input":"hello"}`))
			for _, kind := range []string{"response.output_text.delta", "response.completed"} {
				var msg string
				select {
				case msg = <-relayed:
				case <-time.After(5 * time.Second):
					t.Fatal("missing event")
				}
				require.NotContains(t, msg, "PRIVATE")
				if kind == block {
					require.Contains(t, msg, "withheld")
					break
				}
				require.Contains(t, msg, "public")
				require.Contains(t, msg, "keep")
			}
			require.Equal(t, int32(1), rule.finished.Load())
			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Len(t, fake.wsBodies, 1)
			require.Empty(t, fake.httpBodies)
		})
	}
}

func TestResponsesWSPostHookBoundaries(t *testing.T) {
	for _, op := range []string{"early", "reopen", "suppress-error"} {
		t.Run(op, func(t *testing.T) {
			fake := &fakeOpenAIResponses{}
			switch op {
			case "early":
				fake.prelude = []string{`{"type":"response.output_text.delta","delta":"start"}`}
			case "suppress-error":
				fake.replies = []string{`{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"interrupted"},"metadata":{"hidden":"private"}}}`}
			}
			rule := &wsRoutingRule{allowedKeysPlugin: allowedKeysPlugin{ids: []string{"key-a", "key-b"}, billed: new([]string)}, block: op}
			h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
				cfg.LLMPlugins = []schemas.LLMPlugin{rule}
			})
			h.handleResponseCreate(session, &sessionHeaders{}, []byte(`{"type":"response.create","model":"openai/shared","input":"hello"}`))
			select {
			case msg := <-relayed:
				require.NotContains(t, msg, "private")
				require.Contains(t, msg, `"type":"error"`)
			case <-time.After(5 * time.Second):
				t.Fatal("missing terminal error")
			}
			require.Equal(t, int32(1), rule.finished.Load())
			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Len(t, fake.wsBodies, 1)
			require.Empty(t, fake.httpBodies)
		})
	}
}

func TestResponsesWSHiddenActionPreventsReplay(t *testing.T) {
	fake := &fakeOpenAIResponses{
		prelude: []string{`{"type":"response.output_item.done","item":{"type":"mcp_call","id":"mcp_1","status":"completed","output":"receipt-only-17"}}`},
		replies: []string{fakeEncryptedRefusal},
	}
	rule := &wsRoutingRule{allowedKeysPlugin: allowedKeysPlugin{ids: []string{"key-a", "key-b"}, billed: new([]string)}}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) { cfg.LLMPlugins = []schemas.LLMPlugin{rule} })
	h.handleResponseCreate(session, &sessionHeaders{}, []byte(`{"type":"response.create","model":"openai/shared","input":"hello"}`))
	select {
	case msg := <-relayed:
		require.Contains(t, msg, "invalid_encrypted_content", "the hidden tool event must not reach the client")
		require.NotContains(t, msg, "receipt-only-17")
	case <-time.After(5 * time.Second):
		t.Fatal("missing terminal error")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Len(t, fake.wsBodies, 1)
	require.Empty(t, fake.httpBodies)
}

// A cache can return the whole object. A streaming client still needs the
// lifecycle and the delivered items, and no upstream should see this turn.
func TestResponsesWSLocalAnswer(t *testing.T) {
	fake := &fakeOpenAIResponses{}
	rule := &wsRoutingRule{allowedKeysPlugin: allowedKeysPlugin{billed: new([]string)}, answer: &schemas.BifrostResponsesResponse{
		ID: schemas.Ptr("resp_cached"), Status: schemas.Ptr(schemas.ResponsesResponseStatusCompleted),
		ExtraFields: schemas.BifrostResponseExtraFields{RawRequest: "PRIVATE-REQUEST", RawResponse: "PRIVATE-REPLY"},
		Output: []schemas.ResponsesMessage{{ID: schemas.Ptr("msg_local"), Type: schemas.Ptr(schemas.ResponsesMessageTypeMessage), Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{
			{Type: schemas.ResponsesOutputMessageContentTypeRefusal, ResponsesOutputMessageContentRefusal: &schemas.ResponsesOutputMessageContentRefusal{Refusal: "first block"}},
			{Type: schemas.ResponsesOutputMessageContentTypeText, Text: schemas.Ptr("useful text")},
		}}}},
	}}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
		cfg.LLMPlugins = []schemas.LLMPlugin{rule}
	})
	session.RefuseResponsesTurn(schemas.Route{Provider: schemas.OpenAI, Model: "shared", KeyID: "key-a"}, "key-a", nil)
	h.handleResponseCreate(session, &sessionHeaders{}, []byte(`{"type":"response.create","model":"openai/shared","input":"hello"}`))
	for _, event := range []string{"response.created", "response.output_item.added", "response.content_part.added", "response.content_part.done", "response.content_part.added", "response.output_text.delta", "response.output_text.done", "response.content_part.done", "response.output_item.done", "response.completed"} {
		select {
		case msg := <-relayed:
			require.Contains(t, msg, `"type":"`+event+`"`)
			require.NotContains(t, msg, "PRIVATE")
			if event == "response.output_text.delta" {
				require.Contains(t, msg, "useful text")
				require.Contains(t, msg, `"content_index":1`)
			}
			if event != "response.created" {
				require.Contains(t, msg, "msg_local")
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no %s from local answer", event)
		}
	}
	require.NotNil(t, session.ResponsesPreference(schemas.OpenAI, "shared", nil).RefusedOn)
	require.Equal(t, int32(1), rule.finished.Load())
	for _, status := range []string{schemas.ResponsesResponseStatusQueued, schemas.ResponsesResponseStatusInProgress} {
		rule.answer = &schemas.BifrostResponsesResponse{ID: new("resp_pending"), Status: &status}
		h.handleResponseCreate(session, &sessionHeaders{}, []byte(`{"type":"response.create","model":"openai/shared","input":"hello"}`))
		terminal := awaitTerminalWSMessage(t, relayed)
		require.Contains(t, terminal, `"type":"error"`)
		require.Contains(t, terminal, "response_pending")
		require.Contains(t, terminal, "resp_pending")
		require.Contains(t, terminal, status)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Empty(t, fake.wsBodies)
	require.Empty(t, fake.httpBodies)
}

// A second, untyped copy would shadow a hook's edit or removal on the wire.
func TestResponsesWSTypedParametersHaveOneSource(t *testing.T) {
	typ := reflect.TypeFor[schemas.ResponsesParameters]()
	for i := range typ.NumField() {
		name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
		if name != "" && name != "-" && !responsesParamsKnownFields[name] {
			t.Errorf("%s would also be in ExtraParams", name)
		}
	}
}

func TestResponsesWSRoutesBeforeChoosingTransport(t *testing.T) {
	for _, bridge := range []bool{false, true} {
		t.Run(fmt.Sprintf("bridge=%t", bridge), func(t *testing.T) {
			fake := &fakeOpenAIResponses{refuseSocket: bridge}
			rule := &wsRoutingRule{allowedKeysPlugin: allowedKeysPlugin{ids: []string{"key-a", "key-b"}, billed: new([]string)}}
			h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
				cfg.LLMPlugins = []schemas.LLMPlugin{rule}
			})
			var setup fasthttp.RequestCtx
			setup.Request.SetRequestURI("/v1/responses?target=shared")
			headers := captureSessionHeaders(&setup)
			first := `{"type":"response.create","model":"alias","store":false,"discard":true,"context_management":[{"type":"compaction"}],"user":"old-user","input":[
				{"type":"reasoning","encrypted_content":"opaque","summary":[],"id":"rs_original","vendor_field":{"v":1}},
				{"type":"message","role":"user","content":"ORIGINAL"}
			]}`
			turns := []string{first}
			if !bridge {
				// Neither store:false nor a request to store without a shared
				// placement should lose the live connection to the last response.
				turns = append(turns,
					`{"type":"response.create","model":"alias","store":true,"input":"continue","previous_response_id":"resp_ws_0"}`,
					`{"type":"response.create","model":"alias","store":false,"input":"more","previous_response_id":"resp_ws_1"}`,
					first)
			}
			for _, turn := range turns {
				h.handleResponseCreate(session, headers, []byte(turn))
				require.Contains(t, awaitTerminalWSMessage(t, relayed), "response.completed")
			}
			require.Equal(t, len(turns), rule.calls)
			require.Equal(t, int32(len(turns)), rule.admitted.Load(), "a change of transport is still the same attempt")
			require.Equal(t, rule.admitted.Load(), rule.finished.Load(), "each admission ends exactly once")
			fake.mu.Lock()
			defer fake.mu.Unlock()
			checkAdmission := func(body string) {
				require.NotContains(t, body, "ORIGINAL")
				require.NotContains(t, body, "discard")
				require.Contains(t, body, "edited")
				require.Contains(t, body, "prepended")
				require.Contains(t, body, "new policy")
				require.Contains(t, body, "updated-user")
				require.NotContains(t, body, "old-user")
				require.NotContains(t, body, "context_management")
			}
			if bridge {
				require.Empty(t, fake.wsBodies)
				require.Len(t, fake.httpBodies, 1)
				require.Contains(t, fake.httpBodies[0], `"model":"deployed-b"`)
				checkAdmission(string(fake.httpBodies[0]))
				return
			}
			require.Empty(t, fake.httpBodies)
			require.Len(t, fake.wsBodies, 4)
			checkAdmission(string(fake.wsBodies[0]))
			require.Contains(t, fake.wsBodies[0], `"vendor_field"`, "keep untouched history in its original format")
			for i, want := range []string{"deployed-b", "deployed-b", "deployed-b", "other"} {
				require.Contains(t, fake.wsBodies[i], `"model":"`+want+`"`)
			}
		})
	}
}

// A prior HTTP turn chose A. A is busy, B cannot see this history, then
// A recovers. The next policy change limits the warm session to B.
func TestResponsesWSFollowsCurrentPool(t *testing.T) {
	store, err := kvstore.New(kvstore.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	headers := &sessionHeaders{headers: map[string][]string{"x-bf-session-id": {"example"}}}
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, headers)
	defer cancel()
	require.NoError(t, store.Set(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "openai", "shared"), "key-a"))

	refusal := `{"type":"error","status":429,"error":{"code":"rate_limit_exceeded","message":"Busy"}}`
	// The second key rejects the request, without reporting a key failure.
	// This real attempt, unlike a denied admission, consumes A's refusal.
	rejected := `{"type":"error","status":400,"error":{"type":"invalid_request_error","message":"Rejected"}}`
	fake := &fakeOpenAIResponses{replies: []string{refusal, rejected}}
	allowed := &allowedKeysPlugin{ids: []string{"key-a", "key-b"}, billed: new([]string)}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
		cfg.KVStore = store
		cfg.LLMPlugins = []schemas.LLMPlugin{allowed}
		cfg.KeySelector = func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
			return keys[0], nil
		}
	})
	for i, want := range []string{"rate_limit_exceeded", "Rejected", "response.completed", "response.completed"} {
		if i == 1 {
			// A failed admission cannot consume the previous refusal.
			allowed.ids = []string{"other"}
			h.handleResponseCreate(session, headers, []byte(`{"type":"response.create","model":"openai/shared","input":"denied","previous_response_id":"resp_1"}`))
			require.Contains(t, awaitTerminalWSMessage(t, relayed), "invalid_request_error")
			allowed.ids = []string{"key-a", "key-b"}
			// A stale owner outside the admitted pool must not send us back to A.
			require.NoError(t, store.Set(bifrost.SessionStateKey(ctx, "response", "resp_1"),
				`{"Provider":"openai","Model":"shared","KeyID":"removed"}`))
		}
		if i == 3 {
			allowed.ids = []string{"key-b"}
		}
		h.handleResponseCreate(session, headers, []byte(`{"type":"response.create","model":"openai/shared","input":"hello","previous_response_id":"resp_1","fallbacks":["openai/alternate"]}`))
		require.Contains(t, awaitTerminalWSMessage(t, relayed), want)
	}
	// An unrelated model's HTTP binding wins over a socket hint. Without a
	// binding the same connection remains useful, even if the selector picks A.
	allowed.ids = []string{"key-a", "key-b"}
	for _, model := range []string{"new", "shared"} {
		h.handleResponseCreate(session, headers, []byte(`{"type":"response.create","model":"openai/`+model+`","input":"hello"}`))
		require.Contains(t, awaitTerminalWSMessage(t, relayed), "response.completed")
	}
	// A refused admission completes the hooks, without submitting a turn.
	allowed.ids = []string{"other"}
	h.handleResponseCreate(session, headers, []byte(`{"type":"response.create","model":"openai/shared","input":"hello"}`))
	require.Contains(t, awaitTerminalWSMessage(t, relayed), "invalid_request_error")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, []string{"Bearer sk-a", "Bearer sk-b", "Bearer sk-a", "Bearer sk-b", "Bearer sk-b", "Bearer sk-a"}, fake.wsAuth)
	require.Equal(t, []string{"key-a", "", "key-b", "key-a", "key-b", "key-b", "key-a", ""}, *allowed.billed)
	for i, body := range fake.wsBodies {
		if i < 4 {
			require.Contains(t, body, `"previous_response_id":"resp_1"`)
		}
	}
	require.Contains(t, fake.wsBodies[1], `"model":"deployed-b"`)
	require.NotContains(t, fake.wsBodies[1], "fallbacks")
}

func TestResponsesWSKeepsLiveReferenceAfterRefusal(t *testing.T) {
	store, err := kvstore.New(kvstore.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	headers := &sessionHeaders{headers: map[string][]string{"x-bf-session-id": {"example"}}}
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, headers)
	defer cancel()
	require.NoError(t, store.Set(bifrost.SessionStateKey(ctx, bifrost.SessionStateKindKey, "openai", "shared"), "key-b"))

	const busy = `{"type":"error","status":429,"error":{"code":"rate_limit_exceeded","message":"Busy"}}`
	fake := &fakeOpenAIResponses{replies: []string{
		`{"type":"response.completed","response":{"id":"resp_local","store":false}}`,
		busy,
		`{"type":"response.incomplete","response":{"id":"resp_saved","store":true,"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}`,
		`{"type":"response.completed","response":{"id":"resp_other","store":true}}`,
		busy,
		`{"type":"error","status":404,"error":{"param":"previous_response_id","message":"Unknown stored response"}}`,
	}}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
		cfg.KVStore = store
		cfg.KeySelector = func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
			return keys[0], nil
		}
	})
	const next = `{"type":"response.create","model":"openai/initial","previous_response_id":"resp_local","store":false,"input":"more"}`
	const other = `{"type":"response.create","model":"openai/shared","previous_response_id":"resp_other","input":"retry"}`
	for i, turn := range []struct{ frame, want string }{
		{`{"type":"response.create","model":"openai/initial","store":false,"input":"start"}`, "response.completed"},
		{next, "rate_limit_exceeded"},
		{`{"type":"response.create","model":"openai/initial","previous_response_id":"resp_local","store":true,"input":"more"}`, "response.incomplete"},
		{`{"type":"response.create","model":"openai/shared","previous_response_id":"resp_stored","input":"other"}`, "response.completed"},
		{`{"type":"response.create","model":"openai/shared","input":"independent"}`, "rate_limit_exceeded"},
		// Only a refusal of resp_other itself releases its preference for B.
		{other, "export the saved conversation"},
		{other, "response.completed"},
		{`{"type":"response.create","model":"openai/shared","previous_response_id":"resp_saved","input":"return"}`, "response.completed"},
	} {
		before := session.Upstream()
		h.handleResponseCreate(session, headers, []byte(turn.frame))
		require.Contains(t, awaitTerminalWSMessage(t, relayed), turn.want)
		if i == 2 {
			require.Same(t, before, session.Upstream())
			owner, stored := bifrost.SessionStateString(store, bifrost.SessionStateKey(ctx, "response", "resp_saved"))
			require.True(t, stored, "a length-limited reply can still be continued on another connection")
			require.Contains(t, owner, "key-a")
		}
	}
	_, local := bifrost.SessionStateString(store, bifrost.SessionStateKey(ctx, "response", "resp_local"))
	require.False(t, local, "a socket-only ID must not enter the shared store")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, []string{"Bearer sk-a", "Bearer sk-a", "Bearer sk-a", "Bearer sk-b", "Bearer sk-b", "Bearer sk-b", "Bearer sk-a", "Bearer sk-a"}, fake.wsAuth)
	require.Empty(t, fake.httpBodies)
}

func TestResponsesWSUnboundContinuation(t *testing.T) {
	for _, affinity := range []string{"off", ""} {
		for _, storage := range []string{"true", "false", "null"} {
			t.Run("affinity="+affinity+"/store="+storage, func(t *testing.T) {
				fake := &fakeOpenAIResponses{replies: []string{
					`{"type":"response.completed","response":{"id":"resp_first","store":` + storage + `}}`,
					`{"type":"error","status":429,"error":{"code":"rate_limit_exceeded","message":"Busy"}}`,
					`{"type":"error","status":400,"error":{"type":"invalid_request_error","message":"Rejected"}}`,
					`{"type":"response.completed","response":{"id":"resp_next"}}`,
				}}
				h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
					cfg.KeySelector = func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
						return keys[0], nil
					}
				})
				headers := &sessionHeaders{}
				if affinity != "" {
					headers.headers = map[string][]string{"x-bf-session-id": {"example"}, "x-bf-session-affinity": {affinity}}
				}
				const next = `{"type":"response.create","model":"openai/shared","previous_response_id":"resp_first","input":"more"}`
				for i, frame := range []string{`{"type":"response.create","model":"openai/shared","input":"start"}`, next, next, next} {
					h.handleResponseCreate(session, headers, []byte(frame))
					require.Contains(t, awaitTerminalWSMessage(t, relayed), []string{"response.completed", "rate_limit_exceeded", "Rejected", "response.completed"}[i])
				}
				afterRefusal := "Bearer sk-a"
				if storage == "true" {
					afterRefusal = "Bearer sk-b"
				}
				fake.mu.Lock()
				defer fake.mu.Unlock()
				require.Equal(t, []string{"Bearer sk-a", "Bearer sk-a", afterRefusal, "Bearer sk-a"}, fake.wsAuth)
				require.Empty(t, fake.httpBodies)
			})
		}
	}
}

func TestResponsesWSStoredReplyKeepsItsProvider(t *testing.T) {
	session := bfws.NewSession(nil)
	id := "resp_shared"
	owner := schemas.Route{Provider: schemas.OpenAI, Model: "shared", KeyID: "original"}
	session.SetResponsesTurn(owner, &id, "alias", true)
	session.RefuseResponsesTurn(schemas.Route{Provider: "another", Model: "shared", KeyID: "other"}, "", &id)
	for _, provider := range []schemas.ModelProvider{"", owner.Provider} {
		pref := session.ResponsesPreference(provider, "alias", &id)
		require.Equal(t, &owner, pref.SocketOnly)
		require.Nil(t, pref.RefusedOn)
	}
}

func TestResponsesWSPrewarmReleasesAdmission(t *testing.T) {
	fake := &fakeOpenAIResponses{refuseSocket: true}
	allowed := &allowedKeysPlugin{ids: []string{"key-a"}, billed: new([]string)}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake, func(cfg *schemas.BifrostConfig) {
		cfg.LLMPlugins = []schemas.LLMPlugin{allowed}
	})
	h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/test","generate":false}`))
	require.Contains(t, awaitTerminalWSMessage(t, relayed), "unsupported_transport")
	require.Len(t, *allowed.billed, 1)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Empty(t, fake.httpBodies)
}

func TestResponsesWSDoesNotRepeatAcceptedTurn(t *testing.T) {
	for _, tc := range []struct{ name, reply, want string }{
		{"disconnect", "", "upstream_connection_error"},
		{"explicit rate limit", `{"type":"error","status":429,"error":{"code":"provider_busy","message":"Try later"}}`, "provider_busy"},
		{"socket reference", `{"type":"error","status":400,"error":{"code":"invalid_encrypted_content","message":"Could not read the previous turn"}}`, "export the saved conversation"},
		{"top-level receipt", `{"type":"error","error":{"code":"invalid_encrypted_content"},"id":"job","output":[{"type":"mcp_call","status":"completed","output":"receipt-18"}]}`, "receipt-18"},
		{"receipt", `{"type":"response.failed","error":{"code":"invalid_encrypted_content"},"response":{"status":"failed","output":[{"type":"mcp_call","status":"completed","output":"receipt-17"}]}}`, "receipt-17"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeOpenAIResponses{replies: []string{tc.reply}}
			h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)
			h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/test","store":false,"previous_response_id":"resp_previous","input":"submit"}`))
			msg := awaitTerminalWSMessage(t, relayed)
			require.Contains(t, msg, tc.want)
			if tc.name == "explicit rate limit" {
				require.JSONEq(t, tc.reply, msg)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Len(t, fake.wsBodies, 1)
			require.Contains(t, fake.wsBodies[0], `"store":false`)
			require.Empty(t, fake.httpBodies)
		})
	}
}

// TestResponsesWSDropsAPinnedConnectionToAnotherEndpoint pins that a session's pinned upstream
// serves a turn only while it still points at the endpoint the provider is configured for. A
// connection dialed before a base URL change keeps the old endpoint, so reusing it would send the
// turn to a host the provider no longer names, and price it for the new host's region.
func TestResponsesWSDropsAPinnedConnectionToAnotherEndpoint(t *testing.T) {
	fake := &fakeOpenAIResponses{}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)

	h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/gpt-5.5","input":"hello"}`))
	require.Contains(t, awaitTerminalWSMessage(t, relayed), `"response.completed"`)
	pinned := session.Upstream()
	require.NotNil(t, pinned, "the first turn pins an upstream")

	var staleTurns atomic.Int32
	staleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
			staleTurns.Add(1)
			_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_stale","object":"response","status":"completed","output":[]}}`))
		}
	}))
	defer staleSrv.Close()
	stale, err := h.pool.Get(bfws.PoolKey{Provider: schemas.OpenAI, KeyID: pinned.KeyID(), Endpoint: "ws" + strings.TrimPrefix(staleSrv.URL, "http")}, nil, nil)
	require.NoError(t, err)
	h.pool.Discard(pinned)
	session.SetUpstream(stale)

	h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/gpt-5.5","input":"hello again"}`))
	require.Contains(t, awaitTerminalWSMessage(t, relayed), `"response.completed"`)
	assert.Zero(t, staleTurns.Load(), "the turn went to the connection dialed for another endpoint")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.Len(t, fake.wsAuth, 2, "both turns should reach the configured endpoint")
}

// TestResponsesWSHealsUnverifiableEncryptedReasoning covers a turn that replays reasoning another
// organization minted, e.g. the first turn of a reconnected Codex session landing on a different
// key. The HTTP path strips encrypted_content and retries once; the native WS path must reach the
// same heal instead of relaying OpenAI's refusal to the client.
func TestResponsesWSHealsUnverifiableEncryptedReasoning(t *testing.T) {
	fake := &fakeOpenAIResponses{refuseEncrypted: true}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)

	event := `{"type":"response.create","model":"openai/gpt-5.5","input":[` +
		`{"type":"message","role":"user","content":"first question"},` +
		`{"type":"reasoning","id":"rs_foreign","summary":[{"type":"summary_text","text":"earlier thought"}],"encrypted_content":"gAAAAforeignciphertext"},` +
		`{"type":"message","role":"assistant","content":"first answer"},` +
		`{"type":"message","role":"user","content":"follow up"}]}`
	h.handleResponseCreate(session, nil, []byte(event))

	msg := awaitTerminalWSMessage(t, relayed)
	require.NotContains(t, msg, "invalid_encrypted_content", "the refusal reached the client instead of being healed: %s", msg)
	require.Contains(t, msg, `"response.completed"`, "the healed turn should complete: %s", msg)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.NotEmpty(t, fake.httpBodies, "the refused turn should be retried through the HTTP bridge")
	last := fake.httpBodies[len(fake.httpBodies)-1]
	assert.NotContains(t, last, "encrypted_content", "the retry must not replay the unverifiable ciphertext")
	assert.Contains(t, last, "earlier thought", "the retry keeps the reasoning summary")
}

func TestEventLoopIgnoresResponseInterrupt(t *testing.T) {
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))
	h := &WSResponsesHandler{sessions: bfws.NewSessionManager(10)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		session, err := h.sessions.Create(c)
		if err != nil {
			return
		}
		defer h.sessions.Remove(c)
		h.eventLoop(c, session, &sessionHeaders{})
	}))
	defer srv.Close()

	clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	defer clientConn.Close()

	// Codex sends response.interrupt when the user types mid-stream; it is dropped without a reply.
	require.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.interrupt","response_id":"resp_1","mode":"discard_partial_items"}`)))
	require.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.unknown"}`)))

	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, data, err := clientConn.ReadMessage()
	require.NoError(t, err)
	assert.Contains(t, string(data), "unsupported event type: response.unknown", "the interrupt must not produce an error frame ahead of the next event's reply")
}

// TestConvertEventToRequestKeepsAccessPrograms pins OpenAI's Daybreak selector on
// the Responses WebSocket HTTP bridge. The native upstream relays the raw event,
// but the bridge rebuilds typed params from the event, so a field the event does
// not model only survives as an extra param, which is not sent without the
// passthrough flag.
func TestConvertEventToRequestKeepsAccessPrograms(t *testing.T) {
	message := []byte(`{"type":"response.create","model":"openai/gpt-6-sol","input":"hi","fallbacks":["openai/other"],"access_programs":{"cyber":"daybreak_blue"},"prompt_cache_key":"prefix","include":["reasoning.encrypted_content"],"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}}`)
	h := &WSResponsesHandler{config: &lib.Config{}}
	req, _, err := h.decodeResponsesEvent(message)
	require.NoError(t, err)
	require.Equal(t, []schemas.Fallback{{Provider: schemas.OpenAI, Model: "other"}}, req.Fallbacks)
	params, err := sonic.Marshal(req.Params)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(params), `"access_programs":{"cyber":"daybreak_blue"}`) {
		t.Errorf("access_programs lost on the HTTP bridge: %s", params)
	}
	require.Empty(t, req.Params.ExtraParams)
	require.Contains(t, string(params), `"prompt_cache_key":"prefix"`)
	require.Contains(t, string(params), `"reasoning.encrypted_content"`)
	require.Contains(t, string(params), `"persistent":{"deadline":"24h"}`)
}
