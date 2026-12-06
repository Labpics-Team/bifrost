package handlers

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/fasthttp/router"
	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

func TestProviderKeyBatchRoutesUseManagementAuthorization(t *testing.T) {
	SetLogger(&mockLogger{})
	lib.SetLogger(&mockLogger{})
	ctx := t.Context()
	db, err := configstore.NewConfigStore(ctx, &configstore.Config{
		Enabled: true, Type: configstore.ConfigStoreTypeSQLite,
		Config: &configstore.SQLiteConfig{Path: filepath.Join(t.TempDir(), "config.db")},
	}, bifrost.NewNoOpLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(ctx) })
	require.NoError(t, db.UpdateAuthConfig(ctx, &configstore.AuthConfig{
		IsEnabled: true,
		OIDC: &configstore.OIDCConfig{
			Enabled: true, IssuerURL: "https://identity.example", ClientID: "bifrost",
			RedirectURL: "https://bifrost.example/api/session/oidc/callback", AllowedSubjects: []string{"admin"},
		},
	}))
	const session = "synthetic-operator-session"
	require.NoError(t, db.CreateSession(ctx, &tables.SessionsTable{Token: session, ExpiresAt: time.Now().Add(time.Hour)}))
	auth, err := InitAuthMiddleware(db, nil, nil, "")
	require.NoError(t, err)

	provider := schemas.OpenAI
	config := configstore.ProviderConfig{}
	require.NoError(t, db.AddProvider(ctx, provider, config))
	store := &lib.Config{ConfigStore: db, Providers: map[schemas.ModelProvider]configstore.ProviderConfig{provider: config}}
	attachBifrostClient(t, store)
	models := &mockModelsManager{}
	routes := router.New()
	const viewer = "Bearer synthetic-management-viewer"
	// Enterprise authorization is installed through the management middleware
	// chain. Exercise that extension boundary with a read-only API principal.
	readOnly := func(next fasthttp.RequestHandler) fasthttp.RequestHandler {
		return func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek("Authorization")) == viewer {
				if !ctx.IsGet() {
					SendError(ctx, fasthttp.StatusForbidden, "Forbidden")
					return
				}
				ctx.SetUserValue(schemas.IsAPIKeyAuthContextKey, true)
			}
			next(ctx)
		}
	}
	NewProviderHandler(models, store, nil).RegisterRoutes(routes, readOnly, auth.APIMiddleware())

	call := func(t *testing.T, method, path, body, token string, status int) *fasthttp.Response {
		t.Helper()
		request := datasheetRequest(method, path, body)
		if token != "" {
			request.Request.Header.Set("Authorization", token)
		}
		routes.Handler(request)
		require.Equal(t, status, request.Response.StatusCode(), "%s %s: %s", method, path, request.Response.Body())
		return &request.Response
	}
	const path = "/api/providers/openai/keys"
	read := call(t, fasthttp.MethodGet, path, "", viewer, fasthttp.StatusOK)
	require.JSONEq(t, `{"keys":[],"total":0}`, string(read.Body()))
	const canary = "synthetic-batch-credential-canary"
	for _, test := range []struct {
		method, path, payload string
		count                 int
	}{
		{fasthttp.MethodPost, path, `{"keys":[{"id":"test-id","value":"` + canary + `","weight":1,"models":["*"]}]}`, 1},
		{fasthttp.MethodPut, path, `{"key_ids":["test-id"],"patch":{"weight":2}}`, 1},
		{fasthttp.MethodPost, "/api/providers/openai/refresh-models", `{"key_ids":["test-id"]}`, 1},
		{fasthttp.MethodDelete, path, `{"key_ids":["test-id"]}`, 0},
	} {
		t.Run(test.method+" "+test.path, func(t *testing.T) {
			before, err := db.GetProviderKeys(ctx, provider)
			require.NoError(t, err)
			refreshes := len(models.refreshKeyCalls)
			call(t, test.method, test.path, test.payload, "", fasthttp.StatusUnauthorized)
			call(t, test.method, test.path, test.payload, "Bearer sk-bf-inference-only", fasthttp.StatusUnauthorized)
			call(t, test.method, test.path, test.payload, viewer, fasthttp.StatusForbidden)
			after, err := db.GetProviderKeys(ctx, provider)
			require.NoError(t, err)
			require.Equal(t, before, after)
			require.Len(t, models.refreshKeyCalls, refreshes)

			response := call(t, test.method, test.path, test.payload, "Bearer "+session, fasthttp.StatusOK)
			require.NotContains(t, string(response.Body()), canary)
			var result ListProviderKeysResponse
			require.NoError(t, json.Unmarshal(response.Body(), &result))
			require.Equal(t, test.count, result.Total)
			require.NotNil(t, result.Keys, "key lists are JSON arrays, including after the last key is deleted")
			require.Len(t, result.Keys, test.count)
			if test.method == fasthttp.MethodDelete {
				require.JSONEq(t, `{"keys":[],"total":0}`, string(response.Body()))
			}
		})
	}
	require.Equal(t, []providerKeyRef{{provider: provider, keyID: "test-id"}}, models.refreshKeyCalls)
}
