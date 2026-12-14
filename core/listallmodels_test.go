package bifrost

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

// openAIStyleModelsHandler serves a minimal OpenAI-format GET /v1/models
// response listing the given model IDs.
func openAIStyleModelsHandler(ids ...string) http.HandlerFunc {
	// Build the immutable fixture before a request's deadline starts. Repeated
	// string concatenation inside the handler made large catalogs spend their
	// page budget on fixture allocation, in addition to the simulated delay.
	var body strings.Builder
	body.WriteString(`{"object":"list","data":[`)
	for i, id := range ids {
		if i > 0 {
			body.WriteByte(',')
		}
		body.WriteString(`{"id":"`)
		body.WriteString(id)
		body.WriteString(`","object":"model","created":1700000000,"owned_by":"test"}`)
	}
	body.WriteString(`]}`)
	payload := []byte(body.String())
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}
}

// wildcardKey returns a key whose allowlist admits every model, so the
// filtered list-models path doesn't early-exit to an empty list.
func wildcardKey(provider schemas.ModelProvider) []schemas.Key {
	return []schemas.Key{{
		ID:     "test-key-" + string(provider),
		Value:  *schemas.NewSecretVar("sk-test-" + string(provider)),
		Models: schemas.WhiteList{"*"},
		Weight: 100,
	}}
}

// tuneProviderForTest shrinks the provider's HTTP budget so an abandoned
// in-flight call to a hanging test server releases its worker (and Shutdown)
// quickly, and disables retries for deterministic single-attempt behavior.
func tuneProviderForTest(t *testing.T, account *MockAccount, provider schemas.ModelProvider) {
	t.Helper()
	cfg, ok := account.configs[provider]
	if !ok {
		t.Fatalf("provider %s not configured on mock account", provider)
	}
	cfg.NetworkConfig.DefaultRequestTimeoutInSeconds = 2
	cfg.NetworkConfig.MaxRetries = 0
}

func newListModelsTestClient(t *testing.T, account *MockAccount, catalog schemas.ModelInfoProvider) *Bifrost {
	t.Helper()
	client, initErr := Init(context.Background(), schemas.BifrostConfig{
		Account:      account,
		Logger:       NewNoOpLogger(),
		ModelCatalog: catalog,
	})
	if initErr != nil {
		t.Fatalf("Init failed: %v", initErr)
	}
	t.Cleanup(client.Shutdown)
	return client
}

func modelIDs(resp *schemas.BifrostListModelsResponse) []string {
	if resp == nil {
		return nil
	}
	ids := make([]string, 0, len(resp.Data))
	for _, m := range resp.Data {
		ids = append(ids, m.ID)
	}
	return ids
}

func containsModelID(resp *schemas.BifrostListModelsResponse, id string) bool {
	if resp == nil {
		return false
	}
	for _, m := range resp.Data {
		if m.ID == id {
			return true
		}
	}
	return false
}

// A single unreachable provider must not block the aggregate list: the healthy
// provider's models should come back well under the unreachable provider's
// HTTP timeout (issue #6612: the fan-out previously ran with no deadline, so
// GET /v1/models hung for the full shared request timeout on every call).
func TestListAllModelsUnreachableProviderDoesNotBlockAggregate(t *testing.T) {
	healthySrv := httptest.NewServer(openAIStyleModelsHandler("gpt-4o"))
	t.Cleanup(healthySrv.Close)

	hang := make(chan struct{})
	hangingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-hang
	}))
	// Release the hanging handler before closing the server so Close doesn't
	// wait on it. Registered before the client so Shutdown (registered later,
	// run earlier) still exercises the abandoned-call path first.
	t.Cleanup(func() {
		close(hang)
		hangingSrv.Close()
	})

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 10, healthySrv.URL)
	account.AddProviderWithBaseURL(schemas.Groq, 1, 10, hangingSrv.URL)
	account.SetKeysForProvider(schemas.OpenAI, wildcardKey(schemas.OpenAI))
	account.SetKeysForProvider(schemas.Groq, wildcardKey(schemas.Groq))
	tuneProviderForTest(t, account, schemas.OpenAI)
	tuneProviderForTest(t, account, schemas.Groq)

	// Shrink the per-provider poll deadline so the green path is fast; the
	// red path (no deadline honored) is still bounded by the 2s HTTP budget
	// above, which comfortably exceeds the assertion below.
	oldTimeout := listAllModelsProviderTimeout
	listAllModelsProviderTimeout = 400 * time.Millisecond
	t.Cleanup(func() { listAllModelsProviderTimeout = oldTimeout })

	client := newListModelsTestClient(t, account, nil)

	// No caller deadline, mirroring the HTTP handler: the aggregate itself
	// must bound the unreachable provider's poll.
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()

	start := time.Now()
	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	elapsed := time.Since(start)

	if bfErr != nil {
		t.Fatalf("ListAllModels returned error: %s", bfErr.GetErrorString())
	}
	if elapsed >= 1500*time.Millisecond {
		t.Fatalf("aggregate blocked for %v by the unreachable provider; want well under its 2s HTTP timeout", elapsed)
	}
	if !containsModelID(resp, "openai/gpt-4o") {
		t.Fatalf("healthy provider's models missing from aggregate; got %v", modelIDs(resp))
	}
}

// A fresh deadline for each page prevents a healthy large catalog from losing its tail.
func TestListAllModelsIncludesEveryPageOfALargeProviderWithFreshDeadlines(t *testing.T) {
	const totalModels = 2*schemas.DefaultPageSize + 500
	ids := make([]string, totalModels)
	for i := range ids {
		ids[i] = fmt.Sprintf("model-%05d", i)
	}
	srv := httptest.NewServer(openAIStyleModelsHandler(ids...))
	t.Cleanup(srv.Close)

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 10, srv.URL)
	account.SetKeysForProvider(schemas.OpenAI, wildcardKey(schemas.OpenAI))
	tuneProviderForTest(t, account, schemas.OpenAI)

	client := newListModelsTestClient(t, account, nil)
	observer := &modelPageDeadlineObserver{fakeRoutingPlugin: fakeRoutingPlugin{name: "model-page-deadline"}}
	if err := client.ReloadPlugin(observer, []schemas.PluginType{schemas.PluginTypeLLM}); err != nil {
		t.Fatal(err)
	}

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()

	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if bfErr != nil {
		t.Fatalf("ListAllModels returned error: %s", bfErr.GetErrorString())
	}
	if resp.NextPageToken != "" {
		t.Fatalf("unpaged aggregate returned next_page_token %q; want every row in one response", resp.NextPageToken)
	}
	if got := len(resp.Data); got != totalModels {
		t.Fatalf("aggregate returned %d of the provider's %d models with no continuation token", got, totalModels)
	}
	if last := "openai/" + ids[totalModels-1]; !containsModelID(resp, last) {
		t.Fatalf("aggregate is missing the provider's last page (no %s)", last)
	}
	if len(observer.deadlines) != 3 {
		t.Fatalf("observed %d page deadlines, want 3", len(observer.deadlines))
	}
	for i, deadline := range observer.deadlines {
		if deadline.IsZero() || (i > 0 && !deadline.After(observer.deadlines[i-1])) {
			t.Fatalf("page %d did not receive a fresh deadline: %v", i+1, observer.deadlines)
		}
	}
}

type modelPageDeadlineObserver struct {
	fakeRoutingPlugin
	deadlines []time.Time
}

func (p *modelPageDeadlineObserver) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	deadline, _ := ctx.Deadline()
	p.deadlines = append(p.deadlines, deadline)
	return req, nil, nil
}

// The default per-page deadline must fit a slow but healthy page. A live HuggingFace page takes
// 3.5-4.8s on its own, so under a 5s default the aggregate dropped it (and Azure, Bedrock or
// OpenRouter at random) while the provider-scoped listing returned every model.
func TestListAllModelsDefaultDeadlineFitsASlowPage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(6 * time.Second)
		openAIStyleModelsHandler("slow-model")(w, r)
	}))
	t.Cleanup(srv.Close)

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 10, srv.URL)
	account.SetKeysForProvider(schemas.OpenAI, wildcardKey(schemas.OpenAI))
	tuneProviderForTest(t, account, schemas.OpenAI)
	account.configs[schemas.OpenAI].NetworkConfig.DefaultRequestTimeoutInSeconds = 30

	client := newListModelsTestClient(t, account, nil)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()

	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if bfErr != nil {
		t.Fatalf("ListAllModels returned error: %s", bfErr.GetErrorString())
	}
	if !containsModelID(resp, "openai/slow-model") {
		t.Fatalf("a 6s page was dropped under the default per-page deadline %v; got %v", listAllModelsProviderTimeout, modelIDs(resp))
	}
}

// A direct key is the caller's own credential for one provider. Listing every provider would send it
// to each of them, so the aggregate refuses a request carrying one before any provider is asked,
// while a listing that names its provider still uses the key there, and only there.
func TestListAllModelsRefusesADirectKey(t *testing.T) {
	const directKey = "sk-caller-direct-key"
	var openAIAuth, groqAuth []string
	recording := func(seen *[]string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			*seen = append(*seen, r.Header.Get("Authorization"))
			openAIStyleModelsHandler("model-a")(w, r)
		}
	}
	openAISrv := httptest.NewServer(recording(&openAIAuth))
	t.Cleanup(openAISrv.Close)
	groqSrv := httptest.NewServer(recording(&groqAuth))
	t.Cleanup(groqSrv.Close)

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 10, openAISrv.URL)
	account.AddProviderWithBaseURL(schemas.Groq, 1, 10, groqSrv.URL)
	account.SetKeysForProvider(schemas.OpenAI, wildcardKey(schemas.OpenAI))
	account.SetKeysForProvider(schemas.Groq, wildcardKey(schemas.Groq))
	tuneProviderForTest(t, account, schemas.OpenAI)
	tuneProviderForTest(t, account, schemas.Groq)
	client := newListModelsTestClient(t, account, nil)

	withDirectKey := func() *schemas.BifrostContext {
		ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		ctx.SetValue(schemas.BifrostContextKeyDirectKey, schemas.Key{ID: "header-provided", Name: "header-provided", Value: *schemas.NewSecretVar(directKey), Weight: 1})
		return ctx
	}

	ctx := withDirectKey()
	defer ctx.Cancel()
	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if bfErr == nil {
		t.Fatalf("ListAllModels with a direct key returned %v; want a refusal naming the provider requirement (openai saw %v, groq saw %v)", modelIDs(resp), openAIAuth, groqAuth)
	}
	if bfErr.StatusCode == nil || *bfErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %v, want 400: %s", bfErr.StatusCode, bfErr.GetErrorString())
	}
	if len(openAIAuth) != 0 || len(groqAuth) != 0 {
		t.Fatalf("the direct key was sent to providers the caller never named: openai=%v groq=%v", openAIAuth, groqAuth)
	}

	named := withDirectKey()
	defer named.Cancel()
	if _, bfErr := client.ListModelsRequest(named, &schemas.BifrostListModelsRequest{Provider: schemas.OpenAI}); bfErr != nil {
		t.Fatalf("listing a named provider with a direct key failed: %s", bfErr.GetErrorString())
	}
	if len(openAIAuth) != 1 || openAIAuth[0] != "Bearer "+directKey {
		t.Fatalf("openai saw %v; want the direct key once", openAIAuth)
	}
	if len(groqAuth) != 0 {
		t.Fatalf("groq saw %v; a named listing must not reach another provider", groqAuth)
	}
}

// staticListerCatalog is a schemas.ModelInfoProvider that also implements the
// optional per-provider model listing the aggregate falls back on, mimicking
// the framework's ModelCatalog.
type staticListerCatalog struct {
	modelsByProvider map[schemas.ModelProvider][]string
}

func (c *staticListerCatalog) GetModelInfo(provider schemas.ModelProvider, model string) *schemas.Model {
	return nil
}

func (c *staticListerCatalog) CalculateRequestCost(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse) float64 {
	return 0
}

func (c *staticListerCatalog) CalculateRequestCostBreakdown(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse) *schemas.BifrostCost {
	return nil
}

func (c *staticListerCatalog) GetModelsForProvider(provider schemas.ModelProvider) []string {
	return c.modelsByProvider[provider]
}

func (c *staticListerCatalog) GetUnfilteredModelsForProvider(provider schemas.ModelProvider) []string {
	return c.modelsByProvider[provider]
}

// When a provider's live poll fails and a model catalog is configured, the
// aggregate should serve that provider's last-known models instead of
// dropping the provider from the response.
func TestListAllModelsServesLastKnownModelsWhenPollFails(t *testing.T) {
	healthySrv := httptest.NewServer(openAIStyleModelsHandler("gpt-4o"))
	t.Cleanup(healthySrv.Close)

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 10, healthySrv.URL)
	// Nothing listens here: the poll fails fast with connection refused.
	account.AddProviderWithBaseURL(schemas.Groq, 1, 10, "http://127.0.0.1:1")
	account.SetKeysForProvider(schemas.OpenAI, wildcardKey(schemas.OpenAI))
	account.SetKeysForProvider(schemas.Groq, wildcardKey(schemas.Groq))
	tuneProviderForTest(t, account, schemas.OpenAI)
	tuneProviderForTest(t, account, schemas.Groq)

	catalog := &staticListerCatalog{modelsByProvider: map[schemas.ModelProvider][]string{
		schemas.Groq: {"llama-3.3-70b-versatile"},
	}}
	client := newListModelsTestClient(t, account, catalog)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()

	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if bfErr != nil {
		t.Fatalf("ListAllModels returned error: %s", bfErr.GetErrorString())
	}
	if !containsModelID(resp, "openai/gpt-4o") {
		t.Fatalf("healthy provider's models missing from aggregate; got %v", modelIDs(resp))
	}
	if !containsModelID(resp, "groq/llama-3.3-70b-versatile") {
		t.Fatalf("last-known models for the failed provider missing from aggregate; got %v", modelIDs(resp))
	}
}

// With no catalog to fall back on, an aggregate where every poll failed must
// keep returning the first error rather than an empty success.
func TestListAllModelsAllPollsFailWithoutCatalogReturnsError(t *testing.T) {
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.Groq, 1, 10, "http://127.0.0.1:1")
	account.SetKeysForProvider(schemas.Groq, wildcardKey(schemas.Groq))
	tuneProviderForTest(t, account, schemas.Groq)

	client := newListModelsTestClient(t, account, nil)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()

	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if bfErr == nil {
		t.Fatalf("expected an error when every provider poll fails with no catalog fallback; got %v", modelIDs(resp))
	}
}

// modelDenyPlugin drops every listed model whose bare name is in deny, in
// PostLLMHook, the way the governance plugin narrows a listing to what a
// virtual key may see.
type modelDenyPlugin struct {
	deny map[string]bool
}

func (p *modelDenyPlugin) GetName() string { return "model-deny" }
func (p *modelDenyPlugin) Cleanup() error  { return nil }
func (p *modelDenyPlugin) PreRequestHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	return nil
}
func (p *modelDenyPlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	return req, nil, nil
}
func (p *modelDenyPlugin) PostLLMHook(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	if resp == nil || resp.ListModelsResponse == nil {
		return resp, bifrostErr, nil
	}
	kept := make([]schemas.Model, 0, len(resp.ListModelsResponse.Data))
	for _, m := range resp.ListModelsResponse.Data {
		if _, name := schemas.ParseModelString(m.ID, ""); !p.deny[name] {
			kept = append(kept, m)
		}
	}
	resp.ListModelsResponse.Data = kept
	return resp, bifrostErr, nil
}

// The last-known models served for a failed poll must pass through the plugin
// post-hooks like a live listing does; otherwise a virtual key's model
// allow/block lists are skipped whenever its provider is unreachable.
func TestListAllModelsLastKnownModelsPassThroughPostHooks(t *testing.T) {
	account := NewMockAccount()
	// Nothing listens here: the poll fails fast with connection refused.
	account.AddProviderWithBaseURL(schemas.Groq, 1, 10, "http://127.0.0.1:1")
	account.SetKeysForProvider(schemas.Groq, wildcardKey(schemas.Groq))
	tuneProviderForTest(t, account, schemas.Groq)

	catalog := &staticListerCatalog{modelsByProvider: map[schemas.ModelProvider][]string{
		schemas.Groq: {"llama-3.3-70b-versatile", "llama-guard-4"},
	}}
	client, initErr := Init(context.Background(), schemas.BifrostConfig{
		Account:      account,
		Logger:       NewNoOpLogger(),
		ModelCatalog: catalog,
		LLMPlugins:   []schemas.LLMPlugin{&modelDenyPlugin{deny: map[string]bool{"llama-guard-4": true}}},
	})
	if initErr != nil {
		t.Fatalf("Init failed: %v", initErr)
	}
	t.Cleanup(client.Shutdown)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()

	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if bfErr != nil {
		t.Fatalf("ListAllModels returned error: %s", bfErr.GetErrorString())
	}
	if !containsModelID(resp, "groq/llama-3.3-70b-versatile") {
		t.Fatalf("last-known model the plugin allows is missing; got %v", modelIDs(resp))
	}
	if containsModelID(resp, "groq/llama-guard-4") {
		t.Fatalf("last-known model the plugin's PostLLMHook drops leaked into the aggregate; got %v", modelIDs(resp))
	}
}

// A single-provider list call keeps returning the poll error: the last-known
// fallback belongs to the aggregate only.
func TestListModelsRequestDoesNotServeLastKnownModels(t *testing.T) {
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.Groq, 1, 10, "http://127.0.0.1:1")
	account.SetKeysForProvider(schemas.Groq, wildcardKey(schemas.Groq))
	tuneProviderForTest(t, account, schemas.Groq)

	catalog := &staticListerCatalog{modelsByProvider: map[schemas.ModelProvider][]string{
		schemas.Groq: {"llama-3.3-70b-versatile"},
	}}
	client := newListModelsTestClient(t, account, catalog)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()

	resp, bfErr := client.ListModelsRequest(ctx, &schemas.BifrostListModelsRequest{Provider: schemas.Groq})
	if bfErr == nil {
		t.Fatalf("expected the poll error from a single-provider list call; got %v", modelIDs(resp))
	}
}

func TestListAllModelsPageTimeoutPreservesDiscoveryOrigin(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(srv.Close)
	defer close(release)
	account := NewMockAccount()
	for _, provider := range []schemas.ModelProvider{schemas.OpenAI, schemas.Groq} {
		account.AddProviderWithBaseURL(provider, 1, 10, srv.URL)
		account.SetKeysForProvider(provider, wildcardKey(provider))
		tuneProviderForTest(t, account, provider)
	}
	oldTimeout := listAllModelsProviderTimeout
	listAllModelsProviderTimeout = 50 * time.Millisecond
	t.Cleanup(func() { listAllModelsProviderTimeout = oldTimeout })
	client := newListModelsTestClient(t, account, nil)
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()
	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if resp != nil || bfErr == nil || bfErr.EffectiveHTTPStatus() != http.StatusGatewayTimeout || !bfErr.ExtraFields.ProviderModelDiscoveryFailure || ctx.Err() != nil {
		t.Fatalf("page timeout lost its discovery origin while aggregate is active: response=%v error=%+v outer=%v", resp, bfErr, ctx.Err())
	}
}

type modelDeadlinePolicyPlugin struct {
	fakeRoutingPlugin
}

func (p *modelDeadlinePolicyPlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if req.ListModelsRequest.Provider != schemas.OpenAI {
		return req, nil, nil
	}
	// A policy decision is allowed to coincide with a page deadline. Its 503
	// must not be mistaken for the other provider's native discovery timeout.
	<-ctx.Done()
	return req, &schemas.LLMPluginShortCircuit{Error: &schemas.BifrostError{
		StatusCode: schemas.Ptr(http.StatusServiceUnavailable),
		Error:      &schemas.ErrorField{Message: "catalog policy refuses this caller"},
	}}, nil
}

func TestListAllModelsTimeoutDoesNotHidePolicy(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(srv.Close)
	defer close(release)
	account := NewMockAccount()
	for _, provider := range []schemas.ModelProvider{schemas.OpenAI, schemas.Groq} {
		account.AddProviderWithBaseURL(provider, 1, 10, srv.URL)
		account.SetKeysForProvider(provider, wildcardKey(provider))
		tuneProviderForTest(t, account, provider)
	}
	oldTimeout := listAllModelsProviderTimeout
	listAllModelsProviderTimeout = 50 * time.Millisecond
	t.Cleanup(func() { listAllModelsProviderTimeout = oldTimeout })
	client := newListModelsTestClient(t, account, nil)
	if err := client.ReloadPlugin(&modelDeadlinePolicyPlugin{fakeRoutingPlugin{name: "deadline-policy"}}, []schemas.PluginType{schemas.PluginTypeLLM}); err != nil {
		t.Fatal(err)
	}
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()
	resp, bfErr := client.ListAllModels(ctx, &schemas.BifrostListModelsRequest{})
	if resp != nil || bfErr == nil || bfErr.EffectiveHTTPStatus() != http.StatusServiceUnavailable || bfErr.ExtraFields.ProviderModelDiscoveryFailure || bfErr.Error.Message != "catalog policy refuses this caller" {
		t.Fatalf("page deadline hid a concurrent policy refusal: response=%v error=%+v", resp, bfErr)
	}
}

func TestListAllModelsDeadlineOriginScope(t *testing.T) {
	for _, mode := range []string{"page deadline", "outer deadline", "outer cancellation", "page cancellation", "standalone deadline"} {
		t.Run(mode, func(t *testing.T) {
			outerDeadline := schemas.NoDeadline
			if mode == "outer deadline" {
				outerDeadline = time.Now().Add(-time.Second)
			}
			outer := schemas.NewBifrostContext(context.Background(), outerDeadline)
			defer outer.Cancel()
			pageDeadline := time.Now().Add(-time.Second)
			if mode == "outer cancellation" || mode == "page cancellation" || mode == "outer deadline" {
				pageDeadline = time.Now().Add(time.Hour)
			}
			page := schemas.NewBifrostContext(outer, pageDeadline)
			defer page.Cancel()
			if mode != "standalone deadline" {
				page.SetValue(listAllModelsFallbackKey, outer)
			}
			if mode == "outer cancellation" {
				outer.Cancel()
			} else if mode == "page cancellation" {
				page.Cancel()
			}
			<-page.Done()
			bfErr := newBifrostCtxDoneError(page, "waiting for provider response")
			if got, want := bfErr.ExtraFields.ProviderModelDiscoveryFailure, mode == "page deadline"; got != want {
				t.Fatalf("discovery attribution=%t, want %t for %s", got, want, mode)
			}
			if !errors.Is(bfErr.Error.Error, page.Err()) {
				t.Fatal("context error identity changed")
			}
			if mode == "page deadline" {
				// A policy post-hook that changes the new native deadline error
				// must still remove the origin, just as with a provider response.
				plugin := &deadlinePolicyPostHook{fakeRoutingPlugin{name: "post-deadline-policy"}}
				pipeline := &PluginPipeline{logger: NewNoOpLogger()}
				_, changed, err := pipeline.callPostLLMHook(plugin, plugin.GetName(), page, nil, bfErr)
				if err != nil || changed == nil || changed.ExtraFields.ProviderModelDiscoveryFailure {
					t.Fatalf("policy mutation retained discovery origin: %+v %v", changed, err)
				}
			}
		})
	}
}

type deadlinePolicyPostHook struct{ fakeRoutingPlugin }

func (p *deadlinePolicyPostHook) PostLLMHook(_ *schemas.BifrostContext, _ *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	*err.StatusCode = http.StatusForbidden
	err.Error.Message = "catalog policy refuses this caller"
	return nil, err, nil
}

func BenchmarkListModelsDeadlineError(b *testing.B) {
	outer := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer outer.Cancel()
	page := schemas.NewBifrostContext(outer, time.Now().Add(-time.Second))
	defer page.Cancel()
	page.SetValue(listAllModelsFallbackKey, outer)
	b.ReportAllocs()
	for b.Loop() {
		_ = newBifrostCtxDoneError(page, "waiting for provider response")
	}
}
