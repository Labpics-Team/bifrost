package semanticcache

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/providers/anthropic"
	"github.com/maximhq/bifrost/core/schemas"
)

func TestResponseCachePreservesNativeContract(t *testing.T) {
	plugin := &Plugin{store: newDirectFastPathStore(), config: getDefaultTestConfig(), logger: bifrost.NewDefaultLogger(schemas.LogLevelError)}
	request := func(input, params string) *schemas.BifrostRequest {
		t.Helper()
		var items []schemas.ResponsesMessage
		if err := json.Unmarshal([]byte(input), &items); err != nil {
			t.Fatal(err)
		}
		var p schemas.ResponsesParameters
		if err := json.Unmarshal([]byte(params), &p); err != nil {
			t.Fatal(err)
		}
		return &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "m", Input: items, Params: &p}}
	}
	const input = "[{\"role\":\"user\",\"content\":\"VariableName\"}]"
	const schemaA = "{\"text\":{\"format\":{\"type\":\"json_schema\",\"name\":\"a\",\"strict\":true,\"schema\":{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"required\":[\"a\"]}}}}"
	const schemaB = "{\"text\":{\"format\":{\"type\":\"json_schema\",\"name\":\"b\",\"strict\":true,\"schema\":{\"type\":\"object\",\"properties\":{\"b\":{\"type\":\"integer\"}},\"required\":[\"b\"]}}}}"
	for _, tc := range []struct {
		name         string
		a, b         *schemas.BifrostRequest
		sameSemantic bool
	}{
		{"schema", request(input, schemaA), request(input, schemaB), false},
		{"allowed tools", request(input, "{\"tool_choice\":{\"type\":\"allowed_tools\",\"mode\":\"auto\",\"tools\":[{\"type\":\"function\",\"name\":\"a\"}]}}"), request(input, "{\"tool_choice\":{\"type\":\"allowed_tools\",\"mode\":\"auto\",\"tools\":[{\"type\":\"function\",\"name\":\"b\"}]}}"), false},
		{"case", request(input, schemaA), request("[{\"role\":\"user\",\"content\":\"variablename\"}]", schemaA), true},
		{"prior tool result", request("[{\"type\":\"function_call_output\",\"call_id\":\"call_1\",\"output\":\"one\"},{\"role\":\"user\",\"content\":\"continue\"}]", schemaA), request("[{\"type\":\"function_call_output\",\"call_id\":\"call_1\",\"output\":\"two\"},{\"role\":\"user\",\"content\":\"continue\"}]", schemaA), false},
		{"opaque context", request("[{\"type\":\"compaction\",\"id\":\"cmp_1\",\"encrypted_content\":\"one\"},{\"role\":\"user\",\"content\":\"continue\"}]", schemaA), request("[{\"type\":\"compaction\",\"id\":\"cmp_1\",\"encrypted_content\":\"two\"},{\"role\":\"user\",\"content\":\"continue\"}]", schemaA), false},
		{"system", request("[{\"role\":\"system\",\"content\":\"Use A\"},{\"role\":\"user\",\"content\":\"continue\"}]", schemaA), request("[{\"role\":\"system\",\"content\":\"Use B\"},{\"role\":\"user\",\"content\":\"continue\"}]", schemaA), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, err := runDirectSearchForTest(t, plugin, newBaseTestContext(), tc.a, "contract")
			if err != nil {
				t.Fatal(err)
			}
			b, _, err := runDirectSearchForTest(t, plugin, newBaseTestContext(), tc.b, "contract")
			if err != nil {
				t.Fatal(err)
			}
			if a.DirectCacheID == b.DirectCacheID {
				t.Fatal("different requests share exact identity")
			}
			if (a.ParamsHash == b.ParamsHash) != tc.sameSemantic {
				t.Fatalf("incorrect semantic scope: equal=%v want=%v", a.ParamsHash == b.ParamsHash, tc.sameSemantic)
			}
			again, _, err := runDirectSearchForTest(t, plugin, newBaseTestContext(), tc.a, "contract")
			if err != nil || again.DirectCacheID != a.DirectCacheID {
				t.Fatalf("identical request not stable: %v", err)
			}
		})
	}
}

func TestSemanticComparisonEmbedsOnlyVariableText(t *testing.T) {
	p := &Plugin{config: getDefaultTestConfig()}
	r := &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Input: []schemas.ChatMessage{
		{Role: schemas.ChatMessageRoleSystem, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("fixed system instruction")}},
		{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("earlier history")}},
		{Role: schemas.ChatMessageRoleAssistant, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("large earlier output")}},
		{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("Current VariableName")}},
	}}}
	before, err := json.Marshal(r.ChatRequest.Input)
	if err != nil {
		t.Fatal(err)
	}
	state := &cacheState{}
	if _, err := p.buildRequestMetadataForCaching(state, r); err != nil {
		t.Fatal(err)
	}
	text, err := p.extractTextForEmbedding(state, r)
	if err != nil || text != "Current VariableName" {
		t.Fatalf("embedding input %q: %v", text, err)
	}
	after, err := json.Marshal(r.ChatRequest.Input)
	if err != nil || string(before) != string(after) {
		t.Fatal("cache projection mutated inference input")
	}
}

func TestRawAndProviderOwnedOperationsHaveHonestCacheBoundary(t *testing.T) {
	plugin := &Plugin{store: newDirectFastPathStore(), config: getDefaultTestConfig(), logger: bifrost.NewDefaultLogger(schemas.LogLevelError)}
	request := func(raw string) *schemas.BifrostRequest {
		r := identityTestChatRequest("same typed input", nil)
		r.ChatRequest.RawRequestBody = []byte(raw)
		return r
	}
	id := func(raw string) string {
		t.Helper()
		ctx := CreateContextWithCacheKeyAndType(t, "raw", CacheTypeDirect)
		ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
		if _, _, err := plugin.PreLLMHook(ctx, request(raw)); err != nil {
			t.Fatal(err)
		}
		rid, _ := ctx.Value(schemas.BifrostContextKeyRequestID).(string)
		state := plugin.getCacheState(rid)
		if state == nil || state.DirectCacheID == "" {
			t.Fatal("missing raw identity")
		}
		return state.DirectCacheID
	}
	a, b := id("{\"extension\":\"A\"}"), id("{\"extension\":\"B\"}")
	if a == b || id("{\"extension\":\"A\"}") != a {
		t.Fatal("raw passthrough body is not part of exact identity")
	}
	for _, raw := range []string{`{"store":true}`, `{"background":true}`, `{"previous_response_id":"resp_1"}`, `{"context_management":{"edits":[]}}`, `{"prompt_cache_options":{"prewarm":true}}`} {
		ctx := CreateContextWithCacheKeyAndType(t, "raw-operation", CacheTypeDirect)
		ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
		if _, hit, err := plugin.PreLLMHook(ctx, request(raw)); err != nil || hit != nil {
			t.Fatalf("raw operation replayed: %s, %v", raw, err)
		}
		if plugin.getCacheState(ctx.Value(schemas.BifrostContextKeyRequestID).(string)) != nil {
			t.Fatalf("raw operation left a cache write: %s", raw)
		}
	}
	for _, params := range []*schemas.ResponsesParameters{
		{PreviousResponseID: schemas.Ptr("resp_1")},
		{Store: schemas.Ptr(true)},
		{ContextManagement: json.RawMessage("[{\"type\":\"compaction\",\"compact_threshold\":100}]")},
	} {
		ctx := CreateContextWithCacheKeyAndType(t, "owned", CacheTypeDirect)
		r := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "m", Params: params}}
		if _, sc, err := plugin.PreLLMHook(ctx, r); err != nil || sc != nil {
			t.Fatalf("provider operation short-circuited: %v %v", sc, err)
		}
		rid, _ := ctx.Value(schemas.BifrostContextKeyRequestID).(string)
		if plugin.getCacheState(rid) != nil {
			t.Fatal("provider operation left a cache write")
		}
	}
}

func TestCacheIdentityPreservesEffectiveExtraParameters(t *testing.T) {
	var sends atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sends.Add(1)
		var wire struct {
			Temperature float64 `json:"temperature"`
		}
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
			t.Error(err)
		}
		response := identityTestChatResponse(fmt.Sprint(wire.Temperature)).ChatResponse
		response.Model = "gpt-4o-mini"
		response.Choices[0].FinishReason = schemas.Ptr("stop")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer upstream.Close()
	plugin := identityScopeTestPlugin(t, newObservableStore(), "")
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account: nativeReplayAccount{upstream.URL}, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError),
		LLMPlugins: []schemas.LLMPlugin{plugin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	for i, passthrough := range []bool{false, true, true, false} {
		req := identityTestChatRequest("temperature", map[string]any{"temperature": 0.2}).ChatRequest
		req.Params.Temperature = schemas.Ptr(0.9)
		ctx := CreateContextWithCacheKeyAndType(t, "effective-params", CacheTypeDirect)
		ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, passthrough)
		response, callErr := client.ChatCompletionRequest(ctx, req)
		plugin.WaitForPendingOperations()
		ctx.Cancel()
		if callErr != nil || response == nil || len(response.Choices) != 1 {
			t.Fatalf("request %d failed: %v", i, callErr)
		}
		want := "0.9"
		if passthrough {
			want = "0.2"
		}
		if got := *response.Choices[0].Message.Content.ContentStr; got != want {
			t.Fatalf("request %d replayed temperature %q, want %q", i, got, want)
		}
		debug := response.ExtraFields.CacheDebug
		if debug == nil || debug.CacheHit != (i >= 2) {
			t.Fatalf("request %d cache result: %+v", i, debug)
		}
	}
	if sends.Load() != 2 {
		t.Fatalf("each wire value should execute once, got %d calls", sends.Load())
	}
}

func TestPlacedContinuationBypassesResponseCache(t *testing.T) {
	var sends atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		response := identityTestChatResponse(fmt.Sprint(sends.Add(1))).ChatResponse
		response.Model = "gpt-4o-mini"
		response.Choices[0].FinishReason = schemas.Ptr("stop")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer upstream.Close()
	store := newObservableStore()
	plugin := identityScopeTestPlugin(t, store, `{"provider":"openai","embedding_model":"text-embedding-3-small","dimension":3}`)
	plugin.SetEmbeddingRequestExecutor(func(*schemas.BifrostContext, *schemas.BifrostEmbeddingRequest) (*schemas.BifrostEmbeddingResponse, *schemas.BifrostError) {
		t.Error("provider-owned continuation requested an embedding")
		return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: "unexpected embedding"}}
	})
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account: nativeReplayAccount{upstream.URL}, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError),
		LLMPlugins: []schemas.LLMPlugin{plugin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	for i, turn := range []struct {
		mode   CacheType
		placed bool
		hit    bool
	}{
		{CacheTypeDirect, false, false},
		{CacheTypeDirect, true, false},
		{CacheTypeSemantic, true, false},
		{CacheTypeDirect, false, true},
	} {
		ctx := CreateContextWithCacheKeyAndType(t, "continuation", turn.mode)
		ctx.SetValue(schemas.BifrostContextKeySessionID, "session")
		req := identityTestChatRequest("continue", nil).ChatRequest
		if turn.placed {
			req.Params = &schemas.ChatParameters{Container: &schemas.ChatContainer{ContainerStr: schemas.Ptr("container-1")}}
		}
		response, callErr := client.ChatCompletionRequest(ctx, req)
		plugin.WaitForPendingOperations()
		ctx.Cancel()
		if callErr != nil || response == nil {
			t.Fatalf("turn %d failed: %v", i, callErr)
		}
		debug := response.ExtraFields.CacheDebug
		if turn.placed && debug != nil || !turn.placed && (debug == nil || debug.CacheHit != turn.hit) {
			t.Fatalf("turn %d cache result: %+v", i, debug)
		}
	}
	if sends.Load() != 3 || len(store.addIDs) != 1 {
		t.Fatalf("got %d provider calls and %d writes, want 3 and 1", sends.Load(), len(store.addIDs))
	}
}

func TestStoredResponseExtraParameterReachesProviderEveryTime(t *testing.T) {
	var sends atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := sends.Add(1)
		var wire struct {
			Store bool `json:"store"`
		}
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil || !wire.Store {
			t.Errorf("effective store did not reach provider: %+v, %v", wire, err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"resp_%d","object":"response","model":"m","status":"completed","output":[]}`, n)
	}))
	defer upstream.Close()
	plugin := identityScopeTestPlugin(t, newObservableStore(), "")
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account: nativeReplayAccount{upstream.URL}, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError),
		LLMPlugins: []schemas.LLMPlugin{plugin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	for i := 1; i <= 2; i++ {
		ctx := CreateContextWithCacheKeyAndType(t, "stored-responses", CacheTypeDirect)
		ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, true)
		req := &schemas.BifrostResponsesRequest{
			Provider: schemas.OpenAI, Model: "m",
			Input:  []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("hello")}}},
			Params: &schemas.ResponsesParameters{Store: schemas.Ptr(false), ExtraParams: map[string]any{"store": true}},
		}
		response, callErr := client.ResponsesRequest(ctx, req)
		plugin.WaitForPendingOperations()
		ctx.Cancel()
		if callErr != nil || response == nil || response.ID == nil || *response.ID != fmt.Sprintf("resp_%d", i) {
			t.Fatalf("stored operation %d was not executed: response=%+v error=%v", i, response, callErr)
		}
	}
	if sends.Load() != 2 {
		t.Fatalf("stored response repeated only %d provider calls", sends.Load())
	}
}

func TestCacheBypassesEffectiveProviderOperations(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		typedStore                        bool
		extras                            map[string]any
		passthrough, disableStore, bypass bool
	}{
		{"unused override", false, map[string]any{"store": true}, false, false, false},
		{"enabled override", false, map[string]any{"store": true}, true, false, true},
		{"false override", true, map[string]any{"store": false}, true, false, false},
		{"typed store", true, map[string]any{"store": false}, false, false, true},
		{"disabled store", true, map[string]any{"store": true}, true, true, false},
		{"raw JSON store", false, map[string]any{"store": json.RawMessage("true")}, true, false, true},
		{"native compaction", false, map[string]any{"context_management": map[string]any{"edits": []any{}}}, false, false, true},
		{"extra continuation", false, map[string]any{"previous_response_id": "resp_1"}, true, false, true},
		{"extra background", false, map[string]any{"background": true}, true, false, true},
		{"extra prewarm", false, map[string]any{"prompt_cache_options": map[string]any{"prewarm": true}}, true, false, true},
		{"ordinary caching", false, map[string]any{"prompt_cache_options": map[string]any{"prewarm": false}}, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plugin := identityScopeTestPlugin(t, newObservableStore(), "")
			ctx := CreateContextWithCacheKeyAndType(t, "operations", CacheTypeDirect)
			ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, tc.passthrough)
			ctx.SetValue(schemas.BifrostContextKeyDisableStore, tc.disableStore)
			req := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{
				Provider: schemas.OpenAI, Model: "m", Params: &schemas.ResponsesParameters{Store: schemas.Ptr(tc.typedStore), ExtraParams: tc.extras},
			}}
			if _, hit, err := plugin.PreLLMHook(ctx, req); err != nil || hit != nil {
				t.Fatalf("unexpected first lookup: hit=%v error=%v", hit, err)
			}
			state := plugin.getCacheState(ctx.Value(schemas.BifrostContextKeyRequestID).(string))
			if (state == nil) != tc.bypass {
				t.Fatalf("bypass=%v, cache state=%+v", tc.bypass, state)
			}
		})
	}
}

func TestNativeAnthropicCompactionCannotPopulateResponseCache(t *testing.T) {
	for _, compaction := range []bool{false, true} {
		t.Run(fmt.Sprint(compaction), func(t *testing.T) {
			body := `{"model":"anthropic/claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}]}`
			if compaction {
				body = `{"model":"anthropic/claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}],"context_management":{"edits":[{"type":"compact_20260112"}]}}`
			}
			var native anthropic.AnthropicMessageRequest
			if err := json.Unmarshal([]byte(body), &native); err != nil {
				t.Fatal(err)
			}
			ctx := CreateContextWithCacheKeyAndType(t, "anthropic-compaction", CacheTypeDirect)
			req := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: native.ToBifrostResponsesRequest(ctx)}
			plugin := identityScopeTestPlugin(t, newObservableStore(), "")
			if _, hit, err := plugin.PreLLMHook(ctx, req); err != nil || hit != nil {
				t.Fatalf("unexpected first lookup: hit=%v error=%v", hit, err)
			}
			state := plugin.getCacheState(ctx.Value(schemas.BifrostContextKeyRequestID).(string))
			if (state == nil) != compaction {
				t.Fatalf("native compaction=%v, cache state=%+v", compaction, state)
			}
		})
	}
}

func TestCompletionBatchesNeverUseOneSemanticVector(t *testing.T) {
	plugin := identityScopeTestPlugin(t, newObservableStore(), `{"provider":"openai","embedding_model":"text-embedding-3-small","dimension":3}`)
	var embeddings int
	plugin.SetEmbeddingRequestExecutor(func(*schemas.BifrostContext, *schemas.BifrostEmbeddingRequest) (*schemas.BifrostEmbeddingResponse, *schemas.BifrostError) {
		embeddings++
		return &schemas.BifrostEmbeddingResponse{Data: []schemas.EmbeddingData{{Embedding: schemas.EmbeddingStruct{EmbeddingArray: []float64{0.1, 0.2, 0.3}}}}}, nil
	})
	ids := make([]string, 0, 3)
	for _, prompts := range [][]string{{"a\nb", "c"}, {"a", "b\nc"}, {"a\nb", "c"}} {
		ctx := CreateContextWithCacheKey(t, "completion-batch")
		req := &schemas.BifrostRequest{RequestType: schemas.TextCompletionRequest, TextCompletionRequest: &schemas.BifrostTextCompletionRequest{
			Provider: schemas.OpenAI, Model: "m", Input: &schemas.TextCompletionInput{PromptArray: prompts},
		}}
		if _, hit, err := plugin.PreLLMHook(ctx, req); err != nil || hit != nil {
			t.Fatalf("unexpected first lookup: hit=%v error=%v", hit, err)
		}
		state := plugin.getCacheState(ctx.Value(schemas.BifrostContextKeyRequestID).(string))
		if state == nil || state.DirectCacheID == "" {
			t.Fatal("batch lost its direct cache path")
		}
		ids = append(ids, state.DirectCacheID)
	}
	if embeddings != 0 || ids[0] == ids[1] || ids[0] != ids[2] {
		t.Fatalf("batch identities=%v, embedding calls=%d", ids, embeddings)
	}
	ctx := CreateContextWithCacheKey(t, "single-completion")
	req := &schemas.BifrostRequest{RequestType: schemas.TextCompletionRequest, TextCompletionRequest: &schemas.BifrostTextCompletionRequest{
		Provider: schemas.OpenAI, Model: "m", Input: &schemas.TextCompletionInput{PromptArray: []string{"one prompt"}},
	}}
	if _, _, err := plugin.PreLLMHook(ctx, req); err != nil || embeddings != 1 {
		t.Fatalf("single-prompt semantic path unavailable: calls=%d error=%v", embeddings, err)
	}
}

func TestBlankComparableTextStillReplaysDirectly(t *testing.T) {
	plugin := identityScopeTestPlugin(t, newObservableStore(), `{"provider":"openai","embedding_model":"text-embedding-3-small","dimension":3}`)
	var embeddings int
	plugin.SetEmbeddingRequestExecutor(func(*schemas.BifrostContext, *schemas.BifrostEmbeddingRequest) (*schemas.BifrostEmbeddingResponse, *schemas.BifrostError) {
		embeddings++
		return nil, nil
	})
	req := identityTestChatRequest(" \t\n", nil)
	writeThroughCache(t, plugin, CreateContextWithCacheKey(t, "blank-comparable"), req)
	if !cacheHits(t, plugin, CreateContextWithCacheKey(t, "blank-comparable"), req) {
		t.Fatal("an exact blank-text request should use its direct response")
	}
	ctx := CreateContextWithCacheKeyAndType(t, "blank-comparable", CacheTypeSemantic)
	if cacheHits(t, plugin, ctx, req) {
		t.Fatal("blank text must not be used for semantic replay")
	}
	if embeddings != 0 {
		t.Fatalf("blank text triggered %d embedding requests", embeddings)
	}
}
