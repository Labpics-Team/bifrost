package semanticcache

import (
	"encoding/json"
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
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
