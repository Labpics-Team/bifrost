package bifrost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maximhq/bifrost/core/providers/gemini"
	"github.com/maximhq/bifrost/core/schemas"
)

// A session's key the provider rejects outright does not fail the request beside a healthy
// sibling: the request is served by the sibling, as one without a session would be, and the
// session is bound to the sibling afterwards.
func TestSessionKeyRejectedOutrightMovesToItsSibling(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "Bearer sk-a" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"Incorrect API key provided","type":"invalid_request_error","code":"invalid_api_key"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer upstream.Close()

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 5, 1000, upstream.URL)
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
		{ID: "key-a", Name: "Key A", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
		{ID: "key-b", Name: "Key B", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
	})
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, Logger: NewDefaultLogger(schemas.LogLevelError), KVStore: kv})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)

	// An earlier request served by key-a bound the session to it.
	bind := sessionCtx("s")
	bind.SetValue(schemas.BifrostContextKeySelectedKeyID, "key-a")
	route := schemas.Route{Provider: schemas.OpenAI, Model: "gpt-4"}
	client.observeSessionOutcome(bind, route, &route, false, false, nil)

	ctx := sessionCtx("s")
	resp, bifrostErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
		Provider: schemas.OpenAI,
		Model:    "gpt-4",
		Input:    []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
	})
	if bifrostErr != nil {
		t.Fatalf("the sibling should have served the request, got %v", bifrostErr.Error.Message)
	}
	if key := resp.ExtraFields.RoutingInfo.Key; key != "Key B" {
		t.Fatalf("served by %q, want Key B", key)
	}
	if bound, _ := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4")); bound != "key-b" {
		t.Fatalf("session bound to %q after the request, want key-b", bound)
	}
}

// threeKeySessionClient serves a session bound to key-a over keys a, b and c, each answering
// its calls with the statuses given for it in turn, the last one repeating (200 when absent),
// through a selector that picks the first key it is offered, and returns the client and the keys
// the upstream saw, in order.
func threeKeySessionClient(t *testing.T, status map[string][]int, filter schemas.KeyPoolFilter) (*Bifrost, *[]string) {
	t.Helper()
	var mu sync.Mutex
	var hits []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer sk-")
		mu.Lock()
		calls := 0
		for _, hit := range hits {
			if hit == key {
				calls++
			}
		}
		hits = append(hits, key)
		mu.Unlock()
		code := http.StatusOK
		if seq := status[key]; len(seq) > 0 {
			code = seq[min(calls, len(seq)-1)]
		}
		w.Header().Set("Content-Type", "application/json")
		switch code {
		case http.StatusUnauthorized:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"Incorrect API key provided","type":"invalid_request_error","code":"invalid_api_key"}}`))
		case http.StatusTooManyRequests:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}`))
		default:
			_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
		}
	}))
	t.Cleanup(upstream.Close)

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 5, 1000, upstream.URL)
	account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffInitial = time.Millisecond
	account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffMax = time.Millisecond
	var keys []schemas.Key
	for _, id := range []string{"a", "b", "c"} {
		keys = append(keys, schemas.Key{ID: "key-" + id, Name: "Key " + strings.ToUpper(id), Value: *schemas.NewSecretVar("sk-" + id), Models: schemas.WhiteList{"*"}, Weight: 1})
	}
	account.SetKeysForProvider(schemas.OpenAI, keys)
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account:       account,
		Logger:        NewDefaultLogger(schemas.LogLevelError),
		KVStore:       newMockKVStore(),
		KeyPoolFilter: filter,
		KeySelector: func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
			return keys[0], nil
		},
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)

	bind := sessionCtx("s")
	bind.SetValue(schemas.BifrostContextKeySelectedKeyID, "key-a")
	route := schemas.Route{Provider: schemas.OpenAI, Model: "gpt-4"}
	client.observeSessionOutcome(bind, route, &route, false, false, nil)
	return client, &hits
}

// sessionChat sends one chat request for the session "s" and returns the key that served it.
func sessionChat(t *testing.T, client *Bifrost) string {
	t.Helper()
	resp, bifrostErr := client.ChatCompletionRequest(sessionCtx("s"), &schemas.BifrostChatRequest{
		Provider: schemas.OpenAI,
		Model:    "gpt-4",
		Input:    []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
	})
	if bifrostErr != nil {
		t.Fatalf("request failed: %v", bifrostErr.Error.Message)
	}
	return resp.ExtraFields.RoutingInfo.Key
}

// Transient retries keep the key; a rate limit rotates a session preference but
// never a caller's explicit pin.
func TestFixedKeyRetriesTheSameKeyAfterATransientFailure(t *testing.T) {
	for _, failure := range []struct {
		name   string
		status int
		body   string
	}{
		{"a rate limit", http.StatusTooManyRequests, `{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}`},
		{"a server error", http.StatusInternalServerError, `{"error":{"message":"The server had an error","type":"server_error"}}`},
	} {
		for _, hold := range []string{"caller pin", "session binding"} {
			t.Run(failure.name+" on a "+hold, func(t *testing.T) {
				var mu sync.Mutex
				var used []string
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					used = append(used, r.Header.Get("Authorization"))
					first := len(used) == 1
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					if first {
						w.WriteHeader(failure.status)
						_, _ = w.Write([]byte(failure.body))
						return
					}
					_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
				}))
				defer upstream.Close()

				account := NewMockAccount()
				account.AddProviderWithBaseURL(schemas.OpenAI, 5, 1000, upstream.URL)
				account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 1
				account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffInitial = time.Millisecond
				account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffMax = time.Millisecond
				account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
					{ID: "key-a", Name: "Key A", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
					{ID: "key-b", Name: "Key B", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
				})
				client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, Logger: NewDefaultLogger(schemas.LogLevelError), KVStore: newMockKVStore()})
				if err != nil {
					t.Fatalf("Init: %v", err)
				}
				t.Cleanup(client.Shutdown)

				ctx := sessionCtx("s")
				route := schemas.Route{Provider: schemas.OpenAI, Model: "gpt-4"}
				if hold == "caller pin" {
					ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "key-a")
				} else {
					bind := sessionCtx("s")
					bind.SetValue(schemas.BifrostContextKeySelectedKeyID, "key-a")
					client.observeSessionOutcome(bind, route, &route, false, false, nil)
				}
				resp, bifrostErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
					Provider: schemas.OpenAI,
					Model:    "gpt-4",
					Input:    []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
				})
				if bifrostErr != nil {
					t.Fatalf("the retry should have served, got %v", bifrostErr.Error.Message)
				}
				wantName, wantToken := "Key A", "Bearer sk-a"
				if failure.status == http.StatusTooManyRequests && hold == "session binding" {
					wantName, wantToken = "Key B", "Bearer sk-b"
				}
				if key := resp.ExtraFields.RoutingInfo.Key; key != wantName {
					t.Fatalf("served by %q, want %s", key, wantName)
				}
				mu.Lock()
				defer mu.Unlock()
				if want := []string{"Bearer sk-a", wantToken}; !slices.Equal(used, want) {
					t.Fatalf("upstream saw %v, want %v", used, want)
				}
			})
		}
	}
}

// A stored turn or opaque replay is not evidence that another credential reaches
// the same project. Refusals keep the selected key, even before a session has
// acquired a binding, and do not erase an established placement.
func TestSessionStatefulFailureKeepsPlacement(t *testing.T) {
	for _, failure := range []struct {
		status int
		body   string
	}{
		{429, `{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}`},
		{401, `{"error":{"message":"Incorrect API key provided","type":"invalid_request_error","code":"invalid_api_key"}}`},
		{403, `{"error":{"message":"Forbidden","type":"permission_error","code":"access_denied"}}`},
		{404, `{"error":{"message":"The model does not exist or you do not have access to it","type":"invalid_request_error","code":"model_not_found"}}`},
	} {
		for _, state := range []string{"previous response", "conversation", "encrypted reasoning"} {
			for _, bound := range []bool{false, true} {
				for _, stream := range []bool{false, true} {
					t.Run(fmt.Sprintf("status=%d/%s/bound=%v/stream=%v", failure.status, state, bound, stream), func(t *testing.T) {
						var mu sync.Mutex
						var used []string
						upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							mu.Lock()
							used = append(used, r.Header.Get("Authorization"))
							mu.Unlock()
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(failure.status)
							_, _ = w.Write([]byte(failure.body))
						}))
						t.Cleanup(upstream.Close)
						account := NewMockAccount()
						account.AddProviderWithBaseURL(schemas.OpenAI, 1, 10, upstream.URL)
						account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 1
						account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffInitial = time.Millisecond
						account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffMax = time.Millisecond
						account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
							{ID: "key-a", Name: "Key A", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
							{ID: "key-b", Name: "Key B", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
						})
						kv := newMockKVStore()
						client, err := Init(context.Background(), schemas.BifrostConfig{
							Account: account, Logger: NewDefaultLogger(schemas.LogLevelError), KVStore: kv,
							KeySelector: func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
								return keys[0], nil
							},
						})
						if err != nil {
							t.Fatalf("Init: %v", err)
						}
						t.Cleanup(client.Shutdown)
						ctx := sessionCtx("stateful")
						key := SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4o")
						if bound {
							_ = kv.SetWithTTL(key, "key-a", time.Hour)
						}
						req := &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "gpt-4o",
							Input:  []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}},
							Params: &schemas.ResponsesParameters{},
						}
						switch state {
						case "previous response":
							req.Params.PreviousResponseID = schemas.Ptr("resp_same_project")
						case "conversation":
							req.Params.Conversation = &schemas.ResponsesResponseConversation{ResponsesResponseConversationStr: schemas.Ptr("conv_same_project")}
						case "encrypted reasoning":
							req.Input = append([]schemas.ResponsesMessage{{Type: schemas.Ptr(schemas.ResponsesMessageTypeReasoning), ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: schemas.Ptr("opaque")}}}, req.Input...)
						}
						var bifrostErr *schemas.BifrostError
						if stream {
							_, bifrostErr = client.ResponsesStreamRequest(ctx, req)
						} else {
							_, bifrostErr = client.ResponsesRequest(ctx, req)
						}
						if bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != failure.status {
							t.Fatalf("want original status %d, got %+v", failure.status, bifrostErr)
						}
						mu.Lock()
						defer mu.Unlock()
						want := []string{"Bearer sk-a"}
						if failure.status == http.StatusTooManyRequests {
							want = append(want, "Bearer sk-a")
						}
						if !slices.Equal(used, want) {
							t.Errorf("stateful request crossed credentials: %v", used)
						}
						if bound {
							if got, _ := SessionStateString(kv, key); got != "key-a" {
								t.Errorf("failure erased the established placement: %q", got)
							}
						}
					})
				}
			}
		}
	}
}

func TestRequestRequiresAffinity(t *testing.T) {
	responses := func(input []schemas.ResponsesMessage, params *schemas.ResponsesParameters) *schemas.BifrostRequest {
		return &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Input: input, Params: params}}
	}
	chat := func(input []schemas.ChatMessage, params *schemas.ChatParameters) *schemas.BifrostRequest {
		return &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Input: input, Params: params}}
	}
	item := func(kind schemas.ResponsesMessageType) []schemas.ResponsesMessage {
		return []schemas.ResponsesMessage{{Type: &kind}}
	}
	for _, tc := range []struct {
		name string
		req  *schemas.BifrostRequest
		want bool
	}{
		{"nil", nil, false},
		{"text history", responses([]schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("earlier answer")}}}, nil), false},
		{"prompt cache hint", responses(nil, &schemas.ResponsesParameters{PromptCacheKey: schemas.Ptr("cache")}), false},
		{"empty previous id", responses(nil, &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("")}), false},
		{"previous id", responses(nil, &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_1")}), true},
		{"conversation string", responses(nil, &schemas.ResponsesParameters{Conversation: &schemas.ResponsesResponseConversation{ResponsesResponseConversationStr: schemas.Ptr("conv_1")}}), true},
		{"conversation object", responses(nil, &schemas.ResponsesParameters{Conversation: &schemas.ResponsesResponseConversation{ResponsesResponseConversationStruct: &schemas.ResponsesResponseConversationStruct{ID: "conv_1"}}}), true},
		{"plaintext reasoning", responses([]schemas.ResponsesMessage{{ResponsesReasoning: &schemas.ResponsesReasoning{Summary: []schemas.ResponsesReasoningSummary{{Text: "plain"}}}}}, nil), false},
		{"encrypted reasoning", responses([]schemas.ResponsesMessage{{ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: schemas.Ptr("opaque")}}}, nil), true},
		{"item reference", responses(item(schemas.ResponsesMessageTypeItemReference), nil), true},
		{"compaction", responses(item(schemas.ResponsesMessageTypeCompaction), nil), true},
		{"new provider item", responses(item("provider_future_state"), nil), true},
		{"plain function result", responses(item(schemas.ResponsesMessageTypeFunctionCallOutput), nil), false},
		{"signed function call", responses([]schemas.ResponsesMessage{{Type: schemas.Ptr(schemas.ResponsesMessageTypeFunctionCall), ResponsesToolMessage: &schemas.ResponsesToolMessage{CallID: schemas.Ptr("call_1_ts_signature")}}}, nil), true},
		{"signed function result", responses([]schemas.ResponsesMessage{{Type: schemas.Ptr(schemas.ResponsesMessageTypeFunctionCallOutput), ResponsesToolMessage: &schemas.ResponsesToolMessage{CallID: schemas.Ptr("call_1_ts_signature")}}}, nil), true},
		{"native replay", responses([]schemas.ResponsesMessage{{ProviderNativeParts: []byte(`{"thoughtSignature":"opaque"}`)}}, nil), true},
		{"signed content", responses([]schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{{Signature: schemas.Ptr("sig")}}}}}, nil), true},
		{"uploaded input file", responses([]schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{{FileID: schemas.Ptr("file_1")}}}}}, nil), true},
		{"provider file URI", responses([]schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{{ResponsesInputMessageContentBlockFile: &schemas.ResponsesInputMessageContentBlockFile{FileURL: schemas.Ptr("https://generativelanguage.googleapis.com/v1beta/files/abc")}}}}}}, nil), true},
		{"provider image URI", responses([]schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{{ResponsesInputMessageContentBlockImage: &schemas.ResponsesInputMessageContentBlockImage{ImageURL: schemas.Ptr("https://generativelanguage.googleapis.com/v1beta/files/image")}}}}}}, nil), true},
		{"public file URL", responses([]schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{{ResponsesInputMessageContentBlockFile: &schemas.ResponsesInputMessageContentBlockFile{FileURL: schemas.Ptr("https://example.com/a.pdf")}}}}}}, nil), false},
		{"tool result file", responses([]schemas.ResponsesMessage{{ResponsesToolMessage: &schemas.ResponsesToolMessage{Output: &schemas.ResponsesToolMessageOutputStruct{ResponsesFunctionToolCallOutputBlocks: []schemas.ResponsesMessageContentBlock{{FileID: schemas.Ptr("file_1")}}}}}}, nil), true},
		{"vector store", responses(nil, &schemas.ResponsesParameters{Tools: []schemas.ResponsesTool{{ResponsesToolFileSearch: &schemas.ResponsesToolFileSearch{VectorStoreIDs: []string{"vs_1"}}}}}), true},
		{"new auto container", responses(nil, &schemas.ResponsesParameters{Tools: []schemas.ResponsesTool{{ResponsesToolCodeInterpreter: &schemas.ResponsesToolCodeInterpreter{Container: "auto"}}}}), false},
		{"container reference", responses(nil, &schemas.ResponsesParameters{Tools: []schemas.ResponsesTool{{ResponsesToolCodeInterpreter: &schemas.ResponsesToolCodeInterpreter{Container: "cntr_1"}}}}), true},
		{"container files", responses(nil, &schemas.ResponsesParameters{Tools: []schemas.ResponsesTool{{ResponsesToolCodeInterpreter: &schemas.ResponsesToolCodeInterpreter{Container: map[string]any{"type": "auto", "file_ids": []string{"file_1"}}}}}}), true},
		{"shell container", responses(nil, &schemas.ResponsesParameters{Tools: []schemas.ResponsesTool{{ResponsesToolShell: &schemas.ResponsesToolShell{Environment: &schemas.ResponsesToolShellEnvironment{ContainerID: schemas.Ptr("cntr_1")}}}}}), true},
		{"chat text", chat([]schemas.ChatMessage{{Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("plain")}}}, nil), false},
		{"chat signature", chat([]schemas.ChatMessage{{ChatAssistantMessage: &schemas.ChatAssistantMessage{ReasoningDetails: []schemas.ChatReasoningDetails{{Signature: schemas.Ptr("sig")}}}}}, nil), true},
		{"chat encrypted reasoning", chat([]schemas.ChatMessage{{ChatAssistantMessage: &schemas.ChatAssistantMessage{ReasoningDetails: []schemas.ChatReasoningDetails{{Data: schemas.Ptr("opaque")}}}}}, nil), true},
		{"chat native tool metadata", chat([]schemas.ChatMessage{{ChatAssistantMessage: &schemas.ChatAssistantMessage{ToolCalls: []schemas.ChatAssistantMessageToolCall{{ExtraContent: []byte(`{"google":{"thought_signature":"sig"}}`)}}}}}, nil), true},
		{"chat signed tool id", chat([]schemas.ChatMessage{{ChatAssistantMessage: &schemas.ChatAssistantMessage{ToolCalls: []schemas.ChatAssistantMessageToolCall{{ID: schemas.Ptr("call_1_ts_signature")}}}}}, nil), true},
		{"chat signed tool result", chat([]schemas.ChatMessage{{ChatToolMessage: &schemas.ChatToolMessage{ToolCallID: schemas.Ptr("call_1_ts_signature")}}}, nil), true},
		{"chat file", chat([]schemas.ChatMessage{{Content: &schemas.ChatMessageContent{ContentBlocks: []schemas.ChatContentBlock{{File: &schemas.ChatInputFile{FileID: schemas.Ptr("file_1")}}}}}}, nil), true},
		{"chat container", chat(nil, &schemas.ChatParameters{Container: &schemas.ChatContainer{ContainerObject: &schemas.ChatContainerObject{ID: schemas.Ptr("cntr_1")}}}), true},
		{"sampling extension", responses(nil, &schemas.ResponsesParameters{ExtraParams: map[string]any{"top_k": 40}}), false},
		{"cached content extension", responses(nil, &schemas.ResponsesParameters{ExtraParams: map[string]any{"cached_content": "cachedContents/1"}}), true},
		{"container extension", responses(nil, &schemas.ResponsesParameters{ExtraParams: map[string]any{"container": map[string]any{"id": "cntr_1"}}}), true},
		{"compact previous turn", &schemas.BifrostRequest{CompactionRequest: &schemas.BifrostCompactionRequest{PreviousResponseID: schemas.Ptr("resp_1")}}, true},
		{"compact plaintext", &schemas.BifrostRequest{CompactionRequest: &schemas.BifrostCompactionRequest{Input: item(schemas.ResponsesMessageTypeMessage)}}, false},
		{"file upload", &schemas.BifrostRequest{RequestType: schemas.FileUploadRequest}, false},
		{"file retrieval", &schemas.BifrostRequest{RequestType: schemas.FileRetrieveRequest}, true},
		{"batch", &schemas.BifrostRequest{RequestType: schemas.BatchCreateRequest}, true},
		{"stored response", &schemas.BifrostRequest{RequestType: schemas.ResponsesRetrieveRequest}, true},
		{"cached content", &schemas.BifrostRequest{RequestType: schemas.CachedContentUpdateRequest}, true},
		{"container file", &schemas.BifrostRequest{RequestType: schemas.ContainerFileCreateRequest}, true},
		{"video remix", &schemas.BifrostRequest{RequestType: schemas.VideoRemixRequest}, true},
		{"opaque passthrough", &schemas.BifrostRequest{RequestType: schemas.PassthroughRequest}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := RequestRequiresAffinity(nil, tc.req); got != tc.want {
				t.Errorf("RequestRequiresAffinity = %v, want %v", got, tc.want)
			}
		})
	}
	placed := responses(nil, &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_1")})
	if !requestHasOnlyContinuationReference(nil, placed) {
		t.Fatal("provider placement should permit its returned pool for a plain continuation")
	}
	placed.ResponsesRequest.Input = []schemas.ResponsesMessage{{ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: schemas.Ptr("opaque")}}}
	if requestHasOnlyContinuationReference(nil, placed) {
		t.Fatal("placing the previous response does not establish portability of opaque replay beside it")
	}
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()
	ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
	plain := responses(nil, nil)
	plain.ResponsesRequest.RawRequestBody = []byte(`{"previous_response_id":"resp_1"}`)
	if !RequestRequiresAffinity(ctx, plain) {
		t.Fatal("a raw-only SDK request has no complete typed projection")
	}
	ctx.SetValue(schemas.BifrostContextKeyRawRequestBodyAffinity, schemas.RequestAffinityPortable)
	plain.ResponsesRequest.RawRequestBody = []byte(`{"input":"ordinary text"}`)
	if RequestRequiresAffinity(ctx, plain) {
		t.Fatal("normalized native plaintext remains portable")
	}
}

func TestRequestRequiresAffinityResourceInputs(t *testing.T) {
	for name, request := range map[string]func(string) *schemas.BifrostRequest{
		"embedding": func(uri string) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{EmbeddingRequest: &schemas.BifrostEmbeddingRequest{Input: []schemas.EmbeddingInputItem{{Content: schemas.EmbeddingContent{{File: &schemas.EmbeddingMediaPart{URL: &uri}}}}}}}
		},
		"OCR": func(uri string) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{OCRRequest: &schemas.BifrostOCRRequest{Document: schemas.OCRDocument{DocumentURL: &uri}}}
		},
		"image generation": func(uri string) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{ImageGenerationRequest: &schemas.BifrostImageGenerationRequest{Params: &schemas.ImageGenerationParameters{InputImages: []string{uri}}}}
		},
		"image edit": func(uri string) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{ImageEditRequest: &schemas.BifrostImageEditRequest{Input: &schemas.ImageEditInput{Images: []schemas.ImageInput{{URL: uri}}}}}
		},
		"video generation": func(uri string) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{VideoGenerationRequest: &schemas.BifrostVideoGenerationRequest{Input: &schemas.VideoGenerationInput{VideoURI: &uri}}}
		},
		"video edit": func(uri string) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{VideoEditRequest: &schemas.BifrostVideoEditRequest{Input: &schemas.VideoEditInput{Video: schemas.VideoInput{URL: uri}}}}
		},
		"decision": func(uri string) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{DecisionRequest: &schemas.BifrostDecisionRequest{Input: schemas.DecisionInput{Messages: []schemas.DecisionInputMessage{{Content: schemas.DecisionInputContent{Parts: []schemas.DecisionInputPart{{URL: &uri}}}}}}}}
		},
	} {
		for uri, want := range map[string]bool{
			"https://generativelanguage.googleapis.com/v1beta/files/asset": true,
			"gs://project-private/asset":                                   true, "s3://account-private/asset": true,
			"https://example.com/image.png": false, "data:image/png;base64,ZW1iZWRkZWQ=": false,
		} {
			t.Run(name+"/"+uri, func(t *testing.T) {
				if got := RequestRequiresAffinity(nil, request(uri)); got != want {
					t.Fatalf("resource input affinity = %v, want %v", got, want)
				}
			})
		}
	}
}

func TestSessionStatefulRequestDoesNotFallback(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		for _, state := range []string{"plain", "previous response", "encrypted repair", "raw SDK"} {
			for _, stream := range []bool{false, true} {
				t.Run(fmt.Sprintf("status=%d/state=%s/stream=%v", status, state, stream), func(t *testing.T) {
					stateful := state != "plain"
					var mu sync.Mutex
					var used []string
					upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						key := r.Header.Get("Authorization")
						mu.Lock()
						used = append(used, key)
						attempt := len(used)
						mu.Unlock()
						w.Header().Set("Content-Type", "application/json")
						if key == "Bearer sk-a" {
							if state == "encrypted repair" && attempt == 1 {
								w.WriteHeader(http.StatusBadRequest)
								_, _ = w.Write([]byte(`{"error":{"message":"Invalid encrypted reasoning content","type":"invalid_request_error","code":"invalid_encrypted_content"}}`))
								return
							}
							w.WriteHeader(status)
							_, _ = w.Write([]byte(`{"error":{"message":"Unavailable","type":"server_error"}}`))
							return
						}
						response := `{"id":"resp_ok","object":"response","created_at":1,"status":"completed","model":"m","output":[{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok","annotations":[]}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
						if stream {
							w.Header().Set("Content-Type", "text/event-stream")
							fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\n", response)
						} else {
							_, _ = w.Write([]byte(response))
						}
					}))
					t.Cleanup(upstream.Close)
					account := NewMockAccount()
					for i, provider := range []schemas.ModelProvider{provA, provB} {
						account.AddProviderWithBaseURL(provider, 1, 10, upstream.URL)
						account.configs[provider].NetworkConfig.MaxRetries = 0
						account.SetCustomProviderConfig(provider, &schemas.CustomProviderConfig{BaseProviderType: schemas.OpenAI})
						account.SetKeysForProvider(provider, []schemas.Key{scenarioKey([]string{"a", "b"}[i], 1)})
					}
					client := scenarioClient(t, account, nil, nil)
					req := &schemas.BifrostResponsesRequest{Provider: provA, Model: "m", Fallbacks: []schemas.Fallback{{Provider: provB, Model: "m"}},
						Input: []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}}, Params: &schemas.ResponsesParameters{}}
					if state == "previous response" {
						req.Params.PreviousResponseID = schemas.Ptr("resp_same_project")
					} else if state == "encrypted repair" {
						req.Input = append(req.Input, schemas.ResponsesMessage{Type: schemas.Ptr(schemas.ResponsesMessageTypeReasoning), ResponsesReasoning: &schemas.ResponsesReasoning{
							EncryptedContent: schemas.Ptr("opaque"), Summary: []schemas.ResponsesReasoningSummary{{Type: schemas.ResponsesReasoningContentBlockTypeSummaryText, Text: "continue"}},
						}})
					}
					ctx := sessionCtx("") // Provider state is not conditional on a session header.
					if state == "raw SDK" {
						ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
						req.RawRequestBody = []byte(`{"model":"m","previous_response_id":"resp_origin","input":"continue"}`)
					}
					var bifrostErr *schemas.BifrostError
					if stream {
						var chunks chan *schemas.BifrostStreamChunk
						chunks, bifrostErr = client.ResponsesStreamRequest(ctx, req)
						if bifrostErr == nil {
							for chunk := range chunks {
								if chunk.BifrostError != nil {
									bifrostErr = chunk.BifrostError
								}
							}
						}
					} else {
						_, bifrostErr = client.ResponsesRequest(ctx, req)
					}
					want := []string{"Bearer sk-a"}
					if state == "encrypted repair" {
						want = append(want, "Bearer sk-a")
					}
					if stateful {
						if bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != status {
							t.Errorf("want original refusal %d, got %+v", status, bifrostErr)
						}
					} else {
						want = append(want, "Bearer sk-b")
						if bifrostErr != nil {
							t.Errorf("stateless fallback failed: %s", bifrostErr.GetErrorString())
						}
					}
					mu.Lock()
					defer mu.Unlock()
					if !slices.Equal(used, want) {
						t.Errorf("dispatched %v, want %v", used, want)
					}
					if len(req.Fallbacks) != 1 || req.Fallbacks[0].Provider != provB {
						t.Fatal("the request's configured fallback policy was rewritten")
					}
				})
			}
		}
	}
}

func TestSessionStatefulStreamKeepsItsLastUsableAttempt(t *testing.T) {
	primary, fallback := newTTFTUpstream(), newTTFTUpstream()
	client := newTTFTTestClient(t, primary.slowOpenAIHandler(100*time.Millisecond), fallback.slowAnthropicHandler(0))
	req := ttftChatRequest(anthropicFallback)
	req.Input = append(req.Input, schemas.ChatMessage{Role: schemas.ChatMessageRoleAssistant, ChatAssistantMessage: &schemas.ChatAssistantMessage{
		ReasoningDetails: []schemas.ChatReasoningDetails{{Signature: schemas.Ptr("signed-history")}},
	}})
	stream, bifrostErr := client.ChatCompletionStreamRequest(ttftContext(20*time.Millisecond), req)
	if bifrostErr != nil {
		t.Fatalf("a stateful primary cannot hand off to the configured fallback: %s", bifrostErr.GetErrorString())
	}
	if content, _ := drainChatStream(stream); content != "hello" {
		t.Fatalf("content = %q, want hello", content)
	}
	if primary.hits.Load() != 1 || fallback.hits.Load() != 0 {
		t.Fatalf("primary/fallback calls = %d/%d, want 1/0", primary.hits.Load(), fallback.hits.Load())
	}
}

func TestSessionStatefulUnavailablePlacementRefusesBeforeDispatch(t *testing.T) {
	for _, change := range []string{"key disabled", "key removed", "model blocked", "route omitted", "caller pin"} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%v", change, stream), func(t *testing.T) {
				u := newScenarioUpstream(t)
				u.answer("sk-a", http.StatusTooManyRequests)
				u.answer("sk-b", http.StatusTooManyRequests)
				keys := []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)}
				switch change {
				case "key disabled", "caller pin":
					keys[0].Enabled = schemas.Ptr(false)
				case "key removed":
					keys = keys[1:]
				case "model blocked":
					keys[0].BlacklistedModels = schemas.BlackList{"m"}
				}
				account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{provA: keys, provB: {scenarioKey("b", 1)}})
				setMaxRetries(account, provA, 0)
				setMaxRetries(account, provB, 0)
				var router *scenarioRouter
				provider := provA
				if change == "route omitted" {
					provider = ""
					router = &scenarioRouter{route: chainOf(provB)}
				}
				kv := newMockKVStore()
				ctx := sessionCtx("unavailable")
				key := SessionStateKey(ctx, SessionStateKindKey, string(provA), "m")
				route := SessionStateKey(ctx, SessionStateKindRoute, "", "m")
				_ = kv.SetWithTTL(key, "a", time.Hour)
				_ = kv.SetWithTTL(route, string(provA)+"/m", time.Hour)
				if change == "caller pin" {
					ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "b")
				}
				client := scenarioClient(t, account, router, kv)
				req := &schemas.BifrostResponsesRequest{Provider: provider, Model: "m", Params: &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_same_project")},
					Input: []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}}}
				var bifrostErr *schemas.BifrostError
				if stream {
					_, bifrostErr = client.ResponsesStreamRequest(ctx, req)
				} else {
					_, bifrostErr = client.ResponsesRequest(ctx, req)
				}
				if change == "caller pin" {
					if bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != http.StatusTooManyRequests || u.count("sk-b") != 1 {
						t.Fatalf("an explicit caller pin must retain priority, got %+v, calls=%d", bifrostErr, u.count("sk-b"))
					}
				} else {
					if bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != http.StatusConflict || bifrostErr.Type == nil || *bifrostErr.Type != "session_affinity_unavailable" {
						t.Errorf("want structured unavailable placement error, got %+v", bifrostErr)
					}
					if calls := u.count("sk-a") + u.count("sk-b"); calls != 0 {
						t.Errorf("unavailable placement dispatched %d provider calls", calls)
					}
				}
				if got, _ := SessionStateString(kv, key); got != "a" {
					t.Errorf("unavailable key binding changed: %q", got)
				}
				if got, _ := SessionStateString(kv, route); got != string(provA)+"/m" {
					t.Errorf("unavailable route binding changed: %q", got)
				}
			})
		}
	}
}

// The provider's confirmed placement is used both when admitting a continuation
// and when retrying it. A narrowed pool without that confirmation proves neither.
func TestSessionContinuationPlacement(t *testing.T) {
	type testCase struct {
		name           string
		bound          bool
		disabled       bool
		single         bool
		opaque         bool
		keep           string
		placed         bool
		wantStatus     int
		wantKeys       []string
		wantBinding    string
		wantResolves   int
		phase, rewrite string
		noReference    bool
		raw            bool
	}
	cases := []testCase{
		{name: "confirmed origin", bound: true, keep: "bc", placed: true, wantKeys: []string{"b", "c"}, wantBinding: "c", wantResolves: 1},
		{name: "raw confirmed origin", bound: true, raw: true, keep: "bc", placed: true, wantKeys: []string{"b", "c"}, wantBinding: "c", wantResolves: 1},
		{name: "confirmed origin replaces unavailable binding", bound: true, disabled: true, keep: "bc", placed: true, wantKeys: []string{"b", "c"}, wantBinding: "c", wantResolves: 1},
		{name: "single remaining key needs confirmation", bound: true, disabled: true, single: true, keep: "b", placed: true, wantKeys: []string{"b"}, wantBinding: "b", wantResolves: 1},
		{name: "unconfirmed unavailable binding", bound: true, disabled: true, wantStatus: http.StatusConflict, wantBinding: "a", wantResolves: 1},
		{name: "unconfirmed single remaining key", bound: true, disabled: true, single: true, wantStatus: http.StatusConflict, wantBinding: "a", wantResolves: 1},
		{name: "unconfirmed lookup keeps warm binding", bound: true, wantStatus: http.StatusTooManyRequests, wantKeys: []string{"a", "a"}, wantBinding: "a", wantResolves: 1},
		{name: "unconfirmed cold session holds its first key", wantStatus: http.StatusTooManyRequests, wantKeys: []string{"a", "a"}, wantResolves: 1},
		{name: "unconfirmed narrowing cannot move a binding", bound: true, keep: "bc", wantStatus: http.StatusConflict, wantBinding: "a", wantResolves: 1},
		{name: "unrelated opaque state is not placed", bound: true, opaque: true, placed: true, wantStatus: http.StatusTooManyRequests, wantKeys: []string{"a", "a"}, wantBinding: "a"},
	}
	for _, phase := range []string{"pre_request", "pre_llm"} {
		for _, tc := range []testCase{
			{name: "removed opaque history", opaque: true, rewrite: "remove_opaque"},
			{name: "changed continuation", rewrite: "change_reference"},
			{name: "changed then restored continuation", rewrite: "restore_reference"},
			{name: "added then removed opaque history", rewrite: "transient_opaque"},
			{name: "nonblocking hook error retains opaque history", rewrite: "error_opaque"},
			{name: "portable request carried opaque history", rewrite: "portable_opaque", noReference: true},
			{name: "same continuation restored", rewrite: "restore_same", keep: "bc", wantKeys: []string{"b", "c"}, wantBinding: "c", wantResolves: 1},
			{name: "raw continuation loses typed identity", rewrite: "restore_same", raw: true},
			{name: "first continuation added by hook", rewrite: "add_reference", noReference: true, keep: "bc", wantKeys: []string{"b", "c"}, wantBinding: "c", wantResolves: 1},
		} {
			tc.name = "hook history/" + phase + "/" + tc.name
			tc.phase, tc.bound, tc.placed = phase, true, true
			if tc.wantResolves == 0 {
				tc.wantStatus, tc.wantKeys, tc.wantBinding = http.StatusTooManyRequests, []string{"a", "a"}, "a"
			}
			cases = append(cases, tc)
		}
	}
	for _, tc := range cases {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%v", tc.name, stream), func(t *testing.T) {
				var mu sync.Mutex
				var used, references []string
				var opaqueOnWire bool
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					sent := make(map[string]json.RawMessage)
					if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
						http.Error(w, "invalid fixture request", http.StatusBadRequest)
						return
					}
					var sentReference string
					_ = json.Unmarshal(sent["previous_response_id"], &sentReference)
					key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer sk-")
					mu.Lock()
					used = append(used, key)
					references = append(references, sentReference)
					opaqueOnWire = opaqueOnWire || strings.Contains(string(sent["input"]), "opaque")
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					if key == "a" || key == "b" && !tc.single {
						w.WriteHeader(http.StatusTooManyRequests)
						_, _ = w.Write([]byte(`{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}`))
						return
					}
					response := `{"id":"resp_ok","object":"response","created_at":1,"status":"completed","model":"m","output":[{"id":"msg_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok","annotations":[]}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
					if stream {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\n", response)
					} else {
						_, _ = w.Write([]byte(response))
					}
				}))
				t.Cleanup(upstream.Close)
				account := NewMockAccount()
				account.AddProviderWithBaseURL(schemas.OpenAI, 1, 10, upstream.URL)
				config := account.configs[schemas.OpenAI]
				config.NetworkConfig.MaxRetries = 1
				config.NetworkConfig.RetryBackoffInitial = time.Millisecond
				config.NetworkConfig.RetryBackoffMax = time.Millisecond
				keys := []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1), scenarioKey("c", 1)}
				if tc.disabled {
					keys[0].Enabled = schemas.Ptr(false)
				}
				if tc.single {
					keys = keys[:2]
				}
				account.SetKeysForProvider(schemas.OpenAI, keys)
				kv := newMockKVStore()
				ctx := sessionCtx("placement")
				bindingKey := SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "m")
				if tc.bound {
					_ = kv.SetWithTTL(bindingKey, "a", time.Hour)
				}
				client := scenarioClient(t, account, nil, kv)

				var hookCalls atomic.Int32
				stages := 0
				if tc.rewrite != "" {
					stages = 1
					if tc.rewrite == "restore_reference" || tc.rewrite == "transient_opaque" || tc.rewrite == "error_opaque" || tc.rewrite == "portable_opaque" || tc.rewrite == "restore_same" {
						stages = 2
					}
				}
				for stage := range stages {
					mutate := func(request *schemas.BifrostRequest) error {
						hookCalls.Add(1)
						r := request.ResponsesRequest
						switch tc.rewrite {
						case "remove_opaque":
							r.Input = r.Input[:1]
						case "change_reference":
							r.Params.PreviousResponseID = schemas.Ptr("resp_changed")
						case "restore_reference":
							ref := "resp_changed"
							if stage == 1 {
								ref = "resp_origin"
							}
							r.Params.PreviousResponseID = &ref
						case "transient_opaque", "error_opaque", "portable_opaque":
							if stage == 0 {
								r.Input = append(r.Input, schemas.ResponsesMessage{ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: schemas.Ptr("opaque")}})
							} else {
								r.Input = r.Input[:1]
							}
						case "restore_same":
							r.Params.PreviousResponseID = nil
							if stage == 1 {
								r.Params.PreviousResponseID = schemas.Ptr("resp_origin")
							}
						case "add_reference":
							r.Params.PreviousResponseID = schemas.Ptr("resp_origin")
						}
						if tc.rewrite == "error_opaque" && stage == 0 {
							return fmt.Errorf("synthetic nonblocking hook error after adding state")
						}
						return nil
					}
					plugin := &sessionContinuationHook{name: fmt.Sprintf("continuation-history-%d", stage)}
					if tc.phase == "pre_request" {
						plugin.before = func(_ *schemas.BifrostContext, request *schemas.BifrostRequest) error { return mutate(request) }
					} else {
						plugin.pre = func(_ *schemas.BifrostContext, request *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
							return request, nil, mutate(request)
						}
					}
					if err := client.ReloadPlugin(plugin, []schemas.PluginType{schemas.PluginTypeLLM}); err != nil {
						t.Fatal(err)
					}
				}
				client.keySelector = func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
					return keys[0], nil
				}
				provider := &sessionPlacementProvider{Provider: (*client.providers.Load())[0], keep: tc.keep, placed: tc.placed}
				// Replace the idle worker with the provider's optional placement
				// capability; the real HTTP adapter and request path stay in place.
				queue, _ := client.requestQueues.Load(schemas.OpenAI)
				queue.(*ProviderQueue).signalClosing()
				workers, _ := client.waitGroups.Load(schemas.OpenAI)
				workers.(*sync.WaitGroup).Wait()
				pq := &ProviderQueue{queue: make(chan *ChannelMessage, 10), done: make(chan struct{})}
				wg := &sync.WaitGroup{}
				wg.Add(1)
				client.requestQueues.Store(schemas.OpenAI, pq)
				client.waitGroups.Store(schemas.OpenAI, wg)
				go client.requestWorker(provider, config, pq, wg, "")
				req := &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "m", Params: &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_origin")},
					Input: []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}}}
				if tc.noReference {
					req.Params.PreviousResponseID = nil
				}
				if tc.raw {
					ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
					ctx.SetValue(schemas.BifrostContextKeyRawRequestBodyAffinity, schemas.RequestAffinityContinuation)
					var err error
					req.RawRequestBody, err = json.Marshal(map[string]any{
						"model": "m", "input": "continue", "previous_response_id": "resp_origin", "stream": stream,
					})
					if err != nil {
						t.Fatal(err)
					}
				}
				if tc.opaque {
					req.Input = append(req.Input, schemas.ResponsesMessage{ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: schemas.Ptr("opaque")}})
				}
				var bifrostErr *schemas.BifrostError
				if stream {
					var chunks chan *schemas.BifrostStreamChunk
					chunks, bifrostErr = client.ResponsesStreamRequest(ctx, req)
					if bifrostErr == nil {
						for chunk := range chunks {
							if chunk.BifrostError != nil {
								bifrostErr = chunk.BifrostError
							}
						}
					}
				} else {
					_, bifrostErr = client.ResponsesRequest(ctx, req)
				}
				if tc.wantStatus == 0 {
					if bifrostErr != nil {
						t.Errorf("confirmed placement failed: %s", bifrostErr.GetErrorString())
					}
				} else if bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != tc.wantStatus {
					t.Errorf("want status %d, got %+v", tc.wantStatus, bifrostErr)
				}
				mu.Lock()
				if !slices.Equal(used, tc.wantKeys) {
					t.Errorf("upstream keys = %v, want %v", used, tc.wantKeys)
				}
				if tc.rewrite != "" {
					wantReference := "resp_origin"
					if tc.rewrite == "change_reference" {
						wantReference = "resp_changed"
					}
					if tc.rewrite == "portable_opaque" {
						wantReference = ""
					}
					for _, reference := range references {
						if reference != wantReference {
							t.Errorf("native request reference = %q, want %q", reference, wantReference)
						}
					}
					if opaqueOnWire {
						t.Error("the fixture did not remove the opaque history before dispatch")
					}
				}
				mu.Unlock()
				if calls := hookCalls.Load(); calls != int32(stages) {
					t.Errorf("hook calls = %d, want %d", calls, stages)
				}
				if got, _ := SessionStateString(kv, bindingKey); got != tc.wantBinding {
					t.Errorf("binding = %q, want %q", got, tc.wantBinding)
				}
				if provider.resolves != tc.wantResolves {
					t.Errorf("placement resolutions = %d, want %d", provider.resolves, tc.wantResolves)
				}
			})
		}
	}
}

type sessionContinuationHook struct {
	sessionNestedRequestPlugin
	name string
}

func (p *sessionContinuationHook) GetName() string { return p.name }

type sessionPlacementProvider struct {
	schemas.Provider
	keep     string
	placed   bool
	resolves int
}

func (p *sessionPlacementProvider) ContinuationKeys(_ *schemas.BifrostContext, _ *schemas.BifrostResponsesRequest, keys []schemas.Key) ([]schemas.Key, *schemas.BifrostError) {
	if p.keep == "" {
		return keys, nil
	}
	var kept []schemas.Key
	for _, key := range keys {
		if strings.Contains(p.keep, key.ID) {
			kept = append(kept, key)
		}
	}
	return kept, nil
}

func (p *sessionPlacementProvider) ResolveContinuationKeys(ctx *schemas.BifrostContext, req *schemas.BifrostResponsesRequest, keys []schemas.Key) ([]schemas.Key, bool, *schemas.BifrostError) {
	p.resolves++
	keys, err := p.ContinuationKeys(ctx, req, keys)
	return keys, p.placed, err
}

func BenchmarkRequestRequiresAffinity(b *testing.B) {
	for _, tc := range []struct {
		name string
		req  *schemas.BifrostRequest
	}{
		{"chat", &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Input: []schemas.ChatMessage{{Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}, Params: &schemas.ChatParameters{}}}},
		{"responses", &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Input: []schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("hello")}}}, Params: &schemas.ResponsesParameters{}}}},
		{"continuation", &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_1")}}}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				RequestRequiresAffinity(nil, tc.req)
			}
		})
	}
}

func TestSessionKeyRejectedSkipsARateLimitedSibling(t *testing.T) {
	client, hits := threeKeySessionClient(t, map[string][]int{"a": {http.StatusUnauthorized}, "b": {http.StatusTooManyRequests}}, nil)
	if served := sessionChat(t, client); served != "Key C" {
		t.Fatalf("served by %q, want Key C", served)
	}
	if got := strings.Join(*hits, ","); got != "a,b,c" {
		t.Fatalf("upstream saw keys %s, want a,b,c", got)
	}
}

// The key pool filter, such as the circuit breaker's, still applies to the key a rejected
// session's request moves to.
func TestSessionKeyRejectedHonoursTheKeyPoolFilter(t *testing.T) {
	withoutB := func(_ *schemas.BifrostContext, _ schemas.ModelProvider, _ string, keys []schemas.Key) ([]schemas.Key, error) {
		kept := make([]schemas.Key, 0, len(keys))
		for _, k := range keys {
			if k.ID != "key-b" {
				kept = append(kept, k)
			}
		}
		return kept, nil
	}
	client, hits := threeKeySessionClient(t, map[string][]int{"a": {http.StatusUnauthorized}}, withoutB)
	if served := sessionChat(t, client); served != "Key C" {
		t.Fatalf("served by %q, want Key C", served)
	}
	if got := strings.Join(*hits, ","); got != "a,c" {
		t.Fatalf("upstream saw keys %s, want a,c", got)
	}
}

// When the key pool filter vetoes every sibling not yet tried, a rejected session's request goes
// back to a sibling it already tried that the filter admits, as a request without a session does,
// rather than failing with retries left.
func TestSessionKeyRejectedRetriesATriedSiblingTheFilterAdmits(t *testing.T) {
	withoutC := func(_ *schemas.BifrostContext, _ schemas.ModelProvider, _ string, keys []schemas.Key) ([]schemas.Key, error) {
		kept := make([]schemas.Key, 0, len(keys))
		for _, k := range keys {
			if k.ID != "key-c" {
				kept = append(kept, k)
			}
		}
		return kept, nil
	}
	client, hits := threeKeySessionClient(t, map[string][]int{"a": {http.StatusUnauthorized}, "b": {http.StatusTooManyRequests, http.StatusOK}}, withoutC)
	if served := sessionChat(t, client); served != "Key B" {
		t.Fatalf("served by %q, want Key B", served)
	}
	if got := strings.Join(*hits, ","); got != "a,b,b" {
		t.Fatalf("upstream saw keys %s, want a,b,b", got)
	}
}

// Once every sibling of a rejected session's key has been tried, the next attempt starts a new
// round over all of them, as a request without a session does, instead of returning to the same
// rate-limited sibling every time.
func TestSessionKeyRejectedStartsANewRoundOnceEverySiblingWasTried(t *testing.T) {
	client, hits := threeKeySessionClient(t, map[string][]int{
		"a": {http.StatusUnauthorized},
		"b": {http.StatusTooManyRequests},
		"c": {http.StatusTooManyRequests, http.StatusOK},
	}, nil)
	if served := sessionChat(t, client); served != "Key C" {
		t.Fatalf("served by %q, want Key C", served)
	}
	if got := strings.Join(*hits, ","); got != "a,b,c,b,c" {
		t.Fatalf("upstream saw keys %s, want a,b,c,b,c", got)
	}
}

// A realtime or WebSocket connection asks for one key up front. A session bound to a key gets
// that key, not the selector's pick from the rest of the pool behind it.
func TestSelectKeyForProviderRequestTypeKeepsTheSessionKey(t *testing.T) {
	client, _ := threeKeySessionClient(t, nil, nil)
	client.keySelector = func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
		return keys[len(keys)-1], nil // anything but the session's key-a, were the pool handed to it
	}
	key, err := client.SelectKeyForProviderRequestType(sessionCtx("s"), schemas.ChatCompletionRequest, schemas.OpenAI, "gpt-4")
	if err != nil || key.ID != "key-a" {
		t.Fatalf("got %q (err %v), want the session's key-a", key.ID, err)
	}
}

func sessionCtx(sessionID string) *schemas.BifrostContext {
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	if sessionID != "" {
		ctx.SetValue(schemas.BifrostContextKeySessionID, sessionID)
	}
	return ctx
}

// stubIdentity is the least an installing layer could settle: which key and user the request
// is attributed to. Everything else answers as unknown.
type stubIdentity struct {
	virtualKeyID string
	userID       string
}

func (i *stubIdentity) Credential() schemas.Credential { return schemas.Credential{} }
func (i *stubIdentity) Presented() bool                { return i.virtualKeyID != "" || i.userID != "" }
func (i *stubIdentity) User() *schemas.UserRef {
	if i.userID == "" {
		return nil
	}
	return &schemas.UserRef{ID: i.userID}
}
func (i *stubIdentity) VirtualKey() *schemas.EntityRef {
	if i.virtualKeyID == "" {
		return nil
	}
	return &schemas.EntityRef{ID: i.virtualKeyID}
}
func (i *stubIdentity) Teams() []schemas.EntityRef         { return nil }
func (i *stubIdentity) Customers() []schemas.EntityRef     { return nil }
func (i *stubIdentity) BusinessUnits() []schemas.EntityRef { return nil }
func (i *stubIdentity) Project() *schemas.EntityRef        { return nil }

// stubGrant carries only an identity, which is all session state reads.
type stubGrant struct {
	identity schemas.Identity
}

func (g *stubGrant) Identity() schemas.Identity          { return g.identity }
func (g *stubGrant) Access() schemas.Access              { return nil }
func (g *stubGrant) Limits() schemas.Limits              { return nil }
func (g *stubGrant) SetIdentity(i schemas.Identity) bool { g.identity = i; return i != nil }
func (g *stubGrant) SetAccess(schemas.Access) bool       { return false }
func (g *stubGrant) SetLimits(schemas.Limits) bool       { return false }

// attributed installs a grant whose identity names the given key and user on ctx.
func attributed(ctx *schemas.BifrostContext, virtualKeyID, userID string) *schemas.BifrostContext {
	ctx.SetGrant(&stubGrant{identity: &stubIdentity{virtualKeyID: virtualKeyID, userID: userID}})
	return ctx
}

var sessionTestPool = []schemas.Key{
	{ID: "key-a", Name: "Key A"},
	{ID: "key-b", Name: "Key B"},
	{ID: "key-c", Name: "Key C"},
}

func routeOf(provider schemas.ModelProvider, model string) schemas.Route {
	return schemas.Route{Provider: provider, Model: model}
}

func servedBy(route schemas.Route, keyID string, fallback bool) schemas.RouteOutcome {
	return schemas.RouteOutcome{Served: &route, KeyID: keyID, Fallback: fallback}
}

func testAffinity(kv schemas.KVStore) *sessionAffinity {
	return NewSessionAffinity(kv, NewDefaultLogger(schemas.LogLevelError)).(*sessionAffinity)
}

func enginesUsed(ctx *schemas.BifrostContext) []string {
	engines, _ := ctx.Value(schemas.BifrostContextKeyRoutingEnginesUsed).([]string)
	return engines
}

func trailMentions(ctx *schemas.BifrostContext, text string) bool {
	for _, entry := range ctx.GetRoutingEngineLogs() {
		if entry.Engine == schemas.RoutingEngineSessionAffinity && strings.Contains(entry.Message, text) {
			return true
		}
	}
	return false
}

// recordingAffinity answers what a test tells it and records what core asked.
type recordingAffinity struct {
	mu          sync.Mutex
	routeAnswer func(chain []schemas.Route) []schemas.Route
	routeCalls  int
	keyCalls    int
	requested   []schemas.Route
	outcomes    []schemas.RouteOutcome
}

func (r *recordingAffinity) ResolveRoute(_ *schemas.BifrostContext, _ schemas.Route, chain []schemas.Route) []schemas.Route {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.routeCalls++
	if r.routeAnswer != nil {
		return r.routeAnswer(chain)
	}
	return chain
}

func (r *recordingAffinity) ResolveKey(*schemas.BifrostContext, schemas.ModelProvider, string, []schemas.Key) (schemas.Key, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keyCalls++
	return schemas.Key{}, false
}

func (r *recordingAffinity) Observe(_ *schemas.BifrostContext, requested schemas.Route, outcome schemas.RouteOutcome) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requested = append(r.requested, requested)
	r.outcomes = append(r.outcomes, outcome)
}

func TestSessionStateKeyScopesBySessionAndIdentity(t *testing.T) {
	base := SessionStateKey(attributed(sessionCtx("session-1"), "vk-1", ""), SessionStateKindKey, "openai", "gpt-4o")
	if !strings.HasPrefix(base, "session:v2:key:") {
		t.Fatalf("key %q lacks the kind prefix", base)
	}
	if strings.Contains(base, "session-1") || strings.Contains(base, "vk-1") || strings.Contains(base, "gpt-4o") {
		t.Fatalf("key %q leaks a hashed part", base)
	}
	if base != SessionStateKey(attributed(sessionCtx("session-1"), "vk-1", ""), SessionStateKindKey, "openai", "gpt-4o") {
		t.Fatal("key is not deterministic")
	}

	variants := map[string]string{
		"other virtual key": SessionStateKey(attributed(sessionCtx("session-1"), "vk-2", ""), SessionStateKindKey, "openai", "gpt-4o"),
		"same id as a user": SessionStateKey(attributed(sessionCtx("session-1"), "", "vk-1"), SessionStateKindKey, "openai", "gpt-4o"),
		"key and user":      SessionStateKey(attributed(sessionCtx("session-1"), "vk-1", "u-1"), SessionStateKindKey, "openai", "gpt-4o"),
		"other session":     SessionStateKey(attributed(sessionCtx("session-2"), "vk-1", ""), SessionStateKindKey, "openai", "gpt-4o"),
		"other provider":    SessionStateKey(attributed(sessionCtx("session-1"), "vk-1", ""), SessionStateKindKey, "azure", "gpt-4o"),
		"other model":       SessionStateKey(attributed(sessionCtx("session-1"), "vk-1", ""), SessionStateKindKey, "openai", "gpt-4o-mini"),
		"route kind":        SessionStateKey(attributed(sessionCtx("session-1"), "vk-1", ""), SessionStateKindRoute, "openai", "gpt-4o"),
	}
	for name, v := range variants {
		if v == base {
			t.Fatalf("%s collides with the base key", name)
		}
	}

	// A request nothing governs, one whose grant has no identity, and one whose identity names
	// nothing all scope to the deployment and share a key.
	deployment := SessionStateKey(sessionCtx("session-1"), SessionStateKindKey, "openai", "gpt-4o")
	unsettled := sessionCtx("session-1")
	unsettled.SetGrant(&stubGrant{})
	if got := SessionStateKey(unsettled, SessionStateKindKey, "openai", "gpt-4o"); got != deployment {
		t.Fatal("a grant without identity should scope to the deployment")
	}
	if got := SessionStateKey(attributed(sessionCtx("session-1"), "", ""), SessionStateKindKey, "openai", "gpt-4o"); got != deployment {
		t.Fatal("an identity naming no key and no user should scope to the deployment")
	}
	if deployment == base {
		t.Fatal("deployment scope collides with a virtual key scope")
	}
	if SessionStateKey(nil, SessionStateKindKey, "openai", "gpt-4o") == "" {
		t.Fatal("nil context should still produce a key")
	}
}

func TestSessionTTLFromContext(t *testing.T) {
	if got := sessionTTLFromContext(nil); got != schemas.DefaultSessionStickyTTL {
		t.Fatalf("nil context TTL = %v, want the default", got)
	}
	if got := sessionTTLFromContext(sessionCtx("s")); got != schemas.DefaultSessionStickyTTL {
		t.Fatalf("unset TTL = %v, want the default", got)
	}
	ctx := sessionCtx("s")
	ctx.SetValue(schemas.BifrostContextKeySessionTTL, 3*time.Minute)
	if got := sessionTTLFromContext(ctx); got != 3*time.Minute {
		t.Fatalf("set TTL = %v, want 3m", got)
	}
	ctx.SetValue(schemas.BifrostContextKeySessionTTL, time.Duration(0))
	if got := sessionTTLFromContext(ctx); got != schemas.DefaultSessionStickyTTL {
		t.Fatalf("zero TTL = %v, want the default", got)
	}
}

func TestIsSessionAffinityActive(t *testing.T) {
	if schemas.IsSessionAffinityActive(nil) {
		t.Fatal("nil context takes part")
	}
	if schemas.IsSessionAffinityActive(sessionCtx("")) {
		t.Fatal("a request without a session takes part")
	}
	if !schemas.IsSessionAffinityActive(sessionCtx("s")) {
		t.Fatal("a request with a session and an unset switch does not take part")
	}
	ctx := sessionCtx("s")
	ctx.SetValue(schemas.BifrostContextKeySessionAffinity, false)
	if schemas.IsSessionAffinityActive(ctx) {
		t.Fatal("a request that switched affinity off takes part")
	}
	ctx.SetValue(schemas.BifrostContextKeySessionAffinity, true)
	if !schemas.IsSessionAffinityActive(ctx) {
		t.Fatal("a request that switched affinity on does not take part")
	}
}

func TestSessionAffinityResolveKeyReadsReplicatedBindings(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  string
	}{
		{"plain string", "key-b", "key-b"},
		{"json bytes", []byte(`"key-c"`), "key-c"},
		{"raw bytes", []byte("key-b"), "key-b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kv := newMockKVStore()
			ctx := sessionCtx("session-1")
			_ = kv.SetWithTTL(SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o"), tc.value, time.Minute)
			key, ok := testAffinity(kv).ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool)
			if !ok || key.ID != tc.want {
				t.Fatalf("got %q ok=%v, want the stored binding %q", key.ID, ok, tc.want)
			}
		})
	}

	// An empty stored value is no binding.
	kv := newMockKVStore()
	ctx := sessionCtx("session-1")
	_ = kv.SetWithTTL(SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o"), "", time.Minute)
	if _, ok := testAffinity(kv).ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("empty binding produced a key")
	}
}

func TestSessionAffinityBindsOnOutcomeThenReuses(t *testing.T) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	requested := routeOf("", "gpt-4o")
	served := routeOf(schemas.OpenAI, "gpt-4o")

	// Nothing bound yet: the pool builder gets no answer and nothing is written.
	ctx := sessionCtx("session-1")
	ctx.SetValue(schemas.BifrostContextKeySessionTTL, 5*time.Minute)
	if _, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("an unbound session got a key before anything served it")
	}
	if len(kv.data) != 0 {
		t.Fatalf("resolving wrote state: %v", kv.data)
	}

	// Served by key-b: the route and the key are bound with the request's TTL.
	a.Observe(ctx, requested, servedBy(served, "key-b", false))
	routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")
	keyKey := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
	if entry := kv.data[routeKey]; entry.value != "openai/gpt-4o" || entry.ttl != 5*time.Minute {
		t.Fatalf("route binding after first request: %+v", entry)
	}
	if entry := kv.data[keyKey]; entry.value != "key-b" || entry.ttl != 5*time.Minute {
		t.Fatalf("key binding after first request: %+v", entry)
	}

	// The next request reuses key-b and the trail says so.
	next := sessionCtx("session-1")
	next.SetValue(schemas.BifrostContextKeySessionTTL, 7*time.Minute)
	key, ok := a.ResolveKey(next, schemas.OpenAI, "gpt-4o", sessionTestPool)
	if !ok || key.ID != "key-b" {
		t.Fatalf("second request: got %q ok=%v, want key-b", key.ID, ok)
	}
	if !slices.Contains(enginesUsed(next), schemas.RoutingEngineSessionAffinity) || !trailMentions(next, "reused key Key B") {
		t.Fatalf("second request did not record the reuse: engines=%v", enginesUsed(next))
	}

	// Served again by the key it followed: the binding is refreshed, not replaced.
	a.Observe(next, requested, servedBy(served, "key-b", false))
	if entry := kv.data[keyKey]; entry.value != "key-b" || entry.ttl != 7*time.Minute {
		t.Fatalf("reuse did not refresh the key binding: %+v", entry)
	}

	// A fallback provider that served binds its own key, and does not take the route from a
	// request that followed no route binding.
	a.Observe(next, requested, servedBy(routeOf(schemas.Azure, "gpt-4o"), "az-1", true))
	if entry := kv.data[SessionStateKey(next, SessionStateKindKey, "azure", "gpt-4o")]; entry.value != "az-1" {
		t.Fatalf("fallback key binding: %+v", entry)
	}
	if entry := kv.data[routeKey]; entry.value != "openai/gpt-4o" {
		t.Fatalf("route binding overwritten by a request that followed none: %+v", entry)
	}
}

// A fallback picks its key without consulting the session, so a key binding its provider already
// held for the session is older than the key that just served there, and gives way to it.
func TestSessionAffinityFallbackReplacesAnOlderKeyBindingOnItsProvider(t *testing.T) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	requested := routeOf("", "gpt-4o")
	openai, azure := routeOf(schemas.OpenAI, "gpt-4o"), routeOf(schemas.Azure, "gpt-4o")

	// Earlier turns: openai served with key-a, then the session moved to azure on key-b.
	seed := sessionCtx("session-1")
	openaiKey := SessionStateKey(seed, SessionStateKindKey, "openai", "gpt-4o")
	azureKey := SessionStateKey(seed, SessionStateKindKey, "azure", "gpt-4o")
	routeKey := SessionStateKey(seed, SessionStateKindRoute, "", "gpt-4o")
	_ = kv.SetWithTTL(openaiKey, "key-a", time.Hour)
	_ = kv.SetWithTTL(azureKey, "key-b", time.Hour)
	_ = kv.SetWithTTL(routeKey, "azure/gpt-4o", time.Hour)

	// This turn follows azure and its key, azure fails on that key, and the openai fallback serves
	// on key-c, picked freely because a fallback attempt gets no key from the session.
	ctx := sessionCtx("session-1")
	if got := a.ResolveRoute(ctx, requested, []schemas.Route{openai, azure}); got[0] != azure {
		t.Fatalf("session did not follow azure: %v", got)
	}
	if key, ok := a.ResolveKey(ctx, schemas.Azure, "gpt-4o", sessionTestPool); !ok || key.ID != "key-b" {
		t.Fatalf("primary attempt: got %q ok=%v, want key-b", key.ID, ok)
	}
	ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
	if _, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("fallback attempt got a key from the session")
	}
	a.Observe(ctx, requested, servedBy(openai, "key-c", true))

	if entry := kv.data[routeKey]; entry.value != "openai/gpt-4o" {
		t.Fatalf("route binding after the fallback served: %+v, want openai/gpt-4o", entry)
	}
	if entry := kv.data[openaiKey]; entry.value != "key-c" {
		t.Fatalf("openai key binding after its fallback served on key-c: %+v, want key-c", entry)
	}
	// A served fallback updates its own placement without forgetting the primary's key.
	if entry := kv.data[azureKey]; entry.value != "key-b" {
		t.Fatalf("azure key binding was changed by another provider serving: %+v", entry)
	}
}

func TestSessionAffinityRebindsWhenBoundKeyLeavesThePool(t *testing.T) {
	kv := newMockKVStore()
	ctx := sessionCtx("session-1")
	stateKey := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
	_ = kv.SetWithTTL(stateKey, "key-gone", time.Minute)

	if _, ok := testAffinity(kv).ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("a binding to a key outside the pool produced a key")
	}
	if got, _ := SessionStateString(kv, stateKey); got != "key-gone" {
		t.Fatal("selection changed the binding before a replacement served")
	}
	testAffinity(kv).Observe(ctx, routeOf(schemas.OpenAI, "gpt-4o"), servedBy(routeOf(schemas.OpenAI, "gpt-4o"), "key-b", false))
	if got, _ := SessionStateString(kv, stateKey); got != "key-b" {
		t.Fatalf("served replacement did not bind: %q", got)
	}
	if !trailMentions(ctx, "no longer eligible") {
		t.Fatal("stale binding was not explained in the trail")
	}
}

func TestSessionAffinityResolveRoute(t *testing.T) {
	chain := []schemas.Route{routeOf(schemas.Groq, "openai/gpt-4o"), routeOf(schemas.OpenAI, "gpt-4o"), routeOf(schemas.Azure, "gpt-4o")}
	requested := routeOf("", "gpt-4o")
	bind := func(kv *mockKVStore, ctx *schemas.BifrostContext, value string) {
		_ = kv.SetWithTTL(SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o"), value, time.Minute)
	}

	t.Run("no binding leaves the chain", func(t *testing.T) {
		kv := newMockKVStore()
		ctx := sessionCtx("session-1")
		if got := testAffinity(kv).ResolveRoute(ctx, requested, chain); !slices.Equal(got, chain) {
			t.Fatalf("got %v, want the chain unchanged", got)
		}
		if _, recorded := ctx.Value(sessionAffinityResolvedKey).(sessionResolution); recorded {
			t.Fatal("nothing was followed, nothing should be recorded")
		}
	})

	t.Run("bound provider moves to the front and the rest keep their order", func(t *testing.T) {
		kv := newMockKVStore()
		ctx := sessionCtx("session-1")
		bind(kv, ctx, "azure/gpt-4o")
		got := testAffinity(kv).ResolveRoute(ctx, requested, chain)
		want := []schemas.Route{chain[2], chain[0], chain[1]}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
		if !slices.Contains(enginesUsed(ctx), schemas.RoutingEngineSessionAffinity) || !trailMentions(ctx, "Session stays on azure") {
			t.Fatalf("decision not recorded: engines=%v", enginesUsed(ctx))
		}
		if res, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution); res.route != "azure/gpt-4o" {
			t.Fatalf("followed route not recorded: %+v", res)
		}
	})

	// A binding names a route, provider and model together. A chain that offers the provider on
	// another model does not offer that route: a session served on azure/gpt-4o-old must not be
	// moved onto azure/gpt-4o just because both are azure, the routing decision stands instead.
	t.Run("a bound route whose model the chain does not offer is declined", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		bind(kv, ctx, "azure/gpt-4o-old")
		if got := a.ResolveRoute(ctx, requested, chain); !slices.Equal(got, chain) {
			t.Fatalf("got %v, want the chain unchanged", got)
		}
		if _, bound := kv.data[SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")]; !bound {
			t.Fatal("selection deleted a binding before a replacement served")
		}
		if !trailMentions(ctx, "cannot use") {
			t.Fatal("the dropped binding was not explained in the trail")
		}
		if recorded, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution); recorded.route != "" {
			t.Fatal("a binding outside the chain was recorded as followed")
		}
	})

	t.Run("bound provider already first is left alone but still reported", func(t *testing.T) {
		kv := newMockKVStore()
		ctx := sessionCtx("session-1")
		bind(kv, ctx, "groq/openai/gpt-4o")
		if got := testAffinity(kv).ResolveRoute(ctx, requested, chain); !slices.Equal(got, chain) {
			t.Fatalf("got %v, want the chain unchanged", got)
		}
		// Agreeing with routing is a decision the session made, and a trail that omitted it could
		// not be told apart from one where the session was never consulted.
		if !slices.Contains(enginesUsed(ctx), schemas.RoutingEngineSessionAffinity) || !trailMentions(ctx, "which routing also proposed") {
			t.Fatalf("agreement not recorded: engines=%v", enginesUsed(ctx))
		}
		if res, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution); res.route != "groq/openai/gpt-4o" {
			t.Fatalf("followed route not recorded: %+v", res)
		}
	})

	t.Run("bound provider the request cannot use is replaced only after serving", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		bind(kv, ctx, "anthropic/claude-sonnet")
		if got := a.ResolveRoute(ctx, requested, chain); !slices.Equal(got, chain) {
			t.Fatalf("got %v, want the chain unchanged", got)
		}
		if !trailMentions(ctx, "cannot use") {
			t.Fatal("stale binding was not explained in the trail")
		}
		// Refusing a stale binding is a decision, so it is listed among the engines used: a trail
		// entry attributed to an engine the request does not record cannot be filtered for.
		if !slices.Contains(enginesUsed(ctx), schemas.RoutingEngineSessionAffinity) {
			t.Fatalf("refusing a stale binding was not counted as a session decision: engines=%v", enginesUsed(ctx))
		}
		if recorded, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution); recorded.route != "" {
			t.Fatal("a binding outside the chain was recorded as followed")
		}
		routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")
		if _, present := kv.data[routeKey]; !present {
			t.Fatal("selection deleted a binding before a replacement served")
		}
		// The request that then serves binds the session afresh, so it converges there.
		a.Observe(ctx, requested, servedBy(routeOf(schemas.OpenAI, "gpt-4o"), "oa-1", false))
		if entry := kv.data[routeKey]; entry.value != "openai/gpt-4o" {
			t.Fatalf("session did not rebind to what served: %+v", entry)
		}
	})

	t.Run("a binding that cannot be read is replaced when another route serves", func(t *testing.T) {
		for _, unreadable := range []struct{ name, value string }{
			{"no separator between provider and model", "azure"},
			{"no provider", "/gpt-4o"},
		} {
			t.Run(unreadable.name, func(t *testing.T) {
				kv := newMockKVStore()
				a := testAffinity(kv)
				ctx := sessionCtx("session-1")
				bind(kv, ctx, unreadable.value)
				if got := a.ResolveRoute(ctx, requested, chain); !slices.Equal(got, chain) {
					t.Fatalf("got %v, want the chain unchanged", got)
				}
				if recorded, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution); recorded.route != "" {
					t.Fatal("a binding that names no route was recorded as followed")
				}
				// Nothing was decided and nothing is said, at either level: a binding that names no
				// route is dropped as corrupt, not refused on the request's behalf.
				if len(ctx.GetRoutingEngineLogs()) != 0 || slices.Contains(enginesUsed(ctx), schemas.RoutingEngineSessionAffinity) {
					t.Fatalf("an unreadable binding was reported as a decision: engines=%v trail=%v", enginesUsed(ctx), ctx.GetRoutingEngineLogs())
				}
				routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")
				if _, present := kv.data[routeKey]; !present {
					t.Fatal("selection changed an unreadable binding before success")
				}
				// Success replaces only the unreadable generation this request saw.
				a.Observe(ctx, requested, servedBy(routeOf(schemas.OpenAI, "gpt-4o"), "oa-1", false))
				if entry := kv.data[routeKey]; entry.value != "openai/gpt-4o" {
					t.Fatalf("session did not rebind to what served: %+v", entry)
				}
			})
		}
	})

	t.Run("empty chain, nil policy and no store leave the chain", func(t *testing.T) {
		kv := newMockKVStore()
		bind(kv, sessionCtx("session-1"), "azure/gpt-4o")
		if got := testAffinity(kv).ResolveRoute(sessionCtx("session-1"), requested, nil); got != nil {
			t.Fatalf("empty chain: got %v", got)
		}
		var none *sessionAffinity
		if got := none.ResolveRoute(sessionCtx("session-1"), requested, chain); !slices.Equal(got, chain) {
			t.Fatalf("nil policy: got %v", got)
		}
		if got := testAffinity(nil).ResolveRoute(sessionCtx("session-1"), requested, chain); !slices.Equal(got, chain) {
			t.Fatalf("no store: got %v", got)
		}
	})
}

func TestSessionAffinityObserveRoute(t *testing.T) {
	chain := []schemas.Route{routeOf(schemas.OpenAI, "gpt-4o"), routeOf(schemas.Azure, "gpt-4o")}
	requested := routeOf("", "gpt-4o")
	routeKeyOf := func(ctx *schemas.BifrostContext) string {
		return SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")
	}

	t.Run("a followed route that served is refreshed", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		_ = kv.SetWithTTL(routeKeyOf(ctx), "azure/gpt-4o", time.Minute)
		ctx.SetValue(schemas.BifrostContextKeySessionTTL, 9*time.Minute)
		a.ResolveRoute(ctx, requested, chain)
		a.Observe(ctx, requested, servedBy(routeOf(schemas.Azure, "gpt-4o"), "az-1", false))
		if entry := kv.data[routeKeyOf(ctx)]; entry.value != "azure/gpt-4o" || entry.ttl != 9*time.Minute {
			t.Fatalf("route binding after reuse: %+v", entry)
		}
	})

	t.Run("a fallback that served moves the route", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		_ = kv.SetWithTTL(routeKeyOf(ctx), "azure/gpt-4o", time.Minute)
		a.ResolveRoute(ctx, requested, chain)
		a.Observe(ctx, requested, servedBy(routeOf(schemas.OpenAI, "gpt-4o"), "oa-1", true))
		if entry := kv.data[routeKeyOf(ctx)]; entry.value != "openai/gpt-4o" {
			t.Fatalf("route binding after a fallback served: %+v", entry)
		}
	})

	t.Run("a request that followed no route binding does not overwrite one", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		_ = kv.SetWithTTL(routeKeyOf(ctx), "azure/gpt-4o", time.Minute)
		a.Observe(ctx, requested, servedBy(routeOf(schemas.OpenAI, "gpt-4o"), "oa-1", false))
		if entry := kv.data[routeKeyOf(ctx)]; entry.value != "azure/gpt-4o" {
			t.Fatalf("route binding overwritten: %+v", entry)
		}
	})

	t.Run("a failure that followed nothing writes nothing", func(t *testing.T) {
		kv := newMockKVStore()
		ctx := sessionCtx("session-1")
		testAffinity(kv).Observe(ctx, requested, schemas.RouteOutcome{Err: &schemas.BifrostError{}})
		if len(kv.data) != 0 {
			t.Fatalf("a failure wrote state: %v", kv.data)
		}
	})

	t.Run("a served route without a key binds only the route", func(t *testing.T) {
		kv := newMockKVStore()
		ctx := sessionCtx("session-1")
		testAffinity(kv).Observe(ctx, requested, servedBy(routeOf(schemas.OpenAI, "gpt-4o"), "", false))
		if len(kv.data) != 1 {
			t.Fatalf("a served route without a key should bind only the route: %v", kv.data)
		}
	})

	// Only the first route is tried with the caller's direct key, so a fallback that served such a
	// request served on the gateway's keys and says nothing about where the caller's key works.
	directKeyServedBy := func(route schemas.Route, keyID string, fallback bool) schemas.RouteOutcome {
		outcome := servedBy(route, keyID, fallback)
		outcome.DirectKey = true
		return outcome
	}

	t.Run("a fallback that served a direct-key request binds no route", func(t *testing.T) {
		kv := newMockKVStore()
		ctx := sessionCtx("session-1")
		testAffinity(kv).Observe(ctx, requested, directKeyServedBy(routeOf(schemas.Azure, "gpt-4o"), "az-1", true))
		if entry, bound := kv.data[routeKeyOf(ctx)]; bound {
			t.Fatalf("the session was bound to a fallback that served without the caller's key: %+v", entry)
		}
		// The key the fallback served with is still bound on its own provider.
		if entry := kv.data[SessionStateKey(ctx, SessionStateKindKey, string(schemas.Azure), "gpt-4o")]; entry.value != "az-1" {
			t.Fatalf("key binding on the fallback provider: %+v, want az-1", entry)
		}
		if !trailMentions(ctx, "without the caller's own key") {
			t.Fatalf("the trail does not say why the session stayed unbound: %v", ctx.GetRoutingEngineLogs())
		}
		if !slices.Contains(enginesUsed(ctx), schemas.RoutingEngineSessionAffinity) {
			t.Fatalf("the trail entry is attributed to an engine the request does not list: %v", enginesUsed(ctx))
		}
	})

	t.Run("a fallback that served a direct-key request keeps the route it followed", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		_ = kv.SetWithTTL(routeKeyOf(ctx), "azure/gpt-4o", time.Minute)
		a.ResolveRoute(ctx, requested, chain)
		a.Observe(ctx, requested, directKeyServedBy(routeOf(schemas.OpenAI, "gpt-4o"), "oa-1", true))
		if entry := kv.data[routeKeyOf(ctx)]; entry.value != "azure/gpt-4o" {
			t.Fatalf("route binding changed after a fallback served without the caller's key: %+v", entry)
		}
	})

	t.Run("a direct-key request served by its first route binds it", func(t *testing.T) {
		kv := newMockKVStore()
		ctx := sessionCtx("session-1")
		testAffinity(kv).Observe(ctx, requested, directKeyServedBy(routeOf(schemas.OpenAI, "gpt-4o"), "", false))
		if entry := kv.data[routeKeyOf(ctx)]; entry.value != "openai/gpt-4o" {
			t.Fatalf("route binding after the caller's key served: %+v", entry)
		}
	})
}

// A failure cannot establish that stored state moved or became portable. Only a served
// replacement updates an observed generation; unsuccessful requests leave known placement intact.
func TestSessionAffinityFailureKeepsKnownPlacement(t *testing.T) {
	requested := routeOf("", "gpt-4o")
	chain := []schemas.Route{routeOf(schemas.OpenAI, "gpt-4o"), routeOf(schemas.Azure, "gpt-4o")}
	failed := schemas.RouteOutcome{Err: &schemas.BifrostError{}}
	keys := func(ctx *schemas.BifrostContext) (route, openaiKey, azureKey string) {
		return SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o"),
			SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o"),
			SessionStateKey(ctx, SessionStateKindKey, "azure", "gpt-4o")
	}

	t.Run("a failed request keeps the route and the key it followed", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		route, openaiKey, azureKey := keys(ctx)
		_ = kv.SetWithTTL(route, "openai/gpt-4o", time.Minute)
		_ = kv.SetWithTTL(openaiKey, "key-b", time.Minute)
		_ = kv.SetWithTTL(azureKey, "az-1", time.Minute)
		a.ResolveRoute(ctx, requested, chain)
		if key, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool); !ok || key.ID != "key-b" {
			t.Fatalf("setup: the session did not follow key-b: %q ok=%v", key.ID, ok)
		}
		a.Observe(ctx, requested, failed)
		if entry := kv.data[route]; entry.value != "openai/gpt-4o" {
			t.Fatalf("failure changed the known route binding: %+v", entry)
		}
		if entry := kv.data[openaiKey]; entry.value != "key-b" {
			t.Fatalf("failure changed the known key binding: %+v", entry)
		}
		if entry := kv.data[azureKey]; entry.value != "az-1" {
			t.Fatalf("a key binding the request never followed was touched: %+v", entry)
		}
		if !trailMentions(ctx, "keeps its known provider and key") {
			t.Fatalf("keeping known placement left no trace in the trail: %v", ctx.GetRoutingEngineLogs())
		}
	})

	// Neither cancellation nor a deadline proves that a different key can read the session.
	t.Run("cancellation and timeout keep the known placement", func(t *testing.T) {
		for _, errType := range []string{schemas.RequestCancelled, schemas.RequestTimedOut} {
			kv := newMockKVStore()
			a := testAffinity(kv)
			ctx := sessionCtx("session-1")
			route, openaiKey, _ := keys(ctx)
			_ = kv.SetWithTTL(route, "openai/gpt-4o", time.Minute)
			_ = kv.SetWithTTL(openaiKey, "key-b", time.Minute)
			a.ResolveRoute(ctx, requested, chain)
			if key, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool); !ok || key.ID != "key-b" {
				t.Fatalf("setup: the session did not follow key-b: %q ok=%v", key.ID, ok)
			}
			a.Observe(ctx, requested, schemas.RouteOutcome{Err: &schemas.BifrostError{Error: &schemas.ErrorField{Type: &errType}}})
			if entry, found := kv.data[route]; !found || entry.value != "openai/gpt-4o" {
				t.Fatalf("%s changed the known route binding: %+v", errType, entry)
			}
			if entry, found := kv.data[openaiKey]; !found || entry.value != "key-b" {
				t.Fatalf("%s changed the known key binding: %+v", errType, entry)
			}
		}
	})

	t.Run("a failed request that followed nothing leaves bindings alone", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		route, openaiKey, _ := keys(ctx)
		_ = kv.SetWithTTL(route, "openai/gpt-4o", time.Minute)
		_ = kv.SetWithTTL(openaiKey, "key-b", time.Minute)
		// The caller named its provider and pinned its key, so neither binding
		// was consulted by selection.
		named := routeOf(schemas.OpenAI, "gpt-4o")
		a.ResolveRoute(ctx, named, chain[:1])
		a.Observe(ctx, named, failed)
		if entry := kv.data[route]; entry.value != "openai/gpt-4o" {
			t.Fatalf("route binding touched by a request that never followed it: %+v", entry)
		}
		if entry := kv.data[openaiKey]; entry.value != "key-b" {
			t.Fatalf("key binding touched by a request that never followed it: %+v", entry)
		}
	})

	t.Run("a fallback that served keeps the primary key and binds its own", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		route, openaiKey, azureKey := keys(ctx)
		_ = kv.SetWithTTL(route, "openai/gpt-4o", time.Minute)
		_ = kv.SetWithTTL(openaiKey, "key-b", time.Minute)
		a.ResolveRoute(ctx, requested, chain)
		a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool)
		a.Observe(ctx, requested, servedBy(routeOf(schemas.Azure, "gpt-4o"), "az-1", true))
		if entry := kv.data[openaiKey]; entry.value != "key-b" {
			t.Fatalf("the fallback changed the primary key binding: %+v", entry)
		}
		if entry := kv.data[azureKey]; entry.value != "az-1" {
			t.Fatalf("the fallback's key was not bound: %+v", entry)
		}
		if entry := kv.data[route]; entry.value != "azure/gpt-4o" {
			t.Fatalf("the route did not move to the fallback that served: %+v", entry)
		}
	})

	t.Run("a failed request that followed only the route keeps a key binding it never used", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		route, openaiKey, _ := keys(ctx)
		_ = kv.SetWithTTL(route, "openai/gpt-4o", time.Minute)
		_ = kv.SetWithTTL(openaiKey, "key-b", time.Minute)
		// The route was followed; the key was decided by a pin, so ResolveKey was never asked.
		a.ResolveRoute(ctx, requested, chain)
		a.Observe(ctx, requested, failed)
		if entry := kv.data[route]; entry.value != "openai/gpt-4o" {
			t.Fatalf("failure changed the route binding: %+v", entry)
		}
		if entry := kv.data[openaiKey]; entry.value != "key-b" {
			t.Fatalf("a key binding a pinned request never consulted was touched: %+v", entry)
		}
	})
}

func TestSessionAffinityResolveKeyDeclines(t *testing.T) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	bound := sessionCtx("session-1")
	_ = kv.SetWithTTL(SessionStateKey(bound, SessionStateKindKey, "openai", "gpt-4o"), "key-a", time.Minute)

	if _, ok := a.ResolveKey(nil, schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("nil context got a key")
	}
	if key, ok := a.ResolveKey(sessionCtx("session-1"), schemas.OpenAI, "gpt-4o", sessionTestPool[:1]); !ok || key.ID != "key-a" {
		t.Fatal("the remaining eligible key did not report its existing binding")
	}
	fallback := sessionCtx("session-1")
	fallback.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
	if _, ok := a.ResolveKey(fallback, schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("fallback attempt got a key")
	}
	if key, ok := a.ResolveKey(sessionCtx("session-1"), schemas.OpenAI, "gpt-4o", sessionTestPool); !ok || key.ID != "key-a" {
		t.Fatalf("bound session: got %q ok=%v, want key-a", key.ID, ok)
	}
	var none *sessionAffinity
	if _, ok := none.ResolveKey(sessionCtx("session-1"), schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("nil policy got a key")
	}
	if _, ok := testAffinity(nil).ResolveKey(sessionCtx("session-1"), schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
		t.Fatal("policy without a store got a key")
	}
}

func TestSessionAffinityConcurrentFirstRequestsConverge(t *testing.T) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	requested := routeOf("", "gpt-4o")
	served := routeOf(schemas.OpenAI, "gpt-4o")

	// Eight first requests of one session resolve before any of them is served: none finds a
	// binding, and each is then served by whatever key selection gave it.
	contexts := make([]*schemas.BifrostContext, 8)
	for i := range contexts {
		contexts[i] = sessionCtx("session-1")
		if _, ok := a.ResolveKey(contexts[i], schemas.OpenAI, "gpt-4o", sessionTestPool); ok {
			t.Fatal("a first request found a binding")
		}
	}
	var wg sync.WaitGroup
	for i, ctx := range contexts {
		wg.Add(1)
		go func(i int, ctx *schemas.BifrostContext) {
			defer wg.Done()
			a.Observe(ctx, requested, servedBy(served, sessionTestPool[i%len(sessionTestPool)].ID, false))
		}(i, ctx)
	}
	wg.Wait()

	bound, _ := kv.data[SessionStateKey(sessionCtx("session-1"), SessionStateKindKey, "openai", "gpt-4o")].value.(string)
	if bound == "" {
		t.Fatal("no key binding after eight served requests")
	}
	key, ok := a.ResolveKey(sessionCtx("session-1"), schemas.OpenAI, "gpt-4o", sessionTestPool)
	if !ok || key.ID != bound {
		t.Fatalf("session resolves to %q ok=%v, want the first bound key %q", key.ID, ok, bound)
	}
}

func TestSessionAffinityScopesSessionsByCaller(t *testing.T) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	requested := routeOf("", "gpt-4o")
	served := routeOf(schemas.OpenAI, "gpt-4o")
	a.Observe(attributed(sessionCtx("shared-session"), "vk-a", ""), requested, servedBy(served, "key-a", false))
	a.Observe(attributed(sessionCtx("shared-session"), "vk-b", ""), requested, servedBy(served, "key-b", false))
	if len(kv.data) != 4 {
		t.Fatalf("two callers sharing a session id should hold two route and two key bindings, got %d", len(kv.data))
	}
	if key, ok := a.ResolveKey(attributed(sessionCtx("shared-session"), "vk-b", ""), schemas.OpenAI, "gpt-4o", sessionTestPool); !ok || key.ID != "key-b" {
		t.Fatalf("caller b resolves to %q ok=%v, want its own key-b", key.ID, ok)
	}
}

func TestResolveSessionRouteAppliesTheAnswer(t *testing.T) {
	reverse := func(chain []schemas.Route) []schemas.Route {
		out := slices.Clone(chain)
		slices.Reverse(out)
		return out
	}
	newRequest := func(provider schemas.ModelProvider) *schemas.BifrostRequest {
		req := &schemas.BifrostRequest{
			RequestType: schemas.ChatCompletionRequest,
			ChatRequest: &schemas.BifrostChatRequest{Provider: provider, Model: "gpt-4o"},
		}
		req.SetFallbacks([]schemas.Fallback{{Provider: schemas.Azure, Model: "gpt-4o"}, {Provider: schemas.Groq, Model: "openai/gpt-4o"}})
		return req
	}
	setup := func(t *testing.T, answer func([]schemas.Route) []schemas.Route) (*Bifrost, *recordingAffinity) {
		t.Helper()
		fake := &recordingAffinity{routeAnswer: answer}
		client, err := Init(context.Background(), schemas.BifrostConfig{
			Account:         NewMockAccount(),
			Logger:          NewDefaultLogger(schemas.LogLevelError),
			SessionAffinity: fake,
		})
		if err != nil {
			t.Fatalf("Init: %v", err)
		}
		t.Cleanup(client.Shutdown)
		return client, fake
	}

	t.Run("the answer becomes primary and fallbacks", func(t *testing.T) {
		client, fake := setup(t, reverse)
		req := newRequest(schemas.OpenAI)
		client.resolveSessionRoute(sessionCtx("s"), routeOf("", "gpt-4o"), req)
		provider, model, fallbacks := req.GetRequestFields()
		if provider != schemas.Groq || model != "openai/gpt-4o" {
			t.Fatalf("primary = %s/%s, want groq/openai/gpt-4o", provider, model)
		}
		want := []schemas.Fallback{{Provider: schemas.Azure, Model: "gpt-4o"}, {Provider: schemas.OpenAI, Model: "gpt-4o"}}
		if !slices.Equal(fallbacks, want) {
			t.Fatalf("fallbacks = %v, want %v", fallbacks, want)
		}
		if fake.routeCalls != 1 {
			t.Fatalf("ResolveRoute called %d times, want 1", fake.routeCalls)
		}
	})

	t.Run("a reordered inferred chain stays inferred", func(t *testing.T) {
		client, _ := setup(t, reverse)
		req := newRequest(schemas.OpenAI)
		req.SetFallbacks([]schemas.Fallback{{Provider: schemas.Azure, Model: "gpt-4o", Inferred: true}, {Provider: schemas.Groq, Model: "openai/gpt-4o", Inferred: true}})
		client.resolveSessionRoute(sessionCtx("s"), routeOf("", "gpt-4o"), req)
		_, _, fallbacks := req.GetRequestFields()
		want := []schemas.Fallback{{Provider: schemas.Azure, Model: "gpt-4o", Inferred: true}, {Provider: schemas.OpenAI, Model: "gpt-4o", Inferred: true}}
		if !slices.Equal(fallbacks, want) {
			t.Fatalf("fallbacks = %v, want %v", fallbacks, want)
		}
	})

	t.Run("the same chain, or no answer, leaves the request untouched", func(t *testing.T) {
		for name, answer := range map[string]func([]schemas.Route) []schemas.Route{
			"same":  nil,
			"empty": func([]schemas.Route) []schemas.Route { return nil },
		} {
			client, _ := setup(t, answer)
			req := newRequest(schemas.OpenAI)
			before, beforeModel, beforeFallbacks := req.GetRequestFields()
			client.resolveSessionRoute(sessionCtx("s"), routeOf("", "gpt-4o"), req)
			provider, model, fallbacks := req.GetRequestFields()
			if provider != before || model != beforeModel || !slices.Equal(fallbacks, beforeFallbacks) {
				t.Fatalf("%s: request changed to %s/%s %v", name, provider, model, fallbacks)
			}
		}
	})

	t.Run("a request no hook could route is not offered", func(t *testing.T) {
		client, fake := setup(t, reverse)
		client.resolveSessionRoute(sessionCtx("s"), routeOf("", "gpt-4o"), newRequest(""))
		if fake.routeCalls != 0 {
			t.Fatal("ResolveRoute was asked about a request with no provider")
		}
	})

	t.Run("a request that takes no part is not offered", func(t *testing.T) {
		client, fake := setup(t, reverse)
		off := sessionCtx("s")
		off.SetValue(schemas.BifrostContextKeySessionAffinity, false)
		noSession := sessionCtx("")
		for _, ctx := range []*schemas.BifrostContext{noSession, off} {
			req := newRequest(schemas.OpenAI)
			client.resolveSessionRoute(ctx, routeOf("", "gpt-4o"), req)
			if provider, _, _ := req.GetRequestFields(); provider != schemas.OpenAI {
				t.Fatalf("request changed to %s", provider)
			}
		}
		if fake.routeCalls != 0 {
			t.Fatal("ResolveRoute was asked about a request that takes no part")
		}
		// A request that carries a session and switched affinity off says so, because its session
		// id is on the log record and silence would read as affinity having had nothing to add.
		if !trailMentions(off, "asked not to follow") {
			t.Fatal("a request that switched affinity off did not say so in the trail")
		}
		// One with no session at all has nothing to explain.
		if len(noSession.GetRoutingEngineLogs()) != 0 {
			t.Fatalf("a request with no session wrote a trail: %v", noSession.GetRoutingEngineLogs())
		}
	})
}

// TestResolveSessionRouteMovesKeyPinsWithTheirRoutes pins the bug where a routing rule's key
// pin stayed on the request when the session moved the primary to another provider: a Vertex
// key looked up among Anthropic's keys can only fail, and the attempt died with "no supported
// key found" before Anthropic was ever called. A pin belongs to the route it was decided for,
// so it follows that route wherever the session puts it in the chain, and a fallback the
// session promotes brings its own pin along.
func TestResolveSessionRouteMovesKeyPinsWithTheirRoutes(t *testing.T) {
	const vertexPin, anthropicPin = "vertex-key-id", "anthropic-key-id"
	reverse := func(chain []schemas.Route) []schemas.Route {
		out := slices.Clone(chain)
		slices.Reverse(out)
		return out
	}
	newRequest := func(fallbackPin string) *schemas.BifrostRequest {
		req := &schemas.BifrostRequest{
			RequestType: schemas.ChatCompletionRequest,
			ChatRequest: &schemas.BifrostChatRequest{Provider: schemas.Vertex, Model: "claude-opus-5"},
		}
		req.SetFallbacks([]schemas.Fallback{{Provider: schemas.Anthropic, Model: "claude-opus-5", KeyID: fallbackPin}})
		return req
	}
	setup := func(t *testing.T, answer func([]schemas.Route) []schemas.Route) *Bifrost {
		t.Helper()
		client, err := Init(context.Background(), schemas.BifrostConfig{
			Account:         NewMockAccount(),
			Logger:          NewDefaultLogger(schemas.LogLevelError),
			SessionAffinity: &recordingAffinity{routeAnswer: answer},
		})
		if err != nil {
			t.Fatalf("Init: %v", err)
		}
		t.Cleanup(client.Shutdown)
		return client
	}
	// pinned is a context as RunPreRequestHooks leaves it once a rule pinned a key for the
	// primary: the routing pin recorded, and committed into the api-key-id key selection reads.
	pinned := func() *schemas.BifrostContext {
		ctx := sessionCtx("s")
		ctx.SetValue(schemas.BifrostContextKeyRoutingPinnedAPIKeyID, vertexPin)
		ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, vertexPin)
		return ctx
	}
	// primaryPin is the pin the primary attempt will read, checking that the routing pin and
	// the committed api-key-id never disagree.
	primaryPin := func(t *testing.T, ctx *schemas.BifrostContext) string {
		t.Helper()
		routing, _ := ctx.Value(schemas.BifrostContextKeyRoutingPinnedAPIKeyID).(string)
		apiKey, _ := ctx.Value(schemas.BifrostContextKeyAPIKeyID).(string)
		if routing != apiKey {
			t.Fatalf("routing pin %q and api-key-id %q disagree", routing, apiKey)
		}
		return apiKey
	}
	fallbacksOf := func(req *schemas.BifrostRequest) []schemas.Fallback {
		_, _, fallbacks := req.GetRequestFields()
		return fallbacks
	}

	t.Run("the primary's pin follows it when the session demotes it to a fallback", func(t *testing.T) {
		client := setup(t, reverse)
		ctx := pinned()
		req := newRequest("")
		client.resolveSessionRoute(ctx, routeOf("", "claude-opus-5"), req)
		if provider, _, _ := req.GetRequestFields(); provider != schemas.Anthropic {
			t.Fatalf("primary = %s, want anthropic", provider)
		}
		if pin := primaryPin(t, ctx); pin != "" {
			t.Fatalf("the moved primary still reads pin %q, which names a vertex key", pin)
		}
		want := []schemas.Fallback{{Provider: schemas.Vertex, Model: "claude-opus-5", KeyID: vertexPin}}
		if got := fallbacksOf(req); !slices.Equal(got, want) {
			t.Fatalf("fallbacks = %+v, want the demoted vertex route carrying its pin %+v", got, want)
		}
		if !trailMentions(ctx, "pinned") {
			t.Fatalf("moving the pin left no trace in the trail: %v", ctx.GetRoutingEngineLogs())
		}
	})

	t.Run("a promoted fallback's own pin becomes the primary pin", func(t *testing.T) {
		client := setup(t, reverse)
		ctx := pinned()
		req := newRequest(anthropicPin)
		client.resolveSessionRoute(ctx, routeOf("", "claude-opus-5"), req)
		if pin := primaryPin(t, ctx); pin != anthropicPin {
			t.Fatalf("primary pin = %q, want the promoted route's own %q", pin, anthropicPin)
		}
		want := []schemas.Fallback{{Provider: schemas.Vertex, Model: "claude-opus-5", KeyID: vertexPin}}
		if got := fallbacksOf(req); !slices.Equal(got, want) {
			t.Fatalf("fallbacks = %+v, want %+v", got, want)
		}
	})

	t.Run("an unpinned primary demoted behind a pinned fallback claims no pin of its own", func(t *testing.T) {
		client := setup(t, reverse)
		ctx := sessionCtx("s")
		req := newRequest(anthropicPin)
		client.resolveSessionRoute(ctx, routeOf("", "claude-opus-5"), req)
		if pin := primaryPin(t, ctx); pin != anthropicPin {
			t.Fatalf("primary pin = %q, want the promoted route's own %q", pin, anthropicPin)
		}
		want := []schemas.Fallback{{Provider: schemas.Vertex, Model: "claude-opus-5"}}
		if got := fallbacksOf(req); !slices.Equal(got, want) {
			t.Fatalf("fallbacks = %+v, want the demoted vertex route with no pin %+v", got, want)
		}
		if trailMentions(ctx, "applies if") {
			t.Fatalf("the trail claims a pin for vertex that the rule never set: %v", ctx.GetRoutingEngineLogs())
		}
	})

	t.Run("pins stay where they are when the session agrees with routing", func(t *testing.T) {
		for name, answer := range map[string]func([]schemas.Route) []schemas.Route{
			"same":  nil,
			"empty": func([]schemas.Route) []schemas.Route { return nil },
		} {
			client := setup(t, answer)
			ctx := pinned()
			req := newRequest(anthropicPin)
			client.resolveSessionRoute(ctx, routeOf("", "claude-opus-5"), req)
			if pin := primaryPin(t, ctx); pin != vertexPin {
				t.Fatalf("%s: primary pin = %q, want %q untouched", name, pin, vertexPin)
			}
			want := []schemas.Fallback{{Provider: schemas.Anthropic, Model: "claude-opus-5", KeyID: anthropicPin}}
			if got := fallbacksOf(req); !slices.Equal(got, want) {
				t.Fatalf("%s: fallbacks = %+v, want %+v untouched", name, got, want)
			}
			if trailMentions(ctx, "pinned") {
				t.Fatalf("%s: the trail claims a pin moved: %v", name, ctx.GetRoutingEngineLogs())
			}
		}
	})

	// A key the caller pinned belongs to one provider. When that provider heads the chain, the
	// request names it as firmly as a provider-prefixed model does, so the session does not reorder
	// the chain away from it. Moving it used to leave the pin on a provider that has no such key, so
	// that attempt failed at key selection and the fallback ran without the pin.
	withCallerKeys := func(t *testing.T, client *Bifrost) {
		t.Helper()
		account := client.account.(*MockAccount)
		account.SetKeysForProvider(schemas.Vertex, []schemas.Key{{ID: "caller-key", Name: "caller-name", Value: *schemas.NewSecretVar("sk-vertex"), Weight: 1}})
		account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{{ID: "anthropic-caller-key", Name: "anthropic-caller-name", Value: *schemas.NewSecretVar("sk-anthropic"), Weight: 1}})
	}
	for _, tc := range []struct {
		name  string
		key   schemas.BifrostContextKey
		value string
	}{
		{"a caller's key id on the head provider", schemas.BifrostContextKeyAPIKeyID, "caller-key"},
		{"a caller's key name on the head provider", schemas.BifrostContextKeyAPIKeyName, "caller-name"},
	} {
		t.Run(tc.name+" keeps the chain where it is", func(t *testing.T) {
			client := setup(t, reverse)
			withCallerKeys(t, client)
			ctx := sessionCtx("s")
			ctx.SetValue(tc.key, tc.value)
			req := newRequest("")
			client.resolveSessionRoute(ctx, routeOf("", "claude-opus-5"), req)
			if provider, _, _ := req.GetRequestFields(); provider != schemas.Vertex {
				t.Fatalf("primary = %s, want vertex: the session must not move a request the caller pinned to a vertex key", provider)
			}
			want := []schemas.Fallback{{Provider: schemas.Anthropic, Model: "claude-opus-5"}}
			if got := fallbacksOf(req); !slices.Equal(got, want) {
				t.Fatalf("fallbacks = %+v, want %+v untouched", got, want)
			}
			if v, _ := ctx.Value(tc.key).(string); v != tc.value {
				t.Fatalf("the caller's own pin became %q, want %q", v, tc.value)
			}
			if !trailMentions(ctx, "caller") {
				t.Fatalf("the trail does not say why the session left the chain alone: %v", ctx.GetRoutingEngineLogs())
			}
		})
	}

	// A pin on a key the head provider does not hold says nothing about the head, and the session
	// may well be moving the request to the provider that holds it. A direct key names no provider
	// at all, so it leaves the session to decide too.
	for _, tc := range []struct {
		name string
		pin  func(ctx *schemas.BifrostContext)
	}{
		{"a caller's key id on the promoted provider", func(ctx *schemas.BifrostContext) {
			ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "anthropic-caller-key")
		}},
		{"a caller's key name on the promoted provider", func(ctx *schemas.BifrostContext) {
			ctx.SetValue(schemas.BifrostContextKeyAPIKeyName, "anthropic-caller-name")
		}},
		{"a caller's key id no provider holds", func(ctx *schemas.BifrostContext) {
			ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "unknown-key")
		}},
		{"a caller's direct key", func(ctx *schemas.BifrostContext) {
			ctx.SetValue(schemas.BifrostContextKeyDirectKey, schemas.Key{ID: "header-provided", Value: *schemas.NewSecretVar("sk-caller")})
		}},
	} {
		t.Run(tc.name+" leaves the session to decide", func(t *testing.T) {
			client := setup(t, reverse)
			withCallerKeys(t, client)
			ctx := sessionCtx("s")
			tc.pin(ctx)
			req := newRequest("")
			client.resolveSessionRoute(ctx, routeOf("", "claude-opus-5"), req)
			if provider, _, _ := req.GetRequestFields(); provider != schemas.Anthropic {
				t.Fatalf("primary = %s, want anthropic: the session must still move a request whose pin is not on the head provider", provider)
			}
			want := []schemas.Fallback{{Provider: schemas.Vertex, Model: "claude-opus-5"}}
			if got := fallbacksOf(req); !slices.Equal(got, want) {
				t.Fatalf("fallbacks = %+v, want %+v", got, want)
			}
			if trailMentions(ctx, "caller") {
				t.Fatalf("the trail claims the caller pinned the head provider: %v", ctx.GetRoutingEngineLogs())
			}
		})
	}

	// A rule's pin takes the primary attempt over: it is committed into the api-key-id key selection
	// reads, so the caller's pins say nothing about the primary and the rule's pin moves with its route.
	t.Run("a rule's pin still moves with its route when the caller also named a head key", func(t *testing.T) {
		client := setup(t, reverse)
		withCallerKeys(t, client)
		ctx := pinned()
		ctx.SetValue(schemas.BifrostContextKeyAPIKeyName, "caller-name")
		req := newRequest("")
		client.resolveSessionRoute(ctx, routeOf("", "claude-opus-5"), req)
		if provider, _, _ := req.GetRequestFields(); provider != schemas.Anthropic {
			t.Fatalf("primary = %s, want anthropic", provider)
		}
		want := []schemas.Fallback{{Provider: schemas.Vertex, Model: "claude-opus-5", KeyID: vertexPin}}
		if got := fallbacksOf(req); !slices.Equal(got, want) {
			t.Fatalf("fallbacks = %+v, want the demoted vertex route carrying the rule pin %+v", got, want)
		}
	})
}

func TestObserveSessionOutcomeReportsServedRouteAndKey(t *testing.T) {
	fake := &recordingAffinity{}
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account:         NewMockAccount(),
		Logger:          NewDefaultLogger(schemas.LogLevelError),
		SessionAffinity: fake,
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)

	ctx := sessionCtx("s")
	ctx.SetValue(schemas.BifrostContextKeySelectedKeyID, "key-a")
	requested := routeOf("", "gpt-4o")
	client.observeSessionOutcome(ctx, requested, &schemas.Route{Provider: schemas.Azure, Model: "gpt-4o"}, true, true, nil)
	client.observeSessionOutcome(ctx, requested, nil, false, false, &schemas.BifrostError{})

	if len(fake.outcomes) != 2 || fake.requested[0] != requested {
		t.Fatalf("outcomes recorded: %+v for %v", fake.outcomes, fake.requested)
	}
	served := fake.outcomes[0]
	if served.Served == nil || served.Served.Provider != schemas.Azure || served.KeyID != "key-a" || !served.Fallback || !served.DirectKey || served.Err != nil {
		t.Fatalf("served outcome: %+v", served)
	}
	failed := fake.outcomes[1]
	if failed.Served != nil || failed.KeyID != "" || failed.DirectKey || failed.Err == nil {
		t.Fatalf("failed outcome: %+v", failed)
	}

	// A direct key that served is the caller's own, not one of the pool's, so no key is reported
	// for it: a key binding naming it could never be followed.
	direct := sessionCtx("s")
	direct.SetValue(schemas.BifrostContextKeySelectedKeyID, "header-provided")
	client.observeSessionOutcome(direct, requested, &schemas.Route{Provider: schemas.OpenAI, Model: "gpt-4o"}, false, true, nil)
	if got := fake.outcomes[2]; got.Served == nil || got.KeyID != "" || !got.DirectKey || got.Fallback {
		t.Fatalf("direct key outcome: %+v, want the route served and no key", got)
	}

	// A request that takes no part is not reported.
	off := sessionCtx("s")
	off.SetValue(schemas.BifrostContextKeySessionAffinity, false)
	client.observeSessionOutcome(off, requested, &schemas.Route{Provider: schemas.Azure, Model: "gpt-4o"}, false, false, nil)
	client.observeSessionOutcome(sessionCtx(""), requested, &schemas.Route{Provider: schemas.Azure, Model: "gpt-4o"}, false, false, nil)
	if len(fake.outcomes) != 3 {
		t.Fatalf("a request that takes no part was reported: %d outcomes", len(fake.outcomes))
	}
}

// bareModelRouter routes a request for a bare model to a fixed chain in PreRequestHook, the way a
// routing rule or the model catalog resolver does on the gateway.
type bareModelRouter struct {
	primary   schemas.ModelProvider
	fallbacks []schemas.Fallback
}

func (r *bareModelRouter) GetName() string { return "bare-model-router" }
func (r *bareModelRouter) Cleanup() error  { return nil }
func (r *bareModelRouter) PreRequestHook(_ *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	if provider, _, _ := req.GetRequestFields(); provider == "" {
		req.SetProvider(r.primary)
		req.SetFallbacks(r.fallbacks)
	}
	return nil
}
func (r *bareModelRouter) PreLLMHook(_ *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	return req, nil, nil
}
func (r *bareModelRouter) PostLLMHook(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	return resp, bifrostErr, nil
}

// TestSessionAffinityKeepsADirectKeyOffTheFallbackThatServed pins the bug where a fallback that
// served a request carrying a direct key became the session's provider. Only the first route is
// tried with the caller's key, so the fallback had served on the gateway's keys, and the next
// request of the session was moved there first, sending the caller's key to a provider it was
// never meant for.
func TestSessionAffinityKeepsADirectKeyOffTheFallbackThatServed(t *testing.T) {
	const callerKey, openaiKey, anthropicKey = "sk-caller", "sk-gateway-openai", "sk-gateway-anthropic"
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%v", stream), func(t *testing.T) {
			var mu sync.Mutex
			var openaiSaw, anthropicSaw []string
			// The caller's key is for neither upstream here, so both refuse it and serve on their own.
			openaiChunks := sseHandler(
				`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4o-mini","choices":[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":null}]}`,
				`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4o-mini","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`)
			openai := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
				mu.Lock()
				openaiSaw = append(openaiSaw, auth)
				mu.Unlock()
				if auth != openaiKey {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":{"message":"Incorrect API key provided","type":"invalid_request_error","code":"invalid_api_key"}}`))
					return
				}
				if stream {
					openaiChunks(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
			}))
			defer openai.Close()
			anthropic := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				key := r.Header.Get("x-api-key")
				mu.Lock()
				anthropicSaw = append(anthropicSaw, key)
				mu.Unlock()
				if key != anthropicKey {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}`))
					return
				}
				if stream {
					anthropicMessagesHandler()(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-3-5-haiku-20241022","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`))
			}))
			defer anthropic.Close()

			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, openai.URL)
			account.AddProviderWithBaseURL(schemas.Anthropic, 1, 1, anthropic.URL)
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
			account.configs[schemas.Anthropic].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "openai-key", Value: *schemas.NewSecretVar(openaiKey), Models: schemas.WhiteList{"*"}, Weight: 1}})
			account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{{ID: "anthropic-key", Value: *schemas.NewSecretVar(anthropicKey), Models: schemas.WhiteList{"*"}, Weight: 1}})
			kv := newMockKVStore()
			client, err := Init(context.Background(), schemas.BifrostConfig{
				Account: account,
				Logger:  NewDefaultLogger(schemas.LogLevelError),
				KVStore: kv,
				LLMPlugins: []schemas.LLMPlugin{&bareModelRouter{
					primary:   schemas.OpenAI,
					fallbacks: []schemas.Fallback{{Provider: schemas.Anthropic, Model: "claude-3-5-haiku-20241022"}},
				}},
			})
			if err != nil {
				t.Fatalf("Init: %v", err)
			}
			t.Cleanup(client.Shutdown)

			send := func(turn int) {
				t.Helper()
				ctx := sessionCtx("s")
				ctx.SetValue(schemas.BifrostContextKeyDirectKey, schemas.Key{ID: "header-provided", Name: "header-provided", Value: *schemas.NewSecretVar(callerKey), Weight: 1})
				req := &schemas.BifrostChatRequest{
					Model: "gpt-4o-mini",
					Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
				}
				var bifrostErr *schemas.BifrostError
				if stream {
					var ch chan *schemas.BifrostStreamChunk
					if ch, bifrostErr = client.ChatCompletionStreamRequest(ctx, req); bifrostErr == nil {
						drainChatStream(ch)
					}
				} else {
					_, bifrostErr = client.ChatCompletionRequest(ctx, req)
				}
				if bifrostErr != nil {
					t.Fatalf("turn %d: the gateway's fallback should have served, got %v", turn, bifrostErr.Error.Message)
				}
			}
			// Turn 1: openai refuses the caller's key and the anthropic fallback serves on the gateway's key.
			send(1)
			if entry, bound := kv.data[SessionStateKey(sessionCtx("s"), SessionStateKindRoute, "", "gpt-4o-mini")]; bound {
				t.Fatalf("the session was bound to %s, which served without the caller's key", entry.value)
			}
			// Turn 2 starts on the routing decision again, so the caller's key reaches only openai.
			send(2)
			mu.Lock()
			defer mu.Unlock()
			if slices.Contains(anthropicSaw, callerKey) {
				t.Fatalf("the caller's key was sent to anthropic, a provider it was never meant for: anthropic saw %v, openai saw %v", anthropicSaw, openaiSaw)
			}
			if want := []string{callerKey, callerKey}; !slices.Equal(openaiSaw, want) {
				t.Fatalf("openai saw %v, want the caller's key on each turn's first attempt %v", openaiSaw, want)
			}
		})
	}
}

// TestSessionAffinityBindsNoKeyForADirectKeyThatServed pins the bug where a direct key that served
// bound the session's key to its id. The key is the caller's own and never in the pool, so the next
// request of the session that picked from the pool found the binding ineligible, deleted it and
// said in its trail that the key the session last used was no longer eligible.
func TestSessionAffinityBindsNoKeyForADirectKeyThatServed(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer upstream.Close()

	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
	account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
		{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
		{ID: "key-b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
	})
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account:    account,
		Logger:     NewDefaultLogger(schemas.LogLevelError),
		KVStore:    kv,
		LLMPlugins: []schemas.LLMPlugin{&bareModelRouter{primary: schemas.OpenAI}},
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)

	send := func(ctx *schemas.BifrostContext) {
		t.Helper()
		_, bifrostErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
			Model: "gpt-4o-mini",
			Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
		})
		if bifrostErr != nil {
			t.Fatalf("request failed: %v", bifrostErr.Error.Message)
		}
	}

	// The caller's own key serves the session's first request.
	withDirectKey := sessionCtx("s")
	withDirectKey.SetValue(schemas.BifrostContextKeyDirectKey, schemas.Key{ID: "header-provided", Name: "header-provided", Value: *schemas.NewSecretVar("sk-caller"), Weight: 1})
	send(withDirectKey)
	if entry := kv.data[SessionStateKey(sessionCtx("s"), SessionStateKindRoute, "", "gpt-4o-mini")]; entry.value != "openai/gpt-4o-mini" {
		t.Fatalf("route binding after the direct key served: %+v, want openai/gpt-4o-mini", entry)
	}
	if entry, bound := kv.data[SessionStateKey(sessionCtx("s"), SessionStateKindKey, string(schemas.OpenAI), "gpt-4o-mini")]; bound {
		t.Fatalf("the session's key was bound to %q, the caller's own key, which the pool never holds", entry.value)
	}

	// The next request picks from the pool with nothing stale to clear.
	pooled := sessionCtx("s")
	send(pooled)
	if trailMentions(pooled, "no longer eligible") {
		t.Fatalf("the pooled request found a key binding it could not follow: %v", pooled.GetRoutingEngineLogs())
	}
}

func TestKeyPoolAsksAffinityOnlyForRequestsThatTakePart(t *testing.T) {
	account := NewMockAccount()
	account.AddProvider(schemas.OpenAI, 5, 1000)
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
		{ID: "key-a", Name: "Key A", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
		{ID: "key-b", Name: "Key B", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
	})
	fake := &recordingAffinity{}
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account:         account,
		Logger:          NewDefaultLogger(schemas.LogLevelError),
		KVStore:         newMockKVStore(),
		SessionAffinity: fake,
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)

	off := sessionCtx("s")
	off.SetValue(schemas.BifrostContextKeySessionAffinity, false)
	for name, ctx := range map[string]*schemas.BifrostContext{"no session": sessionCtx(""), "switched off": off} {
		keys, canRotate, err := client.selectKeyFromProviderForModelWithPool(ctx, schemas.ChatCompletionRequest, schemas.OpenAI, "gpt-4", schemas.OpenAI)
		if err != nil || !canRotate || len(keys) != 2 {
			t.Fatalf("%s: got %d keys canRotate=%v err=%v, want the full rotating pool", name, len(keys), canRotate, err)
		}
	}
	if fake.keyCalls != 0 {
		t.Fatalf("ResolveKey was asked %d times about requests that take no part", fake.keyCalls)
	}
	if _, _, err := client.selectKeyFromProviderForModelWithPool(sessionCtx("s"), schemas.ChatCompletionRequest, schemas.OpenAI, "gpt-4", schemas.OpenAI); err != nil {
		t.Fatalf("pool build: %v", err)
	}
	if fake.keyCalls != 1 {
		t.Fatalf("ResolveKey was asked %d times about a request that takes part, want 1", fake.keyCalls)
	}
}

// foreignKeyAffinity answers with a key core never offered it, as a misbehaving custom
// SessionAffinity could.
type foreignKeyAffinity struct{}

func (foreignKeyAffinity) ResolveRoute(_ *schemas.BifrostContext, _ schemas.Route, chain []schemas.Route) []schemas.Route {
	return chain
}

func (foreignKeyAffinity) ResolveKey(*schemas.BifrostContext, schemas.ModelProvider, string, []schemas.Key) (schemas.Key, bool) {
	return schemas.Key{ID: "key-foreign", Name: "Foreign"}, true
}

func (foreignKeyAffinity) Observe(*schemas.BifrostContext, schemas.Route, schemas.RouteOutcome) {}

func TestKeyPoolIgnoresAnAffinityKeyOutsideThePool(t *testing.T) {
	account := NewMockAccount()
	account.AddProvider(schemas.OpenAI, 5, 1000)
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
		{ID: "key-a", Name: "Key A", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
		{ID: "key-b", Name: "Key B", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
	})
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account:         account,
		Logger:          NewDefaultLogger(schemas.LogLevelError),
		KVStore:         newMockKVStore(),
		SessionAffinity: foreignKeyAffinity{},
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)

	keys, canRotate, err := client.selectKeyFromProviderForModelWithPool(sessionCtx("session-1"), schemas.ChatCompletionRequest, schemas.OpenAI, "gpt-4", schemas.OpenAI)
	if err != nil {
		t.Fatalf("pool build: %v", err)
	}
	if !canRotate || len(keys) != 2 {
		t.Fatalf("got %d keys canRotate=%v, want the full rotating pool when the affinity names a key outside it", len(keys), canRotate)
	}
	for _, key := range keys {
		if key.ID == "key-foreign" {
			t.Fatal("a key the pool never held was handed to the request")
		}
	}
}

func TestSessionAffinityForgetsWhatAnEarlierRequestFollowed(t *testing.T) {
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{Account: NewMockAccount(), Logger: NewDefaultLogger(schemas.LogLevelError), KVStore: kv})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)
	requested := routeOf("", "gpt-4o")
	newRequest := func() *schemas.BifrostRequest {
		req := &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "gpt-4o"}}
		req.SetFallbacks([]schemas.Fallback{{Provider: schemas.Azure, Model: "gpt-4o"}})
		return req
	}
	ctx := sessionCtx("session-1")
	routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")

	// An earlier request on this context followed a binding to azure.
	_ = kv.SetWithTTL(routeKey, "azure/gpt-4o", time.Minute)
	client.resolveSessionRoute(ctx, requested, newRequest())

	// The binding expires. The next request on the same context finds none, and while it is
	// in flight another request of the session binds openai first.
	_, _ = kv.Delete(routeKey)
	client.resolveSessionRoute(ctx, requested, newRequest())
	_ = kv.SetWithTTL(routeKey, "openai/gpt-4o", time.Minute)

	client.sessionAffinity.Observe(ctx, requested, servedBy(routeOf(schemas.Azure, "gpt-4o"), "az-1", false))
	if entry := kv.data[routeKey]; entry.value != "openai/gpt-4o" {
		t.Fatalf("a request that followed nothing overwrote another request's binding: %+v", entry)
	}
}

// A context can carry what an earlier request on it followed. A later request on the same context
// that pins the caller's key to the head provider follows no binding, so how it ends must leave the
// session's bindings as they were: the earlier request's choices are not this one's.
func TestCallerPinOnAReusedContextLeavesTheSessionsBindings(t *testing.T) {
	account := NewMockAccount()
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
		{ID: "key-a", Name: "Key A", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
		{ID: "key-b", Name: "Key B", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
	})
	account.SetKeysForProvider(schemas.Azure, []schemas.Key{{ID: "az-caller", Name: "Azure caller", Value: *schemas.NewSecretVar("sk-az"), Models: schemas.WhiteList{"*"}, Weight: 1}})
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, Logger: NewDefaultLogger(schemas.LogLevelError), KVStore: kv})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)

	ctx := sessionCtx("s")
	requested := routeOf("", "gpt-4o")
	routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")
	keyKey := SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4o")
	_ = kv.SetWithTTL(routeKey, "openai/gpt-4o", time.Minute)
	_ = kv.SetWithTTL(keyKey, "key-a", time.Minute)
	chat := func(provider, fallback schemas.ModelProvider) *schemas.BifrostRequest {
		req := &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Provider: provider, Model: "gpt-4o"}}
		req.SetFallbacks([]schemas.Fallback{{Provider: fallback, Model: "gpt-4o"}})
		return req
	}

	// An earlier request on this context followed both bindings.
	client.resolveSessionRoute(ctx, requested, chat(schemas.OpenAI, schemas.Azure))
	openaiKeys, _ := account.GetKeysForProvider(ctx, schemas.OpenAI)
	if key, ok := client.sessionAffinity.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", openaiKeys); !ok || key.ID != "key-a" {
		t.Fatalf("the earlier request should have followed the key binding to key-a, got %q (%v)", key.ID, ok)
	}

	// The next request on the context pins the caller's own Azure key, with Azure heading the chain,
	// and is served there.
	ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "az-caller")
	client.resolveSessionRoute(ctx, requested, chat(schemas.Azure, schemas.OpenAI))
	ctx.SetValue(schemas.BifrostContextKeySelectedKeyID, "az-caller")
	served := routeOf(schemas.Azure, "gpt-4o")
	client.observeSessionOutcome(ctx, requested, &served, false, false, nil)

	if entry := kv.data[keyKey]; entry.value != "key-a" {
		t.Fatalf("the pinned request dropped openai's key binding it never followed: %+v", entry)
	}
	if entry := kv.data[routeKey]; entry.value != "openai/gpt-4o" {
		t.Fatalf("the pinned request rebound the session it never followed: %+v", entry)
	}
}

func TestSessionAffinityLeavesAnExplicitProviderAlone(t *testing.T) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	// The caller named openai; routing kept it first and added azure as a fallback.
	requested := routeOf(schemas.OpenAI, "gpt-4o")
	chain := []schemas.Route{routeOf(schemas.OpenAI, "gpt-4o"), routeOf(schemas.Azure, "gpt-4o")}
	ctx := sessionCtx("session-1")
	routeKey := SessionStateKey(ctx, SessionStateKindRoute, "openai", "gpt-4o")

	// A fallback that served does not become the session's home when the caller named the
	// provider: no route binding is written, only the key the fallback used.
	a.Observe(ctx, requested, servedBy(routeOf(schemas.Azure, "gpt-4o"), "az-1", true))
	if _, present := kv.data[routeKey]; present {
		t.Fatal("a route binding was written for a request that named its provider")
	}
	if entry := kv.data[SessionStateKey(ctx, SessionStateKindKey, "azure", "gpt-4o")]; entry.value != "az-1" {
		t.Fatalf("the fallback's key binding was not written: %+v", entry)
	}

	// Even with a binding in the store, a request that named its provider is not reordered.
	_ = kv.SetWithTTL(routeKey, "azure/gpt-4o", time.Minute)
	if got := a.ResolveRoute(ctx, requested, chain); !slices.Equal(got, chain) {
		t.Fatalf("a request that named openai was sent to %v", got)
	}
	if slices.Contains(enginesUsed(ctx), schemas.RoutingEngineSessionAffinity) {
		t.Fatal("the session was recorded as deciding a route the caller named")
	}
}

// TestCallerKeyPinIsTriedOnTheFirstAttemptOnly runs a caller's pin on a key of the provider routing
// put second through a whole request. A pin is tried on the first attempt only, on whatever provider
// the configuration put first, and Bifrost never moves a provider forward for it: the first attempt
// finds no such key on the provider routing chose, so it fails key selection without calling that
// provider, and the key's provider then runs as a fallback, which never carries the caller's pin and
// picks a key of its own.
func TestCallerKeyPinIsTriedOnTheFirstAttemptOnly(t *testing.T) {
	const anthropicKey, pinnedKey = "sk-gateway-anthropic", "sk-pinned-anthropic"
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%v", stream), func(t *testing.T) {
			var mu sync.Mutex
			var openaiCalls int
			var anthropicSaw []string
			openai := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				openaiCalls++
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
			}))
			defer openai.Close()
			anthropic := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				anthropicSaw = append(anthropicSaw, r.Header.Get("x-api-key"))
				mu.Unlock()
				if stream {
					anthropicMessagesHandler()(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-3-5-haiku-20241022","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`))
			}))
			defer anthropic.Close()

			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, openai.URL)
			account.AddProviderWithBaseURL(schemas.Anthropic, 1, 1, anthropic.URL)
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
			account.configs[schemas.Anthropic].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "openai-key", Value: *schemas.NewSecretVar("sk-gateway-openai"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{
				{ID: "anthropic-key", Value: *schemas.NewSecretVar(anthropicKey), Models: schemas.WhiteList{"*"}, Weight: 1},
				// Weight 0: a free pick never lands on it, so only the pin can send a request there.
				{ID: "anthropic-pinned", Value: *schemas.NewSecretVar(pinnedKey), Models: schemas.WhiteList{"*"}, Weight: 0},
			})
			client, err := Init(context.Background(), schemas.BifrostConfig{
				Account: account,
				Logger:  NewDefaultLogger(schemas.LogLevelError),
				LLMPlugins: []schemas.LLMPlugin{&bareModelRouter{
					primary:   schemas.OpenAI,
					fallbacks: []schemas.Fallback{{Provider: schemas.Anthropic, Model: "claude-3-5-haiku-20241022"}},
				}},
			})
			if err != nil {
				t.Fatalf("Init: %v", err)
			}
			t.Cleanup(client.Shutdown)

			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "anthropic-pinned")
			req := &schemas.BifrostChatRequest{
				Model: "gpt-4o-mini",
				Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
			}
			var bifrostErr *schemas.BifrostError
			if stream {
				var ch chan *schemas.BifrostStreamChunk
				if ch, bifrostErr = client.ChatCompletionStreamRequest(ctx, req); bifrostErr == nil {
					drainChatStream(ch)
				}
			} else {
				_, bifrostErr = client.ChatCompletionRequest(ctx, req)
			}
			if bifrostErr != nil {
				t.Fatalf("the fallback should have served, got %v", bifrostErr.Error.Message)
			}
			mu.Lock()
			defer mu.Unlock()
			if openaiCalls != 0 {
				t.Errorf("openai, which has no such key, was called %d times; the attempt should fail key selection first", openaiCalls)
			}
			if want := []string{anthropicKey}; !slices.Equal(anthropicSaw, want) {
				t.Errorf("anthropic saw %v, want only its gateway key %v: a fallback never carries the caller's pin", anthropicSaw, want)
			}
			for _, entry := range ctx.GetRoutingEngineLogs() {
				if strings.Contains(entry.Message, "is tried first") {
					t.Errorf("the trail says a provider was moved forward for the pin: %q", entry.Message)
				}
			}
		})
	}
}

// Every served request that follows a binding refreshes it. A provider with one
// key must not lose an active session's binding before a second key is added.
func TestSessionAffinitySingleKeyBindingIsRefreshed(t *testing.T) {
	const seedTTL = time.Second // distinct from the session TTL, so a rewrite shows
	route := routeOf(schemas.OpenAI, "gpt-4o")
	single := []schemas.Key{{ID: "key-a", Name: "Key A"}}
	for _, tc := range []struct {
		name        string
		fallback    bool
		wantRefresh bool
	}{
		{"served as the primary", false, true},
		{"served as a fallback", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kv := newMockKVStore()
			a := testAffinity(kv)
			ctx := sessionCtx("session-1")
			key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
			_ = kv.SetWithTTL(key, "key-a", seedTTL)
			if tc.fallback {
				ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
			}
			if _, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", single); ok == tc.fallback {
				t.Fatal("only a primary attempt should report the existing binding")
			}
			a.Observe(ctx, route, servedBy(route, "key-a", tc.fallback))
			if refreshed := kv.data[key].ttl != seedTTL; refreshed != tc.wantRefresh {
				t.Fatalf("the binding was refreshed: %v, want %v (ttl %v)", refreshed, tc.wantRefresh, kv.data[key].ttl)
			}
		})
	}

	t.Run("a second key makes a followed binding refresh", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("session-1")
		key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
		_ = kv.SetWithTTL(key, "key-a", seedTTL)
		pool := []schemas.Key{{ID: "key-a", Name: "Key A"}, {ID: "key-b", Name: "Key B"}}
		if got, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", pool); !ok || got.ID != "key-a" {
			t.Fatalf("the session did not follow its binding: %q %v", got.ID, ok)
		}
		a.Observe(ctx, route, servedBy(route, "key-a", false))
		if kv.data[key].ttl == seedTTL {
			t.Fatal("a followed binding was not refreshed")
		}
	})

	t.Run("active single-key session survives the original expiry", func(t *testing.T) {
		kv := newClockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("active")
		ctx.SetValue(schemas.BifrostContextKeySessionTTL, time.Minute)
		key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
		_ = kv.SetWithTTL(key, "key-a", 10*time.Second)
		kv.advance(5 * time.Second)
		a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", single)
		a.Observe(ctx, route, servedBy(route, "key-a", false))
		kv.advance(6 * time.Second)
		pool := []schemas.Key{{ID: "key-a", Name: "Key A"}, {ID: "key-b", Name: "Key B"}}
		if got, ok := a.ResolveKey(sessionCtx("active"), schemas.OpenAI, "gpt-4o", pool); !ok || got.ID != "key-a" {
			t.Fatalf("adding a key after the original TTL lost an active binding: %q, %v", got.ID, ok)
		}
	})
}

// Provider-level session scenarios and live configuration changes from the routing test plan: what
// a session does when every provider fails, when its binding expires or is refreshed, when the bound
// provider leaves the chain or Bifrost, when the caller cancels or the provider times out, when a
// new session's first turns race, and when max_retries or the affinity switch change between turns.
// They run on the routing scenarios' upstream, account and router in bifrost_test.go.

// clockKVStore is a session store whose entries expire on a clock the test moves, so a TTL can be
// crossed without waiting for it.
type clockKVStore struct {
	mu      sync.Mutex
	now     time.Time
	data    map[string]clockKVEntry
	version uint64
}

// clockKVEntry is one stored value and the moment it expires.
type clockKVEntry struct {
	value   any
	expires time.Time
	version uint64
}

// newClockKVStore returns an empty store whose clock starts now.
func newClockKVStore() *clockKVStore {
	return &clockKVStore{now: time.Now(), data: map[string]clockKVEntry{}}
}

// advance moves the store's clock forward.
func (s *clockKVStore) advance(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = s.now.Add(d)
}

// live reports whether key holds an entry that has not expired. The caller holds mu.
func (s *clockKVStore) live(key string) (clockKVEntry, bool) {
	entry, ok := s.data[key]
	return entry, ok && s.now.Before(entry.expires)
}

// Get implements schemas.KVStore.
func (s *clockKVStore) Get(key string) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, ok := s.live(key); ok {
		return entry.value, nil
	}
	return nil, schemas.ErrKeyNotFound
}

// SetWithTTL implements schemas.KVStore.
func (s *clockKVStore) SetWithTTL(key string, value any, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	s.data[key] = clockKVEntry{value: value, expires: s.now.Add(ttl), version: s.version}
	return nil
}

// SetNXWithTTL implements schemas.KVStore: an expired entry counts as absent.
func (s *clockKVStore) SetNXWithTTL(key string, value any, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.live(key); ok {
		return false, nil
	}
	s.version++
	s.data[key] = clockKVEntry{value: value, expires: s.now.Add(ttl), version: s.version}
	return true, nil
}

// Delete implements schemas.KVStore.
func (s *clockKVStore) Delete(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.live(key)
	delete(s.data, key)
	return ok, nil
}

func (s *clockKVStore) GetWithVersion(key string) (any, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, ok := s.live(key); ok {
		return entry.value, entry.version, nil
	}
	return nil, 0, schemas.ErrKeyNotFound
}

func (s *clockKVStore) CompareAndSwapWithTTL(key string, version uint64, value any, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.live(key)
	if exists && entry.version != version || !exists && version != 0 {
		return false, nil
	}
	s.version++
	s.data[key] = clockKVEntry{value: value, expires: s.now.Add(ttl), version: s.version}
	return true, nil
}

func (s *clockKVStore) CompareAndDelete(key string, version uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exists := s.live(key)
	if !exists || version == 0 || entry.version != version {
		return false, nil
	}
	delete(s.data, key)
	return true, nil
}

// deleteScenarioProvider deletes a provider from Bifrost as the gateway does: from the account that
// configures it and from the running client.
func deleteScenarioProvider(t *testing.T, client *Bifrost, account *MockAccount, provider schemas.ModelProvider) {
	t.Helper()
	account.mu.Lock()
	delete(account.configs, provider)
	delete(account.keys, provider)
	account.mu.Unlock()
	if err := client.RemoveProvider(provider); err != nil {
		t.Fatalf("removing %s: %v", provider, err)
	}
}

// chainOf routes every request to the providers in order, the first as the primary and the rest as
// its fallbacks, all on model m.
func chainOf(providers ...schemas.ModelProvider) func() (schemas.Fallback, []schemas.Fallback) {
	routes := make([]schemas.Fallback, len(providers))
	for i, provider := range providers {
		routes[i] = schemas.Fallback{Provider: provider, Model: "m"}
	}
	return fixedRoute(routes[0], routes[1:]...)
}

// shuffledChainOf routes every request to the providers in a random order, as a virtual key with
// equal weights does: one picked as the primary, the others attached as its fallbacks.
func shuffledChainOf(providers ...schemas.ModelProvider) func() (schemas.Fallback, []schemas.Fallback) {
	return func() (schemas.Fallback, []schemas.Fallback) {
		order := append([]schemas.ModelProvider(nil), providers...)
		rand.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		return chainOf(order...)()
	}
}

// threeProviders is the keys every provider-level scenario uses: two keys on A, one on B and on C.
func threeProviders() map[schemas.ModelProvider][]schemas.Key {
	return map[schemas.ModelProvider][]schemas.Key{
		provA: {scenarioKey("a1", 1), scenarioKey("a2", 1)},
		provB: {scenarioKey("b1", 1)},
		provC: {scenarioKey("c1", 1)},
	}
}

// A fresh session whose first turn fails on every provider writes nothing, so the next turn follows
// the rule's order with no session at work in it (plan row PS-06).
func TestScenarioEveryProviderFailsBeforeABinding(t *testing.T) {
	u := newScenarioUpstream(t)
	kv := newMockKVStore()
	client := scenarioClient(t, scenarioAccount(u, threeProviders()), &scenarioRouter{route: chainOf(provA, provB)}, kv)
	for _, token := range []string{"sk-a1", "sk-a2", "sk-b1"} {
		u.answer(token, http.StatusInternalServerError)
	}
	if _, err := scenarioChat(client, sessionCtx("s"), "", "m"); err == nil {
		t.Fatal("a turn whose every provider failed was served")
	}
	if n := len(kv.data); n != 0 {
		t.Fatalf("a failed first turn wrote %d session entries", n)
	}

	for _, token := range []string{"sk-a1", "sk-a2", "sk-b1"} {
		u.heal(token)
	}
	ctx := sessionCtx("s")
	served, err := scenarioChat(client, ctx, "", "m")
	requireServed(t, served, err, provA)
	if logs := routingLogs(ctx); strings.Contains(logs, schemas.RoutingEngineSessionAffinity+":") {
		t.Fatalf("the session had nothing to say on the turn after a failed first turn:\n%s", logs)
	}
}

// A session bound to A, the rule's primary, whose every provider then fails: the turn retries A's
// bound key and then B three times each, returns A's error, the primary's, and keeps the known
// placement. With both healed the next turn follows the same binding to A (plan row PS-05).
func TestScenarioEveryProviderFailsAfterFollowingABinding(t *testing.T) {
	u := newScenarioUpstream(t)
	kv := newMockKVStore()
	client := scenarioClient(t, scenarioAccount(u, threeProviders()), &scenarioRouter{route: chainOf(provA, provB)}, kv)
	served, err := scenarioChat(client, sessionCtx("s"), "", "m")
	requireServed(t, served, err, provA)
	requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
	boundKey, _ := sessionState(kv, "s", SessionStateKindKey, provA, "m")

	for _, token := range []string{"sk-a1", "sk-a2", "sk-b1"} {
		u.answer(token, http.StatusInternalServerError)
	}
	u.clearHits()
	ctx := sessionCtx("s")
	info, err := scenarioChatInfo(client, ctx, "", "m")
	requireStatus(t, err, http.StatusInternalServerError, "")
	if info.Provider != provA {
		t.Fatalf("the turn should return A's error, the primary's, routing info %+v", info)
	}
	requireHits(t, u, map[string]int{"sk-" + boundKey: 3, "sk-b1": 3, "sk-c1": 0})
	if got := u.count("sk-a1") + u.count("sk-a2"); got != 3 {
		t.Fatalf("A's keys reached the upstream %d times, want 3", got)
	}
	requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
	requireSessionState(t, kv, "s", SessionStateKindKey, provA, "m", boundKey)
	if logs := routingLogs(ctx); !strings.Contains(logs, "keeps its known provider and key") {
		t.Fatalf("the turn should report keeping its known placement:\n%s", logs)
	}

	for _, token := range []string{"sk-a1", "sk-a2", "sk-b1"} {
		u.heal(token)
	}
	u.clearHits()
	served, err = scenarioChat(client, sessionCtx("s"), "", "m")
	requireServed(t, served, err, provA)
	requireHits(t, u, map[string]int{"sk-b1": 0})
	requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
}

// A ten-second binding: (a) a session idle for fifteen seconds has lost it, so its next turn follows
// routing with no "Session stays" line; (b) a session turned every five seconds for forty never lets
// go of it, since each served turn refreshes the TTL (plan row PS-07; one session per case, on one
// clock). Routing is fixed rather than rolled, so following routing is told apart from the binding.
func TestScenarioSessionTTLExpiresAndRefreshes(t *testing.T) {
	u := newScenarioUpstream(t)
	kv := newClockKVStore()
	router := &scenarioRouter{route: chainOf(provA, provB, provC)}
	client := scenarioClient(t, scenarioAccount(u, threeProviders()), router, kv)
	turn := func(session string) (*schemas.BifrostContext, schemas.ModelProvider, *schemas.BifrostError) {
		ctx := sessionCtx(session)
		ctx.SetValue(schemas.BifrostContextKeySessionTTL, 10*time.Second)
		served, err := scenarioChat(client, ctx, "", "m")
		return ctx, served, err
	}
	for _, session := range []string{"idle", "busy"} {
		_, served, err := turn(session)
		requireServed(t, served, err, provA)
	}
	// From here routing puts B first, so only a live binding keeps a session on A.
	router.setRoute(chainOf(provB, provA, provC))

	for step := 1; step <= 8; step++ {
		kv.advance(5 * time.Second)
		_, served, err := turn("busy")
		requireServed(t, served, err, provA)
		if step == 3 {
			// (a) Fifteen seconds after its only turn, the idle session's binding has expired.
			ctx, served, err := turn("idle")
			requireServed(t, served, err, provB)
			if logs := routingLogs(ctx); strings.Contains(logs, "Session stays") {
				t.Fatalf("an expired binding still moved the turn:\n%s", logs)
			}
		}
	}
}

// A bound provider that routing no longer offers, because it was removed from the virtual key, is
// declined on the next turn with a trail line saying so; whatever serves becomes the binding and the
// turn after it stays there (plan row PS-09).
func TestScenarioBoundProviderLeavesTheChain(t *testing.T) {
	u := newScenarioUpstream(t)
	kv := newMockKVStore()
	router := &scenarioRouter{route: chainOf(provA, provB, provC)}
	client := scenarioClient(t, scenarioAccount(u, threeProviders()), router, kv)
	served, err := scenarioChat(client, sessionCtx("s"), "", "m")
	requireServed(t, served, err, provA)

	router.setRoute(shuffledChainOf(provB, provC))
	ctx := sessionCtx("s")
	first, err := scenarioChat(client, ctx, "", "m")
	if err != nil || first == provA {
		t.Fatalf("the turn after A left the chain was served by %q (err %v)", first, err)
	}
	if !strings.Contains(routingLogs(ctx), "which this request cannot use") {
		t.Fatalf("declining the binding should be on the trail:\n%s", routingLogs(ctx))
	}
	requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", string(first)+"/m")
	for range 5 {
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, first)
	}
}

// A bound provider deleted from Bifrost causes no error: when routing stops offering it the binding
// changes only when a replacement serves, and when routing still offers it (a stale chain) the attempt fails,
// a fallback serves, and the session moves there (plan row PS-10).
func TestScenarioBoundProviderDeleted(t *testing.T) {
	t.Run("routing stops offering it", func(t *testing.T) {
		u := newScenarioUpstream(t)
		kv := newMockKVStore()
		account := scenarioAccount(u, threeProviders())
		router := &scenarioRouter{route: chainOf(provA, provB, provC)}
		client := scenarioClient(t, account, router, kv)
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)

		deleteScenarioProvider(t, client, account, provA)
		router.setRoute(shuffledChainOf(provB, provC))
		for turn := range 2 {
			ctx := sessionCtx("s")
			served, err = scenarioChat(client, ctx, "", "m")
			if err != nil || served == provA {
				t.Fatalf("served by %q after A was deleted (err %v)", served, err)
			}
			if turn == 0 && !strings.Contains(routingLogs(ctx), "which this request cannot use") {
				t.Fatalf("declining the binding to the deleted provider should be on the trail:\n%s", routingLogs(ctx))
			}
		}
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", string(served)+"/m")
	})
	t.Run("a stale chain still offers it", func(t *testing.T) {
		u := newScenarioUpstream(t)
		kv := newMockKVStore()
		account := scenarioAccount(u, threeProviders())
		router := &scenarioRouter{route: chainOf(provA, provB, provC)}
		client := scenarioClient(t, account, router, kv)
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)

		deleteScenarioProvider(t, client, account, provA)
		router.setRoute(chainOf(provB, provA, provC))
		served, err = scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provB)
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-b/m")
	})
}

// A caller that abandons a turn after a second says nothing about the provider, so the binding stays
// and the next turn is back on it; a provider that times out has failed the session, so the timeout
// is not retried, the fallback serves at once, and the binding moves to it (plan row PS-17; one
// subtest per case).
func TestScenarioCancelKeepsTheBindingATimeoutMovesIt(t *testing.T) {
	t.Run("(a) caller cancel", func(t *testing.T) {
		u := newScenarioUpstream(t)
		kv := newMockKVStore()
		client := scenarioClient(t, scenarioAccount(u, threeProviders()), &scenarioRouter{route: chainOf(provA, provB)}, kv)
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
		bound, _ := sessionState(kv, "s", SessionStateKindKey, provA, "m")

		u.reply("sk-"+bound, scenarioReply{stall: 3 * time.Second})
		parent, cancel := context.WithCancel(context.Background())
		ctx := schemas.NewBifrostContext(parent, schemas.NoDeadline)
		ctx.SetValue(schemas.BifrostContextKeySessionID, "s")
		time.AfterFunc(time.Second, cancel)
		_, err = scenarioChat(client, ctx, "", "m")
		requireStatus(t, err, 499, schemas.RequestCancelled)
		requireHits(t, u, map[string]int{"sk-b1": 0})
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
		requireSessionState(t, kv, "s", SessionStateKindKey, provA, "m", bound)

		u.heal("sk-" + bound)
		u.clearHits()
		served, err = scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
		requireHits(t, u, map[string]int{"sk-" + bound: 1})
	})
	t.Run("(b) provider timeout", func(t *testing.T) {
		u := newScenarioUpstream(t)
		kv := newMockKVStore()
		account := scenarioAccount(u, threeProviders())
		account.configs[provA].NetworkConfig.DefaultRequestTimeoutInSeconds = 1
		client := scenarioClient(t, account, &scenarioRouter{route: chainOf(provA, provB)}, kv)
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
		bound, _ := sessionState(kv, "s", SessionStateKindKey, provA, "m")

		u.reply("sk-"+bound, scenarioReply{stall: 3 * time.Second})
		u.clearHits()
		served, err = scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provB)
		requireHits(t, u, map[string]int{"sk-" + bound: 1, "sk-b1": 1})
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-b/m")
		requireSessionState(t, kv, "s", SessionStateKindKey, provA, "m", bound)
	})
}

// Ten first turns of a new session in flight together may land on different providers; the first to
// be served binds the session, the others do not overwrite it, and every later turn follows that one
// binding. Each provider answers after a different delay, so the first to be served is the fastest
// provider the burst reached (plan row PS-18).
func TestScenarioParallelFirstTurnsConverge(t *testing.T) {
	u := newScenarioUpstream(t)
	kv := newMockKVStore()
	client := scenarioClient(t, scenarioAccount(u, threeProviders()), &scenarioRouter{route: shuffledChainOf(provA, provB, provC)}, kv)
	stall := map[schemas.ModelProvider]time.Duration{provA: 20 * time.Millisecond, provB: 150 * time.Millisecond, provC: 280 * time.Millisecond}
	for token, provider := range map[string]schemas.ModelProvider{"sk-a1": provA, "sk-a2": provA, "sk-b1": provB, "sk-c1": provC} {
		u.reply(token, scenarioReply{stall: stall[provider]})
	}
	var wg sync.WaitGroup
	burst := make([]schemas.ModelProvider, 10)
	errs := make([]*schemas.BifrostError, 10)
	for i := range burst {
		wg.Go(func() { burst[i], errs[i] = scenarioChat(client, sessionCtx("burst"), "", "m") })
	}
	wg.Wait()
	first := provC
	for i, served := range burst {
		if errs[i] != nil {
			t.Fatalf("burst request %d failed: %s", i, errs[i].GetErrorString())
		}
		if stall[served] < stall[first] {
			first = served
		}
	}
	requireSessionState(t, kv, "burst", SessionStateKindRoute, "", "m", string(first)+"/m")
	for range 10 {
		served, err := scenarioChat(client, sessionCtx("burst"), "", "m")
		requireServed(t, served, err, first)
	}
}

// A max_retries change reaches the next request: three attempts on a failing key before the change,
// one after (plan row DC-13).
func TestScenarioMaxRetriesChangedLive(t *testing.T) {
	u := newScenarioUpstream(t)
	account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{provA: {scenarioKey("a1", 1)}})
	client := scenarioClient(t, account, nil, nil)
	u.answer("sk-a1", http.StatusInternalServerError)

	_, err := scenarioChat(client, sessionCtx(""), provA, "m")
	requireStatus(t, err, 500, "")
	requireHits(t, u, map[string]int{"sk-a1": 3})

	setMaxRetries(account, provA, 0)
	if err := client.UpdateProvider(provA); err != nil {
		t.Fatalf("UpdateProvider: %v", err)
	}
	u.clearHits()
	_, err = scenarioChat(client, sessionCtx(""), provA, "m")
	requireStatus(t, err, 500, "")
	requireHits(t, u, map[string]int{"sk-a1": 1})
}

// A provider deleted and added back under the same name: the session returns to it if no turn ran in
// between, since its binding was never dropped; once a turn ran without it, the binding moved to what
// served, and adding it back does not move the session (plan row DC-15).
func TestScenarioDeletedProviderAddedBack(t *testing.T) {
	setup := func(t *testing.T) (*scenarioUpstream, *mockKVStore, *MockAccount, *scenarioRouter, *Bifrost) {
		u := newScenarioUpstream(t)
		kv := newMockKVStore()
		account := scenarioAccount(u, threeProviders())
		router := &scenarioRouter{route: chainOf(provA, provB)}
		client := scenarioClient(t, account, router, kv)
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
		deleteScenarioProvider(t, client, account, provA)
		return u, kv, account, router, client
	}
	t.Run("added back before any turn", func(t *testing.T) {
		u, _, account, router, client := setup(t)
		addScenarioProvider(account, u, provA, threeProviders()[provA])
		router.setRoute(chainOf(provB, provA))
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
	})
	t.Run("added back after a turn ran without it", func(t *testing.T) {
		u, kv, account, router, client := setup(t)
		router.setRoute(chainOf(provB))
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provB)
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-b/m")

		addScenarioProvider(account, u, provA, threeProviders()[provA])
		router.setRoute(chainOf(provA, provB))
		served, err = scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provB)
	})
}

// Turns with affinity switched off are routed as if they had no session and never touch its
// bindings, so the turns with it on keep following the binding (plan row DC-17).
func TestScenarioAffinityOffTurnsLeaveTheSession(t *testing.T) {
	u := newScenarioUpstream(t)
	kv := newMockKVStore()
	router := &scenarioRouter{route: chainOf(provA, provB, provC)}
	client := scenarioClient(t, scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{
		provA: {scenarioKey("a1", 1), scenarioKey("a2", 1)},
		provB: {scenarioKey("b1", 1), scenarioKey("b2", 1)},
		provC: {scenarioKey("c1", 1)},
	}), router, kv)
	turn := func(session string, on bool) (schemas.ModelProvider, *schemas.BifrostError) {
		ctx := sessionCtx(session)
		if !on {
			ctx.SetValue(schemas.BifrostContextKeySessionAffinity, false)
		}
		return scenarioChat(client, ctx, "", "m")
	}
	served, err := turn("s", true)
	requireServed(t, served, err, provA)
	aKey, _ := sessionState(kv, "s", SessionStateKindKey, provA, "m")
	// From here routing puts B first, so only the binding keeps a turn on A.
	router.setRoute(chainOf(provB, provA, provC))

	for i := range 10 {
		on := i%2 == 0
		served, err := turn("s", on)
		want := provB
		if on {
			want = provA
		}
		requireServed(t, served, err, want)
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
		requireSessionState(t, kv, "s", SessionStateKindKey, provA, "m", aKey)
		requireSessionState(t, kv, "s", SessionStateKindKey, provB, "m", "")
	}

	// A session whose every turn has affinity off is never bound at all.
	for range 3 {
		served, err := turn("off", false)
		requireServed(t, served, err, provB)
	}
	requireSessionState(t, kv, "off", SessionStateKindRoute, "", "m", "")
	requireSessionState(t, kv, "off", SessionStateKindKey, provB, "m", "")
}

func TestSessionAffinityLateOutcomeKeepsNewBinding(t *testing.T) {
	for _, outcome := range []string{"success", "failure", "returned binding"} {
		t.Run(outcome, func(t *testing.T) {
			kv := newMockKVStore()
			a := testAffinity(kv)
			ctx := sessionCtx("concurrent")
			requested := routeOf("", "gpt-4o")
			oldRoute, newRoute := routeOf(schemas.OpenAI, "gpt-4o"), routeOf(schemas.Azure, "gpt-4o")
			routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4o")
			keyKey := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
			_ = kv.SetWithTTL(routeKey, RouteStateValue(oldRoute), time.Hour)
			_ = kv.SetWithTTL(keyKey, "key-a", time.Hour)
			a.ResolveRoute(ctx, requested, []schemas.Route{oldRoute, newRoute})
			a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool)
			_ = kv.SetWithTTL(routeKey, RouteStateValue(newRoute), time.Hour)
			_ = kv.SetWithTTL(keyKey, "key-b", time.Hour)
			wantRoute, wantKey := RouteStateValue(newRoute), "key-b"
			if outcome == "returned binding" {
				// The same target can be bound again by another turn. Its new
				// generation must not be deleted by the old attempt's failure.
				_ = kv.SetWithTTL(routeKey, RouteStateValue(oldRoute), time.Hour)
				_ = kv.SetWithTTL(keyKey, "key-a", time.Hour)
				wantRoute, wantKey = RouteStateValue(oldRoute), "key-a"
			}
			if outcome == "success" {
				a.Observe(ctx, requested, servedBy(oldRoute, "key-a", false))
			} else {
				a.Observe(ctx, requested, schemas.RouteOutcome{Err: &schemas.BifrostError{}})
			}
			if got, _ := SessionStateString(kv, routeKey); got != wantRoute {
				t.Fatalf("late %s changed route to %q, want %q", outcome, got, wantRoute)
			}
			if got, _ := SessionStateString(kv, keyKey); got != wantKey {
				t.Fatalf("late %s changed key to %q, want %q", outcome, got, wantKey)
			}
		})
	}
}

func TestSessionAffinityDeclinedBindingChangesOnlyOnSuccess(t *testing.T) {
	for _, finish := range []string{"success", "failure", "cancelled"} {
		t.Run(finish, func(t *testing.T) {
			kv := newMockKVStore()
			a := testAffinity(kv)
			ctx := sessionCtx("declined")
			route := routeOf(schemas.OpenAI, "gpt-4o")
			key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
			_ = kv.SetWithTTL(key, "key-a", time.Hour)
			if _, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool[1:]); ok {
				t.Fatal("an ineligible binding was followed")
			}
			if got, _ := SessionStateString(kv, key); got != "key-a" {
				t.Fatalf("selection changed the binding before a replacement served: %q", got)
			}
			outcome := schemas.RouteOutcome{Err: &schemas.BifrostError{}}
			want := "key-a"
			if finish == "success" {
				outcome = servedBy(route, "key-b", false)
				want = "key-b"
			} else if finish == "cancelled" {
				outcome.Err.Error = &schemas.ErrorField{Type: schemas.Ptr(schemas.RequestCancelled)}
			}
			a.Observe(ctx, route, outcome)
			if got, _ := SessionStateString(kv, key); got != want {
				t.Fatalf("%s left binding %q, want %q", finish, got, want)
			}
		})
	}
}

func TestSessionAffinityEmptyEligiblePoolObservesGeneration(t *testing.T) {
	for _, finish := range []string{"success", "failure", "concurrent replacement"} {
		t.Run(finish, func(t *testing.T) {
			kv := newMockKVStore()
			a := testAffinity(kv)
			ctx := sessionCtx("cooldown")
			route := routeOf(schemas.OpenAI, "gpt-4o")
			key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
			_ = kv.SetWithTTL(key, "key-a", time.Hour)
			// Adaptive filtering can decline every key while the ordinary
			// selection path still serves the request on its sole key.
			if _, ok := a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", nil); ok {
				t.Fatal("empty pool returned a key")
			}
			if got, _ := SessionStateString(kv, key); got != "key-a" {
				t.Fatalf("selection changed the binding: %q", got)
			}
			outcome := servedBy(route, "key-b", false)
			want := "key-b"
			if finish == "failure" {
				outcome = schemas.RouteOutcome{Err: &schemas.BifrostError{}}
				want = "key-a"
			} else if finish == "concurrent replacement" {
				_ = kv.SetWithTTL(key, "key-c", time.Hour)
				want = "key-c"
			}
			a.Observe(ctx, route, outcome)
			if got, _ := SessionStateString(kv, key); got != want {
				t.Fatalf("binding = %q, want %q", got, want)
			}
		})
	}
}

func TestSessionAffinityLateFallbackKeepsNewKeyBinding(t *testing.T) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	ctx := sessionCtx("fallback")
	ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
	key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
	_ = kv.SetWithTTL(key, "key-a", time.Hour)
	a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool)
	_ = kv.SetWithTTL(key, "key-c", time.Hour)
	a.Observe(ctx, routeOf("", "gpt-4o"), servedBy(routeOf(schemas.OpenAI, "gpt-4o"), "key-b", true))
	if got, _ := SessionStateString(kv, key); got != "key-c" {
		t.Fatalf("late fallback replaced the newer binding with %q", got)
	}
}

func BenchmarkSessionAffinityBoundRequest(b *testing.B) {
	kv := newMockKVStore()
	a := testAffinity(kv)
	requested := routeOf("", "gpt-4o")
	route := routeOf(schemas.OpenAI, "gpt-4o")
	chain := []schemas.Route{route, routeOf(schemas.Azure, "gpt-4o")}
	seed := sessionCtx("benchmark")
	a.Observe(seed, requested, servedBy(route, "key-a", false))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ctx := sessionCtx("benchmark")
		a.ResolveRoute(ctx, requested, chain)
		a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool)
		a.Observe(ctx, requested, servedBy(route, "key-a", false))
	}
}

func TestSessionAffinityLegacyStoreKeepsFirstWriter(t *testing.T) {
	kv := newMockKVStore()
	// Expose the original interface only, as an existing external store does.
	legacy := struct{ schemas.KVStore }{kv}
	a := testAffinity(legacy)
	ctx := sessionCtx("legacy")
	route := routeOf(schemas.OpenAI, "gpt-4o")
	key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
	a.Observe(ctx, route, servedBy(route, "key-a", false))
	a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool)
	a.Observe(ctx, route, servedBy(route, "key-b", false))
	a.Observe(ctx, route, schemas.RouteOutcome{Err: &schemas.BifrostError{}})
	if got, _ := SessionStateString(kv, key); got != "key-a" {
		t.Fatalf("legacy store changed an existing binding without atomic comparison: %q", got)
	}
}

func TestSessionAffinityExpiredAttemptCannotBindAgain(t *testing.T) {
	kv := newClockKVStore()
	a := testAffinity(kv)
	ctx := sessionCtx("expired")
	route := routeOf(schemas.OpenAI, "gpt-4o")
	key := SessionStateKey(ctx, SessionStateKindKey, "openai", "gpt-4o")
	_ = kv.SetWithTTL(key, "key-a", time.Second)
	a.ResolveKey(ctx, schemas.OpenAI, "gpt-4o", sessionTestPool)
	kv.advance(2 * time.Second)
	a.Observe(ctx, route, servedBy(route, "key-a", false))
	if got, ok := SessionStateString(kv, key); ok {
		t.Fatalf("late attempt resurrected expired binding %q", got)
	}
	fresh := sessionCtx("expired")
	a.ResolveKey(fresh, schemas.OpenAI, "gpt-4o", sessionTestPool)
	a.Observe(fresh, route, servedBy(route, "key-b", false))
	if got, _ := SessionStateString(kv, key); got != "key-b" {
		t.Fatalf("fresh turn did not bind: %q", got)
	}
}

func TestRequestRequiresAffinityNativePlacement(t *testing.T) {
	for _, native := range []schemas.RequestAffinity{
		schemas.RequestAffinityUnknown, schemas.RequestAffinityPortable, schemas.RequestAffinityContinuation,
		schemas.RequestAffinityRequired, schemas.RequestAffinity(99),
	} {
		t.Run(fmt.Sprint(native), func(t *testing.T) {
			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			defer ctx.Cancel()
			ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
			ctx.SetValue(schemas.BifrostContextKeyRawRequestBodyAffinity, native)
			r := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{}}}
			if got := RequestRequiresAffinity(ctx, r); got != (native != schemas.RequestAffinityPortable) {
				t.Fatalf("native placement requirement = %v", got)
			}
			r.ResponsesRequest.Params.PreviousResponseID = schemas.Ptr("stored")
			if !RequestRequiresAffinity(ctx, r) {
				t.Fatal("native classification erased the typed continuation")
			}
			wantProof := native == schemas.RequestAffinityPortable || native == schemas.RequestAffinityContinuation
			if got := requestHasOnlyContinuationReference(ctx, r); got != wantProof {
				t.Fatalf("continuation-only proof = %v, want %v", got, wantProof)
			}
			r.ResponsesRequest.Params.ExtraParams = map[string]any{"environment_id": "stored-environment"}
			if requestHasOnlyContinuationReference(ctx, r) {
				t.Fatal("placing a continuation authorized an unrelated environment")
			}
		})
	}
	parent := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer parent.Cancel()
	parent.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
	parent.SetValue(schemas.BifrostContextKeyRawRequestBodyAffinity, schemas.RequestAffinityRequired)
	parent.RequireRequestAffinity()
	child := schemas.NewBifrostContext(parent, schemas.NoDeadline)
	defer child.Cancel()
	ClearContextForInternalRequest(child)
	plain := &schemas.BifrostRequest{ResponsesRequest: &schemas.BifrostResponsesRequest{}}
	if requestRequiresAffinity(child, plain) {
		t.Fatal("an internal request inherited the caller's placement")
	}
	if child.Value(schemas.BifrostContextKeyRawRequestBodyAffinity) != nil {
		t.Fatal("internal raw placement was not cleared")
	}
	if !requestRequiresAffinity(parent, plain) {
		t.Fatal("clearing the child changed its parent")
	}
}

func TestRequestRequiresAffinityMediaParams(t *testing.T) {
	for name, request := range map[string]func(map[string]any) *schemas.BifrostRequest{
		"speech": func(p map[string]any) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{SpeechRequest: &schemas.BifrostSpeechRequest{Params: &schemas.SpeechParameters{ExtraParams: p}}}
		},
		"transcription": func(p map[string]any) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{TranscriptionRequest: &schemas.BifrostTranscriptionRequest{Params: &schemas.TranscriptionParameters{ExtraParams: p}}}
		},
		"image generation": func(p map[string]any) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{ImageGenerationRequest: &schemas.BifrostImageGenerationRequest{Params: &schemas.ImageGenerationParameters{ExtraParams: p}}}
		},
		"image edit": func(p map[string]any) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{ImageEditRequest: &schemas.BifrostImageEditRequest{Params: &schemas.ImageEditParameters{ExtraParams: p}}}
		},
		"video generation": func(p map[string]any) *schemas.BifrostRequest {
			return &schemas.BifrostRequest{VideoGenerationRequest: &schemas.BifrostVideoGenerationRequest{Params: &schemas.VideoGenerationParameters{ExtraParams: p}}}
		},
	} {
		for _, tc := range []struct {
			name   string
			params map[string]any
			want   bool
		}{
			{"plain hints", map[string]any{"previous_text": "files/not-a-resource", "seed": 12}, false},
			{"empty samples", map[string]any{"previous_request_ids": []string{}}, false},
			{"previous sample", map[string]any{"previous_request_ids": []string{"stored"}}, true},
			{"next sample", map[string]any{"next_request_ids": []any{"stored"}}, true},
			{"cached content", map[string]any{"cached_content": "cachedContents/stored"}, true},
			{"draft task", map[string]any{"draft_task_id": "stored"}, true},
			{"environment", map[string]any{"environment_id": "stored"}, true},
			{"credit", map[string]any{"fallback_credit_token": "opaque"}, true},
			{"private audio", map[string]any{"cloud_storage_url": "s3://account/audio.wav"}, true},
			{"public audio", map[string]any{"cloud_storage_url": "https://example.com/audio.wav"}, false},
			{"private audio pointer", map[string]any{"cloud_storage_url": schemas.Ptr("s3://account/audio.wav")}, true},
			{"public audio pointer", map[string]any{"cloud_storage_url": schemas.Ptr("https://example.com/audio.wav")}, false},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				if got := RequestRequiresAffinity(nil, request(tc.params)); got != tc.want {
					t.Fatalf("affinity = %v, want %v", got, tc.want)
				}
			})
		}
	}
	r := &schemas.BifrostRequest{SpeechRequest: &schemas.BifrostSpeechRequest{Params: &schemas.SpeechParameters{PronunciationDictionaryLocators: []schemas.SpeechPronunciationDictionaryLocator{{PronunciationDictionaryID: "stored"}}}}}
	if !RequestRequiresAffinity(nil, r) {
		t.Fatal("a stored pronunciation dictionary was portable")
	}
}

func TestRequestRequiresAffinityReplayMetadata(t *testing.T) {
	for name, annotation := range map[string]schemas.ResponsesOutputMessageContentTextAnnotation{
		"file":               {FileID: schemas.Ptr("stored")},
		"container":          {ContainerID: schemas.Ptr("stored")},
		"encrypted citation": {EncryptedIndex: schemas.Ptr("opaque")},
		"public citation":    {URL: schemas.Ptr("https://example.com"), Text: schemas.Ptr("plain")},
	} {
		t.Run(name, func(t *testing.T) {
			r := &schemas.BifrostRequest{ResponsesRequest: &schemas.BifrostResponsesRequest{Input: []schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{{ResponsesOutputMessageContentText: &schemas.ResponsesOutputMessageContentText{Annotations: []schemas.ResponsesOutputMessageContentTextAnnotation{annotation}}}}}}}}}
			if got := RequestRequiresAffinity(nil, r); got != (name != "public citation") {
				t.Fatalf("citation affinity = %v", got)
			}
		})
	}
	for _, kind := range []string{"direct", "code_execution_20260120"} {
		r := &schemas.BifrostRequest{ResponsesRequest: &schemas.BifrostResponsesRequest{Input: []schemas.ResponsesMessage{{Type: schemas.Ptr(schemas.ResponsesMessageTypeFunctionCall), ResponsesToolMessage: &schemas.ResponsesToolMessage{Caller: &schemas.ResponsesToolCaller{Type: kind}}}}}}
		if got := RequestRequiresAffinity(nil, r); got != (kind != "direct") {
			t.Fatalf("caller %s affinity = %v", kind, got)
		}
	}
}

func TestRequestRequiresAffinityVoice(t *testing.T) {
	for _, tc := range []struct {
		provider schemas.ModelProvider
		want     bool
	}{
		{schemas.Elevenlabs, true},
		{"speech-endpoint", true},
		{"", true},
		{schemas.OpenAI, false},
		{schemas.Gemini, false},
	} {
		r := &schemas.BifrostRequest{SpeechRequest: &schemas.BifrostSpeechRequest{
			Provider: tc.provider,
			Params:   &schemas.SpeechParameters{VoiceConfig: &schemas.SpeechVoiceInput{Voice: schemas.Ptr("selected-voice")}},
		}}
		if got := RequestRequiresAffinity(nil, r); got != tc.want {
			t.Fatalf("%s voice affinity = %v, want %v", tc.provider, got, tc.want)
		}
	}
}

// sessionReadFailureStore exposes real compare operations while controlling only reads.
// Hiding VersionedKVStore below exercises the original external-store contract too.
type sessionReadFailureStore struct {
	*mockKVStore
	read func(string) (any, uint64, error)
}

func (s *sessionReadFailureStore) Get(key string) (any, error) {
	value, _, err := s.read(key)
	return value, err
}

func (s *sessionReadFailureStore) GetWithVersion(key string) (any, uint64, error) {
	return s.read(key)
}

func TestSessionAffinityReadFailures(t *testing.T) {
	for _, versioned := range []bool{false, true} {
		for _, required := range []bool{false, true} {
			for _, scope := range []string{"route", "key"} {
				for _, tc := range []struct {
					name        string
					value       any
					version     uint64
					err         error
					unavailable bool
				}{
					{name: "store unavailable", err: errors.New("connection lost"), unavailable: true},
					{name: "matching error text is not absence", err: errors.New("key not found"), unavailable: true},
					{name: "wrapped absence", err: fmt.Errorf("lookup: %w", schemas.ErrKeyNotFound)},
					{name: "empty legacy result"},
					{name: "invalid stored value", value: 42, version: 7, unavailable: true},
					{name: "empty stored value", value: "", version: 7, unavailable: true},
					{name: "nil stored generation", version: 7, unavailable: versioned},
				} {
					t.Run(fmt.Sprintf("%s/%s/versioned=%v/required=%v", scope, tc.name, versioned, required), func(t *testing.T) {
						fault := &sessionReadFailureStore{mockKVStore: newMockKVStore(), read: func(string) (any, uint64, error) {
							return tc.value, tc.version, tc.err
						}}
						var kv schemas.KVStore = fault
						if !versioned {
							kv = struct{ schemas.KVStore }{fault}
						}
						ctx := sessionCtx("read")
						defer ctx.Cancel()
						if required {
							ctx.RequireRequestAffinity()
						}
						a := testAffinity(kv)
						if scope == "route" {
							chain := []schemas.Route{routeOf(schemas.OpenAI, "m"), routeOf(schemas.Azure, "m")}
							got := a.ResolveRoute(ctx, routeOf("", "m"), chain)
							if !slices.Equal(got, chain) {
								t.Fatalf("unreadable route reordered the request: %+v", got)
							}
						} else if key, ok := a.ResolveKey(ctx, schemas.OpenAI, "m", sessionTestPool); ok {
							t.Fatalf("unreadable key selected %q", key.ID)
						}
						err := sessionAffinityPlacementError(ctx)
						if want := required && tc.unavailable; (err != nil) != want {
							t.Fatalf("placement error = %+v, want unavailable=%v", err, want)
						}
						if err != nil && (err.StatusCode == nil || *err.StatusCode != http.StatusConflict ||
							err.Type == nil || *err.Type != schemas.SessionAffinityUnavailable) {
							t.Fatalf("unreadable placement returned the wrong error: %+v", err)
						}
					})
				}
			}
		}
	}

	t.Run("a portable success replaces the corrupt generation it observed", func(t *testing.T) {
		kv := newMockKVStore()
		a := testAffinity(kv)
		ctx := sessionCtx("corrupt")
		defer ctx.Cancel()
		requested, served := routeOf("", "m"), routeOf(schemas.OpenAI, "m")
		routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "m")
		keyKey := SessionStateKey(ctx, SessionStateKindKey, "openai", "m")
		_ = kv.SetWithTTL(routeKey, nil, time.Minute)
		_ = kv.SetWithTTL(keyKey, nil, time.Minute)
		a.ResolveRoute(ctx, requested, []schemas.Route{served})
		a.ResolveKey(ctx, schemas.OpenAI, "m", sessionTestPool)
		a.Observe(ctx, requested, servedBy(served, "key-b", false))
		if route, _ := SessionStateString(kv, routeKey); route != "openai/m" {
			t.Fatalf("served request could not replace corrupt route generation: %q", route)
		}
		if key, _ := SessionStateString(kv, keyKey); key != "key-b" {
			t.Fatalf("served request could not replace corrupt key generation: %q", key)
		}
	})
}

func TestSessionAffinityReadFailureRefusesBeforeDispatch(t *testing.T) {
	for _, versioned := range []bool{false, true} {
		for _, scope := range []string{"route", "key"} {
			for _, stateful := range []bool{false, true} {
				for _, stream := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/versioned=%v/stateful=%v/stream=%v", scope, versioned, stateful, stream), func(t *testing.T) {
						u := newScenarioUpstream(t)
						u.answer("sk-a", http.StatusTooManyRequests)
						u.answer("sk-b", http.StatusTooManyRequests)
						account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{
							provA: {scenarioKey("a", 1), scenarioKey("b", 1)},
						})
						setMaxRetries(account, provA, 0)
						ctx := sessionCtx("unreadable")
						defer ctx.Cancel()
						readKey := SessionStateKey(ctx, SessionStateKindKey, string(provA), "m")
						var router *scenarioRouter
						provider := provA
						if scope == "route" {
							provider = ""
							router = &scenarioRouter{route: chainOf(provA)}
							readKey = SessionStateKey(ctx, SessionStateKindRoute, "", "m")
						}
						base := newMockKVStore()
						fault := &sessionReadFailureStore{mockKVStore: base, read: func(key string) (any, uint64, error) {
							if key == readKey {
								return nil, 0, errors.New("session store unavailable")
							}
							return base.GetWithVersion(key)
						}}
						var kv schemas.KVStore = fault
						if !versioned {
							kv = struct{ schemas.KVStore }{fault}
						}
						client := scenarioClient(t, account, router, kv)
						req := &schemas.BifrostResponsesRequest{Provider: provider, Model: "m",
							Input: []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}},
						}
						if stateful {
							req.Input = append([]schemas.ResponsesMessage{{Type: schemas.Ptr(schemas.ResponsesMessageTypeReasoning),
								ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: schemas.Ptr("opaque")}}}, req.Input...)
						}
						var bifrostErr *schemas.BifrostError
						if stream {
							_, bifrostErr = client.ResponsesStreamRequest(ctx, req)
						} else {
							_, bifrostErr = client.ResponsesRequest(ctx, req)
						}
						wantStatus, wantCalls := http.StatusTooManyRequests, 1
						if stateful {
							wantStatus, wantCalls = http.StatusConflict, 0
						}
						requireStatus(t, bifrostErr, wantStatus, "")
						if stateful && (bifrostErr.Type == nil || *bifrostErr.Type != schemas.SessionAffinityUnavailable) {
							t.Fatalf("want unavailable placement, got %+v", bifrostErr)
						}
						if calls := u.count("sk-a") + u.count("sk-b"); calls != wantCalls {
							t.Fatalf("provider calls = %d, want %d", calls, wantCalls)
						}
					})
				}
			}
		}
	}
}

// These two requests read one generation before either completes. A failure is
// not an update and must not prevent the concurrent success from refreshing it.
func TestSessionAffinityConcurrentFailureKeepsSuccessfulPlacement(t *testing.T) {
	for _, failFirst := range []bool{false, true} {
		for _, replacement := range []bool{false, true} {
			t.Run(fmt.Sprintf("failure-first=%v/replacement=%v", failFirst, replacement), func(t *testing.T) {
				kv := newMockKVStore()
				a := testAffinity(kv)
				failed, success := sessionCtx("concurrent-outcomes"), sessionCtx("concurrent-outcomes")
				defer failed.Cancel()
				defer success.Cancel()
				requested, route := routeOf("", "m"), routeOf(schemas.OpenAI, "m")
				routeKey := SessionStateKey(failed, SessionStateKindRoute, "", "m")
				keyKey := SessionStateKey(failed, SessionStateKindKey, "openai", "m")
				_ = kv.SetWithTTL(routeKey, "openai/m", time.Minute)
				_ = kv.SetWithTTL(keyKey, "key-a", time.Minute)
				_, routeVersion, _ := kv.GetWithVersion(routeKey)
				_, keyVersion, _ := kv.GetWithVersion(keyKey)
				for _, ctx := range []*schemas.BifrostContext{failed, success} {
					a.ResolveRoute(ctx, requested, []schemas.Route{route})
					a.ResolveKey(ctx, schemas.OpenAI, "m", sessionTestPool)
				}
				wantKey := "key-a"
				if replacement {
					wantKey = "key-b"
				}
				fail := func() { a.Observe(failed, requested, schemas.RouteOutcome{Err: &schemas.BifrostError{}}) }
				serve := func() { a.Observe(success, requested, servedBy(route, wantKey, false)) }
				if failFirst {
					fail()
					serve()
				} else {
					serve()
					fail()
				}
				gotRoute, newRouteVersion, _ := kv.GetWithVersion(routeKey)
				gotKey, newKeyVersion, _ := kv.GetWithVersion(keyKey)
				if gotRoute != "openai/m" || gotKey != wantKey {
					t.Fatalf("concurrent outcomes lost successful placement: route=%v key=%v", gotRoute, gotKey)
				}
				if newRouteVersion == routeVersion || newKeyVersion == keyVersion {
					t.Fatalf("successful request failed to refresh its observed generation: route %d->%d, key %d->%d",
						routeVersion, newRouteVersion, keyVersion, newKeyVersion)
				}
			})
		}
	}
}

// A plugin may replace the request object, so checking only the caller's original
// pointer after a failed attempt cannot recover the placement that the hook added.
type sessionStatePreLLMPlugin struct {
	fakeRoutingPlugin
	provider     schemas.ModelProvider
	replace      bool
	shortCircuit bool
	mu           sync.Mutex
	seen         []schemas.ModelProvider
}

func (p *sessionStatePreLLMPlugin) PreLLMHook(_ *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	provider, _, _ := req.GetRequestFields()
	p.mu.Lock()
	p.seen = append(p.seen, provider)
	p.mu.Unlock()
	if provider != p.provider {
		return req, nil, nil
	}
	if p.replace {
		copy := *req
		req = &copy
		if req.ResponsesRequest != nil {
			response := *req.ResponsesRequest
			req.ResponsesRequest = &response
		}
		if req.ChatRequest != nil {
			chat := *req.ChatRequest
			req.ChatRequest = &chat
		}
	}
	if req.ResponsesRequest != nil {
		params := schemas.ResponsesParameters{}
		if req.ResponsesRequest.Params != nil {
			params = *req.ResponsesRequest.Params
		}
		params.PreviousResponseID = schemas.Ptr("stored-response")
		req.ResponsesRequest.Params = &params
	}
	if req.ChatRequest != nil {
		req.ChatRequest.Input = append(slices.Clone(req.ChatRequest.Input), schemas.ChatMessage{
			Role:                 schemas.ChatMessageRoleAssistant,
			ChatAssistantMessage: &schemas.ChatAssistantMessage{ReasoningDetails: []schemas.ChatReasoningDetails{{Signature: schemas.Ptr("stored-signature")}}},
		})
	}
	if p.shortCircuit {
		return req, &schemas.LLMPluginShortCircuit{Error: &schemas.BifrostError{
			StatusCode: schemas.Ptr(http.StatusServiceUnavailable), Error: &schemas.ErrorField{Message: "plugin refused the stored continuation"},
		}}, nil
	}
	return req, nil, nil
}

func TestSessionStatefulPreLLMHookKeepsLastUsableStream(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement=%v", replace), func(t *testing.T) {
			primary, fallback := newTTFTUpstream(), newTTFTUpstream()
			client := newTTFTTestClient(t, primary.slowOpenAIHandler(100*time.Millisecond), fallback.slowAnthropicHandler(0))
			plugin := &sessionStatePreLLMPlugin{fakeRoutingPlugin: fakeRoutingPlugin{name: "add-stored-state"}, provider: schemas.OpenAI, replace: replace}
			if err := client.ReloadPlugin(plugin, []schemas.PluginType{schemas.PluginTypeLLM}); err != nil {
				t.Fatal(err)
			}
			ctx := ttftContext(20 * time.Millisecond)
			defer ctx.Cancel()
			stream, bifrostErr := client.ChatCompletionStreamRequest(ctx, ttftChatRequest(anthropicFallback))
			if bifrostErr != nil {
				t.Fatalf("hook-added state lost its only usable attempt: %s", bifrostErr.GetErrorString())
			}
			if content, errs := drainChatStream(stream); content != "hello" || len(errs) != 0 {
				t.Fatalf("stream content=%q errors=%v, want complete primary response", content, errs)
			}
			if primary.hits.Load() != 1 || fallback.hits.Load() != 0 {
				t.Fatalf("primary/fallback calls = %d/%d, want 1/0", primary.hits.Load(), fallback.hits.Load())
			}
		})
	}
}

func TestSessionStatefulPreLLMHookStopsFallbacks(t *testing.T) {
	for _, target := range []schemas.ModelProvider{provA, provB} {
		for _, replace := range []bool{false, true} {
			for _, shortCircuit := range []bool{false, true} {
				for _, stream := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/replacement=%v/short-circuit=%v/stream=%v", target, replace, shortCircuit, stream), func(t *testing.T) {
						u := newScenarioUpstream(t)
						u.answer("sk-a", http.StatusTooManyRequests)
						u.answer("sk-b", http.StatusTooManyRequests)
						u.answer("sk-c", http.StatusTooManyRequests)
						account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{
							provA: {scenarioKey("a", 1)}, provB: {scenarioKey("b", 1)}, provC: {scenarioKey("c", 1)},
						})
						for _, provider := range []schemas.ModelProvider{provA, provB, provC} {
							setMaxRetries(account, provider, 0)
						}
						plugin := &sessionStatePreLLMPlugin{fakeRoutingPlugin: fakeRoutingPlugin{name: "add-stored-state"},
							provider: target, replace: replace, shortCircuit: shortCircuit}
						client := newStreamTestClient(t, account, plugin)
						ctx := sessionCtx("hook")
						defer ctx.Cancel()
						req := &schemas.BifrostResponsesRequest{Provider: provA, Model: "m",
							Fallbacks: []schemas.Fallback{{Provider: provB, Model: "m"}, {Provider: provC, Model: "m"}},
							Input:     []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}},
						}
						var bifrostErr *schemas.BifrostError
						if stream {
							_, bifrostErr = client.ResponsesStreamRequest(ctx, req)
						} else {
							_, bifrostErr = client.ResponsesRequest(ctx, req)
						}
						if bifrostErr == nil {
							t.Fatal("expected the attempted provider or plugin failure")
						}
						wantA, wantB := 1, 0
						wantSeen := []schemas.ModelProvider{provA}
						if target == provB {
							wantSeen = append(wantSeen, provB)
							if !shortCircuit {
								wantB = 1
							}
						} else if shortCircuit {
							wantA = 0
						}
						requireHits(t, u, map[string]int{"sk-a": wantA, "sk-b": wantB, "sk-c": 0})
						plugin.mu.Lock()
						defer plugin.mu.Unlock()
						if !slices.Equal(plugin.seen, wantSeen) {
							t.Fatalf("hooks reached providers %v after state required %s, want %v", plugin.seen, target, wantSeen)
						}
					})
				}
			}
		}
	}
}

func TestSessionStatefulPreLLMHookKeepsUnavailableRoute(t *testing.T) {
	for _, unavailable := range []string{"omitted route", "unreadable route", "store failure"} {
		for _, replace := range []bool{false, true} {
			for _, stream := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/replacement=%v/stream=%v", unavailable, replace, stream), func(t *testing.T) {
					u := newScenarioUpstream(t)
					u.answer("sk-b", http.StatusTooManyRequests)
					account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{provB: {scenarioKey("b", 1)}})
					setMaxRetries(account, provB, 0)
					ctx := sessionCtx("late-state")
					defer ctx.Cancel()
					base := newMockKVStore()
					routeKey := SessionStateKey(ctx, SessionStateKindRoute, "", "m")
					_ = base.SetWithTTL(routeKey, "prov-a/m", time.Minute)
					var kv schemas.KVStore = base
					if unavailable == "unreadable route" {
						_ = base.SetWithTTL(routeKey, nil, time.Minute)
					} else if unavailable == "store failure" {
						kv = &sessionReadFailureStore{mockKVStore: base, read: func(key string) (any, uint64, error) {
							if key == routeKey {
								return nil, 0, errors.New("session store unavailable")
							}
							return base.GetWithVersion(key)
						}}
					}
					router := &scenarioRouter{route: chainOf(provB)}
					plugin := &sessionStatePreLLMPlugin{fakeRoutingPlugin: fakeRoutingPlugin{name: "add-stored-state"}, provider: provB, replace: replace}
					client, err := Init(context.Background(), schemas.BifrostConfig{
						Account: account, Logger: NewDefaultLogger(schemas.LogLevelError), KVStore: kv,
						LLMPlugins: []schemas.LLMPlugin{router, plugin},
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(client.Shutdown)
					req := &schemas.BifrostResponsesRequest{Model: "m",
						Input: []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}},
					}
					var bifrostErr *schemas.BifrostError
					if stream {
						_, bifrostErr = client.ResponsesStreamRequest(ctx, req)
					} else {
						_, bifrostErr = client.ResponsesRequest(ctx, req)
					}
					requireStatus(t, bifrostErr, http.StatusConflict, schemas.SessionAffinityUnavailable)
					requireHits(t, u, map[string]int{"sk-b": 0})
				})
			}
		}
	}
}

func TestSessionAffinityDeferredPlacementDoesNotReachInternalRequest(t *testing.T) {
	parent := sessionCtx("parent")
	defer parent.Cancel()
	if setSessionAffinityUnavailable(parent, "The original route is unavailable") {
		t.Fatal("a portable request was refused")
	}
	if err := sessionAffinityPlacementError(parent); err != nil {
		t.Fatalf("portable request received a placement error: %+v", err)
	}
	child := schemas.NewBifrostContext(parent, schemas.NoDeadline)
	defer child.Cancel()
	ClearContextForInternalRequest(child)
	child.RequireRequestAffinity()
	if err := sessionAffinityPlacementError(child); err != nil {
		t.Fatalf("internal request inherited the caller's unavailable placement: %+v", err)
	}
	parent.RequireRequestAffinity()
	if err := sessionAffinityPlacementError(parent); err == nil {
		t.Fatal("adding provider state erased the original unavailable placement")
	}
}

// TestSessionOriginRequiresSuccessfulNativeUnary exercises the worker and native
// HTTP adapter. A passthrough error remains byte-for-byte visible without becoming
// a successful placement; post-hook recovery is not upstream success either.
func TestSessionOriginRequiresSuccessfulNativeUnary(t *testing.T) {
	for _, status := range []int{200, 302, 401, 429, 500} {
		t.Run(fmt.Sprintf("raw_status_%d", status), func(t *testing.T) {
			body := fmt.Sprintf("{\"status\":%d}", status)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_, _ = w.Write([]byte(body))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			kv := newMockKVStore()
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("unary-origin")
			defer ctx.Cancel()
			resp, bifrostErr := client.Passthrough(ctx, schemas.OpenAI, &schemas.BifrostPassthroughRequest{Provider: schemas.OpenAI, Model: "gpt-4", Method: http.MethodPost, Path: "/v1/opaque", Body: []byte("{}")})
			if bifrostErr != nil || resp == nil || resp.StatusCode != status || string(resp.Body) != body {
				t.Fatalf("wire changed: response=%+v error=%+v", resp, bifrostErr)
			}
			bound, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4"))
			if status == 200 {
				if !found || bound != "key-a" {
					t.Fatalf("successful native response did not bind key-a: %q, %v", bound, found)
				}
			} else if found {
				t.Fatalf("failed raw HTTP %d created origin %q", status, bound)
			}
		})
	}
}

type sessionOriginPlugin struct {
	pre  func(*schemas.BifrostContext, *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error)
	post func(*schemas.BifrostContext, *schemas.BifrostResponse, *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error)
}

func (*sessionOriginPlugin) GetName() string { return "session-origin-test" }
func (*sessionOriginPlugin) Cleanup() error  { return nil }
func (*sessionOriginPlugin) PreRequestHook(*schemas.BifrostContext, *schemas.BifrostRequest) error {
	return nil
}
func (p *sessionOriginPlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if p.pre != nil {
		return p.pre(ctx, req)
	}
	return req, nil, nil
}
func (p *sessionOriginPlugin) PostLLMHook(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	if p.post != nil {
		return p.post(ctx, resp, err)
	}
	return resp, err, nil
}
func sessionOriginSyntheticResponse() *schemas.BifrostResponse {
	return &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Choices: []schemas.BifrostResponseChoice{{Index: 0, ChatNonStreamResponseChoice: &schemas.ChatNonStreamResponseChoice{Message: &schemas.ChatMessage{Role: schemas.ChatMessageRoleAssistant, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("cached")}}}}},
	}}
}

func TestSessionOriginPluginSuccessDoesNotBind(t *testing.T) {
	for _, mode := range []string{"fallback_cache", "post_hook_recovery", "primary_cache"} {
		t.Run(mode, func(t *testing.T) {
			var mu sync.Mutex
			var hits []string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				hits = append(hits, r.Header.Get("Authorization"))
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"message":"synthetic upstream failure","type":"invalid_request_error"}}`))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			for _, provider := range []schemas.ModelProvider{schemas.OpenAI, schemas.Anthropic} {
				account.AddProviderWithBaseURL(provider, 1, 1, upstream.URL)
				account.configs[provider].NetworkConfig.MaxRetries = 0
			}
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{{ID: "key-b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			hook := &sessionOriginPlugin{}
			switch mode {
			case "fallback_cache", "primary_cache":
				hook.pre = func(_ *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
					provider, _, _ := req.GetRequestFields()
					if mode == "primary_cache" || provider == schemas.Anthropic {
						return req, &schemas.LLMPluginShortCircuit{Response: sessionOriginSyntheticResponse()}, nil
					}
					return req, nil, nil
				}
			case "post_hook_recovery":
				hook.post = func(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
					if err != nil {
						return sessionOriginSyntheticResponse(), nil, nil
					}
					return resp, err, nil
				}
			}
			kv := newMockKVStore()
			client, err := Init(context.Background(), schemas.BifrostConfig{
				Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError),
				LLMPlugins: []schemas.LLMPlugin{&bareModelRouter{primary: schemas.OpenAI, fallbacks: []schemas.Fallback{{Provider: schemas.Anthropic, Model: "claude"}}}, hook},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("plugin-origin")
			defer ctx.Cancel()
			resp, bifrostErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{Model: "gpt-4", Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
			if bifrostErr != nil || resp == nil {
				t.Fatalf("plugin result lost: %+v", bifrostErr)
			}
			for _, key := range []string{
				SessionStateKey(ctx, SessionStateKindRoute, "", "gpt-4"),
				SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4"),
				SessionStateKey(ctx, SessionStateKindKey, string(schemas.Anthropic), "claude"),
			} {
				if value, found := SessionStateString(kv, key); found {
					t.Errorf("plugin-only success created binding %q", value)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			want := 1
			if mode == "primary_cache" {
				want = 0
			}
			if len(hits) != want || (want > 0 && hits[0] != "Bearer sk-a") {
				t.Fatalf("unexpected upstream attempts: %v", hits)
			}
		})
	}
}

func TestSessionOriginStreamPreambleIsNotSuccess(t *testing.T) {
	for _, raw := range []bool{false, true} {
		t.Run(fmt.Sprintf("raw=%v", raw), func(t *testing.T) {
			release := make(chan struct{})
			var releaseOnce sync.Once
			finish := func() { releaseOnce.Do(func() { close(release) }) }
			defer finish()
			var preamble, ending string
			provider, model := schemas.Anthropic, "claude"
			if raw {
				provider, model = schemas.OpenAI, "gpt-4"
				preamble = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"status\":\"in_progress\"}}\n\n"
				ending = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"server_error\",\"message\":\"synthetic failure\"}}\n\n"
			} else {
				preamble = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n"
				ending = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"synthetic failure\"}}\n\n"
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(preamble))
				w.(http.Flusher).Flush()
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				_, _ = w.Write([]byte(ending))
				w.(http.Flusher).Flush()
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(provider, 1, 1, upstream.URL)
			account.configs[provider].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(provider, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			kv := newMockKVStore()
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("stream-origin")
			defer ctx.Cancel()
			var stream chan *schemas.BifrostStreamChunk
			var bifrostErr *schemas.BifrostError
			if raw {
				stream, bifrostErr = client.PassthroughStream(ctx, provider, &schemas.BifrostPassthroughRequest{Provider: provider, Model: model, Method: http.MethodPost, Path: "/v1/responses", Body: []byte("{}")})
			} else {
				stream, bifrostErr = client.ChatCompletionStreamRequest(ctx, &schemas.BifrostChatRequest{Provider: provider, Model: model, Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
			}
			if bifrostErr != nil {
				finish()
				t.Fatalf("startup should retain native stream behavior: %+v", bifrostErr)
			}
			key := SessionStateKey(ctx, SessionStateKindKey, string(provider), model)
			early, earlyBound := SessionStateString(kv, key)
			finish()
			var rawBody strings.Builder
			sawError := false
			for chunk := range stream {
				if chunk == nil {
					continue
				}
				if chunk.BifrostPassthroughResponse != nil {
					rawBody.Write(chunk.BifrostPassthroughResponse.Body)
				}
				if chunk.BifrostError != nil {
					sawError = true
				}
			}
			if raw && rawBody.String() != preamble+ending {
				t.Fatalf("raw wire changed: %q", rawBody.String())
			}
			if !raw && !sawError {
				t.Fatal("native error disappeared")
			}
			if earlyBound {
				t.Errorf("stream startup bound %q before useful output", early)
			}
			if bound, found := SessionStateString(kv, key); found {
				t.Errorf("stream error without output created origin %q", bound)
			}
		})
	}
}

func BenchmarkSessionOriginNativeRequest(b *testing.B) {
	for _, session := range []bool{false, true} {
		for _, kind := range []struct{ streaming, scoped bool }{{}, {streaming: true}, {streaming: true, scoped: true}} {
			streaming := kind.streaming
			b.Run(fmt.Sprintf("session=%v/stream=%v/owned=%v", session, streaming, kind.scoped), func(b *testing.B) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if streaming {
						sseHandler(
							`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":null}]}`,
							`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`)(w, r)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","created":1,"model":"gpt-4","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
				}))
				defer upstream.Close()
				account := NewMockAccount()
				account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
				account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
				account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
				client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: newMockKVStore(), Logger: NewDefaultLogger(schemas.LogLevelError)})
				if err != nil {
					b.Fatal(err)
				}
				defer client.Shutdown()
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
					if session {
						ctx.SetValue(schemas.BifrostContextKeySessionID, "benchmark-origin")
					}
					req := &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "gpt-4", Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}}
					callCtx := ctx
					if kind.scoped {
						callCtx = ctx.WithPluginScope(schemas.Ptr("benchmark"))
					}
					if streaming {
						ch, err := client.ChatCompletionStreamRequest(callCtx, req)
						if err != nil {
							ctx.Cancel()
							b.Fatal(err)
						}
						for range ch {
						}
					} else {
						if _, err := client.ChatCompletionRequest(ctx, req); err != nil {
							ctx.Cancel()
							b.Fatal(err)
						}
					}
					ctx.Cancel()
				}
				b.StopTimer()
			})
		}
	}
}

type sessionOriginForwardingPolicy struct {
	schemas.SessionAffinity
	observed func(schemas.RouteOutcome)
}

func (p *sessionOriginForwardingPolicy) Observe(ctx *schemas.BifrostContext, requested schemas.Route, outcome schemas.RouteOutcome) {
	p.SessionAffinity.Observe(ctx, requested, outcome)
	if p.observed != nil {
		p.observed(outcome)
	}
}

func TestSessionOriginSnapshotKeepsIdentityAndGeneration(t *testing.T) {
	kv := newMockKVStore()
	policy := testAffinity(kv)
	requested := routeOf("", "gpt-4")
	served := routeOf(schemas.OpenAI, "gpt-4")
	ctx := attributed(sessionCtx("original-session"), "original-vk", "original-user")
	defer ctx.Cancel()
	ctx.SetValue(schemas.BifrostContextKeySessionTTL, 3*time.Minute)
	stampRequestedRoute(ctx, requested)
	policy.ResolveRoute(ctx, requested, []schemas.Route{served})
	policy.ResolveKey(ctx, served.Provider, served.Model, sessionTestPool)
	policy.Observe(ctx, requested, servedBy(served, "key-a", false))
	policy.ResolveRoute(ctx, requested, []schemas.Route{served})
	policy.ResolveKey(ctx, served.Provider, served.Model, sessionTestPool)
	origin := newSessionOrigin(ctx, policy, served.Provider, served.Model, "key-b")
	if origin == nil {
		t.Fatal("missing participating origin")
	}
	routeKey, keyKey := origin.routeKey, origin.keyKey

	// Another completed turn wins before this stream's late output. Neither a
	// changed request context nor a newer generation grants this old origin CAS.
	other := attributed(sessionCtx("original-session"), "original-vk", "original-user")
	defer other.Cancel()
	policy.ResolveRoute(other, requested, []schemas.Route{served})
	policy.ResolveKey(other, served.Provider, served.Model, sessionTestPool)
	policy.Observe(other, requested, servedBy(served, "key-c", false))
	ctx.SetValue(schemas.BifrostContextKeySessionID, "different-session")
	ctx.SetValue(schemas.BifrostContextKeySessionTTL, time.Hour)
	ctx.SetValue(schemas.BifrostContextKeySelectedKeyID, "forged-later-key")
	ctx.Grant().SetIdentity(&stubIdentity{virtualKeyID: "different-vk", userID: "different-user"})
	ctx.SetValue(sessionAffinityResolvedKey, sessionResolution{})
	client := &Bifrost{sessionAffinity: &sessionOriginForwardingPolicy{SessionAffinity: policy}}
	client.observeSessionOrigin(ctx, requested, origin, false, false)
	if value, _ := SessionStateString(kv, keyKey); value != "key-c" {
		t.Fatalf("late origin replaced winner: %q", value)
	}
	if value, _ := SessionStateString(kv, routeKey); value != RouteStateValue(served) {
		t.Fatalf("original namespace changed: %q", value)
	}
	if value, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(served.Provider), served.Model)); found {
		t.Fatalf("late origin leaked into new identity: %q", value)
	}
	if origin.keyID != "key-b" || origin.ttl != 3*time.Minute {
		t.Fatalf("origin was mutable: %+v", origin)
	}
}

func TestSessionOriginRelayCommitsOnlyMatchingHandoff(t *testing.T) {
	for _, mode := range []string{"matching", "matching_reused", "matching_with_raw_error", "other_attempt", "other_reused", "startup_only", "opaque_eof", "cancel_full_buffer"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := sessionCtx("relay-" + mode)
				defer ctx.Cancel()
				kv := newMockKVStore()
				policy := testAffinity(kv)
				served := routeOf(schemas.OpenAI, "gpt-4")
				stampRequestedRoute(ctx, served)
				policy.ResolveKey(ctx, served.Provider, served.Model, sessionTestPool)
				origin := newSessionOrigin(ctx, policy, served.Provider, served.Model, "key-a")
				done := make(chan schemas.RouteOutcome, 2)
				client := &Bifrost{sessionAffinity: &sessionOriginForwardingPolicy{SessionAffinity: policy, observed: func(outcome schemas.RouteOutcome) { done <- outcome }}}
				source := make(chan *schemas.BifrostStreamChunk, 2)
				switch mode {
				case "matching", "matching_reused":
					source <- &schemas.BifrostStreamChunk{StreamOrigin: origin}
				case "matching_with_raw_error":
					origin.failed.Store(true)
					source <- &schemas.BifrostStreamChunk{
						StreamOrigin: origin,
						BifrostPassthroughResponse: &schemas.BifrostPassthroughResponse{
							StatusCode: http.StatusOK, HasOutput: true, OutputTracked: true,
							ProviderError: &schemas.BifrostError{Error: &schemas.ErrorField{Message: "native error after useful output"}},
						},
					}
				case "other_attempt", "other_reused":
					source <- &schemas.BifrostStreamChunk{StreamOrigin: newSessionOrigin(ctx, policy, served.Provider, served.Model, "key-b")}
				case "startup_only":
					source <- &schemas.BifrostStreamChunk{}
				case "opaque_eof":
					source <- &schemas.BifrostStreamChunk{BifrostPassthroughResponse: &schemas.BifrostPassthroughResponse{StatusCode: 200, Body: []byte("opaque")}}
					origin.completed.Store(true)
				case "cancel_full_buffer":
					source <- &schemas.BifrostStreamChunk{}
					source <- &schemas.BifrostStreamChunk{StreamOrigin: origin}
				}
				close(source)
				stream := client.finishRequestStream(ctx, ctx, source, false, served, &served, origin, false, false, nil)
				if mode == "cancel_full_buffer" {
					// Do not make room for the marked chunk. Cancellation must
					// terminate the relay and report no served origin.
					synctest.Wait()
					ctx.Cancel()
					select {
					case outcome := <-done:
						if outcome.Served != nil {
							t.Fatal("a blocked, cancelled handoff bound origin")
						}
					case <-time.After(time.Second):
						t.Fatal("cancelled relay did not finish")
					}
				}
				for chunk := range stream {
					// The SDK caller owns the chunk after receiving it. Reusing its
					// storage must neither erase nor manufacture a confirmed origin.
					switch mode {
					case "matching_reused":
						*chunk = schemas.BifrostStreamChunk{}
					case "other_reused":
						*chunk = schemas.BifrostStreamChunk{StreamOrigin: origin}
					}
				}
				bound, found := SessionStateString(kv, origin.keyKey)
				want := mode == "matching" || mode == "matching_reused" || mode == "matching_with_raw_error" || mode == "opaque_eof"
				if found != want || (want && bound != "key-a") {
					t.Fatalf("mode %s binding=%q found=%v", mode, bound, found)
				}
				if mode != "cancel_full_buffer" {
					select {
					case <-done:
					default:
						t.Fatal("outcome not reported")
					}
				}
				select {
				case <-done:
					t.Fatal("outcome reported more than once")
				default:
				}
			})
		})
	}
}

func TestSessionOriginNativeOutputSurvivesLaterFailure(t *testing.T) {
	for _, raw := range []bool{false, true} {
		t.Run(fmt.Sprintf("raw=%v", raw), func(t *testing.T) {
			provider, model := schemas.Anthropic, "claude"
			wire := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\nevent: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\nevent: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"synthetic late failure\"}}\n\n"
			if raw {
				provider, model = schemas.OpenAI, "gpt-4"
				wire = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\nevent: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"server_error\",\"message\":\"synthetic late failure\"}}\n\n"
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(wire))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(provider, 1, 1, upstream.URL)
			account.configs[provider].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(provider, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			kv := newMockKVStore()
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("useful-before-error")
			defer ctx.Cancel()
			var stream chan *schemas.BifrostStreamChunk
			var bifrostErr *schemas.BifrostError
			if raw {
				stream, bifrostErr = client.PassthroughStream(ctx, provider, &schemas.BifrostPassthroughRequest{Model: model, Method: http.MethodPost, Path: "/v1/responses", Body: []byte("{}")})
			} else {
				stream, bifrostErr = client.ChatCompletionStreamRequest(ctx, &schemas.BifrostChatRequest{Provider: provider, Model: model, Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
			}
			if bifrostErr != nil {
				t.Fatalf("useful native output lost: %+v", bifrostErr)
			}
			var rawBody strings.Builder
			sawOutput, sawError := false, false
			for chunk := range stream {
				if chunk == nil {
					continue
				}
				if chunk.BifrostPassthroughResponse != nil {
					rawBody.Write(chunk.BifrostPassthroughResponse.Body)
					sawOutput = sawOutput || chunk.BifrostPassthroughResponse.HasOutput
					sawError = sawError || chunk.BifrostPassthroughResponse.GetProviderError() != nil
				}
				if chunk.BifrostChatResponse != nil {
					for _, choice := range chunk.BifrostChatResponse.Choices {
						sawOutput = sawOutput || (choice.ChatStreamResponseChoice != nil && choice.Delta.Content != nil && *choice.Delta.Content == "hello")
					}
				}
				sawError = sawError || chunk.BifrostError != nil
			}
			if !sawOutput || !sawError {
				t.Fatalf("did not preserve output then error: output=%v error=%v", sawOutput, sawError)
			}
			if raw && rawBody.String() != wire {
				t.Fatalf("raw bytes changed: %q", rawBody.String())
			}
			if bound, _ := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(provider), model)); bound != "key-a" {
				t.Fatalf("already handed-off native output lost origin: %q", bound)
			}
		})
	}
}

func TestSessionOriginPostHookOutcomeDoesNotInventOrigin(t *testing.T) {
	for _, status := range []int{0, 302, 403, 500} {
		t.Run(fmt.Sprintf("unary_status_%d", status), func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte("{\"ok\":true}"))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			hook := &sessionOriginPlugin{post: func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
				if status == 0 {
					return nil, nil, nil
				}
				copy := *response
				raw := *response.PassthroughResponse
				raw.StatusCode = status
				copy.PassthroughResponse = &raw
				return &copy, err, nil
			}}
			kv := newMockKVStore()
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, LLMPlugins: []schemas.LLMPlugin{hook}, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("post-hook-unary-origin")
			defer ctx.Cancel()
			response, bifrostErr := client.Passthrough(ctx, schemas.OpenAI, &schemas.BifrostPassthroughRequest{Model: "gpt-4", Method: http.MethodPost, Path: "/v1/opaque", Body: []byte("{}")})
			if (status == 0 && (response != nil || bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != 502)) || (status != 0 && (bifrostErr != nil || response == nil || response.StatusCode != status)) {
				t.Fatalf("post-hook result changed: %+v %+v", response, bifrostErr)
			}
			if value, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4")); found {
				t.Fatalf("post-hook failure/suppression created origin: %q", value)
			}
		})
	}
	t.Run("stream_http_error", func(t *testing.T) {
		wire := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(wire))
		}))
		defer upstream.Close()
		account := NewMockAccount()
		account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
		account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
		account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
		hook := &sessionOriginPlugin{post: func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
			if response == nil || response.PassthroughResponse == nil {
				return response, err, nil
			}
			copy := *response
			raw := *response.PassthroughResponse
			raw.StatusCode = http.StatusForbidden
			copy.PassthroughResponse = &raw
			return &copy, err, nil
		}}
		kv := newMockKVStore()
		client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, LLMPlugins: []schemas.LLMPlugin{hook}, Logger: NewDefaultLogger(schemas.LogLevelError)})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Shutdown()
		ctx := sessionCtx("post-hook-stream-origin")
		defer ctx.Cancel()
		stream, bifrostErr := client.PassthroughStream(ctx, schemas.OpenAI, &schemas.BifrostPassthroughRequest{Model: "gpt-4", Method: http.MethodPost, Path: "/v1/responses", Body: []byte("{}")})
		if bifrostErr != nil {
			t.Fatal(bifrostErr)
		}
		var body strings.Builder
		for chunk := range stream {
			if chunk != nil && chunk.BifrostPassthroughResponse != nil {
				if chunk.BifrostPassthroughResponse.StatusCode != http.StatusForbidden {
					t.Fatal("hook status lost")
				}
				body.Write(chunk.BifrostPassthroughResponse.Body)
			}
		}
		if body.String() != wire {
			t.Fatalf("hook stream bytes changed: %q", body.String())
		}
		if value, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4")); found {
			t.Fatalf("post-hook HTTP failure created origin: %q", value)
		}
	})
}

func TestSessionOriginSkippedAndBufferedNativeOutput(t *testing.T) {
	for _, mode := range []string{"skip_preamble", "buffer_content", "buffer_then_error"} {
		t.Run(mode, func(t *testing.T) {
			wire := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\nevent: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n"
			if mode == "buffer_then_error" {
				wire += "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"synthetic late failure\"}}\n\n"
			} else {
				wire += "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":1}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(wire))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.Anthropic, 1, 1, upstream.URL)
			account.configs[schemas.Anthropic].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			var buffered *schemas.BifrostResponse
			skipped := false
			hook := &sessionOriginPlugin{post: func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
				if mode == "skip_preamble" && !skipped && err == nil && response != nil && !response.HasStreamOutput() {
					skipped = true
					return nil, &schemas.BifrostError{StreamControl: &schemas.StreamControl{SkipStream: schemas.Ptr(true)}}, nil
				}
				if mode != "skip_preamble" {
					if buffered != nil {
						result := buffered
						buffered = nil
						return result, nil, nil
					}
					if err == nil && response.HasStreamOutput() {
						buffered = response
						skipped = true
						return nil, &schemas.BifrostError{StreamControl: &schemas.StreamControl{SkipStream: schemas.Ptr(true)}}, nil
					}
				}
				return response, err, nil
			}}
			kv := newMockKVStore()
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, LLMPlugins: []schemas.LLMPlugin{hook}, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("filtered-native-origin")
			defer ctx.Cancel()
			stream, bifrostErr := client.ChatCompletionStreamRequest(ctx, &schemas.BifrostChatRequest{Provider: schemas.Anthropic, Model: "claude", Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
			if bifrostErr != nil {
				t.Fatal(bifrostErr)
			}
			sawOutput := false
			for chunk := range stream {
				if chunk != nil && chunk.BifrostChatResponse != nil {
					for _, choice := range chunk.BifrostChatResponse.Choices {
						sawOutput = sawOutput || (choice.ChatStreamResponseChoice != nil && choice.Delta.Content != nil && *choice.Delta.Content == "hello")
					}
				}
			}
			if !skipped || !sawOutput {
				t.Fatalf("test did not exercise hook: skipped=%v output=%v", skipped, sawOutput)
			}
			bound, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.Anthropic), "claude"))
			if mode == "buffer_then_error" {
				if found {
					t.Fatalf("native failure recovered by hook created origin: %q", bound)
				}
			} else if !found || bound != "key-a" {
				t.Fatalf("successful filtered native output did not bind origin: %q, %v", bound, found)
			}
		})
	}
}

func TestSessionOriginLookupUsesActualCredential(t *testing.T) {
	for _, lookup := range []bool{false, true} {
		t.Run(fmt.Sprintf("lookup=%v", lookup), func(t *testing.T) {
			ctx := sessionCtx("lookup-origin")
			defer ctx.Cancel()
			requested := schemas.Route{Provider: schemas.OpenAI, Model: "gpt-4"}
			stampRequestedRoute(ctx, requested)
			kv := newMockKVStore()
			policy := NewSessionAffinity(kv, NewDefaultLogger(schemas.LogLevelError))
			client := &Bifrost{sessionAffinity: policy}
			origin := newSessionOrigin(ctx, policy, schemas.OpenAI, "gpt-4", "")
			if lookup {
				keys := []schemas.Key{{ID: "key-a"}, {ID: "key-b"}}
				var seen []string
				got, err := callAcrossKeys(ctx, schemas.Key{}, keys, origin, func(key schemas.Key) (string, *schemas.BifrostError) {
					seen = append(seen, key.ID)
					if key.ID == "key-a" {
						return "", &schemas.BifrostError{StatusCode: schemas.Ptr(404), Error: &schemas.ErrorField{Message: "not here"}}
					}
					return "stored-object", nil
				})
				if err != nil || got != "stored-object" || strings.Join(seen, ",") != "key-a,key-b" {
					t.Fatalf("lookup did not use both keys: result=%q err=%+v keys=%v", got, err, seen)
				}
			}
			// A later hook can change display metadata; it cannot change the worker receipt.
			ctx.SetValue(schemas.BifrostContextKeySelectedKeyID, "unrelated-key")
			origin.unarySuccess = true
			client.finishSessionUnary(ctx, requested, &requested, origin, false, false, sessionOriginSyntheticResponse(), nil)
			bound, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4"))
			if lookup {
				if !found || bound != "key-b" {
					t.Fatalf("lookup winner not bound: %q, %v", bound, found)
				}
			} else if found {
				t.Fatalf("multi-key operation invented an origin: %q", bound)
			}
		})
	}
}

func TestSessionOriginRecognizedPreambleEOFDoesNotBind(t *testing.T) {
	wire := "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"status\":\"in_progress\"}}\n\n"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(wire))
	}))
	defer upstream.Close()
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
	account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	ctx := sessionCtx("preamble-eof-origin")
	defer ctx.Cancel()
	stream, bifrostErr := client.PassthroughStream(ctx, schemas.OpenAI, &schemas.BifrostPassthroughRequest{Model: "gpt-4", Method: http.MethodPost, Path: "/v1/responses", Body: []byte("{}")})
	if bifrostErr != nil {
		t.Fatal(bifrostErr)
	}
	var body strings.Builder
	for chunk := range stream {
		if chunk != nil && chunk.BifrostPassthroughResponse != nil {
			body.Write(chunk.BifrostPassthroughResponse.Body)
		}
	}
	if body.String() != wire {
		t.Fatalf("preamble bytes changed: %q", body.String())
	}
	if bound, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4")); found {
		t.Fatalf("recognized preamble-only EOF created origin: %q", bound)
	}
}

func TestSessionOriginLateParticipationCannotReusePreviousAttempt(t *testing.T) {
	for _, derived := range []bool{false, true} {
		t.Run(fmt.Sprintf("derived=%v", derived), func(t *testing.T) {
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte("{\"native\":true}"))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			cached := false
			hook := &sessionOriginPlugin{pre: func(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
				if !cached {
					return req, nil, nil
				}
				ctx.SetValue(schemas.BifrostContextKeySessionAffinity, true)
				return req, &schemas.LLMPluginShortCircuit{Response: &schemas.BifrostResponse{PassthroughResponse: &schemas.BifrostPassthroughResponse{StatusCode: 200, Body: []byte("{\"cache\":true}")}}}, nil
			}}
			kv := newMockKVStore()
			var outcomes []schemas.RouteOutcome
			policy := &sessionOriginForwardingPolicy{SessionAffinity: NewSessionAffinity(kv, NewDefaultLogger(schemas.LogLevelError)), observed: func(outcome schemas.RouteOutcome) { outcomes = append(outcomes, outcome) }}
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, SessionAffinity: policy, LLMPlugins: []schemas.LLMPlugin{hook}, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("late-participation")
			defer ctx.Cancel()
			request := func() *schemas.BifrostPassthroughRequest {
				return &schemas.BifrostPassthroughRequest{Model: "gpt-4", Method: http.MethodPost, Path: "/v1/opaque", Body: []byte("{}")}
			}
			first, firstErr := client.Passthrough(ctx, schemas.OpenAI, request())
			if firstErr != nil || first == nil || len(outcomes) != 1 || outcomes[0].Served == nil {
				t.Fatalf("native setup failed: response=%+v err=%+v observations=%v", first, firstErr, outcomes)
			}
			next := ctx
			if derived {
				next = schemas.NewBifrostContext(ctx, time.Time{})
				defer next.Cancel()
			}
			next.SetValue(schemas.BifrostContextKeySessionAffinity, false)
			cached = true
			second, secondErr := client.Passthrough(next, schemas.OpenAI, request())
			if secondErr != nil || second == nil || string(second.Body) != "{\"cache\":true}" || calls.Load() != 1 {
				t.Fatalf("cache path changed: response=%+v err=%+v calls=%d", second, secondErr, calls.Load())
			}
			if len(outcomes) != 2 || outcomes[1].Served != nil || outcomes[1].KeyID != "" {
				t.Fatalf("cache answer inherited previous attempt origin: %+v", outcomes)
			}
		})
	}
}

func TestSessionOriginLookupSnapshotsExistingGeneration(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		concurrent, outside, stale bool
		pin                        string
	}{
		{name: "observed"}, {name: "newer_generation", concurrent: true}, {name: "bound_outside_pool", outside: true},
		{name: "caller_id", pin: "id"}, {name: "caller_name", pin: "name"}, {name: "routing_rule", pin: "rule"}, {name: "direct", pin: "direct"},
		{name: "caller_id_after_earlier_selection", pin: "id", stale: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			concurrent := tc.concurrent
			ctx := sessionCtx("lookup-generation")
			defer ctx.Cancel()
			kv := newMockKVStore()
			key := SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "")
			kv.SetWithTTL(key, "key-a", time.Hour)
			_, beforeGeneration, _ := kv.GetWithVersion(key)
			var mu sync.Mutex
			var calls []string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				credential := r.Header.Get("Authorization")
				mu.Lock()
				calls = append(calls, credential)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				if credential == "Bearer sk-a" {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte("{\"error\":{\"message\":\"response not here\",\"type\":\"not_found_error\"}}"))
					return
				}
				if concurrent {
					kv.SetWithTTL(key, "key-c", time.Hour)
				}
				_, _ = w.Write([]byte("{\"id\":\"resp-b\",\"object\":\"response\",\"model\":\"gpt-4\",\"status\":\"completed\",\"output\":[]}"))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
			keys := []schemas.Key{
				{ID: "key-a", Name: "a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
				{ID: "key-b", Name: "b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
			}
			if tc.outside {
				keys = keys[1:]
			}
			account.SetKeysForProvider(schemas.OpenAI, keys)
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			if tc.stale {
				client.sessionAffinity.ResolveKey(ctx, schemas.OpenAI, "", keys)
			}
			switch tc.pin {
			case "id":
				ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "key-b")
			case "name":
				ctx.SetValue(schemas.BifrostContextKeyAPIKeyName, "b")
			case "rule":
				setRoutingPin(ctx, "key-b")
			case "direct":
				ctx.SetValue(schemas.BifrostContextKeyDirectKey, keys[len(keys)-1])
			}
			response, bifrostErr := client.ResponsesRetrieveRequest(ctx, &schemas.BifrostResponsesRetrieveRequest{Provider: schemas.OpenAI, ResponseID: "resp-b"})
			if bifrostErr != nil || response == nil || response.ID == nil || *response.ID != "resp-b" {
				t.Fatalf("native lookup failed: response=%+v err=%+v", response, bifrostErr)
			}
			mu.Lock()
			seen := strings.Join(calls, ",")
			mu.Unlock()
			expected := "Bearer sk-a,Bearer sk-b"
			if tc.outside || tc.pin != "" {
				expected = "Bearer sk-b"
			}
			if seen != expected {
				t.Fatalf("lookup order changed: %q", seen)
			}
			if ctx.Value(sessionAffinityErrorKey) != nil {
				t.Fatal("confirmed lookup retained a stale placement refusal")
			}
			bound, _ := SessionStateString(kv, key)
			want := "key-b"
			if concurrent {
				want = "key-c"
			}
			if tc.pin != "" {
				want = "key-a"
			}
			if bound != want {
				t.Fatalf("confirmed lookup did not respect observed generation: got=%q want=%q", bound, want)
			}
			if tc.pin != "" {
				_, afterGeneration, _ := kv.GetWithVersion(key)
				if afterGeneration != beforeGeneration {
					t.Fatal("explicit selection refreshed a binding it did not follow")
				}
			}
		})
	}
}

func TestSessionOriginRawSkippedOutputStillBinds(t *testing.T) {
	first := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"first\"}\n\n"
	second := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"second\"}\n\nevent: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"type\":\"server_error\",\"message\":\"synthetic late failure\"}}}\n\n"
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var fixtureTimedOut atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(first))
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Second):
			fixtureTimedOut.Store(true)
		}
		_, _ = w.Write([]byte(second))
		w.(http.Flusher).Flush()
	}))
	defer upstream.Close()
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
	account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
	skipped := false
	hook := &sessionOriginPlugin{post: func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
		if !skipped && err == nil && response.HasStreamOutput() {
			skipped = true
			unblock()
			return nil, &schemas.BifrostError{StreamControl: &schemas.StreamControl{SkipStream: schemas.Ptr(true)}}, nil
		}
		return response, err, nil
	}}
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, LLMPlugins: []schemas.LLMPlugin{hook}, Logger: NewDefaultLogger(schemas.LogLevelError)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	ctx := sessionCtx("raw-output-skip")
	defer ctx.Cancel()
	stream, bifrostErr := client.PassthroughStream(ctx, schemas.OpenAI, &schemas.BifrostPassthroughRequest{Model: "gpt-4", Method: http.MethodPost, Path: "/v1/responses", Body: []byte("{}")})
	if bifrostErr != nil {
		t.Fatal(bifrostErr)
	}
	var body strings.Builder
	sawError := false
	for chunk := range stream {
		if chunk != nil && chunk.BifrostPassthroughResponse != nil {
			body.Write(chunk.BifrostPassthroughResponse.Body)
			sawError = sawError || chunk.BifrostPassthroughResponse.GetProviderError() != nil
		}
	}
	if !skipped || fixtureTimedOut.Load() || body.String() != second || !sawError {
		t.Fatalf("raw split fixture failed: skip=%v timeout=%v wire=%q error=%v", skipped, fixtureTimedOut.Load(), body.String(), sawError)
	}
	if bound, _ := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4")); bound != "key-a" {
		t.Fatalf("later native useful output did not establish origin after SkipStream: %q", bound)
	}
}

type sessionNestedRequestPlugin struct {
	sessionOriginPlugin
	before func(*schemas.BifrostContext, *schemas.BifrostRequest) error
}

func (p *sessionNestedRequestPlugin) PreRequestHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	if p.before != nil {
		return p.before(ctx, req)
	}
	return nil
}

type sessionNestedRequestValue struct{}

func TestSessionNestedPluginRequestsPreserveOuterAffinity(t *testing.T) {
	for _, phase := range []string{"pre_request", "pre_llm"} {
		for _, innerStream := range []bool{false, true} {
			for _, outerStream := range []bool{false, true} {
				for _, stateful := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/inner_stream=%v/outer_stream=%v/stateful=%v", phase, innerStream, outerStream, stateful), func(t *testing.T) {
						var mu sync.Mutex
						hits := make(map[string]int)
						outerStateOnWire := false
						upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							var body struct {
								Model    string
								Stream   bool
								Messages json.RawMessage
							}
							if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
								http.Error(w, "invalid fixture request", http.StatusBadRequest)
								return
							}
							key := r.Header.Get("Authorization")
							mu.Lock()
							hits[body.Model+"/"+key]++
							if body.Model == "scope-outer" {
								outerStateOnWire = outerStateOnWire || strings.Contains(string(body.Messages), "synthetic-placement")
							}
							mu.Unlock()
							if body.Model == "scope-outer" && key == "Bearer sk-a" {
								w.Header().Set("Content-Type", "application/json")
								w.WriteHeader(http.StatusTooManyRequests)
								_, _ = w.Write([]byte("{\"error\":{\"message\":\"synthetic rate limit\",\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\"}}"))
								return
							}
							if body.Stream {
								w.Header().Set("Content-Type", "text/event-stream")
								_, _ = w.Write([]byte("data: {\"id\":\"scope\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"scope\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"))
								return
							}
							w.Header().Set("Content-Type", "application/json")
							_, _ = w.Write([]byte("{\"id\":\"scope\",\"object\":\"chat.completion\",\"created\":1,\"model\":\"scope-inner\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}"))
						}))
						defer upstream.Close()

						account := NewMockAccount()
						account.AddProviderWithBaseURL(schemas.OpenAI, 4, 16, upstream.URL)
						account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 1
						account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffInitial = time.Millisecond
						account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffMax = time.Millisecond
						account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 0)})
						plugin := &sessionNestedRequestPlugin{}
						client, initErr := Init(context.Background(), schemas.BifrostConfig{
							Account: account, KVStore: newMockKVStore(), LLMPlugins: []schemas.LLMPlugin{plugin},
							Logger: NewDefaultLogger(schemas.LogLevelError),
						})
						if initErr != nil {
							t.Fatal(initErr)
						}
						defer client.Shutdown()
						ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(5*time.Second))
						defer ctx.Cancel()
						ctx.SetValue(schemas.BifrostContextKeySessionID, "nested-request-scope")
						ctx.SetValue(sessionNestedRequestValue{}, "outer")
						type innerObservation struct {
							ctx      *schemas.BifrostContext
							required bool
						}
						innerContexts := make(chan innerObservation, 1)
						type observation struct {
							before, after, innerRequired bool
							outer, inner                 *schemas.BifrostContext
							err                          error
						}
						observed := make(chan observation, 1)
						var once sync.Once
						var hookErr error
						invoke := func(hookCtx *schemas.BifrostContext, request *schemas.BifrostRequest) error {
							_, model, _ := request.GetRequestFields()
							if model == "scope-inner" {
								hookCtx.SetValue(sessionNestedRequestValue{}, "inner")
								innerContexts <- innerObservation{ctx: hookCtx.Root(), required: hookCtx.RequestRequiresAffinity()}
								return nil
							}
							if model != "scope-outer" {
								return nil
							}
							once.Do(func() {
								record := observation{before: hookCtx.RequestRequiresAffinity(), outer: hookCtx.Root()}
								inner := &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "scope-inner",
									Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("inner portable")}}},
								}
								if innerStream {
									stream, err := client.ChatCompletionStreamRequest(hookCtx, inner)
									if err != nil {
										hookErr = fmt.Errorf("inner stream: %s", err.GetErrorString())
									} else if content, errs := drainChatStream(stream); content != "ok" || len(errs) != 0 {
										hookErr = fmt.Errorf("inner stream content=%q errors=%v", content, errs)
									}
								} else {
									response, err := client.ChatCompletionRequest(hookCtx, inner)
									if err != nil || response == nil || len(response.Choices) == 0 {
										hookErr = fmt.Errorf("inner unary response=%v error=%v", response, err)
									}
								}
								select {
								case inner := <-innerContexts:
									record.inner, record.innerRequired = inner.ctx, inner.required
								default:
									hookErr = fmt.Errorf("inner request did not reach its native hook")
								}
								record.after, record.err = hookCtx.RequestRequiresAffinity(), hookErr
								observed <- record
								// The original signed state is removed deliberately. The outer request must
								// retain its original requirement, while the inner request remains portable.
								request.ChatRequest.Input = []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser,
									Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("outer now portable")}}}
							})
							return hookErr
						}
						if phase == "pre_request" {
							plugin.before = invoke
						} else {
							plugin.pre = func(hookCtx *schemas.BifrostContext, request *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
								return request, nil, invoke(hookCtx, request)
							}
						}

						request := &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "scope-outer",
							Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("outer portable")}}},
						}
						if stateful {
							request.Input = append([]schemas.ChatMessage{{
								Role: schemas.ChatMessageRoleAssistant, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("prior")},
								ChatAssistantMessage: &schemas.ChatAssistantMessage{ReasoningDetails: []schemas.ChatReasoningDetails{{Signature: schemas.Ptr("synthetic-placement")}}},
							}}, request.Input...)
						}
						var bifrostErr *schemas.BifrostError
						if outerStream {
							var stream chan *schemas.BifrostStreamChunk
							stream, bifrostErr = client.ChatCompletionStreamRequest(ctx, request)
							if bifrostErr == nil {
								if content, errs := drainChatStream(stream); content != "ok" || len(errs) != 0 {
									t.Errorf("outer stream fixture content=%q errors=%v", content, errs)
								}
							}
						} else {
							_, bifrostErr = client.ChatCompletionRequest(ctx, request)
						}
						var record observation
						select {
						case record = <-observed:
						default:
							t.Fatal("outer hook did not run its nested request")
						}
						if record.err != nil {
							t.Fatalf("nested fixture failed: %v", record.err)
						}
						if record.before != stateful || record.after != stateful {
							t.Errorf("outer placement requirement before/after inner request=%v/%v, want %v/%v", record.before, record.after, stateful, stateful)
						}
						if record.innerRequired {
							t.Error("portable inner request inherited the outer placement requirement")
						}
						if record.outer != ctx || ctx.Err() != nil {
							t.Errorf("ordinary explicit caller context changed or was cancelled: same=%v err=%v", record.outer == ctx, ctx.Err())
						}
						if record.inner == record.outer {
							t.Error("nested request reused the outer mutable context")
						}
						if record.inner == nil || record.inner.Err() != context.Canceled {
							t.Error("completed nested request did not release its own context")
						}
						if got := ctx.Value(sessionNestedRequestValue{}); got != "outer" {
							t.Errorf("nested request changed outer mutable value: %v", got)
						}
						parentDeadline, parentHasDeadline := ctx.Deadline()
						if record.inner != nil {
							childDeadline, childHasDeadline := record.inner.Deadline()
							if !parentHasDeadline || !childHasDeadline || !childDeadline.Equal(parentDeadline) {
								t.Errorf("nested request changed the inherited deadline: parent=%v child=%v", parentDeadline, childDeadline)
							}
						}
						if stateful {
							if bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != http.StatusTooManyRequests {
								t.Errorf("original stateful request escaped its native failure: %v", bifrostErr)
							}
						} else if bifrostErr != nil {
							t.Errorf("portable outer request lost its healthy retry: %s", bifrostErr.GetErrorString())
						}
						mu.Lock()
						defer mu.Unlock()
						if hits["scope-inner/Bearer sk-a"] != 1 || hits["scope-inner/Bearer sk-b"] != 0 {
							t.Errorf("nested portable native attempts: %v", hits)
						}
						if hits["scope-outer/Bearer sk-a"] < 1 || outerStateOnWire {
							t.Errorf("outer fixture did not reach A with rewritten portable input: hits=%v state_on_wire=%v", hits, outerStateOnWire)
						}
						wantB := 1
						if stateful {
							wantB = 0
						}
						if hits["scope-outer/Bearer sk-b"] != wantB {
							t.Errorf("outer retry used B %d times, want %d; native attempts=%v", hits["scope-outer/Bearer sk-b"], wantB, hits)
						}
					})
				}
			}
		}
	}
}

func TestSessionOriginOwnedStreamCommitsAtCallerHandoff(t *testing.T) {
	for _, owned := range []bool{false, true} {
		for _, raw := range []bool{false, true} {
			for _, mode := range []string{"cancel_unread", "cancel_unread_useful_first", "cancel_after_output", "complete", "without_session", "opaque_eof", "cancel_opaque_after_bytes"} {
				if strings.Contains(mode, "opaque") && !raw {
					continue
				}
				cancelled := strings.HasPrefix(mode, "cancel_")
				t.Run(fmt.Sprintf("owned=%v/raw=%v/%s", owned, raw, mode), func(t *testing.T) {
					frames := []string{
						"data: " + `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}` + "\n\n",
						"data: " + `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":""},"finish_reason":null}]}` + "\n\n",
						"data: " + `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":null}]}` + "\n\n",
					}
					if raw {
						frames = []string{
							"event: response.created\ndata: " + `{"type":"response.created","response":{"id":"r1","status":"in_progress"}}` + "\n\n",
							"event: response.in_progress\ndata: " + `{"type":"response.in_progress","response":{"id":"r1","status":"in_progress"}}` + "\n\n",
							"event: response.output_text.delta\ndata: " + `{"type":"response.output_text.delta","delta":"hello","output_index":0,"content_index":0}` + "\n\n",
						}
					}
					outputFrame := frames[2]
					// Keep the final relay occupied after useful output, too. Every
					// frame reaches the native parser; no origin marker is forged.
					frames = append(frames, frames[2], frames[2], frames[2])
					if mode == "cancel_unread_useful_first" {
						frames = frames[2:]
					}
					if raw {
						frames = append(frames, "event: response.completed\ndata: "+`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`+"\n\n")
					} else {
						frames = append(frames, "data: "+`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"gpt-4","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
					}
					contentType := "text/event-stream"
					if strings.Contains(mode, "opaque") {
						frames = []string{"opaque\x00response"}
						contentType = "application/x-opaque"
					}
					// The HTTP peer lives outside the synctest bubble. It waits for
					// each complete frame, even when native reads split its bytes.
					progress := make(chan struct{}, len(frames)+2)
					release := make(chan struct{})
					var releaseOnce sync.Once
					unblock := func() { releaseOnce.Do(func() { close(release) }) }
					defer unblock()
					var hitsA, hitsB atomic.Int32
					upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Header.Get("Authorization") == "Bearer sk-a" {
							hitsA.Add(1)
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(http.StatusUnauthorized)
							_, _ = w.Write([]byte(`{"error":{"message":"Incorrect API key provided","type":"invalid_request_error","code":"invalid_api_key"}}`))
							return
						}
						hitsB.Add(1)
						w.Header().Set("Content-Type", contentType)
						for _, frame := range frames {
							_, _ = w.Write([]byte(frame))
							w.(http.Flusher).Flush()
							if raw {
								select {
								case <-progress:
								case <-r.Context().Done():
									return
								}
							}
						}
						if mode == "cancel_opaque_after_bytes" {
							select {
							case <-release:
							case <-r.Context().Done():
							}
						}
					}))
					defer upstream.Close()
					synctest.Test(t, func(t *testing.T) {
						account := NewMockAccount()
						account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
						account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
						account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
							{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
							{ID: "key-b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
						})
						if raw || mode == "without_session" {
							// Raw passthrough preserves its native request contract. A
							// cold raw session uses B without an existing binding.
							account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1}})
						}
						kv := newMockKVStore()
						recorder := &requestContextRecorder{fakeRoutingPlugin: fakeRoutingPlugin{name: "request-context"}, contexts: make(chan *schemas.BifrostContext, 1)}
						var frameIndex, frameBytes int
						hook := &sessionOriginPlugin{post: func(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
							if raw && resp != nil && resp.PassthroughResponse != nil && len(resp.PassthroughResponse.Body) != 0 {
								frameBytes += len(resp.PassthroughResponse.Body)
								for frameIndex < len(frames) && frameBytes >= len(frames[frameIndex]) {
									frameBytes -= len(frames[frameIndex])
									frameIndex++
									progress <- struct{}{}
								}
							}
							return resp, err, nil
						}}
						client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, Logger: NewNoOpLogger(), LLMPlugins: []schemas.LLMPlugin{recorder, hook}})
						if err != nil {
							t.Fatal(err)
						}
						defer func() {
							client.Shutdown()
							// Advance only the virtual clock after shutdown so the native
							// fasthttp idle-connection cleaners can finish inside the bubble.
							time.Sleep(time.Minute)
						}()
						ctx := sessionCtx("owned-stream-" + mode)
						defer ctx.Cancel()
						if mode == "without_session" {
							ctx.ClearValue(schemas.BifrostContextKeySessionID)
						}
						// Exercise an actual native detour from the established credential.
						// Cancellation before public delivery must preserve A, not install B.
						if mode != "without_session" && !raw {
							seed := sessionCtx("owned-stream-" + mode)
							seed.SetValue(schemas.BifrostContextKeySelectedKeyID, "key-a")
							route := schemas.Route{Provider: schemas.OpenAI, Model: "gpt-4"}
							client.observeSessionOutcome(seed, route, &route, false, false, nil)
							seed.Cancel()
						}
						scope := "nested-sdk"
						callCtx := ctx
						if owned {
							callCtx = ctx.WithPluginScope(&scope)
						}
						var stream chan *schemas.BifrostStreamChunk
						var streamErr *schemas.BifrostError
						if raw {
							stream, streamErr = client.PassthroughStream(callCtx, schemas.OpenAI, &schemas.BifrostPassthroughRequest{Provider: schemas.OpenAI, Model: "gpt-4", Method: http.MethodPost, Path: "/v1/responses", Body: []byte("{}")})
						} else {
							stream, streamErr = client.ChatCompletionStreamRequest(callCtx, &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "gpt-4", Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
						}
						if streamErr != nil {
							t.Fatal(streamErr)
						}
						requestCtx := (<-recorder.contexts).Root()
						if (requestCtx != ctx) != owned {
							t.Fatalf("request context ownership=%v, want %v", requestCtx != ctx, owned)
						}
						key := SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "gpt-4")
						var received strings.Builder
						var sawOutput bool
						accept := func(chunk *schemas.BifrostStreamChunk) {
							if chunk.BifrostError != nil {
								if cancelled && chunk.BifrostError.Error != nil && chunk.BifrostError.Error.Type != nil && *chunk.BifrostError.Error.Type == schemas.RequestCancelled {
									// A stopped reader is released by channel closure and cancellation.
								} else {
									t.Errorf("unexpected stream error: %+v", chunk.BifrostError)
								}
							}
							if raw && chunk.BifrostPassthroughResponse != nil {
								body := string(chunk.BifrostPassthroughResponse.Body)
								received.WriteString(body)
								sawOutput = sawOutput || strings.Contains(received.String(), outputFrame)
							}
							if !raw && chunk.BifrostChatResponse != nil {
								for _, choice := range chunk.BifrostChatResponse.Choices {
									if choice.ChatStreamResponseChoice != nil && choice.Delta != nil && choice.Delta.Content != nil {
										received.WriteString(*choice.Delta.Content)
										sawOutput = sawOutput || *choice.Delta.Content != ""
									}
								}
							}
						}
						if mode == "cancel_after_output" || mode == "cancel_opaque_after_bytes" {
							for !sawOutput && (mode != "cancel_opaque_after_bytes" || received.String() != frames[0]) {
								chunk, ok := <-stream
								if !ok {
									t.Fatal("stream ended before useful output")
								}
								accept(chunk)
							}
						}
						if cancelled {
							// All native parsing and runnable relays finish before
							// cancellation; no scheduler delay decides the assertion.
							// Opaque bytes leave the upstream open until cancellation. Do
							// not wait for external network I/O to finish inside the bubble.
							if mode != "cancel_opaque_after_bytes" {
								synctest.Wait()
							}
							want, wantFound := "key-a", !raw
							if raw {
								want = ""
							}
							if sawOutput {
								want, wantFound = "key-b", true
							}
							if bound, found := SessionStateString(kv, key); found != wantFound || bound != want {
								t.Errorf("binding before cancellation=%q found=%v, want %q; caller received useful output=%v", bound, found, want, sawOutput)
							}
							ctx.Cancel()
							unblock()
							synctest.Wait()
						}
						if mode == "without_session" && owned {
							synctest.Wait()
							if requestCtx.Err() == nil {
								t.Error("finite stream without a session retained its context until a consumer read")
							}
						}
						for chunk := range stream {
							accept(chunk)
						}
						synctest.Wait()
						if strings.HasPrefix(mode, "cancel_unread") && sawOutput {
							t.Fatal("fixture delivered useful output before cancellation")
						}
						if !cancelled {
							want := strings.Repeat("hello", 4)
							if raw {
								want = strings.Join(frames, "")
							}
							if received.String() != want {
								t.Errorf("native stream bytes changed: got %q want %q", received.String(), want)
							}
						}
						bound, found := SessionStateString(kv, key)
						want := "key-a"
						if raw {
							want = ""
						}
						if sawOutput || mode == "opaque_eof" {
							want = "key-b"
						}
						wantBinding := mode != "without_session" && (!raw || sawOutput || mode == "opaque_eof")
						if found != wantBinding || (found && bound != want) {
							t.Errorf("final binding=%q found=%v, want %q found=%v; caller received useful output=%v", bound, found, want, wantBinding, sawOutput)
						}
						if (owned || cancelled) != (requestCtx.Err() != nil) || cancelled != (ctx.Err() != nil) || client.ctx.Err() != nil {
							t.Errorf("context lifecycle: owned=%v cancelled=%v request=%v caller=%v client=%v", owned, cancelled, requestCtx.Err(), ctx.Err(), client.ctx.Err())
						}
						wantA := int32(1)
						if raw || mode == "without_session" {
							wantA = 0
						}
						if hitsA.Load() != wantA || hitsB.Load() != 1 {
							t.Errorf("native detour was not A to B: A=%d B=%d", hitsA.Load(), hitsB.Load())
						}
					})
				})
			}
		}
	}
}

func TestSessionOriginCancelledReadyHandoffDoesNotBind(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(fmt.Sprintf("owned=%v", owned), func(t *testing.T) {
			// A cancelled receive and a ready send can both win select. Repeat
			// the boundary with an already-cancelled context; no winning send
			// may give the rejected origin permission to change placement.
			for i := range 64 {
				synctest.Test(t, func(t *testing.T) {
					ctx := sessionCtx("cancelled-ready-handoff")
					defer ctx.Cancel()
					kv := newMockKVStore()
					policy := testAffinity(kv)
					served := routeOf(schemas.OpenAI, "gpt-4")
					stampRequestedRoute(ctx, served)
					policy.ResolveKey(ctx, served.Provider, served.Model, sessionTestPool)
					policy.Observe(ctx, served, servedBy(served, "key-a", false))
					policy.ResolveKey(ctx, served.Provider, served.Model, sessionTestPool)
					origin := newSessionOrigin(ctx, policy, served.Provider, served.Model, "key-b")
					client := &Bifrost{sessionAffinity: policy}
					source := make(chan *schemas.BifrostStreamChunk, 1)
					source <- &schemas.BifrostStreamChunk{StreamOrigin: origin}
					close(source)
					ctx.Cancel()
					stream := client.finishRequestStream(ctx, ctx, source, owned, served, &served, origin, false, false, nil)
					for range stream {
					}
					synctest.Wait()
					if bound, _ := SessionStateString(kv, origin.keyKey); bound != "key-a" {
						t.Fatalf("iteration %d: an already-cancelled ready send changed placement to %q", i, bound)
					}
				})
			}
		})
	}
}

func TestSessionOriginCancellationWaitsForNativeCleanup(t *testing.T) {
	for _, mode := range []string{"waiting_reader", "delayed_reader", "caller_abandons"} {
		for _, raw := range []bool{false, true} {
			t.Run(fmt.Sprintf("raw=%v/%s", raw, mode), func(t *testing.T) {
				releaseHTTP := make(chan struct{})
				var releaseHTTPOnce sync.Once
				unblockHTTP := func() { releaseHTTPOnce.Do(func() { close(releaseHTTP) }) }
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream")
					frame := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n"
					if raw {
						frame = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\",\"output_index\":0,\"content_index\":0}\n\n"
					}
					_, _ = w.Write([]byte(frame))
					w.(http.Flusher).Flush()
					select {
					case <-releaseHTTP:
					case <-r.Context().Done():
					}
				}))
				defer upstream.Close()
				defer unblockHTTP()
				synctest.Test(t, func(t *testing.T) {
					entered, release := make(chan struct{}), make(chan struct{})
					var releaseOnce sync.Once
					unblock := func() { releaseOnce.Do(func() { close(release) }) }
					defer unblock()
					hook := &sessionOriginPlugin{post: func(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
						if cancelledByCaller(err) {
							close(entered)
							<-release
						}
						return resp, err, nil
					}}
					account := NewMockAccount()
					account.AddProviderWithBaseURL(schemas.OpenAI, 1, 1, upstream.URL)
					account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
					account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
					recorder := &requestContextRecorder{fakeRoutingPlugin: fakeRoutingPlugin{name: "request-context"}, contexts: make(chan *schemas.BifrostContext, 1)}
					client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: newMockKVStore(), Logger: NewNoOpLogger(), LLMPlugins: []schemas.LLMPlugin{recorder, hook}})
					if err != nil {
						t.Fatal(err)
					}
					defer func() {
						unblock()
						unblockHTTP()
						client.Shutdown()
						time.Sleep(time.Minute)
					}()
					ctx := sessionCtx("native-cancellation-cleanup")
					defer ctx.Cancel()
					scope := "nested-sdk"
					var stream chan *schemas.BifrostStreamChunk
					var streamErr *schemas.BifrostError
					if raw {
						stream, streamErr = client.PassthroughStream(ctx.WithPluginScope(&scope), schemas.OpenAI, &schemas.BifrostPassthroughRequest{Provider: schemas.OpenAI, Model: "gpt-4", Method: http.MethodPost, Path: "/v1/responses", Body: []byte("{}")})
					} else {
						stream, streamErr = client.ChatCompletionStreamRequest(ctx.WithPluginScope(&scope), &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "gpt-4", Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
					}
					if streamErr != nil {
						t.Fatal(streamErr)
					}
					requestCtx := (<-recorder.contexts).Root()
					for {
						chunk, ok := <-stream
						if !ok {
							t.Fatal("native stream ended before useful output")
						}
						if chunk != nil && chunk.StreamOrigin != nil {
							break
						}
					}
					// This deliberately cancels only the owned child; the caller
					// remains active. A waiting reader still receives its terminal error.
					requestCtx.Cancel()
					<-entered
					type readResult struct {
						chunk *schemas.BifrostStreamChunk
						open  bool
					}
					var read chan readResult
					if mode == "waiting_reader" {
						read = make(chan readResult, 1)
						go func() {
							chunk, ok := <-stream
							read <- readResult{chunk, ok}
						}()
					}
					synctest.Wait()
					early := false
					select {
					case <-read:
						early = true
						t.Error("public stream completed before native cancellation post-hook")
					default:
					}
					unblock()
					// The provider can finish while the caller is still processing
					// its previous chunk. Only delivery may remain pending now.
					synctest.Wait()
					if mode == "caller_abandons" {
						// Never resume reading this stream. Cancelling the original
						// caller must release the pending terminal delivery as well.
						ctx.Cancel()
						synctest.Wait()
						// Discard only values already buffered; this cannot release
						// a pending unbuffered send. Closure must be observable
						// before client.Shutdown could cancel the client context.
						for len(stream) > 0 {
							<-stream
						}
						select {
						case _, open := <-stream:
							if open {
								t.Error("caller cancellation retained a pending terminal send")
							}
						default:
							t.Error("pending delivery did not close after caller cancellation")
						}
					} else if !early {
						var result readResult
						if read != nil {
							result = <-read
						} else {
							result.chunk, result.open = <-stream
						}
						if !result.open || result.chunk == nil || !cancelledByCaller(result.chunk.BifrostError) {
							t.Errorf("active caller did not receive child cancellation after native cleanup: %+v", result)
						}
					}
					if mode != "caller_abandons" {
						for range stream {
						}
					}
					synctest.Wait()
					if requestCtx.Err() != context.Canceled || (ctx.Err() != nil) != (mode == "caller_abandons") || client.ctx.Err() != nil {
						t.Errorf("owned cancellation escaped request: request=%v caller=%v client=%v", requestCtx.Err(), ctx.Err(), client.ctx.Err())
					}
				})
			})
		}
	}
}

func BenchmarkSessionOriginHandoff(b *testing.B) {
	for _, mode := range []string{"direct", "tracked", "tracked_owned"} {
		b.Run(mode, func(b *testing.B) {
			policy := testAffinity(newMockKVStore())
			client := &Bifrost{sessionAffinity: policy}
			served := routeOf(schemas.OpenAI, "gpt-4")
			b.ReportAllocs()
			for b.Loop() {
				ctx := sessionCtx("benchmark-handoff")
				stampRequestedRoute(ctx, served)
				origin := newSessionOrigin(ctx, policy, served.Provider, served.Model, "key-a")
				if mode == "direct" {
					ctx.ClearValue(schemas.BifrostContextKeySessionID)
					origin = nil
				}
				source := make(chan *schemas.BifrostStreamChunk, 32)
				source <- &schemas.BifrostStreamChunk{StreamOrigin: origin}
				chunk := &schemas.BifrostStreamChunk{}
				for range 31 {
					source <- chunk
				}
				close(source)
				for range client.finishRequestStream(ctx, ctx, source, mode == "tracked_owned", served, &served, origin, false, false, nil) {
				}
				ctx.Cancel()
			}
		})
	}
}

// A placement read must cover the native body after hooks. The typed projection
// alone cannot authorize another key to receive a changed parent or opaque state.
func TestSessionVertexNativeContinuationPlacement(t *testing.T) {
	const model = "gemini-3.8-flash"
	const originalBody = `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_origin"}`
	for _, tc := range []struct {
		name, body, rewrite string
		extra               map[string]any
		passthrough         bool
		wantParent          string
		wantSignature       bool
		wantSeed            *int
		noReference         bool
		disabled            bool
		wantKey             string
		wantReads           int
		wantStatus          int
	}{
		{name: "typed continuation", wantKey: "b", wantReads: 2},
		{name: "typed parent overlay", extra: map[string]any{"previous_interaction_id": "v1_changed"}, passthrough: true, wantParent: "v1_changed", wantKey: "a"},
		{name: "typed opaque input overlay", extra: map[string]any{"input": json.RawMessage(`[{"type":"thought","signature":"opaque","summary":[]}]`)}, passthrough: true, wantSignature: true, wantKey: "a"},
		{name: "typed overlay not forwarded", extra: map[string]any{"previous_interaction_id": "v1_changed"}, wantKey: "b", wantReads: 2},
		{name: "typed native generation parameter", extra: map[string]any{"seed": 12}, passthrough: true, wantSeed: schemas.Ptr(12), wantKey: "b", wantReads: 2},
		{name: "matching native continuation", body: originalBody, wantKey: "b", wantReads: 2},
		{name: "native cached content added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_origin","cached_content":"cachedContents/cache-a"}`, wantKey: "a"},
		{name: "native cached content without parent", body: `{"model":"gemini-3.8-flash","input":"continue","cached_content":"cachedContents/cache-a"}`, noReference: true, wantKey: "a"},
		{name: "native unmodeled top level state added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_origin","future_state":"opaque"}`, wantKey: "a"},
		{name: "native unmodeled item state added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":[{"type":"text","text":"continue","future_state":"opaque"}],"previous_interaction_id":"v1_origin"}`, wantKey: "a"},
		{name: "native unmodeled tool state added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue","tools":[{"type":"function","name":"read","future_state":"opaque"}],"previous_interaction_id":"v1_origin"}`, wantKey: "a"},
		{name: "native parent changed by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_changed"}`, wantKey: "a"},
		{name: "native parent removed by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue"}`, wantKey: "a"},
		{name: "native opaque token added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_origin","continuation_token":"opaque"}`, wantKey: "a"},
		{name: "native environment added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_origin","environment_id":"environment"}`, wantKey: "a"},
		{name: "native signed history added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":[{"type":"thought","signature":"opaque","summary":[]}],"previous_interaction_id":"v1_origin"}`, wantKey: "a"},
		{name: "native unknown item added by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":[{"type":"future_state","id":"opaque"}],"previous_interaction_id":"v1_origin"}`, wantKey: "a"},
		{name: "unavailable native parent changed by hook", body: originalBody, rewrite: `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_changed"}`, disabled: true, wantStatus: http.StatusConflict},
		{name: "original native opaque state removed by hook", body: `{"model":"gemini-3.8-flash","input":"continue","previous_interaction_id":"v1_origin","continuation_token":"opaque"}`, rewrite: originalBody, disabled: true, wantStatus: http.StatusConflict},
	} {
		for _, streaming := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%v", tc.name, streaming), func(t *testing.T) {
				type sentRequest struct{ key, path, body string }
				var mu sync.Mutex
				var reads, creates []sentRequest
				var invalid []string
				upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					if r.URL.Path == "/token" {
						_ = r.ParseForm()
						_, _ = fmt.Fprintf(w, `{"access_token":"key-%s","token_type":"Bearer","expires_in":3600}`, r.Form.Get("client_id"))
						return
					}
					body, err := io.ReadAll(r.Body)
					key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer key-")
					sent := sentRequest{key: key, path: r.URL.Path, body: string(body)}
					mu.Lock()
					if err != nil {
						invalid = append(invalid, err.Error())
					}
					switch r.Method {
					case http.MethodGet:
						reads = append(reads, sent)
					case http.MethodPost:
						creates = append(creates, sent)
					default:
						invalid = append(invalid, "unexpected method "+r.Method)
					}
					attempts := 0
					for _, create := range creates {
						if create.key == key {
							attempts++
						}
					}
					mu.Unlock()
					if r.Method == http.MethodGet {
						if key != "b" || r.URL.Path != "/v1beta1/projects/project-b/locations/global/interactions/v1_origin" {
							w.WriteHeader(http.StatusNotFound)
							_, _ = io.WriteString(w, `{"error":{"code":404,"message":"not found","status":"NOT_FOUND"}}`)
							return
						}
						_, _ = io.WriteString(w, `{"id":"v1_origin","status":"completed","model":"`+model+`","steps":[]}`)
						return
					}
					if attempts == 1 {
						w.WriteHeader(http.StatusTooManyRequests)
						_, _ = io.WriteString(w, `{"error":{"code":429,"message":"synthetic rate limit","status":"RESOURCE_EXHAUSTED"}}`)
						return
					}
					response := `{"id":"v1_next","object":"interaction","status":"completed","model":"` + model + `","steps":[{"type":"model_output","content":[{"type":"text","text":"ok"}]}]}`
					if streaming {
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = fmt.Fprintf(w, "data: {\"event_type\":\"interaction.completed\",\"interaction\":%s}\n\n", response)
						return
					}
					_, _ = io.WriteString(w, response)
				}))
				defer upstream.Close()

				// Both native generation and OAuth use the provider's ordinary
				// proxy contract; no test-only provider or auth implementation.
				proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodConnect {
						http.Error(w, "expected CONNECT", http.StatusBadGateway)
						return
					}
					target, err := net.Dial("tcp", upstream.Listener.Addr().String())
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadGateway)
						return
					}
					defer target.Close()
					downstream, buffered, err := w.(http.Hijacker).Hijack()
					if err != nil {
						return
					}
					defer downstream.Close()
					_, _ = io.WriteString(downstream, "HTTP/1.1 200 Connection established\r\n\r\n")
					copied := make(chan struct{})
					go func() {
						_, _ = io.Copy(target, buffered)
						_ = target.Close()
						close(copied)
					}()
					_, _ = io.Copy(downstream, target)
					_ = downstream.Close()
					<-copied
				}))
				defer proxy.Close()

				account := NewMockAccount()
				account.AddProvider(schemas.Vertex, 1, 10)
				config := account.configs[schemas.Vertex]
				config.NetworkConfig.InsecureSkipVerify = true
				config.NetworkConfig.AllowPrivateNetwork = true
				config.NetworkConfig.MaxRetries = 1
				config.NetworkConfig.RetryBackoffInitial = time.Millisecond
				config.NetworkConfig.RetryBackoffMax = time.Millisecond
				config.ProxyConfig = &schemas.ProxyConfig{Type: schemas.HTTPProxy, URL: schemas.NewSecretVar(proxy.URL)}
				var keys []schemas.Key
				for _, id := range []string{"a", "b"} {
					keys = append(keys, schemas.Key{ID: id, Name: id, Weight: 1, Models: schemas.WhiteList{"*"}, Enabled: schemas.Ptr(id != "a" || !tc.disabled),
						VertexKeyConfig: &schemas.VertexKeyConfig{
							ProjectID: *schemas.NewSecretVar("project-" + id), Region: *schemas.NewSecretVar("global"),
							AuthCredentials: *schemas.NewSecretVar(`{"type":"authorized_user","client_id":"` + id + `","client_secret":"synthetic","refresh_token":"synthetic"}`),
						}})
				}
				account.SetKeysForProvider(schemas.Vertex, keys)
				kv := newMockKVStore()
				client := scenarioClient(t, account, nil, kv)
				client.keySelector = func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
					return keys[0], nil
				}
				ctx := sessionCtx("vertex-native-placement")
				defer ctx.Cancel()
				bindingKey := SessionStateKey(ctx, SessionStateKindKey, string(schemas.Vertex), model)
				_ = kv.SetWithTTL(bindingKey, "a", time.Hour)
				request := &schemas.BifrostResponsesRequest{
					Provider: schemas.Vertex, Model: model,
					Params: &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("v1_origin")},
					Input:  []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}},
				}
				if tc.noReference {
					request.Params.PreviousResponseID = nil
				}
				request.Params.ExtraParams = tc.extra
				ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, tc.passthrough)
				if tc.body != "" {
					var native gemini.GeminiInteractionsRequest
					if err := schemas.Unmarshal([]byte(tc.body), &native); err != nil {
						t.Fatal(err)
					}
					ctx.SetValue(schemas.BifrostContextKeyIntegrationType, "genai")
					ctx.SetValue(schemas.BifrostContextKeyInteractionsAPI, true)
					ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
					ctx.SetValue(schemas.BifrostContextKeyRawRequestBodyAffinity, native.RequestAffinity())
					request.RawRequestBody = []byte(tc.body)
				}
				var hookCalls atomic.Int32
				if tc.rewrite != "" {
					plugin := &sessionContinuationHook{name: "rewrite-native-continuation"}
					plugin.pre = func(_ *schemas.BifrostContext, request *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
						hookCalls.Add(1)
						request.ResponsesRequest.RawRequestBody = []byte(tc.rewrite)
						return request, nil, nil
					}
					if err := client.ReloadPlugin(plugin, []schemas.PluginType{schemas.PluginTypeLLM}); err != nil {
						t.Fatal(err)
					}
				}
				var bifrostErr *schemas.BifrostError
				if streaming {
					var chunks chan *schemas.BifrostStreamChunk
					chunks, bifrostErr = client.ResponsesStreamRequest(ctx, request)
					if tc.wantStatus != 0 && chunks != nil {
						t.Error("placement refusal returned a stream channel")
					}
					if bifrostErr == nil {
						if chunks == nil {
							t.Error("stream startup returned neither a channel nor an error")
						} else {
							for chunk := range chunks {
								if chunk.BifrostError != nil {
									t.Errorf("native stream failed after startup: %s", chunk.BifrostError.GetErrorString())
								}
							}
						}
					}
				} else {
					_, bifrostErr = client.ResponsesRequest(ctx, request)
				}
				if tc.wantStatus == 0 {
					if bifrostErr != nil {
						t.Errorf("native continuation failed: %s", bifrostErr.GetErrorString())
					}
				} else if bifrostErr == nil || bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != tc.wantStatus ||
					bifrostErr.Type == nil || *bifrostErr.Type != "session_affinity_unavailable" {
					t.Errorf("want placement refusal %d, got %+v", tc.wantStatus, bifrostErr)
				}
				if tc.rewrite != "" && hookCalls.Load() != 1 {
					t.Errorf("hook calls = %d, want 1", hookCalls.Load())
				}
				mu.Lock()
				defer mu.Unlock()
				if len(invalid) != 0 {
					t.Errorf("invalid upstream requests: %v", invalid)
				}
				if len(reads) != tc.wantReads {
					t.Errorf("placement reads = %+v, want %d", reads, tc.wantReads)
				}
				wantReadKeys := []string{"a", "b"}
				for i, sent := range reads {
					if i >= len(wantReadKeys) {
						t.Errorf("unexpected placement read %d: %+v", i, sent)
						continue
					}
					wantKey := wantReadKeys[i]
					wantPath := "/v1beta1/projects/project-" + wantKey + "/locations/global/interactions/v1_origin"
					if sent.key != wantKey || sent.path != wantPath {
						t.Errorf("placement read %d reached key %q at %q, want key %q at %q", i, sent.key, sent.path, wantKey, wantPath)
					}
				}
				wantCreates := 2
				if tc.wantStatus != 0 {
					wantCreates = 0
				}
				if len(creates) != wantCreates {
					t.Errorf("generation attempts = %+v, want %d", creates, wantCreates)
				}
				for i, sent := range creates {
					if sent.key != tc.wantKey || sent.path != "/v1beta1/projects/project-"+tc.wantKey+"/locations/global/interactions" {
						t.Errorf("generation %d reached key %q at %q, want %q", i, sent.key, sent.path, tc.wantKey)
					}
					if tc.body == "" {
						var native struct {
							Previous         string          `json:"previous_interaction_id"`
							Input            json.RawMessage `json:"input"`
							GenerationConfig struct {
								Seed *int `json:"seed"`
							} `json:"generation_config"`
						}
						if err := json.Unmarshal([]byte(sent.body), &native); err != nil {
							t.Errorf("generation %d has invalid native body: %v", i, err)
						}
						wantParent := tc.wantParent
						if wantParent == "" {
							wantParent = "v1_origin"
						}
						if native.Previous != wantParent {
							t.Errorf("generation %d sent parent %q, want %q", i, native.Previous, wantParent)
						}
						if tc.wantSignature && !strings.Contains(string(native.Input), `"signature":"opaque"`) {
							t.Errorf("generation %d lost the fixture's opaque overlay: %s", i, native.Input)
						}
						if tc.wantSeed != nil && (native.GenerationConfig.Seed == nil || *native.GenerationConfig.Seed != *tc.wantSeed) {
							t.Errorf("generation %d did not preserve seed %d: %s", i, *tc.wantSeed, sent.body)
						}
					}
					if tc.body != "" {
						wantBody := tc.body
						if tc.rewrite != "" {
							wantBody = tc.rewrite
						}
						if streaming {
							wantBody = strings.TrimSuffix(wantBody, "}") + `,"stream":true}`
						}
						if sent.body != wantBody {
							t.Errorf("generation %d changed native bytes:\ngot  %s\nwant %s", i, sent.body, wantBody)
						}
					}
					if i > 0 && sent.body != creates[0].body {
						t.Errorf("retry changed body bytes: %q != %q", sent.body, creates[0].body)
					}
				}
				wantBinding := tc.wantKey
				if tc.wantStatus != 0 {
					wantBinding = "a"
				}
				if bound, _ := SessionStateString(kv, bindingKey); bound != wantBinding {
					t.Errorf("binding = %q, want %q", bound, wantBinding)
				}
			})
		}
	}
}
