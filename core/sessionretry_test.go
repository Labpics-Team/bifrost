package bifrost

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/tidwall/gjson"
)

func TestSessionRetryPreservesPortableResponsesWire(t *testing.T) {
	const response = `{"id":"resp_b","store":true,"object":"response","created_at":1,"status":"completed","model":"m","output":[{"id":"msg_b","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"ok","annotations":[]}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
	for _, stream := range []bool{false, true} {
		name := "unary"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			var hitsA, hitsB atomic.Int32
			u := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if !strings.HasSuffix(r.URL.Path, "/responses") || !strings.Contains(gjson.GetBytes(body, "input").Raw, "hi") {
					t.Errorf("the complete Responses input did not reach the provider: %s %s", r.URL.Path, body)
				}
				if r.Header.Get("Authorization") == "Bearer sk-a" {
					hitsA.Add(1)
					writeJSON(w, 429, `{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}`)
					return
				}
				if hitsB.Add(1) == 2 && gjson.GetBytes(body, "previous_response_id").String() != "resp_b" {
					t.Error("continuation lost its stored response ID")
				}
				if gjson.GetBytes(body, "stream").Bool() {
					sseHandler(`{"type":"response.output_text.delta","sequence_number":0,"output_index":0,"content_index":0,"item_id":"msg_b","delta":"ok"}`, `{"type":"response.completed","sequence_number":1,"response":`+response+`}`)(w, r)
				} else {
					writeJSON(w, 200, response)
				}
			}))
			t.Cleanup(u.Close)
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, u.URL)
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)})
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 2
			account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffInitial = time.Millisecond
			account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffMax = 2 * time.Millisecond
			kv := newMockKVStore()
			client := scenarioClient(t, account, nil, kv)
			ctx := sessionCtx(name)
			defer ctx.Cancel()
			binding := SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "m")
			if err := kv.SetWithTTL(binding, "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			request := scenarioRequest(schemas.OpenAI, "m", nil).ToResponsesRequest()
			var requestErr *schemas.BifrostError
			var output string
			if stream {
				chunks, err := client.ResponsesStreamRequest(ctx, request)
				requestErr = err
				if chunks != nil {
					for chunk := range chunks {
						if chunk.BifrostError != nil {
							requestErr = chunk.BifrostError
						}
						if reply := chunk.BifrostResponsesStreamResponse; reply != nil && reply.Type == schemas.ResponsesStreamResponseTypeOutputTextDelta && reply.Delta != nil {
							output += *reply.Delta
						}
					}
				}
			} else {
				reply, err := client.ResponsesRequest(ctx, request)
				requestErr = err
				if reply != nil {
					for _, item := range reply.Output {
						if item.Content != nil {
							for _, content := range item.Content.ContentBlocks {
								if content.Text != nil {
									output += *content.Text
								}
							}
						}
					}
				}
			}
			key, _ := SessionStateString(kv, binding)
			if requestErr != nil || output != "ok" || hitsA.Load() != 2 || hitsB.Load() != 1 || key != "b" {
				t.Fatalf("output=%q error=%v attempts=%d/%d binding=%q", output, requestErr, hitsA.Load(), hitsB.Load(), key)
			}
			// A parallel branch moved back to A. The response itself still lives
			// on B, and continuing that branch must not take A's preference away.
			if err := kv.SetWithTTL(binding, "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			next := scenarioRequest(schemas.OpenAI, "m", nil).ToResponsesRequest()
			next.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_b")}
			if _, err := client.ResponsesRequest(sessionCtx(name), next); err != nil || hitsA.Load() != 2 || hitsB.Load() != 2 {
				t.Fatalf("stored branch sent to wrong key: A=%d B=%d error=%v", hitsA.Load(), hitsB.Load(), err)
			}
			requireSessionState(t, kv, name, SessionStateKindKey, schemas.OpenAI, "m", "a")
			if owner := client.storedResponseOwner(sessionCtx(name+"-other"), "m", &schemas.BifrostRequest{ResponsesRequest: next}); owner.Provider != "" {
				t.Fatal("response placement leaked across sessions")
			}
		})
	}
}

func TestSessionRetryRentsOnceThenUsesAvailableKey(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		hint                            string
		state                           string
		failures, retries, wantA, wantB int
		pin, opaque, stream, wantError  bool
	}{
		{name: "recovers on warm key", failures: 1, retries: 2, wantA: 2},
		{name: "repeated refusal spills", failures: 10, retries: 4, wantA: 2, wantB: 1},
		{name: "long hint spills", hint: "60", failures: 10, retries: 2, wantA: 1, wantB: 1},
		{name: "rent respects budget", failures: 10, retries: 1, wantA: 2, wantError: true},
		{name: "zero retries", failures: 10, wantA: 1, wantError: true},
		{name: "explicit pin", failures: 10, retries: 3, pin: true, wantA: 4, wantError: true},
		{name: "opaque history", failures: 10, retries: 3, opaque: true, wantA: 4, wantError: true},
		{name: "file reference", state: "file", failures: 10, retries: 2, opaque: true, wantA: 3, wantError: true},
		{name: "image reference", state: "image", failures: 10, retries: 2, opaque: true, wantA: 3, wantError: true},
		{name: "container reference", state: "container", failures: 10, retries: 2, opaque: true, wantA: 3, wantError: true},
		{name: "unknown extension", state: "extension", failures: 10, retries: 2, opaque: true, wantA: 3, wantError: true},
		{name: "native tool", state: "tool", failures: 10, retries: 2, opaque: true, wantA: 3, wantError: true},
		{name: "stream recovers on warm key", failures: 1, retries: 2, stream: true, wantA: 2},
		{name: "stream refusal spills", failures: 10, retries: 4, stream: true, wantA: 2, wantB: 1},
		{name: "stream long hint spills", hint: "60", failures: 10, retries: 2, stream: true, wantA: 1, wantB: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := newScenarioUpstream(t)
			account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{provA: {scenarioKey("a", 1), scenarioKey("b", 1)}})
			account.configs[provA].NetworkConfig.MaxRetries = tc.retries
			kv := newMockKVStore()
			client := scenarioClient(t, account, nil, kv)
			ctx := sessionCtx("rent")
			defer ctx.Cancel()
			stateKey := SessionStateKey(ctx, SessionStateKindKey, string(provA), "m")
			if err := kv.SetWithTTL(stateKey, "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			u.mu.Lock()
			u.status["sk-a"], u.remaining["sk-a"] = http.StatusTooManyRequests, tc.failures
			u.mu.Unlock()
			if tc.hint != "" {
				u.reply("sk-a", scenarioReply{status: http.StatusTooManyRequests, body: azureRateLimitBody, header: map[string]string{"Retry-After": tc.hint}})
			}
			if tc.pin {
				ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "a")
			}
			request := scenarioRequest(provA, "m", nil)
			if tc.opaque && tc.state == "" {
				request.Input = append(request.Input, schemas.ChatMessage{Role: schemas.ChatMessageRoleAssistant, ChatAssistantMessage: &schemas.ChatAssistantMessage{ReasoningDetails: []schemas.ChatReasoningDetails{{Signature: schemas.Ptr("synthetic-signature")}}}})
			}
			switch tc.state {
			case "file":
				request.Input[0].Content = &schemas.ChatMessageContent{ContentBlocks: []schemas.ChatContentBlock{{Type: schemas.ChatContentBlockTypeFile, File: &schemas.ChatInputFile{FileID: schemas.Ptr("file-owned-by-a")}}}}
			case "image":
				request.Input[0].Content = &schemas.ChatMessageContent{ContentBlocks: []schemas.ChatContentBlock{{Type: schemas.ChatContentBlockTypeImage, ImageURLStruct: &schemas.ChatInputImage{FileID: schemas.Ptr("image-owned-by-a")}}}}
			case "container":
				request.Params = &schemas.ChatParameters{Container: &schemas.ChatContainer{ContainerStr: schemas.Ptr("container-owned-by-a")}}
			case "extension":
				request.Params = &schemas.ChatParameters{ExtraParams: map[string]interface{}{"provider_state": "opaque"}}
			case "tool":
				request.Params = &schemas.ChatParameters{Tools: []schemas.ChatTool{{Type: "provider_tool"}}}
			}
			var err *schemas.BifrostError
			if tc.stream {
				stream, streamErr := client.ChatCompletionStreamRequest(ctx, request)
				err = streamErr
				if stream != nil {
					for chunk := range stream {
						if chunk.BifrostError != nil {
							err = chunk.BifrostError
						}
					}
				}
			} else {
				_, err = client.ChatCompletionRequest(ctx, request)
			}
			if (err != nil) != tc.wantError {
				t.Fatalf("error = %v, wantError = %v", err, tc.wantError)
			}
			requireHits(t, u, map[string]int{"sk-a": tc.wantA, "sk-b": tc.wantB})
			if tc.opaque {
				if key, _ := SessionStateString(kv, stateKey); key != "a" {
					t.Fatalf("temporary refusal lost opaque replay's binding: %q", key)
				}
			}
			if tc.wantB > 0 {
				if key, _ := SessionStateString(kv, stateKey); key != "b" {
					t.Fatalf("successful spill binding = %q", key)
				}
			}
		})
	}
}

func TestSessionToolReferences(t *testing.T) {
	ctx := sessionCtx("tool-turn")
	defer ctx.Cancel()
	args := []string{}
	call := &schemas.ResponsesToolMessage{EncryptedFunctionArgs: &args}
	request := scenarioRequest(schemas.OpenAI, "m", nil).ToResponsesRequest()
	request.Input = append(request.Input, schemas.ResponsesMessage{Type: schemas.Ptr(schemas.ResponsesMessageType("function_call")), ResponsesToolMessage: call})
	req := &schemas.BifrostRequest{ResponsesRequest: request}
	if RequiresSessionPlacement(ctx, req) {
		t.Fatal("empty list of encrypted arguments pinned a portable call")
	}
	args = append(args, "protected")
	if !RequiresSessionPlacement(ctx, req) {
		t.Fatal("encrypted function arguments became portable")
	}
	call.EncryptedFunctionArgs = nil
	call.Output = &schemas.ResponsesToolMessageOutputStruct{ResponsesFunctionToolCallOutputBlocks: []schemas.ResponsesMessageContentBlock{{FileID: schemas.Ptr("file_session")}}}
	if !RequiresSessionPlacement(ctx, req) {
		t.Fatal("file reference inside tool output became portable")
	}
}
