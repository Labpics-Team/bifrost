package bifrost

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
)

// A public SDK reader owns a chunk once it receives it. Clearing a consumed
// chunk, including its error, must not change the session's native observation.
func TestSessionOriginStreamTransfersChunkOwnership(t *testing.T) {
	for _, raw := range []bool{false, true} {
		for _, mode := range []string{"success", "failure", "output_then_error", "cancelled"} {
			t.Run(fmt.Sprintf("raw=%v/%s", raw, mode), func(t *testing.T) {
				const preamble = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n"
				const output = "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n"
				const failure = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"native failure\"}}\n\n"
				const complete = "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":1}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
				wire := preamble
				if mode != "failure" && mode != "cancelled" {
					wire += output
				}
				if mode == "success" {
					wire += complete
				} else if mode != "cancelled" {
					wire += failure
				}
				release := make(chan struct{})
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("x-api-key") != "sk-a" || r.URL.Path != "/v1/messages" {
						t.Errorf("unexpected native request: credential=%q path=%q", r.Header.Get("x-api-key"), r.URL.Path)
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = w.Write([]byte(wire))
					if mode == "cancelled" {
						w.(http.Flusher).Flush()
						select {
						case <-r.Context().Done():
						case <-release:
						}
					}
				}))
				defer func() { close(release); upstream.CloseClientConnections(); upstream.Close() }()

				account := NewMockAccount()
				account.AddProviderWithBaseURL(schemas.Anthropic, 1, 1, upstream.URL)
				account.configs[schemas.Anthropic].NetworkConfig.MaxRetries = 0
				account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
				kv := newMockKVStore()
				type observation struct {
					served         bool
					key, errorType string
					errorMessage   string
				}
				observed := make(chan observation, 2)
				policy := &sessionOriginForwardingPolicy{SessionAffinity: testAffinity(kv), observed: func(outcome schemas.RouteOutcome) {
					result := observation{served: outcome.Served != nil, key: outcome.KeyID}
					if outcome.Err != nil {
						result.errorMessage = outcome.Err.GetErrorString()
						if outcome.Err.Error != nil && outcome.Err.Error.Type != nil {
							result.errorType = *outcome.Err.Error.Type
						}
					}
					observed <- result
				}}
				var plugins []schemas.LLMPlugin
				recorder := &requestContextRecorder{fakeRoutingPlugin: fakeRoutingPlugin{name: "owned-request-context"}, contexts: make(chan *schemas.BifrostContext, 1)}
				if mode == "cancelled" {
					plugins = []schemas.LLMPlugin{recorder}
				}
				client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, SessionAffinity: policy, Logger: NewNoOpLogger(), LLMPlugins: plugins})
				if err != nil {
					t.Fatal(err)
				}
				defer client.Shutdown()
				ctx := sessionCtx("chunk-ownership")
				defer ctx.Cancel()
				callCtx := ctx
				scope := "nested-sdk"
				if mode == "cancelled" {
					callCtx = ctx.WithPluginScope(&scope)
				}
				var stream chan *schemas.BifrostStreamChunk
				var streamErr *schemas.BifrostError
				if raw {
					stream, streamErr = client.PassthroughStream(callCtx, schemas.Anthropic, &schemas.BifrostPassthroughRequest{Model: "claude", Method: http.MethodPost, Path: "/v1/messages", Body: []byte("{}")})
				} else {
					stream, streamErr = client.ChatCompletionStreamRequest(callCtx, &schemas.BifrostChatRequest{Provider: schemas.Anthropic, Model: "claude", Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
				}
				if streamErr != nil || stream == nil {
					t.Fatalf("native stream did not start: %v", streamErr)
				}
				if mode == "cancelled" {
					// Only the hidden execution child is cancelled. Its active
					// caller must still receive the synthetic terminal error.
					(<-recorder.contexts).Root().Cancel()
				}
				var body strings.Builder
				seenErrors := make(map[*schemas.BifrostError]bool)
				var receivedErrorMessage string
				sawOutput, sawError := false, false
				for chunk := range stream {
					if chunk == nil {
						continue
					}
					chunkErr := chunk.BifrostError
					if chunk.BifrostPassthroughResponse != nil {
						body.Write(chunk.BifrostPassthroughResponse.Body)
						sawOutput = sawOutput || chunk.BifrostPassthroughResponse.HasOutput
						chunkErr = chunk.BifrostPassthroughResponse.GetProviderError()
					}
					if chunk.BifrostChatResponse != nil {
						for _, choice := range chunk.BifrostChatResponse.Choices {
							sawOutput = sawOutput || (choice.ChatStreamResponseChoice != nil && choice.Delta.Content != nil && *choice.Delta.Content == "hello")
						}
					}
					if chunkErr != nil {
						sawError = true
						// Raw terminal metadata can repeat the same error pointer.
						// Process and recycle each error once, like a normal consumer.
						if !seenErrors[chunkErr] {
							seenErrors[chunkErr] = true
							wantType := "overloaded_error"
							if mode == "cancelled" {
								wantType = schemas.RequestCancelled
							}
							receivedErrorMessage = chunkErr.GetErrorString()
							if chunkErr.Error == nil || chunkErr.Error.Type == nil || *chunkErr.Error.Type != wantType || receivedErrorMessage == "" || (mode != "cancelled" && receivedErrorMessage != "native failure") {
								t.Errorf("native error changed before receipt: %v", chunkErr)
							}
							clearReceivedStreamError(chunkErr)
						}
					}
					*chunk = schemas.BifrostStreamChunk{}
				}
				wantOutput := mode != "failure" && mode != "cancelled"
				if sawOutput != wantOutput || sawError != (mode != "success") {
					t.Errorf("native stream output=%v error=%v, mode=%s", sawOutput, sawError, mode)
				}
				if raw && mode != "cancelled" && body.String() != wire {
					t.Error("raw native bytes changed")
				}
				select {
				case result := <-observed:
					if result.served != wantOutput || (wantOutput && result.key != "key-a") {
						t.Errorf("native observation changed after consumer reuse: %+v", result)
					}
					if !wantOutput {
						wantType := "overloaded_error"
						if mode == "cancelled" {
							wantType = schemas.RequestCancelled
						}
						if result.errorType != wantType || result.errorMessage != receivedErrorMessage {
							t.Errorf("failure observation read consumer-owned error: %+v", result)
						}
					}
				default:
					t.Error("stream closed before session observation")
				}
				select {
				case result := <-observed:
					t.Errorf("session observed more than once: %+v", result)
				default:
				}
				key, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.Anthropic), "claude"))
				if found != wantOutput || (found && key != "key-a") {
					t.Errorf("native binding=%q found=%v, want output=%v on key-a", key, found, wantOutput)
				}
			})
		}
	}
}

func clearReceivedStreamError(err *schemas.BifrostError) {
	if err.Error != nil {
		if err.Error.Type != nil {
			*err.Error.Type = "consumer-cleared"
		}
		if param, ok := err.Error.Param.(map[string]any); ok {
			clear(param)
		}
		*err.Error = schemas.ErrorField{}
	}
	if raw, ok := err.ExtraFields.RawResponse.(map[string]any); ok {
		clear(raw)
	}
	*err = schemas.BifrostError{}
}

func TestSessionOriginFirstStreamFailureIsFinal(t *testing.T) {
	for _, cancelAfterFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel_after_first=%v", cancelAfterFirst), func(t *testing.T) {
			const wire = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\nevent: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"error-a\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"error-b\"}}\n\nevent: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":3}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(wire))
			}))
			defer upstream.Close()
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.Anthropic, 1, 1, upstream.URL)
			account.configs[schemas.Anthropic].NetworkConfig.MaxRetries = 0
			account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
			kv := newMockKVStore()
			type observation struct {
				served                                   bool
				status                                   int
				kind, code, message, wrapped, param, raw string
			}
			observed := make(chan observation, 3)
			policy := &sessionOriginForwardingPolicy{SessionAffinity: testAffinity(kv), observed: func(outcome schemas.RouteOutcome) {
				// Read borrowed error data only inside Observe; retain independent values.
				result := observation{served: outcome.Served != nil}
				if err := outcome.Err; err != nil {
					if err.StatusCode != nil {
						result.status = *err.StatusCode
					}
					if err.Error != nil {
						result.message = err.Error.Message
						if err.Error.Type != nil {
							result.kind = *err.Error.Type
						}
						if err.Error.Code != nil {
							result.code = *err.Error.Code
						}
						if err.Error.Error != nil {
							result.wrapped = err.Error.Error.Error()
						}
						if param, ok := err.Error.Param.(map[string]any); ok {
							result.param, _ = param["cause"].(string)
						}
					}
					if raw, ok := err.ExtraFields.RawResponse.(map[string]any); ok {
						result.raw, _ = raw["source"].(string)
					}
				}
				observed <- result
			}}
			hook := &sessionOriginPlugin{post: func(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
				if resp != nil && resp.ChatResponse != nil {
					for _, choice := range resp.ChatResponse.Choices {
						if choice.ChatStreamResponseChoice == nil || choice.Delta.Content == nil {
							continue
						}
						content := *choice.Delta.Content
						if content == "error-a" || content == "error-b" {
							return nil, &schemas.BifrostError{
								StatusCode:  schemas.Ptr(http.StatusTeapot),
								Error:       &schemas.ErrorField{Type: schemas.Ptr(content), Code: schemas.Ptr("code-" + content), Message: content, Error: errors.New("wrapped-" + content), Param: map[string]any{"cause": content}},
								ExtraFields: schemas.BifrostErrorExtraFields{RawResponse: map[string]any{"source": content}},
							}, nil
						}
					}
				}
				return resp, err, nil
			}}
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, SessionAffinity: policy, Logger: NewNoOpLogger(), LLMPlugins: []schemas.LLMPlugin{hook}})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := sessionCtx("first-stream-failure")
			defer ctx.Cancel()
			ctx.SetValue(schemas.BifrostContextKeySendBackRawResponse, true)
			stream, streamErr := client.ChatCompletionStreamRequest(ctx, &schemas.BifrostChatRequest{Provider: schemas.Anthropic, Model: "claude", Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hello")}}}})
			if streamErr != nil || stream == nil {
				t.Fatalf("native stream did not start: %v", streamErr)
			}
			var sequence []string
			for chunk := range stream {
				if chunk == nil {
					continue
				}
				if err := chunk.BifrostError; err != nil {
					message := err.GetErrorString()
					sequence = append(sequence, message)
					if cancelAfterFirst && message == "error-a" {
						ctx.Cancel()
					}
					clearReceivedStreamError(err)
				}
				if response := chunk.BifrostChatResponse; response != nil {
					for _, choice := range response.Choices {
						if choice.ChatStreamResponseChoice != nil && choice.Delta.Content != nil && *choice.Delta.Content != "" {
							sequence = append(sequence, *choice.Delta.Content)
						}
					}
				}
				*chunk = schemas.BifrostStreamChunk{}
			}
			if cancelAfterFirst {
				if len(sequence) == 0 || sequence[0] != "error-a" || ctx.Err() != context.Canceled {
					t.Fatalf("caller did not cancel after the first error: sequence=%v err=%v", sequence, ctx.Err())
				}
			} else if got := strings.Join(sequence, ","); got != "error-a,hello,error-b" {
				t.Fatalf("native/hook sequence=%q", got)
			}
			select {
			case got := <-observed:
				want := observation{status: http.StatusTeapot, kind: "error-a", code: "code-error-a", message: "error-a", wrapped: "wrapped-error-a", param: "error-a", raw: "error-a"}
				if got != want {
					t.Errorf("first irreversible failure changed: %+v, want %+v", got, want)
				}
			default:
				t.Fatal("first failure was not observed")
			}
			select {
			case got := <-observed:
				t.Errorf("later output/error replaced the first failure: %+v", got)
			default:
			}
			if key, found := SessionStateString(kv, SessionStateKey(ctx, SessionStateKindKey, string(schemas.Anthropic), "claude")); found {
				t.Errorf("output after native origin failed bound key %q", key)
			}
		})
	}
}
