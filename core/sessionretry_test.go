package bifrost

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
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
				if count := hitsB.Add(1); count == 3 && gjson.GetBytes(body, "model").String() != "next" {
					t.Error("the previous model replaced the requested model")
				} else if count >= 2 && gjson.GetBytes(body, "previous_response_id").String() != "resp_b" {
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
			if requestErr != nil || output != "ok" || hitsA.Load() != 1 || hitsB.Load() != 1 || key != "b" {
				t.Fatalf("output=%q error=%v attempts=%d/%d binding=%q", output, requestErr, hitsA.Load(), hitsB.Load(), key)
			}
			// A parallel branch moved back to A. The response itself still lives
			// on B, and continuing that branch must not take A's preference away.
			if err := kv.SetWithTTL(binding, "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			next := scenarioRequest(schemas.OpenAI, "m", nil).ToResponsesRequest()
			next.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_b")}
			if _, err := client.ResponsesRequest(sessionCtx(name), next); err != nil || hitsA.Load() != 1 || hitsB.Load() != 2 {
				t.Fatalf("stored branch sent to wrong key: A=%d B=%d error=%v", hitsA.Load(), hitsB.Load(), err)
			}
			requireSessionState(t, kv, name, SessionStateKindKey, schemas.OpenAI, "m", "a")
			// The new model already prefers A. The named response still
			// belongs to B and must not silently revert the new model.
			other := SessionStateKey(ctx, SessionStateKindKey, string(schemas.OpenAI), "next")
			if err := kv.SetWithTTL(other, "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			next.Model = "next"
			if _, err := client.ResponsesRequest(sessionCtx(name), next); err != nil || hitsA.Load() != 1 || hitsB.Load() != 3 {
				t.Fatalf("model switch lost placement: A=%d B=%d error=%v", hitsA.Load(), hitsB.Load(), err)
			}
			requireSessionState(t, kv, name, SessionStateKindKey, schemas.OpenAI, "next", "a")
			if owner := client.storedResponseOwner(sessionCtx(name+"-other"), next.Model, &schemas.BifrostRequest{ResponsesRequest: next}); owner.reference.Provider != "" {
				t.Fatal("response placement leaked across sessions")
			}
		})
	}
}

// Expire TTFT while the first event is being projected from a whole HTTP
// result. The upstream has already answered; no fallback may run now.
type expireOnProjection struct {
	streamHookRecorder
	seen atomic.Bool
}

func (p *expireOnProjection) PostLLMHook(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	if deadline := providerUtils.AttemptAbortFromContext(ctx); deadline != nil && resp != nil && !p.seen.Swap(true) {
		deadline.Expire()
	}
	return resp, err, nil
}

// A zero retry budget limits this request. A later turn still gets to
// use the native pool when the preferred key could not accept this one.
func TestSessionPoolAfterRefusal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    int
		branch  bool
		retries int
	}{
		{"signature", 429, false, 0}, {"item reference", 503, false, 0},
		{"stored", 429, true, 0}, {"stored rotation", 429, true, 1},
		{"unknown response", 429, true, 1}, {"conversation", 429, true, 1},
		{"failed fallback", 429, false, 0}, {"failed job", 200, false, 0},
		{"wrapped failed job", 429, false, 0},
		{"stream failed job", 200, false, 0}, {"stream wrapped failed job", 429, false, 0},
		{"stream receipt", 200, false, 0}, {"stream wrapped receipt", 429, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			receipt := strings.HasSuffix(tc.name, "receipt")
			job := receipt || strings.HasSuffix(tc.name, "failed job")
			stream := strings.HasPrefix(tc.name, "stream ")
			deadline := &expireOnProjection{}
			var hooks []schemas.LLMPlugin
			if stream {
				hooks = append(hooks, deadline)
			}
			const complete = `{"id":"resp_ok","object":"response","status":"completed","model":"m","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}`
			var a, b, fallback atomic.Int32
			u := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if !strings.Contains(string(body), "original-cipher") || tc.branch && !strings.Contains(string(body), "resp_old") {
					t.Errorf("history changed: %s", body)
				}
				if gjson.GetBytes(body, "model").String() == "backup" {
					fallback.Add(1)
					writeJSON(w, 503, `{"error":{"message":"Unavailable","type":"server_error"}}`)
					return
				}
				if r.Header.Get("Authorization") == "Bearer sk-a" {
					if a.Add(1) > 1 && receipt {
						writeJSON(w, 200, complete)
						return
					}
					if job {
						output := "[]"
						if receipt {
							output = `[{"type":"mcp_call","id":"mcp_17","name":"submit","arguments":"{}","server_label":"local","status":"completed","output":"receipt-17"}]`
						}
						reply := `{"id":"resp_started","object":"response","status":"failed","error":{"code":"rate_limit_exceeded","message":"Rejected"},"output":` + output + `}`
						if tc.code != 200 {
							reply = `{"error":{"code":"rate_limit_error","message":"Relay quota"},"response":` + reply + `}`
						}
						writeJSON(w, tc.code, reply)
					} else if tc.code == 429 {
						writeJSON(w, 429, azureRateLimitBody)
					} else {
						writeJSON(w, tc.code, `{"error":{"message":"Unavailable","type":"server_error"}}`)
					}
					return
				}
				b.Add(1)
				writeJSON(w, 200, complete)
			}))
			t.Cleanup(u.Close)
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, u.URL)
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)})
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = tc.retries
			kv := newMockKVStore()
			observer := &recordingProviderObserver{done: make(chan *recordedProviderAttempt, 16)}
			selector := func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
				if b.Load() > 0 { // only a confirmed binding can keep B now
					return keys[0], nil
				}
				return keys[len(keys)-1], nil
			}
			client, err := Init(t.Context(), schemas.BifrostConfig{
				Account: account, KVStore: kv, KeySelector: selector, LLMPlugins: hooks,
				Logger: NewDefaultLogger(schemas.LogLevelError), ProviderAttemptObserver: observer,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(client.Shutdown)
			bind := sessionCtx("turn")
			defer bind.Cancel()
			if err := kv.SetWithTTL(SessionStateKey(bind, SessionStateKindKey, string(schemas.OpenAI), "m"), "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			if tc.name == "stored" || tc.name == "stored rotation" {
				client.rememberStoredResponse(bind, "m", schemas.Route{Provider: schemas.OpenAI, Model: "m", KeyID: "a"},
					&schemas.BifrostResponsesResponse{Store: schemas.Ptr(true), ID: schemas.Ptr("resp_old")})
			}
			for i := range 5 {
				ctx := sessionCtx("turn")
				defer ctx.Cancel()
				req := newEncryptedReasoningRequest("original-cipher").ResponsesRequest
				req.Provider, req.Model = schemas.OpenAI, "m"
				if tc.name == "failed fallback" || job {
					req.Fallbacks = []schemas.Fallback{{Provider: schemas.OpenAI, Model: "backup"}}
				} else if tc.name == "conversation" {
					conv := &schemas.ResponsesResponseConversation{ResponsesResponseConversationStr: schemas.Ptr("resp_old")}
					if i%2 != 0 {
						conv = &schemas.ResponsesResponseConversation{ResponsesResponseConversationStruct: &schemas.ResponsesResponseConversationStruct{ID: "resp_old"}}
					}
					req.Params = &schemas.ResponsesParameters{Conversation: conv}
				} else if tc.branch {
					req.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_old")}
				} else if tc.code == 503 {
					req.Input = append(req.Input, schemas.ResponsesMessage{Type: schemas.Ptr(schemas.ResponsesMessageTypeItemReference), ID: schemas.Ptr("msg_stored")})
				}
				var reply *schemas.BifrostResponsesResponse
				var requestErr *schemas.BifrostError
				if stream {
					ctx.SetValue(schemas.BifrostContextKeyStreamFirstTokenTimeout, time.Minute)
					chunks, err := client.ResponsesStreamRequest(ctx, req)
					if err != nil || chunks == nil {
						t.Fatalf("turn %d: stream error: %v", i, err)
					}
					for chunk := range chunks {
						if chunk.BifrostError != nil {
							requestErr = chunk.BifrostError
						}
						if event := chunk.BifrostResponsesStreamResponse; event != nil && event.Response != nil {
							reply = event.Response
						}
					}
				} else {
					reply, requestErr = client.ResponsesRequest(ctx, req)
				}
				if i == 0 && tc.retries == 0 {
					if job {
						if requestErr != nil || reply == nil || reply.Error == nil || reply.Error.Code != "rate_limit_exceeded" || fallback.Load() != 0 {
							t.Fatalf("failed job was replayed or hidden: %v %v", reply, requestErr)
						}
						if (len(reply.Output) != 0) != receipt {
							t.Fatalf("unexpected returned work: %v", reply.Output)
						}
						if stream && !deadline.seen.Load() {
							t.Fatal("no active first-token deadline at projection")
						}
						select {
						case attempt := <-observer.done:
							if attempt.failure != schemas.FailureClassRateLimit || observer.begin.Load() != 1 {
								t.Fatalf("provider failure = %v, attempts = %d", attempt.failure, observer.begin.Load())
							}
						case <-time.After(time.Second):
							t.Fatal("terminal error did not reach provider health")
						}
					} else if tc.name == "failed fallback" {
						if requestErr == nil || fallback.Load() != 1 {
							t.Fatalf("error=%v fallback=%d", requestErr, fallback.Load())
						}
					} else {
						requireStatus(t, requestErr, tc.code, "")
					}
				} else if requestErr != nil || reply == nil || len(reply.Output) != 1 || reply.Output[0].Content == nil ||
					len(reply.Output[0].Content.ContentBlocks) != 1 || reply.Output[0].Content.ContentBlocks[0].Text == nil || *reply.Output[0].Content.ContentBlocks[0].Text != "ok" {
					t.Fatalf("turn %d: reply=%v error=%v", i, reply, requestErr)
				}
				wantA, wantB := 1, i+tc.retries
				if receipt {
					wantA, wantB = i+1, 0
				}
				if int(a.Load()) != wantA || int(b.Load()) != wantB {
					t.Fatalf("turn %d: calls A=%d B=%d", i, a.Load(), b.Load())
				}
			}
			want := "b"
			if tc.branch || receipt {
				want = "a"
			}
			requireSessionState(t, kv, "turn", SessionStateKindKey, schemas.OpenAI, "m", want)
		})
	}
}

func TestSessionRetryUsesNativeKeyPool(t *testing.T) {
	for _, tc := range []struct {
		name, state, hint      string
		retries, wantA, wantB  int
		pin, stream, wantError bool
	}{
		{name: "one retry", retries: 1, wantA: 1, wantB: 1},
		{name: "rate limit with empty delta", state: "in-band", retries: 1, wantA: 1, wantB: 1},
		{name: "long hint", hint: "60", retries: 2, wantA: 1, wantB: 1},
		{name: "zero retries", wantA: 1, wantError: true},
		{name: "explicit pin", retries: 3, pin: true, wantA: 4, wantError: true},
		{name: "signature", state: "signature", retries: 3, wantA: 1, wantB: 1},
		{name: "file reference", state: "file", retries: 2, wantA: 1, wantB: 1},
		{name: "image reference", state: "image", retries: 2, wantA: 1, wantB: 1},
		{name: "container reference", state: "container", retries: 2, wantA: 1, wantB: 1},
		{name: "unknown extension", state: "extension", retries: 2, wantA: 1, wantB: 1},
		{name: "native tool", state: "tool", retries: 2, wantA: 1, wantB: 1},
		{name: "stream", retries: 2, stream: true, wantA: 1, wantB: 1},
		{name: "stream long hint", hint: "60", retries: 2, stream: true, wantA: 1, wantB: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := newScenarioUpstream(t)
			account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{provA: {scenarioKey("a", 1), scenarioKey("b", 1)}})
			account.configs[provA].NetworkConfig.MaxRetries = tc.retries
			kv := newMockKVStore()
			client := scenarioClient(t, account, nil, kv)
			ctx := sessionCtx("rotation")
			defer ctx.Cancel()
			stateKey := SessionStateKey(ctx, SessionStateKindKey, string(provA), "m")
			if err := kv.SetWithTTL(stateKey, "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			u.mu.Lock()
			u.status["sk-a"], u.remaining["sk-a"] = http.StatusTooManyRequests, tc.retries+1
			u.mu.Unlock()
			if tc.hint != "" {
				u.reply("sk-a", scenarioReply{status: http.StatusTooManyRequests, body: azureRateLimitBody, header: map[string]string{"Retry-After": tc.hint}})
			}
			if tc.state == "in-band" {
				u.reply("sk-a", scenarioReply{status: http.StatusOK, body: `{"choices":[{"delta":{"role":"assistant","content":[ ],"extra":{ }},"finish_reason":"error"}],"error":{"code":429,"message":"busy"}}`})
			}
			if tc.pin {
				ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "a")
			}
			request := scenarioRequest(provA, "m", nil)
			if tc.state == "signature" {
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

// A provider can accept work and then fail before the first output token.
func TestSessionRetryStopsAtCommittedWork(t *testing.T) {
	for _, source := range []string{"error", "stream", "timeout"} {
		t.Run(source, func(t *testing.T) {
			ctx := sessionCtx("test")
			defer ctx.Cancel()
			ctx.SetValue(schemas.BifrostContextKeyTracer, &schemas.NoOpTracer{})
			job := &schemas.BifrostPassthroughJob{ID: "stored-job"}
			calls := 0
			handle := func(_ schemas.Key) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
				calls++
				err := createBifrostError("service unavailable", Ptr(503), nil, false)
				switch source {
				case "stream":
					ctx.SetValue(schemas.BifrostContextKeyStreamProviderJob, job)
				default:
					err.ExtraFields.ProviderJob = job
					if source == "timeout" {
						deadline := providerUtils.NewAttemptAbort(time.Hour)
						deadline.Expire()
						ctx.SetValue(schemas.BifrostContextKeyStreamAttemptAbort, deadline)
					}
				}
				return nil, err
			}
			_, err := executeRequestWithRetries(ctx, createTestConfig(2, time.Millisecond, time.Millisecond), handle, nil, schemas.ResponsesStreamRequest, schemas.OpenAI, "m", nil, NewDefaultLogger(schemas.LogLevelError))
			if calls != 1 || err == nil || shouldContinueWithFallbacks(ctx, err) {
				t.Fatalf("request replayable after %d calls: %v", calls, err)
			}
			if err.ExtraFields.ProviderJob != job {
				t.Fatal("lost the original job")
			}
			if source == "timeout" && !isFirstTokenTimeoutError(err) {
				t.Fatal("lost the timeout")
			}
		})
	}
	const item = `{"type":"mcp_call","id":"mcp_17","name":"submit","arguments":"{}","server_label":"local","status":"completed","output":"receipt-17"}`
	const fault = `{"code":"server_error","message":"interrupted"}`
	for _, frame := range []string{
		`{"type":"response.failed","response":{"id":"resp_started","status":"failed","error":` + fault + `,"output":[` + item + `]}}`,
		`{"type":"error","status_code":429,"error":` + fault + `,"item":` + item + `}`,
		`{"type":"response.failed","response":{"status":"failed","error":` + fault + `},"delta":"receipt-17"}`,
	} {
		t.Run("first event contains completed work", func(t *testing.T) {
			var posts atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				sseHandler(frame)(w, r)
			}))
			t.Cleanup(up.Close)
			account := NewMockAccount()
			account.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, up.URL)
			account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)})
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 1
			observer := &recordingProviderObserver{done: make(chan *recordedProviderAttempt, 8)}
			client, err := Init(t.Context(), schemas.BifrostConfig{Account: account, ProviderAttemptObserver: observer, Logger: NewDefaultLogger(schemas.LogLevelError)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(client.Shutdown)
			ctx := sessionCtx("committed")
			defer ctx.Cancel()
			req := scenarioRequest(schemas.OpenAI, "m", []schemas.Fallback{{Provider: schemas.OpenAI, Model: "another"}}).ToResponsesRequest()
			chunks, requestErr := client.ResponsesStreamRequest(ctx, req)
			if requestErr != nil || chunks == nil {
				t.Fatalf("lost the result after %d POSTs: %v", posts.Load(), requestErr)
			}
			var receipt string
			for chunk := range chunks {
				if event := chunk.BifrostResponsesStreamResponse; event != nil {
					data, _ := event.MarshalJSON()
					if string(event.Type) != gjson.Get(frame, "type").String() || gjson.GetBytes(data, `[response.error.code,error.code].0`).String() != "server_error" {
						t.Fatalf("lost terminal failure: %s", data)
					}
					receipt = gjson.GetBytes(data, `[response.output.0.output,item.output,delta].0`).String()
				}
			}
			if posts.Load() != 1 || receipt != "receipt-17" {
				t.Fatalf("got %q after %d POSTs", receipt, posts.Load())
			}
			select {
			case a := <-observer.done:
				if a.failure != schemas.FailureClassTransient {
					t.Fatalf("terminal failure was reported as %v", a.failure)
				}
			case <-time.After(time.Second):
				t.Fatal("terminal failure did not reach provider health")
			}
		})
	}
	// Keep the same retry budget and fallback while changing both protocol
	// and envelope. A receipt can accompany an error or broken accounting.
	for _, tc := range []struct {
		provider    schemas.ModelProvider
		body, frame string
	}{
		{schemas.OpenAI,
			`{"model":[],"choices":[{"message":{"role":"assistant","content":"receipt-17"}}],"usage":{"prompt_tokens":12,"completion_tokens":"?"}}`,
			`{"choices":[{"delta":{}},{"index":1,"message":{"role":"assistant","content":[{"type":"text","text":"receipt-17"}]}}],"error":` + fault + `}`},
		{schemas.Anthropic,
			`{"model":[],"content":[{"type":"text","text":"receipt-17"}],"usage":{"input_tokens":12,"output_tokens":"?"}}`,
			`{"type":"error","message":{"usage":{"input_tokens":"?"},"content":[{"type":"text","text":"receipt-17"}]},"error":{"type":"overloaded_error","message":"interrupted"}}`},
		{schemas.Gemini,
			`{"modelVersion":[],"candidates":[{"content":{"role":"model","parts":[{"text":"receipt-17"}]}}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":"?"}}`,
			`{"candidates":[{"content":{"role":"model","parts":[{"text":"receipt-17"}]},"finishReason":"STOP"}],"error":{"code":503,"message":"interrupted"}}`},
	} {
		t.Run(string(tc.provider), func(t *testing.T) {
			var posts atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if posts.Add(1) == 1 {
					writeJSON(w, http.StatusOK, tc.body)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "event: error\ndata: "+tc.frame+"\n\n")
			}))
			t.Cleanup(up.Close)
			account := NewMockAccount()
			account.AddProviderWithBaseURL(tc.provider, 1, 100, up.URL)
			account.SetKeysForProvider(tc.provider, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)})
			account.configs[tc.provider].NetworkConfig.MaxRetries = 1
			client := scenarioClient(t, account, nil, newMockKVStore())
			ctx := sessionCtx("accounting")
			defer ctx.Cancel()
			request := func() *schemas.BifrostChatRequest {
				return scenarioRequest(tc.provider, "m", []schemas.Fallback{{Provider: tc.provider, Model: "backup"}})
			}
			reply, err := client.ChatCompletionRequest(ctx, request())
			if data, _ := schemas.Marshal(reply); err != nil || posts.Load() != 1 || !strings.Contains(string(data), "receipt-17") || reply.Usage == nil || reply.Usage.PromptTokens != 12 {
				t.Fatalf("got %s, error %v after %d calls", data, err, posts.Load())
			}
			next := sessionCtx("interrupted")
			defer next.Cancel()
			chunks, err := client.ChatCompletionStreamRequest(next, request())
			if err != nil || chunks == nil {
				t.Fatalf("no result, error %v after %d calls", err, posts.Load())
			}
			receipts, terminal := 0, false
			for c := range chunks {
				if data, _ := schemas.Marshal(c.BifrostChatResponse); strings.Contains(string(data), "receipt-17") {
					receipts++
				}
				terminal = terminal || c.BifrostError != nil
			}
			if receipts != 1 || !terminal || posts.Load() != 2 {
				t.Fatalf("receipts=%d terminal=%t calls=%d", receipts, terminal, posts.Load())
			}
		})
	}
	t.Run("one-shot body", func(t *testing.T) {
		const payload = `{"model":"m","input":"original user work"}`
		var calls atomic.Int32
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			body, err := io.ReadAll(r.Body)
			if key := r.Header.Get("Authorization"); key != "Bearer sk-b" {
				t.Errorf("wrong key: %s", key)
			}
			if err != nil || string(body) != payload {
				t.Errorf("received %q, err=%v", body, err)
			}
			writeJSON(w, 503, `{"error":{"message":"unavailable"}}`)
		}))
		t.Cleanup(up.Close)
		account := NewMockAccount()
		account.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, up.URL)
		account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)})
		account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 2
		client := scenarioClient(t, account, nil, newMockKVStore())
		ctx := sessionCtx("upload")
		defer ctx.Cancel()
		ctx.SetValue(schemas.BifrostContextKeyLargePayloadMode, true)
		ctx.SetValue(schemas.BifrostContextKeyLargePayloadReader, strings.NewReader(payload))
		ctx.SetValue(schemas.BifrostContextKeyLargePayloadContentLength, len(payload))
		ctx.SetValue(schemas.BifrostContextKeyLargePayloadContentType, "application/json")
		// The first key cannot serve the model. Its pre-dispatch failure
		// leaves the body intact for the configured backup.
		unavailable := scenarioKey("unavailable", 1)
		unavailable.Models = schemas.WhiteList{"different"}
		account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{unavailable, scenarioKey("b", 1)})
		ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "unavailable")
		request := scenarioRequest(schemas.OpenAI, "m", []schemas.Fallback{{Provider: schemas.OpenAI, Model: "m", KeyID: "b"}, {Provider: schemas.OpenAI, Model: "another"}}).ToResponsesRequest()
		request.Input = nil
		_, err := client.ResponsesRequest(ctx, request)
		if calls.Load() != 1 || err == nil || err.StatusCode == nil || *err.StatusCode != 503 {
			t.Fatalf("one-shot upload: calls=%d err=%v", calls.Load(), err)
		}
	})
}

func TestSessionStoredKeyFallback(t *testing.T) {
	var hitsA, hitsB atomic.Int32
	var closed atomic.Bool
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if gjson.GetBytes(body, "previous_response_id").Str != "resp_prior" {
			t.Errorf("dropped history: %s", body)
		}
		switch r.Header.Get("Authorization") {
		case "Bearer sk-a":
			hitsA.Add(1)
			writeJSON(w, 404, `{"error":{"code":"previous_response_not_found","message":"Unknown stored response"}}`)
		case "Bearer sk-b":
			hitsB.Add(1)
			if closed.Load() {
				writeJSON(w, 404, `{"error":{"param":"previous_response_id","message":"Unknown stored response"}}`)
				return
			}
			writeJSON(w, 200, `{"id":"resp_b","object":"response","model":"m","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"resumed"}]}]}`)
		default:
			t.Error("unrelated credential saw stored state")
		}
	}))
	t.Cleanup(up.Close)
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, up.URL)
	first := scenarioKey("a", 1)
	first.Name = "first"
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{first, scenarioKey("b", 1), scenarioKey("c", 1)})
	pinned := schemas.Fallback{Provider: schemas.OpenAI, Model: "m", KeyID: "a"}
	allowed := schemas.Fallback{Provider: schemas.OpenAI, Model: "m", KeyID: "b"}
	other := schemas.Fallback{Provider: schemas.OpenAI, Model: "another", KeyID: "c"}
	router := &scenarioRouter{route: fixedRoute(pinned, other, allowed)}
	client := scenarioClient(t, account, router, newMockKVStore())
	ctx := sessionCtx("placed")
	defer ctx.Cancel()
	req := scenarioRequest("", "m", nil).ToResponsesRequest()
	req.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_prior")}
	reply, err := client.ResponsesRequest(ctx, req)
	if err != nil || hitsA.Load() != 1 || hitsB.Load() != 1 || reply == nil || len(reply.Output) != 1 ||
		reply.Output[0].Content == nil || len(reply.Output[0].Content.ContentBlocks) != 1 || *reply.Output[0].Content.ContentBlocks[0].Text != "resumed" {
		t.Fatalf("pinned key fallback: A=%d B=%d error=%v response=%v", hitsA.Load(), hitsB.Load(), err, reply)
	}

	// A caller can name a key while the fallback chain identifies it by ID.
	hitsA.Store(0)
	hitsB.Store(0)
	byName := sessionCtx("by-name")
	defer byName.Cancel()
	byName.SetValue(schemas.BifrostContextKeyAPIKeyName, first.Name)
	router.setRoute(fixedRoute(schemas.Fallback{Provider: schemas.OpenAI, Model: "m"}, pinned, allowed))
	req = scenarioRequest("", "m", nil).ToResponsesRequest()
	req.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_prior")}
	if _, err := client.ResponsesRequest(byName, req); err != nil || hitsA.Load() != 1 || hitsB.Load() != 1 {
		t.Fatalf("caller pin: A=%d B=%d error=%v", hitsA.Load(), hitsB.Load(), err)
	}

	hitsA.Store(0)
	hitsB.Store(0)
	direct := sessionCtx("direct")
	defer direct.Cancel()
	direct.SetValue(schemas.BifrostContextKeyDirectKey, first)
	router.setRoute(fixedRoute(schemas.Fallback{Provider: schemas.OpenAI, Model: "m"}, allowed))
	req = scenarioRequest("", "m", nil).ToResponsesRequest()
	req.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_prior")}
	if _, err := client.ResponsesRequest(direct, req); err != nil || hitsA.Load() != 1 || hitsB.Load() != 1 {
		t.Fatalf("direct key: A=%d B=%d error=%v", hitsA.Load(), hitsB.Load(), err)
	}

	// The same explicit backup must not re-enter an exhausted unpinned pool.
	closed.Store(true)
	hitsA.Store(0)
	hitsB.Store(0)
	fresh := NewMockAccount()
	fresh.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, up.URL)
	fresh.SetKeysForProvider(schemas.OpenAI, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)})
	pinned.KeyID = ""
	client = scenarioClient(t, fresh, &scenarioRouter{route: fixedRoute(pinned, allowed, allowed)}, newMockKVStore())
	otherCtx := sessionCtx("unpinned")
	defer otherCtx.Cancel()
	req = scenarioRequest("", "m", nil).ToResponsesRequest()
	req.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp_prior")}
	_, err = client.ResponsesRequest(otherCtx, req)
	if err == nil || hitsA.Load() != 1 || hitsB.Load() != 1 || err.StatusCode == nil || *err.StatusCode != 404 {
		t.Fatalf("exhausted history: A=%d B=%d error=%v", hitsA.Load(), hitsB.Load(), err)
	}
}

// The first continuation on a model may reuse an eligible key without
// moving another model's binding or steering independent work.
func TestSessionModelChange(t *testing.T) {
	pool := []schemas.Key{{ID: "a"}, {ID: "b"}}
	a := testAffinity(newMockKVStore())
	pick := func(model string, scope replayScope, keys []schemas.Key, want string) *schemas.BifrostContext {
		t.Helper()
		ctx := sessionCtx("switch")
		t.Cleanup(ctx.Cancel)
		ctx.SetValue(sessionAffinityResolvedKey, sessionResolution{scope: scope})
		key, ok := a.ResolveKey(ctx, schemas.OpenAI, model, keys)
		if ok != (want != "") || ok && key.ID != want {
			t.Fatalf("model %s, scope %d: followed %q (%t), want %q", model, scope, key.ID, ok, want)
		}
		return ctx
	}
	serve := func(ctx *schemas.BifrostContext, model, id string) {
		route := routeOf(schemas.OpenAI, model)
		a.Observe(ctx, route, servedBy(route, id, false))
	}
	refuse := func(ctx *schemas.BifrostContext) {
		a.Observe(ctx, routeOf(schemas.OpenAI, "B"), schemas.RouteOutcome{Err: &schemas.BifrostError{StatusCode: schemas.Ptr(400), Error: &schemas.ErrorField{Code: schemas.Ptr("invalid_encrypted_content"), Message: "Rejected"}}})
	}
	serve(pick("A", portableInput, pool, ""), "A", "a")
	pick("B", portableInput, pool, "")
	pick("B", signedInput, []schemas.Key{{ID: "b"}, {ID: "c"}}, "")
	invalid := pick("B", placedInput, pool, "a")
	a.Observe(invalid, routeOf(schemas.OpenAI, "B"), schemas.RouteOutcome{Err: &schemas.BifrostError{
		StatusCode: schemas.Ptr(400), Error: &schemas.ErrorField{Param: "max_output_tokens", Message: "Invalid parameter"},
	}})
	refuse(pick("B", placedInput, pool, "a"))
	pick("B", signedInput, pool, "")
	serve(pick("A", signedInput, pool, "a"), "A", "a")
	late := pick("B", placedInput, pool, "a")
	serve(pick("B", signedInput, pool, "a"), "B", "b")
	refuse(late)
	pick("C", placedInput, pool, "b")
	pick("A", signedInput, pool, "a")
	pick("B", signedInput, pool, "b")
	// B's old key left the pool. The eligible key from A is still preferred.
	serve(pick("A", signedInput, pool, "a"), "A", "a")
	pick("B", signedInput, []schemas.Key{{ID: "c"}, {ID: "a"}}, "a")
}

func TestSessionStoredModelChoice(t *testing.T) {
	kv := newMockKVStore()
	client := &Bifrost{kvStore: kv, sessionAffinity: testAffinity(kv)}
	owner := schemas.Route{Provider: schemas.OpenRouter, Model: "org/A", KeyID: "a"}
	// A persisted branch from before model switches used the requested
	// model in its address. New replies must supersede it without a scan.
	ctx := sessionCtx("branch")
	defer ctx.Cancel()
	legacy := SessionStateKey(ctx, "response", "A", "resp1")
	if err := kv.SetWithTTL(legacy, `{"Provider":"openai","Model":"A","KeyID":"old"}`, time.Hour); err != nil {
		t.Fatal(err)
	}
	req := newEncryptedReasoningRequest("saved")
	req.ResponsesRequest.Model = "A"
	req.ResponsesRequest.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp1")}
	if got := client.storedResponseOwner(ctx, "A", req); got.reference.KeyID != "old" {
		t.Fatalf("lost response from earlier version: %+v", got.reference)
	}
	client.rememberStoredResponse(sessionCtx("branch"), "A", owner, &schemas.BifrostResponsesResponse{Store: schemas.Ptr(true), ID: schemas.Ptr("resp1")})
	for _, tc := range []struct {
		requested         string
		offered           string
		inferred, allowed bool
	}{
		{"B", "org/B", true, true}, {"B", "org/A", false, false}, {"A", "org/B", true, false},
	} {
		ctx := sessionCtx("branch")
		t.Cleanup(ctx.Cancel)
		req := newEncryptedReasoningRequest("saved")
		req.ResponsesRequest.Provider, req.ResponsesRequest.Model = schemas.OpenAI, "B"
		req.ResponsesRequest.Params = &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("resp1")}
		req.PrimaryInferred = true
		req.ResponsesRequest.Fallbacks = []schemas.Fallback{{Provider: schemas.OpenRouter, Model: tc.offered, Inferred: tc.inferred}}
		err := client.resolveSessionRoute(ctx, schemas.Route{Model: tc.requested}, req)
		if (err == nil) != tc.allowed || tc.allowed && (req.ResponsesRequest.Provider != schemas.OpenRouter || req.ResponsesRequest.Model != "org/B") {
			t.Fatalf("target %+v resolved to %s/%s: %v", tc, req.ResponsesRequest.Provider, req.ResponsesRequest.Model, err)
		}
	}
}

func TestSessionCompactionRequiresHistory(t *testing.T) {
	var calls atomic.Int32
	cases := []struct {
		code     int
		reply    string
		accepted bool
	}{
		{200, " { } ", false}, {200, "null", false}, {200, `{"output":[]}`, false},
		{200, `{"id":"started","output":[{}]}`, false},
		{200, `{"output":[{"type":"compaction"}]}`, false},
		{200, `{"output":[{"type":"message","role":"assistant","content":[]}]}`, false},
		{200, `{"output":[{"role":"user","content":""}]}`, false},
		{200, `{"output":[{"type":"message","role":"user","content":"original"}]}`, true},
		{200, `{"error":{"code":"server_error"},"output":[{"role":"user","content":"old"}]}`, false},
		{200, `{"error":{"code":"invalid_request_error","message":"Rejected"}}`, false},
		{400, `{"error":{"type":"invalid_request_error","message":"The request was rejected by the model service"}}`, false},
		{200, `{"output":[{"type":"future_checkpoint","encrypted_content":"new"}]}`, true},
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "original-cipher") {
			t.Errorf("original history lost: %s", body)
		}
		i := int(calls.Add(1)) - 1
		if i >= len(cases) {
			t.Error("unexpected replay")
			w.WriteHeader(400)
			return
		}
		writeJSON(w, cases[i].code, cases[i].reply)
	}))
	t.Cleanup(up.Close)
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, up.URL)
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{scenarioKey("a", 1), scenarioKey("b", 1)})
	account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
	c := scenarioClient(t, account, nil, newMockKVStore())
	for i, tc := range cases {
		ctx := sessionCtx("compact")
		t.Cleanup(ctx.Cancel)
		input := newEncryptedReasoningRequest("original-cipher").ResponsesRequest.Input
		resp, err := c.CompactionRequest(ctx, &schemas.BifrostCompactionRequest{Provider: schemas.OpenAI, Model: "m", Input: input})
		if int(calls.Load()) != i+1 || (err == nil) != tc.accepted || tc.accepted && (resp == nil || len(resp.Output) != 1) {
			t.Fatalf("reply %s: %d attempts, response %+v, error %v", tc.reply, calls.Load(), resp, err)
		}
	}
}
