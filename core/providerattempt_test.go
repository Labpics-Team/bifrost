package bifrost

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/maximhq/bifrost/core/schemas"
)

type recordedProviderAttempt struct {
	info    schemas.ProviderAttemptInfo
	failure schemas.FailureClass
	success bool
	ended   bool
	mu      sync.Mutex
	done    chan *recordedProviderAttempt
}

func (a *recordedProviderAttempt) Observe(resp *schemas.BifrostResponse, err *schemas.BifrostError) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err != nil {
		a.failure = ClassifyFailure(err)
	}
	if resp != nil {
		a.success = true
	}
}
func (a *recordedProviderAttempt) End() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.ended {
		a.ended = true
		a.done <- a
	}
}

type recordingProviderObserver struct {
	begin atomic.Int64
	done  chan *recordedProviderAttempt
}

func (o *recordingProviderObserver) BeginProviderAttempt(_ *schemas.BifrostContext, info schemas.ProviderAttemptInfo) schemas.ProviderAttempt {
	o.begin.Add(1)
	return &recordedProviderAttempt{info: info, done: o.done}
}

func (o *recordingProviderObserver) ProviderConfigured(provider schemas.ModelProvider, config *schemas.ProviderConfig) string {
	return string(provider) + ":" + config.NetworkConfig.BaseURL
}

func TestProviderAttemptObserverSeesEachRetryAndStreamingTeardown(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		t.Run(map[bool]string{false: "unary", true: "stream"}[streaming], func(t *testing.T) {
			u := newScenarioUpstream(t)
			u.answer("sk-a", 401)
			account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{provA: {scenarioKey("a", 1), scenarioKey("b", 1)}})
			observer := &recordingProviderObserver{done: make(chan *recordedProviderAttempt, 8)}
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, Logger: NewDefaultLogger(schemas.LogLevelError), ProviderAttemptObserver: observer, KeySelector: func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
				return keys[0], nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Shutdown()
			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			if streaming {
				ch, e := client.ChatCompletionStreamRequest(ctx, scenarioRequest(provA, "m", nil))
				if e != nil {
					t.Fatal(e.GetErrorString())
				}
				for chunk := range ch {
					if chunk.BifrostError != nil {
						t.Fatal(chunk.BifrostError.GetErrorString())
					}
				}
			} else {
				_, e := client.ChatCompletionRequest(ctx, scenarioRequest(provA, "m", nil))
				if e != nil {
					t.Fatal(e.GetErrorString())
				}
			}
			seen := map[string]*recordedProviderAttempt{}
			for i := 0; i < 2; i++ {
				select {
				case a := <-observer.done:
					seen[a.info.KeyID] = a
				case <-time.After(2 * time.Second):
					t.Fatal("provider attempt never ended")
				}
			}
			if seen["a"] == nil || seen["a"].failure != schemas.FailureClassCredential || seen["b"] == nil || !seen["b"].success || seen["b"].failure != "" {
				t.Fatalf("incorrect attempt observations: %+v", seen)
			}
			for _, a := range seen {
				wantType := schemas.ChatCompletionRequest
				if streaming {
					wantType = schemas.ChatCompletionStreamRequest
				}
				if a.info.RequestType != wantType {
					t.Fatalf("attempt request type = %s, want %s", a.info.RequestType, wantType)
				}
				if a.info.ProviderRevision == "" || a.info.Key.ID != a.info.KeyID || a.info.ResolvedModel != "m" {
					t.Fatalf("attempt lost actual provider/key configuration: %+v", a.info)
				}
			}
			requireHits(t, u, map[string]int{"sk-a": 1, "sk-b": 1})
		})
	}
}

func TestProviderAttemptObserverSeesTTFTFailureBeforeHealthyFallback(t *testing.T) {
	upstream := newTTFTUpstream()
	fallback := newTTFTUpstream()
	client := newTTFTTestClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { upstream.stall(r, time.Second) }), fallback.slowAnthropicHandler(0))
	observer := &recordingProviderObserver{done: make(chan *recordedProviderAttempt, 8)}
	client.providerAttemptObserver = observer
	ctx := ttftContext(30 * time.Millisecond)
	stream, err := client.ChatCompletionStreamRequest(ctx, ttftChatRequest(anthropicFallback))
	if err != nil {
		t.Fatal(err.GetErrorString())
	}
	for chunk := range stream {
		if chunk.BifrostError != nil {
			t.Fatal(chunk.BifrostError.GetErrorString())
		}
	}
	seen := map[schemas.ModelProvider]*recordedProviderAttempt{}
	for i := 0; i < 2; i++ {
		select {
		case a := <-observer.done:
			seen[a.info.Provider] = a
		case <-time.After(2 * time.Second):
			t.Fatal("stream attempt did not finish")
		}
	}
	if ctx.Err() != nil {
		t.Fatalf("TTFT cancelled caller context: %v", ctx.Err())
	}
	if a := seen[schemas.OpenAI]; a == nil || a.failure != schemas.FailureClassTimeout {
		t.Fatalf("TTFT header refusal not observed as timeout: %+v", a)
	}
	if a := seen[schemas.Anthropic]; a == nil || !a.success || a.failure != "" {
		t.Fatalf("healthy fallback not observed: %+v", a)
	}
}

func TestProviderAttemptObserverSkipsGenAITranslationRefusal(t *testing.T) {
	upstream := newScenarioUpstream(t)
	account := scenarioAccount(upstream, map[schemas.ModelProvider][]schemas.Key{provA: {scenarioKey("a", 1)}})
	observer := &recordingProviderObserver{done: make(chan *recordedProviderAttempt, 8)}
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account: account, Logger: NewDefaultLogger(schemas.LogLevelError), ProviderAttemptObserver: observer,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Shutdown)

	for _, mode := range []string{"unary", "stream"} {
		t.Run(mode, func(t *testing.T) {
			ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(5*time.Second))
			ctx.SetValue(schemas.BifrostContextKeyIntegrationType, "genai")
			ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
			const reason = "interactions fields response_format are served by gemini and vertex only"
			ctx.SetValue(schemas.BifrostContextKeyGenAITranslationRefusal, reason)
			request := &schemas.BifrostResponsesRequest{
				Provider: provA, Model: "m",
				Input: []schemas.ResponsesMessage{{
					Role:    schemas.Ptr(schemas.ResponsesInputMessageRoleUser),
					Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("hi")},
				}},
			}

			var refusal *schemas.BifrostError
			if mode == "stream" {
				_, refusal = client.ResponsesStreamRequest(ctx, request)
			} else {
				_, refusal = client.ResponsesRequest(ctx, request)
			}
			if refusal == nil || refusal.StatusCode == nil || *refusal.StatusCode != http.StatusBadRequest ||
				!strings.Contains(refusal.GetErrorString(), reason) {
				t.Fatalf("expected translation refusal, got %+v", refusal)
			}
			if started := observer.begin.Swap(0); started != 0 {
				t.Errorf("translation refusal started %d provider attempts", started)
			}
			requireHits(t, upstream, map[string]int{"sk-a": 0})
		})
	}
}

func BenchmarkProviderAttemptObserverDisabled(b *testing.B) {
	client := &Bifrost{}
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	key := schemas.Key{ID: "key"}
	b.ReportAllocs()
	for b.Loop() {
		client.beginProviderAttempt(ctx, schemas.OpenAI, "model", key, nil, "")
	}
}

func TestExplicitKeySelectionExplainsNativePin(t *testing.T) {
	keys := []schemas.Key{{ID: "first", Name: "First", Value: *schemas.NewSecretVar("sk-first"), Models: []string{"*"}}, {ID: "chosen", Name: "Chosen", Value: *schemas.NewSecretVar("sk-chosen"), Models: []string{"*"}}}
	account := NewMockAccount()
	account.AddProvider(schemas.OpenAI, 1, 10)
	account.SetKeysForProvider(schemas.OpenAI, keys)
	client := &Bifrost{account: account, logger: NewDefaultLogger(schemas.LogLevelError)}
	for _, byName := range []bool{false, true} {
		for _, multi := range []bool{false, true} {
			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			if byName {
				ctx.SetValue(schemas.BifrostContextKeyAPIKeyName, "Chosen")
			} else {
				ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, "chosen")
			}
			var selected []schemas.Key
			var err error
			if multi {
				selected, err = pinKeys(ctx, keys, schemas.OpenAI)
			} else {
				var canRotate bool
				selected, canRotate, err = client.selectKeyFromProviderForModelWithPool(ctx, schemas.ChatCompletionRequest, schemas.OpenAI, "model", schemas.OpenAI)
				if canRotate {
					t.Fatal("explicit pin became a rotating pool")
				}
			}
			if err != nil || len(selected) != 1 || selected[0].ID != "chosen" {
				t.Fatalf("pin changed: %+v %v", selected, err)
			}
			logs := ctx.GetRoutingEngineLogs()
			if len(logs) != 1 || logs[0].Engine != schemas.RoutingEngineCore || !strings.Contains(strings.ToLower(logs[0].Message), "explicit") || !strings.Contains(logs[0].Message, "Chosen") {
				t.Fatalf("native pin lost its explanation: %+v", logs)
			}
		}
	}
}

type passthroughObservationProbe struct {
	active  atomic.Bool
	begun   atomic.Int64
	output  atomic.Bool
	failure atomic.Bool
}

func (p *passthroughObservationProbe) BeginProviderAttempt(*schemas.BifrostContext, schemas.ProviderAttemptInfo) schemas.ProviderAttempt {
	p.begun.Add(1)
	if p.active.Load() {
		return p
	}
	return nil
}

func (p *passthroughObservationProbe) Observe(response *schemas.BifrostResponse, _ *schemas.BifrostError) {
	if response != nil && response.PassthroughResponse != nil {
		if response.PassthroughResponse.HasOutput {
			p.output.Store(true)
		}
		if response.PassthroughResponse.GetProviderError() != nil {
			p.failure.Store(true)
		}
	}
}

func (*passthroughObservationProbe) End() {}

func passthroughObservationRequest(provider schemas.ModelProvider) *schemas.BifrostPassthroughRequest {
	req := &schemas.BifrostPassthroughRequest{
		Provider: provider, Model: "gpt-4", Method: http.MethodPost, Path: "/v1/responses",
		Body: []byte(`{"model":"gpt-4","input":"hello","stream":true}`),
	}
	if provider == schemas.Elevenlabs {
		req.Model, req.Path = "eleven_multilingual_v2", "/v1/text-to-speech/voice/stream"
		req.Body = []byte(`{"model_id":"eleven_multilingual_v2","text":"hello"}`)
	}
	return req
}

func passthroughObservationBody(provider schemas.ModelProvider, failed bool, deltas int) []byte {
	if provider == schemas.Elevenlabs {
		return []byte{0xff, 0xfb, 0x90, 0, 'd', 'a', 't', 'a', ':', '\n', '\n', 1, 2, 3}
	}
	body := "event: response.created\ndata: {\"type\":\"response.created\"}\n\n" +
		strings.Repeat("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n", deltas)
	if failed {
		return []byte(body + "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"server_error\",\"message\":\"synthetic failure\"}}}\n\n")
	}
	return []byte(body + "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-4\",\"usage\":{\"input_tokens\":5,\"output_tokens\":3,\"total_tokens\":8}}}\n\n")
}

func newPassthroughObservationClient(t testing.TB, provider schemas.ModelProvider, body []byte, config schemas.BifrostConfig) *Bifrost {
	t.Helper()
	contentType := "text/event-stream"
	if provider == schemas.Elevenlabs {
		contentType = "audio/mpeg"
	}
	return newPassthroughMediaTypeClient(t, provider, body, config, contentType, http.StatusOK)
}

func newPassthroughMediaTypeClient(t testing.TB, provider schemas.ModelProvider, body []byte, config schemas.BifrostConfig, contentType string, status int) *Bifrost {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if contentType == "" {
			w.Header()["Content-Type"] = nil
		} else {
			w.Header().Set("Content-Type", contentType)
		}
		w.WriteHeader(status)
		_, _ = w.Write(body)
	}))
	t.Cleanup(upstream.Close)
	account := NewMockAccount()
	account.AddProviderWithBaseURL(provider, 1, 1, upstream.URL)
	account.configs[provider].NetworkConfig.MaxRetries = 0
	key := schemas.Key{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}
	if provider == schemas.Azure {
		key.AzureKeyConfig = &schemas.AzureKeyConfig{Endpoint: *schemas.NewSecretVar(upstream.URL)}
	}
	account.SetKeysForProvider(provider, []schemas.Key{key})
	config.Account, config.Logger = account, NewDefaultLogger(schemas.LogLevelError)
	client, err := Init(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Shutdown)
	return client
}

func readPassthroughObservation(t testing.TB, client *Bifrost, ctx *schemas.BifrostContext, provider schemas.ModelProvider, body []byte) (output, failed bool, usage *schemas.BifrostPassthroughUsage) {
	t.Helper()
	stream, err := client.PassthroughStream(ctx, provider, passthroughObservationRequest(provider))
	if err != nil {
		t.Fatal(err.GetErrorString())
	}
	offset := 0
	for chunk := range stream {
		if chunk.BifrostError != nil {
			t.Fatal(chunk.BifrostError.GetErrorString())
		}
		raw := chunk.BifrostPassthroughResponse
		if raw == nil {
			continue
		}
		if raw.StatusCode != http.StatusOK || !raw.OutputTracked {
			t.Fatalf("wire status or recognized format changed: status=%d tracked=%v", raw.StatusCode, raw.OutputTracked)
		}
		end := offset + len(raw.Body)
		if end > len(body) || !bytes.Equal(raw.Body, body[offset:end]) {
			t.Fatal("passthrough changed upstream bytes")
		}
		offset = end
		output = output || raw.HasOutput
		failed = failed || raw.ProviderError != nil
		if raw.PassthroughUsage != nil {
			usage = raw.PassthroughUsage
		}
	}
	if offset != len(body) {
		t.Fatalf("passthrough forwarded %d of %d bytes", offset, len(body))
	}
	return
}

func TestPassthroughObservationDemand(t *testing.T) {
	for _, provider := range []schemas.ModelProvider{schemas.OpenAI, schemas.Azure, schemas.Elevenlabs} {
		for _, tc := range []struct {
			name                                                  string
			session, store, disabled, observer, active, decorated bool
			want                                                  bool
		}{
			{name: "off"},
			{name: "store_without_session", store: true},
			{name: "observer_declined", observer: true},
			{name: "session_without_store", session: true},
			{name: "session_disabled", session: true, store: true, disabled: true},
			{name: "session", session: true, store: true, want: true},
			{name: "observer", observer: true, active: true, want: true},
			{name: "decorated_session_without_store", session: true, decorated: true, want: true},
		} {
			for _, failed := range []bool{false, true} {
				if failed && provider == schemas.Elevenlabs {
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/error=%v", provider, tc.name, failed), func(t *testing.T) {
					body := passthroughObservationBody(provider, failed, 2)
					config := schemas.BifrostConfig{}
					if tc.store {
						config.KVStore = newMockKVStore()
					}
					if tc.decorated {
						config.SessionAffinity = &sessionOriginForwardingPolicy{SessionAffinity: NewSessionAffinity(nil, NewDefaultLogger(schemas.LogLevelError))}
					}
					probe := &passthroughObservationProbe{}
					probe.active.Store(tc.active)
					if tc.observer {
						config.ProviderAttemptObserver = probe
					}
					client := newPassthroughObservationClient(t, provider, body, config)
					ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
					defer ctx.Cancel()
					if tc.session {
						ctx.SetValue(schemas.BifrostContextKeySessionID, "observation-demand")
					}
					if tc.disabled {
						ctx.SetValue(schemas.BifrostContextKeySessionAffinity, false)
					}
					output, failure, usage := readPassthroughObservation(t, client, ctx, provider, body)
					if output != tc.want || failure != (tc.want && failed) {
						t.Errorf("output=%v error=%v, want observation=%v upstream_error=%v", output, failure, tc.want, failed)
					}
					if !failed && provider != schemas.Elevenlabs && (usage == nil || usage.LLMUsage == nil || usage.LLMUsage.PromptTokens != 5 || usage.LLMUsage.CompletionTokens != 3) {
						t.Errorf("observation demand changed native usage: %+v", usage)
					}
					if tc.observer && probe.begun.Load() != 1 {
						t.Fatalf("actual BeginProviderAttempt calls=%d, want 1", probe.begun.Load())
					}
					if tc.active && (!probe.output.Load() || probe.failure.Load() != failed) {
						t.Fatalf("active attempt lost metadata: output=%v error=%v", probe.output.Load(), probe.failure.Load())
					}
				})
			}
		}
	}
}

func TestPassthroughObservationReusedAndDerivedRequests(t *testing.T) {
	body := passthroughObservationBody(schemas.OpenAI, false, 1)
	probe := &passthroughObservationProbe{}
	client := newPassthroughObservationClient(t, schemas.OpenAI, body, schemas.BifrostConfig{ProviderAttemptObserver: probe})
	parent := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer parent.Cancel()
	for _, derived := range []bool{false, true} {
		for _, enabled := range []bool{true, false, true, false} {
			probe.active.Store(enabled)
			ctx := parent
			if derived {
				ctx = schemas.NewBifrostContext(context.WithValue(parent, "observation-wrapper", true), schemas.NoDeadline)
			}
			output, failure, _ := readPassthroughObservation(t, client, ctx, schemas.OpenAI, body)
			// Reuse the native attempt boundary, which also clears the closed stream.
			clearCtxForFallback(ctx)
			if derived {
				ctx.Cancel()
			}
			if output != enabled || failure {
				t.Fatalf("derived=%v active=%v: stale output=%v error=%v", derived, enabled, output, failure)
			}
		}
	}
}

func BenchmarkPassthroughObservationNative(b *testing.B) {
	for _, provider := range []schemas.ModelProvider{schemas.OpenAI, schemas.Azure, schemas.Elevenlabs} {
		for _, enabled := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/observer=%v", provider, enabled), func(b *testing.B) {
				body := passthroughObservationBody(provider, false, 64)
				probe := &passthroughObservationProbe{}
				probe.active.Store(enabled)
				config := schemas.BifrostConfig{}
				if enabled {
					config.ProviderAttemptObserver = probe
				}
				client := newPassthroughObservationClient(b, provider, body, config)
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
					readPassthroughObservation(b, client, ctx, provider, body)
					ctx.Cancel()
				}
				b.StopTimer()
				b.ReportMetric(float64(unsafe.Sizeof(schemas.BifrostContext{})), "context-B")
				b.ReportMetric(float64(unsafe.Sizeof(schemas.BifrostPassthroughRequest{})), "request-B")
			})
		}
	}
}

func TestPassthroughObservationOpaqueTimestampOrigin(t *testing.T) {
	const body = "{\"audio_base64\":\"YXVkaW8=\",\"alignment\":null,\"normalized_alignment\":null}\n"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	defer upstream.Close()
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.Elevenlabs, 1, 1, upstream.URL)
	account.configs[schemas.Elevenlabs].NetworkConfig.MaxRetries = 0
	account.SetKeysForProvider(schemas.Elevenlabs, []schemas.Key{{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1}})
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	ctx := sessionCtx("timestamp-origin")
	defer ctx.Cancel()
	req := passthroughObservationRequest(schemas.Elevenlabs)
	req.Path = "/v1/text-to-speech/voice123/stream/with-timestamps"
	stream, bifrostErr := client.PassthroughStream(ctx, schemas.Elevenlabs, req)
	if bifrostErr != nil {
		t.Fatal(bifrostErr.GetErrorString())
	}
	var received strings.Builder
	tracked := false
	for chunk := range stream {
		if chunk.BifrostError != nil {
			t.Fatal(chunk.BifrostError.GetErrorString())
		}
		if raw := chunk.BifrostPassthroughResponse; raw != nil {
			received.Write(raw.Body)
			tracked = tracked || raw.OutputTracked
			if raw.HasOutput || raw.GetProviderError() != nil {
				t.Errorf("opaque timestamp bytes invented a parsed outcome: %+v", raw)
			}
		}
	}
	if received.String() != body {
		t.Fatal("passthrough changed timestamp JSON-lines")
	}
	if tracked {
		t.Error("unparsed timestamp JSON-lines were marked as tracked output")
	}
	key := SessionStateKey(ctx, SessionStateKindKey, string(schemas.Elevenlabs), req.Model)
	if bound, found := SessionStateString(kv, key); !found || bound != "key-a" {
		t.Fatalf("successful opaque EOF did not bind native origin: key=%q found=%v", bound, found)
	}
}

type passthroughObservationDispatchProbe struct {
	schemas.Provider
	requests []*schemas.BifrostPassthroughRequest
}

func (p *passthroughObservationDispatchProbe) PassthroughStream(_ *schemas.BifrostContext, _ schemas.PostHookRunner, _ func(context.Context), _ schemas.Key, request *schemas.BifrostPassthroughRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	p.requests = append(p.requests, request)
	return nil, nil
}

func TestPassthroughObservationPreparedBodySurvivesAttempts(t *testing.T) {
	source := &openCountingSource{BodySource: schemas.NewBytesBodySource([]byte("retained body"))}
	request := &schemas.BifrostPassthroughRequest{BodySource: source}
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()
	message := &ChannelMessage{Context: ctx, BifrostRequest: schemas.BifrostRequest{
		RequestType: schemas.PassthroughStreamRequest, PassthroughRequest: request,
	}}
	provider := &passthroughObservationDispatchProbe{}
	client := &Bifrost{}
	for _, enabled := range []bool{true, false} {
		if _, err := client.handleProviderStreamRequest(provider, nil, message, schemas.Key{}, nil, nil, enabled); err != nil {
			t.Fatal(err.GetErrorString())
		}
	}
	observed, unobserved := provider.requests[0], provider.requests[1]
	if source.opens != 1 || string(request.Body) != "retained body" {
		t.Fatalf("observation discarded the prepared body between attempts: reads=%d body=%q", source.opens, request.Body)
	}
	if observed == request || !observed.StreamObservationEnabled() || unobserved != request || request.StreamObservationEnabled() {
		t.Fatal("an attempt leaked its observation setting into the reusable request")
	}
	if &observed.Body[0] != &request.Body[0] || observed.BodySource != request.BodySource {
		t.Fatal("observation copied the prepared payload")
	}
	// A caller can resubmit an earlier provider request. Normalize it without
	// changing what the first asynchronous attempt still observes.
	message.PassthroughRequest = observed
	if _, err := client.handleProviderStreamRequest(provider, nil, message, schemas.Key{}, nil, nil, false); err != nil {
		t.Fatal(err.GetErrorString())
	}
	if provider.requests[2] == observed || provider.requests[2].StreamObservationEnabled() || !observed.StreamObservationEnabled() || source.opens != 1 {
		t.Fatal("resubmission retained stale demand or changed the earlier attempt")
	}
}

func TestPassthroughObservationAzureAnthropic(t *testing.T) {
	const body = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"type\":\"message\",\"model\":\"claude-sonnet-4-5\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n" +
		"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"synthetic overload\"}}\n\n"
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("observer=%v", enabled), func(t *testing.T) {
			probe := &passthroughObservationProbe{}
			probe.active.Store(enabled)
			client := newPassthroughObservationClient(t, schemas.Azure, []byte(body), schemas.BifrostConfig{ProviderAttemptObserver: probe})
			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			defer ctx.Cancel()
			req := passthroughObservationRequest(schemas.Azure)
			req.Model, req.Path = "claude-sonnet-4-5", "/v1/messages"
			stream, err := client.PassthroughStream(ctx, schemas.Azure, req)
			if err != nil {
				t.Fatal(err.GetErrorString())
			}
			var received strings.Builder
			output, failure := false, false
			for chunk := range stream {
				if chunk.BifrostError != nil {
					t.Fatal(chunk.BifrostError.GetErrorString())
				}
				if raw := chunk.BifrostPassthroughResponse; raw != nil {
					received.Write(raw.Body)
					output = output || raw.HasOutput
					failure = failure || raw.ProviderError != nil
					if !raw.OutputTracked {
						t.Fatal("native Anthropic format was lost")
					}
				}
			}
			if received.String() != body || output != enabled || failure != enabled {
				t.Fatalf("Azure selected incorrect native observation: bytes=%v output=%v error=%v enabled=%v", received.String() == body, output, failure, enabled)
			}
		})
	}
}

// A passthrough response declares its own format. Bytes in an opaque body must
// not become a structured output/error event or an early stream terminator.
func TestPassthroughObservationResponseMediaType(t *testing.T) {
	body := "\xff\xfb\x90\x00" + strings.Repeat("\x00", 4090) +
		"\n\nevent: error\ndata: " + passthroughMediaTypeError + "\n\n" +
		"data: {\"type\":\"response.completed\",\"candidates\":[{\"finishReason\":\"STOP\"}]}\n\n" +
		strings.Repeat("\x01", 8192)
	for _, provider := range []schemas.ModelProvider{schemas.OpenAI, schemas.Azure, schemas.Anthropic, schemas.Gemini, schemas.Elevenlabs} {
		for _, contentType := range []string{"audio/mpeg", "application/octet-stream", "application/x-model-output"} {
			for _, mode := range []string{"off", "session", "observer"} {
				t.Run(fmt.Sprintf("%s/%s/%s", provider, contentType, mode), func(t *testing.T) {
					kv := newMockKVStore()
					probe := &passthroughObservationProbe{}
					probe.active.Store(mode == "observer")
					config := schemas.BifrostConfig{KVStore: kv}
					if mode == "observer" {
						config.ProviderAttemptObserver = probe
					}
					client := newPassthroughMediaTypeClient(t, provider, []byte(body), config, contentType, http.StatusOK)
					ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
					defer ctx.Cancel()
					if mode == "session" {
						ctx.SetValue(schemas.BifrostContextKeySessionID, "response-media-type")
					}
					req := passthroughObservationRequest(provider)
					switch provider {
					case schemas.OpenAI, schemas.Azure:
						req.Path = "/v1/audio/speech"
					case schemas.Anthropic:
						req.Path, req.Model = "/v1/files/file-a/content", "claude-sonnet-4-5"
					case schemas.Gemini:
						req.Path, req.Model = "/v1beta/files/file-a:download", "gemini-2.5-flash"
					}
					stream, err := client.PassthroughStream(ctx, provider, req)
					if err != nil {
						t.Fatal(err.GetErrorString())
					}
					var wire strings.Builder
					output := false
					wantTracked := provider == schemas.Elevenlabs && contentType == "audio/mpeg"
					for chunk := range stream {
						if chunk.BifrostError != nil {
							t.Fatal(chunk.BifrostError.GetErrorString())
						}
						if raw := chunk.BifrostPassthroughResponse; raw != nil {
							wire.Write(raw.Body)
							output = output || raw.HasOutput
							if raw.OutputTracked != wantTracked || raw.GetProviderError() != nil {
								t.Errorf("format=%q tracked=%v error=%v, want tracked=%v", contentType, raw.OutputTracked, raw.GetProviderError(), wantTracked)
							}
						}
					}
					if wire.String() != body {
						t.Errorf("opaque body was interpreted as framing: forwarded %d of %d bytes", wire.Len(), len(body))
					}
					wantOutput := wantTracked && mode != "off"
					if output != wantOutput || probe.output.Load() != (wantOutput && mode == "observer") {
						t.Errorf("output=%v attempt_output=%v, want useful=%v mode=%s", output, probe.output.Load(), wantOutput, mode)
					}
					if probe.failure.Load() {
						t.Error("opaque body invented an attempt failure")
					}
					if mode == "session" {
						key := SessionStateKey(ctx, SessionStateKindKey, string(provider), req.Model)
						if bound, found := SessionStateString(kv, key); !found || bound != "key-a" {
							t.Errorf("successful native stream did not bind origin: key=%q found=%v", bound, found)
						}
					}
				})
			}
		}
	}
}

func TestPassthroughObservationAudioProtocol(t *testing.T) {
	output := "event: speech.audio.delta\ndata: {\"type\":\"speech.audio.delta\",\"audio\":\"YXVkaW8=\"}\n\n"
	for _, provider := range []schemas.ModelProvider{schemas.OpenAI, schemas.Azure} {
		for _, tc := range []struct {
			name, contentType, body string
			status                  int
			output, failed, bound   bool
		}{
			{"SSE audio", "Text/Event-Stream; charset=UTF-8", output, 200, true, false, true},
			{"SSE failure", "text/event-stream", "event: error\ndata: " + passthroughMediaTypeError + "\n\n", 200, false, true, false},
			{"JSON failure", "application/json; charset=utf-8", passthroughMediaTypeError, 200, false, true, false},
			{"JSON subtype failure", "application/problem+json", passthroughMediaTypeError, 200, false, true, false},
			{"SSE preamble", "text/event-stream", responsesMediaTypePreamble, 200, false, false, false},
			{"headerless SSE failure", "", "event: error\ndata: " + passthroughMediaTypeError + "\n\n", 200, false, true, false},
		} {
			t.Run(string(provider)+"/"+tc.name, func(t *testing.T) {
				kv := newMockKVStore()
				probe := &passthroughObservationProbe{}
				probe.active.Store(true)
				client := newPassthroughMediaTypeClient(t, provider, []byte(tc.body), schemas.BifrostConfig{KVStore: kv, ProviderAttemptObserver: probe}, tc.contentType, tc.status)
				ctx := sessionCtx("audio-protocol")
				defer ctx.Cancel()
				req := passthroughObservationRequest(provider)
				req.Path = "/v1/audio/speech"
				stream, err := client.PassthroughStream(ctx, provider, req)
				if err != nil {
					t.Fatal(err.GetErrorString())
				}
				var wire strings.Builder
				output, failed := false, false
				for chunk := range stream {
					if chunk.BifrostError != nil {
						t.Fatal(chunk.BifrostError.GetErrorString())
					}
					if raw := chunk.BifrostPassthroughResponse; raw != nil {
						wire.Write(raw.Body)
						output = output || raw.HasOutput
						failed = failed || raw.GetProviderError() != nil
						if !raw.OutputTracked {
							t.Error("structured response lost its output observer")
						}
					}
				}
				if wire.String() != tc.body || output != tc.output || failed != tc.failed {
					t.Errorf("wire=%v output=%v failed=%v, want output=%v failed=%v", wire.String() == tc.body, output, failed, tc.output, tc.failed)
				}
				if probe.output.Load() != tc.output || probe.failure.Load() != tc.failed {
					t.Error("actual attempt observer lost protocol outcome")
				}
				key := SessionStateKey(ctx, SessionStateKindKey, string(provider), req.Model)
				bound, found := SessionStateString(kv, key)
				if found != tc.bound || found && bound != "key-a" {
					t.Errorf("origin=%q found=%v, want bound=%v", bound, found, tc.bound)
				}
			})
		}
	}
}

const responsesMediaTypePreamble = ": keepalive\n\nevent: response.created\ndata: {\"type\":\"response.created\"}\n\n"

const passthroughMediaTypeError = `{"type":"error","error":{"type":"server_error","message":"synthetic failure"}}`
