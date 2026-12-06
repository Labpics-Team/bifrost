package adaptive

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/providers/anthropic"
	"github.com/maximhq/bifrost/core/providers/gemini"
	"github.com/maximhq/bifrost/core/providers/openai"
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestAdaptiveOutputRequiresPayloadAcrossModalities(t *testing.T) {
	text := "output"
	for _, tc := range []struct {
		name     string
		response schemas.BifrostResponse
		want     bool
	}{
		{"empty audio", schemas.BifrostResponse{SpeechStreamResponse: &schemas.BifrostSpeechStreamResponse{}}, false},
		{"speech", schemas.BifrostResponse{SpeechStreamResponse: &schemas.BifrostSpeechStreamResponse{Audio: []byte{1}}}, true},
		{"transcription", schemas.BifrostResponse{TranscriptionStreamResponse: &schemas.BifrostTranscriptionStreamResponse{Delta: &text}}, true},
		{"image metadata", schemas.BifrostResponse{ImageGenerationStreamResponse: &schemas.BifrostImageGenerationStreamResponse{Size: "1024x1024"}}, false},
		{"image", schemas.BifrostResponse{ImageGenerationStreamResponse: &schemas.BifrostImageGenerationStreamResponse{URL: text}}, true},
		{"empty refusal", schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Part: &schemas.ResponsesMessageContentBlock{ResponsesOutputMessageContentRefusal: &schemas.ResponsesOutputMessageContentRefusal{}}}}, false},
		{"refusal", schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Part: &schemas.ResponsesMessageContentBlock{ResponsesOutputMessageContentRefusal: &schemas.ResponsesOutputMessageContentRefusal{Refusal: text}}}}, true},
		{"empty reasoning", chatDelta(&schemas.ChatStreamResponseChoiceDelta{ReasoningDetails: []schemas.ChatReasoningDetails{{}}}), false},
		{"reasoning", chatDelta(&schemas.ChatStreamResponseChoiceDelta{ReasoningDetails: []schemas.ChatReasoningDetails{{Text: &text}}}), true},
		{"chat image", chatDelta(&schemas.ChatStreamResponseChoiceDelta{Images: []schemas.ChatAssistantMessageImage{{ImageURL: schemas.ChatInputImage{URL: text}}}}), true},
		{"chat audio metadata", chatDelta(&schemas.ChatStreamResponseChoiceDelta{Audio: &schemas.ChatAudioMessageAudio{ID: "audio-id"}}), false},
		{"chat audio", chatDelta(&schemas.ChatStreamResponseChoiceDelta{Audio: &schemas.ChatAudioMessageAudio{Data: text}}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasOutput(&tc.response); got != tc.want {
				t.Fatalf("output=%v, want %v", got, tc.want)
			}
		})
	}
}

func chatDelta(delta *schemas.ChatStreamResponseChoiceDelta) schemas.BifrostResponse {
	return schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{Choices: []schemas.BifrostResponseChoice{{ChatStreamResponseChoice: &schemas.ChatStreamResponseChoice{Delta: delta}}}}}
}

func TestAdaptiveOutputUsesPassthroughProducerSignal(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response schemas.BifrostPassthroughResponse
		want     bool
	}{
		{"unknown body", schemas.BifrostPassthroughResponse{Body: []byte("data: hello\n\n")}, false},
		{"split frame completes", schemas.BifrostPassthroughResponse{Body: []byte("lo\"}\n\n"), HasOutput: true}, true},
		{"final total latency", schemas.BifrostPassthroughResponse{ExtraFields: schemas.BifrostResponseExtraFields{Latency: 90000}}, false},
		{"unary body", schemas.BifrostPassthroughResponse{Body: []byte(`{"output":"hello"}`)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasOutput(&schemas.BifrostResponse{PassthroughResponse: &tc.response}); got != tc.want {
				t.Fatalf("output=%v, want %v", got, tc.want)
			}
		})
	}
}

func TestAdaptiveOutputRecognizesCompletedImageGeneration(t *testing.T) {
	for _, result := range []string{"", "image-data"} {
		item := schemas.ResponsesMessage{
			ResponsesToolMessage: &schemas.ResponsesToolMessage{
				ResponsesImageGenerationCall: &schemas.ResponsesImageGenerationCall{Result: result},
			},
		}
		for _, response := range []*schemas.BifrostResponsesStreamResponse{
			{Item: &item},
			{Response: &schemas.BifrostResponsesResponse{Output: []schemas.ResponsesMessage{item}}},
		} {
			if got := hasOutput(&schemas.BifrostResponse{ResponsesStreamResponse: response}); got != (result != "") {
				t.Fatalf("image result=%q output=%v", result, got)
			}
		}
	}
}

func TestAdaptivePassthroughFailuresDoNotRecoverKey(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		stream     bool
	}{
		{"SSE failure under HTTP 200", "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"server_error\",\"message\":\"server failed\"}}}\n\n", 200, true},
		{"HTTP stream failure", "{\"error\":{\"message\":\"server failed\"}}", 500, true},
		{"HTTP unary rate limit", "{\"error\":{\"message\":\"rate limited\"}}", 429, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := testController()
			requestType := schemas.PassthroughRequest
			if tc.stream {
				requestType = schemas.PassthroughStreamRequest
			}
			ctx := testContext()
			a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: schemas.OpenAI, Model: "m", KeyID: "a", RequestType: requestType})
			var wire strings.Builder
			if tc.stream {
				runner := func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
					a.Observe(response, err)
					return response, err
				}
				ch := providerUtils.StreamPassthroughHTTP(ctx, runner, nil, io.NopCloser(strings.NewReader(tc.body)), providerUtils.PassthroughStreamParams{
					StatusCode: tc.status,
					StartTime:  time.Now(),
					HasOutput:  openai.HasOpenAIPassthroughOutput,
					ParseError: openai.ParseOpenAIPassthroughError,
					EndsStream: openai.EndsOpenAIPassthroughStream,
				})
				for chunk := range ch {
					if chunk.BifrostError != nil {
						t.Fatalf("passthrough changed the client's wire error: %+v", chunk.BifrostError)
					}
					if chunk.BifrostPassthroughResponse != nil {
						wire.Write(chunk.BifrostPassthroughResponse.Body)
					}
				}
			} else {
				a.Observe(&schemas.BifrostResponse{PassthroughResponse: &schemas.BifrostPassthroughResponse{StatusCode: tc.status, Body: []byte(tc.body)}}, nil)
				wire.WriteString(tc.body)
			}
			a.End()
			if wire.String() != tc.body {
				t.Fatal("passthrough changed error bytes")
			}
			if status := c.Status()[0]; status.ErrorRate != 1 || status.LatencySamples != 0 {
				t.Fatalf("native failure was treated as successful provider work: %+v", status)
			}
		})
	}
}

func TestAdaptivePassthroughNativeErrorClasses(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		parse      func([]byte) *schemas.BifrostError
		class      schemas.FailureClass
		retryAfter int64
	}{
		{"OpenAI rate limit", `{"type":"error","code":"rate_limit_exceeded","message":"slow down"}`, openai.ParseOpenAIPassthroughError, schemas.FailureClassRateLimit, 0},
		{"OpenAI quota", `{"type":"response.failed","response":{"error":{"code":"insufficient_quota","message":"budget exhausted"}}}`, openai.ParseOpenAIPassthroughError, schemas.FailureClassQuota, 0},
		{"OpenAI request", `{"type":"error","error":{"code":"context_length_exceeded","message":"too long"}}`, openai.ParseOpenAIPassthroughError, schemas.FailureClassCallerFault, 0},
		{"Anthropic overload", `{"type":"error","error":{"type":"overloaded_error","message":"busy"}}`, anthropic.ParseAnthropicPassthroughError, schemas.FailureClassTransient, 0},
		{"Anthropic credential", `{"type":"error","error":{"type":"authentication_error","message":"invalid key"}}`, anthropic.ParseAnthropicPassthroughError, schemas.FailureClassCredential, 0},
		{"Gemini rate limit", `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"rate limited","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"39s"}]}}`, gemini.ParseGeminiPassthroughError, schemas.FailureClassRateLimit, 39000},
		{"Interactions failure", `{"event_type":"error","error":{"code":"internal","message":"upstream failed"}}`, gemini.ParseGeminiPassthroughError, schemas.FailureClassUnknown, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testContext()
			c, _ := testController()
			a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p", Model: "m", KeyID: "a", RequestType: schemas.PassthroughStreamRequest})
			body := "data: " + tc.body + "\n\n"
			var wire strings.Builder
			runner := func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
				a.Observe(response, err)
				return response, err
			}
			ch := providerUtils.StreamPassthroughHTTP(ctx, runner, nil, io.NopCloser(strings.NewReader(body)), providerUtils.PassthroughStreamParams{
				StatusCode: 200, StartTime: time.Now(), ParseError: tc.parse,
			})
			for chunk := range ch {
				if chunk.BifrostError != nil {
					t.Fatalf("provider observation rewrote the wire: %+v", chunk.BifrostError)
				}
				if response := chunk.BifrostPassthroughResponse; response != nil {
					wire.Write(response.Body)
				}
			}
			if got := a.(*attempt).failure; got != tc.class {
				t.Fatalf("failure=%q, want %q", got, tc.class)
			}
			if got := a.(*attempt).retryAfter; got != tc.retryAfter {
				t.Fatalf("retryAfter=%d, want %d", got, tc.retryAfter)
			}
			a.End()
			a.End()
			status := c.Status()[0]
			wantSamples := 1
			if tc.class == schemas.FailureClassCallerFault {
				wantSamples = 0
			}
			if int(status.Samples) != wantSamples || status.LatencySamples != 0 {
				t.Fatalf("error observation counted output or repeated completion: %+v", status)
			}
			if wire.String() != body {
				t.Fatal("passthrough changed provider error bytes")
			}
		})
	}
}

func TestAdaptivePassthroughErrorMetadataPreservesHTTPStatusAndRetryHint(t *testing.T) {
	response := &schemas.BifrostPassthroughResponse{
		StatusCode: 429,
		Headers:    map[string]string{"retry-after": "42"},
	}
	err := passthroughResponseError(&schemas.BifrostResponse{PassthroughResponse: response})
	if err == nil || err.StatusCode == nil || *err.StatusCode != 429 || err.ExtraFields.RetryAfter != 42000 {
		t.Fatalf("native HTTP error lost its status or retry hint: %+v", err)
	}
	if response.ProviderError != nil || response.StatusCode != 429 {
		t.Fatal("observing a passthrough error mutated its response")
	}
}

func TestAdaptivePassthroughKnownFailureSurvivesClientCancellation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result *schemas.BifrostResponse
		err    *schemas.BifrostError
		want   schemas.FailureClass
	}{
		{"native semantic failure", &schemas.BifrostResponse{PassthroughResponse: &schemas.BifrostPassthroughResponse{StatusCode: 200, ProviderError: responseError(503)}}, nil, schemas.FailureClassTransient},
		{"native HTTP failure", &schemas.BifrostResponse{PassthroughResponse: &schemas.BifrostPassthroughResponse{StatusCode: 429}}, nil, schemas.FailureClassRateLimit},
		{"typed failure", nil, responseError(503), schemas.FailureClassTransient},
		{"typed provider timeout", nil, &schemas.BifrostError{Error: &schemas.ErrorField{Type: schemas.Ptr(schemas.RequestTimedOut)}}, schemas.FailureClassTimeout},
		{"typed cancellation", nil, &schemas.BifrostError{Error: &schemas.ErrorField{Type: schemas.Ptr(schemas.RequestCancelled)}}, schemas.FailureClassCancelled},
		{"caller cancellation only", &schemas.BifrostResponse{}, nil, schemas.FailureClassCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := schemas.NewBifrostContext(parent, schemas.NoDeadline)
			c, _ := testController()
			a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p", Model: "m", KeyID: "a", RequestType: schemas.PassthroughStreamRequest})
			a.Observe(tc.result, tc.err)
			cancel()
			a.End()
			status := c.Status()[0]
			if tc.want == schemas.FailureClassCancelled {
				if status.Samples != 0 || status.ErrorRate != 0 {
					t.Fatalf("caller cancellation trained provider health: %+v", status)
				}
			} else if status.Samples != 1 || status.ErrorRate != 1 || status.FailureClass != tc.want {
				t.Fatalf("client cancellation erased known provider failure %q: %+v", tc.want, status)
			}
		})
	}
}

func TestAdaptivePassthroughObservedErrorIsSharedAndDoesNotMutateMetadata(t *testing.T) {
	native := responseError(502)
	response := &schemas.BifrostPassthroughResponse{StatusCode: 401, ProviderError: native}
	observed := response.GetProviderError()
	if observed.StatusCode == nil || *observed.StatusCode != 401 || *native.StatusCode != 502 {
		t.Fatal("real HTTP status did not take precedence without mutating native error metadata")
	}
	if got := (&schemas.BifrostPassthroughResponse{StatusCode: 200}).GetProviderError(); got != nil {
		t.Fatal("successful passthrough was reported as an error")
	}
	if got := (*schemas.BifrostPassthroughResponse)(nil).GetProviderError(); got != nil {
		t.Fatal("nil passthrough was reported as an error")
	}
}

func TestAdaptivePassthroughControlEventsDoNotFail(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		parse      func([]byte) *schemas.BifrostError
	}{
		{"OpenAI empty envelope", `{"error":{}}`, openai.ParseOpenAIPassthroughError},
		{"OpenAI unknown event", `{"type":"future.event","error":{"code":"server_error"}}`, openai.ParseOpenAIPassthroughError},
		{"Anthropic empty envelope", `{"error":{}}`, anthropic.ParseAnthropicPassthroughError},
		{"Anthropic ping", `{"type":"ping","error":{"type":"overloaded_error"}}`, anthropic.ParseAnthropicPassthroughError},
		{"Gemini metadata", `{"error":{"message":"metadata without an error code"}}`, gemini.ParseGeminiPassthroughError},
		{"Gemini unknown event", `{"event_type":"future.event","error":{"code":503,"message":"metadata"}}`, gemini.ParseGeminiPassthroughError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.parse([]byte(tc.body)); err != nil {
				t.Fatalf("unknown/control payload became an upstream failure: %+v", err)
			}
		})
	}
}

func TestAdaptivePassthroughCancellationHandlerKeepsKnownFailure(t *testing.T) {
	for _, late := range []*schemas.BifrostError{
		{Error: &schemas.ErrorField{Type: schemas.Ptr(schemas.RequestCancelled)}},
		{Error: &schemas.ErrorField{Type: schemas.Ptr(schemas.RequestTimedOut)}},
		{IsBifrostError: true, Error: &schemas.ErrorField{Message: "local cleanup"}},
	} {
		parent, cancel := context.WithCancel(context.Background())
		ctx := schemas.NewBifrostContext(parent, schemas.NoDeadline)
		c, _ := testController()
		a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p", Model: "m", KeyID: "a", RequestType: schemas.PassthroughStreamRequest})
		a.Observe(&schemas.BifrostResponse{PassthroughResponse: &schemas.BifrostPassthroughResponse{StatusCode: 200, ProviderError: responseError(503)}}, nil)
		cancel()
		a.Observe(nil, late)
		a.End()
		if status := c.Status()[0]; status.Samples != 1 || status.ErrorRate != 1 || status.FailureClass != schemas.FailureClassTransient {
			t.Fatalf("cleanup erased the observed provider failure: %+v", status)
		}
	}
}

func TestAdaptivePassthroughCoalescedOutputAndFailureRemainIndependent(t *testing.T) {
	c, now := testController()
	ctx := testContext()
	a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p", Model: "m", KeyID: "a", RequestType: schemas.PassthroughStreamRequest})
	*now = now.Add(time.Second)
	body := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n" +
		"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"server_error\",\"message\":\"failed\"}}}\n\n"
	runner := func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
		a.Observe(response, err)
		return response, err
	}
	ch := providerUtils.StreamPassthroughHTTP(ctx, runner, nil, io.NopCloser(strings.NewReader(body)), providerUtils.PassthroughStreamParams{
		StatusCode: 200, StartTime: time.Now(), HasOutput: openai.HasOpenAIPassthroughOutput,
		ParseError: openai.ParseOpenAIPassthroughError, EndsStream: openai.EndsOpenAIPassthroughStream,
	})
	for range ch {
	}
	a.End()
	if status := c.Status()[0]; status.LatencySamples != 1 || status.LatencyMS != 1000 || status.Samples != 1 || status.ErrorRate != 1 {
		t.Fatalf("transport coalescing changed the output or failure observation: %+v", status)
	}
}

func TestAdaptiveOutputSharedSchemaIsNilSafe(t *testing.T) {
	if (*schemas.BifrostResponse)(nil).HasStreamOutput() {
		t.Fatal("nil response has stream output")
	}
}

func TestAdaptiveOutputEncryptedReasoningMatchesNative(t *testing.T) {
	for _, encrypted := range []string{"", "opaque-reasoning"} {
		item := schemas.ResponsesMessage{ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: &encrypted}}
		typed := &schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Item: &item}}
		native := []byte(`{"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"` + encrypted + `"}}`)
		if got, want := typed.HasStreamOutput(), openai.HasOpenAIPassthroughOutput(native); got != want || got != (encrypted != "") {
			t.Fatalf("encrypted reasoning=%q typed output=%v native output=%v", encrypted, got, want)
		}
	}
}

func TestAdaptiveOutputAnthropicSignatureMatchesNative(t *testing.T) {
	for _, tc := range []struct {
		name, event string
	}{
		{"delta", `{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"SIGNATURE"}}`},
		{"part", `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":"SIGNATURE"}}`},
	} {
		for _, signature := range []string{"", "opaque-signature"} {
			t.Run(tc.name+"/"+signature, func(t *testing.T) {
				native := []byte(strings.ReplaceAll(tc.event, "SIGNATURE", signature))
				var event anthropic.AnthropicStreamEvent
				if err := json.Unmarshal(native, &event); err != nil {
					t.Fatal(err)
				}
				state := anthropic.AcquireAnthropicResponsesStreamState()
				defer anthropic.ReleaseAnthropicResponsesStreamState(state)
				responses, err, end := event.ToBifrostResponsesStream(context.Background(), 0, state)
				if err != nil || end {
					t.Fatalf("signature conversion failed: err=%+v end=%v", err, end)
				}
				got := false
				for _, response := range responses {
					got = got || (&schemas.BifrostResponse{ResponsesStreamResponse: response}).HasStreamOutput()
				}
				want := signature != ""
				if raw := anthropic.HasAnthropicPassthroughOutput(native); got != want || raw != want {
					t.Fatalf("signature=%q typed output=%v native output=%v, want %v", signature, got, raw, want)
				}
			})
		}
	}
}

func TestAdaptivePassthroughRepeatedOutputKeepsFirstLatency(t *testing.T) {
	c, now := testController()
	ctx := testContext()
	a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{Provider: "p", Model: "m", KeyID: "a", RequestType: schemas.PassthroughStreamRequest})
	outputs := 0
	runner := func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
		if response != nil && response.PassthroughResponse != nil && len(response.PassthroughResponse.Body) > 0 {
			*now = now.Add(time.Second)
			if response.HasStreamOutput() {
				outputs++
			}
		}
		a.Observe(response, err)
		return response, err
	}
	body := io.MultiReader(
		strings.NewReader("data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"),
		strings.NewReader("data: {\"type\":\"response.output_text.delta\",\"delta\":\"again\"}\n\n"),
		strings.NewReader("data: {\"type\":\"response.completed\"}\n\n"),
	)
	ch := providerUtils.StreamPassthroughHTTP(ctx, runner, nil, io.NopCloser(body), providerUtils.PassthroughStreamParams{
		StatusCode: 200, StartTime: time.Now(), HasOutput: openai.HasOpenAIPassthroughOutput,
		ParseError: openai.ParseOpenAIPassthroughError, EndsStream: openai.EndsOpenAIPassthroughStream,
	})
	for range ch {
	}
	a.End()
	if outputs != 2 {
		t.Fatalf("useful chunks=%d, want both provider outputs", outputs)
	}
	if status := c.Status()[0]; status.LatencySamples != 1 || status.LatencyMS != 1000 || status.Samples != 1 || status.ErrorRate != 0 {
		t.Fatalf("later output changed first-output latency or completed samples: %+v", status)
	}
}
