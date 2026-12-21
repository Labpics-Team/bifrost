package openai

import (
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

func TestResponsesStreamError_NormalizesAzureShapeAndEmptyDetails(t *testing.T) {
	cases := []struct {
		wire, wantMessage string
	}{
		{`{"type":"error","error":{"type":"too_many_requests","code":"no_capacity","message":"capacity"}}`, "capacity"},
		{`{"type":"response.failed","response":{"error":{"code":"context_length_exceeded","message":"input is too large"}}}`, "input is too large"},
		{`{"type":"error","error":{}}`, "provider stream error (error)"},
	}
	for _, tc := range cases {
		var response schemas.BifrostResponsesStreamResponse
		if err := schemas.Unmarshal([]byte(tc.wire), &response); err != nil {
			t.Fatalf("unmarshal stream error: %v", err)
		}
		got := responsesStreamError(&response, 0)
		if got == nil || got.Error == nil || got.Error.Message != tc.wantMessage {
			t.Fatalf("normalized error = %v, want message %q", got, tc.wantMessage)
		}
	}
}

func TestParseOpenAIError_FallbackMessageWhenProviderBodyIsNonOpenAIShape(t *testing.T) {
	var resp fasthttp.Response
	resp.SetStatusCode(fasthttp.StatusUnprocessableEntity)
	resp.SetBodyString(`{"detail":[{"loc":["body","messages",0,"role"],"msg":"value is not a valid enumeration member"}]}`)

	errResp := ParseOpenAIError(&resp)
	if errResp == nil || errResp.Error == nil {
		t.Fatal("expected non-nil error response")
	}
	if errResp.Error.Message == "" {
		t.Fatal("expected non-empty error message")
	}
	if errResp.Error.Message != "provider API error (status 422)" {
		t.Fatalf("expected fallback message, got %q", errResp.Error.Message)
	}
}

func TestParseOpenAIError_PreservesProviderMessageWhenPresent(t *testing.T) {
	var resp fasthttp.Response
	resp.SetStatusCode(fasthttp.StatusUnprocessableEntity)
	resp.SetBodyString(`{"error":{"message":"unsupported role: developer","type":"invalid_request_error","param":"messages.0.role","code":"invalid_value"}}`)

	errResp := ParseOpenAIError(&resp)
	if errResp == nil || errResp.Error == nil {
		t.Fatal("expected non-nil error response")
	}
	if errResp.Error.Message != "unsupported role: developer" {
		t.Fatalf("expected provider message, got %q", errResp.Error.Message)
	}
}

func TestParseOpenAIError_PreservesFastAPIStringDetail(t *testing.T) {
	var resp fasthttp.Response
	resp.SetStatusCode(fasthttp.StatusBadRequest)
	const wantDetail = `Error: 400 - Bad Request - {"object":"error","message":"context length exceeded"}`
	resp.SetBodyString(`{"detail":"Error: 400 - Bad Request - {\"object\":\"error\",\"message\":\"context length exceeded\"}"}`)

	errResp := ParseOpenAIError(&resp)
	if errResp == nil || errResp.Error == nil {
		t.Fatal("expected non-nil error response")
	}
	if errResp.Error.Message != wantDetail {
		t.Fatalf("expected detail message %q, got %q", wantDetail, errResp.Error.Message)
	}
}

func TestParseOpenAIError_FallbackMessageWhenBodyIsEmpty(t *testing.T) {
	var resp fasthttp.Response
	resp.SetStatusCode(fasthttp.StatusBadRequest)
	resp.SetBody(nil)

	errResp := ParseOpenAIError(&resp)
	if errResp == nil || errResp.Error == nil {
		t.Fatal("expected non-nil error response")
	}
	// HandleProviderAPIError returns ErrProviderResponseEmpty with HTTP status for empty bodies.
	expectedMsg := schemas.ErrProviderResponseEmpty + " (HTTP 400)"
	if errResp.Error.Message != expectedMsg {
		t.Fatalf("expected %q, got %q", expectedMsg, errResp.Error.Message)
	}
}

func TestParseOpenAIError_WhitespaceProviderMessageFallsBack(t *testing.T) {
	var resp fasthttp.Response
	resp.SetStatusCode(fasthttp.StatusBadRequest)
	resp.SetBodyString(`{"error":{"message":"   ","type":"invalid_request_error"}}`)

	errResp := ParseOpenAIError(&resp)
	if errResp == nil || errResp.Error == nil {
		t.Fatal("expected non-nil error response")
	}
	if errResp.Error.Message != "provider API error (status 400)" {
		t.Fatalf("expected fallback message, got %q", errResp.Error.Message)
	}
}

func TestParseOpenAIError_DefaultStatusCodeFallsBackWithStatusNumber(t *testing.T) {
	var resp fasthttp.Response
	// fasthttp defaults zero-value response status code to 200.
	resp.SetBodyString(`{"error":{"message":""}}`)

	errResp := ParseOpenAIError(&resp)
	if errResp == nil || errResp.Error == nil {
		t.Fatal("expected non-nil error response")
	}
	if errResp.Error.Message != "provider API error (status 200)" {
		t.Fatalf("expected fallback message with default status, got %q", errResp.Error.Message)
	}
}

// An SSE error rides an HTTP 200. Its outcome must come from the
// terminal event, not the HTTP status that opened the stream.
func TestResponsesStreamError_CarriesGatewayStatus(t *testing.T) {
	cases := []struct {
		name, wire string
		want       int
	}{
		{
			"overload with no recognizable signal defaults to 502",
			`{"type":"response.failed","response":{"error":{"code":"server_error","message":"Our servers are currently overloaded. Please try again later."}}}`,
			fasthttp.StatusBadGateway,
		},
		{
			"empty error object still gets a status",
			`{"type":"error","error":{}}`,
			fasthttp.StatusBadGateway,
		},
		{
			// 502 would read as transient and retry the same key instead of rotating.
			"rate limit by type keeps its 429",
			`{"type":"error","error":{"type":"too_many_requests","code":"no_capacity","message":"capacity"}}`,
			fasthttp.StatusTooManyRequests,
		},
		{
			"quota by code keeps its 429",
			`{"type":"error","error":{"code":"insufficient_quota","message":"quota"}}`,
			fasthttp.StatusTooManyRequests,
		},
		{
			"encrypted content code alone is a caller fault",
			`{"type":"response.failed","response":{"error":{"code":"invalid_encrypted_content","message":"Provider returned error"}}}`,
			fasthttp.StatusBadRequest,
		},
		{
			// 502 would retry a request that can never succeed.
			"context length is a caller fault",
			`{"type":"response.failed","response":{"error":{"code":"context_length_exceeded","message":"input is too large"}}}`,
			fasthttp.StatusBadRequest,
		},
		{
			"explicit status disambiguates a generic refusal",
			`{"type":"error","status_code":429,"error":{"code":"stream_error","message":"Try later"}}`,
			fasthttp.StatusTooManyRequests,
		},
		{
			"a relay status cannot override a context length refusal",
			`{"type":"error","status":429,"error":{"code":"context_length_exceeded","message":"input is too large"}}`,
			fasthttp.StatusBadRequest,
		},
		{
			"a relay status cannot turn exhausted quota into a transient retry",
			`{"type":"error","status":503,"error":{"code":"insufficient_quota","message":"quota"}}`,
			fasthttp.StatusTooManyRequests,
		},
		{
			"a string is not an explicit HTTP status",
			`{"type":"error","status_code":"429","error":{"code":"stream_error","message":"Try later"}}`,
			fasthttp.StatusBadGateway,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var response schemas.BifrostResponsesStreamResponse
			if err := schemas.Unmarshal([]byte(tc.wire), &response); err != nil {
				t.Fatalf("unmarshal stream error: %v", err)
			}
			terminal, got := responsesStreamOutcome(&response, []byte(tc.wire))
			if !terminal || got == nil || got.StatusCode == nil {
				t.Fatalf("expected a terminal refusal with status %d, got %v", tc.want, got)
			}
			if *got.StatusCode != tc.want {
				t.Fatalf("StatusCode = %d, want %d", *got.StatusCode, tc.want)
			}
			// The status is what makes this reach 5xx dashboards rather than 400.
			if got.EffectiveHTTPStatus() != tc.want {
				t.Fatalf("EffectiveHTTPStatus() = %d, want %d", got.EffectiveHTTPStatus(), tc.want)
			}
		})
	}
}

// The chat, text, speech, transcription and image streaming paths unmarshal the SSE
// error body straight into a BifrostError. OpenAI's body has no status_code field, so
// every one of them used to resolve to a caller 400 with nothing for ClassifyFailure
// to act on.
func TestApplyStreamErrorStatus(t *testing.T) {
	cases := []struct {
		name, wire string
		want       int
	}{
		{
			"overload gets the gateway default",
			`{"error":{"message":"Our servers are currently overloaded. Please try again later.","type":"server_error"}}`,
			fasthttp.StatusBadGateway,
		},
		{
			"rate limit keeps its 429",
			`{"error":{"message":"Rate limit reached","type":"rate_limit_error","code":"rate_limit_exceeded"}}`,
			fasthttp.StatusTooManyRequests,
		},
		{
			"context length is a caller fault",
			`{"error":{"message":"too long","code":"context_length_exceeded"}}`,
			fasthttp.StatusBadRequest,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var bifrostErr schemas.BifrostError
			if err := schemas.Unmarshal([]byte(tc.wire), &bifrostErr); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if bifrostErr.StatusCode != nil {
				t.Fatalf("precondition: the wire body should carry no status, got %d", *bifrostErr.StatusCode)
			}
			applyStreamErrorStatus(&bifrostErr)
			if bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != tc.want {
				t.Fatalf("StatusCode = %v, want %d", bifrostErr.StatusCode, tc.want)
			}
		})
	}
}

// An upstream status already on the error must not be overwritten.
func TestApplyStreamErrorStatus_PreservesExistingStatus(t *testing.T) {
	bifrostErr := &schemas.BifrostError{StatusCode: schemas.Ptr(429), Error: &schemas.ErrorField{Message: "x"}}
	applyStreamErrorStatus(bifrostErr)
	if *bifrostErr.StatusCode != 429 {
		t.Fatalf("StatusCode = %d, want 429 preserved", *bifrostErr.StatusCode)
	}
}

func TestResponsesSSERefusalKeepsRelayHintsScoped(t *testing.T) {
	const prefix = `{"type":"error","status_code":429,`
	const generic = `"error":{"type":"stream_error","code":"stream_error","message":"Try later"}}`
	const hints = `"error_type":"stream_error","retry_after_seconds":12,`
	for _, tc := range []struct {
		name, frame      string
		wantStatus       int
		wantRetryAfterMS int64
		wantOpaqueField  string
	}{
		{"relay error type alone", prefix + `"error_type":"stream_error",` + generic, 429, 0, ""},
		{"relay backoff with error type", prefix + hints + generic, 429, 12000, ""},
		{"an unknown diagnostic may hold data", prefix + hints + `"diagnostics":{"reference":"keep-me"},` + generic, 0, 0, "diagnostics"},
		{"an object is not a retry hint", prefix + `"retry_after_seconds":{"reference":"keep-me"},` + generic, 0, 0, "retry_after_seconds"},
		{"a typed invalid-input refusal remains 400", prefix + hints + `"error":{"code":"context_length_exceeded","message":"input is too large"}}`, 400, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := []byte(tc.frame)
			var event schemas.BifrostResponsesStreamResponse
			if err := schemas.Unmarshal(frame, &event); err != nil {
				t.Fatal(err)
			}
			if IsResponsesRefusal(&event, frame) {
				t.Fatal("HTTP relay hints must not change native WebSocket refusal recognition")
			}
			terminal, failure := responsesStreamOutcome(&event, frame)
			if !terminal {
				t.Fatal("expected a terminal event")
			}
			if tc.wantOpaqueField != "" {
				if failure != nil || string(event.ErrorPayload[tc.wantOpaqueField]) != `{"reference":"keep-me"}` {
					t.Fatalf("lost an unknown terminal payload: failure=%v payload=%s", failure, event.ErrorPayload[tc.wantOpaqueField])
				}
				return
			}
			if failure == nil || failure.EffectiveHTTPStatus() != tc.wantStatus || failure.ExtraFields.RetryAfter != tc.wantRetryAfterMS {
				t.Fatalf("want status %d and wait hint %dms, got %#v", tc.wantStatus, tc.wantRetryAfterMS, failure)
			}
		})
	}
}
