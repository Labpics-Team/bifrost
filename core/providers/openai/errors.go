package openai

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/tidwall/gjson"
	"github.com/valyala/fasthttp"
)

// ErrorConverter is a function that converts provider-specific error responses to BifrostError.
type ErrorConverter func(resp *fasthttp.Response) *schemas.BifrostError

// A damaged result must not turn a provider acknowledgement into an
// apparently empty stream, eligible for another POST on a different route.
func unreadableResponsesResult(data []byte) *schemas.BifrostError {
	result := gjson.ParseBytes(data)
	for _, payload := range []gjson.Result{result.Get("response"), result.Get("result"), result} {
		if id := payload.Get("id"); id.Exists() || payload.Get("output").Exists() || payload.Get("output_text").Exists() || payload.Get("item").Exists() || payload.Get("delta").Exists() {
			return providerUtils.UnreadableGenerationResult(id.Str)
		}
	}
	return nil
}

// Partial output must not be replayed. A terminal job without output
// already stops this request; let affinity select a new key next turn.
func interruptedHTTPResponse(ctx *schemas.BifrostContext, failure *schemas.BifrostError) *schemas.BifrostResponsesResponse {
	result := interruptedResponsesResult(failure)
	if result.HasCommittedOutput() {
		failure.ExtraFields.RawResponse = nil
		ctx.SetValue(providerUtils.PartialGenerationError, failure)
	}
	return result
}

// A failed HTTP request can still return a completed call or a running
// background job. Deliver it through the same terminal path as an in-band
// failure, including post-hooks. Never turn a malformed receipt into success.
func interruptedResponsesResult(failure *schemas.BifrostError) *schemas.BifrostResponsesResponse {
	body := providerUtils.InterruptedGeneration(failure)
	if body == nil {
		return nil
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil
	}
	r := &schemas.BifrostResponsesResponse{}
	if json.Unmarshal(raw, r) != nil {
		return nil
	}
	if !providerUtils.IsTerminalResponsesJob(body) {
		if !r.HasCommittedOutput() {
			return nil
		}
		r.Status = schemas.Ptr(schemas.ResponsesResponseStatusFailed)
	}
	r.ExtraFields = schemas.BifrostResponseExtraFields{}
	if r.Error == nil {
		r.Error = &schemas.ResponsesResponseError{}
	}
	if failure.Error != nil {
		if r.Error.Message == "" {
			r.Error.Message = failure.Error.Message
		}
		if r.Error.Code == "" && failure.Error.Code != nil {
			r.Error.Code = *failure.Error.Code
		}
		if r.Error.Type == "" && failure.Error.Type != nil {
			r.Error.Type = *failure.Error.Type
		}
	}
	return r
}

// BufferedResponseFailure records a failed whole reply with no returned
// work. It ends the current stream without pinning the next turn.
const BufferedResponseFailure schemas.BifrostContextKey = "bifrost-buffered-response-failure"

func bufferedResponseEvents(ctx *schemas.BifrostContext, r *schemas.BifrostResponsesResponse) []schemas.BifrostResponsesStreamResponse {
	// The provider has already answered. Projecting it through post-hooks
	// must not turn a first-token timeout into another provider call.
	providerUtils.AttemptAbortFromContext(ctx).Disarm()
	if failure := ResponsesFailure(r); failure != nil {
		if r.HasCommittedOutput() {
			ctx.SetValue(providerUtils.PartialGenerationError, failure)
		} else {
			ctx.SetValue(BufferedResponseFailure, failure)
		}
	}
	return providerUtils.ResponsesEvents(r)
}

// ResponsesFailure normalizes an unsuccessful Responses object for observers.
// A reply with an ID may already represent work. Reporting the failure must
// not cause the request to be sent again.
func ResponsesFailure(reply *schemas.BifrostResponsesResponse) *schemas.BifrostError {
	if reply == nil {
		return nil
	}
	if reply.Error == nil && (reply.Status == nil ||
		*reply.Status != schemas.ResponsesResponseStatusFailed && *reply.Status != schemas.ResponsesResponseStatusCancelled) {
		return nil
	}
	return responsesStreamError(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeFailed, Response: reply}, 0)
}

// ResponsesStreamFailure reports the terminal error even when the response
// also carries work that must be delivered to the caller.
func ResponsesStreamFailure(event *schemas.BifrostResponsesStreamResponse) *schemas.BifrostError {
	switch event.Type {
	case schemas.ResponsesStreamResponseTypeFailed, schemas.ResponsesStreamResponseTypeError:
		return responsesStreamError(event, 0)
	default:
		return ResponsesFailure(event.Response)
	}
}

// IsResponsesRefusal recognizes a protocol rejection before any output.
// A receipt can accompany the error on the event itself, even under a
// field the typed decoder doesn't know. Inspect only the two error events.
func IsResponsesRefusal(event *schemas.BifrostResponsesStreamResponse, data []byte) bool {
	refused, _ := responsesRefusal(event, data, false)
	return refused
}

// responsesRefusal recognizes the scalar hints carried by a relay's HTTP SSE
// 429 envelope. Native WebSockets keep their own refusal boundary.
func responsesRefusal(event *schemas.BifrostResponsesStreamResponse, data []byte, relayRateLimit bool) (bool, int64) {
	if (event.Type != schemas.ResponsesStreamResponseTypeFailed && event.Type != schemas.ResponsesStreamResponseTypeError) || event.Response.HasCommittedOutput() {
		return false, 0
	}
	frame := gjson.ParseBytes(data)
	bare := frame.IsObject()
	var retryAfterMS int64
	frame.ForEach(func(name, value gjson.Result) bool {
		switch name.Str {
		case "type", "error", "response", "code", "message", "param", "status", "status_code", "headers", "metadata", "sequence_number", "event_id", "request_id":
		case "usage":
			var usage schemas.ResponsesResponseUsage
			bare = json.Unmarshal([]byte(value.Raw), &usage) == nil && !(&schemas.BifrostResponsesResponse{Usage: &usage}).HasCommittedOutput()
		default:
			bare = value.Type == gjson.Null || value.IsArray() && value.Get("#").Int() == 0
			if !bare && relayRateLimit {
				switch name.Str {
				case "error_type":
					bare = value.Type == gjson.String && value.Str != ""
				case "retry_after_seconds":
					seconds, err := strconv.ParseInt(value.Raw, 10, 64)
					bare = value.Type == gjson.Number && err == nil && seconds >= 0 && seconds <= 3600
					if bare {
						retryAfterMS = seconds * 1000
					}
				}
			}
		}
		return bare
	})
	return bare, retryAfterMS
}

// Keep only extensions. Reapplying the original frame after post-hooks
// would resurrect fields a plugin edited or removed. On protocol errors
// output may hold a receipt instead of the usual shell output structure.
var responsesErrorKnownFields = func() map[string]bool {
	fields := map[string]bool{"headers": true, "metadata": true, "request": true, "response_headers": true}
	addJSONFieldNames(reflect.TypeOf(schemas.BifrostResponsesStreamResponse{}), fields)
	delete(fields, "output")
	return fields
}()

func responsesStreamOutcome(event *schemas.BifrostResponsesStreamResponse, data []byte) (terminal bool, err *schemas.BifrostError) {
	switch event.Type {
	case schemas.ResponsesStreamResponseTypeFailed, schemas.ResponsesStreamResponseTypeError:
		status := responsesRefusalStatus(data)
		relayRateLimit := event.Type == schemas.ResponsesStreamResponseTypeError && status == fasthttp.StatusTooManyRequests
		if bare, retryAfterMS := responsesRefusal(event, data, relayRateLimit); bare {
			failure := responsesStreamError(event, status)
			if failure.EffectiveHTTPStatus() == fasthttp.StatusTooManyRequests {
				failure.ExtraFields.RetryAfter = retryAfterMS
			}
			return true, failure
		}
		var payload map[string]json.RawMessage
		if json.Unmarshal(data, &payload) == nil {
			for key := range payload {
				if responsesErrorKnownFields[strings.ToLower(key)] {
					delete(payload, key)
				}
			}
			if payload["output"] != nil {
				event.Output = nil
			}
			if len(payload) != 0 {
				event.ErrorPayload = payload
			}
		}
		return true, nil
	case schemas.ResponsesStreamResponseTypeCompleted, schemas.ResponsesStreamResponseTypeIncomplete:
		return true, nil
	default:
		return false, nil
	}
}

// Compatible relays can carry an HTTP status in a bare terminal SSE
// refusal after the HTTP 200 has already been sent. This is optional.
func responsesRefusalStatus(data []byte) int {
	for _, field := range [...]string{"status", "status_code"} {
		value := gjson.GetBytes(data, field)
		if value.Type == gjson.Number {
			if status, err := strconv.Atoi(value.Raw); err == nil && status >= 400 && status < 600 {
				return status
			}
		}
	}
	return 0
}

// responsesStreamError converts either Responses API error event shape into
// Bifrost's provider-error envelope. Responses-compatible services can report
// an error after the HTTP headers have been committed, so the transport status
// remains 200 and the semantic failure must be carried by the SSE event.
//
// The wire protocol has two shapes in use:
//   - {"type":"error","error":{"type":...,"code":...,"message":...}}
//   - {"type":"response.failed","response":{"error":{"code":...,"message":...}}}
//
// Keep the normalization here so Azure, OpenAI, and other compatible providers
// share one behavior instead of growing provider-specific stream parsers.
func responsesStreamError(response *schemas.BifrostResponsesStreamResponse, explicitStatus int) *schemas.BifrostError {
	eventType := string(response.Type)
	bifrostErr := &schemas.BifrostError{
		Type:           schemas.Ptr(eventType),
		IsBifrostError: false,
		Error:          &schemas.ErrorField{},
	}

	// Preserve the legacy top-level fields first. The nested error object is
	// preferred only when the legacy field was absent, which keeps this helper
	// compatible with providers that emit both forms.
	if response.Message != nil {
		bifrostErr.Error.Message = *response.Message
	}
	if response.Param != nil {
		bifrostErr.Error.Param = *response.Param
	}
	if response.Code != nil {
		bifrostErr.Error.Code = response.Code
	}

	if response.Error != nil {
		if response.Error.Type != "" {
			bifrostErr.Error.Type = schemas.Ptr(response.Error.Type)
		}
		if response.Error.Message != "" && bifrostErr.Error.Message == "" {
			bifrostErr.Error.Message = response.Error.Message
		}
		if response.Error.Code != "" && (bifrostErr.Error.Code == nil || *bifrostErr.Error.Code == "") {
			bifrostErr.Error.Code = schemas.Ptr(response.Error.Code)
		}
	}

	if response.Response != nil && response.Response.Error != nil {
		if response.Response.Error.Type != "" && bifrostErr.Error.Type == nil {
			bifrostErr.Error.Type = schemas.Ptr(response.Response.Error.Type)
		}
		if response.Response.Error.Message != "" && bifrostErr.Error.Message == "" {
			bifrostErr.Error.Message = response.Response.Error.Message
		}
		if response.Response.Error.Code != "" && (bifrostErr.Error.Code == nil || *bifrostErr.Error.Code == "") {
			bifrostErr.Error.Code = schemas.Ptr(response.Response.Error.Code)
		}
	}

	// A filtered prompt says nothing about the health of the serving key.
	if reply := response.Response; reply != nil && reply.StopReason != nil && *reply.StopReason == schemas.ResponsesResponseIncompleteReasonContentFilter {
		bifrostErr.StatusCode = schemas.Ptr(fasthttp.StatusBadRequest)
	} else {
		bifrostErr.StatusCode = schemas.Ptr(streamErrorStatus(bifrostErr.Error, explicitStatus))
	}

	if bifrostErr.Error.Message == "" {
		details := eventType
		if bifrostErr.Error.Type != nil && *bifrostErr.Error.Type != "" && *bifrostErr.Error.Type != eventType {
			details += ", type=" + *bifrostErr.Error.Type
		}
		if bifrostErr.Error.Code != nil && *bifrostErr.Error.Code != "" {
			details += ", code=" + *bifrostErr.Error.Code
		}
		bifrostErr.Error.Message = fmt.Sprintf("provider stream error (%s)", details)
	}

	return bifrostErr
}

// applyStreamErrorStatus stamps the status an SSE error event implies, when the event
// carried none. The event rides a committed HTTP 200 and OpenAI's error body has no
// status_code field, so without this the error resolves to a caller 400 and
// ClassifyFailure has nothing to act on — no retry, no rotation.
func applyStreamErrorStatus(bifrostErr *schemas.BifrostError) {
	if bifrostErr == nil || bifrostErr.StatusCode != nil {
		return
	}
	bifrostErr.StatusCode = schemas.Ptr(streamErrorStatus(bifrostErr.Error, 0))
}

// streamErrorStatus preserves known provider semantics. A compatible relay's
// optional status can disambiguate a generic error, but cannot turn a known
// non-retryable refusal into a rate limit or an exhausted quota into a 5xx.
func streamErrorStatus(field *schemas.ErrorField, explicitStatus int) int {
	var code, errType string
	if field != nil {
		if field.Code != nil {
			code = *field.Code
		}
		if field.Type != nil {
			errType = *field.Type
		}
	}
	switch {
	case matchesStreamErrorSignal(code, errType, "rate_limit_exceeded", "rate_limit_error", "too_many_requests", "insufficient_quota"):
		return fasthttp.StatusTooManyRequests
	case matchesStreamErrorSignal(code, errType, "context_length_exceeded", "invalid_prompt", "invalid_request_error", "invalid_encrypted_content", "previous_response_not_found", "conversation_not_found"):
		return fasthttp.StatusBadRequest
	}
	if explicitStatus != 0 {
		return explicitStatus
	}
	// Unknown: the upstream failed and gave nothing to go on, which is what Bifrost
	// already reports as 502. Keeps first-chunk failures retryable as transient.
	return fasthttp.StatusBadGateway
}

// matchesStreamErrorSignal reports whether the event's code or type is one of want.
// Providers disagree on which of the two carries the fact, so both are checked.
func matchesStreamErrorSignal(code, errType string, want ...string) bool {
	for _, w := range want {
		if code == w || errType == w {
			return true
		}
	}
	return false
}

// ParseOpenAIError parses OpenAI error responses.
func ParseOpenAIError(resp *fasthttp.Response) *schemas.BifrostError {
	var errorResp schemas.BifrostError

	bifrostErr := providerUtils.HandleProviderAPIError(resp, &errorResp)

	if errorResp.EventID != nil {
		bifrostErr.EventID = errorResp.EventID
	}

	if errorResp.Error != nil {
		if bifrostErr.Error == nil {
			bifrostErr.Error = &schemas.ErrorField{}
		}
		bifrostErr.Error.Type = errorResp.Error.Type
		bifrostErr.Error.Code = errorResp.Error.Code
		if errorResp.Error.Message != "" {
			bifrostErr.Error.Message = errorResp.Error.Message
		}
		bifrostErr.Error.Param = errorResp.Error.Param
		if errorResp.Error.EventID != nil {
			bifrostErr.Error.EventID = errorResp.Error.EventID
		}
	}

	if bifrostErr.Error == nil {
		bifrostErr.Error = &schemas.ErrorField{}
	}
	if strings.TrimSpace(bifrostErr.Error.Message) == "" {
		if bifrostErr.StatusCode != nil {
			bifrostErr.Error.Message = fmt.Sprintf("provider API error (status %d)", *bifrostErr.StatusCode)
		} else {
			bifrostErr.Error.Message = "provider API error"
		}
	}

	// Set ExtraFields unconditionally so provider/model/request metadata is always attached

	return bifrostErr
}
