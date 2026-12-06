package utils

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

// PassthroughStreamParams configures StreamPassthrough. HasOutput and ParseError
// observe the existing bounded JSON/SSE frames without changing their wire bytes.
// Explicit non-JSON/SSE media types are opaque unless SkipFraming already
// declares a raw callback. HasOutput stops at the first positive result within
// each read. With SkipFraming it
// receives raw chunks, so callers may set it only when those bytes are themselves
// output, such as binary audio. Nil leaves unknown wire formats unmeasured.
type PassthroughStreamParams struct {
	StatusCode int
	Headers    map[string]string
	Path       string
	// RawRequest is attached to the final chunk only (the streaming accumulator reads it there).
	RawRequest []byte
	// CancellationBody is forwarded to cancellation/timeout handlers.
	CancellationBody []byte
	StartTime        time.Time
	// UseTerminalDetector finalizes the stream early when a terminal marker (finishReason)
	// appears in a framed event — for providers (Gemini/Vertex) that emit it before the HTTP
	// body closes.
	UseTerminalDetector bool
	// EndsStream finalizes the stream early on a provider-specific end event, for clients that
	// hang up on that event before the upstream body closes (Codex on response.completed).
	EndsStream func(event []byte) bool
	// SkipFraming forwards the bytes without scanning them for SSE frames, for binary or otherwise
	// unframed streams (an AWS event stream) where there is no usage to observe and a "\n\n" byte
	// pair means nothing.
	SkipFraming bool
	// SkipOutcomeObservation disables HasOutput and ParseError for attempts with
	// no consumer. Format recognition, usage and stream termination stay intact.
	// The default keeps explicitly supplied callbacks active for direct callers.
	SkipOutcomeObservation bool
	Logger                 schemas.Logger
	// HasUsage is an optional cheap gjson presence check: it returns true only when an event
	// carries a usage field worth parsing. When set, Observe is skipped (no full unmarshal) for
	// events that fail it — the common case on long streams (content deltas, pings). When nil,
	// every event is passed to Observe.
	HasUsage   func(event []byte) bool
	HasOutput  func(event []byte) bool                  // Useful output in this payload.
	ParseError func(event []byte) *schemas.BifrostError // Native failure metadata; never a replacement wire error.
	// Observe is called once per complete SSE data event (JSON payload) as it streams, and
	// returns the running usage (nil when the event adds nothing). The last non-nil value is
	// attached to the final chunk. Implementations populate usage directly from the event —
	// no full response body is retained.
	Observe func(event []byte) *schemas.BifrostPassthroughUsage
	// Finalize, when set, completes the final response of a successful stream once it ends: it may
	// name the model the stream reported running, or move the observed usage onto a provider job.
	Finalize func(resp *schemas.BifrostPassthroughResponse)
}

// StreamPassthrough runs the shared passthrough streaming loop. It forwards each raw upstream
// chunk to the client unchanged (byte-exact, unbounded — forwarding never depends on usage
// parsing), and observes complete SSE events in a bounded buffer before sending each chunk.
// The same frame supplies usage and first-output telemetry; no second accumulator is needed.
// On a terminal marker or EOF it emits the final
// chunk carrying RawRequest + the observed usage. No full response body is accumulated.
//
// This owns the idle-timeout wrapper, cancellation hookup, response release, and goroutine.
func StreamPassthrough(
	ctx *schemas.BifrostContext,
	postHookRunner schemas.PostHookRunner,
	postHookSpanFinalizer func(context.Context),
	resp *fasthttp.Response,
	rawBodyStream io.Reader,
	params PassthroughStreamParams,
) chan *schemas.BifrostStreamChunk {
	return streamPassthrough(ctx, postHookRunner, postHookSpanFinalizer, func() { ReleaseStreamingResponse(ctx, resp) }, rawBodyStream, params)
}

// StreamPassthroughHTTP is StreamPassthrough for providers built on net/http (Bedrock): the response
// body is closed instead of a fasthttp response being released, and everything else - idle timeout,
// cancellation, byte-exact forwarding, post hooks - is the same loop.
func StreamPassthroughHTTP(
	ctx *schemas.BifrostContext,
	postHookRunner schemas.PostHookRunner,
	postHookSpanFinalizer func(context.Context),
	body io.ReadCloser,
	params PassthroughStreamParams,
) chan *schemas.BifrostStreamChunk {
	return streamPassthrough(ctx, postHookRunner, postHookSpanFinalizer, func() { _ = body.Close() }, body, params)
}

// streamPassthrough is the loop behind StreamPassthrough and StreamPassthroughHTTP; release frees the upstream body.
func streamPassthrough(
	ctx *schemas.BifrostContext,
	postHookRunner schemas.PostHookRunner,
	postHookSpanFinalizer func(context.Context),
	release func(),
	rawBodyStream io.Reader,
	params PassthroughStreamParams,
) chan *schemas.BifrostStreamChunk {
	// Structured callbacks cannot interpret an opaque response. In particular,
	// byte pairs inside audio or file content must not terminate the stream.
	if !params.SkipFraming && !passthroughJSONStream(params.Headers) {
		params.SkipFraming = true
		params.HasOutput, params.ParseError = nil, nil
	}
	outputTracked := params.HasOutput != nil
	if params.SkipOutcomeObservation {
		params.HasOutput, params.ParseError = nil, nil
	}
	// Wrap reader with idle timeout to detect stalled streams.
	bodyStream, stopIdleTimeout := NewIdleTimeoutReader(rawBodyStream, rawBodyStream, GetStreamIdleTimeout(ctx), ctx)
	// Cancellation must close the raw stream to unblock reads.
	stopCancellation := SetupStreamCancellation(ctx, rawBodyStream, params.Logger)

	extraFields := schemas.BifrostResponseExtraFields{
		ProviderResponseHeaders: params.Headers,
		PassthroughPath:         params.Path,
	}

	ch := make(chan *schemas.BifrostStreamChunk, schemas.DefaultStreamBufferSize)
	go func() {
		defer EnsureStreamFinalizerCalled(ctx, postHookSpanFinalizer)
		defer func() {
			if ctx.Err() == context.Canceled {
				HandleStreamCancellation(ctx, postHookRunner, ch, params.Logger, postHookSpanFinalizer, params.CancellationBody)
			} else if ctx.Err() == context.DeadlineExceeded {
				HandleStreamTimeout(ctx, postHookRunner, ch, params.Logger, postHookSpanFinalizer, params.CancellationBody)
			}
			CloseStream(ctx, ch)
		}()
		defer RecoverStreamPanic(ctx, postHookRunner, ch, params.Logger, postHookSpanFinalizer)
		defer release()
		defer stopIdleTimeout()
		defer stopCancellation()

		var pending bytes.Buffer
		var usage *schemas.BifrostPassthroughUsage
		var providerError *schemas.BifrostError
		chunkHasOutput := false
		// Each forwarded chunk is stamped like a typed stream chunk: accumulators fed by several
		// plugins de-duplicate on ChunkIndex, and telemetry reads per-chunk latency.
		chunkIndex := 0
		lastChunkTime := params.StartTime

		success := params.StatusCode >= 200 && params.StatusCode < 300

		observeOutput := func(payload []byte) {
			if success && providerError == nil && !chunkHasOutput && params.HasOutput != nil && params.HasOutput(payload) {
				chunkHasOutput = true
			}
		}

		observe := func(payload []byte) (terminal bool) {
			payload = bytes.TrimSpace(payload)
			// Only JSON data (or [DONE]) enters provider observers. SSE comments,
			// ids and event names can contain arbitrary text, including JSON.
			if len(payload) == 0 || payload[0] != '{' && payload[0] != '[' {
				return false
			}
			if providerError == nil && params.ParseError != nil {
				providerError = params.ParseError(payload)
			}
			observeOutput(payload)
			// Cheap gjson gate: only fully parse events that actually carry usage.
			if success && params.Observe != nil && (params.HasUsage == nil || params.HasUsage(payload)) {
				if u := params.Observe(payload); u != nil {
					usage = u
				}
			}
			if params.EndsStream != nil && params.EndsStream(payload) {
				// Upstream may keep the body open after the end event; release must abandon it, not drain it.
				ctx.SetValue(schemas.BifrostContextKeyStreamParkedAfterFinish, true)
				return true
			}
			return params.UseTerminalDetector && isTerminalSSEPayload(payload)
		}

		// observeUndelimited handles streams that carry no SSE framing. Vertex
		// :streamGenerateContent?alt=json sends the whole response as a single JSON array, so no
		// "\n\n" delimiter ever arrives and drainFrames' loop never fires. Once the buffer holds a
		// complete JSON value, each array element is observed like an SSE event.
		observeUndelimited := func(payload []byte) bool {
			p := bytes.TrimSpace(payload)
			if len(p) == 0 {
				return false
			}
			// Cheap gate before the full parse: a complete JSON value ends in ] or }.
			if last := p[len(p)-1]; last != ']' && last != '}' {
				return false
			}
			if p[0] == '[' {
				var elems []json.RawMessage
				if sonic.Unmarshal(p, &elems) != nil {
					return false
				}
				terminal := false
				for _, elem := range elems {
					if observe(elem) {
						terminal = true
					}
				}
				return terminal
			}
			var obj map[string]any
			if sonic.Unmarshal(p, &obj) != nil {
				return false
			}
			return observe(p)
		}

		// drainFrames extracts every complete SSE event currently buffered and observes each.
		// Returns true when a terminal event is seen.
		drainFrames := func() bool {
			for {
				data := pending.Bytes()
				idx, delimLen := findFirstSSEFrameDelimiter(data)
				if idx < 0 {
					break
				}
				frame := append([]byte(nil), data[:idx]...)
				pending.Next(idx + delimLen)
				if observe(extractSSEDataPayload(frame)) {
					return true
				}
			}
			if params.UseTerminalDetector && observeUndelimited(pending.Bytes()) {
				return true
			}
			// Bound the buffer. A single SSE event can be large — e.g. an
			// image_generation.completed event carries the full base64 image with `usage` at
			// its tail, so the whole event must be buffered to read usage. Match the native SSE
			// scanner's per-line ceiling (sseMaxBufSize). Only when an undelimited event exceeds
			// that do we drop to the last frame boundary (or reset) to stay bounded.
			if pending.Len() > sseMaxBufSize {
				drain := pending.Bytes()
				if idx, delimLen := findLastSSEFrameDelimiter(drain); idx >= 0 {
					pending.Next(idx + delimLen)
				} else {
					pending.Reset()
				}
			}
			return false
		}

		finalize := func() {
			ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
			extraFields.ChunkIndex = chunkIndex
			extraFields.Latency = time.Since(params.StartTime).Milliseconds()
			extraFields.RawRequest = params.RawRequest
			final := &schemas.BifrostPassthroughResponse{
				StatusCode:       params.StatusCode,
				Headers:          params.Headers,
				ExtraFields:      extraFields,
				PassthroughUsage: usage,
				ProviderError:    providerError,
				OutputTracked:    outputTracked,
			}
			if params.Finalize != nil && success {
				params.Finalize(final)
			}
			ProcessAndSendResponse(ctx, postHookRunner, &schemas.BifrostResponse{PassthroughResponse: final}, ch, postHookSpanFinalizer)
		}

		buf := make([]byte, 4096)
		for {
			n, readErr := bodyStream.Read(buf)
			if n > 0 {
				chunk := make([]byte, n)
				copy(chunk, buf[:n])
				extraFields.ChunkIndex = chunkIndex
				extraFields.Latency = time.Since(lastChunkTime).Milliseconds()
				lastChunkTime = time.Now()
				chunkIndex++
				chunkHasOutput = false
				terminal := false
				if params.SkipFraming {
					observeOutput(chunk)
				} else {
					pending.Write(chunk)
					terminal = drainFrames()
				}
				// Observe complete events before post hooks so useful output is reported
				// on this chunk, even when an event spans several upstream reads.
				// Forward the raw chunk to the client unchanged.
				ProcessAndSendResponse(ctx, postHookRunner, &schemas.BifrostResponse{
					PassthroughResponse: &schemas.BifrostPassthroughResponse{
						StatusCode:    params.StatusCode,
						Headers:       params.Headers,
						Body:          chunk,
						ExtraFields:   extraFields,
						HasOutput:     chunkHasOutput,
						OutputTracked: outputTracked,
						ProviderError: providerError,
					},
				}, ch, postHookSpanFinalizer)

				if terminal {
					finalize()
					return
				}
			}
			if readErr == io.EOF {
				// Flush a trailing event not terminated by a delimiter.
				if pending.Len() > 0 {
					observe(extractSSEDataPayload(pending.Bytes()))
				}
				finalize()
				return
			}
			if readErr != nil {
				if ctx.Err() != nil {
					return // let defer handle cancel/timeout
				}
				ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
				extraFields.Latency = time.Since(params.StartTime).Milliseconds()
				ProcessAndSendError(ctx, postHookRunner, readErr, ch, params.Logger, postHookSpanFinalizer)
				return
			}
		}
	}()

	return ch
}

// passthroughJSONStream uses the response's declared media type, not its URL.
// Missing Content-Type keeps compatibility with headerless JSON/SSE endpoints.
func passthroughJSONStream(headers map[string]string) bool {
	contentType, ok := headers["Content-Type"]
	if !ok {
		for name, value := range headers {
			if strings.EqualFold(name, "Content-Type") {
				contentType = value
				break
			}
		}
	}
	if contentType == "" || contentType == "text/event-stream" || contentType == "application/json" {
		return true
	}
	mediaType, _, _ := strings.Cut(contentType, ";")
	mediaType = strings.TrimSpace(mediaType)
	return mediaType == "" || strings.EqualFold(mediaType, "text/event-stream") ||
		strings.EqualFold(mediaType, "application/json") ||
		len(mediaType) > 5 && strings.EqualFold(mediaType[len(mediaType)-5:], "+json")
}

// isTerminalSSEPayload reports whether a framed SSE data payload signals stream completion
// via [DONE] or a finishReason/usage terminal marker. Passthrough forwards raw bytes and never
// runs the native SSE readers, so [DONE] must be recognized here.
func isTerminalSSEPayload(payload []byte) bool {
	p := bytes.TrimSpace(payload)
	if len(p) == 0 {
		return false
	}
	if bytes.Equal(p, sseDoneMarker) {
		return true
	}
	return hasFinishReasonMarker(p)
}
