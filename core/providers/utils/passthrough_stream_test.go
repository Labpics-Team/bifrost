package utils

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

const responsesStreamBody = "event: response.created\ndata: {\"type\":\"response.created\"}\n\n" +
	"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":5,\"output_tokens\":3}}}\n\n"

func endsResponsesStream(event []byte) bool {
	return strings.Contains(string(event), `"type":"response.completed"`)
}

// hangupBody makes a read that the cancellation close interrupts fail the way a live connection
// does. fasthttp's body reports io.EOF there, which the stream loop would take as a clean end.
type hangupBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *hangupBody) CloseWithError(err error) error {
	b.closed.Store(true)
	closeBodyStream(b.Reader, err)
	return nil
}

func (b *hangupBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF && b.closed.Load() {
		err = net.ErrClosed
	}
	return n, err
}

// runParkedPassthroughStream serves responsesStreamBody as a chunked SSE response and then keeps
// the connection open, like an upstream that parks after response.completed. With hangUp set the
// request is cancelled as soon as the client reads response.completed, the way Codex hangs up. It
// returns every post-hook call and whether the stream channel closed within the deadline.
func runParkedPassthroughStream(t *testing.T, endsStream func([]byte) bool, hangUp bool, finalize func(*schemas.BifrostPassthroughResponse)) (finals []*schemas.BifrostPassthroughResponse, errs []*schemas.BifrostError, closed bool) {
	t.Helper()
	// Test cancellation precedes cleanup, so the server can always join its handlers.
	srv := newScriptedServer(t, func(conn net.Conn, br *bufio.Reader) {
		if !readRequest(br) {
			return
		}
		writeAll(t, conn, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
		writeAll(t, conn, fmt.Sprintf("%x\r\n%s\r\n", len(responsesStreamBody), responsesStreamBody))
		<-t.Context().Done()
	})

	goCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := schemas.NewBifrostContext(goCtx, time.Time{})
	req, resp := streamGet(t, BuildStreamingClient(srv.client(5*time.Second)), "POST")
	defer fasthttp.ReleaseRequest(req)

	runner := func(_ *schemas.BifrostContext, r *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
		if err != nil {
			errs = append(errs, err)
		} else if r != nil && r.PassthroughResponse != nil && r.PassthroughResponse.Body == nil {
			finals = append(finals, r.PassthroughResponse)
		}
		return r, err
	}

	ch := StreamPassthrough(ctx, runner, nil, resp, &hangupBody{Reader: resp.BodyStream()}, PassthroughStreamParams{
		StatusCode: 200,
		EndsStream: endsStream,
		Observe: func(event []byte) *schemas.BifrostPassthroughUsage {
			if strings.Contains(string(event), `"usage"`) {
				return &schemas.BifrostPassthroughUsage{}
			}
			return nil
		},
		Finalize: finalize,
	})

	done := make(chan struct{})
	go func() {
		for chunk := range ch {
			if hangUp && chunk.BifrostPassthroughResponse != nil && strings.Contains(string(chunk.BifrostPassthroughResponse.Body), "response.completed") {
				cancel()
			}
		}
		close(done)
	}()
	select {
	case <-done:
		return finals, errs, true
	case <-time.After(2 * time.Second):
		return finals, errs, false
	}
}

func TestStreamPassthrough_EndsStreamAbandonsParkedUpstream(t *testing.T) {
	// No client hangup: release must not drain a body the upstream never closes.
	finals, errs, closed := runParkedPassthroughStream(t, endsResponsesStream, false, nil)
	if !closed {
		t.Fatal("stream channel did not close: release is draining the parked upstream body")
	}
	if len(errs) != 0 {
		t.Fatalf("expected no error, got %q", errs[0].Error.Message)
	}
	if len(finals) != 1 || finals[0].PassthroughUsage == nil {
		t.Fatalf("expected one final chunk with usage from response.completed, got %d", len(finals))
	}
}

func TestStreamPassthrough_EndsStreamFinalizesBeforeClientHangup(t *testing.T) {
	finals, errs, closed := runParkedPassthroughStream(t, endsResponsesStream, true, nil)
	if !closed {
		t.Fatal("stream channel did not close")
	}
	if len(errs) != 0 {
		t.Fatalf("expected no cancellation error, got %q", errs[0].Error.Message)
	}
	if len(finals) != 1 || finals[0].PassthroughUsage == nil {
		t.Fatalf("expected one final chunk with usage from response.completed, got %d", len(finals))
	}
}

// A stream the client cuts off ends on the cancellation path, which never calls Finalize: no final
// response reaches the post hooks, so a provider job the stream reported (an Interactions run) is
// never recorded. The passthrough docs state this limit; this pins it.
func TestStreamPassthrough_ClientHangupSkipsFinalize(t *testing.T) {
	finalized := false
	finals, errs, closed := runParkedPassthroughStream(t, nil, true, func(*schemas.BifrostPassthroughResponse) {
		finalized = true
	})
	if !closed {
		t.Fatal("stream channel did not close")
	}
	if finalized {
		t.Fatal("Finalize ran on a stream the client cut off")
	}
	if len(finals) != 0 {
		t.Fatalf("expected no final response, got %d", len(finals))
	}
	if len(errs) == 0 {
		t.Fatal("expected the cancellation error to reach the post hooks")
	}
}

// Finalize completes the final response once the stream ends: it sees the observed usage and can
// move it onto a provider job and name the model the stream reported, all carried on the final chunk.
func TestStreamPassthrough_FinalizeCompletesFinalResponse(t *testing.T) {
	var seen *schemas.BifrostPassthroughUsage
	finals, errs, closed := runParkedPassthroughStream(t, endsResponsesStream, false, func(resp *schemas.BifrostPassthroughResponse) {
		seen = resp.PassthroughUsage
		resp.ProviderJob = &schemas.BifrostPassthroughJob{ID: "int_1", Usage: resp.PassthroughUsage}
		resp.PassthroughUsage = nil
		resp.ServedModel = "deep-research-preview-04-2026"
	})
	if !closed || len(errs) != 0 {
		t.Fatalf("closed=%v errs=%d", closed, len(errs))
	}
	if seen == nil {
		t.Fatal("Finalize did not receive the observed usage")
	}
	if len(finals) != 1 || finals[0].PassthroughUsage != nil || finals[0].ServedModel != "deep-research-preview-04-2026" {
		t.Fatalf("final chunk = %+v, want no usage and the served model", finals)
	}
	if finals[0].ProviderJob == nil || finals[0].ProviderJob.Usage != seen {
		t.Fatalf("final chunk job = %+v, want the observed usage on the job", finals[0].ProviderJob)
	}
}

// TestStreamPassthrough_StampsChunkIndexes verifies forwarded chunks carry consecutive ChunkIndex values and the final
// chunk the next one, as typed stream chunks do.
func TestStreamPassthrough_StampsChunkIndexes(t *testing.T) {
	ctx := schemas.NewBifrostContext(context.Background(), time.Time{})
	var indexes []int
	runner := func(_ *schemas.BifrostContext, r *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
		if r != nil && r.PassthroughResponse != nil {
			indexes = append(indexes, r.PassthroughResponse.ExtraFields.ChunkIndex)
		}
		return r, err
	}
	body := strings.Repeat("data: {}\n\n", 1000) // 10,000 bytes: three 4 KB reads

	ch := StreamPassthroughHTTP(ctx, runner, nil, io.NopCloser(strings.NewReader(body)), PassthroughStreamParams{StatusCode: 200, StartTime: time.Now()})
	for range ch {
	}

	if want := []int{0, 1, 2, 3}; !slices.Equal(indexes, want) {
		t.Fatalf("chunk indexes = %v, want %v", indexes, want)
	}
}

// Passthrough reads are transport chunks, not SSE events. Every possible cut in
// the useful event must report output on each chunk completing an event, with
// exactly the original wire bytes and no signal on the final bookkeeping chunk.
func TestStreamPassthrough_OutputAcrossReadBoundaries(t *testing.T) {
	preamble := ": keepalive\r\n\r\nevent: response.created\r\ndata: {\"type\":\"response.created\"}\r\n\r\n"
	output := "event: response.output_text.delta\r\ndata: {\"type\":\"response.output_text.delta\",\r\ndata: \"delta\":\"hello\"}\r\n\r\n"
	tail := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"again\"}\n\n" + responsesStreamBody
	for cut := 1; cut < len(output); cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			var observed [][]byte
			responses := collectPassthroughOutput(t, []string{preamble, output[:cut], output[cut:], tail}, PassthroughStreamParams{
				StatusCode: 200,
				StartTime:  time.Now().Add(-time.Minute),
				EndsStream: endsResponsesStream,
				HasOutput: func(event []byte) bool {
					observed = append(observed, append([]byte(nil), event...))
					return GetJSONField(event, "type").Str == "response.output_text.delta" &&
						GetJSONField(event, "delta").Str != ""
				},
			})
			if len(responses) != 5 {
				t.Fatalf("responses=%d, want four raw chunks and a final", len(responses))
			}
			var wire strings.Builder
			for i, response := range responses {
				wire.Write(response.Body)
				if response.HasOutput != (i == 2 || i == 3) {
					t.Fatalf("chunk %d HasOutput=%v, want true on chunks 2 and 3", i, response.HasOutput)
				}
			}
			if wire.String() != preamble+output+tail {
				t.Fatal("passthrough changed the upstream bytes")
			}
			if len(observed) != 3 || GetJSONField(observed[1], "delta").Str != "hello" || GetJSONField(observed[2], "delta").Str != "again" {
				t.Fatalf("output predicate saw %q, want complete metadata and one useful event per output chunk", observed)
			}
			final := responses[len(responses)-1]
			if final.Body != nil || final.ExtraFields.Latency < time.Minute.Milliseconds() {
				t.Fatal("final bookkeeping response lost its total latency")
			}
		})
	}
}

func TestStreamPassthrough_OutputRequiresKnownPayload(t *testing.T) {
	for _, tc := range []struct {
		name, body  string
		status      int
		skipFraming bool
		hasOutput   func([]byte) bool
		want        bool
	}{
		{"metadata", responsesStreamBody, 200, false, passthroughTestOutput, false},
		{"comment containing JSON", ": {\"delta\":\"hello\"}\n\n", 200, false, passthroughTestOutput, false},
		{"ping", ": ping\n\nevent: ping\ndata: {\"type\":\"ping\"}\n\n", 200, false, passthroughTestOutput, false},
		{"unknown wire", "data: {\"delta\":\"hello\"}\n\n", 200, false, nil, false},
		{"failed response", "data: {\"delta\":\"hello\"}\n\n", 400, false, passthroughTestOutput, false},
		{"incomplete frame", "data: {\"delta\":\"hello\"}", 200, false, passthroughTestOutput, false},
		{"empty stream", "", 200, false, passthroughTestOutput, false},
		{"raw unknown", "\x00\x01\x02metadata", 200, true, nil, false},
		{"raw audio", "\x00\x01\x02audio", 200, true, func(p []byte) bool { return len(p) > 0 }, true},
		{"SSE", "data: {\"delta\":\"hello\"}\n\n", 200, false, passthroughTestOutput, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			responses := collectPassthroughOutput(t, []string{tc.body}, PassthroughStreamParams{
				StatusCode: tc.status, StartTime: time.Now(), SkipFraming: tc.skipFraming, HasOutput: tc.hasOutput,
			})
			if len(responses) == 0 || responses[len(responses)-1].Body != nil {
				t.Fatal("missing final bookkeeping response")
			}
			found := false
			var wire strings.Builder
			for _, response := range responses {
				wire.Write(response.Body)
				if got, want := response.OutputTracked, tc.hasOutput != nil; got != want {
					t.Fatalf("output tracking=%v, want %v on raw and final responses", got, want)
				}
				if response.HasOutput {
					if response.Body == nil {
						t.Fatal("output was attached to the final response")
					}
					found = true
				}
			}
			if found != tc.want {
				t.Fatalf("output=%v, want %v", found, tc.want)
			}
			if wire.String() != tc.body {
				t.Fatal("passthrough changed the upstream bytes")
			}
		})
	}
}

func TestStreamPassthrough_OutputUsesExistingUndelimitedFrames(t *testing.T) {
	body := `[{"candidates":[{"content":{"parts":[{"text":"hello"}]},"finishReason":"STOP"}]}]`
	responses := collectPassthroughOutput(t, []string{body[:25], body[25:]}, PassthroughStreamParams{
		StatusCode: 200, StartTime: time.Now(), UseTerminalDetector: true,
		HasOutput: func(event []byte) bool {
			return GetJSONField(event, "candidates.0.content.parts.0.text").Str != ""
		},
	})
	if len(responses) != 3 || responses[0].HasOutput || !responses[1].HasOutput || responses[2].HasOutput {
		t.Fatalf("output was not attached to the completed native JSON frame: %+v", responses)
	}
	if string(responses[0].Body)+string(responses[1].Body) != body {
		t.Fatal("passthrough changed the undelimited response")
	}
}

func passthroughTestOutput(event []byte) bool { return GetJSONField(event, "delta").Str != "" }

func collectPassthroughOutput(t *testing.T, parts []string, params PassthroughStreamParams) []*schemas.BifrostPassthroughResponse {
	t.Helper()
	ctx := schemas.NewBifrostContext(t.Context(), time.Time{})
	var responses []*schemas.BifrostPassthroughResponse
	var errs []*schemas.BifrostError
	runner := func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
		if err != nil {
			errs = append(errs, err)
		}
		if response != nil && response.PassthroughResponse != nil {
			responses = append(responses, response.PassthroughResponse)
		}
		return response, err
	}
	readers := make([]io.Reader, 0, len(parts))
	for _, part := range parts {
		readers = append(readers, strings.NewReader(part))
	}
	ch := StreamPassthroughHTTP(ctx, runner, nil, io.NopCloser(io.MultiReader(readers...)), params)
	for range ch {
	}
	if len(errs) != 0 {
		t.Fatalf("passthrough error: %v", errs[0])
	}
	return responses
}

// BenchmarkStreamPassthroughReadThrough keeps the fixture and byte checks the
// same on the baseline and current producer. Reflection wires the new optional
// observers once, outside timing, so this benchmark also compiles before those
// fields exist. The callbacks use the healthy Responses delta/error fast paths.
func BenchmarkStreamPassthroughReadThrough(b *testing.B) {
	created := "event: response.created\ndata: {\"type\":\"response.created\"}\n\n"
	delta := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"
	completed := "event: response.completed\ndata: {\"type\":\"response.completed\"}\n\n"
	failed := "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"server_error\"}}}\n\n"
	for _, tc := range []struct {
		name, body string
		readSize   int
	}{
		{"coalesced", ": ping\n\n" + created + strings.Repeat(delta, 64) + completed, 4096},
		{"split", ": ping\n\n" + created + strings.Repeat(delta, 16) + completed, 37},
		{"output and error", created + delta + failed, 4096},
	} {
		b.Run(tc.name, func(b *testing.B) {
			body := []byte(tc.body)
			params := PassthroughStreamParams{
				StatusCode: 200,
				EndsStream: func(event []byte) bool {
					kind := GetJSONField(event, "type").Str
					return kind == "response.completed" || kind == "response.failed"
				},
			}
			value := reflect.ValueOf(&params).Elem()
			if field := value.FieldByName("HasOutput"); field.IsValid() {
				field.Set(reflect.ValueOf(func(event []byte) bool {
					return GetJSONField(event, "type").Str == "response.output_text.delta" && GetJSONField(event, "delta").Str != ""
				}))
			}
			if field := value.FieldByName("ParseError"); field.IsValid() {
				field.Set(reflect.ValueOf(func(event []byte) *schemas.BifrostError {
					if GetJSONField(event, "type").Str != "response.failed" {
						return nil
					}
					return &schemas.BifrostError{StatusCode: schemas.Ptr(502), Error: &schemas.ErrorField{Code: schemas.Ptr("server_error")}}
				}))
			}
			runner := func(_ *schemas.BifrostContext, response *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
				return response, err
			}
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
				params.StartTime = time.Now()
				reader := &passthroughBenchmarkReader{body: body, size: tc.readSize}
				ch := StreamPassthroughHTTP(ctx, runner, nil, io.NopCloser(reader), params)
				offset := 0
				for chunk := range ch {
					if chunk.BifrostError != nil {
						b.Fatal("raw passthrough unexpectedly emitted a wire error")
					}
					if response := chunk.BifrostPassthroughResponse; response != nil {
						end := offset + len(response.Body)
						if end > len(body) || !bytes.Equal(response.Body, body[offset:end]) {
							b.Fatal("passthrough changed upstream bytes")
						}
						offset = end
					}
				}
				if offset != len(body) {
					b.Fatal("passthrough dropped upstream bytes")
				}
			}
		})
	}
}

type passthroughBenchmarkReader struct {
	body []byte
	size int
}

func (r *passthroughBenchmarkReader) Read(p []byte) (int, error) {
	if len(r.body) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.body[:min(len(r.body), r.size)])
	r.body = r.body[n:]
	return n, nil
}

func TestStreamPassthrough_ObservationDemand(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("disabled=%v", disabled), func(t *testing.T) {
			parts := []string{
				"data: {\"type\":\"response.created\"}\n\n",
				"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
				"data: {\"type\":\"response.failed\"}\n\n",
			}
			var outputCalls, errorCalls, usageCalls, terminalCalls, finalCalls int
			failure := &schemas.BifrostError{StatusCode: schemas.Ptr(502), Error: &schemas.ErrorField{Message: "synthetic failure"}}
			responses := collectPassthroughOutput(t, parts, PassthroughStreamParams{
				StatusCode: 200, StartTime: time.Now(), SkipOutcomeObservation: disabled,
				HasOutput: func(event []byte) bool {
					outputCalls++
					return GetJSONField(event, "delta").Str != ""
				},
				ParseError: func(event []byte) *schemas.BifrostError {
					errorCalls++
					if GetJSONField(event, "type").Str == "response.failed" {
						return failure
					}
					return nil
				},
				Observe: func([]byte) *schemas.BifrostPassthroughUsage {
					usageCalls++
					return &schemas.BifrostPassthroughUsage{LLMUsage: &schemas.BifrostLLMUsage{PromptTokens: 5}}
				},
				EndsStream: func(event []byte) bool {
					terminalCalls++
					return GetJSONField(event, "type").Str == "response.failed"
				},
				Finalize: func(*schemas.BifrostPassthroughResponse) { finalCalls++ },
			})
			var body strings.Builder
			output, failed := false, false
			for _, response := range responses {
				body.Write(response.Body)
				output = output || response.HasOutput
				failed = failed || response.ProviderError != nil
				if !response.OutputTracked {
					t.Fatal("disabling a consumer lost format recognition")
				}
			}
			if body.String() != strings.Join(parts, "") {
				t.Fatal("observation demand changed forwarded bytes")
			}
			if disabled {
				if outputCalls != 0 || errorCalls != 0 || output || failed {
					t.Fatalf("disabled observers executed: output=%d error=%d useful=%v failed=%v", outputCalls, errorCalls, output, failed)
				}
			} else if outputCalls != 2 || errorCalls != 3 || !output || !failed {
				t.Fatalf("direct callbacks lost observations: output=%d error=%d useful=%v failed=%v", outputCalls, errorCalls, output, failed)
			}
			final := responses[len(responses)-1]
			if usageCalls != 3 || terminalCalls != 3 || finalCalls != 1 || final.HasOutput || final.Body != nil ||
				final.PassthroughUsage == nil || final.PassthroughUsage.LLMUsage.PromptTokens != 5 {
				t.Fatalf("observation demand changed usage or finalization: usage=%d terminal=%d final=%d", usageCalls, terminalCalls, finalCalls)
			}
		})
	}
}

func TestStreamPassthrough_ResponseMediaType(t *testing.T) {
	for _, contentType := range []string{"audio/mpeg", "application/octet-stream", "application/x-model-output", "image/png", "video/mp4"} {
		for _, disabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/disabled=%v", contentType, disabled), func(t *testing.T) {
				parts := []string{"\x00opaque\n\n", "data: {\"delta\":\"hello\",\"error\":true,\"done\":true}\n\n", "\xfftail"}
				outputCalls, errorCalls, usageCalls, terminalCalls := 0, 0, 0, 0
				responses := collectPassthroughOutput(t, parts, PassthroughStreamParams{
					StatusCode: 200, StartTime: time.Now(), Headers: map[string]string{"cOnTeNt-TyPe": contentType + "; parameter=value"},
					SkipOutcomeObservation: disabled,
					HasOutput:              func([]byte) bool { outputCalls++; return true },
					ParseError: func([]byte) *schemas.BifrostError {
						errorCalls++
						return &schemas.BifrostError{Error: &schemas.ErrorField{Message: "not an error in opaque data"}}
					},
					Observe:    func([]byte) *schemas.BifrostPassthroughUsage { usageCalls++; return nil },
					EndsStream: func([]byte) bool { terminalCalls++; return true },
				})
				var wire strings.Builder
				for _, response := range responses {
					wire.Write(response.Body)
					if response.OutputTracked || response.HasOutput || response.ProviderError != nil {
						t.Errorf("opaque stream acquired structured outcome: tracked=%v output=%v error=%v", response.OutputTracked, response.HasOutput, response.ProviderError)
					}
				}
				if wire.String() != strings.Join(parts, "") {
					t.Error("framing callbacks truncated opaque bytes")
				}
				if outputCalls != 0 || errorCalls != 0 || usageCalls != 0 || terminalCalls != 0 {
					t.Errorf("opaque bytes entered structured callbacks: output=%d error=%d usage=%d terminal=%d", outputCalls, errorCalls, usageCalls, terminalCalls)
				}
			})
		}
	}
}

func TestStreamPassthrough_RawOutputContract(t *testing.T) {
	body := "\x00framed elsewhere"
	responses := collectPassthroughOutput(t, []string{body}, PassthroughStreamParams{
		StatusCode: 200, StartTime: time.Now(), Headers: map[string]string{"Content-Type": "application/x-custom-wire"},
		SkipFraming: true, HasOutput: func(chunk []byte) bool { return len(chunk) > 0 },
	})
	if len(responses) != 2 || !responses[0].HasOutput || !responses[0].OutputTracked || responses[1].HasOutput || !responses[1].OutputTracked {
		t.Fatal("explicit raw callback lost its declared format")
	}
	if string(responses[0].Body) != body || responses[1].Body != nil {
		t.Fatal("raw callback changed wire bytes")
	}
}
