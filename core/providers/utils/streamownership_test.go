package utils_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/tracing"
)

// consumerAckTracer uses the existing delivery API to hold the producer after a
// real send until the consumer has recycled its payload. Span population remains
// the real tracer's implementation; no provider test hook or timing sleep is used.
type consumerAckTracer struct {
	*tracing.Tracer
	consumed <-chan struct{}
}

func (tr *consumerAckTracer) GateSend(traceID string, chunk *schemas.BifrostStreamChunk, final, hardError bool, ch chan *schemas.BifrostStreamChunk, ctx *schemas.BifrostContext) bool {
	ok := tr.Tracer.GateSend(traceID, chunk, final, hardError, ch, ctx)
	if ok {
		<-tr.consumed
	}
	return ok
}

func checkTerminalPayloadOwnership(t *testing.T, errorHelper, outputError, dropRaw, waitForConsumer bool, capacity int) {
	t.Helper()
	store := tracing.NewTraceStore(time.Minute, nil)
	t.Cleanup(store.Stop)
	tracer := tracing.NewTracer(store, nil, nil)
	t.Cleanup(tracer.Stop)

	ctx := schemas.NewBifrostContext(t.Context(), schemas.NoDeadline)
	ctx.SetValue(schemas.BifrostContextKeyTracer, tracer)
	traceID := tracer.CreateTrace("")
	ctx.SetValue(schemas.BifrostContextKeyTraceID, traceID)
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
	ctx.SetValue(schemas.BifrostContextKeyDropRawResponseFromClient, dropRaw)
	ctx.ResetUpstreamLatency()
	ctx.ResetStreamOverhead()
	schemas.AddUpstreamLatency(ctx, 2*time.Millisecond)
	schemas.AddStreamBackpressure(ctx, 5*time.Millisecond)

	_, rootHandle := tracer.StartSpan(ctx, "/v1/chat/completions", schemas.SpanKindHTTPRequest)
	_, llmHandle := tracer.StartSpan(ctx, "chat ownership-model", schemas.SpanKindLLMCall)
	tracer.StoreDeferredSpan(traceID, llmHandle)
	tracer.CreateStreamAccumulator(traceID, time.Now())
	t.Cleanup(func() { tracer.CleanupStreamAccumulator(traceID) })

	consumed := make(chan struct{})
	if waitForConsumer {
		ctx.SetValue(schemas.BifrostContextKeyStreamGated, true)
		ctx.SetValue(schemas.BifrostContextKeyTracer, &consumerAckTracer{Tracer: tracer, consumed: consumed})
	}

	response := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		ID: "response-before-transfer", Model: "ownership-model",
		ExtraFields: schemas.BifrostResponseExtraFields{Latency: 23},
	}}
	bifrostErr := &schemas.BifrostError{
		StatusCode: schemas.Ptr(503),
		Error:      &schemas.ErrorField{Message: "provider failed before transfer", Type: schemas.Ptr("provider_error")},
	}
	hook := func(_ *schemas.BifrostContext, _ *schemas.BifrostResponse, _ *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError) {
		if outputError {
			return nil, bifrostErr
		}
		return response, nil
	}
	var received atomic.Bool
	var earlyFinalizer atomic.Bool
	var finalizerCalls atomic.Int32
	finalizer := func(context.Context) {
		finalizerCalls.Add(1)
		if waitForConsumer && !received.Load() {
			earlyFinalizer.Store(true)
		}
	}
	ch := make(chan *schemas.BifrostStreamChunk, capacity)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if errorHelper {
			utils.ProcessAndSendBifrostError(ctx, hook, bifrostErr, ch, nil, finalizer)
		} else {
			utils.ProcessAndSendResponse(ctx, hook, response, ch, finalizer)
		}
		utils.CloseStream(ctx, ch)
	}()
	defer func() {
		ctx.Cancel()
		select {
		case <-consumed:
		default:
			close(consumed)
		}
		<-done
	}()

	chunk := <-ch
	receivedAt := time.Now()
	received.Store(true)
	if chunk == nil {
		t.Fatal("terminal helper closed the stream without a chunk")
	}
	if outputError {
		if chunk.BifrostError == nil || chunk.BifrostError.Error == nil || chunk.BifrostError.Error.Message != "provider failed before transfer" {
			t.Fatalf("unexpected client error: %+v", chunk.BifrostError)
		}
		*chunk.BifrostError = schemas.BifrostError{}
	} else {
		if chunk.BifrostChatResponse == nil || chunk.BifrostChatResponse.ID != "response-before-transfer" {
			t.Fatalf("unexpected client response: %+v", chunk.BifrostChatResponse)
		}
		*chunk.BifrostChatResponse = schemas.BifrostChatResponse{}
	}
	*chunk = schemas.BifrostStreamChunk{}
	close(consumed)
	<-done
	if _, ok := <-ch; ok {
		t.Fatal("terminal helper sent more than one chunk")
	}

	span := tracer.SpanFromHandle(llmHandle)
	if span == nil {
		t.Fatal("missing LLM span")
	}
	if outputError {
		if span.Status != schemas.SpanStatusError {
			t.Errorf("span status = %q, want error", span.Status)
		}
		if got, _ := span.GetAttribute(schemas.AttrError); got != "provider failed before transfer" {
			t.Errorf("tracer lost error after consumer recycled it: got %v", got)
		}
		if got, _ := tracer.SpanFromHandle(rootHandle).GetAttribute(schemas.AttrError); got != "provider failed before transfer" {
			t.Errorf("root span lost error after consumer recycled it: got %v", got)
		}
	} else {
		if span.Status != schemas.SpanStatusOk {
			t.Errorf("span status = %q, want OK", span.Status)
		}
		if span.LLM == nil || span.LLM.ResponseID != "response-before-transfer" {
			t.Errorf("tracer lost response after consumer recycled it: %+v", span.LLM)
		}
		if got, _ := span.GetAttribute("gen_ai.response.total_latency_ms"); got != int64(23) {
			t.Errorf("final response latency = %v, want 23", got)
		}
	}
	if waitForConsumer && span.EndTime.Before(receivedAt) {
		t.Error("LLM span ended before terminal delivery")
	}
	if earlyFinalizer.Load() || finalizerCalls.Load() != 1 {
		t.Errorf("post-hook finalizer: early=%v calls=%d, want one call after send", earlyFinalizer.Load(), finalizerCalls.Load())
	}
	if tracer.GetDeferredSpanHandle(traceID) != nil {
		t.Error("terminal helper left its deferred span parked")
	}
	root := tracer.SpanFromHandle(rootHandle)
	if got, _ := root.GetAttribute(schemas.AttrBifrostUpstreamDurationMs); got != float64(2) {
		t.Errorf("upstream latency = %v, want 2ms", got)
	}
	got, _ := root.GetAttribute(schemas.AttrBifrostStreamBackpressureMs)
	bp, ok := got.(float64)
	if !ok || bp < 5 || (!errorHelper && bp <= 5) {
		t.Errorf("backpressure = %v, want existing 5ms plus the response helper's final send", got)
	}
}

// The gate's send has really transferred ownership before it returns. These
// assertions fail deterministically if tracing reads either original payload
// after that transfer, and also reject ending the span/finalizer before delivery.
func TestProcessAndSendTerminalPayloadOwnership(t *testing.T) {
	for _, errorHelper := range []bool{false, true} {
		helper := "response"
		if errorHelper {
			helper = "error"
		}
		for _, outputError := range []bool{false, true} {
			output := "response"
			if outputError {
				output = "error"
			}
			for _, dropRaw := range []bool{false, true} {
				raw := "shared"
				if dropRaw {
					raw = "raw-stripped-copy"
				}
				for _, capacity := range []int{0, 1} {
					channel := "unbuffered"
					if capacity != 0 {
						channel = "buffered"
					}
					t.Run(helper+"/"+output+"/"+raw+"/"+channel, func(t *testing.T) {
						checkTerminalPayloadOwnership(t, errorHelper, outputError, dropRaw, true, capacity)
					})
				}
			}
		}
	}
}

// The ordinary SDK-style consumer recycles a received error/response immediately.
// Run under -race: it has no gate, acknowledgement, custom tracer, or production
// instrumentation that could serialize the producer's post-send payload reads.
func TestProcessAndSendTerminalPayloadConcurrentConsumer(t *testing.T) {
	for _, errorHelper := range []bool{false, true} {
		helper := "response"
		if errorHelper {
			helper = "error"
		}
		for _, outputError := range []bool{false, true} {
			output := "response"
			if outputError {
				output = "error"
			}
			t.Run(helper+"/"+output, func(t *testing.T) {
				checkTerminalPayloadOwnership(t, errorHelper, outputError, false, false, 0)
			})
		}
	}
}
