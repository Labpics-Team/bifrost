package logging

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/tracing"
	"github.com/stretchr/testify/require"
)

type retryWaitTracer struct {
	*tracing.Tracer
	test           *testing.T
	cancelWait     context.CancelFunc
	callerReturned <-chan struct{}
}

func (t *retryWaitTracer) StartSpanID(ctx context.Context, name string, kind schemas.SpanKind) (string, schemas.SpanHandle) {
	id, handle := t.Tracer.StartSpanID(ctx, name, kind)
	if name == "retry-wait" && t.cancelWait != nil {
		t.cancelWait()
		// Let the caller abandon the delivery before the worker handles the
		// cancellation. This exercises the native deferred trace completion.
		select {
		case <-t.callerReturned:
		case <-time.After(5 * time.Second):
			t.test.Error("cancelled caller did not return during retry wait")
		}
	}
	return id, handle
}

type retryWaitLogCapture struct {
	*LoggerPlugin
	traces chan *schemas.Trace
}

func (p *retryWaitLogCapture) Inject(ctx context.Context, trace *schemas.Trace) error {
	err := p.LoggerPlugin.Inject(ctx, trace)
	// The callback's snapshot is released on return. Keep a separate owned
	// snapshot for assertions after the asynchronous export has finished.
	p.traces <- trace.SnapshotForExport()
	return err
}

// Native backoff must remain gateway time after the streaming log recomputes
// its split from measured phases, including when cancellation cuts the wait short.
func TestNativeRetryWaitIsGatewayOverhead(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(map[bool]string{false: "completed", true: "cancelled"}[cancelled], func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if calls.Add(1) == 1 {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusInternalServerError)
					fmt.Fprint(w, `{"error":{"message":"transient","type":"server_error"}}`)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: "+`{"type":"response.created","sequence_number":0,"response":{"id":"resp_1","object":"response","model":"m","status":"in_progress","output":[]}}`+"\n\n")
				fmt.Fprint(w, "data: "+`{"type":"response.output_text.delta","sequence_number":1,"item_id":"msg_1","output_index":0,"content_index":0,"delta":"ok"}`+"\n\n")
				fmt.Fprint(w, "data: "+`{"type":"response.completed","sequence_number":2,"response":{"id":"resp_1","object":"response","model":"m","status":"completed","output":[{"type":"message","id":"msg_1","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":5,"output_tokens":1,"total_tokens":6}}}`+"\n\ndata: [DONE]\n\n")
				w.(http.Flusher).Flush()
			}))
			t.Cleanup(server.Close)
			store := newTestStore(t)
			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
			logger := testLogger{}
			plugin, err := Init(context.Background(), &Config{}, logger, store, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, plugin.Cleanup()) })
			capture := &retryWaitLogCapture{LoggerPlugin: plugin, traces: make(chan *schemas.Trace, 1)}
			tracer := &retryWaitTracer{Tracer: tracing.NewTracer(tracing.NewTraceStore(time.Minute, logger), nil, logger), test: t}
			tracer.SetObservabilityPlugins([]schemas.ObservabilityPlugin{capture}, nil)
			t.Cleanup(tracer.Stop)
			ctx, cancel := schemas.NewBifrostContextWithCancel(context.Background())
			defer cancel()
			callerReturned := make(chan struct{})
			if cancelled {
				tracer.cancelWait = cancel
				tracer.callerReturned = callerReturned
			}
			client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
				Account: &streamAccount{provider: schemas.OpenAI, config: schemas.ProviderConfig{
					NetworkConfig: schemas.NetworkConfig{
						BaseURL: server.URL, DefaultRequestTimeoutInSeconds: 30, MaxRetries: 1,
						RetryBackoffInitial: 10 * time.Millisecond, RetryBackoffMax: 10 * time.Millisecond,
					},
					ConcurrencyAndBufferSize: schemas.ConcurrencyAndBufferSize{Concurrency: 1, BufferSize: 16},
				}},
				Logger: logger, Tracer: tracer, LLMPlugins: []schemas.LLMPlugin{plugin},
			})
			require.NoError(t, err)
			t.Cleanup(client.Shutdown)
			traceID := tracer.CreateTrace("")
			ctx.SetValue(schemas.BifrostContextKeyTracer, tracer)
			ctx.SetValue(schemas.BifrostContextKeyTraceID, traceID)
			ctx.SetValue(schemas.BifrostContextKeyRequestID, t.Name())
			rootID, root := tracer.StartSpanID(ctx, "http.request", schemas.SpanKindHTTPRequest)
			require.NotNil(t, root)
			ctx.SetValue(schemas.BifrostContextKeySpanID, rootID)

			stream, streamErr := client.ResponsesStreamRequest(ctx, hiRequest(schemas.OpenAI, "m").ToResponsesRequest())
			tracer.SignalTransportHandoff(traceID)
			close(callerReturned)
			if stream != nil {
				for chunk := range stream {
					require.Nil(t, chunk.BifrostError)
				}
			}
			if streamErr == nil {
				ctx.StampUpstreamLatency()
				ctx.StampStreamOverhead()
				tracer.EndSpan(root, schemas.SpanStatusOk, "")
				tracer.CompleteAndFlushTrace(traceID)
			}
			var trace *schemas.Trace
			select {
			case trace = <-capture.traces:
			case <-time.After(5 * time.Second):
				t.Fatal("terminal trace did not reach logging")
			}
			defer trace.ReleaseSnapshot()
			require.NoError(t, plugin.Cleanup())
			row, err := store.FindByID(context.Background(), t.Name())
			require.NoError(t, err)

			var wait, queue, retry *schemas.Span
			for _, span := range trace.Spans {
				switch span.Name {
				case "retry-wait":
					require.Nil(t, wait, "one native retry pause")
					wait = span
				case "queue-wait":
					require.Nil(t, queue, "native retry does not enqueue again")
					queue = span
				case "retry.attempt.1":
					retry = span
				}
			}
			require.NotNil(t, wait, "native retry wait is missing from measured gateway phases")
			require.Equal(t, schemas.SpanKindInternal, wait.Kind)
			require.Equal(t, rootID, wait.ParentID, "wait belongs to the enclosing request, not the ended upstream attempt")
			require.True(t, wait.EndTime.After(wait.StartTime), "even an interrupted wait must close its span")
			require.NotNil(t, queue)
			require.False(t, queue.EndTime.After(wait.StartTime), "queue wait ends before native backoff")
			waitMs := float64(wait.EndTime.Sub(wait.StartTime)) / float64(time.Millisecond)
			var waitUs float64
			for _, bucket := range row.OverheadBreakdownParsed {
				if bucket.Name == "retry-wait" {
					waitUs += bucket.DurationUs
				}
			}
			// These tolerances cover floating-point arithmetic only, not runner speed.
			require.InDelta(t, waitMs*1000, waitUs, 1e-6, "SQLite breakdown preserves the actual pause")
			require.NotNil(t, row.Latency)
			require.NotNil(t, row.UpstreamLatency)
			require.NotNil(t, row.OverheadLatency)
			require.GreaterOrEqual(t, *row.OverheadLatency+1e-9, waitMs)
			require.LessOrEqual(t, *row.UpstreamLatency, *row.Latency-waitMs+1e-9)
			require.InDelta(t, *row.Latency, *row.UpstreamLatency+*row.OverheadLatency, 1e-9)
			if cancelled {
				require.NotNil(t, streamErr)
				require.Equal(t, int32(1), calls.Load(), "cancellation during the wait must not dispatch another attempt")
				require.Nil(t, retry)
				require.Equal(t, logStatusCancelled, row.Status)
				require.Zero(t, row.NumberOfRetries)
			} else {
				require.Nil(t, streamErr)
				require.Equal(t, int32(2), calls.Load())
				require.NotNil(t, retry)
				require.False(t, retry.StartTime.Before(wait.EndTime))
				require.Equal(t, logStatusSuccess, row.Status)
				require.Equal(t, 1, row.NumberOfRetries)
			}
		})
	}
}
