package bifrost

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/providers/openai"
	"github.com/maximhq/bifrost/core/schemas"
)

// Deliberately ignore cancellation until released, so the real SDK must take
// its abandoned-delivery path before the worker finishes the embedding.
type delayedInternalEmbeddingProvider struct {
	schemas.Provider
	started chan struct{}
	release chan struct{}
}

func (p *delayedInternalEmbeddingProvider) Embedding(*schemas.BifrostContext, schemas.Key, *schemas.BifrostEmbeddingRequest) (*schemas.BifrostEmbeddingResponse, *schemas.BifrostError) {
	close(p.started)
	<-p.release
	return &schemas.BifrostEmbeddingResponse{Data: []schemas.EmbeddingData{{Embedding: schemas.EmbeddingStruct{EmbeddingArray: []float64{1, 0}}}}}, nil
}

func (p *delayedInternalEmbeddingProvider) ChatCompletion(*schemas.BifrostContext, schemas.Key, *schemas.BifrostChatRequest) (*schemas.BifrostChatResponse, *schemas.BifrostError) {
	return &schemas.BifrostChatResponse{ID: "caller-response", Model: "gpt-4o-mini", Choices: []schemas.BifrostResponseChoice{{
		FinishReason: new("stop"),
		ChatNonStreamResponseChoice: &schemas.ChatNonStreamResponseChoice{Message: &schemas.ChatMessage{
			Role: schemas.ChatMessageRoleAssistant, Content: &schemas.ChatMessageContent{ContentStr: new("answer")},
		}},
	}}}, nil
}

func TestAbandonedInternalEmbeddingTraceOwnership(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sharedTrace bool
	}{
		{name: "inherited caller trace", sharedTrace: true},
		{name: "own trace created after preparation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			account := mockAccountFor("http://unused.invalid")
			account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 0
			for i := range account.keys[schemas.OpenAI] {
				account.keys[schemas.OpenAI][i].Models = schemas.WhiteList{"*"}
			}
			recorded := newRecordingTracer()
			tracer := &abandonmentTrace{
				abandonedTimingSnapshotTracer: &abandonedTimingSnapshotTracer{recordingTracer: recorded},
				waitEntered:                   make(chan struct{}), handoff: make(chan struct{}),
			}
			var handoffOnce sync.Once
			signalHandoff := func() { handoffOnce.Do(func() { close(tracer.handoff) }) }
			client, err := Init(context.Background(), schemas.BifrostConfig{Account: account, Logger: NewNoOpLogger(), Tracer: tracer})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(client.Shutdown)
			cfg, err := account.GetConfigForProvider(schemas.OpenAI)
			if err != nil {
				t.Fatal(err)
			}
			originalQueue, err := client.getProviderQueue(schemas.OpenAI)
			if err != nil {
				t.Fatal(err)
			}
			provider := &delayedInternalEmbeddingProvider{
				Provider: openai.NewOpenAIProvider(cfg, NewNoOpLogger()), started: make(chan struct{}), release: make(chan struct{}),
			}
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(provider.release) }) }
			pq := &ProviderQueue{queue: make(chan *ChannelMessage, 2), done: make(chan struct{})}
			client.requestQueues.Store(schemas.OpenAI, pq)
			var workers sync.WaitGroup
			workers.Add(1)
			go client.requestWorker(provider, cfg, pq, &workers, "")
			t.Cleanup(func() {
				signalHandoff()
				release()
				pq.signalClosing()
				workers.Wait()
				client.requestQueues.Store(schemas.OpenAI, originalQueue)
			})

			caller := schemas.NewBifrostContext(context.Background(), time.Now().Add(5*time.Second))
			defer caller.Cancel()
			if tc.sharedTrace {
				caller.SetValue(schemas.BifrostContextKeyTraceID, tracer.CreateTrace(""))
			}
			internal, cancelInternal := schemas.NewBifrostContextWithCancel(caller)
			defer cancelInternal()
			PrepareContextForInternalEmbeddingRequest(internal)
			if !tc.sharedTrace {
				// Background streams receive their trace from the gateway after
				// preparation; reproduce that order on this embedding worker.
				internal.SetValue(schemas.BifrostContextKeyTraceID, tracer.CreateTrace(""))
			}
			finished := make(chan *schemas.BifrostError, 1)
			go func() {
				_, err := client.EmbeddingRequest(internal, &schemas.BifrostEmbeddingRequest{
					Provider: schemas.OpenAI, Model: "text-embedding-3-small",
					Input: []schemas.EmbeddingInputItem{{Content: schemas.EmbeddingContent{{Type: schemas.EmbeddingContentPartTypeText, Text: new("cache lookup")}}}},
				})
				finished <- err
			}()
			select {
			case <-provider.started:
			case err := <-finished:
				t.Fatalf("internal request ended before provider entry: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("internal provider did not start")
			}
			if traceID, _ := internal.Value(schemas.BifrostContextKeyTraceID).(string); traceID == "" {
				t.Fatal("internal request has no trace")
			}
			cancelInternal()
			select {
			case err := <-finished:
				if err == nil {
					t.Fatal("cancelled embedding returned success")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("optional cancellation waited for the embedding provider")
			}
			deferred := recorded.deferred.Load()
			signalHandoff()
			release()
			// This shares the same worker, so receiving the caller's result also proves
			// the abandoned internal terminal path has finished.
			response, requestErr := client.ChatCompletionRequest(caller, chatRequest())
			if requestErr != nil || response == nil || response.ID != "caller-response" || caller.Err() != nil {
				t.Fatalf("caller did not survive optional cancellation: response=%v error=%v context=%v", response != nil, requestErr, caller.Err())
			}
			wantCompleted := int64(1)
			if tc.sharedTrace {
				wantCompleted = 0
			}
			if deferred != wantCompleted || recorded.deferred.Load() != wantCompleted || recorded.completed.Load() != wantCompleted || recorded.cleared.Load() != wantCompleted {
				t.Fatalf("trace ownership: deferred=%d cleared=%d completed=%d, want %d each", deferred, recorded.cleared.Load(), recorded.completed.Load(), wantCompleted)
			}
			if tc.sharedTrace {
				tracer.CompleteAndFlushTrace("trace-overhead-test")
				if recorded.completed.Load() != 1 {
					t.Fatal("caller did not retain sole ownership of trace completion")
				}
			}
		})
	}
}

func TestInternalTraceOwnershipTracksPreparation(t *testing.T) {
	caller := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer caller.Cancel()
	caller.SetValue(schemas.BifrostContextKeyTraceID, "caller-trace")
	PrepareContextForInternalRequest(caller)
	internal, cancelInternal := schemas.NewBifrostContextWithCancel(caller)
	defer cancelInternal()
	internal.ClearValue(schemas.BifrostContextKeyTraceID)
	PrepareContextForInternalRequest(internal)
	internal.SetValue(schemas.BifrostContextKeyTraceID, "caller-trace")
	if sharesCallerTrace(internal) {
		t.Fatal("preparation without a trace inherited an ancestor's ownership marker")
	}
	caller.SetValue(schemas.BifrostContextKeyTraceID, "replacement-trace")
	if sharesCallerTrace(caller) {
		t.Fatal("replacing a trace preserved ownership of the previous trace")
	}
}
