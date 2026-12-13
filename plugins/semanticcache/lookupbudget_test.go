package semanticcache

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/vectorstore"
)

func TestCacheLookupBudget(t *testing.T) {
	for _, tc := range []struct {
		name          string
		budgetMs      int
		directDelay   time.Duration
		embedDelay    time.Duration
		nearestDelay  time.Duration
		callerTimeout time.Duration
		wantElapsed   time.Duration
		wantEmbedding bool
		wantState     bool
		wantHit       bool
	}{
		{name: "configured budget interrupts direct lookup", budgetMs: 100, directDelay: time.Second, wantElapsed: 100 * time.Millisecond, wantState: true},
		{name: "default budget interrupts embedding", embedDelay: 5 * time.Second, wantElapsed: 500 * time.Millisecond, wantState: true},
		{name: "one budget across all reads", directDelay: 200 * time.Millisecond, embedDelay: 200 * time.Millisecond, nearestDelay: 200 * time.Millisecond, wantElapsed: 500 * time.Millisecond, wantEmbedding: true, wantState: true},
		{name: "healthy semantic hit survives", embedDelay: 350 * time.Millisecond, nearestDelay: 100 * time.Millisecond, wantElapsed: 450 * time.Millisecond, wantEmbedding: true, wantState: true, wantHit: true},
		{name: "earlier caller deadline wins", embedDelay: time.Second, callerTimeout: 75 * time.Millisecond, wantElapsed: 75 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var namespaceCalls, writes atomic.Int32
				store := &cacheAvailabilityStore{observableStore: newObservableStore()}
				store.create = func(context.Context) error { namespaceCalls.Add(1); return nil }
				wait := func(ctx context.Context, d time.Duration) error {
					timer := time.NewTimer(d)
					defer timer.Stop()
					select {
					case <-timer.C:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				store.get = func(ctx context.Context, _ string) (vectorstore.SearchResult, error) {
					if err := wait(ctx, tc.directDelay); err != nil {
						return vectorstore.SearchResult{}, err
					}
					return vectorstore.SearchResult{}, vectorstore.ErrNotFound
				}
				responseData, err := marshalCachedResponse(identityTestChatResponse("cached answer"))
				if err != nil {
					t.Fatal(err)
				}
				store.nearest = func(ctx context.Context) ([]vectorstore.SearchResult, error) {
					if err := wait(ctx, tc.nearestDelay); err != nil {
						return nil, err
					}
					return []vectorstore.SearchResult{{ID: "cached-answer", Properties: map[string]interface{}{
						"response": string(responseData), "expires_at": time.Now().Add(time.Minute).Unix(),
						"provider": string(schemas.OpenAI), "model": "synthetic-model",
					}}}, nil
				}
				store.add = func(context.Context) error { writes.Add(1); return nil }
				plugin := cacheAvailabilityInit(t, store, &Config{
					Provider: schemas.OpenAI, EmbeddingModel: "synthetic-embedding", Dimension: 4, LookupTimeoutMs: tc.budgetMs,
				})
				defer plugin.Cleanup()
				plugin.SetEmbeddingRequestExecutor(func(ctx *schemas.BifrostContext, _ *schemas.BifrostEmbeddingRequest) (*schemas.BifrostEmbeddingResponse, *schemas.BifrostError) {
					if err := wait(ctx, tc.embedDelay); err != nil {
						return nil, &schemas.BifrostError{Error: &schemas.ErrorField{Message: err.Error(), Error: err}}
					}
					return &schemas.BifrostEmbeddingResponse{Data: []schemas.EmbeddingData{{Embedding: schemas.EmbeddingStruct{EmbeddingArray: []float64{1, 0, 0, 0}}}}}, nil
				})
				deadline := schemas.NoDeadline
				if tc.callerTimeout > 0 {
					deadline = time.Now().Add(tc.callerTimeout)
				}
				ctx := withTestRequestID(schemas.NewBifrostContextWithValue(context.Background(), deadline, CacheKey, "budget-test"))
				defer ctx.Cancel()
				req := cacheAvailabilityRequest()
				start := time.Now()
				got, hit, hookErr := plugin.PreLLMHook(ctx, req)
				if got != req || hookErr != nil || (hit != nil) != tc.wantHit || time.Since(start) != tc.wantElapsed {
					t.Fatalf("lookup: preserved=%v hit=%v error=%v elapsed=%s, want hit=%v elapsed=%s", got == req, hit != nil, hookErr, time.Since(start), tc.wantHit, tc.wantElapsed)
				}
				if (ctx.Err() != nil) != (tc.callerTimeout > 0) {
					t.Fatalf("lookup changed caller cancellation: %v", ctx.Err())
				}
				requestID := ctx.Value(schemas.BifrostContextKeyRequestID).(string)
				state := plugin.getCacheState(requestID)
				if (state != nil) != tc.wantState {
					t.Fatalf("usable cache state=%v, want %v", state != nil, tc.wantState)
				}
				if state != nil && (len(state.Embeddings) != 0) != tc.wantEmbedding {
					t.Fatalf("completed embedding retained=%v, want %v", len(state.Embeddings) != 0, tc.wantEmbedding)
				}
				if !tc.wantHit && tc.wantState {
					response := identityTestChatResponse("provider answer")
					if _, _, err := plugin.PostLLMHook(ctx, response, nil); err != nil {
						t.Fatal(err)
					}
					plugin.WaitForPendingOperations()
					if writes.Load() != 1 || response.ChatResponse.ExtraFields.CacheDebug == nil || response.ChatResponse.ExtraFields.CacheDebug.CacheHit {
						t.Fatal("budget miss did not retain the eventual provider response for caching")
					}
				}
				synctest.Wait()
				if namespaceCalls.Load() != 1 || plugin.namespaceUnavailable.Load() {
					t.Fatal("optional lookup deadline invalidated the healthy namespace")
				}
			})
		})
	}
}

func TestCacheLookupBudgetConfiguration(t *testing.T) {
	for _, timeout := range []int{0, 250, -1, 9223372036855} {
		config := &Config{Dimension: 1, LookupTimeoutMs: timeout}
		data, err := json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		var decoded Config
		if err := json.Unmarshal(data, &decoded); err != nil || decoded.LookupTimeoutMs != timeout {
			t.Fatalf("lookup_timeout_ms did not round-trip: %v", err)
		}
		store := &cacheAvailabilityStore{observableStore: newObservableStore(), create: func(context.Context) error { return nil }}
		plugin, err := Init(context.Background(), &decoded, bifrost.NewDefaultLogger(schemas.LogLevelError), store)
		if timeout < 0 || timeout > 9223372036854 {
			if err == nil {
				plugin.Cleanup()
				t.Fatalf("accepted invalid lookup_timeout_ms=%d", timeout)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		plugin.Cleanup()
		want := timeout
		if want == 0 {
			want = DefaultLookupTimeoutMs
		}
		if decoded.LookupTimeoutMs != want {
			t.Fatalf("resolved lookup_timeout_ms=%d, want %d", decoded.LookupTimeoutMs, want)
		}
	}
}
