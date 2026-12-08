package adaptive

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
)

type distributionAccount struct {
	keys   []schemas.Key
	config schemas.ProviderConfig
}

func (a *distributionAccount) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	return []schemas.ModelProvider{schemas.OpenAI}, nil
}

func (a *distributionAccount) GetKeysForProvider(_ context.Context, _ schemas.ModelProvider) ([]schemas.Key, error) {
	return a.keys, nil
}

func (a *distributionAccount) GetConfigForProvider(_ schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	config := a.config
	return &config, nil
}

// All calls in the burst arrive before any result is released. The provider
// has two independently usable quotas, even though both refused earlier.
// This exercises the real worker, key selection, transport and attempt
// observer; no synthetic probe or second execution of a logical request.
func TestAdaptiveAllHeldUsesBothAvailableQuotasThroughCore(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		for _, shared := range []bool{false, true} {
			t.Run(fmt.Sprintf("responses_stream=%t/shared_quota=%t", streaming, shared), func(t *testing.T) {
				exerciseHeldQuotas(t, streaming, shared)
			})
		}
	}
}

func exerciseHeldQuotas(t *testing.T, streaming, shared bool) {
	t.Helper()
	const burst = 64
	const quota = 16
	var seeded atomic.Bool
	var sent atomic.Int32
	var hits [2]atomic.Int32
	ready := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := "/chat/completions"
		if streaming {
			path = "/responses"
		}
		if !strings.HasSuffix(r.URL.Path, path) {
			http.Error(w, "unexpected fixture path", 400)
			return
		}
		index := 0
		switch r.Header.Get("Authorization") {
		case "Bearer fixture-a":
		case "Bearer fixture-b":
			index = 1
		default:
			http.Error(w, "unexpected fixture credential", 400)
			return
		}
		refuse := func() {
			if streaming {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "event: error\ndata: {\"type\":\"error\",\"code\":\"rate_limit_exceeded\",\"message\":\"temporarily at capacity\",\"sequence_number\":0}\n\n")
			} else {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(429)
				fmt.Fprint(w, "{\"error\":{\"message\":\"temporarily at capacity\",\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\"}}")
			}
		}
		if !seeded.Load() {
			refuse()
			return
		}
		position := hits[index].Add(1)
		total := sent.Add(1)
		if total == burst {
			close(ready)
		}
		select {
		case <-ready:
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			http.Error(w, "burst never arrived", 503)
			return
		}
		if !shared && position > quota || shared && total > 2*quota {
			refuse()
			return
		}
		if streaming {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"sequence_number\":0,\"output_index\":0,\"content_index\":0,\"item_id\":\"msg_1\",\"delta\":\"done\"}\n\n")
			fmt.Fprint(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":1,\"response\":{\"id\":\"resp_fixture\",\"object\":\"response\",\"model\":\"m\",\"status\":\"completed\",\"output\":[{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"done\",\"annotations\":[]}]}],\"usage\":{\"input_tokens\":10,\"output_tokens\":1,\"total_tokens\":11}}}\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, "{\"id\":\"fixture-response\",\"object\":\"chat.completion\",\"model\":\"m\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"done\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":1,\"total_tokens\":11}}")
	}))
	defer server.Close()
	account := &distributionAccount{
		keys: []schemas.Key{
			{ID: "a", Name: "A", Value: *schemas.NewSecretVar("fixture-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
			{ID: "b", Name: "B", Value: *schemas.NewSecretVar("fixture-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
		},
		config: schemas.ProviderConfig{
			NetworkConfig:            schemas.NetworkConfig{BaseURL: server.URL, DefaultRequestTimeoutInSeconds: 10, MaxRetries: 0},
			ConcurrencyAndBufferSize: schemas.ConcurrencyAndBufferSize{Concurrency: burst, BufferSize: burst},
		},
	}
	c := New(DefaultConfig())
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account: account, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError),
		KeySelector: c.SelectKey, ProviderAttemptObserver: c,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Shutdown()
	request := func(ctx *schemas.BifrostContext) (bool, *schemas.BifrostError) {
		if streaming {
			ch, e := client.ResponsesStreamRequest(ctx, &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "m",
				Input: []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("fixture work")}}}})
			if e != nil {
				return false, e
			}
			var received strings.Builder
			var streamError *schemas.BifrostError
			for chunk := range ch {
				if chunk.BifrostError != nil {
					streamError = chunk.BifrostError
				}
				if r := chunk.BifrostResponsesStreamResponse; r != nil && r.Type == schemas.ResponsesStreamResponseTypeOutputTextDelta && r.Delta != nil {
					received.WriteString(*r.Delta)
				}
			}
			return received.String() == "done" && streamError == nil, streamError
		}
		res, e := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
			Provider: schemas.OpenAI, Model: "m",
			Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("fixture work")}}},
		})
		ok := e == nil && res != nil && len(res.Choices) == 1 && res.Choices[0].Message != nil && res.Choices[0].Message.Content != nil && res.Choices[0].Message.Content.ContentStr != nil && *res.Choices[0].Message.Content.ContentStr == "done"
		return ok, e
	}
	for _, id := range []string{"a", "b"} {
		ctx := testContext()
		ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, id)
		_, e := request(ctx)
		if e == nil {
			t.Fatalf("fixture key %s did not report refusal", id)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		c.mu.Lock()
		a := c.holdLocked(routeID{schemas.OpenAI, "m", "a"}, c.now())
		b := c.holdLocked(routeID{schemas.OpenAI, "m", "b"}, c.now())
		held := a != nil && b != nil && a.HoldClass == schemas.FailureClassRateLimit && b.HoldClass == schemas.FailureClassRateLimit
		c.mu.Unlock()
		if held {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("keys did not enter native rate-limit holds")
		}
		time.Sleep(time.Millisecond)
	}
	seeded.Store(true)
	var wg sync.WaitGroup
	var successes atomic.Int32
	var invalid atomic.Int32
	for range burst {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := testContext()
			ok, e := request(ctx)
			if ok {
				successes.Add(1)
			} else if e == nil || e.StatusCode == nil || *e.StatusCode != 429 {
				invalid.Add(1)
			}
		}()
	}
	wg.Wait()
	t.Logf("actual upstream calls=%d, per-key=%d/%d, successful work=%d, unexpected results=%d", sent.Load(), hits[0].Load(), hits[1].Load(), successes.Load(), invalid.Load())
	if sent.Load() != burst || invalid.Load() != 0 || successes.Load() < 30 || shared && successes.Load() != 2*quota {
		t.Fatal("gateway suppressed available quota, duplicated calls, or changed the native outcome")
	}
}
