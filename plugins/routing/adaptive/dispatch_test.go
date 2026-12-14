package adaptive

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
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
func TestAdaptiveUsesAvailableQuotasAfterUntimedRateLimitsThroughCore(t *testing.T) {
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
		observed := c.routes[routeID{schemas.OpenAI, "m", "a"}] != nil && c.routes[routeID{schemas.OpenAI, "m", "b"}] != nil && a == nil && b == nil
		c.mu.Unlock()
		if observed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ordinary rate-limit feedback was not observed without a synthetic hold")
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

// Exercise both adaptive selection levels through the native pre-request
// hook and provider workers. All directions have been refused, but only
// the two temporary refusals can still provide work.
type distributionProviders map[schemas.ModelProvider]*distributionAccount

func (a distributionProviders) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	return slices.Sorted(maps.Keys(a)), nil
}
func (a distributionProviders) GetKeysForProvider(ctx context.Context, p schemas.ModelProvider) ([]schemas.Key, error) {
	return a[p].GetKeysForProvider(ctx, p)
}
func (a distributionProviders) GetConfigForProvider(p schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	return a[p].GetConfigForProvider(p)
}

type distributionRouter struct{ c *Controller }

func (r distributionRouter) GetName() string { return "fixture-routing" }
func (r distributionRouter) Cleanup() error  { return nil }
func (r distributionRouter) PreRequestHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) error {
	return r.c.Route(ctx, req)
}
func (r distributionRouter) PreLLMHook(_ *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	return req, nil, nil
}
func (r distributionRouter) PostLLMHook(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, e *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	return resp, e, nil
}

func TestAdaptiveAllFailedDirectionsPreservePossibleCapacityThroughCore(t *testing.T) {
	for _, scenario := range []struct {
		name                  string
		burst, quota, minimum int
	}{
		{"saturated", 64, 16, 30},
		{"restored", 32, 32, 32},
	} {
		for _, adaptiveKeys := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/adaptive_keys=%t", scenario.name, adaptiveKeys), func(t *testing.T) {
				burst, quota := scenario.burst, scenario.quota
				providers := []schemas.ModelProvider{"fixture-a", "fixture-b", "fixture-revoked"}
				account := make(distributionProviders)
				var seeded atomic.Bool
				var sent atomic.Int32
				var hits [3]atomic.Int32
				ready := make(chan struct{})
				for i, p := range providers {
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						refuse := func(code int) {
							w.WriteHeader(code)
							if code == 401 {
								fmt.Fprint(w, "{\"error\":{\"type\":\"authentication_error\",\"message\":\"revoked fixture credential\"}}")
							} else {
								fmt.Fprint(w, "{\"error\":{\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\",\"message\":\"temporarily at capacity\"}}")
							}
						}
						if !seeded.Load() {
							if i == 2 {
								refuse(401)
							} else {
								refuse(429)
							}
							return
						}
						position := hits[i].Add(1)
						if sent.Add(1) == int32(burst) {
							close(ready)
						}
						select {
						case <-ready:
						case <-r.Context().Done():
							return
						case <-time.After(5 * time.Second):
							http.Error(w, "incomplete burst", 503)
							return
						}
						if i == 2 {
							refuse(401)
							return
						}
						if position > int32(quota) {
							refuse(429)
							return
						}
						fmt.Fprint(w, "{\"id\":\"fixture-response\",\"object\":\"chat.completion\",\"model\":\"m\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"done\"},\"finish_reason\":\"stop\"}]}")
					}))
					t.Cleanup(server.Close)
					account[p] = &distributionAccount{
						keys: []schemas.Key{{ID: string(p), Name: string(p), Value: *schemas.NewSecretVar(string(p)), Models: schemas.WhiteList{"*"}, Weight: 1}},
						config: schemas.ProviderConfig{
							NetworkConfig:            schemas.NetworkConfig{BaseURL: server.URL, DefaultRequestTimeoutInSeconds: 10, MaxRetries: 0},
							ConcurrencyAndBufferSize: schemas.ConcurrencyAndBufferSize{Concurrency: burst, BufferSize: burst},
							CustomProviderConfig:     &schemas.CustomProviderConfig{BaseProviderType: schemas.OpenAI},
						},
					}
				}
				cfg := DefaultConfig()
				cfg.RouteSelectionEnabled = adaptiveKeys
				c := New(cfg)
				c.SetCatalog(func(string) []schemas.ModelProvider { return providers }, account.GetKeysForProvider, func(schemas.ModelProvider, schemas.Key, string) bool { return true })
				client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
					Account: account, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError),
					LLMPlugins:  []schemas.LLMPlugin{distributionRouter{c}},
					KeySelector: c.SelectKey, ProviderAttemptObserver: c,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer client.Shutdown()
				request := func(provider schemas.ModelProvider) (*schemas.BifrostChatResponse, *schemas.BifrostError) {
					return client.ChatCompletionRequest(testContext(), &schemas.BifrostChatRequest{Provider: provider, Model: "m",
						Input: []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("fixture work")}}}})
				}
				for i, p := range providers {
					_, e := request(p)
					if e == nil {
						t.Fatal("fixture did not refuse initial request")
					}
					want := schemas.FailureClassRateLimit
					if i == 2 {
						want = schemas.FailureClassCredential
					}
					c.mu.Lock()
					h := c.holdLocked(routeID{p, "m", string(p)}, c.now())
					valid := (want == schemas.FailureClassCredential && h != nil && h.HoldClass == want) || (want == schemas.FailureClassRateLimit && h == nil && c.routes[routeID{p, "m", string(p)}] != nil)
					c.mu.Unlock()
					if !valid {
						t.Fatalf("missing initial %s hold on %s", want, p)
					}
				}
				seeded.Store(true)
				var wg sync.WaitGroup
				var successes, unexpected atomic.Int32
				for range burst {
					wg.Go(func() {
						res, e := request("")
						if e == nil && res != nil && len(res.Choices) == 1 {
							successes.Add(1)
						} else if e == nil || e.StatusCode == nil || *e.StatusCode != 429 {
							unexpected.Add(1)
						}
					})
				}
				wg.Wait()
				t.Logf("upstream calls=%d distribution=%d/%d/%d successful work=%d unexpected=%d", sent.Load(), hits[0].Load(), hits[1].Load(), hits[2].Load(), successes.Load(), unexpected.Load())
				if sent.Load() != int32(burst) || hits[2].Load() != 0 || successes.Load() < int32(scenario.minimum) || unexpected.Load() != 0 {
					t.Fatal("all-failed direction selection lost available capacity or changed the native outcome")
				}
			})
		}
	}
}
