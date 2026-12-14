package bifrost

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/tidwall/gjson"
)

// Capture the real outbound Responses wire for one steady-state Codex-like SSE session.
func TestTemporaryRateLimitPreservesResponsesSession(t *testing.T) {
	const cipher = "local-synthetic-history-for-credential-a"
	const normal = `{"id":"resp_a","object":"response","created_at":1,"status":"completed","model":"gpt-5.6-sol","output":[{"id":"msg_a","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"history intact","annotations":[],"logprobs":[]}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
	const healed = `{"id":"resp_b","object":"response","created_at":1,"status":"completed","model":"gpt-5.6-sol","output":[{"id":"msg_b","type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":"history missing","annotations":[],"logprobs":[]}]}],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}`
	type attempt struct {
		credential string
		hasHistory bool
	}
	var mu sync.Mutex
	var hits []attempt
	var throttle, preferB, rejectReplay atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/responses") {
			t.Errorf("not the Responses wire: %s", r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			http.Error(w, "fixture read failure", 500)
			return
		}
		credential := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer synthetic-")
		history := gjson.GetBytes(body, "input.1.encrypted_content").String()
		if history != "" && history != cipher {
			t.Error("the original encrypted item changed in transit")
		}
		mu.Lock()
		hits = append(hits, attempt{credential, history != ""})
		mu.Unlock()
		var out, completion string
		switch credential {
		case "a":
			if rejectReplay.Load() && history != "" {
				writeJSON(w, 400, azureRefusalBody)
				return
			}
			if throttle.Load() {
				w.Header().Set("Retry-After", "1")
				writeJSON(w, 429, `{"error":{"message":"Temporary quota window","type":"requests","code":"rate_limit_exceeded"}}`)
				return
			}
			out, completion = "history intact", normal
		case "b":
			if history != "" {
				writeJSON(w, 400, azureRefusalBody)
				return
			}
			out, completion = "history missing", healed
		default:
			t.Errorf("unexpected fixture credential %q", credential)
			http.Error(w, "unknown fixture credential", 500)
			return
		}
		sseHandler(
			`{"type":"response.output_text.delta","sequence_number":0,"output_index":0,"content_index":0,"item_id":"msg_1","delta":"`+out+`"}`,
			`{"type":"response.completed","sequence_number":1,"response":`+completion+`}`,
		)(w, r)
	}))
	t.Cleanup(upstream.Close)
	account := NewMockAccount()
	account.AddProviderWithBaseURL(schemas.OpenAI, 1, 100, upstream.URL)
	account.configs[schemas.OpenAI].NetworkConfig.MaxRetries = 1
	account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffInitial = time.Millisecond
	account.configs[schemas.OpenAI].NetworkConfig.RetryBackoffMax = 2 * time.Millisecond
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{
		{ID: "a", Name: "Key A", Value: *schemas.NewSecretVar("synthetic-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
		{ID: "b", Name: "Key B", Value: *schemas.NewSecretVar("synthetic-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
	})
	kv := newMockKVStore()
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError),
		KeySelector: func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
			want := "a"
			if preferB.Load() {
				want = "b"
			}
			for _, key := range keys {
				if key.ID == want {
					return key, nil
				}
			}
			return keys[0], nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Shutdown)
	submit := func(session string, withHistory, raw bool) (string, *schemas.BifrostError) {
		ctx := sessionCtx(session)
		defer ctx.Cancel()
		req := newEncryptedReasoningRequest(cipher).ResponsesRequest
		req.Params = &schemas.ResponsesParameters{Store: schemas.Ptr(false)}
		if !withHistory {
			req.Input = req.Input[:1]
		}
		if raw {
			req.RawRequestBody = []byte(`{"model":"gpt-5.6-sol","store":false,"stream":true,"input":[{"type":"message","role":"user","content":"run the tests"},{"id":"rs_067d4968","type":"reasoning","summary":[{"type":"summary_text","text":"planning the run"}],"encrypted_content":"` + cipher + `"}]}`)
			ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, true)
		}
		stream, requestErr := client.ResponsesStreamRequest(ctx, req)
		var out strings.Builder
		if stream != nil {
			for chunk := range stream {
				if chunk.BifrostError != nil {
					requestErr = chunk.BifrostError
				}
				if reply := chunk.BifrostResponsesStreamResponse; reply != nil && reply.Type == schemas.ResponsesStreamResponseTypeOutputTextDelta && reply.Delta != nil {
					out.WriteString(*reply.Delta)
				}
			}
		}
		return out.String(), requestErr
	}
	if out, got := submit("codex-fixture", false, false); got != nil || out != "history intact" {
		t.Fatalf("first complete turn did not bind key A: output %q error %v", out, got)
	}
	binding := SessionStateKey(sessionCtx("codex-fixture"), SessionStateKindKey, string(schemas.OpenAI), "gpt-5.6-sol")
	if key, _ := SessionStateString(kv, binding); key != "a" {
		t.Fatalf("first turn binding = %q, want a", key)
	}
	preferB.Store(true)
	throttle.Store(true)
	if out, got := submit("codex-fixture", true, false); got == nil || got.StatusCode == nil || *got.StatusCode != 429 || got.ExtraFields.RetryAfter != 1000 || out != "" {
		t.Fatalf("provider's temporary refusal was not returned: output %q error %v", out, got)
	}
	keyAfterRefusal, _ := SessionStateString(kv, binding)
	if out, got := submit("", false, false); got != nil || out != "history missing" {
		t.Fatalf("independent work did not use the available key: output %q error %v", out, got)
	}
	throttle.Store(false)
	out, got := submit("codex-fixture", true, false)
	mu.Lock()
	attempts := slices.Clone(hits)
	mu.Unlock()
	t.Logf("binding after 429=%q; native wire=%+v", keyAfterRefusal, attempts)
	want := []attempt{{"a", false}, {"a", true}, {"b", false}, {"a", true}}
	if got != nil || out != "history intact" || !slices.Equal(attempts, want) {
		t.Fatalf("unchanged session retry did not resume with its original history (error %v)", got)
	}
	// Raw recovery strips only the wire body. Its 429 cannot preserve a key that
	// rejected the replay, even though the decoded request still shows the item.
	rejectReplay.Store(true)
	throttle.Store(true)
	if _, got := submit("codex-fixture", true, true); got == nil || got.StatusCode == nil || *got.StatusCode != 429 {
		t.Fatalf("stripped recovery did not reach the provider's 429: %v", got)
	}
	if key, _ := SessionStateString(kv, binding); key != "" {
		t.Fatalf("a rate limit after stripping cannot retain the original binding, got %q", key)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(hits[len(attempts):], []attempt{{"a", true}, {"a", false}}) {
		t.Fatalf("expected exactly the original replay and the stripped attempt, got %+v", hits[len(attempts):])
	}
}

func TestSessionRateLimitEvidenceBelongsToTheFollowedPlacement(t *testing.T) {
	refusal := scenarioReply{status: http.StatusTooManyRequests, body: azureRateLimitBody, header: map[string]string{"Retry-After": "1"}}
	submitReplay := func(client *Bifrost, ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string) *schemas.BifrostError {
		req := newEncryptedReasoningRequest("synthetic-history").ResponsesRequest
		req.Provider, req.Model = provider, model
		_, err := client.ResponsesRequest(ctx, req)
		return err
	}

	t.Run("fallback 401 does not erase the rate-limited primary binding", func(t *testing.T) {
		u := newScenarioUpstream(t)
		kv := newMockKVStore()
		router := &scenarioRouter{route: chainOf(provA, provB)}
		client := scenarioClient(t, scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{
			provA: {scenarioKey("a1", 1), scenarioKey("a2", 1)},
			provB: {scenarioKey("b1", 1)},
		}), router, kv)
		served, err := scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
		bound, _ := sessionState(kv, "s", SessionStateKindKey, provA, "m")
		if bound == "" {
			t.Fatal("fixture did not bind the primary's key")
		}
		u.reply("sk-"+bound, refusal)
		u.answer("sk-b1", http.StatusUnauthorized)
		u.clearHits()
		err = submitReplay(client, sessionCtx("s"), "", "m")
		requireStatus(t, err, http.StatusTooManyRequests, "")
		requireHits(t, u, map[string]int{"sk-" + bound: 1, "sk-b1": 1})
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
		requireSessionState(t, kv, "s", SessionStateKindKey, provA, "m", bound)
		u.heal("sk-" + bound)
		u.heal("sk-b1")
		router.setRoute(chainOf(provB, provA))
		u.clearHits()
		served, err = scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
		requireHits(t, u, map[string]int{"sk-" + bound: 1, "sk-b1": 0})
	})

	for _, tc := range []struct {
		name      string
		primary   []int
		wantFirst []string
	}{
		{"a sibling 429 cannot preserve an invalid credential", []int{http.StatusUnauthorized}, []string{"a", "b"}},
		{"the bound key's later 401 supersedes its 429", []int{http.StatusTooManyRequests, http.StatusUnauthorized}, []string{"a", "a", "b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, hits := threeKeySessionClient(t, map[string][]int{
				"a": tc.primary, "b": {http.StatusTooManyRequests}, "c": {http.StatusTooManyRequests},
			}, nil)
			err := submitReplay(client, sessionCtx("s"), schemas.OpenAI, "gpt-4")
			requireStatus(t, err, http.StatusTooManyRequests, "")
			if len(*hits) < len(tc.wantFirst) || !slices.Equal((*hits)[:len(tc.wantFirst)], tc.wantFirst) ||
				slices.Contains((*hits)[len(tc.wantFirst):], "a") {
				t.Fatalf("unexpected retry sequence %v, want prefix %v and no reuse of a after 401", *hits, tc.wantFirst)
			}
			requireSessionState(t, client.kvStore, "s", SessionStateKindKey, schemas.OpenAI, "gpt-4", "")
		})
	}
}
