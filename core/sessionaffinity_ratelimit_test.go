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
	want := []attempt{{"a", false}, {"a", true}, {"b", true}, {"b", false}, {"a", true}}
	if got != nil || out != "history intact" || !slices.Equal(attempts, want) {
		t.Fatalf("unchanged session retry did not resume with its original history (error %v)", got)
	}
	// A refused replay must never become a second request without history.
	rejectReplay.Store(true)
	if _, got := submit("codex-fixture", true, true); got == nil || got.StatusCode == nil || *got.StatusCode != 400 {
		t.Fatalf("the original refusal was lost: %v", got)
	}
	if key, _ := SessionStateString(kv, binding); key != "a" {
		t.Fatalf("lost the original placement after a failed continuation, got %q", key)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(hits[len(attempts):], []attempt{{"a", true}, {"b", true}}) {
		t.Fatalf("a refused replay must not be rewritten or repeated: %+v", hits[len(attempts):])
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

	t.Run("a reference after a signature still needs its owner", func(t *testing.T) {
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
		u.reply("sk-a1", refusal)
		u.reply("sk-a2", refusal)
		u.clearHits()
		req := newEncryptedReasoningRequest("synthetic-history").ResponsesRequest
		req.Provider, req.Model = "", "m"
		req.Input = append(req.Input, schemas.ResponsesMessage{
			Type: schemas.Ptr(schemas.ResponsesMessageTypeItemReference), ID: schemas.Ptr("msg_stored"),
		})
		_, err = client.ResponsesRequest(sessionCtx("s"), req)
		requireStatus(t, err, http.StatusTooManyRequests, "")
		requireHits(t, u, map[string]int{"sk-a1": 1, "sk-a2": 1, "sk-b1": 0})
		requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
		requireSessionState(t, kv, "s", SessionStateKindKey, provA, "m", bound)
		u.heal("sk-" + bound)
		router.setRoute(chainOf(provB, provA))
		u.clearHits()
		served, err = scenarioChat(client, sessionCtx("s"), "", "m")
		requireServed(t, served, err, provA)
		requireHits(t, u, map[string]int{"sk-" + bound: 1, "sk-b1": 0})

		// Moving A in front of B must not promote the inferred C to a
		// configured fallback. Inline history can use B with its original input.
		router.setRoute(fixedRoute(
			schemas.Fallback{Provider: provB, Model: "another"},
			schemas.Fallback{Provider: provA, Model: "m"},
			schemas.Fallback{Provider: "unused", Model: "m", Inferred: true},
		))
		for _, inferred := range []bool{false, true} {
			inline := newEncryptedReasoningRequest("synthetic-history")
			inline.ResponsesRequest.Provider, inline.ResponsesRequest.Model = "", "m"
			ctx := sessionCtx("s")
			defer ctx.Cancel()
			if err := router.PreRequestHook(ctx, inline); err != nil {
				t.Fatal(err)
			}
			inline.PrimaryInferred = inferred
			if err := client.resolveSessionRoute(ctx, schemas.Route{Model: "m"}, inline); err != nil {
				t.Fatal(err)
			}
			provider, _, fallbacks := inline.GetRequestFields()
			if provider != provA || inferred && len(fallbacks) != 0 ||
				!inferred && (len(fallbacks) != 1 || fallbacks[0].Provider != provB || fallbacks[0].Model != "another") {
				t.Fatalf("signed input: inferred=%v primary %v backups %+v", inferred, provider, fallbacks)
			}
		}
	})

	// Every credential is refused before execution. Walk each once on
	// this route, without treating any of them as the new owner.
	t.Run("all credentials rejected", func(t *testing.T) {
		client, hits := threeKeySessionClient(t, map[string][]int{
			"a": {http.StatusUnauthorized}, "b": {http.StatusUnauthorized}, "c": {http.StatusUnauthorized},
		}, nil)
		err := submitReplay(client, sessionCtx("s"), schemas.OpenAI, "gpt-4")
		if err == nil || !slices.Equal(*hits, []string{"a", "b", "c"}) {
			t.Fatalf("attempts=%v error=%v", *hits, err)
		}
		requireSessionState(t, client.kvStore, "s", SessionStateKindKey, schemas.OpenAI, "gpt-4", "key-a")
	})
}

func TestSessionStoredContinuation(t *testing.T) {
	for name, params := range map[string]*schemas.ResponsesParameters{
		"previous":     {PreviousResponseID: schemas.Ptr("resp_stored")},
		"conversation": {Conversation: &schemas.ResponsesResponseConversation{ResponsesResponseConversationStr: schemas.Ptr("conv_stored")}},
	} {
		t.Run(name, func(t *testing.T) {
			u := newScenarioUpstream(t)
			kv := newMockKVStore()
			router := &scenarioRouter{route: chainOf(provA, provB)}
			account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{
				provA: {scenarioKey("a", 1)}, provB: {scenarioKey("b", 1)},
			})
			client := scenarioClient(t, account, router, kv)
			ctx := sessionCtx("s")
			defer ctx.Cancel()
			served, err := scenarioChat(client, ctx, "", "m")
			requireServed(t, served, err, provA)
			router.setRoute(chainOf(provB, provA))
			u.reply("sk-a", scenarioReply{status: http.StatusTooManyRequests, body: azureRateLimitBody, header: map[string]string{"Retry-After": "60"}})
			for _, stream := range []bool{false, true} {
				u.clearHits()
				req := scenarioRequest("", "m", nil).ToResponsesRequest()
				req.Params = params
				if stream {
					_, err = client.ResponsesStreamRequest(ctx, req)
				} else {
					_, err = client.ResponsesRequest(ctx, req)
				}
				requireStatus(t, err, http.StatusTooManyRequests, "")
				requireHits(t, u, map[string]int{"sk-a": 1, "sk-b": 0})
				requireSessionState(t, kv, "s", SessionStateKindRoute, "", "m", "prov-a/m")
				requireSessionState(t, kv, "s", SessionStateKindKey, provA, "m", "a")
			}
			// A missing placement is not evidence that B can serve the reference.
			router.setRoute(chainOf(provB))
			u.clearHits()
			req := scenarioRequest("", "m", nil).ToResponsesRequest()
			req.Params = params
			_, err = client.ResponsesRequest(ctx, req)
			requireStatus(t, err, http.StatusBadRequest, "")
			requireHits(t, u, map[string]int{"sk-a": 0, "sk-b": 0})
			// No stale constraint on the next self-contained request using ctx.
			served, err = scenarioChat(client, ctx, "", "m")
			requireServed(t, served, err, provB)
			requireHits(t, u, map[string]int{"sk-a": 0, "sk-b": 1})
		})
	}
}

func TestSessionLocalAnswersDoNotBind(t *testing.T) {
	for _, stream := range []bool{false, true} {
		u := newScenarioUpstream(t)
		kv := newMockKVStore()
		router := &scenarioRouter{route: chainOf(provB, provA)}
		account := scenarioAccount(u, map[schemas.ModelProvider][]schemas.Key{
			provA: {scenarioKey("a", 1)}, provB: {scenarioKey("b", 1)},
		})
		client, err := Init(context.Background(), schemas.BifrostConfig{
			Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError),
			LLMPlugins: []schemas.LLMPlugin{router, &fallbackAnsweringPlugin{answers: provB}},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Shutdown)
		ctx := sessionCtx("branch")
		t.Cleanup(ctx.Cancel)
		run := func() {
			t.Helper()
			req := scenarioRequest("", "m", nil)
			if stream {
				chunks, e := client.ChatCompletionStreamRequest(ctx, req)
				if e != nil {
					t.Fatal(e)
				}
				drainChatStream(chunks)
			} else if _, e := client.ChatCompletionRequest(ctx, req); e != nil {
				t.Fatal(e)
			}
		}
		run() // B answers locally, no placement.
		requireSessionState(t, kv, "branch", SessionStateKindRoute, "", "m", "")
		requireHits(t, u, map[string]int{"sk-a": 0, "sk-b": 0})
		router.setRoute(chainOf(provA, provB))
		run() // A actually serves on the same context.
		key := SessionStateKey(ctx, SessionStateKindRoute, "", "m")
		_, version, _ := kv.GetWithVersion(key)
		requireSessionState(t, kv, "branch", SessionStateKindRoute, "", "m", "prov-a/m")
		u.reply("sk-a", scenarioReply{status: http.StatusTooManyRequests, body: azureRateLimitBody, header: map[string]string{"Retry-After": "60"}})
		run() // B answers the fallback locally, leaving A's binding untouched.
		requireHits(t, u, map[string]int{"sk-a": 2, "sk-b": 0})
		if _, after, _ := kv.GetWithVersion(key); after != version {
			t.Fatalf("local fallback moved or refreshed the session, stream=%t", stream)
		}
	}
}
