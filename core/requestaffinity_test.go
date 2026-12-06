package bifrost

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/providers/byteplus"
	"github.com/maximhq/bifrost/core/providers/gemini"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestRequestRequiresAffinityVideoResources(t *testing.T) {
	const stored = "gs://bucket/reference.png"
	const inline = "aW1hZ2U="
	for _, tc := range []struct {
		name, path, value string
		extra             map[string]any
		required          bool
	}{
		{"last frame map", "instances.0.lastFrame.gcsUri", stored, map[string]any{"lastFrame": map[string]any{"gcsUri": stored}}, true},
		{"last frame value", "instances.0.lastFrame.gcsUri", stored, map[string]any{"lastFrame": gemini.VideoImageData{GCSURI: schemas.Ptr(stored)}}, true},
		{"last frame pointer", "instances.0.lastFrame.gcsUri", stored, map[string]any{"lastFrame": &gemini.VideoImageData{GCSURI: schemas.Ptr(stored)}}, true},
		{"last frame file", "instances.0.lastFrame.fileData.fileUri", stored, map[string]any{"lastFrame": map[string]any{"fileData": map[string]any{"fileUri": stored}}}, true},
		{"reference images map", "instances.0.referenceImages.1.image.gcsUri", stored, map[string]any{"referenceImages": []any{map[string]any{"image": map[string]any{"bytesBase64Encoded": inline}}, map[string]any{"image": map[string]any{"gcsUri": stored}}}}, true},
		{"reference images maps", "instances.0.referenceImages.0.image.fileData.fileUri", stored, map[string]any{"referenceImages": []map[string]any{{"image": map[string]any{"fileData": map[string]any{"fileUri": stored}}}}}, true},
		{"reference images typed", "instances.0.referenceImages.0.image.fileData.fileUri", stored, map[string]any{"referenceImages": []gemini.VideoReferenceImage{{Image: gemini.VideoImageData{FileData: &gemini.FileData{FileURI: stored}}}}}, true},
		{"stored output", "parameters.storageURI", "gs://bucket/output", map[string]any{"storageURI": "gs://bucket/output"}, true},
		{"inline last frame", "instances.0.lastFrame.bytesBase64Encoded", inline, map[string]any{"lastFrame": map[string]any{"bytesBase64Encoded": inline}}, false},
		{"inline typed references", "instances.0.referenceImages.0.image.bytesBase64Encoded", inline, map[string]any{"referenceImages": []gemini.VideoReferenceImage{{Image: gemini.VideoImageData{BytesBase64Encoded: schemas.Ptr(inline)}}}}, false},
		{"public last frame", "instances.0.lastFrame.fileData.fileUri", "https://example.com/image.png", map[string]any{"lastFrame": &gemini.VideoImageData{FileData: &gemini.FileData{FileURI: "https://example.com/image.png"}}}, false},
		{"empty optional fields", "", "", map[string]any{"lastFrame": (*gemini.VideoImageData)(nil), "referenceImages": []gemini.VideoReferenceImage(nil), "storageURI": ""}, false},
		{"unclassified encoded reference", "instances.0.lastFrame.gcsUri", stored, map[string]any{"lastFrame": json.RawMessage(`{"gcsUri":"gs://bucket/reference.png"}`)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := &schemas.BifrostVideoGenerationRequest{Provider: schemas.Gemini, Model: "veo-3.1-generate-preview",
				Input:  &schemas.VideoGenerationInput{Prompt: "Animate the reference"},
				Params: &schemas.VideoGenerationParameters{ExtraParams: tc.extra}}
			assert.Equal(t, tc.required, RequestRequiresAffinity(nil, &schemas.BifrostRequest{RequestType: schemas.VideoGenerationRequest, VideoGenerationRequest: request}))
			wire, err := gemini.ToGeminiVideoGenerationRequest(request)
			require.NoError(t, err)
			body, err := json.Marshal(wire)
			require.NoError(t, err)
			if tc.path != "" {
				assert.Equal(t, tc.value, gjson.GetBytes(body, tc.path).String(), "the classifier must inspect the resource sent to the provider")
			}
		})
	}
}

func TestRequestRequiresAffinityBytePlusResources(t *testing.T) {
	for _, uri := range []string{"asset://private-reference", "https://example.com/reference.png"} {
		for _, field := range []string{"input_reference", "video_uri", "last_frame", "reference_images", "reference_videos", "reference_audios"} {
			t.Run(field+"/"+uri, func(t *testing.T) {
				request := &schemas.BifrostVideoGenerationRequest{Provider: schemas.BytePlus, Model: "seedance-2-0",
					Input:  &schemas.VideoGenerationInput{Prompt: "Animate"},
					Params: &schemas.VideoGenerationParameters{ExtraParams: map[string]any{}}}
				switch field {
				case "input_reference":
					request.Input.InputReference = &uri
				case "video_uri":
					request.Input.VideoURI = &uri
				case "last_frame":
					request.Params.ExtraParams[field] = uri
				default:
					request.Params.ExtraParams[field] = []string{uri}
				}
				assert.Equal(t, strings.HasPrefix(uri, "asset://"), RequestRequiresAffinity(nil, &schemas.BifrostRequest{RequestType: schemas.VideoGenerationRequest, VideoGenerationRequest: request}))
				wire, err := byteplus.ToBytePlusVideoGenerationRequest(request)
				require.NoError(t, err)
				body, err := json.Marshal(wire)
				require.NoError(t, err)
				assert.Contains(t, string(body), uri, "the native request retains the referenced resource")
			})
		}
	}
}

func TestRequestRequiresAffinityDecisionParts(t *testing.T) {
	stored := schemas.DecisionInputContent{Parts: []schemas.DecisionInputPart{{Type: "input_file", URL: schemas.Ptr("gs://bucket/evidence.pdf"), MimeType: schemas.Ptr("application/pdf")}}}
	portable := schemas.DecisionInputContent{Parts: []schemas.DecisionInputPart{{Type: "input_text", Text: schemas.NewDecisionText("continue")}}}
	for _, tc := range []struct {
		name            string
		content, output schemas.DecisionInputContent
		required        bool
	}{
		{"content resource with portable output", stored, portable, true},
		{"output resource with portable content", portable, stored, true},
		{"both portable", portable, portable, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := &schemas.BifrostDecisionRequest{Provider: schemas.Gemini, Model: "gemini-3.6-flash",
				Input:     schemas.DecisionInput{Messages: []schemas.DecisionInputMessage{{Role: "user", Content: tc.content, Output: &tc.output}}},
				Questions: []schemas.DecisionQuestion{{Type: schemas.DecisionTypePredicate, Instructions: schemas.NewDecisionText("Does the evidence answer the question?")}}}
			assert.Equal(t, tc.required, RequestRequiresAffinity(nil, &schemas.BifrostRequest{RequestType: schemas.DecisionRequest, DecisionRequest: request}))
			if tc.name == "content resource with portable output" {
				wire, err := gemini.ToGeminiDecisionRequest(request)
				require.NoError(t, err)
				body, err := json.Marshal(wire)
				require.NoError(t, err)
				assert.Contains(t, string(body), "gs://bucket/evidence.pdf", "an output field does not remove message content from native dispatch")
			}
		})
	}
}

func TestRequestRequiresAffinityLatch(t *testing.T) {
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()
	request := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{}}}
	require.False(t, requestRequiresAffinity(ctx, request))
	request.ResponsesRequest.Params.PreviousResponseID = schemas.Ptr("stored")
	require.True(t, RequestRequiresAffinity(ctx, request))
	require.Nil(t, ctx.Value(requestAffinityRequiredKey), "public classification must remain pure")
	require.True(t, requestRequiresAffinity(ctx, request))
	request.ResponsesRequest.Params.PreviousResponseID = nil
	assert.False(t, RequestRequiresAffinity(ctx, request), "the repaired request alone has no stored reference")
	assert.True(t, requestRequiresAffinity(ctx, request), "repairing or replacing the request cannot erase the original placement requirement")
	assert.True(t, requestRequiresAffinity(ctx, nil), "a hook's short circuit retains the original requirement")
}

func BenchmarkRequestAffinityVideoResources(b *testing.B) {
	for _, tc := range []struct {
		name  string
		extra map[string]any
	}{
		{"plain", nil},
		{"inline", map[string]any{"lastFrame": map[string]any{"bytesBase64Encoded": strings.Repeat("x", 64<<10)}}},
		{"stored", map[string]any{"referenceImages": []gemini.VideoReferenceImage{{Image: gemini.VideoImageData{GCSURI: schemas.Ptr("gs://bucket/image.png")}}}}},
	} {
		request := &schemas.BifrostRequest{RequestType: schemas.VideoGenerationRequest, VideoGenerationRequest: &schemas.BifrostVideoGenerationRequest{Input: &schemas.VideoGenerationInput{Prompt: "Animate"}, Params: &schemas.VideoGenerationParameters{ExtraParams: tc.extra}}}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				RequestRequiresAffinity(nil, request)
			}
		})
	}
}

func TestRequestRequiresAffinityGoogleMaps(t *testing.T) {
	for _, tc := range []struct {
		name, auth string
		required   bool
	}{
		{"secret", `{"httpBasicAuthConfig":{"credentialSecret":"projects/p/secrets/key/versions/1"}}`, true},
		{"service account", `{"googleServiceAccountConfig":{"serviceAccount":"maps@project.iam.gserviceaccount.com"}}`, true},
		{"oauth service account", `{"oauthConfig":{"serviceAccount":"maps@project.iam.gserviceaccount.com"}}`, true},
		{"oidc service account", `{"oidcConfig":{"serviceAccount":"maps@project.iam.gserviceaccount.com"}}`, true},
		{"inline api key", `{"apiKeyConfig":{"apiKeyString":"inline"}}`, false},
		{"inline access token", `{"oauthConfig":{"accessToken":"inline"}}`, false},
		{"inline id token", `{"oidcConfig":{"idToken":"inline"}}`, false},
		{"empty secret", `{"httpBasicAuthConfig":{"credentialSecret":""}}`, false},
	} {
		for _, provider := range []schemas.ModelProvider{schemas.Gemini, schemas.Vertex} {
			t.Run(string(provider)+"/"+tc.name, func(t *testing.T) {
				var native gemini.GeminiGenerationRequest
				require.NoError(t, json.Unmarshal([]byte(`{"contents":[{"role":"user","parts":[{"text":"Find a cafe"}]}],"tools":[{"googleMaps":{"authConfig":`+tc.auth+`}}]}`), &native))
				native.Model = string(provider) + "/gemini-3.6-flash"
				ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
				defer ctx.Cancel()
				request := native.ToBifrostResponsesRequest(ctx)
				assert.Equal(t, tc.required, RequestRequiresAffinity(ctx, &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: request}), "normalized native tools retain their placement requirement")
				wire, err := gemini.ToGeminiResponsesRequest(ctx, request)
				require.NoError(t, err)
				body, err := json.Marshal(wire)
				require.NoError(t, err)
				assert.JSONEq(t, tc.auth, gjson.GetBytes(body, "tools.0.googleMaps.authConfig").Raw, "the native credential source must survive conversion")
			})
		}
	}
}

func TestRequestRequiresAffinityMessageThread(t *testing.T) {
	for name, extra := range map[string]map[string]any{
		"continue":       {"thread": map[string]any{"type": "continue", "previous_message_id": "msg_stored"}},
		"reference":      {"thread": map[string]any{"previous_message_id": "msg_stored"}},
		"string map":     {"thread": map[string]string{"type": "continue", "previous_message_id": "msg_stored"}},
		"unknown thread": {"thread": map[string]any{"type": "future", "state": "opaque"}},
		"raw thread":     {"thread": json.RawMessage(`{"type":"continue","previous_message_id":"msg_stored"}`)},
	} {
		for _, kind := range []string{"chat", "responses", "compaction"} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				req := &schemas.BifrostRequest{}
				switch kind {
				case "chat":
					req.ChatRequest = &schemas.BifrostChatRequest{Params: &schemas.ChatParameters{ExtraParams: extra}}
				case "responses":
					req.ResponsesRequest = &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{ExtraParams: extra}}
				default:
					req.CompactionRequest = &schemas.BifrostCompactionRequest{ExtraParams: extra}
				}
				if !RequestRequiresAffinity(nil, req) {
					t.Fatal("a stored message thread was classified as portable")
				}
			})
		}
	}
	for name, extra := range map[string]map[string]any{
		"new thread":            {"thread": map[string]any{"type": "create"}},
		"new thread string map": {"thread": map[string]string{"type": "create"}},
		"no thread":             {"thread": nil},
		"empty thread":          {"thread": map[string]any{}},
		"cache diagnostics":     {"diagnostics": map[string]any{"previous_message_id": "msg_fingerprint"}},
		"cache hints":           {"cache_control": map[string]any{"type": "ephemeral"}, "prompt_cache_key": "cache-prefix"},
	} {
		t.Run(name, func(t *testing.T) {
			req := &schemas.BifrostRequest{ResponsesRequest: &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{ExtraParams: extra}}}
			if RequestRequiresAffinity(nil, req) {
				t.Fatal("a request without required stored state lost portable routing")
			}
		})
	}
}

func TestSessionMessageThreadKeepsItsCredential(t *testing.T) {
	for _, kind := range []string{"chat", "responses"} {
		for _, stream := range []bool{false, true} {
			for _, threadType := range []string{"create", "continue"} {
				t.Run(fmt.Sprintf("%s/stream=%v/%s", kind, stream, threadType), func(t *testing.T) {
					var mu sync.Mutex
					var used []string
					upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						var body map[string]json.RawMessage
						if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
							t.Errorf("decode provider request: %v", err)
						}
						var thread map[string]string
						if err := json.Unmarshal(body["thread"], &thread); err != nil {
							t.Errorf("thread did not reach provider egress: %v", err)
						}
						if thread["type"] != threadType || threadType == "continue" && thread["previous_message_id"] != "msg_stored" {
							t.Errorf("provider thread changed: %+v", thread)
						}
						mu.Lock()
						used = append(used, r.Header.Get("x-api-key"))
						mu.Unlock()
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusTooManyRequests)
						_, _ = w.Write([]byte(`{"type":"error","error":{"type":"rate_limit_error","message":"fixture rate limit"}}`))
					}))
					defer upstream.Close()
					account := NewMockAccount()
					account.AddProviderWithBaseURL(schemas.Anthropic, 1, 10, upstream.URL)
					account.configs[schemas.Anthropic].NetworkConfig.MaxRetries = 1
					account.configs[schemas.Anthropic].NetworkConfig.RetryBackoffInitial = time.Millisecond
					account.configs[schemas.Anthropic].NetworkConfig.RetryBackoffMax = time.Millisecond
					account.SetKeysForProvider(schemas.Anthropic, []schemas.Key{
						{ID: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1},
						{ID: "key-b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1},
					})
					kv := newMockKVStore()
					ctx := sessionCtx("thread")
					defer ctx.Cancel()
					ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, true)
					const model = "claude-3-5-haiku-20241022"
					_ = kv.SetWithTTL(SessionStateKey(ctx, SessionStateKindKey, "anthropic", model), "key-a", time.Hour)
					client, err := Init(context.Background(), schemas.BifrostConfig{
						Account: account, KVStore: kv, Logger: NewDefaultLogger(schemas.LogLevelError),
						KeySelector: func(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
							return keys[0], nil
						},
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(client.Shutdown)
					thread := map[string]any{"type": threadType}
					if threadType == "continue" {
						thread["previous_message_id"] = "msg_stored"
					}
					extra := map[string]any{"thread": thread}
					var bifrostErr *schemas.BifrostError
					if kind == "chat" {
						req := &schemas.BifrostChatRequest{Provider: schemas.Anthropic, Model: model,
							Params: &schemas.ChatParameters{ExtraParams: extra},
							Input:  []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("continue")}}},
						}
						if stream {
							_, bifrostErr = client.ChatCompletionStreamRequest(ctx, req)
						} else {
							_, bifrostErr = client.ChatCompletionRequest(ctx, req)
						}
					} else {
						req := &schemas.BifrostResponsesRequest{Provider: schemas.Anthropic, Model: model,
							Params: &schemas.ResponsesParameters{ExtraParams: extra},
							Input:  []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("continue")}}},
						}
						if stream {
							_, bifrostErr = client.ResponsesStreamRequest(ctx, req)
						} else {
							_, bifrostErr = client.ResponsesRequest(ctx, req)
						}
					}
					requireStatus(t, bifrostErr, http.StatusTooManyRequests, "")
					mu.Lock()
					defer mu.Unlock()
					want := []string{"sk-a", "sk-b"}
					if threadType == "continue" {
						want[1] = "sk-a"
					}
					if !slices.Equal(used, want) {
						t.Fatalf("provider credentials=%v, want %v", used, want)
					}
				})
			}
		}
	}
}
