package gemini

import (
	"context"
	"strings"
	"testing"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
)

func TestNativeRequestAffinity(t *testing.T) {
	for _, tc := range []struct {
		name, kind, body string
		want             schemas.RequestAffinity
	}{
		{"plain history", "generation", `{"contents":[{"role":"model","parts":[{"text":"history"}]},{"role":"user","parts":[{"text":"continue"}]}]}`, schemas.RequestAffinityPortable},
		{"stored search", "generation", `{"contents":[{"parts":[{"text":"hi"}]}],"tools":[{"fileSearch":{"fileSearchStoreNames":["fileSearchStores/private"]}}]}`, schemas.RequestAffinityRequired},
		{"stored search snake", "generation", `{"tools":[{"file_search":{"file_search_store_names":["fileSearchStores/private"]}}]}`, schemas.RequestAffinityRequired},
		{"unknown tool", "generation", `{"tools":[{"newTool":{"resource":"stored"}}]}`, schemas.RequestAffinityRequired},

		{"maps secret", "generation", `{"tools":[{"googleMaps":{"authConfig":{"httpBasicAuthConfig":{"credentialSecret":"projects/p/secrets/key/versions/1"}}}}]}`, schemas.RequestAffinityRequired},
		{"maps service account", "generation", `{"tools":[{"googleMaps":{"authConfig":{"googleServiceAccountConfig":{"serviceAccount":"maps@project.iam.gserviceaccount.com"}}}}]}`, schemas.RequestAffinityRequired},
		{"maps oauth service account", "generation", `{"tools":[{"googleMaps":{"authConfig":{"oauthConfig":{"serviceAccount":"maps@project.iam.gserviceaccount.com"}}}}]}`, schemas.RequestAffinityRequired},
		{"maps oidc service account", "generation", `{"tools":[{"googleMaps":{"authConfig":{"oidcConfig":{"serviceAccount":"maps@project.iam.gserviceaccount.com"}}}}]}`, schemas.RequestAffinityRequired},
		{"maps inline key", "generation", `{"tools":[{"googleMaps":{"authConfig":{"apiKeyConfig":{"apiKeyString":"inline"}}}}]}`, schemas.RequestAffinityPortable},
		{"maps inline oauth", "generation", `{"tools":[{"googleMaps":{"authConfig":{"oauthConfig":{"accessToken":"inline"}}}}]}`, schemas.RequestAffinityPortable},
		{"maps inline oidc", "generation", `{"tools":[{"googleMaps":{"authConfig":{"oidcConfig":{"idToken":"inline"}}}}]}`, schemas.RequestAffinityPortable},
		{"maps empty credential", "generation", `{"tools":[{"googleMaps":{"authConfig":{"httpBasicAuthConfig":{"credentialSecret":""}}}}]}`, schemas.RequestAffinityPortable},
		{"public search", "generation", `{"tools":[{"googleSearch":{}}]}`, schemas.RequestAffinityPortable},
		{"canonical empty signature", "generation", `{"contents":[{"parts":[{"text":"hi","thoughtSignature":"","thought_signature":"c2ln"}]}]}`, schemas.RequestAffinityPortable},
		{"canonical signature", "generation", `{"contents":[{"parts":[{"text":"hi","thoughtSignature":"c2ln","thought_signature":""}]}]}`, schemas.RequestAffinityRequired},
		{"nested snake file", "generation", `{"contents":[{"parts":[{"function_response":{"parts":[{"file_data":{"file_uri":"files/stored"}}]}}]}]}`, schemas.RequestAffinityRequired},
		{"session hint", "generation", `{"contents":[{"parts":[{"text":"hi"}]}],"session_id":"hint"}`, schemas.RequestAffinityPortable},
		{"public media", "generation", `{"contents":[{"parts":[{"fileData":{"fileUri":"https://example.com/image.png"}}]}]}`, schemas.RequestAffinityPortable},
		{"system signature", "generation", `{"system_instruction":{"parts":[{"text":"history","thought_signature":"c2ln"}]}}`, schemas.RequestAffinityRequired},
		{"canonical empty signature", "generation", `{"contents":[{"parts":[{"text":"hi","thoughtSignature":"","thought_signature":"c2ln"}]}]}`, schemas.RequestAffinityPortable},
		{"snake native tool replay", "generation", `{"contents":[{"parts":[{"tool_call":{"id":"call","tool_type":"GOOGLE_SEARCH_WEB"}}]}]}`, schemas.RequestAffinityRequired},
		{"snake nested stored file", "generation", `{"contents":[{"parts":[{"function_response":{"parts":[{"file_data":{"file_uri":"files/stored"}}]}}]}]}`, schemas.RequestAffinityRequired},
		{"nested stored file", "generation", `{"contents":[{"parts":[{"functionResponse":{"parts":[{"fileData":{"fileUri":"files/stored"}}]}}]}]}`, schemas.RequestAffinityRequired},
		{"nested signature", "generation", `{"contents":[{"parts":[{"functionResponse":{"parts":[{"inlineData":{"mimeType":"image/png","data":"aW1n"},"thoughtSignature":"c2ln"}]}}]}]}`, schemas.RequestAffinityRequired},
		{"native tool replay", "generation", `{"contents":[{"parts":[{"toolCall":{"id":"call","toolType":"GOOGLE_SEARCH_WEB"}}]}]}`, schemas.RequestAffinityRequired},
		{"plain tool data", "generation", `{"contents":[{"parts":[{"functionCall":{"id":"call","name":"read","args":{"text":"files/not-a-resource"}}},{"functionResponse":{"id":"call","name":"read","response":{"text":"files/not-a-resource"}}}]}]}`, schemas.RequestAffinityPortable},
		{"cached content", "generation", `{"cached_content":"cachedContents/stored"}`, schemas.RequestAffinityRequired},
		{"continuation", "generation", `{"continuation_token":"opaque"}`, schemas.RequestAffinityRequired},
		{"count envelope", "count", `{"generateContentRequest":{"contents":[{"parts":[{"fileData":{"fileUri":"gs://bucket/file"}}]}]}}`, schemas.RequestAffinityRequired},
		{"count flat", "count", `{"contents":[{"parts":[{"text":"hi"}]}]}`, schemas.RequestAffinityPortable},
		{"plain interaction", "interaction", `{"model":"gemini","input":"hi"}`, schemas.RequestAffinityPortable},
		{"interaction cached content", "interaction", `{"model":"gemini","input":"hi","cached_content":"cachedContents/stored"}`, schemas.RequestAffinityRequired},
		{"interaction cached continuation", "interaction", `{"model":"gemini","input":"hi","previous_interaction_id":"stored","cached_content":"cachedContents/stored"}`, schemas.RequestAffinityRequired},
		{"interaction empty cached content", "interaction", `{"model":"gemini","input":"hi","cached_content":""}`, schemas.RequestAffinityPortable},
		{"readable interaction", "interaction", `{"model":"gemini","input":"hi","previous_interaction_id":"stored"}`, schemas.RequestAffinityContinuation},
		{"interaction environment", "interaction", `{"model":"gemini","input":"hi","previous_interaction_id":"stored","environment":"env-stored"}`, schemas.RequestAffinityRequired},
		{"interaction environment id", "interaction", `{"model":"gemini","input":"hi","environment_id":"env-stored"}`, schemas.RequestAffinityRequired},
		{"interaction signature", "interaction", `{"model":"gemini","previous_interaction_id":"stored","input":[{"type":"thought","signature":"opaque","summary":[{"type":"text","text":"reason"}]}]}`, schemas.RequestAffinityRequired},
		{"interaction file", "interaction", `{"model":"gemini","previous_interaction_id":"stored","input":[{"type":"image","uri":"files/stored"}]}`, schemas.RequestAffinityRequired},
		{"interaction public image", "interaction", `{"model":"gemini","input":[{"type":"image","uri":"https://example.com/image.png"}]}`, schemas.RequestAffinityPortable},
		{"unknown native step", "interaction", `{"model":"gemini","input":[{"type":"new_native_state","id":"opaque"}]}`, schemas.RequestAffinityRequired},
		{"plain video", "video", `{"instances":[{"prompt":"draw"}]}`, schemas.RequestAffinityPortable},
		{"video second reference", "video", `{"instances":[{"prompt":"draw","referenceImages":[{"image":{"bytesBase64Encoded":"aW1n"}},{"image":{"gcsUri":"gs://bucket/reference.png"}}]}]}`, schemas.RequestAffinityRequired},
		{"video last frame", "video", `{"instances":[{"prompt":"draw"}],"parameters":{"lastFrame":{"fileData":{"fileUri":"files/frame"}}}}`, schemas.RequestAffinityRequired},
		{"video stored output", "video", `{"instances":[{"prompt":"draw"}],"parameters":{"storageURI":"gs://bucket/output"}}`, schemas.RequestAffinityRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var request interface {
				RequestAffinity() schemas.RequestAffinity
			}
			switch tc.kind {
			case "generation":
				request = &GeminiGenerationRequest{}
			case "count":
				request = &GeminiCountTokensRequest{}
			case "interaction":
				request = &GeminiInteractionsRequest{}
			case "video":
				request = &GeminiVideoGenerationRequest{}
			}
			if err := sonic.Unmarshal([]byte(tc.body), request); err != nil {
				t.Fatal(err)
			}
			if got := request.RequestAffinity(); got != tc.want {
				t.Fatalf("RequestAffinity = %v, want %v", got, tc.want)
			}
		})
	}
}

func BenchmarkNativeRequestAffinity(b *testing.B) {
	for _, tc := range []struct {
		name    string
		request interface {
			RequestAffinity() schemas.RequestAffinity
		}
	}{
		{"maps inline", &GeminiGenerationRequest{Tools: []Tool{{GoogleMaps: &GoogleMaps{AuthConfig: &AuthConfig{OauthConfig: &AuthConfigOauthConfig{AccessToken: "inline"}}}}}}},
		{"maps stored", &GeminiGenerationRequest{Tools: []Tool{{GoogleMaps: &GoogleMaps{AuthConfig: &AuthConfig{HTTPBasicAuthConfig: &AuthConfigHTTPBasicAuthConfig{CredentialSecret: "projects/p/secrets/key/versions/1"}}}}}}},
		{"large text", &GeminiGenerationRequest{Contents: []Content{{Parts: []*Part{{Text: strings.Repeat("x", 64<<10)}}}}}},
		{"continuation", &GeminiInteractionsRequest{PreviousInteractionID: schemas.Ptr("stored"), Input: &GeminiInteractionsInput{Text: schemas.Ptr("continue")}}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				tc.request.RequestAffinity()
			}
		})
	}
}

// TestInteractionsContinuationMatches covers the native input union and the
// forwarding switches that decide which representation a placement read covers.
func TestInteractionsContinuationMatches(t *testing.T) {
	for _, tc := range []struct {
		name, body                            string
		typed, otherHistory, required, reader bool
		want                                  bool
	}{
		{name: "string", body: `{"input":"continue","previous_interaction_id":"stored"}`, want: true},
		{name: "object", body: `{"input":{"type":"text","text":"continue"},"previous_interaction_id":"stored"}`, want: true},
		{name: "nested array", body: `{"input":[{"type":"user_input","content":[{"type":"text","text":"continue"}]}],"previous_interaction_id":"stored"}`, want: true},
		{name: "ordinary tool data", body: `{"input":[{"type":"function_call","name":"read","id":"call","arguments":{"cached_content":"a literal","future_state":{"id":"a literal"}}}],"previous_interaction_id":"stored"}`, want: true},
		{name: "unknown nested field", body: `{"input":[{"type":"user_input","content":[{"type":"text","text":"continue","future_state":"opaque"}]}],"previous_interaction_id":"stored"}`},
		{name: "unknown object field", body: `{"input":{"type":"text","text":"continue","future_state":"opaque"},"previous_interaction_id":"stored"}`},
		{name: "case variant", body: `{"input":"continue","previous_interaction_id":"stored","Previous_Interaction_ID":"other"}`},
		{name: "malformed body", body: `{"previous_interaction_id":`},
		{name: "empty raw body"},
		{name: "inactive raw body", body: `{"previous_interaction_id":"other"}`, typed: true, want: true},
		{name: "other recorded parent", body: `{"input":"continue","previous_interaction_id":"stored"}`, otherHistory: true},
		{name: "required history", body: `{"input":"continue","previous_interaction_id":"stored"}`, required: true},
		{name: "unread body reader", body: `{"input":"continue","previous_interaction_id":"stored"}`, reader: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			defer ctx.Cancel()
			ctx.SetValue(schemas.BifrostContextKeyUseRawRequestBody, !tc.typed)
			if tc.otherHistory {
				ctx.RequireRequestContinuation("other")
			}
			if tc.required {
				ctx.RequireRequestAffinity()
			}
			reader := strings.NewReader(tc.body)
			if tc.reader {
				ctx.SetValue(schemas.BifrostContextKeyLargePayloadMode, true)
				ctx.SetValue(schemas.BifrostContextKeyLargePayloadReader, reader)
			}
			request := &schemas.BifrostResponsesRequest{
				Model:          "gemini-3.8-flash",
				Params:         &schemas.ResponsesParameters{PreviousResponseID: schemas.Ptr("stored")},
				RawRequestBody: []byte(tc.body),
			}
			if got := InteractionsContinuationMatches(ctx, request); got != tc.want {
				t.Fatalf("placement covers dispatched body = %t, want %t", got, tc.want)
			}
			if reader.Len() != len(tc.body) || string(request.RawRequestBody) != tc.body {
				t.Fatal("placement inspection changed the forwarded body")
			}
		})
	}
}
