package bedrock

import (
	"encoding/json"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
)

func TestBedrockConverseRequestAffinity(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want schemas.RequestAffinity
	}{
		{"plain text", `{"messages":[{"role":"user","content":[{"text":"hello"}]}]}`, schemas.RequestAffinityPortable},
		{"cache hint", `{"messages":[{"role":"user","content":[{"text":"hello"},{"cachePoint":{"type":"default"}}]}]}`, schemas.RequestAffinityPortable},
		{"tool arguments and result", `{"messages":[{"role":"assistant","content":[{"toolUse":{"toolUseId":"call_1","name":"read","input":{"file_id":"local-name"}}}]},{"role":"user","content":[{"toolResult":{"toolUseId":"call_1","content":[{"json":{"file_id":"local-name"}}]}}]}]}`, schemas.RequestAffinityPortable},
		{"inline image", `{"messages":[{"role":"user","content":[{"image":{"format":"png","source":{"bytes":"aGVsbG8="}}}]}]}`, schemas.RequestAffinityPortable},
		{"inline document", `{"messages":[{"role":"user","content":[{"document":{"format":"txt","name":"note","source":{"text":"hello"}}}]}]}`, schemas.RequestAffinityPortable},
		{"inline video", `{"messages":[{"role":"user","content":[{"video":{"format":"mp4","source":{"bytes":"aGVsbG8="}}}]}]}`, schemas.RequestAffinityPortable},
		{"S3 image", `{"messages":[{"role":"user","content":[{"image":{"format":"png","source":{"s3Location":{"uri":"s3://bucket/image.png"}}}}]}]}`, schemas.RequestAffinityRequired},
		{"S3 document", `{"messages":[{"role":"user","content":[{"document":{"format":"pdf","name":"note","source":{"s3Location":{"uri":"s3://bucket/document.pdf"}}}}]}]}`, schemas.RequestAffinityRequired},
		{"S3 video", `{"messages":[{"role":"user","content":[{"video":{"format":"mp4","source":{"s3Location":{"uri":"s3://bucket/video.mp4"}}}}]}]}`, schemas.RequestAffinityRequired},
		{"nested S3 video", `{"messages":[{"role":"user","content":[{"toolResult":{"toolUseId":"call_1","content":[{"video":{"format":"mp4","source":{"s3Location":{"uri":"s3://bucket/video.mp4"}}}}]}}]}]}`, schemas.RequestAffinityRequired},
		{"signed reasoning", `{"messages":[{"role":"assistant","content":[{"reasoningContent":{"reasoningText":{"text":"thought","signature":"opaque"}}}]}]}`, schemas.RequestAffinityRequired},
		{"redacted reasoning", `{"messages":[{"role":"assistant","content":[{"reasoningContent":{"redactedContent":"opaque"}}]}]}`, schemas.RequestAffinityRequired},
		{"guardrail resource", `{"guardrailConfig":{"guardrailIdentifier":"guardrail_1","guardrailVersion":"1"},"messages":[{"role":"user","content":[{"text":"hello"}]}]}`, schemas.RequestAffinityRequired},
		{"native extension", `{"additionalModelRequestFields":{"future_native_state":"opaque"},"messages":[{"role":"user","content":[{"text":"hello"}]}]}`, schemas.RequestAffinityRequired},
		{"unrepresented document source", `{"messages":[{"role":"user","content":[{"document":{"format":"pdf","name":"note","source":{"content":[{"text":"native document"}]}}}]}]}`, schemas.RequestAffinityRequired},
		{"unknown image source", `{"messages":[{"role":"user","content":[{"image":{"format":"png","source":{}}}]}]}`, schemas.RequestAffinityRequired},
		{"unknown video source", `{"messages":[{"role":"user","content":[{"video":{"format":"mp4","source":{}}}]}]}`, schemas.RequestAffinityRequired},
		{"unknown reasoning", `{"messages":[{"role":"assistant","content":[{"reasoningContent":{}}]}]}`, schemas.RequestAffinityRequired},
		{"unknown content", `{"messages":[{"role":"user","content":[{"futureNativeState":"opaque"}]}]}`, schemas.RequestAffinityRequired},
		{"unknown extension", `{"messages":[{"role":"user","content":[{"text":"hello"}]}],"future_native_state":"opaque"}`, schemas.RequestAffinityRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var request BedrockConverseRequest
			require.NoError(t, json.Unmarshal([]byte(tc.body), &request))
			require.Equal(t, tc.want, request.RequestAffinity())
		})
	}
}

func BenchmarkBedrockConverseRequestAffinity(b *testing.B) {
	request := &BedrockConverseRequest{Messages: []BedrockMessage{{Content: []BedrockContentBlock{{Text: schemas.Ptr("hello")}}}}}
	b.ReportAllocs()
	for b.Loop() {
		request.RequestAffinity()
	}
}
