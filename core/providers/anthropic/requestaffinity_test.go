package anthropic

import (
	"encoding/json"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
)

func TestAnthropicRequestAffinity(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want schemas.RequestAffinity
	}{
		{"plain text", `{"messages":[{"role":"user","content":"hello"}]}`, schemas.RequestAffinityPortable},
		{"cache hint", `{"messages":[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"ephemeral"}}]}]}`, schemas.RequestAffinityPortable},
		{"ordinary tool arguments", `{"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"call_1","name":"read","input":{"file_id":"local-name"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"done"}]}]}`, schemas.RequestAffinityPortable},
		{"inline image", `{"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aGVsbG8="}}]}]}`, schemas.RequestAffinityPortable},
		{"public image", `{"messages":[{"role":"user","content":[{"type":"image","source":{"type":"url","url":"https://example.com/image.png"}}]}]}`, schemas.RequestAffinityPortable},
		{"signed thinking", `{"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"thought","signature":"signed"}]}]}`, schemas.RequestAffinityRequired},
		{"redacted thinking", `{"messages":[{"role":"assistant","content":[{"type":"redacted_thinking","data":"encrypted"}]}]}`, schemas.RequestAffinityRequired},
		{"encrypted citation", `{"messages":[{"role":"assistant","content":[{"type":"text","text":"answer","citations":[{"type":"web_search_result_location","cited_text":"source","encrypted_index":"opaque","url":"https://example.com"}]}]}]}`, schemas.RequestAffinityRequired},
		{"stored citation", `{"messages":[{"role":"assistant","content":[{"type":"text","text":"answer","citations":[{"type":"char_location","cited_text":"source","file_id":"file_1"}]}]}]}`, schemas.RequestAffinityRequired},
		{"stored file", `{"messages":[{"role":"user","content":[{"type":"document","source":{"type":"file","file_id":"file_1"}}]}]}`, schemas.RequestAffinityRequired},
		{"stored URI", `{"messages":[{"role":"user","content":[{"type":"document","source":{"type":"url","url":"gs://bucket/document.pdf"}}]}]}`, schemas.RequestAffinityRequired},
		{"nested file", `{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":[{"type":"document","source":{"type":"file","file_id":"file_1"}}]}]}]}`, schemas.RequestAffinityRequired},
		{"opaque source content", `{"messages":[{"role":"user","content":[{"type":"document","source":{"type":"content","content":[{"type":"image","source":{"type":"file","file_id":"file_1"}}]}}]}]}`, schemas.RequestAffinityRequired},
		{"container", `{"container":"container_1","messages":[{"role":"user","content":"hello"}]}`, schemas.RequestAffinityRequired},
		{"fallback credit", `{"fallback_credit_token":"credit_1","messages":[{"role":"user","content":"hello"}]}`, schemas.RequestAffinityRequired},
		{"server tool caller", `{"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"call_1","name":"read","input":{},"caller":{"type":"code_execution_20260120","tool_id":"server_1"}}]}]}`, schemas.RequestAffinityRequired},
		{"server result", `{"messages":[{"role":"user","content":[{"type":"code_execution_tool_result","tool_use_id":"server_1","content":{"type":"encrypted_code_execution_result","encrypted_stdout":"opaque"}}]}]}`, schemas.RequestAffinityRequired},
		{"unknown content", `{"messages":[{"role":"user","content":[{"type":"future_native_state"}]}]}`, schemas.RequestAffinityRequired},
		{"unknown extension", `{"messages":[{"role":"user","content":"hello"}],"future_native_state":"opaque"}`, schemas.RequestAffinityRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var request AnthropicMessageRequest
			require.NoError(t, json.Unmarshal([]byte(tc.body), &request))
			require.Equal(t, tc.want, request.RequestAffinity())
		})
	}
}

func TestAnthropicTextRequestAffinity(t *testing.T) {
	request := &AnthropicTextRequest{Prompt: "hello"}
	require.Equal(t, schemas.RequestAffinityPortable, request.RequestAffinity())
	request.ExtraParams = map[string]interface{}{"future_native_state": "opaque"}
	require.Equal(t, schemas.RequestAffinityRequired, request.RequestAffinity())
}

func BenchmarkAnthropicRequestAffinity(b *testing.B) {
	request := &AnthropicMessageRequest{Messages: []AnthropicMessage{{Content: AnthropicContent{ContentStr: schemas.Ptr("hello")}}}}
	b.ReportAllocs()
	for b.Loop() {
		request.RequestAffinity()
	}
}
