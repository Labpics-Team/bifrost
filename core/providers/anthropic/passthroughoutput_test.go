package anthropic

import "testing"

func TestHasAnthropicPassthroughOutput(t *testing.T) {
	for _, tc := range []struct {
		name, event string
		want        bool
	}{
		{"ping", `{"type":"ping"}`, false},
		{"message", `{"type":"message_start","message":{"id":"m","usage":{"output_tokens":1}}}`, false},
		{"usage", `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":4}}`, false},
		{"empty block", `{"type":"content_block_start","content_block":{"type":"text","text":""}}`, false},
		{"text", `{"type":"content_block_delta","delta":{"type":"text_delta","text":"hello"}}`, true},
		{"thinking", `{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"think"}}`, true},
		{"empty thinking", `{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":""}}`, false},
		{"signature", `{"type":"content_block_delta","delta":{"type":"signature_delta","signature":"abc"}}`, true},
		{"redacted thinking", `{"type":"content_block_start","content_block":{"type":"redacted_thinking","data":"abc"}}`, true},
		{"tool", `{"type":"content_block_start","content_block":{"type":"tool_use","id":"t","name":"weather","input":{}}}`, true},
		{"argument", `{"type":"content_block_delta","delta":{"type":"input_json_delta","partial_json":"{"}}`, true},
		{"legacy", `{"completion":"hello"}`, true},
		{"unknown event", `{"type":"future.event","delta":{"type":"text_delta","text":"metadata"}}`, false},
		{"unknown delta", `{"type":"content_block_delta","delta":{"type":"future","text":"metadata"}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasAnthropicPassthroughOutput([]byte(tc.event)); got != tc.want {
				t.Fatalf("output=%v, want %v", got, tc.want)
			}
		})
	}
}
