package openai

import "testing"

func TestHasOpenAIPassthroughOutput(t *testing.T) {
	for _, tc := range []struct {
		name, event string
		want        bool
	}{
		{"created", `{"type":"response.created","response":{"id":"r"}}`, false},
		{"unknown", `{"type":"future.event","delta":"metadata"}`, false},
		{"role", `{"choices":[{"delta":{"role":"assistant","content":""}}]}`, false},
		{"finish", `{"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"total_tokens":1}}`, false},
		{"text", `{"choices":[{"delta":{"content":"hello"}}]}`, true},
		{"later choice", `{"choices":[{"delta":{}},{"delta":{"content":"hello"}}]}`, true},
		{"tool", `{"choices":[{"delta":{"tool_calls":[{"function":{"name":"weather"}}]}}]}`, true},
		{"tool metadata", `{"choices":[{"delta":{"tool_calls":[{"id":"call","type":"function"}]}}]}`, false},
		{"reasoning", `{"choices":[{"delta":{"reasoning_details":[{"text":"think"}]}}]}`, true},
		{"chat image", `{"choices":[{"delta":{"images":[{"image_url":{"url":"data:image/png;base64,abc"}}]}}]}`, true},
		{"chat audio", `{"choices":[{"delta":{"audio":{"data":"abc"}}}]}`, true},
		{"chat audio metadata", `{"choices":[{"delta":{"audio":{"id":"audio"}}}]}`, false},
		{"completion", `{"choices":[{"text":"hello"}]}`, true},
		{"response delta", `{"type":"response.output_text.delta","delta":"hello"}`, true},
		{"empty delta", `{"type":"response.output_text.delta","delta":""}`, false},
		{"argument delta", `{"type":"response.function_call_arguments.delta","delta":"{"}`, true},
		{"thinking start", `{"type":"response.output_item.added","item":{"type":"reasoning","summary":[]}}`, false},
		{"thinking", `{"type":"response.output_item.done","item":{"type":"reasoning","summary":[{"type":"summary_text","text":"think"}]}}`, true},
		{"content", `{"type":"response.content_part.done","part":{"type":"output_text","text":"hello"}}`, true},
		{"refusal", `{"type":"response.refusal.delta","delta":"no"}`, true},
		{"image metadata", `{"type":"response.image_generation_call.in_progress","item_id":"i"}`, false},
		{"partial image", `{"type":"response.image_generation_call.partial_image","partial_image_b64":"abc"}`, true},
		{"image item", `{"type":"response.output_item.done","item":{"type":"image_generation_call","result":"abc"}}`, true},
		{"image response", `{"type":"response.completed","response":{"output":[{"type":"image_generation_call","result":"abc"}]}}`, true},
		{"empty image", `{"type":"response.output_item.done","item":{"type":"image_generation_call","result":""}}`, false},
		{"usage", `{"type":"response.completed","response":{"usage":{"output_tokens":4}}}`, false},
		{"image endpoint", `{"type":"image_generation.completed","b64_json":"abc"}`, true},
		{"shell command", `{"type":"response.shell_call_command.added","command":"pwd"}`, true},
		{"shell command delta", `{"type":"response.shell_call_command.delta","delta":"pwd"}`, true},
		{"shell stdout", `{"type":"response.shell_call_output_content.delta","delta":{"stdout":"output"}}`, true},
		{"empty shell output", `{"type":"response.shell_call_output_content.delta","delta":{"stdout":"","stderr":""}}`, false},
		{"shell output done", `{"type":"response.shell_call_output_content.done","output":[{"stderr":"failure"}]}`, true},
		{"patch", `{"type":"response.apply_patch_call_operation_diff.done","diff":"+new"}`, true},
		{"audio transcript", `{"type":"response.audio.transcript.delta","delta":"hello"}`, true},
		{"speech", `{"type":"speech.audio.delta","audio":"abc"}`, true},
		{"transcription", `{"type":"transcript.text.delta","delta":"hello"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasOpenAIPassthroughOutput([]byte(tc.event)); got != tc.want {
				t.Fatalf("output=%v, want %v", got, tc.want)
			}
		})
	}
}
