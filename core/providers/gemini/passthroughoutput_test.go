package gemini

import "testing"

func TestHasGeminiPassthroughOutput(t *testing.T) {
	for _, tc := range []struct {
		name, event string
		want        bool
	}{
		{"usage", `{"usageMetadata":{"totalTokenCount":4}}`, false},
		{"finish", `{"candidates":[{"finishReason":"STOP"}]}`, false},
		{"empty text", `{"candidates":[{"content":{"parts":[{"text":""}]}}]}`, false},
		{"text", `{"candidates":[{"content":{"parts":[{"text":"hello"}]}}]}`, true},
		{"later candidate", `{"candidates":[{"content":{"parts":[]}},{"content":{"parts":[{"text":"hello"}]}}]}`, true},
		{"audio", `{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"audio/pcm","data":"abc"}}]}}]}`, true},
		{"image", `{"candidates":[{"content":{"parts":[{"fileData":{"fileUri":"gs://bucket/output.png"}}]}}]}`, true},
		{"thought signature", `{"candidates":[{"content":{"parts":[{"thought":true,"thoughtSignature":"abc"}]}}]}`, true},
		{"function", `{"candidates":[{"content":{"parts":[{"functionCall":{"name":"weather","args":{}}}]}}]}`, true},
		{"created", `{"event_type":"interaction.created","interaction":{"id":"i"}}`, false},
		{"status", `{"event_type":"interaction.status_update","status":"in_progress"}`, false},
		{"empty step", `{"event_type":"step.start","step":{"type":"thought"}}`, false},
		{"step function", `{"event_type":"step.start","step":{"type":"function_call","name":"weather"}}`, true},
		{"step text", `{"event_type":"step.delta","delta":{"type":"text","text":"hello"}}`, true},
		{"legacy text", `{"event_type":"content.delta","delta":{"type":"text","text":"hello"}}`, true},
		{"step image", `{"event_type":"step.delta","delta":{"type":"image","data":"abc"}}`, true},
		{"step summary", `{"event_type":"step.delta","delta":{"type":"thought_summary","content":{"type":"text","text":"think"}}}`, true},
		{"empty summary", `{"event_type":"step.delta","delta":{"type":"thought_summary","content":{"type":"text","text":""}}}`, false},
		{"step args", `{"event_type":"step.delta","delta":{"type":"arguments_delta","arguments":"{"}}`, true},
		{"completed", `{"event_type":"interaction.completed","interaction":{"usage":{"total_tokens":4}}}`, false},
		{"unknown wrapper", `{"event_type":"future.event","candidates":[{"content":{"parts":[{"text":"metadata"}]}}]}`, false},
		{"unknown event", `{"event_type":"future.event","delta":{"type":"text","text":"metadata"}}`, false},
		{"unknown delta", `{"event_type":"step.delta","delta":{"type":"future","text":"metadata"}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasGeminiPassthroughOutput([]byte(tc.event)); got != tc.want {
				t.Fatalf("output=%v, want %v", got, tc.want)
			}
		})
	}
}
