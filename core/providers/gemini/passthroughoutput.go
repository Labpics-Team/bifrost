package gemini

import (
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/tidwall/gjson"
)

// HasGeminiPassthroughOutput recognizes output in GenerateContent and
// Interactions SSE data payloads. An id, usage, finish reason or empty step
// announces stream state, not the first generated content.
func HasGeminiPassthroughOutput(event []byte) bool {
	eventType := providerUtils.GetJSONField(event, "event_type").Str
	found := false
	if eventType == "" {
		providerUtils.GetJSONField(event, "candidates").ForEach(func(_, candidate gjson.Result) bool {
			candidate.Get("content.parts").ForEach(func(_, part gjson.Result) bool {
				found = geminiOutputText(part, "text", "thoughtSignature", "inlineData.data", "fileData.fileUri",
					"functionCall.name", "executableCode.code", "codeExecutionResult.output")
				return !found
			})
			return !found
		})
	}
	if found {
		return true
	}

	// Interactions changed content.* to step.*; both carry their discriminator
	// in event_type, and neither a step start nor an empty delta is output.
	switch eventType {
	case "step.delta", "content.delta":
		delta := providerUtils.GetJSONField(event, "delta")
		switch delta.Get("type").Str {
		case "text":
			return delta.Get("text").Str != ""
		case "image", "audio":
			return delta.Get("data").Str != ""
		case "thought_signature":
			return delta.Get("signature").Str != ""
		case "thought_summary":
			return delta.Get("content.text").Str != ""
		case "arguments_delta":
			return delta.Get("arguments").Str != ""
		case "function_call":
			return delta.Get("name").Str != ""
		case "code_execution_call":
			return delta.Get("code").Str != ""
		case "code_execution_result":
			return delta.Get("result").Str != ""
		}
	case "step.start", "content.start":
		step := providerUtils.GetJSONField(event, "step")
		if !step.Exists() {
			step = providerUtils.GetJSONField(event, "content")
		}
		if step.Get("type").Str == "function_call" {
			return step.Get("name").Str != ""
		}
	}
	return false
}

func geminiOutputText(value gjson.Result, fields ...string) bool {
	for _, field := range fields {
		if value.Get(field).Str != "" {
			return true
		}
	}
	return false
}
