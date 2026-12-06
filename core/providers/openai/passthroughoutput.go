package openai

import (
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/tidwall/gjson"
)

// HasOpenAIPassthroughOutput recognizes output in one complete SSE data payload.
// Lifecycle events and unknown event types do not prove model progress.
func HasOpenAIPassthroughOutput(event []byte) bool {
	switch providerUtils.GetJSONField(event, "type").Str {
	case "":
		found := false
		providerUtils.GetJSONField(event, "choices").ForEach(func(_, choice gjson.Result) bool {
			delta := choice.Get("delta")
			found = choice.Get("text").Str != "" ||
				openAIOutputText(delta, "content", "refusal", "reasoning", "reasoning_content", "audio.data", "audio.transcript")
			for _, field := range []string{"tool_calls", "reasoning_details", "images"} {
				delta.Get(field).ForEach(func(_, value gjson.Result) bool {
					found = found || openAIOutputText(value, "function.name", "function.arguments", "custom.name", "custom.input",
						"text", "summary", "data", "signature", "image_url.url")
					return !found
				})
				if found {
					break
				}
			}
			return !found
		})
		return found
	case "response.output_text.delta", "response.refusal.delta", "response.function_call_arguments.delta",
		"response.custom_tool_call_input.delta", "response.reasoning_text.delta", "response.reasoning_summary_text.delta",
		"response.audio.delta", "response.output_audio.delta", "response.audio_transcript.delta",
		"response.output_audio_transcript.delta", "response.audio.transcript.delta", "response.code_interpreter_call_code.delta",
		"response.mcp_call_arguments.delta", "response.shell_call_command.delta",
		"response.apply_patch_call_operation_diff.delta", "transcript.text.delta":
		return providerUtils.GetJSONField(event, "delta").Str != ""
	case "response.output_text.done", "response.reasoning_text.done", "response.reasoning_summary_text.done",
		"response.audio_transcript.done", "response.output_audio_transcript.done", "response.audio.transcript.done", "transcript.text.done":
		return providerUtils.GetJSONField(event, "text").Str != ""
	case "response.refusal.done":
		return providerUtils.GetJSONField(event, "refusal").Str != ""
	case "response.function_call_arguments.done", "response.mcp_call_arguments.done":
		return providerUtils.GetJSONField(event, "arguments").Str != ""
	case "response.custom_tool_call_input.done":
		return providerUtils.GetJSONField(event, "input").Str != ""
	case "response.code_interpreter_call_code.done":
		return providerUtils.GetJSONField(event, "code").Str != ""
	case "response.shell_call_command.added", "response.shell_call_command.done":
		return providerUtils.GetJSONField(event, "command").Str != ""
	case "response.apply_patch_call_operation_diff.done":
		return providerUtils.GetJSONField(event, "diff").Str != ""
	case "response.shell_call_output_content.delta":
		return openAIOutputText(providerUtils.GetJSONField(event, "delta"), "stdout", "stderr")
	case "response.shell_call_output_content.done":
		found := false
		providerUtils.GetJSONField(event, "output").ForEach(func(_, output gjson.Result) bool {
			found = openAIOutputText(output, "stdout", "stderr")
			return !found
		})
		return found
	case "response.image_generation_call.partial_image":
		return providerUtils.GetJSONField(event, "partial_image_b64").Str != ""
	case "image_generation.partial_image", "image_generation.completed", "image_edit.partial_image", "image_edit.completed":
		return providerUtils.GetJSONField(event, "b64_json").Str != ""
	case "speech.audio.delta":
		return providerUtils.GetJSONField(event, "audio").Str != ""
	case "response.output_item.added", "response.output_item.done":
		return openAIOutputItem(providerUtils.GetJSONField(event, "item"))
	case "response.content_part.added", "response.content_part.done":
		return openAIOutputPart(providerUtils.GetJSONField(event, "part"))
	case "response.completed", "response.incomplete":
		found := false
		providerUtils.GetJSONField(event, "response.output").ForEach(func(_, item gjson.Result) bool {
			found = openAIOutputItem(item)
			return !found
		})
		return found
	}
	return false
}

func openAIOutputText(value gjson.Result, fields ...string) bool {
	for _, field := range fields {
		if value.Get(field).Str != "" {
			return true
		}
	}
	return false
}

func openAIOutputPart(part gjson.Result) bool {
	switch part.Get("type").Str {
	case "output_text", "text", "reasoning_text", "summary_text":
		return part.Get("text").Str != ""
	case "refusal":
		return part.Get("refusal").Str != ""
	case "output_audio", "audio":
		return openAIOutputText(part, "data", "audio.data", "transcript")
	}
	return false
}

func openAIOutputItem(item gjson.Result) bool {
	switch item.Get("type").Str {
	case "function_call", "custom_tool_call", "mcp_call":
		return openAIOutputText(item, "name", "arguments", "input")
	case "image_generation_call":
		return item.Get("result").Str != ""
	case "code_interpreter_call":
		return item.Get("code").Str != ""
	case "message", "reasoning":
		if item.Get("encrypted_content").Str != "" {
			return true
		}
		for _, field := range []string{"content", "summary"} {
			found := false
			item.Get(field).ForEach(func(_, part gjson.Result) bool {
				found = openAIOutputPart(part)
				return !found
			})
			if found {
				return true
			}
		}
	}
	return false
}
