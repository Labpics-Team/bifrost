package anthropic

import providerUtils "github.com/maximhq/bifrost/core/providers/utils"

// HasAnthropicPassthroughOutput recognizes generated content in a complete
// Messages or legacy Completions SSE data payload, including thinking and tools.
func HasAnthropicPassthroughOutput(event []byte) bool {
	switch providerUtils.GetJSONField(event, "type").Str {
	case "content_block_delta":
		delta := providerUtils.GetJSONField(event, "delta")
		switch delta.Get("type").Str {
		case "text_delta":
			return delta.Get("text").Str != ""
		case "thinking_delta":
			return delta.Get("thinking").Str != ""
		case "signature_delta":
			return delta.Get("signature").Str != ""
		case "input_json_delta":
			return delta.Get("partial_json").Str != ""
		}
	case "content_block_start":
		block := providerUtils.GetJSONField(event, "content_block")
		switch block.Get("type").Str {
		case "text":
			return block.Get("text").Str != ""
		case "thinking":
			return block.Get("thinking").Str != "" || block.Get("signature").Str != ""
		case "redacted_thinking":
			return block.Get("data").Str != ""
		case "tool_use", "server_tool_use":
			return block.Get("name").Str != ""
		}
	case "completion", "":
		return providerUtils.GetJSONField(event, "completion").Str != ""
	}
	return false
}
