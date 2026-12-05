package bedrock

import (
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// RequestAffinity reads native resource references before normalization can
// discard a media source or flatten a tool result into text.
func (req *BedrockConverseRequest) RequestAffinity() schemas.RequestAffinity {
	if req == nil || req.GuardrailConfig != nil || len(req.ExtraParams) > 0 ||
		req.AdditionalModelRequestFields != nil && req.AdditionalModelRequestFields.Len() > 0 {
		return schemas.RequestAffinityRequired
	}
	for i := range req.Messages {
		if bedrockContentRequiresAffinity(req.Messages[i].Content) {
			return schemas.RequestAffinityRequired
		}
	}
	return schemas.RequestAffinityPortable
}

func bedrockContentRequiresAffinity(blocks []BedrockContentBlock) bool {
	for i := range blocks {
		block := &blocks[i]
		if block.Image != nil && (block.Image.Source.S3Location != nil || block.Image.Source.Bytes == nil) ||
			block.Video != nil && (block.Video.Source.S3Location != nil || block.Video.Source.Bytes == nil) {
			return true
		}
		if block.Document != nil {
			source := block.Document.Source
			if source == nil || source.S3Location != nil ||
				source.URL == nil && source.Text == nil && source.Bytes == nil ||
				source.URL != nil && providerUtils.IsStoredResourceURI(*source.URL) {
				return true
			}
		}
		if reasoning := block.ReasoningContent; reasoning != nil {
			if nonemptyAffinityString(reasoning.RedactedContent) || reasoning.ReasoningText == nil ||
				nonemptyAffinityString(reasoning.ReasoningText.Signature) ||
				nonemptyAffinityString(reasoning.ReasoningText.RedactedContent) || reasoning.ReasoningText.Text == nil {
				return true
			}
		}
		if block.AnthropicToolSearchUse != nil || block.AnthropicToolSearchResult != nil ||
			block.ToolUse != nil && block.ToolUse.Type != "" && block.ToolUse.Type != "tool_use" {
			return true
		}
		if result := block.ToolResult; result != nil {
			if nonemptyAffinityString(result.Type) || bedrockContentRequiresAffinity(result.Content) {
				return true
			}
		}
		if block.Text == nil && block.Image == nil && block.Video == nil && block.Document == nil &&
			block.ToolUse == nil && block.ToolResult == nil && block.GuardContent == nil &&
			block.ReasoningContent == nil && len(block.JSON) == 0 && block.SearchResult == nil &&
			block.CachePoint == nil && block.CitationsContent == nil && block.AnthropicToolReference == nil {
			return true // an unrepresented native content variant is opaque
		}
	}
	return false
}

func nonemptyAffinityString(value *string) bool {
	return value != nil && *value != ""
}
