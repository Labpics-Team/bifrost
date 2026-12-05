package anthropic

import (
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// RequestAffinity classifies the parsed native body before conversion can omit
// replay state, such as citations attached to an earlier assistant message.
func (req *AnthropicMessageRequest) RequestAffinity() schemas.RequestAffinity {
	if req == nil || req.Container != nil || len(req.ExtraParams) > 0 || len(req.Safeguards) > 0 ||
		nonemptyAffinityString(req.FallbackCreditToken) || anthropicContentRequiresAffinity(req.System) {
		return schemas.RequestAffinityRequired
	}
	for i := range req.Messages {
		if anthropicContentRequiresAffinity(&req.Messages[i].Content) {
			return schemas.RequestAffinityRequired
		}
	}
	return schemas.RequestAffinityPortable
}

// RequestAffinity keeps the legacy text surface portable only when every field
// is represented by its native type. Unknown extensions are opaque.
func (req *AnthropicTextRequest) RequestAffinity() schemas.RequestAffinity {
	if req == nil || len(req.ExtraParams) > 0 {
		return schemas.RequestAffinityRequired
	}
	return schemas.RequestAffinityPortable
}

func anthropicContentRequiresAffinity(content *AnthropicContent) bool {
	if content == nil {
		return false
	}
	if content.ContentObj != nil && anthropicBlockRequiresAffinity(content.ContentObj) {
		return true
	}
	for i := range content.ContentBlocks {
		if anthropicBlockRequiresAffinity(&content.ContentBlocks[i]) {
			return true
		}
	}
	return false
}

func anthropicBlockRequiresAffinity(block *AnthropicContentBlock) bool {
	if nonemptyAffinityString(block.Signature) || nonemptyAffinityString(block.Data) ||
		nonemptyAffinityString(block.EncryptedContent) || nonemptyAffinityString(block.EncryptedStdout) ||
		nonemptyAffinityString(block.FileID) {
		return true
	}
	if block.Caller != nil && block.Caller.Type != AnthropicToolCallerTypeDirect {
		return true
	}
	if block.Citations != nil {
		for _, citation := range block.Citations.TextCitations {
			if nonemptyAffinityString(citation.FileID) || nonemptyAffinityString(citation.EncryptedIndex) {
				return true
			}
		}
	}
	if block.Source != nil && block.Source.SourceObj != nil {
		source := block.Source.SourceObj
		if nonemptyAffinityString(source.FileID) ||
			source.URL != nil && providerUtils.IsStoredResourceURI(*source.URL) || len(source.Content) > 0 {
			return true
		}
		switch source.Type {
		case "base64", "url", "text":
		default:
			return true
		}
	}
	if anthropicContentRequiresAffinity(block.Content) {
		return true
	}
	switch block.Type {
	case AnthropicContentBlockTypeText, AnthropicContentBlockTypeImage, AnthropicContentBlockTypeDocument,
		AnthropicContentBlockTypeSearchResult, AnthropicContentBlockTypeToolUse, AnthropicContentBlockTypeToolResult,
		AnthropicContentBlockTypeToolReference, AnthropicContentBlockTypeThinking, AnthropicContentBlockTypeFallback,
		AnthropicContentBlockTypeToolAddition, AnthropicContentBlockTypeToolRemoval:
		return false
	default:
		// Server-managed tools, compaction and unknown native fragments have no
		// contract establishing that their replay is independent of credentials.
		return true
	}
}

func nonemptyAffinityString(value *string) bool {
	return value != nil && *value != ""
}
