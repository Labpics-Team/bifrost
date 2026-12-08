package schemas

// FreshRoutingWork identifies ordinary new work for which an optional routing
// experiment need not move provider-owned conversation state. It is not a
// provider capability test or an admission policy: false leaves native routing,
// fallback and recovery unchanged.
func FreshRoutingWork(ctx *BifrostContext, req *BifrostRequest) bool {
	if ctx == nil || req == nil {
		return false
	}
	if raw, _ := ctx.Value(BifrostContextKeyUseRawRequestBody).(bool); raw {
		return false
	}
	switch req.RequestType {
	case ChatCompletionRequest, ChatCompletionStreamRequest:
		r := req.ChatRequest
		if r == nil {
			return false
		}
		if r.Params != nil {
			if r.Params.Container != nil || len(r.Params.MCPServers) != 0 || r.Params.WebSearchOptions != nil ||
				len(r.Params.ExtraParams) != 0 || len(r.Params.ContextManagement) != 0 {
				return false
			}
			for _, tool := range r.Params.Tools {
				if tool.Type != ChatToolTypeFunction && tool.Type != ChatToolTypeCustom {
					return false
				}
			}
		}
		for _, message := range r.Input {
			switch message.Role {
			case ChatMessageRoleSystem, ChatMessageRoleDeveloper, ChatMessageRoleUser:
			default:
				return false
			}
			if message.ChatAssistantMessage != nil || message.ChatToolMessage != nil {
				return false
			}
			if message.Content != nil {
				for _, block := range message.Content.ContentBlocks {
					if block.Type != ChatContentBlockTypeText || block.File != nil || block.GuardContent != nil {
						return false
					}
				}
			}
		}
		return true
	case ResponsesRequest, ResponsesStreamRequest:
		r := req.ResponsesRequest
		if r == nil {
			return false
		}
		if r.Params != nil {
			if r.Params.PreviousResponseID != nil || r.Params.Conversation != nil || r.Params.BackgroundOptions != nil ||
				len(r.Params.ExtraParams) != 0 || len(r.Params.ContextManagement) != 0 ||
				r.Params.Background != nil && *r.Params.Background {
				return false
			}
			for _, tool := range r.Params.Tools {
				if tool.Type != ResponsesToolTypeFunction && tool.Type != ResponsesToolTypeCustom {
					return false
				}
			}
		}
		for _, item := range r.Input {
			if item.Role == nil || item.ID != nil || item.Type != nil && *item.Type != ResponsesMessageTypeMessage ||
				item.ResponsesReasoning != nil || item.ResponsesToolMessage != nil || len(item.ProviderNativeParts) != 0 {
				return false
			}
			switch *item.Role {
			case ResponsesInputMessageRoleSystem, ResponsesInputMessageRoleDeveloper, ResponsesInputMessageRoleUser:
			default:
				return false
			}
			if item.Content != nil {
				for _, block := range item.Content.ContentBlocks {
					if block.Type != ResponsesInputMessageContentBlockTypeText ||
						block.FileID != nil || block.Signature != nil || block.EncryptedContent != nil || block.GuardContent != nil {
						return false
					}
				}
			}
		}
		return true
	case TextCompletionRequest, TextCompletionStreamRequest, EmbeddingRequest:
		return true
	default:
		return false
	}
}
