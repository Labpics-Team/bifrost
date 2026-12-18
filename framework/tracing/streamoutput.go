package tracing

import "github.com/maximhq/bifrost/core/schemas"

const firstOutputAttribute = "bifrost.response.time_to_first_output_ms"

func hasText(v *string) bool { return v != nil && *v != "" }

// hasObservedModelOutput looks only for positive evidence in decoded payloads.
// Startup/retry classification deliberately commits in more cases than this does.
func hasObservedModelOutput(chunk *schemas.BifrostResponse) bool {
	if r := chunk.ResponsesStreamResponse; r != nil {
		switch r.Type {
		case schemas.ResponsesStreamResponseTypeOutputTextDelta, schemas.ResponsesStreamResponseTypeReasoningSummaryTextDelta,
			schemas.ResponsesStreamResponseTypeReasoningTextDelta, schemas.ResponsesStreamResponseTypeRefusalDelta,
			schemas.ResponsesStreamResponseTypeFunctionCallArgumentsDelta, schemas.ResponsesStreamResponseTypeMCPCallArgumentsDelta,
			schemas.ResponsesStreamResponseTypeCustomToolCallInputDelta, schemas.ResponsesStreamResponseTypeCodeInterpreterCallCodeDelta,
			schemas.ResponsesStreamResponseTypeShellCallCommandDelta, schemas.ResponsesStreamResponseTypeApplyPatchCallOperationDiffDelta:
			return hasText(r.Delta)
		case schemas.ResponsesStreamResponseTypeOutputTextDone, schemas.ResponsesStreamResponseTypeReasoningSummaryTextDone,
			schemas.ResponsesStreamResponseTypeReasoningTextDone:
			return hasText(r.Text)
		case schemas.ResponsesStreamResponseTypeRefusalDone:
			return hasText(r.Refusal)
		case schemas.ResponsesStreamResponseTypeFunctionCallArgumentsDone, schemas.ResponsesStreamResponseTypeMCPCallArgumentsDone:
			return hasText(r.Arguments)
		case schemas.ResponsesStreamResponseTypeCustomToolCallInputDone:
			return hasText(r.Input)
		case schemas.ResponsesStreamResponseTypeApplyPatchCallOperationDiffDone:
			return hasText(r.Diff)
		case schemas.ResponsesStreamResponseTypeImageGenerationCallPartialImage:
			return hasText(r.PartialImageB64)
		case schemas.ResponsesStreamResponseTypeContentPartAdded, schemas.ResponsesStreamResponseTypeContentPartDone,
			schemas.ResponsesStreamResponseTypeReasoningSummaryPartAdded, schemas.ResponsesStreamResponseTypeReasoningSummaryPartDone:
			return observedResponsesPart(r.Part)
		case schemas.ResponsesStreamResponseTypeOutputItemAdded, schemas.ResponsesStreamResponseTypeOutputItemDone:
			return observedResponsesItem(r.Item)
		case schemas.ResponsesStreamResponseTypeCompleted, schemas.ResponsesStreamResponseTypeIncomplete, schemas.ResponsesStreamResponseTypeFailed:
			if r.Response != nil {
				for i := range r.Response.Output {
					if observedResponsesItem(&r.Response.Output[i]) {
						return true
					}
				}
			}
		}
		return false
	}
	if r := chunk.ChatResponse; r != nil {
		for _, c := range r.Choices {
			if c.ChatStreamResponseChoice == nil || c.Delta == nil {
				continue
			}
			d := c.Delta
			if hasText(d.Content) || hasText(d.Refusal) || hasText(d.Reasoning) || d.Audio != nil && d.Audio.Data != "" {
				return true
			}
			for _, im := range d.Images {
				if im.ImageURL.URL != "" || hasText(im.ImageURL.FileID) {
					return true
				}
			}
			for _, detail := range d.ReasoningDetails {
				if hasText(detail.Text) || hasText(detail.Summary) || hasText(detail.Data) {
					return true
				}
			}
			for _, call := range d.ToolCalls {
				if call.Function.Arguments != "" || call.Custom != nil && call.Custom.Input != "" {
					return true
				}
			}
		}
	}
	if r := chunk.TextCompletionResponse; r != nil {
		for _, c := range r.Choices {
			if c.TextCompletionResponseChoice != nil && hasText(c.Text) {
				return true
			}
		}
	}
	return false
}

func observedResponsesPart(part *schemas.ResponsesMessageContentBlock) bool {
	return part != nil && (hasText(part.Text) || part.Type == schemas.ResponsesOutputMessageContentTypeReasoning && hasText(part.EncryptedContent) ||
		part.ResponsesOutputMessageContentRefusal != nil && part.Refusal != "")
}

func observedResponsesItem(item *schemas.ResponsesMessage) bool {
	if item == nil {
		return false
	}
	if content := item.Content; content != nil {
		if hasText(content.ContentStr) {
			return true
		}
		for i := range content.ContentBlocks {
			if observedResponsesPart(&content.ContentBlocks[i]) {
				return true
			}
		}
	}
	if reasoning := item.ResponsesReasoning; reasoning != nil {
		if item.Type != nil && *item.Type == schemas.ResponsesMessageTypeReasoning && hasText(reasoning.EncryptedContent) {
			return true
		}
		for _, summary := range reasoning.Summary {
			if summary.Text != "" {
				return true
			}
		}
	}
	return item.ResponsesToolMessage != nil && (hasText(item.Arguments) ||
		item.ResponsesCustomToolCall != nil && item.ResponsesCustomToolCall.Input != "" ||
		item.ResponsesImageGenerationCall != nil && item.ResponsesImageGenerationCall.Result != "")
}
