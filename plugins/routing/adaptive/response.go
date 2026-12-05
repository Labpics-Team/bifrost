package adaptive

import "github.com/maximhq/bifrost/core/schemas"

// hasOutput measures useful provider progress. It is intentionally independent
// of retry safety: an unknown event can commit a stream without carrying output.
// In particular, starting a reasoning item is not the first reasoning token.
func hasOutput(result *schemas.BifrostResponse) bool {
	if r := result.ResponsesStreamResponse; r != nil {
		if hasText(r.Delta) || hasText(r.Text) || hasText(r.Refusal) || hasText(r.Arguments) ||
			hasText(r.Input) || hasText(r.Command) || hasText(r.Diff) || hasText(r.PartialImageB64) ||
			len(r.SearchResults) > 0 || len(r.Videos) > 0 || len(r.Citations) > 0 {
			return true
		}
		if r.ShellOutputDelta != nil && (hasText(r.ShellOutputDelta.Stdout) || hasText(r.ShellOutputDelta.Stderr)) {
			return true
		}
		for _, output := range r.Output {
			if output.Stdout != "" || output.Stderr != "" {
				return true
			}
		}
		if r.Part != nil && responsePartHasOutput(*r.Part) || r.Item != nil && responseItemHasOutput(r.Item) {
			return true
		}
		if r.Response != nil {
			for i := range r.Response.Output {
				if responseItemHasOutput(&r.Response.Output[i]) {
					return true
				}
			}
		}
		return false
	}
	if r := result.ChatResponse; r != nil {
		for _, choice := range r.Choices {
			if choice.ChatStreamResponseChoice == nil || choice.Delta == nil {
				continue
			}
			d := choice.Delta
			if hasText(d.Content) || hasText(d.Reasoning) || hasText(d.Refusal) ||
				d.Audio != nil && (d.Audio.Data != "" || d.Audio.Transcript != "") {
				return true
			}
			for _, detail := range d.ReasoningDetails {
				if hasText(detail.Text) || hasText(detail.Summary) || hasText(detail.Data) || hasText(detail.Signature) {
					return true
				}
			}
			for _, image := range d.Images {
				if image.ImageURL.URL != "" {
					return true
				}
			}
			for _, call := range d.ToolCalls {
				if hasText(call.Function.Name) || call.Function.Arguments != "" || call.Custom != nil && (hasText(call.Custom.Name) || call.Custom.Input != "") {
					return true
				}
			}
		}
		return false
	}
	if r := result.TextCompletionResponse; r != nil {
		for _, choice := range r.Choices {
			if choice.TextCompletionResponseChoice != nil && hasText(choice.Text) {
				return true
			}
		}
	}
	if r := result.SpeechStreamResponse; r != nil {
		return len(r.Audio) > 0
	}
	if r := result.TranscriptionStreamResponse; r != nil {
		return hasText(r.Delta) || r.Text != ""
	}
	if r := result.ImageGenerationStreamResponse; r != nil {
		return r.B64JSON != "" || r.URL != ""
	}
	return false
}

func hasText(value *string) bool { return value != nil && *value != "" }

func responsePartHasOutput(part schemas.ResponsesMessageContentBlock) bool {
	return hasText(part.Text) || hasText(part.EncryptedContent) ||
		part.Audio != nil && part.Audio.Data != "" ||
		part.ResponsesInputMessageContentBlockImage != nil && hasText(part.ImageURL) ||
		part.ResponsesOutputMessageContentRefusal != nil && part.Refusal != "" ||
		part.ResponsesOutputMessageContentRenderedContent != nil && part.RenderedContent != ""
}

func responseItemHasOutput(item *schemas.ResponsesMessage) bool {
	if item.Content != nil {
		if hasText(item.Content.ContentStr) {
			return true
		}
		for _, part := range item.Content.ContentBlocks {
			if responsePartHasOutput(part) {
				return true
			}
		}
	}
	if item.ResponsesReasoning != nil {
		for _, summary := range item.Summary {
			if summary.Text != "" {
				return true
			}
		}
	}
	return item.ResponsesToolMessage != nil && (hasText(item.Name) || hasText(item.Arguments))
}
