package schemas

// HasStreamOutput reports useful provider output in a stream response. Lifecycle
// metadata, usage and unknown events do not prove output, even when they commit
// a stream for retry safety. Passthrough producers supply their protocol-aware
// FirstOutput marker; raw transport chunks are not parsed here.
func (result *BifrostResponse) HasStreamOutput() bool {
	if result == nil {
		return false
	}
	if r := result.PassthroughResponse; r != nil {
		return r.FirstOutput
	}
	if r := result.ResponsesStreamResponse; r != nil {
		if streamOutputHasText(r.Delta) || streamOutputHasText(r.Text) || streamOutputHasText(r.Refusal) || streamOutputHasText(r.Arguments) ||
			streamOutputHasText(r.Input) || streamOutputHasText(r.Command) || streamOutputHasText(r.Diff) || streamOutputHasText(r.PartialImageB64) ||
			streamOutputHasText(r.Signature) ||
			len(r.SearchResults) > 0 || len(r.Videos) > 0 || len(r.Citations) > 0 {
			return true
		}
		if r.ShellOutputDelta != nil && (streamOutputHasText(r.ShellOutputDelta.Stdout) || streamOutputHasText(r.ShellOutputDelta.Stderr)) {
			return true
		}
		for _, output := range r.Output {
			if output.Stdout != "" || output.Stderr != "" {
				return true
			}
		}
		if r.Part != nil && responsePartHasStreamOutput(*r.Part) || r.Item != nil && responseItemHasStreamOutput(r.Item) {
			return true
		}
		if r.Response != nil {
			for i := range r.Response.Output {
				if responseItemHasStreamOutput(&r.Response.Output[i]) {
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
			if streamOutputHasText(d.Content) || streamOutputHasText(d.Reasoning) || streamOutputHasText(d.Refusal) ||
				d.Audio != nil && (d.Audio.Data != "" || d.Audio.Transcript != "") {
				return true
			}
			for _, detail := range d.ReasoningDetails {
				if streamOutputHasText(detail.Text) || streamOutputHasText(detail.Summary) || streamOutputHasText(detail.Data) || streamOutputHasText(detail.Signature) {
					return true
				}
			}
			for _, image := range d.Images {
				if image.ImageURL.URL != "" {
					return true
				}
			}
			for _, call := range d.ToolCalls {
				if streamOutputHasText(call.Function.Name) || call.Function.Arguments != "" || call.Custom != nil && (streamOutputHasText(call.Custom.Name) || call.Custom.Input != "") {
					return true
				}
			}
		}
		return false
	}
	if r := result.TextCompletionResponse; r != nil {
		for _, choice := range r.Choices {
			if choice.TextCompletionResponseChoice != nil && streamOutputHasText(choice.Text) {
				return true
			}
		}
	}
	if r := result.SpeechStreamResponse; r != nil {
		return len(r.Audio) > 0
	}
	if r := result.TranscriptionStreamResponse; r != nil {
		return streamOutputHasText(r.Delta) || r.Text != ""
	}
	if r := result.ImageGenerationStreamResponse; r != nil {
		return r.B64JSON != "" || r.URL != ""
	}
	return false
}

func streamOutputHasText(value *string) bool { return value != nil && *value != "" }

func responsePartHasStreamOutput(part ResponsesMessageContentBlock) bool {
	return streamOutputHasText(part.Text) || streamOutputHasText(part.EncryptedContent) || streamOutputHasText(part.Signature) ||
		part.Audio != nil && part.Audio.Data != "" ||
		part.ResponsesInputMessageContentBlockImage != nil && streamOutputHasText(part.ImageURL) ||
		part.ResponsesOutputMessageContentRefusal != nil && part.Refusal != "" ||
		part.ResponsesOutputMessageContentRenderedContent != nil && part.RenderedContent != ""
}

func responseItemHasStreamOutput(item *ResponsesMessage) bool {
	if item.Content != nil {
		if streamOutputHasText(item.Content.ContentStr) {
			return true
		}
		for _, part := range item.Content.ContentBlocks {
			if responsePartHasStreamOutput(part) {
				return true
			}
		}
	}
	if item.ResponsesReasoning != nil {
		if streamOutputHasText(item.ResponsesReasoning.EncryptedContent) {
			return true
		}
		for _, summary := range item.Summary {
			if summary.Text != "" {
				return true
			}
		}
	}
	if item.ResponsesToolMessage == nil {
		return false
	}
	return item.ResponsesImageGenerationCall != nil && item.ResponsesImageGenerationCall.Result != "" ||
		streamOutputHasText(item.Name) || streamOutputHasText(item.Arguments)
}
