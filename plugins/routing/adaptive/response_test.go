package adaptive

import (
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestAdaptiveOutputRequiresPayloadAcrossModalities(t *testing.T) {
	text := "output"
	for _, tc := range []struct {
		name     string
		response schemas.BifrostResponse
		want     bool
	}{
		{"empty audio", schemas.BifrostResponse{SpeechStreamResponse: &schemas.BifrostSpeechStreamResponse{}}, false},
		{"speech", schemas.BifrostResponse{SpeechStreamResponse: &schemas.BifrostSpeechStreamResponse{Audio: []byte{1}}}, true},
		{"transcription", schemas.BifrostResponse{TranscriptionStreamResponse: &schemas.BifrostTranscriptionStreamResponse{Delta: &text}}, true},
		{"image metadata", schemas.BifrostResponse{ImageGenerationStreamResponse: &schemas.BifrostImageGenerationStreamResponse{Size: "1024x1024"}}, false},
		{"image", schemas.BifrostResponse{ImageGenerationStreamResponse: &schemas.BifrostImageGenerationStreamResponse{URL: text}}, true},
		{"empty refusal", schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Part: &schemas.ResponsesMessageContentBlock{ResponsesOutputMessageContentRefusal: &schemas.ResponsesOutputMessageContentRefusal{}}}}, false},
		{"refusal", schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Part: &schemas.ResponsesMessageContentBlock{ResponsesOutputMessageContentRefusal: &schemas.ResponsesOutputMessageContentRefusal{Refusal: text}}}}, true},
		{"empty reasoning", chatDelta(&schemas.ChatStreamResponseChoiceDelta{ReasoningDetails: []schemas.ChatReasoningDetails{{}}}), false},
		{"reasoning", chatDelta(&schemas.ChatStreamResponseChoiceDelta{ReasoningDetails: []schemas.ChatReasoningDetails{{Text: &text}}}), true},
		{"chat image", chatDelta(&schemas.ChatStreamResponseChoiceDelta{Images: []schemas.ChatAssistantMessageImage{{ImageURL: schemas.ChatInputImage{URL: text}}}}), true},
		{"chat audio metadata", chatDelta(&schemas.ChatStreamResponseChoiceDelta{Audio: &schemas.ChatAudioMessageAudio{ID: "audio-id"}}), false},
		{"chat audio", chatDelta(&schemas.ChatStreamResponseChoiceDelta{Audio: &schemas.ChatAudioMessageAudio{Data: text}}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasOutput(&tc.response); got != tc.want {
				t.Fatalf("output=%v, want %v", got, tc.want)
			}
		})
	}
}

func chatDelta(delta *schemas.ChatStreamResponseChoiceDelta) schemas.BifrostResponse {
	return schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{Choices: []schemas.BifrostResponseChoice{{ChatStreamResponseChoice: &schemas.ChatStreamResponseChoice{Delta: delta}}}}}
}
