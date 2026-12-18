package tracing

import (
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestFirstObservedOutput(t *testing.T) {
	response := func(ev *schemas.BifrostResponsesStreamResponse) *schemas.BifrostResponse {
		return &schemas.BifrostResponse{ResponsesStreamResponse: ev}
	}
	chat := func(delta *schemas.ChatStreamResponseChoiceDelta) *schemas.BifrostResponse {
		return &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
			Choices: []schemas.BifrostResponseChoice{{ChatStreamResponseChoice: &schemas.ChatStreamResponseChoice{Delta: delta}}},
		}}
	}
	text := new("words")
	functionName := new("get_time")
	preambles := []*schemas.BifrostResponse{
		response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeCreated,
			Response: &schemas.BifrostResponsesResponse{ID: new("resp_local"), Status: new("in_progress")}}),
		response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeQueued}),
		response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeOutputTextDelta, Delta: new("")}),
		response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeReasoningSummaryTextDelta, Signature: new("signature-only")}),
		response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeCompleted,
			Response: &schemas.BifrostResponsesResponse{Usage: &schemas.ResponsesResponseUsage{OutputTokens: 9}}}),
		response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeSafeguardsUpdate, Delta: text}),
		chat(&schemas.ChatStreamResponseChoiceDelta{Role: new("assistant")}),
		chat(&schemas.ChatStreamResponseChoiceDelta{ToolCalls: []schemas.ChatAssistantMessageToolCall{
			{ID: new("local_call"), Function: schemas.ChatAssistantMessageToolCallFunction{Name: functionName}},
		}}),
		response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeOutputItemAdded,
			Item: &schemas.ResponsesMessage{Type: new(schemas.ResponsesMessageTypeFunctionCall),
				ResponsesToolMessage: &schemas.ResponsesToolMessage{CallID: new("local_call"), Name: functionName, Arguments: new("")}}}),
	}
	for name, payload := range map[string]*schemas.BifrostResponse{
		"text delta":     response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeOutputTextDelta, Delta: text}),
		"reasoning":      response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeReasoningSummaryTextDelta, Delta: text}),
		"tool arguments": response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeFunctionCallArgumentsDelta, Delta: new("{}")}),
		"opaque reasoning": response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeOutputItemDone,
			Item: &schemas.ResponsesMessage{Type: new(schemas.ResponsesMessageTypeReasoning), ResponsesReasoning: &schemas.ResponsesReasoning{EncryptedContent: new("opaque")}}}),
		"terminal-only output": response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeCompleted,
			Response: &schemas.BifrostResponsesResponse{Output: []schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentStr: text}}}}}),
		"terminal refusal": response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeRefusalDone, Refusal: text}),
		"zero-argument function": response(&schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeOutputItemDone,
			Item: &schemas.ResponsesMessage{Type: new(schemas.ResponsesMessageTypeFunctionCall),
				ResponsesToolMessage: &schemas.ResponsesToolMessage{CallID: new("local_call"), Name: functionName, Arguments: new("{}")}}}),
		"chat tool arguments": chat(&schemas.ChatStreamResponseChoiceDelta{
			ToolCalls: []schemas.ChatAssistantMessageToolCall{{Function: schemas.ChatAssistantMessageToolCallFunction{Arguments: "{}"}}},
		}),
		"chat content": chat(&schemas.ChatStreamResponseChoiceDelta{Content: text}),
	} {
		t.Run(name, func(t *testing.T) {
			store := NewTraceStore(0, nil)
			t.Cleanup(store.Stop)
			const traceID = "local-trace"
			store.StoreDeferredSpan(traceID, "attempt-a")
			for i, preamble := range preambles {
				firstEvent, firstOutput, spanID := store.appendStreamingChunk(traceID, preamble)
				if firstEvent.IsZero() != (i != 0) || firstOutput != 0 || spanID != "" {
					t.Fatalf("preamble %d measured as output or lost as first event", i)
				}
			}
			info := store.GetDeferredSpan(traceID)
			before := time.Since(info.StartTime)
			if firstEvent, firstOutput, spanID := store.appendStreamingChunk(traceID, payload); !firstEvent.IsZero() || firstOutput < before || spanID != "attempt-a" {
				t.Fatalf("first output did not use this attempt's observation time: %v %v %q", firstEvent, firstOutput, spanID)
			}
			if firstEvent, firstOutput, spanID := store.appendStreamingChunk(traceID, payload); !firstEvent.IsZero() || firstOutput != 0 || spanID != "" {
				t.Fatal("later output moved the first observation")
			}
			store.StoreDeferredSpan(traceID, "attempt-b")
			if _, elapsed, spanID := store.appendStreamingChunk(traceID, preambles[0]); elapsed != 0 || spanID != "" {
				t.Fatal("another attempt inherited output it did not send")
			}
			if _, _, spanID := store.appendStreamingChunk(traceID, payload); spanID != "attempt-b" {
				t.Fatal("later attempt could not record its own output")
			}
		})
	}
}
