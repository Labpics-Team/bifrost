package integrations

import (
	"context"
	"io"
	"strings"
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

// Exercise the actual consumer with the OpenAI route converters and raw audio.
// Cancellation is synchronous inside the chunk interceptor, after SDK receive
// and before the consumer observes channel closure; no timing window is assumed.
func TestIntegrationStreamingCancellationTerminal(t *testing.T) {
	findRoute := func(path string) RouteConfig {
		t.Helper()
		for _, route := range CreateOpenAIRouteConfigs("", &mockHandlerStore{}) {
			if route.Method == "POST" && route.Path == path {
				return route
			}
		}
		t.Fatalf("OpenAI stream route %q not found", path)
		return RouteConfig{}
	}
	routes := map[string]RouteConfig{
		"chat":      findRoute("/v1/chat/completions"),
		"responses": findRoute("/v1/responses"),
		"audio":     rawAudioConfig(),
	}
	const chat = `{"id":"chatcmpl-terminal","object":"chat.completion.chunk","model":"test","choices":[{"index":0,"delta":{"content":"partial answer"}}]}`
	const delta = `{"type":"response.output_text.delta","sequence_number":1,"item_id":"message-1","output_index":0,"content_index":0,"delta":"partial answer"}`
	const completed = `{"type":"response.completed","sequence_number":2,"response":{"id":"response-1","object":"response","status":"completed","output":[]}}`
	const audio = "\x00audio\r\n\xff"

	for _, format := range []string{"chat", "responses", "audio"} {
		for _, ending := range []string{"canceled", "success", "provider error"} {
			t.Run(format+"/"+ending, func(t *testing.T) {
				stream := make(chan *schemas.BifrostStreamChunk, 3)
				var requestType schemas.RequestType
				var prefix string
				switch format {
				case "chat":
					requestType = schemas.ChatCompletionStreamRequest
					stream <- &schemas.BifrostStreamChunk{BifrostChatResponse: &schemas.BifrostChatResponse{
						ExtraFields: schemas.BifrostResponseExtraFields{Provider: schemas.OpenAI, RawResponse: chat},
					}}
					prefix = "data: " + chat + "\n\n"
				case "responses":
					requestType = schemas.ResponsesStreamRequest
					stream <- &schemas.BifrostStreamChunk{BifrostResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{
						Type:        schemas.ResponsesStreamResponseTypeOutputTextDelta,
						ExtraFields: schemas.BifrostResponseExtraFields{Provider: schemas.OpenAI, RawResponse: delta},
					}}
					prefix = "event: response.output_text.delta\ndata: " + delta + "\n\n"
					if ending == "success" {
						stream <- &schemas.BifrostStreamChunk{BifrostResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{
							Type:        schemas.ResponsesStreamResponseTypeCompleted,
							ExtraFields: schemas.BifrostResponseExtraFields{Provider: schemas.OpenAI, RawResponse: completed},
						}}
					}
				case "audio":
					requestType = schemas.SpeechStreamRequest
					stream <- speechAudioChunk(audio)
					if ending == "success" {
						stream <- speechDoneChunk()
					}
				}
				if ending == "provider error" {
					stream <- &schemas.BifrostStreamChunk{BifrostError: &schemas.BifrostError{
						StatusCode:  schemas.Ptr(fasthttp.StatusBadGateway),
						Error:       &schemas.ErrorField{Message: "upstream stream failed"},
						ExtraFields: schemas.BifrostErrorExtraFields{RequestType: requestType},
					}}
				}
				close(stream)

				store := &interceptorHandlerStore{mockHandlerStore: &mockHandlerStore{}}
				if ending == "canceled" {
					store.interceptor = cancelingStreamTerminalInterceptor{}
				}
				router := NewGenericRouter(nil, store, nil, nil, nil, bifrost.NewNoOpLogger())
				bifrostCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
				defer bifrostCtx.Cancel()
				httpCtx := &fasthttp.RequestCtx{}
				router.handleStreaming(httpCtx, bifrostCtx, routes[format], requestType, stream, bifrostCtx.Cancel)
				body, err := io.ReadAll(httpCtx.Response.BodyStream())
				if err != nil {
					t.Fatal(err)
				}
				wire := string(body)
				if format == "audio" {
					if wire != audio {
						t.Errorf("binary audio changed or gained framing: %q", wire)
					}
					return
				}
				if !strings.HasPrefix(wire, prefix) {
					t.Errorf("consumer changed native content framing: %q", wire)
				}
				wantDone := 0
				if format == "chat" && ending == "success" {
					wantDone = 1
				}
				if got := strings.Count(wire, "data: [DONE]\n\n"); got != wantDone {
					t.Errorf("normal terminal count = %d, want %d: %q", got, wantDone, wire)
				}
				if ending == "provider error" {
					if got := strings.Count(wire, "upstream stream failed"); got != 1 {
						t.Errorf("provider error count = %d, want 1: %q", got, wire)
					}
					if (format == "responses") != strings.Contains(wire, "event: error\n") {
						t.Errorf("provider error has the wrong route framing: %q", wire)
					}
				} else {
					want := prefix
					if ending == "success" {
						if format == "chat" {
							want += "data: [DONE]\n\n"
						} else {
							want += "event: response.completed\ndata: " + completed + "\n\n"
						}
					}
					if wire != want {
						t.Errorf("unexpected terminal bytes:\ngot  %q\nwant %q", wire, want)
					}
				}
			})
		}
	}
}

type cancelingStreamTerminalInterceptor struct{}

func (cancelingStreamTerminalInterceptor) InterceptChunk(ctx *schemas.BifrostContext, _ *schemas.HTTPRequest, chunk *schemas.BifrostStreamChunk) (*schemas.BifrostStreamChunk, error) {
	ctx.Cancel()
	return chunk, nil
}
