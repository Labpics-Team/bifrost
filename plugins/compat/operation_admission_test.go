package compat

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/modelcatalog"
	"github.com/maximhq/bifrost/framework/modelcatalog/datasheet"
)

func TestAutomaticConversionHonorsProviderOperation(t *testing.T) {
	feed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"responses-only":{"supported_endpoints":["/v1/responses"]},"chat-only":{"mode":"chat","supported_endpoints":["/v1/chat/completions"]}}`)
	}))
	defer feed.Close()
	logger := bifrost.NewNoOpLogger()
	ds := datasheet.New(nil, logger, datasheet.Config{ModelParametersURL: feed.URL})
	if err := ds.LoadModelParamsFromURLIntoMemory(context.Background()); err != nil {
		t.Fatal(err)
	}
	p, err := Init(Config{ConvertTextToChat: true, ConvertChatToResponses: true}, logger, modelcatalog.NewTestCatalogWithDatasheet(ds))
	if err != nil {
		t.Fatal(err)
	}
	const provider = schemas.ModelProvider("custom-openai")
	var allowed *schemas.AllowedRequests
	p.SetOperationAllowedCheck(func(gotProvider schemas.ModelProvider, operation schemas.RequestType) bool {
		if gotProvider != provider {
			t.Fatalf("checked wrong provider %q", gotProvider)
		}
		return allowed.IsOperationAllowed(operation)
	})
	for _, tc := range []struct {
		name               string
		source, conversion schemas.RequestType
		model              string
		allowed            *schemas.AllowedRequests
		want               bool
	}{
		{"chat native only", schemas.ChatCompletionRequest, schemas.ResponsesRequest, "responses-only", &schemas.AllowedRequests{ChatCompletion: true}, false},
		{"chat conversion allowed", schemas.ChatCompletionRequest, schemas.ResponsesRequest, "responses-only", &schemas.AllowedRequests{Responses: true}, true},
		{"chat stream native only", schemas.ChatCompletionStreamRequest, schemas.ResponsesRequest, "responses-only", &schemas.AllowedRequests{ChatCompletionStream: true, Responses: true}, false},
		{"chat stream target allowed", schemas.ChatCompletionStreamRequest, schemas.ResponsesRequest, "responses-only", &schemas.AllowedRequests{ResponsesStream: true}, true},
		{"chat stream unrestricted", schemas.ChatCompletionStreamRequest, schemas.ResponsesRequest, "responses-only", nil, true},
		{"text native only", schemas.TextCompletionRequest, schemas.ChatCompletionRequest, "chat-only", &schemas.AllowedRequests{TextCompletion: true}, false},
		{"text conversion allowed", schemas.TextCompletionRequest, schemas.ChatCompletionRequest, "chat-only", &schemas.AllowedRequests{ChatCompletion: true}, true},
		{"text stream native only", schemas.TextCompletionStreamRequest, schemas.ChatCompletionRequest, "chat-only", &schemas.AllowedRequests{TextCompletionStream: true, ChatCompletion: true}, false},
		{"text stream target allowed", schemas.TextCompletionStreamRequest, schemas.ChatCompletionRequest, "chat-only", &schemas.AllowedRequests{ChatCompletionStream: true}, true},
		{"catalog already supports native", schemas.ChatCompletionRequest, schemas.ResponsesRequest, "chat-only", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allowed = tc.allowed
			req := &schemas.BifrostRequest{RequestType: tc.source}
			switch tc.source {
			case schemas.ChatCompletionRequest, schemas.ChatCompletionStreamRequest:
				req.ChatRequest = &schemas.BifrostChatRequest{Provider: provider, Model: tc.model}
			case schemas.TextCompletionRequest, schemas.TextCompletionStreamRequest:
				req.TextCompletionRequest = &schemas.BifrostTextCompletionRequest{Provider: provider, Model: tc.model}
			}
			ctx := newTestContext()
			if _, _, err := p.PreLLMHook(ctx, req); err != nil {
				t.Fatal(err)
			}
			got, ok := ctx.Value(schemas.BifrostContextKeyChangeRequestType).(schemas.RequestType)
			if ok != tc.want || ok && got != tc.conversion {
				t.Fatalf("conversion = %s (%t), want %s (%t)", got, ok, tc.conversion, tc.want)
			}
		})
	}
}
