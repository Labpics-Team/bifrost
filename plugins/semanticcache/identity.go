package semanticcache

import (
	"crypto/sha256"
	"fmt"
	"strings"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
)

// A new identity revision prevents both lookup paths from reading entries
// created by the old lossy identity. Backend retention or operator cleanup
// removes the obsolete entries.
const cacheIdentityRevision = "typed-exact-v2"

type cachePayload struct {
	family     schemas.RequestType
	parameters any
	extra      map[string]any
	raw        []byte
}

// Select the actual native parameter type, not a field-by-field projection
// that needs to be updated for every new model feature. ExtraParams is the
// native extension bag deliberately excluded from JSON serialization.
func payloadForCache(req *schemas.BifrostRequest) (cachePayload, error) {
	switch req.RequestType {
	case schemas.TextCompletionRequest, schemas.TextCompletionStreamRequest:
		if r := req.TextCompletionRequest; r != nil {
			p := cachePayload{family: schemas.TextCompletionRequest, parameters: r.Params, raw: r.RawRequestBody}
			if r.Params != nil {
				p.extra = r.Params.ExtraParams
			}
			return p, nil
		}
	case schemas.ChatCompletionRequest, schemas.ChatCompletionStreamRequest:
		if r := req.ChatRequest; r != nil {
			p := cachePayload{family: schemas.ChatCompletionRequest, parameters: r.Params, raw: r.RawRequestBody}
			if r.Params != nil {
				p.extra = r.Params.ExtraParams
			}
			return p, nil
		}
	case schemas.ResponsesRequest, schemas.ResponsesStreamRequest, schemas.WebSocketResponsesRequest:
		if r := req.ResponsesRequest; r != nil {
			p := cachePayload{family: schemas.ResponsesRequest, parameters: r.Params, raw: r.RawRequestBody}
			if r.Params != nil {
				p.extra = r.Params.ExtraParams
			}
			return p, nil
		}
	case schemas.SpeechRequest, schemas.SpeechStreamRequest:
		if r := req.SpeechRequest; r != nil {
			p := cachePayload{family: schemas.SpeechRequest, parameters: r.Params, raw: r.RawRequestBody}
			if r.Params != nil {
				p.extra = r.Params.ExtraParams
			}
			return p, nil
		}
	case schemas.EmbeddingRequest:
		if r := req.EmbeddingRequest; r != nil {
			p := cachePayload{family: schemas.EmbeddingRequest, parameters: r.Params, raw: r.RawRequestBody}
			if r.Params != nil {
				p.extra = r.Params.ExtraParams
			}
			return p, nil
		}
	case schemas.TranscriptionRequest, schemas.TranscriptionStreamRequest:
		if r := req.TranscriptionRequest; r != nil {
			p := cachePayload{family: schemas.TranscriptionRequest, parameters: r.Params, raw: r.RawRequestBody}
			if r.Params != nil {
				p.extra = r.Params.ExtraParams
			}
			return p, nil
		}
	case schemas.ImageGenerationRequest, schemas.ImageGenerationStreamRequest:
		if r := req.ImageGenerationRequest; r != nil {
			p := cachePayload{family: schemas.ImageGenerationRequest, parameters: r.Params, raw: r.RawRequestBody}
			if r.Params != nil {
				p.extra = r.Params.ExtraParams
			}
			return p, nil
		}
	}
	return cachePayload{}, fmt.Errorf("no cache payload for %s", req.RequestType)
}

// Both exact and approximate matches use the complete native parameters,
// explicit identity scope and structural conversation scope. Approximation
// is confined to the last user text rather than prior history, tool results,
// system/developer instructions, media or opaque provider state.
func (plugin *Plugin) buildRequestMetadataForCaching(state *cacheState, req *schemas.BifrostRequest) (map[string]interface{}, error) {
	payload, err := payloadForCache(req)
	if err != nil {
		return nil, err
	}
	metadata := map[string]interface{}{
		"identity_revision": cacheIdentityRevision,
		"stream":            bifrost.IsStreamRequestType(req.RequestType),
		"request_family":    payload.family,
		"parameters":        payload.parameters,
		"extra_parameters":  payload.extra,
	}
	if state != nil && state.IdentityScope != nil {
		metadata["identity_scope"] = state.IdentityScope
	}
	// The same extension bag may override native fields or be ignored by the
	// outbound serializer. Both cache paths must distinguish those requests.
	metadata["passthrough_extra_parameters"] = state != nil && state.PassthroughExtraParams
	if state != nil && state.RawBody {
		if len(payload.raw) == 0 {
			return nil, fmt.Errorf("raw request identity unavailable")
		}
		metadata["wire_body_sha256"] = fmt.Sprintf("%x", sha256.Sum256(payload.raw))
		metadata["wire_integration"] = state.Integration
	}
	if r := req.EmbeddingRequest; r != nil {
		// Per-item overrides have their own native extension bags.
		extras := make([]map[string]any, len(r.Input))
		for i, item := range r.Input {
			if item.Params != nil {
				extras[i] = item.Params.ExtraParams
			}
		}
		metadata["embedding_item_extras"] = extras
	}
	if r := req.ChatRequest; r != nil && r.Params != nil {
		for i, tool := range r.Params.Tools {
			if tool.GatewayAutoExecute {
				metadata[fmt.Sprintf("gateway_owned_tool_%d", i)] = true
			}
		}
	}
	if r := req.ResponsesRequest; r != nil && r.Params != nil {
		for i, tool := range r.Params.Tools {
			if tool.GatewayAutoExecute {
				metadata[fmt.Sprintf("gateway_owned_tool_%d", i)] = true
			}
		}
	}
	// The provider-native parts are in-process state, intentionally omitted
	// by the public ResponsesMessage JSON contract.
	if r := req.ResponsesRequest; r != nil {
		for i, item := range r.Input {
			if len(item.ProviderNativeParts) != 0 {
				metadata[fmt.Sprintf("provider_native_part_%d", i)] = fmt.Sprintf("%x", sha256.Sum256(item.ProviderNativeParts))
			}
		}
	}
	scope, text := plugin.conversationScope(state, req)
	metadata["conversation_scope"] = scope
	if state != nil {
		state.SemanticText = text
	}
	return metadata, nil
}

// conversationScope retains every native item except the selected text.
// Only the last user message is allowed to vary under an explicitly enabled
// semantic lookup. Copies never mutate the inference request.
func (plugin *Plugin) conversationScope(state *cacheState, req *schemas.BifrostRequest) (any, string) {
	switch input := plugin.getInputForCaching(state, req).(type) {
	case []schemas.ChatMessage:
		messages := append([]schemas.ChatMessage(nil), input...)
		var text []string
		for i := len(messages) - 1; i >= 0; i-- {
			if messages[i].Role != schemas.ChatMessageRoleUser {
				continue
			}
			if c := messages[i].Content; c != nil {
				copy := *c
				if copy.ContentStr != nil {
					text = append(text, *copy.ContentStr)
					copy.ContentStr = schemas.Ptr("")
				}
				copy.ContentBlocks = append([]schemas.ChatContentBlock(nil), c.ContentBlocks...)
				for j := range copy.ContentBlocks {
					b := &copy.ContentBlocks[j]
					if b.Type == schemas.ChatContentBlockTypeText && b.Text != nil {
						text = append(text, *b.Text)
						b.Text = schemas.Ptr("")
					}
				}
				messages[i].Content = &copy
			}
			break
		}
		return messages, strings.Join(text, "\n")
	case []schemas.ResponsesMessage:
		messages := append([]schemas.ResponsesMessage(nil), input...)
		var text []string
		for i := len(messages) - 1; i >= 0; i-- {
			if messages[i].Role == nil || *messages[i].Role != schemas.ResponsesInputMessageRoleUser ||
				messages[i].Type != nil && *messages[i].Type != schemas.ResponsesMessageTypeMessage {
				continue
			}
			if c := messages[i].Content; c != nil {
				copy := *c
				if copy.ContentStr != nil {
					text = append(text, *copy.ContentStr)
					copy.ContentStr = schemas.Ptr("")
				}
				copy.ContentBlocks = append([]schemas.ResponsesMessageContentBlock(nil), c.ContentBlocks...)
				for j := range copy.ContentBlocks {
					b := &copy.ContentBlocks[j]
					if b.Type == schemas.ResponsesInputMessageContentBlockTypeText && b.Text != nil {
						text = append(text, *b.Text)
						b.Text = schemas.Ptr("")
					}
				}
				messages[i].Content = &copy
			}
			break
		}
		return messages, strings.Join(text, "\n")
	case *schemas.TextCompletionInput:
		if input != nil {
			// Preserve the shape and batch cardinality for semantic matches.
			copy := *input
			if copy.PromptStr != nil {
				copy.PromptStr = schemas.Ptr("")
				return &copy, *input.PromptStr
			}
			if input.PromptArray != nil {
				if len(input.PromptArray) == 1 {
					copy.PromptArray = []string{""}
					return &copy, input.PromptArray[0]
				}
				// One embedding cannot compare independent prompts by position.
				// Preserve the complete batch and leave it on the direct path.
				return input, ""
			}
		}
	case *schemas.SpeechInput:
		if input != nil {
			return nil, input.Input
		}
	case *schemas.ImageGenerationInput:
		if input != nil {
			return nil, input.Prompt
		}
	}
	return nil, ""
}
