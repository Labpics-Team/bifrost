package bifrost

import (
	"bytes"
	"strings"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// An inline signature can travel with the original history on a configured
// fallback. An external reference needs its owner even after signed items.
type replayScope uint8

const (
	portableInput replayScope = iota
	signedInput
	placedInput
)

// RequiresSessionPlacement keeps automatic routing from moving stateful input.
// Explicit fallbacks are resolved by core after the session has its first choice.
func RequiresSessionPlacement(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	return sessionReplayScope(ctx, req) != portableInput
}

func responseInput(req *schemas.BifrostRequest) *schemas.BifrostResponsesRequest {
	if req.ResponsesRequest != nil {
		return req.ResponsesRequest
	}
	return req.CountTokensRequest
}

func sessionReplayScope(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) replayScope {
	return requestReplayScope(ctx, req, schemas.IsSessionAffinityActive(ctx))
}

func requestReplayScope(ctx *schemas.BifrostContext, req *schemas.BifrostRequest, includeInline bool) replayScope {
	if req == nil {
		return portableInput
	}
	r := responseInput(req)
	if req.CompactionRequest != nil && nonempty(req.CompactionRequest.PreviousResponseID) {
		return placedInput
	}
	if r.HasConversationReference() || genAIContextField(ctx, r) != "" {
		return placedInput
	}
	// Item references require a provider lookup even when the client
	// opts out of affinity. Inline checkpoints have their own wire guard.
	input, _ := encryptedReasoningCarriers(req)
	scope := portableInput
	if input != nil {
		for i := range *input {
			m := &(*input)[i]
			if m.Type != nil && *m.Type == schemas.ResponsesMessageTypeItemReference || includeInline && m.IsOpaqueHistoryItem() {
				return placedInput
			}
			if !includeInline {
				continue
			}
			switch responsesItemType(m) {
			case "code_interpreter_call", "file_search_call":
				return placedInput
			}
			if isReasoningReference(m) || len(m.ProviderNativeParts) != 0 {
				return placedInput
			}
			if m.ResponsesReasoning != nil && nonempty(m.EncryptedContent) {
				scope = signedInput
			}
			if m.Content != nil {
				scope = max(scope, blockScope(m.Content.ContentBlocks))
			}
			scope = max(scope, toolScope(m.ResponsesToolMessage))
			if scope == placedInput {
				return scope
			}
		}
	}
	if !includeInline {
		return portableInput
	}
	if r != nil && r.Params != nil {
		if hasStateReference(r.Params.ExtraParams) {
			return placedInput
		}
		for _, tool := range r.Params.Tools {
			if tool.ResponsesToolFileSearch != nil && len(tool.VectorStoreIDs) != 0 ||
				tool.ResponsesToolImageGeneration != nil && tool.InputImageMask != nil && nonempty(tool.InputImageMask.FileID) {
				return placedInput
			}
			if t := tool.ResponsesToolShell; t != nil && t.Environment != nil && (nonempty(t.Environment.ContainerID) || len(t.Environment.FileIDs) != 0) {
				return placedInput
			}
			if t := tool.ResponsesToolCodeInterpreter; t != nil {
				switch v := t.Container.(type) {
				case string:
					if v != "" && v != "auto" {
						return placedInput
					}
				case map[string]any:
					files, _ := v["file_ids"].([]any)
					ids, _ := v["file_ids"].([]string)
					if id, _ := v["id"].(string); id != "" || len(files)+len(ids) > 0 {
						return placedInput
					}
				}
			}
		}
	}
	if req.ChatRequest != nil {
		if p := req.ChatRequest.Params; p != nil {
			if hasStateReference(p.ExtraParams) {
				return placedInput
			}
			if c := p.Container; c != nil && (nonempty(c.ContainerStr) || c.ContainerObject != nil && nonempty(c.ContainerObject.ID)) {
				return placedInput
			}
		}
		for _, m := range req.ChatRequest.Input {
			if m.Content != nil {
				for _, block := range m.Content.ContentBlocks {
					if block.File != nil && nonempty(block.File.FileID) || block.ImageURLStruct != nil && nonempty(block.ImageURLStruct.FileID) {
						return placedInput
					}
				}
			}
			if m.ChatToolMessage != nil && signatureID(m.ToolCallID) {
				scope = signedInput
			}
			if m.ChatAssistantMessage == nil {
				continue
			}
			if m.Audio != nil && m.Audio.ID != "" {
				return placedInput
			}
			for _, detail := range m.ReasoningDetails {
				if nonempty(detail.Signature) || nonempty(detail.Data) {
					scope = signedInput
				}
			}
			for _, call := range m.ToolCalls {
				extra := bytes.TrimSpace(call.ExtraContent)
				if signatureID(call.ID) || nonempty(call.ThoughtSignature) ||
					len(extra) != 0 && !bytes.Equal(extra, []byte("{}")) && !bytes.Equal(extra, []byte("null")) {
					scope = signedInput
				}
			}
		}
	}
	return scope
}

func blockScope(blocks []schemas.ResponsesMessageContentBlock) replayScope {
	scope := portableInput
	for i := range blocks {
		b := &blocks[i]
		if nonempty(b.FileID) || b.ResponsesOutputMessageContentCompaction != nil {
			return placedInput
		}
		if nonempty(b.Signature) || nonempty(b.EncryptedContent) {
			scope = signedInput
		}
	}
	return scope
}

func toolScope(t *schemas.ResponsesToolMessage) replayScope {
	if t == nil {
		return portableInput
	}
	if t.EncryptedFunctionArgs != nil && len(*t.EncryptedFunctionArgs) != 0 ||
		t.ResponsesShellCall != nil && t.Environment != nil && nonempty(t.Environment.ContainerID) {
		return placedInput
	}
	scope := portableInput
	if signatureID(t.CallID) || t.ResponsesAdvisorCall != nil && nonempty(t.ResponsesAdvisorCall.EncryptedContent) {
		scope = signedInput
	}
	if t.Action != nil && t.Action.ResponsesWebSearchToolCallAction != nil {
		for _, source := range t.Action.ResponsesWebSearchToolCallAction.Sources {
			if nonempty(source.EncryptedContent) {
				scope = signedInput
			}
		}
	}
	if t.Output != nil {
		if t.Output.ResponsesComputerToolCallOutput != nil && nonempty(t.Output.ResponsesComputerToolCallOutput.FileID) {
			return placedInput
		}
		scope = max(scope, blockScope(t.Output.ResponsesFunctionToolCallOutputBlocks))
	}
	return scope
}

func hasStateReference(extra map[string]any) bool {
	for field, value := range extra {
		if value == nil {
			continue
		}
		switch field {
		case "cached_content", "cachedContent", "continuation_token", "environment_id", "container", "previous_response_id", "conversation":
			return true
		}
	}
	return false
}

func nonempty(s *string) bool { return s != nil && *s != "" }
func signatureID(s *string) bool {
	return s != nil && strings.Contains(*s, providerUtils.ThoughtSignatureSeparator)
}

// Capture the fallback's binding before dispatch. Its explicit key still wins;
// the snapshot only prevents a late result from replacing a newer binding.
func (bifrost *Bifrost) resolvePinnedFallbackKey(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string, key schemas.Key) {
	index, _ := ctx.Value(schemas.BifrostContextKeyFallbackIndex).(int)
	if index > 0 && schemas.IsSessionAffinityActive(ctx) {
		bifrost.sessionAffinity.ResolveKey(ctx, provider, model, []schemas.Key{key})
	}
}

// Only an explicit rejection before dispatching any output says that the
// *same* request may need another key. It is local to this history, never
// evidence that the credential is unhealthy for other work.
func historyRefused(err *schemas.BifrostError) bool {
	if err == nil || err.IsBifrostError || err.StatusCode == nil || err.Error == nil {
		return false
	}
	if *err.StatusCode != 400 && *err.StatusCode != 404 {
		return false
	}
	if code := err.Error.Code; code != nil && (*code == "previous_response_not_found" || *code == "conversation_not_found") {
		return true
	}
	if *err.StatusCode == 404 {
		param, _ := err.Error.Param.(string)
		switch param {
		case "previous_response_id", "conversation", "conversation.id", "file_id":
			return true
		}
		return strings.HasSuffix(param, ".file_id")
	}
	// A model rejecting the field itself will reject it on every key.
	return isEncryptedReasoningRejection(err) && !containsAnyMarker(strings.ToLower(err.Error.Message), unsupportedFieldMarkers)
}

const resumeHistory = "Restore access to the original project, or export the saved conversation and start a new session with that transcript and the completed tool results."

// ExplainHistoryRefusal keeps the provider code intact so a client can
// recover automatically, and gives the user a way out if it cannot.
func ExplainHistoryRefusal(err *schemas.BifrostError) bool {
	if !historyRefused(err) {
		return false
	}
	if !strings.HasSuffix(err.Error.Message, resumeHistory) {
		err.Error.Message = strings.TrimSuffix(err.Error.Message, ".") + ". " + resumeHistory
	}
	return true
}
