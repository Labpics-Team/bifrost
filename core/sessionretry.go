package bifrost

import (
	"bytes"
	"strings"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// RequiresSessionPlacement lets a routing hook preserve a named destination
// when changing it could sever a continuation before affinity can run.
func RequiresSessionPlacement(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	if req == nil {
		return false
	}
	r := req.ResponsesRequest
	if r == nil {
		r = req.CountTokensRequest
	}
	if req.CompactionRequest != nil && nonempty(req.CompactionRequest.PreviousResponseID) {
		return true
	}
	if r.HasConversationReference() {
		return true
	}
	// Item references require a provider lookup even when the client
	// opts out of affinity. Inline checkpoints have their own wire guard.
	input, _ := encryptedReasoningCarriers(req)
	active := schemas.IsSessionAffinityActive(ctx)
	if input != nil {
		for i := range *input {
			m := &(*input)[i]
			if m.Type != nil && (*m.Type == schemas.ResponsesMessageTypeItemReference || active && m.Type.IsCompaction()) {
				return true
			}
			if !active {
				continue
			}
			switch responsesItemType(m) {
			case "code_interpreter_call", "file_search_call":
				return true
			}
			if isReasoningReference(m) || len(m.ProviderNativeParts) != 0 {
				return true
			}
			if m.ResponsesReasoning != nil && nonempty(m.EncryptedContent) {
				return true
			}
			if m.Content != nil && hasPlacedBlocks(m.Content.ContentBlocks) || hasPlacedToolState(m.ResponsesToolMessage) {
				return true
			}
		}
	}
	if !active {
		return false
	}
	if r != nil && r.Params != nil {
		if hasStateReference(r.Params.ExtraParams) {
			return true
		}
		for _, tool := range r.Params.Tools {
			if tool.ResponsesToolFileSearch != nil && len(tool.VectorStoreIDs) != 0 ||
				tool.ResponsesToolImageGeneration != nil && tool.InputImageMask != nil && nonempty(tool.InputImageMask.FileID) {
				return true
			}
			if t := tool.ResponsesToolShell; t != nil && t.Environment != nil && (nonempty(t.Environment.ContainerID) || len(t.Environment.FileIDs) != 0) {
				return true
			}
			if t := tool.ResponsesToolCodeInterpreter; t != nil {
				switch v := t.Container.(type) {
				case string:
					if v != "" && v != "auto" {
						return true
					}
				case map[string]any:
					files, _ := v["file_ids"].([]any)
					ids, _ := v["file_ids"].([]string)
					if id, _ := v["id"].(string); id != "" || len(files)+len(ids) > 0 {
						return true
					}
				}
			}
		}
	}
	if req.ChatRequest != nil {
		if p := req.ChatRequest.Params; p != nil {
			if hasStateReference(p.ExtraParams) {
				return true
			}
			if c := p.Container; c != nil && (nonempty(c.ContainerStr) || c.ContainerObject != nil && nonempty(c.ContainerObject.ID)) {
				return true
			}
		}
		for _, m := range req.ChatRequest.Input {
			if m.Content != nil {
				for _, block := range m.Content.ContentBlocks {
					if block.File != nil && nonempty(block.File.FileID) || block.ImageURLStruct != nil && nonempty(block.ImageURLStruct.FileID) {
						return true
					}
				}
			}
			if m.ChatToolMessage != nil && signatureID(m.ToolCallID) {
				return true
			}
			if m.ChatAssistantMessage == nil {
				continue
			}
			if m.Audio != nil && m.Audio.ID != "" {
				return true
			}
			for _, detail := range m.ReasoningDetails {
				if nonempty(detail.Signature) || nonempty(detail.Data) {
					return true
				}
			}
			for _, call := range m.ToolCalls {
				extra := bytes.TrimSpace(call.ExtraContent)
				if signatureID(call.ID) || nonempty(call.ThoughtSignature) ||
					len(extra) != 0 && !bytes.Equal(extra, []byte("{}")) && !bytes.Equal(extra, []byte("null")) {
					return true
				}
			}
		}
	}
	return false
}

func hasPlacedBlocks(blocks []schemas.ResponsesMessageContentBlock) bool {
	for i := range blocks {
		b := &blocks[i]
		if nonempty(b.Signature) || nonempty(b.EncryptedContent) || nonempty(b.FileID) || b.ResponsesOutputMessageContentCompaction != nil {
			return true
		}
	}
	return false
}

func hasPlacedToolState(t *schemas.ResponsesToolMessage) bool {
	if t == nil {
		return false
	}
	if signatureID(t.CallID) || t.EncryptedFunctionArgs != nil && len(*t.EncryptedFunctionArgs) != 0 ||
		t.Output != nil && (hasPlacedBlocks(t.Output.ResponsesFunctionToolCallOutputBlocks) ||
			t.Output.ResponsesComputerToolCallOutput != nil && nonempty(t.Output.ResponsesComputerToolCallOutput.FileID)) ||
		t.ResponsesAdvisorCall != nil && nonempty(t.ResponsesAdvisorCall.EncryptedContent) ||
		t.ResponsesShellCall != nil && t.Environment != nil && nonempty(t.Environment.ContainerID) {
		return true
	}
	if t.Action != nil && t.Action.ResponsesWebSearchToolCallAction != nil {
		for _, source := range t.Action.ResponsesWebSearchToolCallAction.Sources {
			if nonempty(source.EncryptedContent) {
				return true
			}
		}
	}
	return false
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
