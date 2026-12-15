package bifrost

import (
	"bytes"
	"strings"
	"time"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// Only native affinity is a soft preference. Explicit pins and custom policies
// keep their contract. Raw streams and opaque replay keep their existing key:
// accepting a request on another credential does not prove state portability.
func sessionRetryKey(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string, req *schemas.BifrostRequest) string {
	if index, _ := ctx.Value(schemas.BifrostContextKeyFallbackIndex).(int); index > 0 {
		return ""
	}
	resolved, _ := ctx.Value(sessionAffinityResolvedKey).(sessionResolution)
	if resolved.keyID == "" || resolved.keyRoute != (schemas.Route{Provider: provider, Model: model}) || req == nil {
		return ""
	}
	if raw, _ := ctx.Value(schemas.BifrostContextKeyUseRawRequestBody).(bool); raw {
		return ""
	}
	if large, _ := ctx.Value(schemas.BifrostContextKeyLargePayloadMode).(bool); large {
		return ""
	}
	switch {
	case req.ChatRequest != nil:
		if len(req.ChatRequest.RawRequestBody) != 0 {
			return ""
		}
	case req.ResponsesRequest != nil:
		if len(req.ResponsesRequest.RawRequestBody) != 0 {
			return ""
		}
	default:
		return ""
	}
	if resolved.scope != portableInput {
		return ""
	}
	return resolved.keyID
}

// A provider extension of unknown meaning is not proof of a reference. Keep
// its key preference, but only actual state constrains the whole route.
type replayScope uint8

const (
	portableInput replayScope = iota
	unknownInput
	placedInput
)

// RequiresSessionPlacement lets a routing hook preserve a named destination
// when changing it could sever a continuation before affinity can run.
func RequiresSessionPlacement(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	return replayOf(ctx, req) == placedInput
}

func replayOf(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) replayScope {
	if req == nil {
		return portableInput
	}
	scope := portableInput
	r := req.ResponsesRequest
	if r == nil {
		r = req.CountTokensRequest
	}
	if req.CompactionRequest != nil && nonempty(req.CompactionRequest.PreviousResponseID) {
		return placedInput
	}
	if r.UsesStoredContext() {
		return placedInput
	}
	if !schemas.IsSessionAffinityActive(ctx) {
		return portableInput
	}
	if r != nil && r.Params != nil {
		scope = extensionScope(r.Params.ExtraParams)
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
			switch tool.Type {
			case schemas.ResponsesToolTypeFunction, schemas.ResponsesToolTypeCustom, schemas.ResponsesToolTypeNamespace,
				schemas.ResponsesToolTypeLocalShell, schemas.ResponsesToolTypeApplyPatch, schemas.ResponsesToolTypeToolSearch:
			default:
				scope = max(scope, unknownInput)
			}
		}
	}
	if input, _ := encryptedReasoningCarriers(req); input != nil {
		for i := range *input {
			m := &(*input)[i]
			switch responsesItemType(m) {
			case "", "message", "reasoning", "function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output":
			case "item_reference", "compaction", "code_interpreter_call", "file_search_call":
				return placedInput
			default:
				scope = max(scope, unknownInput)
			}
			if isReasoningReference(m) || len(m.ProviderNativeParts) != 0 {
				return placedInput
			}
			if m.ResponsesReasoning != nil && nonempty(m.EncryptedContent) {
				return placedInput
			}
			if m.Content != nil && hasPlacedBlocks(m.Content.ContentBlocks) || hasPlacedToolState(m.ResponsesToolMessage) {
				return placedInput
			}
		}
	}
	if req.ChatRequest != nil {
		if p := req.ChatRequest.Params; p != nil {
			scope = max(scope, extensionScope(p.ExtraParams))
			if c := p.Container; c != nil && (nonempty(c.ContainerStr) || c.ContainerObject != nil && nonempty(c.ContainerObject.ID)) {
				return placedInput
			}
			for _, tool := range p.Tools {
				if tool.Type != schemas.ChatToolTypeFunction && tool.Type != schemas.ChatToolTypeCustom {
					scope = max(scope, unknownInput)
				}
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
				return placedInput
			}
			if m.ChatAssistantMessage == nil {
				continue
			}
			if m.Audio != nil && m.Audio.ID != "" {
				return placedInput
			}
			for _, detail := range m.ReasoningDetails {
				if nonempty(detail.Signature) || nonempty(detail.Data) {
					return placedInput
				}
			}
			for _, call := range m.ToolCalls {
				extra := bytes.TrimSpace(call.ExtraContent)
				if signatureID(call.ID) || nonempty(call.ThoughtSignature) ||
					len(extra) != 0 && !bytes.Equal(extra, []byte("{}")) && !bytes.Equal(extra, []byte("null")) {
					return placedInput
				}
			}
		}
	}
	return scope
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

func extensionScope(extra map[string]any) replayScope {
	scope := portableInput
	for field, value := range extra {
		if value == nil {
			continue
		}
		switch field {
		case "cached_content", "cachedContent", "continuation_token", "environment_id", "container", "previous_response_id", "conversation":
			return placedInput
		case "cache_control", "stop", "seed", "top_p", "top_k", "speed", "response_schema":
		default:
			scope = unknownInput
		}
	}
	return scope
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

// Bounded rent uses the gateway's existing pause and request
// budgets. It grants no additional attempt and invents no recovery deadline.
func sessionRetryWaitFits(ctx *schemas.BifrostContext, pause, maximum time.Duration) bool {
	if ctx.Err() != nil || pause > maximum {
		return false
	}
	if deadline, ok := ctx.Deadline(); ok && pause >= time.Until(deadline) {
		return false
	}
	return true
}
