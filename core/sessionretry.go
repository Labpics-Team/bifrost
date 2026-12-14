package bifrost

import (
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
	if hasOpaqueSessionState(req) {
		return ""
	}
	return resolved.keyID
}

// Inspect the carriers core already preserves, without rewriting or copying a
// conversation. Cache-control and plain reasoning text are not opaque state.
func hasOpaqueSessionState(req *schemas.BifrostRequest) bool {
	if req == nil {
		return false
	}
	if r := req.ResponsesRequest; r != nil && r.Params != nil {
		if nonempty(r.Params.PreviousResponseID) || r.Params.Conversation != nil || len(r.Params.ExtraParams) != 0 {
			return true
		}
		for _, tool := range r.Params.Tools {
			if tool.Type != schemas.ResponsesToolTypeFunction && tool.Type != schemas.ResponsesToolTypeCustom {
				return true
			}
		}
	}
	if input, _ := encryptedReasoningCarriers(req); input != nil {
		for i := range *input {
			m := &(*input)[i]
			switch responsesItemType(m) {
			case "", "message", "reasoning", "function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output":
			default:
				return true // Native tool/resource history stays on its current placement.
			}
			if isReasoningReference(m) || len(m.ProviderNativeParts) != 0 {
				return true
			}
			if m.ResponsesReasoning != nil && nonempty(m.EncryptedContent) {
				return true
			}
			if m.ResponsesToolMessage != nil && signatureID(m.CallID) {
				return true
			}
			if m.Content != nil {
				for _, block := range m.Content.ContentBlocks {
					if nonempty(block.Signature) || nonempty(block.EncryptedContent) || nonempty(block.FileID) || block.ResponsesOutputMessageContentCompaction != nil {
						return true
					}
				}
			}
		}
	}
	if req.ChatRequest != nil {
		if p := req.ChatRequest.Params; p != nil {
			if p.Container != nil || len(p.ExtraParams) != 0 {
				return true
			}
			for _, tool := range p.Tools {
				if tool.Type != schemas.ChatToolTypeFunction && tool.Type != schemas.ChatToolTypeCustom {
					return true
				}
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
				if signatureID(call.ID) || nonempty(call.ThoughtSignature) || len(call.ExtraContent) != 0 {
					return true
				}
			}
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
