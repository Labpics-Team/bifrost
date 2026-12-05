package bifrost

import (
	"strings"

	"github.com/maximhq/bifrost/core/providers/gemini"
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

const requestAffinityRequiredKey schemas.BifrostContextKey = "bifrost-request-affinity-required"

// A same-key compatibility repair may strip a rejected token. That does not
// grant permission to move the original stateful request to another origin.
func requestRequiresAffinity(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	if ctx != nil {
		if required, _ := ctx.Value(requestAffinityRequiredKey).(bool); required {
			return true
		}
	}
	return RequestRequiresAffinity(ctx, req)
}

// RequestRequiresAffinity reports whether a request carries stored resources or
// opaque provider state. A healthy key for the same model is not evidence that
// it can read another key's response, files, container or signed history. Routing
// may keep the existing placement; only an explicit provider placement contract
// can establish interchangeable keys for a continuation.
//
// Ordinary text history, tool arguments and prompt-cache hints remain portable.
// Unknown input item kinds and native replay fragments are conservative: their
// representation does not establish that they are independent of credentials.
func RequestRequiresAffinity(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	if req == nil {
		return false
	}
	if ctx != nil {
		// The HTTP integrations attest that their parsed body was projected into
		// the typed request. A raw-only SDK call has no such evidence. Do not
		// parse its body again or infer portability from a partial typed shadow.
		useRaw, _ := ctx.Value(schemas.BifrostContextKeyUseRawRequestBody).(bool)
		normalized, _ := ctx.Value(schemas.BifrostContextKeyRawRequestBodyNormalized).(bool)
		if useRaw && !normalized || isLargePayloadPassthrough(ctx) {
			return true
		}
	}
	if isKeyScopedLookupRequest(req) || isBatchRequestType(req.RequestType) ||
		isContainerRequestType(req.RequestType) || isCachedContentRequestType(req.RequestType) ||
		isFileRequestType(req.RequestType) && req.RequestType != schemas.FileUploadRequest ||
		isPassthroughRequestType(req.RequestType) {
		return true
	}
	if affinityResourceInputs(req) {
		return true
	}
	if r := req.ChatRequest; r != nil {
		if p := r.Params; p != nil {
			if p.Container != nil && (affinityReference(p.Container.ContainerStr) ||
				p.Container.ContainerObject != nil && (affinityReference(p.Container.ContainerObject.ID) || len(p.Container.ContainerObject.Skills) > 0)) {
				return true
			}
			if affinityExtraParams(p.ExtraParams) {
				return true
			}
		}
		for i := range r.Input {
			m := &r.Input[i]
			if a := m.ChatAssistantMessage; a != nil {
				if a.Audio != nil && a.Audio.ID != "" || len(a.Context) > 0 {
					return true
				}
				for _, detail := range a.ReasoningDetails {
					if affinityReference(detail.Signature) || affinityReference(detail.Data) {
						return true
					}
				}
				for _, call := range a.ToolCalls {
					if len(call.ExtraContent) > 0 || affinitySignedCallID(call.ID) {
						return true
					}
				}
			}
			if m.ChatToolMessage != nil && affinitySignedCallID(m.ToolCallID) {
				return true
			}
			if m.Content != nil {
				for _, part := range m.Content.ContentBlocks {
					if part.File != nil && (affinityReference(part.File.FileID) || affinityResourceReference(part.File.FileURL)) ||
						part.ImageURLStruct != nil && (affinityReference(part.ImageURLStruct.FileID) || affinityResourceURI(part.ImageURLStruct.URL)) {
						return true
					}
				}
			}
		}
	}
	for _, r := range []*schemas.BifrostResponsesRequest{req.ResponsesRequest, req.CountTokensRequest} {
		if r == nil {
			continue
		}
		if p := r.Params; p != nil {
			if affinityReference(p.PreviousResponseID) || p.Conversation != nil || affinityExtraParams(p.ExtraParams) {
				return true
			}
			for _, tool := range p.Tools {
				if tool.ResponsesToolFileSearch != nil && len(tool.VectorStoreIDs) > 0 {
					return true
				}
				if tool.ResponsesToolCodeInterpreter != nil && affinityContainer(tool.Container) {
					return true
				}
				if shell := tool.ResponsesToolShell; shell != nil && shell.Environment != nil &&
					(affinityReference(shell.Environment.ContainerID) || len(shell.Environment.FileIDs) > 0 || len(shell.Environment.Skills) > 0) {
					return true
				}
				if tool.ResponsesToolImageGeneration != nil && tool.InputImageMask != nil && affinityReference(tool.InputImageMask.FileID) {
					return true
				}
			}
		}
		if affinityResponsesInput(r.Input) {
			return true
		}
	}
	if r := req.CompactionRequest; r != nil {
		return affinityReference(r.PreviousResponseID) || affinityExtraParams(r.ExtraParams) || affinityResponsesInput(r.Input)
	}
	return false
}

func affinityReference(value *string) bool {
	return value != nil && *value != ""
}

func affinityResponsesInput(input []schemas.ResponsesMessage) bool {
	for i := range input {
		m := &input[i]
		if m.Type != nil {
			switch *m.Type {
			case schemas.ResponsesMessageTypeMessage, schemas.ResponsesMessageTypeReasoning,
				schemas.ResponsesMessageTypeFunctionCall, schemas.ResponsesMessageTypeFunctionCallOutput,
				schemas.ResponsesMessageTypeCustomToolCall, schemas.ResponsesMessageTypeCustomToolCallOutput,
				schemas.ResponsesMessageTypeRefusal:
			default:
				return true
			}
		}
		if len(m.ProviderNativeParts) > 0 || m.ResponsesReasoning != nil && affinityReference(m.EncryptedContent) {
			return true
		}
		if m.Content != nil && affinityResponseParts(m.Content.ContentBlocks) {
			return true
		}
		if m.ResponsesToolMessage != nil && (affinitySignedCallID(m.CallID) ||
			m.Output != nil && affinityResponseParts(m.Output.ResponsesFunctionToolCallOutputBlocks)) {
			return true
		}
	}
	return false
}

func affinityResponseParts(parts []schemas.ResponsesMessageContentBlock) bool {
	for _, part := range parts {
		if affinityReference(part.FileID) || affinityReference(part.Signature) || affinityReference(part.EncryptedContent) ||
			part.ResponsesOutputMessageContentCompaction != nil ||
			part.ResponsesInputMessageContentBlockFile != nil && affinityResourceReference(part.FileURL) ||
			part.ResponsesInputMessageContentBlockImage != nil && affinityResourceReference(part.ImageURL) {
			return true
		}
	}
	return false
}

func affinitySignedCallID(id *string) bool {
	return id != nil && providerUtils.StripThoughtSignature(*id) != *id
}

func affinityResourceReference(uri *string) bool {
	return uri != nil && affinityResourceURI(*uri)
}

// Resource access belongs to the input, including media operations that do not
// carry conversation history. Inline bytes and public URLs remain portable.
func affinityResourceInputs(req *schemas.BifrostRequest) bool {
	if r := req.EmbeddingRequest; r != nil {
		for _, item := range r.Input {
			for _, part := range item.Content {
				for _, media := range []*schemas.EmbeddingMediaPart{part.Image, part.Audio, part.File, part.Video} {
					if media != nil && affinityResourceReference(media.URL) {
						return true
					}
				}
			}
		}
	}
	if r := req.OCRRequest; r != nil && (affinityResourceReference(r.Document.DocumentURL) || affinityResourceReference(r.Document.ImageURL)) {
		return true
	}
	if r := req.ImageGenerationRequest; r != nil && r.Params != nil {
		for _, uri := range r.Params.InputImages {
			if affinityResourceURI(uri) {
				return true
			}
		}
	}
	if r := req.ImageEditRequest; r != nil && r.Input != nil {
		for _, input := range r.Input.Images {
			if affinityResourceURI(input.URL) {
				return true
			}
		}
	}
	if r := req.VideoGenerationRequest; r != nil && r.Input != nil &&
		(affinityResourceReference(r.Input.InputReference) || affinityResourceReference(r.Input.VideoURI)) {
		return true
	}
	if r := req.VideoEditRequest; r != nil && r.Input != nil && (r.Input.Video.ID != "" || affinityResourceURI(r.Input.Video.URL)) {
		return true
	}
	if r := req.DecisionRequest; r != nil {
		for _, message := range r.Input.Messages {
			parts := message.Content.Parts
			if message.Output != nil {
				parts = message.Output.Parts
			}
			for _, part := range parts {
				if affinityReference(part.ID) || affinityResourceReference(part.URL) || affinityResourceReference(part.ImageURL) {
					return true
				}
			}
		}
	}
	return false
}

// A provider file URI names stored data, unlike a public URL or inline data.
// Cloud storage URIs likewise depend on the serving credential's access.
func affinityResourceURI(uri string) bool {
	if strings.HasPrefix(uri, "gs://") || strings.HasPrefix(uri, "s3://") || strings.HasPrefix(uri, "files/") {
		return true
	}
	var rest string
	if strings.HasPrefix(uri, "https://") {
		rest = uri[len("https://"):]
	} else if strings.HasPrefix(uri, "http://") {
		rest = uri[len("http://"):]
	} else {
		// In particular, do not scan an inline data URI's encoded payload.
		return false
	}
	host, path, _ := strings.Cut(rest, "/")
	if !strings.EqualFold(host, "generativelanguage.googleapis.com") {
		return false
	}
	_, resource, _ := strings.Cut(path, "/") // API version, then resource name.
	return strings.HasPrefix(resource, "files/")
}

func affinityContainer(container any) bool {
	switch value := container.(type) {
	case nil:
		return false
	case string:
		return value != "" && value != "auto"
	case map[string]any:
		for _, field := range []string{"id", "container_id", "file_ids", "skills"} {
			if value[field] != nil {
				return true
			}
		}
		return false
	default:
		// A provider-specific container representation has no portability contract.
		return true
	}
}

func affinityExtraParams(params map[string]any) bool {
	if len(params) == 0 {
		return false
	}
	if native := params["gemini_native_tools"]; native != nil {
		if tools, ok := native.([]gemini.Tool); ok {
			for _, tool := range tools {
				if tool.Retrieval != nil {
					return true
				}
			}
		} else {
			// Unknown native tool representations do not establish that their
			// resources are independent of credentials.
			return true
		}
	}
	for _, field := range []string{"previous_response_id", "conversation", "continuation_token", "cached_content", "cachedContent", "container"} {
		value := params[field]
		if value == nil || value == "" {
			continue
		}
		return true
	}
	return false
}
