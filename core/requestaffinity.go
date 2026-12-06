package bifrost

import (
	"bytes"
	"encoding/json"
	"slices"

	"github.com/maximhq/bifrost/core/providers/gemini"
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// A same-key compatibility repair may strip a rejected token. That does not
// grant permission to move the original stateful request to another origin.
func requestRequiresAffinity(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	if ctx == nil {
		return RequestRequiresAffinity(nil, req)
	}
	if ctx.RequestAffinity() == schemas.RequestAffinityRequired {
		return true
	}
	if reference := requestContinuationReference(ctx, req); reference != "" {
		ctx.RequireRequestContinuation(reference)
	} else if RequestRequiresAffinity(ctx, req) {
		ctx.RequireRequestAffinity()
	}
	return ctx.RequestRequiresAffinity()
}

// A reused or derived context begins a new logical request before any routing
// hook runs. Later phases may add a requirement, but cannot make it portable.
func beginRequestAffinity(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) {
	ctx.ResetRequestAffinity()
	requestRequiresAffinity(ctx, req)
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
	if rawRequestAffinity(ctx) != schemas.RequestAffinityPortable {
		return true
	}
	return typedRequestRequiresAffinity(req, nil)
}

// Raw forwarding and the typed projection are independent sources of state.
// Neither can make the other portable, even if a converter omitted its fields.
func rawRequestAffinity(ctx *schemas.BifrostContext) schemas.RequestAffinity {
	if ctx == nil {
		return schemas.RequestAffinityPortable
	}
	if isLargePayloadPassthrough(ctx) {
		return schemas.RequestAffinityRequired
	}
	if ctx.Value(schemas.BifrostContextKeyUseRawRequestBody) != true {
		return schemas.RequestAffinityPortable
	}
	affinity, _ := ctx.Value(schemas.BifrostContextKeyRawRequestBodyAffinity).(schemas.RequestAffinity)
	return affinity
}

// The provider's placement contract covers one previous response, not other
// state carried beside it or introduced earlier in the hook chain.
func requestHasOnlyContinuationReference(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	reference := requestContinuationReference(ctx, req)
	return reference != "" && ctx.RequestAllowsContinuationPlacement(reference)
}

// requestContinuationReference classifies only the current payload. Retaining
// it is separate so the public classifier remains pure and hooks cannot erase
// constraints that an earlier payload established.
func requestContinuationReference(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) string {
	if req == nil || req.ResponsesRequest == nil || req.ResponsesRequest.Params == nil ||
		!affinityReference(req.ResponsesRequest.Params.PreviousResponseID) {
		return ""
	}
	switch rawRequestAffinity(ctx) {
	case schemas.RequestAffinityPortable, schemas.RequestAffinityContinuation:
	default:
		return ""
	}
	if typedRequestRequiresAffinity(req, req.ResponsesRequest) {
		return ""
	}
	return *req.ResponsesRequest.Params.PreviousResponseID
}

// continuation, when set, accounts only for that request's previous response.
// All other typed fields remain independent placement constraints.
func typedRequestRequiresAffinity(req *schemas.BifrostRequest, continuation *schemas.BifrostResponsesRequest) bool {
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
						part.ImageURLStruct != nil && (affinityReference(part.ImageURLStruct.FileID) || providerUtils.IsStoredResourceURI(part.ImageURLStruct.URL)) {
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
			if r != continuation && affinityReference(p.PreviousResponseID) || p.Conversation != nil || affinityExtraParams(p.ExtraParams) {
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
		if m.ResponsesToolMessage != nil && m.Caller != nil &&
			(m.Caller.Type != "" && m.Caller.Type != "direct" || affinityReference(m.Caller.ToolID)) {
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
		if part.ResponsesOutputMessageContentText != nil {
			for _, citation := range part.Annotations {
				if affinityReference(citation.FileID) || affinityReference(citation.ContainerID) || affinityReference(citation.EncryptedIndex) {
					return true
				}
			}
		}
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
	return uri != nil && providerUtils.IsStoredResourceURI(*uri)
}

// Resource access belongs to the input, including media operations that do not
// carry conversation history. Inline bytes and public URLs remain portable.
func affinityResourceInputs(req *schemas.BifrostRequest) bool {
	if r := req.SpeechRequest; r != nil && r.Params != nil &&
		(len(r.Params.PronunciationDictionaryLocators) > 0 || affinityExtraParams(r.Params.ExtraParams) ||
			r.Params.VoiceConfig != nil && affinityReference(r.Params.VoiceConfig.Voice) &&
				(r.Provider == schemas.Elevenlabs || !slices.Contains(schemas.StandardProviders, r.Provider))) {
		return true
	}
	if r := req.TranscriptionRequest; r != nil && r.Params != nil && affinityExtraParams(r.Params.ExtraParams) {
		return true
	}
	if r := req.ImageGenerationRequest; r != nil && r.Params != nil && affinityExtraParams(r.Params.ExtraParams) {
		return true
	}
	if r := req.ImageEditRequest; r != nil && r.Params != nil && affinityExtraParams(r.Params.ExtraParams) {
		return true
	}
	if r := req.VideoGenerationRequest; r != nil && r.Params != nil &&
		(affinityExtraParams(r.Params.ExtraParams) || affinityVideoExtraParams(r.Params.ExtraParams)) {
		return true
	}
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
			if providerUtils.IsStoredResourceURI(uri) {
				return true
			}
		}
	}
	if r := req.ImageEditRequest; r != nil && r.Input != nil {
		for _, input := range r.Input.Images {
			if providerUtils.IsStoredResourceURI(input.URL) {
				return true
			}
		}
	}
	if r := req.VideoGenerationRequest; r != nil && r.Input != nil &&
		(affinityResourceReference(r.Input.InputReference) || affinityResourceReference(r.Input.VideoURI)) {
		return true
	}
	if r := req.VideoEditRequest; r != nil && r.Input != nil && (r.Input.Video.ID != "" || providerUtils.IsStoredResourceURI(r.Input.Video.URL)) {
		return true
	}
	if r := req.DecisionRequest; r != nil {
		for _, message := range r.Input.Messages {
			if affinityDecisionParts(message.Content.Parts) || message.Output != nil && affinityDecisionParts(message.Output.Parts) {
				return true
			}
		}
	}
	return false
}

func affinityDecisionParts(parts []schemas.DecisionInputPart) bool {
	for _, part := range parts {
		if affinityReference(part.ID) || affinityResourceReference(part.URL) || affinityResourceReference(part.ImageURL) {
			return true
		}
	}
	return false
}

// These native video fields survive neutral ingress in ExtraParams. Inspect
// their known representations without serializing media or retaining its bytes.
func affinityVideoExtraParams(params map[string]any) bool {
	if len(params) == 0 {
		return false
	}
	for _, field := range []string{"lastFrame", "referenceImages", "storageURI", "last_frame", "reference_images", "reference_videos", "reference_audios"} {
		if affinityVideoResource(params[field], 0) {
			return true
		}
	}
	return false
}

func affinityVideoImage(image *gemini.VideoImageData) bool {
	return image != nil && (affinityResourceReference(image.GCSURI) ||
		image.FileData != nil && providerUtils.IsStoredResourceURI(image.FileData.FileURI))
}

func affinityVideoResource(value any, depth int) bool {
	// SDK maps may be cyclic. Known media shapes are shallow; an unbounded
	// representation cannot establish portability.
	if depth > 16 {
		return true
	}
	switch v := value.(type) {
	case nil:
		return false
	case string:
		return providerUtils.IsStoredResourceURI(v)
	case *string:
		return affinityResourceReference(v)
	case gemini.VideoImageData:
		return affinityVideoImage(&v)
	case *gemini.VideoImageData:
		return affinityVideoImage(v)
	case gemini.VideoReferenceImage:
		return affinityVideoImage(&v.Image)
	case *gemini.VideoReferenceImage:
		return v != nil && affinityVideoImage(&v.Image)
	case gemini.FileData:
		return providerUtils.IsStoredResourceURI(v.FileURI)
	case *gemini.FileData:
		return v != nil && providerUtils.IsStoredResourceURI(v.FileURI)
	case []gemini.VideoReferenceImage:
		for i := range v {
			if affinityVideoImage(&v[i].Image) {
				return true
			}
		}
	case []string:
		for _, uri := range v {
			if providerUtils.IsStoredResourceURI(uri) {
				return true
			}
		}
	case []any:
		for _, item := range v {
			if affinityVideoResource(item, depth+1) {
				return true
			}
		}
	case []map[string]any:
		for _, item := range v {
			if affinityVideoResource(item, depth+1) {
				return true
			}
		}
	case map[string]any:
		for _, field := range []string{"image", "gcsUri", "fileData", "fileUri"} {
			if affinityVideoResource(v[field], depth+1) {
				return true
			}
		}
	default:
		// Native converters may decode other SDK representations. Routing has
		// no portability evidence for them and does not parse the payload again.
		return affinityExtraValue(value)
	}
	return false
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

// Empty optional resource fields do not make a request stateful. A value of an
// unknown representation cannot establish portability without parsing it again.
func affinityExtraValue(value any) bool {
	switch v := value.(type) {
	case nil:
		return false
	case string:
		return v != ""
	case *string:
		return v != nil && *v != ""
	case []string:
		return len(v) > 0
	case []any:
		return len(v) > 0
	case json.RawMessage:
		v = bytes.TrimSpace(v)
		return len(v) > 0 && !bytes.Equal(v, []byte("null")) && !bytes.Equal(v, []byte(`""`)) && !bytes.Equal(v, []byte("[]"))
	default:
		return true
	}
}

// A message-thread continuation reads a turn stored by the provider. Creating
// a thread from complete input is portable; unknown thread forms cannot prove
// that they are independent of credentials. Cache diagnostics are separate:
// a missing fingerprint does not prevent the provider from serving the request.
func affinityMessageThread(value any) bool {
	switch thread := value.(type) {
	case nil:
		return false
	case map[string]any:
		if len(thread) == 0 {
			return false
		}
		return len(thread) != 1 || thread["type"] != "create"
	case map[string]string:
		if len(thread) == 0 {
			return false
		}
		return len(thread) != 1 || thread["type"] != "create"
	default:
		return affinityExtraValue(value)
	}
}

func affinityExtraParams(params map[string]any) bool {
	if len(params) == 0 {
		return false
	}
	if affinityMessageThread(params["thread"]) {
		return true
	}
	if native := params["gemini_native_tools"]; native != nil {
		if tools, ok := native.([]gemini.Tool); ok {
			for _, tool := range tools {
				if tool.RequestAffinity() != schemas.RequestAffinityPortable {
					return true
				}
			}
		} else {
			// Unknown native tool representations do not establish that their
			// resources are independent of credentials.
			return true
		}
	}
	for _, field := range []string{
		"previous_response_id", "conversation", "continuation_token", "cached_content", "cachedContent", "container",
		"environment", "environment_id", "fallback_credit_token", "previous_request_ids", "next_request_ids",
		"pronunciation_dictionary_locators", "draft_task_id",
	} {
		if affinityExtraValue(params[field]) {
			return true
		}
	}
	if uri, ok := schemas.SafeExtractStringPointer(params["cloud_storage_url"]); ok && uri != nil && providerUtils.IsStoredResourceURI(*uri) {
		return true
	}
	return false
}
