package gemini

import (
	"bytes"

	"github.com/bytedance/sonic"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// RequestAffinity reads the native input before a speech, image or transcription
// converter reduces it to the fields that operation can represent.
func (r *GeminiGenerationRequest) RequestAffinity() schemas.RequestAffinity {
	if r == nil || r.CachedContent != "" || r.ContinuationToken != "" || len(r.ExtraParams) > 0 {
		return schemas.RequestAffinityRequired
	}
	if r.SystemInstruction != nil && partsRequireAffinity(r.SystemInstruction.Parts, 0) {
		return schemas.RequestAffinityRequired
	}
	for i := range r.Contents {
		if partsRequireAffinity(r.Contents[i].Parts, 0) {
			return schemas.RequestAffinityRequired
		}
	}
	for i := range r.Requests {
		if content := r.Requests[i].Content; content != nil && partsRequireAffinity(content.Parts, 0) {
			return schemas.RequestAffinityRequired
		}
	}
	for i := range r.Tools {
		if r.Tools[i].RequestAffinity() != schemas.RequestAffinityPortable {
			return schemas.RequestAffinityRequired
		}
	}
	if r.Parameters != nil && storedResourcePointer(r.Parameters.StorageUri) {
		return schemas.RequestAffinityRequired
	}
	return schemas.RequestAffinityPortable
}

func (r *GeminiCountTokensRequest) RequestAffinity() schemas.RequestAffinity {
	if r == nil {
		return schemas.RequestAffinityRequired
	}
	if r.GenerateContentRequest != nil {
		return r.GenerateContentRequest.RequestAffinity()
	}
	return r.GeminiGenerationRequest.RequestAffinity()
}

func partsRequireAffinity(parts []*Part, depth int) bool {
	// Native input can nest function results. Stop conservatively rather than
	// letting a deeply nested body turn a routing check into unbounded work.
	if depth > 32 {
		return true
	}
	for _, part := range parts {
		if part == nil {
			continue
		}
		if len(part.ThoughtSignature) > 0 || part.ToolCall != nil || part.ToolResponse != nil ||
			part.FileData != nil && providerUtils.IsStoredResourceURI(part.FileData.FileURI) {
			return true
		}
		if call := part.FunctionCall; call != nil && providerUtils.StripThoughtSignature(call.ID) != call.ID {
			return true
		}
		if result := part.FunctionResponse; result != nil &&
			(providerUtils.StripThoughtSignature(result.ID) != result.ID || partsRequireAffinity(result.Parts, depth+1)) {
			return true
		}
	}
	return false
}

// RequestAffinity distinguishes a readable previous interaction from other
// state carried beside it. Only the former admits a provider placement lookup.
func (r *GeminiInteractionsRequest) RequestAffinity() schemas.RequestAffinity {
	if r == nil || len(r.ExtraParams) > 0 ||
		r.EnvironmentID != nil && *r.EnvironmentID != "" ||
		r.ContinuationToken != nil && *r.ContinuationToken != "" ||
		r.CachedContent != nil && *r.CachedContent != "" {
		return schemas.RequestAffinityRequired
	}
	if environment := bytes.TrimSpace(r.Environment); len(environment) > 0 && !bytes.Equal(environment, []byte("null")) {
		return schemas.RequestAffinityRequired
	}
	if r.Input != nil && interactionItemsRequireAffinity(r.Input.Items, 0) {
		return schemas.RequestAffinityRequired
	}
	for i := range r.Tools {
		if len(r.Tools[i].FileSearchStoreNames) > 0 {
			return schemas.RequestAffinityRequired
		}
	}
	if r.PreviousInteractionID != nil && *r.PreviousInteractionID != "" {
		return schemas.RequestAffinityContinuation
	}
	return schemas.RequestAffinityPortable
}

func interactionItemsRequireAffinity(items []GeminiInteractionsItem, depth int) bool {
	if depth > 32 {
		return true
	}
	for i := range items {
		item := &items[i]
		switch item.Type {
		case GeminiContentTypeText, GeminiContentTypeImage, GeminiContentTypeAudio, GeminiContentTypeVideo, GeminiContentTypeDocument,
			GeminiInteractionsStepUserInput, GeminiInteractionsStepModelOutput, GeminiInteractionsStepThought,
			GeminiInteractionsStepFunctionCall, GeminiInteractionsStepFunctionResult:
		default:
			return true
		}
		if item.Signature != nil && *item.Signature != "" || storedResourcePointer(item.URI) ||
			len(item.Annotations) > 0 && !bytes.Equal(bytes.TrimSpace(item.Annotations), []byte("null")) ||
			interactionItemsRequireAffinity(item.Content, depth+1) || interactionItemsRequireAffinity(item.Summary, depth+1) {
			return true
		}
	}
	return false
}

// A placement read cannot account for native fields the gateway does not know.
// Reuse the native wire types, including the input union, with strict decoding
// only here; ordinary raw forwarding remains byte-preserving and permissive.
var interactionsPlacementJSON = sonic.Config{DisallowUnknownFields: true, CaseSensitive: true}.Froze()

type interactionsPlacementInput GeminiInteractionsInput

func (input *interactionsPlacementInput) UnmarshalJSON(body []byte) error {
	return (*GeminiInteractionsInput)(input).unmarshalJSON(body, interactionsPlacementJSON)
}

// InteractionsContinuationMatches checks the body selected by the shared
// Interactions builder before a provider uses a read as placement evidence.
// Core has already checked typed state and hook history. Hooks may change raw
// bytes without updating that typed routing projection.
func InteractionsContinuationMatches(ctx *schemas.BifrostContext, request *schemas.BifrostResponsesRequest) bool {
	if request == nil || request.Params == nil || request.Params.PreviousResponseID == nil ||
		!ctx.RequestAllowsContinuationPlacement(*request.Params.PreviousResponseID) ||
		providerUtils.IsLargePayloadPassthroughEnabled(ctx) {
		return false
	}
	body, raw := providerUtils.CheckAndGetRawRequestBody(ctx, request)
	var native *GeminiInteractionsRequest
	if raw {
		// The strict input overrides only decoding, not the native schema.
		var parsed struct {
			GeminiInteractionsRequest
			Input *interactionsPlacementInput `json:"input,omitempty"`
		}
		if err := interactionsPlacementJSON.Unmarshal(body, &parsed); err != nil {
			return false
		}
		native = &parsed.GeminiInteractionsRequest
		native.Input = (*GeminiInteractionsInput)(parsed.Input)
	} else {
		if len(request.Params.ExtraParams) == 0 {
			return true
		}
		// Conversion consumes known parameters such as seed. Any remaining
		// forwarded overlay can replace input, tools or the parent itself.
		var err error
		native, err = toGeminiInteractionsRequest(request, geminiInteractionsAgent(ctx, request))
		if err != nil {
			return false
		}
		if ctx.Value(schemas.BifrostContextKeyPassthroughExtraParams) != true {
			native.ExtraParams = nil
		}
	}
	return native.RequestAffinity() == schemas.RequestAffinityContinuation &&
		native.PreviousInteractionID != nil &&
		*native.PreviousInteractionID == *request.Params.PreviousResponseID
}

// RequestAffinity includes every reference image and frame, not only the first
// input selected by the neutral video request.
func (r *GeminiVideoGenerationRequest) RequestAffinity() schemas.RequestAffinity {
	if r == nil || len(r.ExtraParams) > 0 {
		return schemas.RequestAffinityRequired
	}
	for i := range r.Instances {
		input := &r.Instances[i]
		if videoImageRequiresAffinity(input.Image) || videoImageRequiresAffinity(input.LastFrame) ||
			videoImageRequiresAffinity(input.Mask) || videoRequiresAffinity(input.Video) || videoReferencesRequireAffinity(input.ReferenceImages) {
			return schemas.RequestAffinityRequired
		}
	}
	if p := r.Parameters; p != nil && (videoImageRequiresAffinity(p.Image) ||
		videoImageRequiresAffinity(p.LastFrame) || videoRequiresAffinity(p.Video) ||
		videoReferencesRequireAffinity(p.ReferenceImages) || storedResourcePointer(p.StorageURI)) {
		return schemas.RequestAffinityRequired
	}
	return schemas.RequestAffinityPortable
}

func videoReferencesRequireAffinity(images []VideoReferenceImage) bool {
	for i := range images {
		if videoImageRequiresAffinity(&images[i].Image) {
			return true
		}
	}
	return false
}

func videoImageRequiresAffinity(image *VideoImageData) bool {
	return image != nil && (storedResourcePointer(image.GCSURI) ||
		image.FileData != nil && providerUtils.IsStoredResourceURI(image.FileData.FileURI))
}

func videoRequiresAffinity(video *VideoGenerationVideoInput) bool {
	return video != nil && (storedResourcePointer(video.URI) ||
		video.FileData != nil && providerUtils.IsStoredResourceURI(video.FileData.FileURI))
}

func storedResourcePointer(uri *string) bool {
	return uri != nil && providerUtils.IsStoredResourceURI(*uri)
}

// RequestAffinity keeps stored retrieval resources on their serving account.
// An unrepresented tool does not establish that it is independent of that account.
func (t Tool) RequestAffinity() schemas.RequestAffinity {
	if t.Retrieval != nil || len(t.FileSearch) > 0 && !bytes.Equal(bytes.TrimSpace(t.FileSearch), []byte("null")) {
		return schemas.RequestAffinityRequired
	}
	if t.GoogleMaps != nil && t.GoogleMaps.AuthConfig != nil {
		auth := t.GoogleMaps.AuthConfig
		if auth.HTTPBasicAuthConfig != nil && auth.HTTPBasicAuthConfig.CredentialSecret != "" ||
			auth.GoogleServiceAccountConfig != nil && auth.GoogleServiceAccountConfig.ServiceAccount != "" ||
			auth.OauthConfig != nil && auth.OauthConfig.ServiceAccount != "" ||
			auth.OidcConfig != nil && auth.OidcConfig.ServiceAccount != "" {
			return schemas.RequestAffinityRequired
		}
	}
	if len(t.FunctionDeclarations) > 0 || t.GoogleSearch != nil || t.GoogleSearchRetrieval != nil ||
		t.EnterpriseWebSearch != nil || t.GoogleMaps != nil || t.URLContext != nil ||
		t.ComputerUse != nil || t.CodeExecution != nil {
		return schemas.RequestAffinityPortable
	}
	return schemas.RequestAffinityRequired
}
