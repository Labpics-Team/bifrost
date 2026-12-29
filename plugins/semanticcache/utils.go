package semanticcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/vectorstore"
	"github.com/tidwall/gjson"
)

// Cache explicit usage zeros and the restored stream shape. CustomToolsRestored
// is internal and disappears on replay, so omit the upstream function wrapper
// from the cached copy only. Other hooks still need the original raw capture.
func marshalCachedResponse(res *schemas.BifrostResponse) ([]byte, error) {
	if chat := res.ChatResponse; chat != nil {
		if chat.ExtraFields.CustomToolsRestored && chat.ExtraFields.RawResponse != nil {
			frame := *chat
			frame.ExtraFields.RawResponse = nil
			chat = &frame
		}
		if view := chat.WithPreservedUsage(); view != res.ChatResponse {
			return sonic.Marshal(&struct {
				*schemas.BifrostResponse
				ChatResponse any
			}{res, view})
		}
	}
	if event := res.ResponsesStreamResponse; event != nil && event.ExtraFields.CustomToolsRestored && event.ExtraFields.RawResponse != nil {
		frame := *event
		frame.ExtraFields.RawResponse = nil
		return sonic.Marshal(&struct {
			*schemas.BifrostResponse
			ResponsesStreamResponse *schemas.BifrostResponsesStreamResponse
		}{res, &frame})
	}
	if res.TextCompletionResponse != nil {
		if view := res.TextCompletionResponse.WithPreservedUsage(); view != res.TextCompletionResponse {
			return sonic.Marshal(&struct {
				*schemas.BifrostResponse
				TextCompletionResponse any
			}{res, view})
		}
	}
	return sonic.Marshal(res)
}

func unmarshalCachedResponse(data []byte, res *schemas.BifrostResponse) error {
	// Native raw JSON is held in interface{} fields. Keep its exact numbers;
	// converting through float64 would corrupt integers beyond 2^53 on replay.
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(res); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("cached response contains trailing data")
	}
	// Some response variants have custom JSON decoders, which do not inherit
	// UseNumber. Restore opaque native JSON from the validated cache envelope,
	// without interpreting it through those typed decoders. SSE strings keep
	// their string type. The union's active variant is the only non-null payload.
	if extra := res.GetExtraFields(); extra != nil && extra.RawResponse != nil {
		gjson.ParseBytes(data).ForEach(func(_, response gjson.Result) bool {
			raw := response.Get("extra_fields.raw_response")
			if raw.IsObject() || raw.IsArray() {
				extra.RawResponse = json.RawMessage(raw.Raw)
				return false
			}
			return true
		})
	}
	if res.ChatResponse != nil {
		res.ChatResponse.Usage.PreserveTokenCountZeros(data, "ChatResponse.usage.prompt_tokens", "ChatResponse.usage.completion_tokens")
	}
	if res.TextCompletionResponse != nil {
		res.TextCompletionResponse.Usage.PreserveTokenCountZeros(data, "TextCompletionResponse.usage.prompt_tokens", "TextCompletionResponse.usage.completion_tokens")
	}
	return nil
}

// directCacheNamespace is a fixed namespace UUID for generating deterministic
// UUID v5 cache IDs via uuid.NewSHA1, used by generateDirectCacheID. The
// bytes are arbitrary — they only need to be stable across restarts so the
// same (cache_key, request_hash, params_hash) tuple maps to the same ID.
var directCacheNamespace = uuid.MustParse("b1f3c2d4-e5a6-7890-abcd-ef1234567890")

// isSemanticCacheSupportedRequestType reports whether semantic cache supports
// this request type for cache lookup and storage. Unsupported types are skipped.
//
// IMPORTANT: this list must stay in sync with the switch in buildRequestMetadataForCaching.
// When adding a new case there, add it here too.
func isSemanticCacheSupportedRequestType(requestType schemas.RequestType) bool {
	switch requestType {
	case schemas.TextCompletionRequest,
		schemas.TextCompletionStreamRequest,
		schemas.ChatCompletionRequest,
		schemas.ChatCompletionStreamRequest,
		schemas.ResponsesRequest,
		schemas.ResponsesStreamRequest,
		schemas.WebSocketResponsesRequest,
		schemas.SpeechRequest,
		schemas.SpeechStreamRequest,
		schemas.EmbeddingRequest,
		schemas.TranscriptionRequest,
		schemas.TranscriptionStreamRequest,
		schemas.ImageGenerationRequest,
		schemas.ImageGenerationStreamRequest:
		return true
	default:
		return false
	}
}

// hashMap serializes the native typed values directly. Go's JSON encoder
// sorts ordinary maps but preserves the ordering of arrays and custom
// OrderedMap values. Do not round-trip the schema through untyped maps:
// provider converters can depend on field order and exact numeric values.
func hashMap(m map[string]interface{}) (string, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

var cacheProviderOwnedParameters = [...]string{"access_programs", "background_options", "previous_response_id", "conversation", "context_management"}

// mustReachProvider reports requests whose provider-side operation cannot be replayed.
func mustReachProvider(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) bool {
	passthrough := ctx != nil && ctx.Value(schemas.BifrostContextKeyPassthroughExtraParams) == true
	disableStore := ctx != nil && ctx.Value(schemas.BifrostContextKeyDisableStore) == true
	if ctx != nil && ctx.Value(schemas.BifrostContextKeyUseRawRequestBody) == true {
		payload, err := payloadForCache(req)
		if err != nil {
			return true
		}
		// A raw SDK request can carry operations absent from its typed fields.
		// Hashing that body distinguishes its content, but cannot replay a new
		// provider-side operation even when the body is repeated exactly.
		for _, name := range cacheProviderOwnedParameters {
			if field := gjson.GetBytes(payload.raw, name); field.Exists() && field.Type != gjson.Null {
				return true
			}
		}
		for _, name := range []string{"store", "background", "prompt_cache_options.prewarm"} {
			if name == "store" && disableStore {
				continue
			}
			if field := gjson.GetBytes(payload.raw, name); field.Exists() && field.Type != gjson.False {
				return true
			}
		}
	}
	var opts *schemas.PromptCacheOptions
	switch {
	case req.ResponsesRequest != nil && req.ResponsesRequest.Params != nil:
		params := req.ResponsesRequest.Params
		// A cached answer cannot validate a provider-owned continuation,
		// start a new stored run, or perform a requested compaction.
		if params.AccessPrograms != nil || params.BackgroundOptions != nil ||
			cacheEffectiveBool(params.Background, params.ExtraParams, "background", passthrough) ||
			(!disableStore && cacheEffectiveBool(params.Store, params.ExtraParams, "store", passthrough)) ||
			(params.PreviousResponseID != nil && *params.PreviousResponseID != "") ||
			params.Conversation != nil || len(params.ContextManagement) != 0 ||
			params.ExtraParams["context_management"] != nil ||
			cacheHasProviderOwnedExtras(params.ExtraParams, passthrough) {
			return true
		}
		opts = params.PromptCacheOptions
	case req.ChatRequest != nil && req.ChatRequest.Params != nil:
		params := req.ChatRequest.Params
		if (!disableStore && cacheEffectiveBool(params.Store, params.ExtraParams, "store", passthrough)) ||
			cacheHasProviderOwnedExtras(params.ExtraParams, passthrough) {
			return true
		}
		opts = params.PromptCacheOptions
	}
	return opts != nil && opts.Prewarm != nil && *opts.Prewarm
}

// ExtraParams takes precedence only when the outbound merge is enabled. An
// invalid boolean must reach the provider's validator instead of replaying an
// earlier answer. A provider can force store=false later in its own call; until
// that policy is known, bypassing an explicit store request is conservative.
func cacheEffectiveBool(value *bool, extras map[string]any, name string, passthrough bool) bool {
	if passthrough {
		if extra, ok := extras[name]; ok {
			encoded, err := json.Marshal(extra)
			return err != nil || string(encoded) != "false"
		}
	}
	return value != nil && *value
}

func cacheHasProviderOwnedExtras(extras map[string]any, passthrough bool) bool {
	if !passthrough {
		return false
	}
	for _, name := range cacheProviderOwnedParameters {
		if extras[name] != nil {
			return true
		}
	}
	if options, ok := extras["prompt_cache_options"]; ok {
		encoded, err := json.Marshal(options)
		if err != nil {
			return true
		}
		prewarm := gjson.GetBytes(encoded, "prewarm")
		return prewarm.Exists() && prewarm.Type != gjson.False
	}
	return false
}

// float64ToFloat32Embedding converts a []float64 to a []float32. The semantic cache
// keeps vector payloads as float32 even though the embedding APIs now
// preserve full float64 precision — the cosine similarity used at query
// time is well within float32 range.
func float64ToFloat32Embedding(values []float64) []float32 {
	if len(values) == 0 {
		return nil
	}

	embedding := make([]float32, len(values))
	for i, value := range values {
		embedding[i] = float32(value)
	}

	return embedding
}

// int8ToFloat32Embedding promotes a quantized int8 embedding (used for
// binary/quantized formats by some providers) to float32 so the cache can
// store and compare it uniformly against float32 entries.
func int8ToFloat32Embedding(values []int8) []float32 {
	if len(values) == 0 {
		return nil
	}
	embedding := make([]float32, len(values))
	for i, value := range values {
		embedding[i] = float32(value)
	}
	return embedding
}

// int32ToFloat32Embedding promotes a uint8/ubinary-style int32 embedding to
// float32 for the same reason as int8ToFloat32Embedding.
func int32ToFloat32Embedding(values []int32) []float32 {
	if len(values) == 0 {
		return nil
	}
	embedding := make([]float32, len(values))
	for i, value := range values {
		embedding[i] = float32(value)
	}
	return embedding
}

// decodeBase64Embedding decodes a base64-encoded embedding of raw IEEE 754 float32 bytes (little-endian).
func decodeBase64Embedding(s string) ([]float32, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		b, err = base64.URLEncoding.DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("base64 decode failed: %w", err)
		}
	}
	if len(b)%4 != 0 {
		return nil, fmt.Errorf("base64 embedding byte length %d is not a multiple of 4", len(b))
	}
	vals := make([]float32, len(b)/4)
	for i := range vals {
		bits := binary.LittleEndian.Uint32(b[i*4 : i*4+4])
		vals[i] = math.Float32frombits(bits)
	}
	return vals, nil
}

// uint8ToFloat32Embedding promotes a uint8/ubinary embedding to float32 for
// cosine-similarity search in the semantic cache.
func uint8ToFloat32Embedding(values []uint8) []float32 {
	if len(values) == 0 {
		return nil
	}
	embedding := make([]float32, len(values))
	for i, value := range values {
		embedding[i] = float32(value)
	}
	return embedding
}

// flattenToFloat32Embedding concatenates a 2D embedding (one inner slice per
// input chunk) into a single flat []float32. Used when the provider returns
// per-chunk embeddings that we want to store as a single vector.
func flattenToFloat32Embedding(values [][]float64) []float32 {
	total := 0
	for _, arr := range values {
		total += len(arr)
	}
	if total == 0 {
		return nil
	}

	embedding := make([]float32, 0, total)
	for _, arr := range values {
		embedding = append(embedding, float64ToFloat32Embedding(arr)...)
	}

	return embedding
}

// buildRequestMetadataForCaching extracts the canonical, hashable parameter
// set for the request: anything that should change the cache key when it
// changes. The returned map is fed to hashMap to derive params_hash, which
// then anchors both direct and semantic lookups.
// responseHasToolCalls reports whether a response (or stream chunk) carries a
// tool call the client would execute: chat tool_calls on a message or delta,
// or a Responses API output item of a tool-call type. Server-side tool items
// (web search, file search, code interpreter, image generation) are not
// client-executed and do not count.
func responseHasToolCalls(res *schemas.BifrostResponse) bool {
	if res == nil {
		return false
	}
	switch {
	case res.ChatResponse != nil:
		for _, choice := range res.ChatResponse.Choices {
			if choice.ChatNonStreamResponseChoice != nil && choice.Message != nil &&
				choice.Message.ChatAssistantMessage != nil && len(choice.Message.ToolCalls) > 0 {
				return true
			}
			if choice.ChatStreamResponseChoice != nil && choice.Delta != nil && len(choice.Delta.ToolCalls) > 0 {
				return true
			}
		}
	case res.ResponsesResponse != nil:
		return responsesOutputHasToolCalls(res.ResponsesResponse.Output)
	case res.ResponsesStreamResponse != nil:
		if item := res.ResponsesStreamResponse.Item; item != nil && item.Type != nil && isResponsesToolCallItem(*item.Type) {
			return true
		}
		if full := res.ResponsesStreamResponse.Response; full != nil {
			return responsesOutputHasToolCalls(full.Output)
		}
	}
	return false
}

func responsesOutputHasToolCalls(output []schemas.ResponsesMessage) bool {
	for _, item := range output {
		if item.Type != nil && isResponsesToolCallItem(*item.Type) {
			return true
		}
	}
	return false
}

func isResponsesToolCallItem(t schemas.ResponsesMessageType) bool {
	switch t {
	case schemas.ResponsesMessageTypeFunctionCall,
		schemas.ResponsesMessageTypeCustomToolCall,
		schemas.ResponsesMessageTypeComputerCall,
		schemas.ResponsesMessageTypeLocalShellCall,
		schemas.ResponsesMessageTypeShellCall,
		schemas.ResponsesMessageTypeApplyPatchCall,
		schemas.ResponsesMessageTypeMCPCall,
		schemas.ResponsesMessageTypeMCPApprovalRequest:
		return true
	}
	return false
}

// The text sent to the embedding model must be exactly the variable part
// of the cache's structural comparison, not the entire conversation.
func (plugin *Plugin) extractTextForEmbedding(state *cacheState, req *schemas.BifrostRequest) (string, error) {
	var text string
	if state != nil {
		text = state.SemanticText
	} else {
		_, text = plugin.conversationScope(nil, req)
	}
	if strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("no text for semantic matching")
	}
	return text, nil
}

// buildUnifiedMetadata builds the property map written alongside the cache
// entry: filter fields (cache_key, provider, model, params_hash and the
// from_bifrost marker) plus expires_at for expiry checks after retrieval.
// Caller still adds the response payload (response or stream_chunks) before Add.
func (plugin *Plugin) buildUnifiedMetadata(provider schemas.ModelProvider, model string, paramsHash string, cacheKey string, ttl time.Duration) map[string]interface{} {
	unifiedMetadata := make(map[string]interface{})
	unifiedMetadata["provider"] = string(provider)
	unifiedMetadata["model"] = model
	unifiedMetadata["cache_key"] = cacheKey
	unifiedMetadata["from_bifrost_semantic_cache_plugin"] = true
	unifiedMetadata["expires_at"] = time.Now().Add(ttl).Unix()
	if paramsHash != "" {
		unifiedMetadata["params_hash"] = paramsHash
	}
	return unifiedMetadata
}

// addNonStreamingResponse writes an already-serialized response as a single
// cache entry. The caller (PostLLMHook) marshals the response synchronously
// before the hook returns — this function must only ever receive owned bytes,
// never the caller's *BifrostResponse, because core mutates that object right
// after the post-hook chain returns (issue #7233). The metadata map is
// mutated (response + stream_chunks added) — safe because the calling
// goroutine owns it. The ttl parameter is retained for symmetry with
// addStreamingResponse; the actual expiry is already encoded in
// metadata["expires_at"] by buildUnifiedMetadata.
func (plugin *Plugin) addNonStreamingResponse(ctx context.Context, responseID string, responseData []byte, embedding []float32, metadata map[string]interface{}, ttl time.Duration) error {
	metadata["response"] = string(responseData)
	metadata["stream_chunks"] = []string{}

	if err := plugin.store.Add(ctx, plugin.config.VectorStoreNamespace, responseID, embedding, metadata); err != nil {
		if vectorstore.IsUnavailable(err) {
			plugin.requestNamespaceRecovery()
		}
		return fmt.Errorf("failed to store unified cache entry: %w", err)
	}

	plugin.logger.Debug("Successfully cached single response with ID: %s", responseID)
	return nil
}

// addStreamingResponse appends one pre-serialized chunk to the per-request
// accumulator and reports whether the caller should flush the accumulated
// stream (final chunk observed, and this call won the completion gate). It
// runs synchronously inside PostLLMHook — only the flush's store write is
// async — so the accumulator never retains the caller's response pointer
// (issue #7233).
//
// Errors never reach this function: PostLLMHook returns early on bifrostErr
// (errors are always delivered as the final chunk), so an errored stream
// simply leaves its accumulator behind for the periodic reaper. A stream
// with a chunk that failed to serialize (see failStreamAccumulator) is
// different: it is never flushed, and its accumulator is dropped as soon as
// the final chunk arrives.
func (plugin *Plugin) addStreamingResponse(requestID string, storageID string, chunk *StreamChunk, embedding []float32, metadata map[string]interface{}, ttl time.Duration, isFinalChunk bool) (shouldFlush bool, err error) {
	accumulator := plugin.getOrCreateStreamAccumulator(requestID, storageID, embedding, metadata, ttl)

	accumulator.mu.Lock()
	failed := accumulator.Failed
	if failed {
		// Discarded chunks still count as arrivals: keep LastSeenAt moving so
		// the reaper doesn't evict the Failed marker mid-stream, which would
		// let the next chunk start a clean accumulator and flush a partial
		// entry on the final chunk.
		accumulator.LastSeenAt = chunk.Timestamp
	}
	accumulator.mu.Unlock()
	if failed {
		if isFinalChunk {
			plugin.cleanupStreamAccumulator(requestID)
		}
		return false, nil
	}

	if err := plugin.addStreamChunk(requestID, chunk); err != nil {
		return false, fmt.Errorf("failed to add stream chunk: %w", err)
	}

	if !isFinalChunk {
		return false, nil
	}

	// Gate final processing so it runs exactly once even if multiple chunks
	// race here (shouldn't happen in practice but cheap insurance).
	accumulator.mu.Lock()
	alreadyComplete := accumulator.IsComplete
	if !alreadyComplete {
		accumulator.IsComplete = true
	}
	accumulator.mu.Unlock()

	return !alreadyComplete, nil
}

// parseStreamChunks parses stream_chunks data from the various shapes
// different vector store drivers hand back (Weaviate's JSON-decoded
// []interface{}, typed []string, or Redis's JSON-encoded string) into a
// flat []string of per-chunk JSON payloads.
//
// Non-string elements in the []interface{} case are dropped with a warning
// rather than failing the whole replay — partial cache hits are better than
// no hit at all.
func (plugin *Plugin) parseStreamChunks(streamData interface{}) ([]string, error) {
	if streamData == nil {
		return nil, fmt.Errorf("stream data is nil")
	}

	switch v := streamData.(type) {
	case []string:
		return v, nil
	case []interface{}:
		result := make([]string, 0, len(v))
		for i, item := range v {
			s, ok := item.(string)
			if !ok {
				plugin.logger.Warn("Stream chunk %d is not a string (got %T), skipping", i, item)
				continue
			}
			result = append(result, s)
		}
		return result, nil
	case string:
		// Redis: stream_chunks stored as a JSON-encoded array of strings.
		var stringArray []string
		if err := json.Unmarshal([]byte(v), &stringArray); err != nil {
			return nil, fmt.Errorf("failed to parse JSON string: %w", err)
		}
		return stringArray, nil
	default:
		return nil, fmt.Errorf("unsupported stream data type: %T", streamData)
	}
}

// getInputForCaching extracts request input for hashing/embedding without
// normalization. For Chat/Responses requests, system messages are filtered
// out when ExcludeSystemPrompt is enabled — that path returns a fresh slice;
// otherwise the original slice is returned by reference (no allocation).
// Other request types always return the underlying input directly.
//
// The slice for Chat/Responses is memoized on state so attachment extraction,
// embedding text extraction, and the history-threshold check reuse the same
// slice instead of re-walking on each call. State may be nil (tests /
// pre-state callers), in which case nothing is cached.
func (plugin *Plugin) getInputForCaching(state *cacheState, req *schemas.BifrostRequest) interface{} {
	if state != nil && state.FilteredInput != nil {
		return state.FilteredInput
	}
	excludeSystem := plugin.config.ExcludeSystemPrompt != nil && *plugin.config.ExcludeSystemPrompt
	var out interface{}
	switch req.RequestType {
	case schemas.TextCompletionRequest, schemas.TextCompletionStreamRequest:
		out = req.TextCompletionRequest.Input
	case schemas.ChatCompletionRequest, schemas.ChatCompletionStreamRequest:
		out = filterChatMessages(req.ChatRequest.Input, excludeSystem)
	case schemas.ResponsesRequest, schemas.ResponsesStreamRequest, schemas.WebSocketResponsesRequest:
		out = filterResponsesMessages(req.ResponsesRequest.Input, excludeSystem)
	case schemas.SpeechRequest, schemas.SpeechStreamRequest:
		out = req.SpeechRequest.Input
	case schemas.EmbeddingRequest:
		out = req.EmbeddingRequest.Input
	case schemas.TranscriptionRequest, schemas.TranscriptionStreamRequest:
		out = req.TranscriptionRequest.Input
	case schemas.ImageGenerationRequest, schemas.ImageGenerationStreamRequest:
		out = req.ImageGenerationRequest.Input
	default:
		return nil
	}
	if state != nil {
		state.FilteredInput = out
	}
	return out
}

// filterChatMessages returns msgs unchanged when excludeSystem is false.
// Otherwise, returns a copy with system messages dropped.
func filterChatMessages(msgs []schemas.ChatMessage, excludeSystem bool) []schemas.ChatMessage {
	if !excludeSystem {
		return msgs
	}
	out := make([]schemas.ChatMessage, 0, len(msgs))
	for _, m := range msgs {
		if m.Role == schemas.ChatMessageRoleSystem {
			continue
		}
		out = append(out, m)
	}
	return out
}

// filterResponsesMessages returns msgs unchanged when excludeSystem is false.
// Otherwise, returns a copy with system messages dropped.
func filterResponsesMessages(msgs []schemas.ResponsesMessage, excludeSystem bool) []schemas.ResponsesMessage {
	if !excludeSystem {
		return msgs
	}
	out := make([]schemas.ResponsesMessage, 0, len(msgs))
	for _, m := range msgs {
		if m.Role != nil && *m.Role == schemas.ResponsesInputMessageRoleSystem {
			continue
		}
		out = append(out, m)
	}
	return out
}

// responsesItemIdentifiedWithoutID reports whether msg carries a payload or call_id
// that tells it apart from other items. Items sent by ID alone (item_reference, a
// stored image_generation_call) do not: their ID is what the provider resolves. Nor
// does a reasoning summary, which only outlines the reasoning stored under the ID.
func responsesItemIdentifiedWithoutID(msg schemas.ResponsesMessage) bool {
	if content := msg.Content; content != nil && (content.ContentStr != nil || len(content.ContentBlocks) > 0) {
		return true
	}
	if msg.ResponsesReasoning != nil && msg.ResponsesReasoning.EncryptedContent != nil {
		return true
	}
	tool := msg.ResponsesToolMessage
	if tool == nil {
		return false
	}
	if tool.CallID != nil {
		return true
	}
	return tool.ResponsesCodeInterpreterToolCall != nil && tool.ResponsesCodeInterpreterToolCall.Code != nil
}

// isConversationHistoryThresholdExceeded returns true when the request's
// conversation history is longer than ConversationHistoryThreshold. Long
// histories are unlikely to repeat and unlikely to be semantically similar
// to other requests, so caching them mostly bloats the store; PreLLMHook
// uses this to skip caching such requests entirely.
func (plugin *Plugin) isConversationHistoryThresholdExceeded(state *cacheState, req *schemas.BifrostRequest) bool {
	switch {
	case req.ChatRequest != nil:
		input, ok := plugin.getInputForCaching(state, req).([]schemas.ChatMessage)
		if !ok {
			return false
		}
		return len(input) > plugin.config.ConversationHistoryThreshold
	case req.ResponsesRequest != nil:
		input, ok := plugin.getInputForCaching(state, req).([]schemas.ResponsesMessage)
		if !ok {
			return false
		}
		return len(input) > plugin.config.ConversationHistoryThreshold
	default:
		return false
	}
}
