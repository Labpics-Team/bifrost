package logging

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/stretchr/testify/require"
)

func inputTransformationFixture() []schemas.InputTransformation {
	return []schemas.InputTransformation{
		{ID: "rs_1", Action: "removed", Type: "reasoning", Reason: "organization_mismatch"},
		{Type: "thinking_dropped", Path: "messages.0.content.1", Reason: "prefix_binding_mismatch"},
	}
}

func assertLoggedInputTransformations(t *testing.T, row *logstore.Log, want *[]schemas.InputTransformation) {
	t.Helper()
	got, present := row.MetadataParsed[inputTransformationsMetadataKey]
	if want == nil {
		require.False(t, present, "an absent provider observation must stay absent")
		return
	}
	require.True(t, present)
	gotJSON, err := json.Marshal(got)
	require.NoError(t, err)
	wantJSON, err := json.Marshal(*want)
	require.NoError(t, err)
	require.JSONEq(t, string(wantJSON), string(gotJSON))
}

// Exercise the real accumulator, trace handoff, logging hooks and SQLite writer
// while raw bytes and response content are suppressed.
func TestInputTransformationsPersistWithoutContent(t *testing.T) {
	for _, tt := range []struct {
		name              string
		stream            bool
		absent            bool
		empty             bool
		streamError       bool
		errorWithResponse bool
	}{
		{name: "created_then_usage_only", stream: true},
		{name: "newer_empty_then_nil", stream: true, empty: true},
		{name: "created_then_error", stream: true, streamError: true},
		{name: "created_then_error_with_response", stream: true, errorWithResponse: true},
		{name: "stream_absent_cannot_be_forged", stream: true, absent: true},
		{name: "unary"},
		{name: "unary_error_with_response", errorWithResponse: true},
		{name: "unary_empty", empty: true},
		{name: "unary_absent_cannot_be_forged", absent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newTestStore(t)
			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
			plugin, err := Init(context.Background(), &Config{DisableContentLogging: schemas.Ptr(true)}, testLogger{}, store, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, plugin.Cleanup()) })
			ctx, tracer, traceID := newTracedContext(t)
			t.Cleanup(tracer.Stop)
			ctx.SetValue(schemas.BifrostContextKeyRequestID, tt.name)
			ctx.SetValue(schemas.BifrostContextKeyShouldStoreRawInLogs, false)
			ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, map[string]string{
				"x-bf-lh-tenant": "acme", "x-bf-lh-input_transformations": "caller-forged",
			})
			ctx.SetValue(schemas.BifrostContextKeyDimensions, map[string]string{inputTransformationsMetadataKey: "dimension-forged"})
			ctx.SetValue(virtualKeyMetadataContextKey, map[string]string{inputTransformationsMetadataKey: "key-forged", "owner": "team"})
			requestType := schemas.ResponsesRequest
			if tt.stream {
				requestType = schemas.ResponsesStreamRequest
			}
			_, _, err = plugin.PreLLMHook(ctx, &schemas.BifrostRequest{
				RequestType: requestType,
				ResponsesRequest: &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "model", Input: []schemas.ResponsesMessage{{
					Role:    schemas.Ptr(schemas.ResponsesInputMessageRoleUser),
					Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("private input")},
				}}},
			})
			require.NoError(t, err)
			pending, ok := plugin.pendingLogsEntries.Load(tt.name)
			require.True(t, ok)
			initialMetadata := pending.(*PendingLogData).InitialData.Metadata
			require.NotContains(t, initialMetadata, inputTransformationsMetadataKey)

			observed := inputTransformationFixture()
			want := inputTransformationFixture()
			var observations, expected *[]schemas.InputTransformation
			if !tt.absent {
				observations, expected = &observed, &want
			}
			if tt.empty {
				empty := []schemas.InputTransformation{}
				expected = &empty
				if !tt.stream {
					observations = &empty
				}
			}
			extra := schemas.BifrostResponseExtraFields{
				RequestType: requestType, Provider: schemas.OpenAI,
				OriginalModelRequested: "model", ResolvedModelUsed: "model",
				RawRequest: "private request", RawResponse: "private response",
			}
			response := &schemas.BifrostResponsesResponse{
				InputTransformations: observations,
				Output:               []schemas.ResponsesMessage{{Role: schemas.Ptr(schemas.ResponsesInputMessageRoleAssistant), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("private output")}}},
				ExtraFields:          extra,
			}
			var responseErr *schemas.BifrostError
			if tt.streamError || tt.errorWithResponse {
				responseErr = &schemas.BifrostError{Error: &schemas.ErrorField{Message: "upstream failed"}, ExtraFields: schemas.BifrostErrorExtraFields{RequestType: requestType, Provider: schemas.OpenAI, OriginalModelRequested: "model", ResolvedModelUsed: "model"}}
			}
			post := func(result *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) {
				t.Helper()
				_, _, err := plugin.PostLLMHook(ctx, result, bifrostErr)
				require.NoError(t, err)
			}
			if tt.stream {
				chunk := func(index int, kind schemas.ResponsesStreamResponseType, envelope *schemas.BifrostResponsesResponse) *schemas.BifrostResponse {
					fields := extra
					fields.ChunkIndex = index
					return &schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Type: kind, Response: envelope, ExtraFields: fields}}
				}
				post(chunk(0, schemas.ResponsesStreamResponseTypeCreated, response), nil)
				observed[0].Reason = "caller reused its response buffer"
				if tt.empty {
					post(chunk(2, schemas.ResponsesStreamResponseTypeInProgress, &schemas.BifrostResponsesResponse{InputTransformations: expected}), nil)
					// An older envelope arriving later cannot undo the explicit empty observation.
					post(chunk(1, schemas.ResponsesStreamResponseTypeInProgress, &schemas.BifrostResponsesResponse{InputTransformations: schemas.Ptr(inputTransformationFixture())}), nil)
				}
				final := chunk(3, schemas.ResponsesStreamResponseTypeCompleted, &schemas.BifrostResponsesResponse{Usage: &schemas.ResponsesResponseUsage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15}})
				if tt.streamError {
					final = nil
				}
				ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
				// Multiple plugins consume the final accumulator. Mutating one snapshot
				// must not change the snapshot the logging hook receives next.
				snapshot := tracer.ProcessStreamingChunk(ctx, traceID, true, final, responseErr)
				require.NotNil(t, snapshot)
				if snapshot.InputTransformations != nil && len(*snapshot.InputTransformations) > 0 {
					(*snapshot.InputTransformations)[0].Reason = "another consumer changed its snapshot"
				}
				post(final, responseErr)
			} else {
				post(&schemas.BifrostResponse{ResponsesResponse: response}, responseErr)
				observed[0].Reason = "caller reused its response buffer"
			}
			require.NotContains(t, initialMetadata, inputTransformationsMetadataKey, "adding provider metadata must copy the shared map")
			completed := tracer.EndTrace(traceID)
			require.NotNil(t, completed)
			require.NoError(t, plugin.Inject(context.Background(), completed))
			tracer.ReleaseTrace(completed)
			require.NoError(t, plugin.Cleanup())
			row, err := store.FindByID(context.Background(), tt.name)
			require.NoError(t, err)
			assertLoggedInputTransformations(t, row, expected)
			require.Equal(t, "acme", row.MetadataParsed["tenant"])
			require.Equal(t, "team", row.MetadataParsed["owner"])
			require.Empty(t, row.RawRequest)
			require.Empty(t, row.RawResponse)
			require.Empty(t, row.ResponsesInputHistoryParsed)
			require.Empty(t, row.ResponsesOutputParsed)
			if responseErr != nil {
				require.Equal(t, logStatusError, row.Status)
			} else {
				require.Equal(t, logStatusSuccess, row.Status)
			}
		})
	}
}
