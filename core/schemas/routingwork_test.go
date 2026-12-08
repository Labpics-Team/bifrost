package schemas

import (
	"context"
	"encoding/json"
	"testing"
)

func TestFreshRoutingWorkPreservesNativeHistoryAndReferences(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        bool
	}{
		{"new text", "{\"input\":[{\"role\":\"user\",\"content\":\"hello\"}]}", true},
		{"function tool", "{\"input\":[{\"role\":\"user\",\"content\":\"hello\"}],\"tools\":[{\"type\":\"function\",\"name\":\"f\"}]}", true},
		{"assistant turn", "{\"input\":[{\"role\":\"assistant\",\"content\":\"earlier\"},{\"role\":\"user\",\"content\":\"continue\"}]}", false},
		{"reasoning", "{\"input\":[{\"type\":\"reasoning\",\"encrypted_content\":\"x\",\"summary\":[]}]}", false},
		{"compaction", "{\"input\":[{\"type\":\"compaction\",\"encrypted_content\":\"x\"}]}", false},
		{"server continuation", "{\"input\":[{\"role\":\"user\",\"content\":\"continue\"}],\"previous_response_id\":\"resp_1\"}", false},
		{"file reference", "{\"input\":[{\"role\":\"user\",\"content\":[{\"type\":\"input_file\",\"file_id\":\"file_1\"}]}]}", false},
		{"tool result", "{\"input\":[{\"type\":\"function_call_output\",\"call_id\":\"call_1\",\"output\":\"done\"}]}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewBifrostContext(context.Background(), NoDeadline)
			var in struct{ Input []ResponsesMessage }
			if err := json.Unmarshal([]byte(tc.input), &in); err != nil {
				t.Fatal(err)
			}
			var params ResponsesParameters
			if err := json.Unmarshal([]byte(tc.input), &params); err != nil {
				t.Fatal(err)
			}
			req := &BifrostRequest{RequestType: ResponsesRequest, ResponsesRequest: &BifrostResponsesRequest{Input: in.Input, Params: &params}}
			if got := FreshRoutingWork(ctx, req); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			ctx.SetValue(BifrostContextKeyUseRawRequestBody, true)
			if FreshRoutingWork(ctx, req) {
				t.Fatal("raw request is not an optional exploration sample")
			}
		})
	}
}
