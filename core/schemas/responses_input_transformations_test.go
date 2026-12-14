package schemas

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestResponsesInputTransformationsWithDefaults(t *testing.T) {
	const first = `{"id":"rs_1","action":"removed","reason":"organization_mismatch","type":"reasoning"}`
	const future = `{"id":"rs_2","action":"future_action","reason":"future_reason","type":"future_type"}`
	const anthropic = `{"type":"thinking_dropped","path":"messages.3.content.0","reason":"prefix_binding_mismatch"}`
	for _, tc := range []struct {
		name  string
		input string
		want  string
	}{
		{name: "absent"},
		{name: "empty", input: `[]`, want: `[]`},
		{name: "openai and future values", input: `[` + first + `,` + future + `]`, want: `[` + first + `,` + future + `]`},
		{name: "anthropic only", input: `[` + anthropic + `]`},
		{name: "missing id", input: `[{"action":"removed","type":"reasoning","reason":"organization_mismatch"}]`},
		{name: "missing action", input: `[{"id":"rs_1","type":"reasoning","reason":"organization_mismatch"}]`},
		{name: "mixed", input: `[` + anthropic + `,` + first + `,` + future + `]`, want: `[` + first + `,` + future + `]`},
		{name: "path is not an openai field", input: `[{"id":"rs_1","action":"removed","reason":"organization_mismatch","type":"reasoning","path":"messages.3.content.0"}]`, want: `[` + first + `]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"id":"resp_1","output":[]`
			if tc.input != "" {
				body += `,"input_transformations":` + tc.input
			}
			body += `}`
			var response BifrostResponsesResponse
			require.NoError(t, Unmarshal([]byte(body), &response))
			before, err := Marshal(response)
			require.NoError(t, err)

			for _, stream := range []bool{false, true} {
				var encoded []byte
				var projected *BifrostResponsesResponse
				path := "input_transformations"
				if stream {
					chunk := (&BifrostResponsesStreamResponse{
						Type: ResponsesStreamResponseTypeCompleted, Response: &response,
					}).WithDefaults()
					projected = chunk.Response
					encoded, err = Marshal(chunk)
					path = "response." + path
				} else {
					projected = response.WithDefaults()
					encoded, err = Marshal(projected)
				}
				require.NoError(t, err)
				got := gjson.GetBytes(encoded, path)
				if tc.want == "" {
					require.False(t, got.Exists(), "stream=%t: %s", stream, encoded)
				} else {
					require.JSONEq(t, tc.want, got.Raw, "stream=%t", stream)
				}
				if projected.InputTransformations != nil && len(*projected.InputTransformations) > 0 {
					(*projected.InputTransformations)[0].Reason = "egress copy"
				}
				after, err := Marshal(response)
				require.NoError(t, err)
				require.JSONEq(t, string(before), string(after), "egress must not mutate the source response")
			}
		})
	}
}
