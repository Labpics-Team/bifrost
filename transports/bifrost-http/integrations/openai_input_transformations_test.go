package integrations

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fasthttp/router"
	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/valyala/fasthttp"
)

func TestOpenAIResponsesHTTPInputTransformations(t *testing.T) {
	const transformations = `[{"id":"rs_1","action":"removed","reason":"organization_mismatch","type":"reasoning"},{"id":"rs_2","action":"future_action","reason":"future_reason","type":"future_type"}]`
	for _, tc := range []struct {
		name  string
		input string
		want  string
	}{
		{name: "openai", input: transformations, want: transformations},
		{name: "empty", input: `[]`, want: `[]`},
		{name: "anthropic", input: `[{"type":"thinking_dropped","path":"messages.3.content.0","reason":"prefix_binding_mismatch"}]`},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stream=%t", tc.name, stream), func(t *testing.T) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v1/responses" {
						http.Error(w, "unexpected provider path", http.StatusNotFound)
						return
					}
					var request struct {
						Stream bool `json:"stream"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					response := func(status string) string {
						return fmt.Sprintf(`{"id":"resp_1","object":"response","created_at":1,"model":"test-model","status":%q,"output":[],"input_transformations":%s,"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}}`, status, tc.input)
					}
					if request.Stream {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprintf(w, "event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":%s}\n\n", response("in_progress"))
						fmt.Fprintf(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":1,\"response\":%s}\n\n", response("completed"))
						return
					}
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, response("completed"))
				}))
				defer upstream.Close()

				account := speechTestAccount{baseURL: upstream.URL}
				config, err := account.GetConfigForProvider(schemas.OpenAI)
				require.NoError(t, err)
				require.False(t, config.SendBackRawRequest)
				require.False(t, config.SendBackRawResponse)
				require.False(t, config.StoreRawRequestResponse)
				client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
					Account: account,
					Logger:  bifrost.NewNoOpLogger(),
				})
				require.NoError(t, err)
				defer client.Shutdown()
				r := router.New()
				identity := func(next fasthttp.RequestHandler) fasthttp.RequestHandler { return next }
				NewOpenAIRouter(client, &mockHandlerStore{}, nil, &testLogger{}).RegisterRoutes(r, identity)

				var ctx fasthttp.RequestCtx
				ctx.Request.Header.SetMethod(fasthttp.MethodPost)
				ctx.Request.SetRequestURI("/openai/v1/responses")
				ctx.Request.Header.SetContentType("application/json")
				ctx.Request.SetBodyString(fmt.Sprintf(`{"model":"openai/test-model","input":"hello","stream":%t}`, stream))
				r.Handler(&ctx)
				body := ctx.Response.Body()
				require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode(), "body: %s", body)
				assertTransformations := func(payload []byte, path string) {
					t.Helper()
					got := gjson.GetBytes(payload, path)
					if tc.want == "" {
						require.False(t, got.Exists(), "%s must be absent: %s", path, payload)
					} else {
						require.JSONEq(t, tc.want, got.Raw)
					}
				}
				if !stream {
					assertTransformations(body, "input_transformations")
					return
				}

				require.Contains(t, string(ctx.Response.Header.ContentType()), "text/event-stream")
				var events []string
				for _, frame := range strings.Split(string(body), "\n\n") {
					for _, line := range strings.Split(frame, "\n") {
						if data, ok := strings.CutPrefix(line, "data: "); ok && data != "[DONE]" {
							kind := gjson.Get(data, "type").String()
							if kind == "response.created" || kind == "response.completed" {
								events = append(events, kind)
								assertTransformations([]byte(data), "response.input_transformations")
							}
						}
					}
				}
				require.Equal(t, []string{"response.created", "response.completed"}, events, "body: %s", body)
			})
		}
	}
}
