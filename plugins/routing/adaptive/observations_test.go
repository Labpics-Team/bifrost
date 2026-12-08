package adaptive

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/kvstore"
)

func observationController() (*Controller, *time.Time) {
	c, now := testController()
	c.SetCatalog(func(string) []schemas.ModelProvider { return []schemas.ModelProvider{"p1", "p2"} },
		func(context.Context, schemas.ModelProvider) ([]schemas.Key, error) { return testKeys[:1], nil },
		func(schemas.ModelProvider, schemas.Key, string) bool { return true })
	return c, now
}

func successfulOperation(t *testing.T, c *Controller, now *time.Time, ctx *schemas.BifrostContext, provider schemas.ModelProvider, op schemas.RequestType, duration time.Duration) {
	t.Helper()
	a := c.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{
		RequestType: op, FreshWork: true, Provider: provider, Model: "m", Key: testKeys[0], KeyID: "a", KeyName: "A",
	})
	if a == nil {
		t.Fatal("attempt was not observed")
	}
	*now = now.Add(duration)
	a.Observe(&schemas.BifrostResponse{}, nil)
	a.End()
}

func selectProvider(t *testing.T, c *Controller, ctx *schemas.BifrostContext, req *schemas.BifrostRequest, want schemas.ModelProvider) {
	t.Helper()
	if err := c.Route(ctx, req); err != nil {
		t.Fatal(err)
	}
	p, _, _ := req.GetRequestFields()
	if p != want {
		t.Fatalf("provider = %q, want %q", p, want)
	}
}

func TestAdaptiveRefreshesStaleHealthyAlternative(t *testing.T) {
	c, now := observationController()
	successfulOperation(t, c, now, testContext(), "p1", schemas.ChatCompletionRequest, 100*time.Millisecond)
	successfulOperation(t, c, now, testContext(), "p2", schemas.ChatCompletionRequest, 400*time.Millisecond)
	selectProvider(t, c, testContext(), routeRequest(""), "p1")
	*now = now.Add(recoveryInterval + time.Second)
	successfulOperation(t, c, now, testContext(), "p1", schemas.ChatCompletionRequest, 100*time.Millisecond)

	check := testContext()
	selectProvider(t, c, check, routeRequest(""), "p2")
	reserved, ok := check.Value(probeContextKey{}).(probeReservation)
	if !ok || !reserved.providerOnly {
		t.Fatal("stale alternative did not get the existing provider check lease")
	}
	// A second genuine request must not be used for the same check.
	selectProvider(t, c, testContext(), routeRequest(""), "p1")
	successfulOperation(t, c, now, check, "p2", schemas.ChatCompletionRequest, 20*time.Millisecond)
	selectProvider(t, c, testContext(), routeRequest(""), "p2")
	if got := c.routes[routeID{"p2", "m", "a"}].operationObservation(schemas.ChatCompletionRequest).latency; got != 20 {
		t.Fatalf("stale evidence was not replaced: %v", got)
	}
}

func TestAdaptiveSeparatesOperationsAndNewWork(t *testing.T) {
	c, now := observationController()
	successfulOperation(t, c, now, testContext(), "p1", schemas.ChatCompletionRequest, 20*time.Millisecond)
	successfulOperation(t, c, now, testContext(), "p2", schemas.ChatCompletionRequest, 100*time.Millisecond)
	successfulOperation(t, c, now, testContext(), "p1", schemas.ResponsesRequest, 400*time.Millisecond)
	successfulOperation(t, c, now, testContext(), "p2", schemas.ResponsesRequest, 30*time.Millisecond)
	selectProvider(t, c, testContext(), routeRequest(""), "p1")
	r := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Model: "m"}}
	selectProvider(t, c, testContext(), r, "p2")

	// Even a successful continuation is not evidence about new work.
	a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{RequestType: schemas.ChatCompletionRequest, Provider: "p1", Model: "m", KeyID: "a", Key: testKeys[0]})
	*now = now.Add(500 * time.Millisecond)
	a.Observe(&schemas.BifrostResponse{}, nil)
	a.End()
	if got := c.routes[routeID{"p1", "m", "a"}].operationObservation(schemas.ChatCompletionRequest).latency; got != 20 {
		t.Fatalf("continuation changed the new-work observation: %v", got)
	}
}

func TestAdaptiveMeasuresOutputAfterResponsesPreamble(t *testing.T) {
	c, now := observationController()
	a := c.BeginProviderAttempt(testContext(), schemas.ProviderAttemptInfo{RequestType: schemas.ResponsesStreamRequest, FreshWork: true, Provider: "p1", Model: "m", KeyID: "a", Key: testKeys[0]})
	*now = now.Add(10 * time.Millisecond)
	a.Observe(&schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeCreated, ExtraFields: schemas.BifrostResponseExtraFields{Latency: 10}}}, nil)
	*now = now.Add(90 * time.Millisecond)
	delta := "useful output"
	a.Observe(&schemas.BifrostResponse{ResponsesStreamResponse: &schemas.BifrostResponsesStreamResponse{Type: schemas.ResponsesStreamResponseTypeOutputTextDelta, Delta: &delta, ExtraFields: schemas.BifrostResponseExtraFields{Latency: 2}}}, nil)
	*now = now.Add(10 * time.Second)
	a.End()
	r := c.routes[routeID{"p1", "m", "a"}]
	if got := r.operationObservation(schemas.ResponsesStreamRequest).latency; got != 100 {
		t.Fatalf("first output = %v ms, want 100 ms", got)
	}
	if r.LatencyMS != 10 {
		t.Fatalf("legacy health observation changed: %v", r.LatencyMS)
	}
}

func TestAdaptiveStaleExplorationKeepsNativeSessionAndOpaqueHistory(t *testing.T) {
	c, now := observationController()
	successfulOperation(t, c, now, testContext(), "p1", schemas.ResponsesRequest, 20*time.Millisecond)
	successfulOperation(t, c, now, testContext(), "p2", schemas.ResponsesRequest, 100*time.Millisecond)
	*now = now.Add(recoveryInterval + time.Second)
	successfulOperation(t, c, now, testContext(), "p1", schemas.ResponsesRequest, 20*time.Millisecond)

	kv, err := kvstore.New(kvstore.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	affinity := c.SessionAffinity(bifrost.NewSessionAffinity(kv, bifrost.NewDefaultLogger(schemas.LogLevelError)))
	ctx := testContext()
	ctx.SetValue(schemas.BifrostContextKeySessionID, "continued")
	p1 := schemas.Route{Provider: "p1", Model: "m"}
	p2 := schemas.Route{Provider: "p2", Model: "m"}
	binding := bifrost.SessionStateKey(ctx, bifrost.SessionStateKindRoute, "", "m")
	if err := kv.SetWithTTL(binding, bifrost.RouteStateValue(p1), time.Hour); err != nil {
		t.Fatal(err)
	}
	fresh := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Model: "m"}}
	selectProvider(t, c, ctx, fresh, "p2")
	if got := affinity.ResolveRoute(ctx, schemas.Route{Model: "m"}, []schemas.Route{p2, p1}); got[0] != p1 {
		t.Fatalf("optional check displaced healthy affinity: %+v", got)
	}
	if ctx.Value(probeContextKey{}) != nil {
		t.Fatal("unused lease was not released")
	}

	continued := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Model: "m"}}
	var history []schemas.ResponsesMessage
	if err := json.Unmarshal([]byte("[{\"type\":\"compaction\",\"id\":\"cmp_opaque\",\"encrypted_content\":\"opaque-context\"},{\"type\":\"reasoning\",\"id\":\"rs_opaque\",\"encrypted_content\":\"opaque-reasoning\",\"summary\":[]},{\"role\":\"user\",\"content\":\"continue\"}]"), &history); err != nil {
		t.Fatal(err)
	}
	continued.ResponsesRequest.Input = history
	before, err := json.Marshal(continued.ResponsesRequest.Input)
	if err != nil {
		t.Fatal(err)
	}
	if schemas.FreshRoutingWork(ctx, continued) {
		t.Fatal("opaque history classified as new work")
	}
	selectProvider(t, c, ctx, continued, "p1")
	after, err := json.Marshal(continued.ResponsesRequest.Input)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) || ctx.Value(probeContextKey{}) != nil {
		t.Fatal("optional exploration altered history or reserved a check for continuation")
	}
}
