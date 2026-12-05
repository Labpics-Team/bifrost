package adaptive

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/maximhq/bifrost/core/schemas"
)

func TestAdaptiveWorkloadsDoNotCompareUnrelatedLatency(t *testing.T) {
	c, now := testController()
	observe(c, "p", "m", "a", nil)
	r := c.routes[routeID{"p", "m", "a"}]
	short := workload{RequestType: schemas.ChatCompletionStreamRequest, InputBand: 1}
	long := workload{RequestType: schemas.ResponsesStreamRequest, InputBand: 4, Effort: "high"}
	for range 5 {
		r.observeWorkload(short, 10, *now)
	}
	for range 5 {
		r.observeWorkload(long, 10000, *now)
	}
	if got := c.stateLocked(r, *now); got != "healthy" {
		t.Fatalf("a change in workload mix degraded the route: %s", got)
	}
	if got := c.estimateLocked(r.routeID, short, *now, 0).latency; got != 10 {
		t.Fatalf("short chat inherited long reasoning latency: %v", got)
	}
	if got := c.estimateLocked(r.routeID, workload{RequestType: schemas.EmbeddingRequest}, *now, 0).latency; got != 0 {
		t.Fatalf("an unseen operation inherited text latency: %v", got)
	}
	*now = now.Add(measurementFreshness + time.Second)
	if got := c.estimateLocked(r.routeID, short, *now, 0).latency; got != 0 {
		t.Fatalf("stale latency remained a measured preference: %v", got)
	}
}

func TestAdaptiveWorkloadCountsAgentToolPayload(t *testing.T) {
	text := strings.Repeat("x", 64<<10)
	for _, input := range []schemas.ResponsesMessage{
		{Content: &schemas.ResponsesMessageContent{ContentStr: &text}},
		{ResponsesToolMessage: &schemas.ResponsesToolMessage{Arguments: &text}},
		{ResponsesToolMessage: &schemas.ResponsesToolMessage{Output: &schemas.ResponsesToolMessageOutputStruct{ResponsesToolCallOutputStr: &text}}},
		{ResponsesToolMessage: &schemas.ResponsesToolMessage{Output: &schemas.ResponsesToolMessageOutputStruct{ResponsesShellCallOutput: []schemas.ResponsesShellCallOutputContent{{Stdout: text}}}}},
	} {
		ctx := testContext()
		prepareWorkload(ctx, &schemas.BifrostRequest{RequestType: schemas.ResponsesStreamRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Input: []schemas.ResponsesMessage{input}}})
		if got := requestWorkload(ctx).InputBand; got != 3 {
			t.Fatalf("agent input of the same size got band %d, want 3", got)
		}
	}
}

func TestAdaptiveWorkloadSeparatesReasoningModes(t *testing.T) {
	standard, pro, between := "standard", "pro", "between_tools"
	low, high := 1024, 32768
	var seen = make(map[workload]bool)
	for _, reasoning := range []*schemas.ResponsesParametersReasoning{
		{Mode: &standard}, {Mode: &pro}, {Type: &between}, {MaxTokens: &low}, {MaxTokens: &high},
	} {
		ctx := testContext()
		prepareWorkload(ctx, &schemas.BifrostRequest{RequestType: schemas.ResponsesStreamRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Params: &schemas.ResponsesParameters{Reasoning: reasoning}}})
		w := requestWorkload(ctx)
		if seen[w] {
			t.Fatalf("distinct reasoning work was merged: %+v", w)
		}
		seen[w] = true
	}
}

func TestAdaptiveWorkloadDistinguishesMediaAfterLongText(t *testing.T) {
	text, image := strings.Repeat("x", 1<<20), "https://example.com/image.png"
	req := &schemas.BifrostRequest{RequestType: schemas.ResponsesStreamRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Input: []schemas.ResponsesMessage{{Content: &schemas.ResponsesMessageContent{ContentStr: &text}}}}}
	ctx := testContext()
	prepareWorkload(ctx, req)
	plain := requestWorkload(ctx)
	req.ResponsesRequest.Input = append(req.ResponsesRequest.Input, schemas.ResponsesMessage{Content: &schemas.ResponsesMessageContent{ContentBlocks: []schemas.ResponsesMessageContentBlock{{ResponsesInputMessageContentBlockImage: &schemas.ResponsesInputMessageContentBlockImage{ImageURL: &image}}}}})
	prepareWorkload(ctx, req)
	media := requestWorkload(ctx)
	if media == plain || media.Media == 0 {
		t.Fatal("an image after a long history inherited text-only latency")
	}
	if media.InputBand != plain.InputBand {
		t.Fatal("a remote image URL was treated as the size of its image")
	}
	r := &route{}
	now := time.Now()
	r.observeWorkload(plain, 10, now)
	if got := r.measurement(media, now).LatencyMS; got != 0 {
		t.Fatalf("unseen media work borrowed text latency: %v", got)
	}
}

func TestAdaptiveWorkloadSeparatesOutputBudgets(t *testing.T) {
	short, long := 128, 32768
	ctx := testContext()
	req := &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Params: &schemas.ChatParameters{MaxCompletionTokens: &short}}}
	prepareWorkload(ctx, req)
	first := requestWorkload(ctx)
	req.ChatRequest.Params.MaxCompletionTokens = &long
	prepareWorkload(ctx, req)
	if first == requestWorkload(ctx) {
		t.Fatal("a long unary generation inherited a short output budget's latency")
	}
}

func TestAdaptiveWorkloadHistoryIsBounded(t *testing.T) {
	r := &route{}
	now := time.Now()
	for i := range 1000 {
		r.observeWorkload(workload{RequestType: schemas.ResponsesStreamRequest, Effort: fmt.Sprint(i)}, 10, now.Add(time.Duration(i)*time.Second))
	}
	if r.measurementCount != maxWorkloads {
		t.Fatalf("workload history grew to %d", r.measurementCount)
	}
	t.Logf("route storage including %d workload slots: %d bytes; %d routes: %.1f MiB before bounded strings", maxWorkloads, unsafe.Sizeof(*r), maxRoutes, float64(unsafe.Sizeof(*r)*maxRoutes)/(1<<20))
}

func BenchmarkAdaptiveWorkload(b *testing.B) {
	text := strings.Repeat("x", 64<<10)
	req := &schemas.BifrostRequest{RequestType: schemas.ResponsesStreamRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{Input: []schemas.ResponsesMessage{{ResponsesToolMessage: &schemas.ResponsesToolMessage{Output: &schemas.ResponsesToolMessageOutputStruct{ResponsesToolCallOutputStr: &text}}}}}}
	ctx := testContext()
	b.ReportAllocs()
	for b.Loop() {
		prepareWorkload(ctx, req)
	}
}
