package adaptive

import (
	"math"
	"math/bits"
	"strings"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

const (
	maxWorkloads         = 16
	measurementFreshness = 5 * time.Minute
)

type workloadContextKey struct{}

// workload describes comparable work, not a model identity or a permission.
// Input size is a coarse byte band, never a token count or a retained prompt.
type workload struct {
	RequestType schemas.RequestType
	Effort      string
	Mode        string
	Thinking    string
	Tier        string
	InputBand   uint8
	OutputBand  uint8
	BudgetBand  uint8
	Reasoning   uint8
	Media       uint8
}

const (
	workloadImage uint8 = 1 << iota
	workloadAudio
	workloadFile
	workloadOtherMedia
)

type measurement struct {
	workload
	Samples    uint64
	LatencyMS  float64
	BaselineMS float64
	ObservedAt time.Time
}

// prepareWorkload reads only lengths and typed parameters. It never tokenizes,
// copies or serializes a prompt. Opaque and non-text operations keep their own
// request type and do not inherit a text-generation latency distribution.
func prepareWorkload(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) {
	if ctx == nil || req == nil || req.RequestType == "" {
		return
	}
	w := workload{RequestType: req.RequestType}
	bytes := 0
	add := func(text *string) {
		if text != nil {
			bytes += len(*text)
		}
	}
	addPart := func(part *schemas.ResponsesMessageContentBlock) {
		add(part.Text)
		if part.ResponsesInputMessageContentBlockImage != nil {
			w.Media |= workloadImage
			if part.ImageURL != nil && strings.HasPrefix(*part.ImageURL, "data:") {
				add(part.ImageURL)
			}
		}
		if part.Audio != nil {
			w.Media |= workloadAudio
			bytes += len(part.Audio.Data)
		}
		if part.ResponsesInputMessageContentBlockFile != nil || part.FileID != nil {
			w.Media |= workloadFile
			if part.ResponsesInputMessageContentBlockFile != nil {
				add(part.FileData)
			}
		}
	}
	if r := req.ChatRequest; r != nil {
		if p := r.Params; p != nil {
			w.OutputBand = tokenBudgetBand(p.MaxCompletionTokens)
			if p.Reasoning != nil {
				w.Effort = boundedParameter(p.Reasoning.Effort)
				w.Mode = boundedParameter(p.Reasoning.Mode)
				w.Thinking = boundedParameter(p.Reasoning.Type)
				w.BudgetBand = tokenBudgetBand(p.Reasoning.MaxTokens)
				if p.Reasoning.Enabled != nil {
					w.Reasoning = 1
					if *p.Reasoning.Enabled {
						w.Reasoning = 2
					}
				}
			}
			if p.ServiceTier != nil {
				w.Tier = boundedString(string(*p.ServiceTier))
			}
		}
		for i := range r.Input {
			m := &r.Input[i]
			if m.ChatAssistantMessage != nil {
				add(m.Reasoning)
				for _, call := range m.ToolCalls {
					bytes += len(call.Function.Arguments)
					if call.Custom != nil {
						bytes += len(call.Custom.Input)
					}
				}
			}
			if m.Content != nil {
				add(m.Content.ContentStr)
				for _, part := range m.Content.ContentBlocks {
					add(part.Text)
					if part.ImageURLStruct != nil {
						w.Media |= workloadImage
						if strings.HasPrefix(part.ImageURLStruct.URL, "data:") {
							bytes += len(part.ImageURLStruct.URL)
						}
					}
					if part.InputAudio != nil {
						w.Media |= workloadAudio
						bytes += len(part.InputAudio.Data)
					}
					if part.File != nil {
						w.Media |= workloadFile
						add(part.File.FileData)
					}
				}
			}
		}
		bytes = max(bytes, len(r.RawRequestBody))
	} else if r := req.ResponsesRequest; r != nil {
		if p := r.Params; p != nil {
			w.OutputBand = tokenBudgetBand(p.MaxOutputTokens)
			if p.Reasoning != nil {
				w.Effort = boundedParameter(p.Reasoning.Effort)
				w.Mode = boundedParameter(p.Reasoning.Mode)
				w.Thinking = boundedParameter(p.Reasoning.Type)
				w.BudgetBand = tokenBudgetBand(p.Reasoning.MaxTokens)
			}
			if p.ServiceTier != nil {
				w.Tier = boundedString(string(*p.ServiceTier))
			}
			add(p.Instructions)
		}
		for i := range r.Input {
			m := &r.Input[i]
			if m.ResponsesToolMessage != nil {
				add(m.Arguments)
				if m.ResponsesCustomToolCall != nil {
					bytes += len(m.ResponsesCustomToolCall.Input)
				}
				if m.Output != nil {
					add(m.Output.ResponsesToolCallOutputStr)
					for i := range m.Output.ResponsesFunctionToolCallOutputBlocks {
						addPart(&m.Output.ResponsesFunctionToolCallOutputBlocks[i])
					}
					for _, part := range m.Output.ResponsesShellCallOutput {
						bytes += len(part.Stdout) + len(part.Stderr)
					}
				}
			}
			if m.ResponsesReasoning != nil {
				add(m.EncryptedContent)
				for _, summary := range m.Summary {
					bytes += len(summary.Text)
				}
			}
			if m.Content != nil {
				add(m.Content.ContentStr)
				for i := range m.Content.ContentBlocks {
					addPart(&m.Content.ContentBlocks[i])
				}
			}
		}
		bytes = max(bytes, len(r.RawRequestBody))
	} else if r := req.TextCompletionRequest; r != nil {
		if r.Params != nil {
			w.OutputBand = tokenBudgetBand(r.Params.MaxTokens)
		}
		if r.Input != nil {
			add(r.Input.PromptStr)
			for _, text := range r.Input.PromptArray {
				bytes += len(text)
			}
		}
		bytes = max(bytes, len(r.RawRequestBody))
	} else if r := req.EmbeddingRequest; r != nil {
		for _, item := range r.Input {
			for _, part := range item.Content {
				add(part.Text)
				if part.Type != "" && part.Type != schemas.EmbeddingContentPartTypeText {
					w.Media |= workloadOtherMedia
				}
				for _, media := range []*schemas.EmbeddingMediaPart{part.Image, part.Audio, part.File, part.Video} {
					if media != nil {
						add(media.Data)
					}
				}
			}
		}
		bytes = max(bytes, len(r.RawRequestBody))
	} else if r := req.SpeechRequest; r != nil {
		if r.Input != nil {
			bytes = len(r.Input.Input)
		}
		bytes = max(bytes, len(r.RawRequestBody))
	} else if r := req.TranscriptionRequest; r != nil {
		if r.Input != nil {
			bytes = len(r.Input.File)
		}
		bytes = max(bytes, len(r.RawRequestBody))
	}
	if bytes > 0 {
		w.InputBand = uint8(1 + (max(0, bits.Len(uint(bytes-1))-12)+1)/2)
		w.InputBand = min(w.InputBand, 5)
	}
	ctx.SetValue(workloadContextKey{}, w)
}

func boundedParameter(value *string) string {
	if value == nil {
		return ""
	}
	return boundedString(*value)
}

func tokenBudgetBand(value *int) uint8 {
	if value == nil || *value <= 0 {
		return 0
	}
	return uint8(min(6, 1+(max(0, bits.Len(uint(*value-1))-10)+1)/2))
}

func boundedString(value string) string {
	if len(value) > 32 {
		return ""
	}
	return value
}

func requestWorkload(ctx *schemas.BifrostContext) workload {
	if ctx == nil {
		return workload{}
	}
	if w, ok := ctx.Value(workloadContextKey{}).(workload); ok {
		return w
	}
	t, _ := ctx.Value(schemas.BifrostContextKeyHTTPRequestType).(schemas.RequestType)
	return workload{RequestType: t}
}

func (r *route) measurement(w workload, now time.Time) measurement {
	if w == (workload{}) {
		// Compatibility for SDK selectors without request metadata and older
		// checkpoints. A typed request never borrows another workload's latency.
		return measurement{Samples: r.Samples, LatencyMS: r.LatencyMS, BaselineMS: r.BaselineLatencyMS, ObservedAt: r.LastSeen}
	}
	for _, m := range r.measurements[:r.measurementCount] {
		if m.workload == w && now.Sub(m.ObservedAt) <= measurementFreshness {
			return m
		}
	}
	return measurement{}
}

func (r *route) observeWorkload(w workload, ms float64, now time.Time) {
	if ms <= 0 || math.IsNaN(ms) || math.IsInf(ms, 0) {
		return
	}
	r.observeLatency(ms)
	r.LatencySamples++
	if w == (workload{}) {
		return
	}
	at, oldest := -1, 0
	for i, m := range r.measurements[:r.measurementCount] {
		if m.workload == w {
			at = i
			break
		}
		if m.ObservedAt.Before(r.measurements[oldest].ObservedAt) {
			oldest = i
		}
	}
	if at < 0 {
		if r.measurementCount < maxWorkloads {
			at = int(r.measurementCount)
			r.measurementCount++
		} else {
			at = oldest
		}
		// A short JSON string can share a large request buffer. Retain only
		// the bounded parameter bytes in the route's measurement history.
		w.Effort, w.Tier = strings.Clone(w.Effort), strings.Clone(w.Tier)
		w.Mode, w.Thinking = strings.Clone(w.Mode), strings.Clone(w.Thinking)
		r.measurements[at] = measurement{workload: w}
	}
	m := &r.measurements[at]
	if m.Samples == 0 || now.Sub(m.ObservedAt) > measurementFreshness {
		*m = measurement{workload: m.workload, LatencyMS: ms, BaselineMS: ms}
	} else {
		m.LatencyMS += decay * (ms - m.LatencyMS)
		m.BaselineMS += baselineDecay * (ms - m.BaselineMS)
	}
	m.Samples++
	m.ObservedAt = now
}

// routeEstimate is shared by provider and key selection.
// Weight is relative service suitability, not a claim about a provider's quota.
type routeEstimate struct {
	weight  float64
	latency float64
}

func (c *Controller) estimateLocked(id routeID, w workload, now time.Time, peerBaseline float64) routeEstimate {
	if c.holdLocked(id, now) != nil {
		return routeEstimate{}
	}
	r := c.routes[id]
	if r == nil {
		return routeEstimate{weight: 1}
	}
	if r.failed(now) {
		return routeEstimate{}
	}
	m := r.measurement(w, now)
	ratio := 1.0
	if m.BaselineMS > 0 {
		ratio = max(ratio, m.LatencyMS/m.BaselineMS)
	}
	if peerBaseline > 0 {
		ratio = max(ratio, m.LatencyMS/peerBaseline)
	}
	weight := r.healthWeight() * latencyFactor(ratio) / (1 + float64(max(0, r.Inflight)))
	return routeEstimate{weight: weight, latency: m.LatencyMS}
}
