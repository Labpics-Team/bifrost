package adaptive

import (
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

type operationObservation struct {
	latency float64
	at      time.Time
}

// Finite native operation types bound this disposable map. Credential/provider
// revision changes retire it with its route; no new durable ledger is needed.
type operationObservations struct {
	values map[schemas.RequestType]operationObservation
}

func comparableOperation(op schemas.RequestType) bool {
	switch op {
	case schemas.ChatCompletionRequest, schemas.ChatCompletionStreamRequest,
		schemas.ResponsesRequest, schemas.ResponsesStreamRequest,
		schemas.TextCompletionRequest, schemas.TextCompletionStreamRequest,
		schemas.EmbeddingRequest:
		return true
	}
	return false
}

// Compare successful first-output times of the same operation. After an idle
// interval a new observation replaces stale evidence instead of averaging it
// into the current regime.
func (r *route) observeOperation(op schemas.RequestType, latency time.Duration, now time.Time) {
	if !comparableOperation(op) || latency <= 0 {
		return
	}
	if r.operations == nil {
		r.operations = &operationObservations{values: make(map[schemas.RequestType]operationObservation)}
	}
	sample := float64(latency) / float64(time.Millisecond)
	old := r.operations.values[op]
	if old.latency > 0 && now.Sub(old.at) < recoveryInterval {
		sample = old.latency + decay*(sample-old.latency)
	}
	r.operations.values[op] = operationObservation{latency: sample, at: now}
}

func (r *route) operationObservation(op schemas.RequestType) operationObservation {
	if r == nil || r.operations == nil {
		return operationObservation{}
	}
	return r.operations.values[op]
}
