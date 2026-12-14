package adaptive

import (
	"math"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

// The public EE contract defines the signals and their precedence, not its
// coefficients. Keep the fork's tuning private and in this one calculation.
const (
	recoveryInterval     = 30 * time.Second
	baselineDecay        = 0.02
	degradedLatencyRatio = 2
)

func (r *route) observeLatency(measured float64) {
	if measured <= 0 {
		return
	}
	if r.BaselineLatencyMS <= 0 {
		r.BaselineLatencyMS = r.LatencyMS
		if r.BaselineLatencyMS <= 0 {
			r.BaselineLatencyMS = measured
		}
	}
	if r.LatencyMS <= 0 {
		r.LatencyMS = measured
	} else {
		r.LatencyMS += decay * (measured - r.LatencyMS)
	}
	r.BaselineLatencyMS += baselineDecay * (measured - r.BaselineLatencyMS)
}

func (r *route) latencyRatio(peerBaseline float64) float64 {
	ratio := 1.0
	if r.BaselineLatencyMS > 0 {
		ratio = max(ratio, r.LatencyMS/r.BaselineLatencyMS)
	}
	if peerBaseline > 0 {
		ratio = max(ratio, r.LatencyMS/peerBaseline)
	}
	return ratio
}

// A transient cooldown describes observed health, not eligibility. Expiry
// is not a successful observation, including after checkpoint restoration.
func (r *route) failed(now time.Time) bool {
	return r.FailedUntil.After(now)
}

func (r *route) recovering() bool {
	return !r.FailedUntil.IsZero() || r.Recovering && r.Recoveries < 5
}

// Observed failure and outstanding work are preferences, not capacity limits.
// A slow, expensive request is not evidence that a different request cannot run.
func (r *route) healthScore() float64 {
	return math.Max(0.05, 1-r.ErrorRate)
}

func (r *route) loadFactor() float64 {
	return 1 / (1 + float64(r.Inflight))
}

func (c *Controller) healthScoreLocked(id routeID, now time.Time) float64 {
	if c.blockedLocked(id, now) {
		return 0
	}
	r := c.routes[id]
	if r == nil {
		return 1
	}
	// A keyless provider can have an explicit credential/model refusal too.
	if id.KeyID == "" && r.failed(now) && r.FailureClass.IsPermanentPerKey() {
		return 0
	}
	return r.healthScore()
}

func (c *Controller) keyWeightLocked(id routeID, now time.Time) float64 {
	score := c.healthScoreLocked(id, now)
	if r := c.routes[id]; r != nil {
		return score * r.loadFactor()
	}
	return score
}

// lastResortScoreLocked describes usable evidence after ordinary health
// selection has exhausted its pool. A temporary refusal does not establish
// the same absence of capacity as a rejected credential or model. No hold
// is released and no ordinary eligibility is granted by this calculation.
func (c *Controller) lastResortScoreLocked(id routeID, now time.Time) float64 {
	if h := c.holdLocked(id, now); h != nil && h.HoldClass != schemas.FailureClassRateLimit {
		return 0
	}
	if r := c.routes[id]; r != nil {
		// Native keyless providers do not create a durable key hold.
		// A current failure cooldown can nevertheless carry the same
		// confirmed refusal classification. Do not mistake it for capacity.
		if id.KeyID == "" && r.failed(now) && r.FailureClass.IsPermanentPerKey() {
			return 0
		}
		return r.healthScore()
	}
	return 1
}

// recoveryDueLocked grants a stale unhealthy route one live observation through
// the existing probe lease. Ranking alone can otherwise starve a route after
// its first success, before it has earned a healthy score again.
func (c *Controller) recoveryDueLocked(r *route, now time.Time) bool {
	if r == nil || r.failed(now) || r.ProbeUntil.After(now) || c.holdLocked(r.routeID, now) != nil {
		return false
	}
	// Load affects the score, but a stalled physical request must not prevent
	// future observations after the current admission lease expires.
	return now.Sub(r.LastSeen) >= recoveryInterval &&
		(r.recovering() || r.ErrorRate > 0.05 || r.latencyRatio(0) >= degradedLatencyRatio)
}
