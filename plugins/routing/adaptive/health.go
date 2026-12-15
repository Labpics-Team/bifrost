package adaptive

import (
	"math"
	"time"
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

// Keep the incident's opening signal, even after the route has recovered.
func (r *route) degradation() string {
	switch {
	case r.ErrorRate > 0.05:
		return "error_rate"
	case r.latencyRatio(0) >= degradedLatencyRatio:
		return "latency"
	default:
		return ""
	}
}

func latencyFactor(ratio float64) float64 {
	return 0.5 + 0.5/math.Sqrt(max(1, ratio))
}

// A cooldown may defer to an untried route or one still accepting
// work. Once every choice has refused, old failures cannot prove that
// the most recently tried route is the only one with capacity.
func (r *route) accepting() bool {
	return r == nil || r.Consecutive == 0
}

// A transient cooldown defers traffic until its deadline. Expiry is not
// a successful observation: the key stays recovering until real outcomes earn
// back its share, even when restored from an older checkpoint.
func (r *route) failed(now time.Time) bool {
	return r.FailedUntil.After(now)
}

func (r *route) recovering() bool {
	return !r.FailedUntil.IsZero() || r.Recovering && r.Recoveries < 5
}

// Health is independent of current load. During recovery clean outcomes
// earn back traffic without a second penalty for the preceding failures.
func (r *route) healthScore(peerBaseline float64) float64 {
	return r.reliability() * latencyFactor(r.latencyRatio(peerBaseline))
}

func (r *route) reliability() float64 {
	if r == nil {
		return 1
	}
	if r.recovering() {
		return 0.1 + 0.18*float64(min(r.Recoveries, 5))
	}
	return math.Max(0.05, math.Pow(1-r.ErrorRate, 3))
}

// Bound the effect of long streams so a fast refusal cannot outweigh
// healthy traffic just because it has fewer outstanding attempts.
func loadFactor(inflight int) float64 {
	return 1 - 0.2*float64(inflight)/(1+float64(inflight))
}

func (c *Controller) healthScoreLocked(id routeID, now time.Time, peerBaseline float64) float64 {
	if c.holdLocked(id, now) != nil {
		return 0
	}
	r := c.routes[id]
	if r == nil {
		return 1
	}
	if r.failed(now) {
		return 0
	}
	return r.healthScore(peerBaseline)
}

func (c *Controller) keyWeightLocked(id routeID, now time.Time, peerBaseline float64) float64 {
	score := c.healthScoreLocked(id, now, peerBaseline)
	if r := c.routes[id]; r != nil {
		return score * loadFactor(r.Inflight)
	}
	return score
}

// lastResortScoreLocked describes usable evidence when the whole pool
// is refusing work. A temporary refusal does not establish
// the same absence of capacity as a rejected credential or model. No hold
// is released and no ordinary eligibility is granted by this calculation.
func (c *Controller) lastResortScoreLocked(id routeID, now time.Time) float64 {
	if c.holdLocked(id, now) != nil {
		return 0
	}
	if r := c.routes[id]; r != nil {
		// Native keyless providers do not create a durable key hold.
		// A current failure cooldown can nevertheless carry the same
		// confirmed refusal classification. Do not mistake it for capacity.
		if id.KeyID == "" && r.failed(now) && r.FailureClass.IsPermanentPerKey() {
			return 0
		}
		return r.healthScore(0)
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
	// Activity and caller cancellations do not refresh health evidence. An old
	// checkpoint without an observation time has unknown age and may be checked.
	return (r.LastObserved.IsZero() || now.Sub(r.LastObserved) >= recoveryInterval) &&
		(r.recovering() || r.degradation() != "")
}
