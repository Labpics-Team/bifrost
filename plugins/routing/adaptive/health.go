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

func (r *route) latencyRatio(now time.Time) float64 {
	ratio := 1.0
	if r.measurementCount > 0 {
		for _, m := range r.measurements[:r.measurementCount] {
			if m.BaselineMS > 0 && now.Sub(m.ObservedAt) <= measurementFreshness {
				ratio = max(ratio, m.LatencyMS/m.BaselineMS)
			}
		}
		return ratio
	}
	if r.BaselineLatencyMS > 0 {
		ratio = max(ratio, r.LatencyMS/r.BaselineLatencyMS)
	}
	return ratio
}

func latencyFactor(ratio float64) float64 {
	return 1 / math.Sqrt(max(1, ratio))
}

// A transient cooldown excludes traffic only until its deadline. Expiry is not
// a successful observation: the key stays recovering until real outcomes earn
// back its share, even when restored from an older checkpoint.
func (r *route) failed(now time.Time) bool {
	return r.FailedUntil.After(now)
}

func (r *route) recovering() bool {
	return !r.FailedUntil.IsZero() || r.Recovering && r.Recoveries < 5
}

func (r *route) needsRecovery(now time.Time) bool {
	return r.recovering() || r.ErrorRate > 0.05 || r.latencyRatio(now) >= degradedLatencyRatio
}

func (r *route) healthWeight() float64 {
	w := math.Max(0.05, math.Pow(1-r.ErrorRate, 3))
	if r.recovering() {
		w *= 0.1 + 0.18*float64(r.Recoveries)
	}
	return w
}

func (c *Controller) keyWeightLocked(id routeID, now time.Time, peerBaseline float64) float64 {
	return c.estimateLocked(id, workload{}, now, peerBaseline).weight
}

// recoveryDueLocked grants a stale idle route one live observation through the
// existing probe lease. Ranking alone would never notice an improvement in a
// healthy but slower peer. A warm session never has to move for this check.
func (c *Controller) recoveryDueLocked(r *route, now time.Time) bool {
	if r == nil || r.failed(now) || r.ProbeUntil.After(now) || c.holdLocked(r.routeID, now) != nil {
		return false
	}
	// Load affects the score, but a stalled physical request must not prevent
	// future observations after the current admission lease expires.
	return now.Sub(r.LastSeen) >= recoveryInterval && (r.Inflight == 0 || r.needsRecovery(now))
}
