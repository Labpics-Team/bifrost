package utils

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

// ApplyRetryAfter stamps the retry hint from the response headers onto the error's
// ExtraFields.RetryAfter, in milliseconds. It leaves the error alone when the headers carry
// no hint, and when a provider's error parser already set one from the error body, which
// is the provider's own answer for that error. Only explicit hints count, in this order:
//
//   - retry-after-ms: milliseconds (Azure OpenAI);
//   - Retry-After: seconds or an HTTP date (OpenAI, Azure OpenAI, Anthropic, Groq, OpenRouter).
//
// Rate-limit reset headers (x-ratelimit-reset-*, anthropic-ratelimit-*-reset) are not read:
// they say when each limit refills, not how long this request must wait, and a request
// that needs more than a limit has left is refused while that limit still reads non-zero.
func ApplyRetryAfter(bifrostErr *schemas.BifrostError, headers *fasthttp.ResponseHeader) {
	if bifrostErr == nil || headers == nil || bifrostErr.ExtraFields.RetryAfter != 0 {
		return
	}
	header := func(name string) string {
		return strings.TrimSpace(string(headers.Peek(name)))
	}
	if hint, ok := retryAfterHint(header, time.Now()); ok {
		SetRetryAfter(bifrostErr, hint)
	}
}

// ApplyRetryAfterHTTP is ApplyRetryAfter for a net/http response, used by the token exchanges
// that run on an *http.Client rather than fasthttp.
func ApplyRetryAfterHTTP(bifrostErr *schemas.BifrostError, headers http.Header) {
	if bifrostErr == nil || headers == nil || bifrostErr.ExtraFields.RetryAfter != 0 {
		return
	}
	header := func(name string) string {
		return strings.TrimSpace(headers.Get(name))
	}
	if hint, ok := retryAfterHint(header, time.Now()); ok {
		SetRetryAfter(bifrostErr, hint)
	}
}

// SetRetryAfter records a provider's non-negative retry hint in milliseconds.
func SetRetryAfter(bifrostErr *schemas.BifrostError, hint time.Duration) {
	if bifrostErr == nil || hint < 0 {
		return
	}
	bifrostErr.ExtraFields.RetryAfter = hint.Milliseconds()
}

// retryAfterHint reads a retry hint from the response headers. now anchors an HTTP-date
// Retry-After.
func retryAfterHint(header func(string) string, now time.Time) (time.Duration, bool) {
	if v := header("retry-after-ms"); v != "" {
		if ms, err := strconv.ParseFloat(v, 64); err == nil {
			if hint, ok := scaledDuration(ms, time.Millisecond); ok {
				return hint, true
			}
		}
	}
	if v := header("Retry-After"); v != "" {
		if seconds, err := strconv.ParseFloat(v, 64); err == nil {
			if hint, ok := scaledDuration(seconds, time.Second); ok {
				return hint, true
			}
		}
		if at, err := http.ParseTime(v); err == nil {
			hint := max(at.Sub(now), 0)
			if at.After(now.Add(hint)) {
				return 0, false // Sub saturated because the date exceeds time.Duration.
			}
			return hint, true
		}
	}
	return 0, false
}

// scaledDuration rejects invalid or unrepresentable hints before converting to an integer.
func scaledDuration(count float64, unit time.Duration) (time.Duration, bool) {
	nanoseconds := count * float64(unit)
	// 2^63 is exclusive: float64(MaxInt64) rounds up to that same value.
	if math.IsNaN(nanoseconds) || math.IsInf(nanoseconds, 0) || nanoseconds < 0 || nanoseconds >= 1<<63 {
		return 0, false
	}
	return time.Duration(nanoseconds), true
}
