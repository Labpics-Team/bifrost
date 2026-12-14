package utils

import (
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

func TestRetryAfterHint(t *testing.T) {
	now := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name    string
		headers map[string]string
		want    time.Duration
		wantOK  bool
	}{
		{name: "no hint", headers: map[string]string{"x-request-id": "req_1"}},
		{name: "azure retry-after-ms", headers: map[string]string{"retry-after-ms": "2000"}, want: 2 * time.Second, wantOK: true},
		{name: "sub-second hint stays sub-second", headers: map[string]string{"retry-after-ms": "400"}, want: 400 * time.Millisecond, wantOK: true},
		{name: "retry-after seconds", headers: map[string]string{"Retry-After": "56"}, want: 56 * time.Second, wantOK: true},
		{name: "retry-after fractional seconds", headers: map[string]string{"retry-after": "1.5"}, want: 1500 * time.Millisecond, wantOK: true},
		{name: "retry-after http date", headers: map[string]string{"Retry-After": now.Add(90 * time.Second).Format(http.TimeFormat)}, want: 90 * time.Second, wantOK: true},
		{name: "milliseconds beat seconds", headers: map[string]string{"retry-after-ms": "3000", "Retry-After": "60"}, want: 3 * time.Second, wantOK: true},
		{name: "zero stays zero", headers: map[string]string{"Retry-After": "0"}, wantOK: true},
		{name: "past date means no remaining wait", headers: map[string]string{"Retry-After": now.Add(-time.Minute).Format(http.TimeFormat)}, wantOK: true},
		{name: "an hour stays an hour", headers: map[string]string{"Retry-After": "3600"}, want: time.Hour, wantOK: true},
		{name: "a day stays a day", headers: map[string]string{"Retry-After": "86400"}, want: 24 * time.Hour, wantOK: true},
		{name: "unparsable retry-after gives no hint", headers: map[string]string{"Retry-After": "soon"}},
		{name: "nan gives no hint", headers: map[string]string{"Retry-After": "NaN"}},
		{name: "infinite seconds give no hint", headers: map[string]string{"Retry-After": "inf"}},
		{name: "negative infinity gives no hint", headers: map[string]string{"Retry-After": "-inf"}},
		{name: "negative seconds give no hint", headers: map[string]string{"Retry-After": "-1"}},
		{name: "negative milliseconds give no hint", headers: map[string]string{"retry-after-ms": "-400"}},
		{name: "large representable delay", headers: map[string]string{"Retry-After": "9223372036"}, want: 9223372036 * time.Second, wantOK: true},
		{name: "out-of-range seconds give no hint", headers: map[string]string{"Retry-After": "10000000000"}},
		{name: "out-of-range milliseconds give no hint", headers: map[string]string{"retry-after-ms": "1e300"}},
		{name: "rounded duration boundary gives no hint", headers: map[string]string{"retry-after-ms": "9223372036854.776"}},
		{name: "out-of-range http date gives no hint", headers: map[string]string{"Retry-After": now.AddDate(300, 0, 0).Format(http.TimeFormat)}},
		{name: "invalid milliseconds allow a valid seconds hint", headers: map[string]string{"retry-after-ms": "NaN", "Retry-After": "2"}, want: 2 * time.Second, wantOK: true},
		{name: "overflow milliseconds allow a valid seconds hint", headers: map[string]string{"retry-after-ms": "1e300", "Retry-After": "2"}, want: 2 * time.Second, wantOK: true},
		{name: "openai reset headers are not a hint", headers: map[string]string{
			"x-ratelimit-remaining-requests": "0", "x-ratelimit-reset-requests": "1s",
			"x-ratelimit-remaining-tokens": "0", "x-ratelimit-reset-tokens": "6.5s",
		}},
		{name: "anthropic reset headers are not a hint", headers: map[string]string{
			"anthropic-ratelimit-input-tokens-remaining": "0", "anthropic-ratelimit-input-tokens-reset": now.Add(45 * time.Second).Format(time.RFC3339),
		}},
		{name: "anthropic retry-after is the hint", headers: map[string]string{
			"retry-after":                          "12",
			"anthropic-ratelimit-tokens-remaining": "0", "anthropic-ratelimit-tokens-reset": now.Add(45 * time.Second).Format(time.RFC3339),
		}, want: 12 * time.Second, wantOK: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := fasthttp.AcquireResponse()
			defer fasthttp.ReleaseResponse(resp)
			for k, v := range tc.headers {
				resp.Header.Set(k, v)
			}
			header := func(name string) string { return string(resp.Header.Peek(name)) }
			bifrostErr := &schemas.BifrostError{}
			hint, ok := retryAfterHint(header, now)
			if ok != tc.wantOK {
				t.Fatalf("retryAfterHint valid = %t, want %t (hint %s)", ok, tc.wantOK, hint)
			}
			if ok {
				SetRetryAfter(bifrostErr, hint)
			}
			if got := bifrostErr.ExtraFields.RetryAfter; got != tc.want.Milliseconds() {
				t.Errorf("RetryAfter = %d, want %d", got, tc.want.Milliseconds())
			}
		})
	}
}

// Every error the shared handler builds carries the hint, whatever shape the body took.
func TestHandleProviderAPIError_RetryAfter(t *testing.T) {
	bodies := map[string]string{
		"json":  `{"error":{"message":"Rate limit reached for gpt-4o","type":"requests","code":"rate_limit_exceeded"}}`,
		"empty": ``,
		"html":  `<html><body>Too Many Requests</body></html>`,
		"text":  `slow down`,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			resp := fasthttp.AcquireResponse()
			defer fasthttp.ReleaseResponse(resp)
			resp.SetStatusCode(429)
			resp.Header.Set("retry-after-ms", "400")
			if name == "html" {
				resp.Header.Set("Content-Type", "text/html")
			}
			resp.SetBody([]byte(body))
			var target map[string]any
			bifrostErr := HandleProviderAPIError(resp, &target)
			if bifrostErr == nil || bifrostErr.ExtraFields.RetryAfter != 400 {
				t.Fatalf("RetryAfter = %v, want 400", bifrostErr)
			}
		})
	}

	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(resp)
	resp.SetStatusCode(400)
	resp.SetBody([]byte(`{"error":{"message":"bad request"}}`))
	var target map[string]any
	if bifrostErr := HandleProviderAPIError(resp, &target); bifrostErr.ExtraFields.RetryAfter != 0 {
		t.Errorf("RetryAfter = %d without a hint, want 0", bifrostErr.ExtraFields.RetryAfter)
	}
}

// A hint an error parser already set from the error body is the provider's own answer for
// that error, so a header never replaces it.
func TestApplyRetryAfter_KeepsParserHint(t *testing.T) {
	var headers fasthttp.ResponseHeader
	headers.Set("Retry-After", "5")

	bifrostErr := &schemas.BifrostError{ExtraFields: schemas.BifrostErrorExtraFields{RetryAfter: 39000}}
	ApplyRetryAfter(bifrostErr, &headers)
	if bifrostErr.ExtraFields.RetryAfter != 39000 {
		t.Errorf("RetryAfter = %d, want the parser's 39000", bifrostErr.ExtraFields.RetryAfter)
	}

	fresh := &schemas.BifrostError{}
	ApplyRetryAfter(fresh, &headers)
	if fresh.ExtraFields.RetryAfter != 5000 {
		t.Errorf("RetryAfter = %d, want 5000", fresh.ExtraFields.RetryAfter)
	}
}

func TestApplyRetryAfterHTTP_PreservesProviderDelay(t *testing.T) {
	for _, milliseconds := range []int64{400, time.Hour.Milliseconds()} {
		headers := make(http.Header)
		headers.Set("retry-after-ms", strconv.FormatInt(milliseconds, 10))
		bifrostErr := &schemas.BifrostError{}
		ApplyRetryAfterHTTP(bifrostErr, headers)
		if got := bifrostErr.ExtraFields.RetryAfter; got != milliseconds {
			t.Errorf("RetryAfter = %d, want %d", got, milliseconds)
		}
	}
}

func TestSetRetryAfter_IgnoresNegativeDelay(t *testing.T) {
	bifrostErr := &schemas.BifrostError{ExtraFields: schemas.BifrostErrorExtraFields{RetryAfter: 400}}
	SetRetryAfter(bifrostErr, -time.Second)
	if got := bifrostErr.ExtraFields.RetryAfter; got != 400 {
		t.Errorf("RetryAfter = %d, want the existing 400", got)
	}
}

// The hint is part of the error's JSON so an API caller can honour it too.
func TestRetryAfterSerialization(t *testing.T) {
	b, err := sonic.Marshal(schemas.BifrostErrorExtraFields{RetryAfter: 1500})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := sonic.Unmarshal(b, &fields); err != nil {
		t.Fatal(err)
	}
	if fields["retry_after_ms"] != float64(1500) {
		t.Errorf("retry_after_ms = %v in %s", fields["retry_after_ms"], b)
	}
	b, _ = sonic.Marshal(schemas.BifrostErrorExtraFields{})
	empty := map[string]any{}
	if err := sonic.Unmarshal(b, &empty); err != nil {
		t.Fatal(err)
	}
	if _, present := empty["retry_after_ms"]; present {
		t.Errorf("retry_after_ms present without a hint: %s", b)
	}
}
