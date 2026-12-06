package adaptive

import (
	"net/http"

	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

// hasOutput measures useful provider progress. It is intentionally independent
// of retry safety: an unknown event can commit a stream without carrying output.
// In particular, starting a reasoning item is not the first reasoning token.
func hasOutput(result *schemas.BifrostResponse) bool { return result.HasStreamOutput() }

// passthroughResponseError observes the provider's error without changing the
// passthrough response or retry path. Unknown native bodies still have a real
// HTTP status; a raw 429 or 5xx must not recover a key as successful traffic.
func passthroughResponseError(result *schemas.BifrostResponse) *schemas.BifrostError {
	if result == nil || result.PassthroughResponse == nil {
		return nil
	}
	response := result.PassthroughResponse
	err := response.GetProviderError()
	if err == nil {
		return nil
	}
	// Copy the envelope before attaching transport hints; providers can retain
	// their parsed error on several chunks. Nothing in route state retains a body.
	observed := *err
	headers := make(http.Header, len(response.Headers))
	for name, value := range response.Headers {
		headers.Set(name, value)
	}
	providerUtils.ApplyRetryAfterHTTP(&observed, headers)
	return &observed
}
