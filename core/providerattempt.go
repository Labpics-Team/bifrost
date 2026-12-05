package bifrost

import (
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

func (bifrost *Bifrost) observeProviderConfiguration(provider schemas.ModelProvider, config *schemas.ProviderConfig) string {
	if observer, ok := bifrost.providerAttemptObserver.(schemas.ProviderConfigurationObserver); ok {
		return observer.ProviderConfigured(provider, config)
	}
	return ""
}

func (bifrost *Bifrost) beginProviderAttempt(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string, key schemas.Key, req *schemas.BifrostRequest, revision string) schemas.ProviderAttempt {
	if bifrost.providerAttemptObserver == nil || model == "" {
		return nil
	}
	// Stored-object lookups can walk other keys inside the provider dispatch;
	// the outer retry key is not evidence about which key served that object.
	if req != nil && isKeyScopedLookupRequest(req) {
		return nil
	}
	var requestType schemas.RequestType
	resolvedModel := model
	if req != nil {
		requestType = req.RequestType
		_, resolvedModel, _ = req.GetRequestFields()
	}
	return bifrost.providerAttemptObserver.BeginProviderAttempt(ctx, schemas.ProviderAttemptInfo{
		Provider: provider, ProviderRevision: revision, Model: model, KeyID: key.ID, KeyName: key.Name, Key: key,
		RequestType: requestType, ResolvedModel: resolvedModel,
	})
}

// A stream's socket closes before the retry loop settles its first-token
// deadline. Use the same native timeout here so an observer sees that cause,
// rather than the transport's incidental closed-socket error. The handle is
// captured per attempt, since a later retry can already share the context.
func finishProviderAttempt(attempt schemas.ProviderAttempt, abort *providerUtils.AttemptAbort) {
	if attempt == nil {
		return
	}
	if abort.Fired() {
		attempt.Observe(nil, providerUtils.NewFirstTokenTimeoutError(abort.Timeout()))
	}
	attempt.End()
}
