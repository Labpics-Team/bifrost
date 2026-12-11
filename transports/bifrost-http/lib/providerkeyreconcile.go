package lib

import (
	"context"
	"errors"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
)

const providerKeyReconcileTimeout = 3 * time.Second

// ReconcileProviderKeys retries an unconfirmed mutation on the next real use.
// A request cannot use the old credential set while the store is unavailable.
// TryLock avoids waiting behind a management handoff holding a core queue lock.
func (c *Config) ReconcileProviderKeys(ctx context.Context, provider schemas.ModelProvider) error {
	c.Mu.RLock()
	uncertain := c.providerKeysUncertain[provider]
	c.Mu.RUnlock()
	if !uncertain {
		return nil
	}
	if !c.providerWriteMu.TryLock() {
		return configstore.ErrProviderKeyCommitUncertain
	}
	defer c.providerWriteMu.Unlock()
	return c.refreshProviderKeysLocked(ctx, provider)
}

func (c *Config) refreshProviderKeysLocked(ctx context.Context, provider schemas.ModelProvider) error {
	if c.ConfigStore == nil {
		return configstore.ErrProviderKeyCommitUncertain
	}
	store, ok := c.ConfigStore.(configstore.ProviderKeyTransactionStore)
	if !ok {
		return errors.New("config store does not support provider key readback")
	}
	ctx, cancel := context.WithTimeout(ctx, providerKeyReconcileTimeout)
	defer cancel()
	keys, err := store.GetResolvedProviderKeys(ctx, provider)
	if err != nil {
		return err
	}
	c.Mu.Lock()
	defer c.Mu.Unlock()
	current, exists := c.Providers[provider]
	if !exists {
		delete(c.providerKeysUncertain, provider)
		return ErrNotFound
	}
	before := current.Keys
	current.Keys = keys
	c.Providers[provider] = current
	c.publishProviderKeyCatalog(provider, before, current)
	delete(c.providerKeysUncertain, provider)
	return nil
}
