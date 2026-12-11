package server

import "github.com/maximhq/bifrost/core/schemas"

// Bulk writes queue only key identities, coalescing repeated edits. One worker
// serves bounded batches against current configuration and exits when drained.
func (s *BifrostHTTPServer) queueKeyDiscovery(provider schemas.ModelProvider, keys []schemas.Key) {
	s.keyDiscoveryMu.Lock()
	defer s.keyDiscoveryMu.Unlock()
	if s.keyDiscoveryPending == nil {
		s.keyDiscoveryPending = make(map[schemas.ModelProvider]map[string]struct{})
	}
	if s.keyDiscoveryPending[provider] == nil {
		s.keyDiscoveryPending[provider] = make(map[string]struct{})
	}
	for _, key := range keys {
		s.keyDiscoveryPending[provider][key.ID] = struct{}{}
	}
	if !s.keyDiscoveryRunning {
		s.keyDiscoveryRunning = true
		go s.discoverQueuedKeys()
	}
}

func (s *BifrostHTTPServer) discoverQueuedKeys() {
	ctx := s.backgroundCtx()
	for {
		s.keyDiscoveryMu.Lock()
		if len(s.keyDiscoveryPending) == 0 || ctx.Err() != nil {
			s.keyDiscoveryPending = nil
			s.keyDiscoveryRunning = false
			s.keyDiscoveryMu.Unlock()
			return
		}
		var provider schemas.ModelProvider
		selected := make(map[string]struct{}, liveRefreshKeyConcurrency)
		for p, pending := range s.keyDiscoveryPending {
			provider = p
			for keyID := range pending {
				selected[keyID] = struct{}{}
				delete(pending, keyID)
				if len(selected) == liveRefreshKeyConcurrency {
					break
				}
			}
			if len(pending) == 0 {
				delete(s.keyDiscoveryPending, p)
			}
			break
		}
		s.keyDiscoveryMu.Unlock()
		keys, err := s.Config.GetProviderKeysRaw(provider)
		if err != nil {
			continue
		}
		current := make([]schemas.Key, 0, len(selected))
		for _, key := range keys {
			if _, ok := selected[key.ID]; ok && keyEnabled(key) {
				current = append(current, key)
			}
		}
		if len(current) > 0 {
			s.RefreshLiveModelsForProvider(ctx, provider, current)
		}
	}
}
