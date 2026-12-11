package adaptive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

// ConfigHash follows config-file references, whereas this fingerprint covers
// the actual resolved native key snapshot. It is computed once per revision.
func normalizeKey(key schemas.Key) schemas.Key {
	key.Status = ""
	key.ConfigHash = ""
	key.Name = ""
	key.Description = ""
	key.Weight = 0
	// Native SQL materializes omitted defaults. Their explicit form is the same
	// configuration, so reopening config.db must not retire an unresolved hold.
	key.Enabled = withoutDefaultBool(key.Enabled, true)
	key.UseForBatchAPI = withoutDefaultBool(key.UseForBatchAPI, false)
	key.UseAnthropicEndpoints = withoutDefaultBool(key.UseAnthropicEndpoints, false)
	key.UseOpenAIEndpoints = withoutDefaultBool(key.UseOpenAIEndpoints, false)
	return key
}
func withoutDefaultBool(value *bool, defaultValue bool) *bool {
	if value != nil && *value == defaultValue {
		return nil
	}
	return value
}
func keyHash(key schemas.Key) string {
	data, err := json.Marshal(normalizeKey(key))
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func credentialRevision(key schemas.Key, providerRevision string) string {
	if providerRevision == "" {
		return keyHash(key)
	}
	digest := sha256.Sum256([]byte(providerRevision + ":" + keyHash(key)))
	return hex.EncodeToString(digest[:])
}

func keylessRevision(providerRevision string) string {
	if providerRevision == "" {
		return "keyless"
	}
	return "keyless:" + providerRevision
}

// ProviderConfigured runs only when core publishes newly constructed provider
// workers. The identity covers resolved connection/request behavior; UI logging
// and concurrency settings do not change which credential a refusal describes.
func (c *Controller) ProviderConfigured(provider schemas.ModelProvider, config *schemas.ProviderConfig) string {
	identity := *config
	identity.Logger = nil
	identity.ConcurrencyAndBufferSize = schemas.ConcurrencyAndBufferSize{}
	identity.SendBackRawRequest = false
	identity.SendBackRawResponse = false
	identity.StoreRawRequestResponse = false
	identity.IgnoreProviderCost = false
	data, _ := json.Marshal(identity)
	digest := sha256.Sum256(data)
	revision := hex.EncodeToString(digest[:])
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.providerRevisions[provider]
	c.providerRevisions[provider] = revision
	if previous != "" && previous != revision {
		c.markResetLocked(routeID{Provider: provider})
		for id, k := range c.keyStates {
			if id.Provider == provider {
				k.epoch++
			}
		}
	}
	return revision
}

// Freeze nested values once when adopting a revision. Merely keeping native
// pointers would let an in-place secret/alias edit change the comparison's past.
func cloneKey(key schemas.Key) *schemas.Key {
	copy := cloneKeyValue(reflect.ValueOf(key)).Interface().(schemas.Key)
	return &copy
}
func cloneKeyValue(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		copy := reflect.New(v.Type()).Elem()
		copy.Set(cloneKeyValue(v.Elem()))
		return copy
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		copy := reflect.New(v.Type().Elem())
		copy.Elem().Set(cloneKeyValue(v.Elem()))
		return copy
	case reflect.Struct:
		copy := reflect.New(v.Type()).Elem()
		copy.Set(v)
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				copy.Field(i).Set(cloneKeyValue(v.Field(i)))
			}
		}
		return copy
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		copy := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := 0; i < v.Len(); i++ {
			copy.Index(i).Set(cloneKeyValue(v.Index(i)))
		}
		return copy
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		copy := reflect.MakeMapWithSize(v.Type(), v.Len())
		it := v.MapRange()
		for it.Next() {
			copy.SetMapIndex(it.Key(), cloneKeyValue(it.Value()))
		}
		return copy
	default:
		return v
	}
}

// syncKey only adopts a revision that still belongs to the live catalog. A
// delayed attempt carrying a previous configuration cannot rotate it backwards.
func (c *Controller) syncKey(provider schemas.ModelProvider, key schemas.Key) bool {
	return c.syncKeyState(provider, key) != nil
}

// Return the accepted state itself so admission can reject replacement between
// synchronization and acquiring the attempt's telemetry/probe generations.
func (c *Controller) syncKeyState(provider schemas.ModelProvider, key schemas.Key) *keyState {
	if key.ID == "" {
		return nil
	}
	key = normalizeKey(key)
	id := routeID{Provider: provider, KeyID: key.ID}
	c.mu.Lock()
	current := c.keyStates[id]
	providerRevision := c.providerRevisions[provider]
	same := current != nil && current.snapshot != nil && current.providerRevision == providerRevision && reflect.DeepEqual(current.snapshot, &key)
	c.mu.Unlock()
	if same {
		return current
	}
	revision := credentialRevision(key, providerRevision)
	if revision == "" {
		return nil
	}
	frozen := cloneKey(key)
	var accepted *keyState
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := c.transition(ctx, func() transition {
		if c.providerRevisions[provider] != providerRevision {
			return transition{}
		}
		// Validate after serial admission: a queued old revision cannot replace a
		// newer edit which committed while this caller was waiting.
		if c.keys != nil {
			keys, err := c.keys(context.Background(), provider)
			if err != nil {
				return transition{}
			}
			found := false
			for _, live := range keys {
				normalized := normalizeKey(live)
				if reflect.DeepEqual(&normalized, &key) {
					found = true
					break
				}
			}
			if !found {
				return transition{}
			}
		}
		if k := c.keyStates[id]; k != nil && k.revision == revision {
			return transition{publish: func() {
				k.snapshot = frozen
				k.providerRevision = providerRevision
				accepted = k
				delete(c.pendingResets, id)
			}}
		}
		resetGeneration := c.pendingResets[id]
		t := c.retireKeyLocked(provider, key.ID, "The configured credential changed; previous observations no longer apply.")
		t.advance = c.keyStates[id] != nil
		t.publish = func() {
			c.forgetReleasedLocked(provider, key.ID, "")
			accepted = &keyState{revision: revision, snapshot: frozen, providerRevision: providerRevision}
			c.keyStates[id] = accepted
			if c.pendingResets[id] == resetGeneration {
				delete(c.pendingResets, id) // This transition already retired the old credential.
			}
			for rid := range c.routes {
				if rid.Provider == provider && rid.KeyID == key.ID {
					delete(c.routes, rid)
					delete(c.pendingDiagnostics, rid)
				}
			}
		}
		return t
	})
	if err != nil {
		return nil
	}
	return accepted
}

func (c *Controller) retireKeyLocked(provider schemas.ModelProvider, keyID, message string) transition {
	t := transition{}
	now := c.now()
	for id, h := range c.conditions {
		if id.Provider == provider && (keyID == "" || id.KeyID == keyID) {
			t.remove = append(t.remove, h)
		}
	}
	for _, source := range c.incidents {
		if source.Provider != string(provider) || (keyID != "" && source.KeyID != keyID) {
			continue
		}
		i := *source
		i.Status = "no_longer_observed"
		i.UpdatedAt = now
		i.ClosedAt = &now
		i.Summary = message
		i.Action = ""
		t.incidents = append(t.incidents, &i)
		t.events = append(t.events, incidentEvent(&i, "configuration_changed", "", message, now))
	}
	return t
}

func (c *Controller) ResetProvider(provider schemas.ModelProvider) error {
	return c.reset(provider, "")
}
func (c *Controller) ResetKey(provider schemas.ModelProvider, keyID string) error {
	return c.reset(provider, keyID)
}

// QueueKeyResets shares the existing maintenance worker and one persistence
// budget. Native management writes never wait on one SQL timeout per key.
func (c *Controller) QueueKeyResets(provider schemas.ModelProvider, keyIDs []string) {
	if len(keyIDs) == 0 {
		return
	}
	c.mu.Lock()
	// A request may adopt the committed credential before this callback runs.
	// Such observations belong to the new configuration and must survive.
	live := make(map[string]string, len(keyIDs))
	for _, keyID := range keyIDs {
		live[keyID] = ""
	}
	if c.keys != nil {
		if keys, err := c.keys(context.Background(), provider); err == nil {
			for _, key := range keys {
				if _, selected := live[key.ID]; selected {
					live[key.ID] = credentialRevision(key, c.providerRevisions[provider])
				}
			}
		}
	}
	for _, keyID := range keyIDs {
		id := routeID{Provider: provider, KeyID: keyID}
		if current := c.keyStates[id]; current != nil && current.revision == live[keyID] && current.revision != "" {
			delete(c.pendingResets, id)
			continue
		}
		c.markResetLocked(id)
	}
	c.mu.Unlock()
	select {
	case c.resetWake <- struct{}{}:
	default:
	}
}

func (c *Controller) reset(provider schemas.ModelProvider, keyID string) error {
	id := routeID{Provider: provider, KeyID: keyID}
	c.mu.Lock()
	generation := c.markResetLocked(id)
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return c.retryReset(ctx, id, generation)
}

func (c *Controller) markResetLocked(id routeID) uint64 {
	for scope := range c.providerChecks {
		if scope.Provider == id.Provider {
			delete(c.providerChecks, scope)
		}
	}
	c.resetSequence++
	c.pendingResets[id] = c.resetSequence
	c.persistence.Healthy = false
	c.persistence.LastError = "Native configuration changed; adaptive reconciliation is pending."
	return c.resetSequence
}

func (c *Controller) retryReset(ctx context.Context, scope routeID, generation uint64) error {
	return c.retryResets(ctx, map[routeID]uint64{scope: generation})
}

func (c *Controller) retryResets(ctx context.Context, pending map[routeID]uint64) error {
	if len(pending) == 0 {
		return nil
	}
	return c.transition(ctx, func() transition {
		t := transition{}
		active := make(map[routeID]uint64, len(pending))
		for scope, generation := range pending {
			if c.pendingResets[scope] != generation {
				continue
			}
			// A provider reset already covers each narrower key reset.
			if scope.KeyID != "" {
				if full, ok := pending[routeID{Provider: scope.Provider}]; ok && c.pendingResets[routeID{Provider: scope.Provider}] == full {
					active[scope] = generation
					continue
				}
			}
			active[scope] = generation
			part := c.retireKeyLocked(scope.Provider, scope.KeyID, "The key or provider was edited or removed; its previous observations no longer apply.")
			t.remove = append(t.remove, part.remove...)
			t.incidents = append(t.incidents, part.incidents...)
			t.events = append(t.events, part.events...)
		}
		t.advance = len(active) > 0
		t.publish = func() {
			for scope, generation := range active {
				if c.pendingResets[scope] != generation {
					continue // A current credential was adopted while SQL was in flight.
				}
				provider, keyID := scope.Provider, scope.KeyID
				c.forgetReleasedLocked(provider, keyID, "")
				delete(c.pendingResets, scope)
				for id := range c.routes {
					if id.Provider == provider && (keyID == "" || id.KeyID == keyID) {
						delete(c.routes, id)
						delete(c.pendingDiagnostics, id)
					}
				}
				for id := range c.keyStates {
					if id.Provider == provider && (keyID == "" || id.KeyID == keyID) {
						delete(c.keyStates, id)
					}
				}
				if keyID == "" && c.providerExists != nil && !c.providerExists(provider) {
					delete(c.providerRevisions, provider)
				}
			}
		}
		return t
	})
}

var ErrHoldChanged = errors.New("held condition changed")

func (c *Controller) Release(ctx context.Context, provider schemas.ModelProvider, keyID, model string) error {
	return c.release(ctx, provider, keyID, model, "")
}

// ReleaseCondition releases only the condition shown to the operator. Its
// identity is checked again under the lifecycle writer before committing.
func (c *Controller) ReleaseCondition(ctx context.Context, conditionID string) error {
	if conditionID == "" {
		return ErrHoldChanged
	}
	return c.release(ctx, "", "", "", conditionID)
}

func (c *Controller) release(ctx context.Context, provider schemas.ModelProvider, keyID, model, conditionID string) error {
	var matched bool
	err := c.transition(ctx, func() transition {
		t := transition{}
		now := c.now()
		for id, h := range c.conditions {
			if conditionID != "" {
				if h.ID != conditionID {
					continue
				}
			} else if provider != "" && (id.Provider != provider || id.KeyID != keyID || model != "" && id.Model != model) {
				continue
			}
			t.remove = append(t.remove, h)
			if i := c.incidentLocked(id); i != nil {
				setIncidentState(i, "recovering", now, "")
				t.incidents = append(t.incidents, i)
				t.events = append(t.events, incidentEvent(i, "manual_release", "", "An operator released the hold; real requests must establish recovery.", now))
			}
			if conditionID != "" {
				break
			}
		}
		matched = len(t.remove) != 0
		t.publish = func() {
			if conditionID == "" {
				c.forgetReleasedLocked(provider, keyID, model)
			}
			for _, h := range t.remove {
				delete(c.releasedHolds, h.routeID)
				for id, r := range c.routes {
					if id.Provider == h.Provider && id.KeyID == h.KeyID && (h.Model == "" || id.Model == h.Model) {
						if conditionID != "" && c.holdLocked(id, now) != nil {
							continue
						}
						r.Recovering = true
						r.Recoveries = 0
						r.Consecutive = 0
						r.FailedUntil = time.Time{}
					}
				}
			}
		}
		return t
	})
	if err == nil && conditionID != "" && !matched {
		return ErrHoldChanged
	}
	return err
}
