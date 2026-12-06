package handlers

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/google/uuid"
	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/valyala/fasthttp"
)

const maxProviderKeyBatchSize = 1000

type providerKeySelection struct {
	KeyIDs []string `json:"key_ids"`
}

type providerKeyModelListEdit struct {
	Operation string   `json:"operation"`
	Values    []string `json:"values"`
}

type providerKeyBatchPatch struct {
	Enabled           *bool                     `json:"enabled,omitempty"`
	Weight            *float64                  `json:"weight,omitempty"`
	UseForBatchAPI    *bool                     `json:"use_for_batch_api,omitempty"`
	ServiceTier       json.RawMessage           `json:"service_tier,omitempty"`
	Models            *providerKeyModelListEdit `json:"models,omitempty"`
	BlacklistedModels *providerKeyModelListEdit `json:"blacklisted_models,omitempty"`
}

func decodeProviderKeyBatch(body []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected data after request")
	}
	return nil
}

// selectedProviderKeys resolves explicit IDs against one provider snapshot.
// Never silently narrow a destructive request to the IDs that still exist.
func selectedProviderKeys(config *configstore.ProviderConfig, ids []string) ([]schemas.Key, error) {
	if len(ids) == 0 || len(ids) > maxProviderKeyBatchSize {
		return nil, errors.New("select between 1 and 1000 keys")
	}
	byID := make(map[string]schemas.Key, len(config.Keys))
	for _, key := range config.Keys {
		byID[key.ID] = key
	}
	selected := make([]schemas.Key, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			return nil, errors.New("duplicate key ID in selection")
		}
		seen[id] = struct{}{}
		key, ok := byID[id]
		if !ok {
			return nil, lib.ErrNotFound
		}
		selected = append(selected, key)
	}
	return selected, nil
}

func (h *ProviderHandler) providerKeyBatchConfig(ctx *fasthttp.RequestCtx, write bool) (schemas.ModelProvider, *configstore.ProviderConfig, bool) {
	provider, err := getProviderFromCtx(ctx)
	if err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid provider")
		return "", nil, false
	}
	config, err := h.inMemoryStore.GetProviderConfigRaw(provider)
	if err != nil {
		sendProviderKeyBatchError(ctx, err)
		return "", nil, false
	}
	if write && config.CustomProviderConfig != nil && config.CustomProviderConfig.IsKeyLess {
		SendError(ctx, fasthttp.StatusBadRequest, "Cannot add or update keys on a keyless provider")
		return "", nil, false
	}
	return provider, config, true
}

func providerKeyBase(provider schemas.ModelProvider, config *configstore.ProviderConfig) schemas.ModelProvider {
	if config.CustomProviderConfig != nil && config.CustomProviderConfig.BaseProviderType != "" {
		return config.CustomProviderConfig.BaseProviderType
	}
	return provider
}

func sendProviderKeyBatchError(ctx *fasthttp.RequestCtx, err error) {
	switch {
	case errors.Is(err, lib.ErrNotFound):
		SendError(ctx, fasthttp.StatusNotFound, "Provider or selected key not found")
	case errors.Is(err, lib.ErrProviderKeyChanged):
		SendError(ctx, fasthttp.StatusConflict, "Provider keys changed; refresh and try again")
	case errors.Is(err, lib.ErrDuplicateProviderKey):
		SendError(ctx, fasthttp.StatusConflict, "A duplicate key configuration exists; no keys imported")
	case errors.Is(err, lib.ErrAlreadyExists):
		SendError(ctx, fasthttp.StatusConflict, "A key ID or name already exists")
	case errors.Is(err, configstore.ErrProviderKeyVaultReference):
		SendError(ctx, fasthttp.StatusBadRequest, "Use an external vault reference or enter a new key value")
	case errors.Is(err, configstore.ErrProviderKeyCommitUncertain):
		SendError(ctx, fasthttp.StatusInternalServerError, "Could not confirm the provider key transaction")
	default:
		// Store errors may contain credential material. Keep it out of batch
		// responses and logs; the client re-reads the authoritative key list.
		SendError(ctx, fasthttp.StatusInternalServerError, "Failed to write provider keys; refresh before retrying")
	}
}

func (h *ProviderHandler) finishProviderKeyBatch(ctx *fasthttp.RequestCtx, provider schemas.ModelProvider, changes []lib.ProviderKeyChange) {
	mutation, err := h.inMemoryStore.ApplyProviderKeyChanges(ctx, provider, changes)
	if err != nil {
		sendProviderKeyBatchError(ctx, err)
		return
	}
	h.finishProviderKeyMutation(ctx, provider, mutation.Changes)
	snapshot := configstore.ProviderConfig{Keys: mutation.Keys}
	keys := snapshot.Redacted().Keys
	SendJSON(ctx, ListProviderKeysResponse{Keys: keys, Total: len(keys)})
}

func redactProviderKey(key *schemas.Key) *schemas.Key {
	if key == nil {
		return nil
	}
	snapshot := configstore.ProviderConfig{Keys: []schemas.Key{*key}}
	return &snapshot.Redacted().Keys[0]
}

func (h *ProviderHandler) finishProviderKeyMutation(ctx *fasthttp.RequestCtx, provider schemas.ModelProvider, changes []lib.ProviderKeyChange) {
	if len(changes) == 0 {
		return
	}
	for _, change := range changes {
		before, after := redactProviderKey(change.Before), redactProviderKey(change.After)
		switch {
		case before == nil && after != nil:
			lib.RecordAuditChange(ctx, "provider_key.created", "provider_key", after.ID, after.Name, nil, after)
		case before != nil && after == nil:
			lib.RecordAuditChange(ctx, "provider_key.deleted", "provider_key", before.ID, before.Name, before, nil)
		case before != nil && after != nil:
			lib.RecordAuditChange(ctx, "provider_key.updated", "provider_key", after.ID, after.Name, before, after)
		}
	}
	if err := h.modelsManager.OnKeysChanged(ctx, provider, changes); err != nil {
		logger.Warn("Model refresh failed for provider %s after key changes", provider)
	}
	h.rearmComplexitySemanticClassifier(provider)
}

func (h *ProviderHandler) createProviderKeyBatch(ctx *fasthttp.RequestCtx) {
	var request struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if decodeProviderKeyBatch(ctx.PostBody(), &request) != nil || len(request.Keys) == 0 || len(request.Keys) > maxProviderKeyBatchSize {
		SendError(ctx, fasthttp.StatusBadRequest, "Provide between 1 and 1000 keys")
		return
	}
	provider, config, ok := h.providerKeyBatchConfig(ctx, true)
	if !ok {
		return
	}
	base := providerKeyBase(provider, config)
	changes := make([]lib.ProviderKeyChange, 0, len(request.Keys))
	for i, raw := range request.Keys {
		var key schemas.Key
		if decodeProviderKeyBatch(raw, &key) != nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) ||
			rejectUnknownOAuthKeyConfigFields(raw) != nil || rejectUnknownAnthropicKeyConfigFields(raw) != nil {
			SendError(ctx, fasthttp.StatusBadRequest, fmt.Sprintf("Invalid key configuration at row %d", i+1))
			return
		}
		key, err := h.mergeUpdatedKey(schemas.Key{}, key)
		if err != nil {
			SendError(ctx, fasthttp.StatusBadRequest, fmt.Sprintf("Invalid secret reference at row %d", i+1))
			return
		}
		if !validateProviderKeyWrite(ctx, base, nil, key) {
			SendError(ctx, ctx.Response.StatusCode(), fmt.Sprintf("Key at row %d failed provider validation", i+1))
			return
		}
		if key.ID == "" {
			key.ID = uuid.NewString()
		}
		if key.Enabled == nil {
			key.Enabled = bifrost.Ptr(true)
		}
		changes = append(changes, lib.ProviderKeyChange{After: &key, RejectDuplicate: true})
	}
	h.finishProviderKeyBatch(ctx, provider, changes)
}

// editProviderKeyModels changes list entries, not their resolved membership.
// A wildcard is not an enumerated list: excluding a particular model from
// all models requires a blacklist or an explicit replacement.
func editProviderKeyModels(current []string, edit *providerKeyModelListEdit) ([]string, error) {
	if edit == nil {
		return current, nil
	}
	if edit.Values == nil {
		return nil, errors.New("model edit requires an explicit values array")
	}
	if err := (schemas.WhiteList(edit.Values)).Validate(); err != nil {
		return nil, errors.New("invalid model list")
	}
	if edit.Operation == "replace" {
		return slices.Clone(edit.Values), nil
	}
	isWildcard := len(current) == 1 && current[0] == "*"
	containsWildcard := len(edit.Values) == 1 && edit.Values[0] == "*"
	identities := make(map[string]struct{}, len(current)+len(edit.Values))
	switch edit.Operation {
	case "add":
		if isWildcard {
			return current, nil
		}
		if containsWildcard {
			return []string{"*"}, nil
		}
		result := slices.Clone(current)
		for _, value := range current {
			identities[schemas.ListEntryIdentity(value)] = struct{}{}
		}
		for _, value := range edit.Values {
			identity := schemas.ListEntryIdentity(value)
			if _, exists := identities[identity]; !exists {
				result = append(result, value)
				identities[identity] = struct{}{}
			}
		}
		return result, nil
	case "remove":
		if isWildcard && !containsWildcard && len(edit.Values) > 0 {
			return nil, errors.New("cannot remove individual entries from a wildcard; replace the list instead")
		}
		for _, value := range edit.Values {
			identities[schemas.ListEntryIdentity(value)] = struct{}{}
		}
		result := make([]string, 0, len(current))
		for _, value := range current {
			if _, exists := identities[schemas.ListEntryIdentity(value)]; !exists {
				result = append(result, value)
			}
		}
		return result, nil
	default:
		return nil, errors.New("unknown model list operation")
	}
}

func (p providerKeyBatchPatch) apply(key schemas.Key) (schemas.Key, error) {
	if p.Enabled != nil {
		key.Enabled = p.Enabled
	}
	if p.Weight != nil {
		key.Weight = *p.Weight
	}
	if p.UseForBatchAPI != nil {
		key.UseForBatchAPI = p.UseForBatchAPI
	}
	if p.ServiceTier != nil {
		var tier *schemas.BifrostServiceTier
		if err := json.Unmarshal(p.ServiceTier, &tier); err != nil {
			return schemas.Key{}, errors.New("invalid service tier")
		}
		key.ServiceTier = tier
	}
	models, err := editProviderKeyModels(key.Models, p.Models)
	if err != nil {
		return schemas.Key{}, err
	}
	key.Models = models
	blocked, err := editProviderKeyModels(key.BlacklistedModels, p.BlacklistedModels)
	if err != nil {
		return schemas.Key{}, err
	}
	key.BlacklistedModels = blocked
	return key, nil
}

func (h *ProviderHandler) updateProviderKeyBatch(ctx *fasthttp.RequestCtx) {
	var request struct {
		providerKeySelection
		Patch *providerKeyBatchPatch `json:"patch"`
	}
	if decodeProviderKeyBatch(ctx.PostBody(), &request) != nil || request.Patch == nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid key selection or patch")
		return
	}
	provider, config, ok := h.providerKeyBatchConfig(ctx, true)
	if !ok {
		return
	}
	selected, err := selectedProviderKeys(config, request.KeyIDs)
	if err != nil {
		if errors.Is(err, lib.ErrNotFound) {
			sendProviderKeyBatchError(ctx, err)
		} else {
			SendError(ctx, fasthttp.StatusBadRequest, err.Error())
		}
		return
	}
	changes := make([]lib.ProviderKeyChange, 0, len(selected))
	for i, before := range selected {
		after, err := request.Patch.apply(before)
		if err != nil {
			SendError(ctx, fasthttp.StatusBadRequest, fmt.Sprintf("Selected key %d: %s", i+1, err))
			return
		}
		// A patch cannot alter endpoints or credentials. Validate only the fields
		// being changed so an invalid credential can still be disabled.
		if request.Patch.Weight != nil && validateWeight(after.Weight) != nil ||
			request.Patch.Models != nil && after.Models.Validate() != nil ||
			request.Patch.BlacklistedModels != nil && after.BlacklistedModels.Validate() != nil ||
			request.Patch.ServiceTier != nil && schemas.ValidateKeyServiceTier(providerKeyBase(provider, config), after.ServiceTier) != nil {
			SendError(ctx, fasthttp.StatusBadRequest, fmt.Sprintf("Selected key %d failed provider validation", i+1))
			return
		}
		changes = append(changes, lib.ProviderKeyChange{Before: &before, After: &after, CheckOnly: providerKeyEqual(before, after)})
	}
	h.finishProviderKeyBatch(ctx, provider, changes)
}

// Only the management fields in a batch patch can differ.
func providerKeyEqual(a, b schemas.Key) bool {
	return a.Weight == b.Weight && (a.Enabled == nil || *a.Enabled) == (b.Enabled == nil || *b.Enabled) &&
		(a.UseForBatchAPI != nil && *a.UseForBatchAPI) == (b.UseForBatchAPI != nil && *b.UseForBatchAPI) &&
		slices.Equal(a.Models, b.Models) && slices.Equal(a.BlacklistedModels, b.BlacklistedModels) &&
		(a.ServiceTier == nil && b.ServiceTier == nil || a.ServiceTier != nil && b.ServiceTier != nil && *a.ServiceTier == *b.ServiceTier)
}

func (h *ProviderHandler) deleteProviderKeyBatch(ctx *fasthttp.RequestCtx) {
	var request providerKeySelection
	if decodeProviderKeyBatch(ctx.PostBody(), &request) != nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid key selection")
		return
	}
	provider, config, ok := h.providerKeyBatchConfig(ctx, false)
	if !ok {
		return
	}
	selected, err := selectedProviderKeys(config, request.KeyIDs)
	if err != nil {
		if errors.Is(err, lib.ErrNotFound) {
			sendProviderKeyBatchError(ctx, err)
		} else {
			SendError(ctx, fasthttp.StatusBadRequest, err.Error())
		}
		return
	}
	changes := make([]lib.ProviderKeyChange, 0, len(selected))
	for _, key := range selected {
		changes = append(changes, lib.ProviderKeyChange{Before: &key})
	}
	h.finishProviderKeyBatch(ctx, provider, changes)
}
