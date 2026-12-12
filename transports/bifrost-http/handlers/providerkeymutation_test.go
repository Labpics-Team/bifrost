package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/modelcatalog"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
	"gorm.io/gorm"
)

type modelDiscoveryCallback struct {
	mockModelsManager
	afterCommit func()
}

type pausedProviderKeyStore struct {
	configstore.ConfigStore
	configstore.ProviderKeyTransactionStore
	entered, release chan struct{}
}

func (s *pausedProviderKeyStore) ExecuteTransaction(ctx context.Context, fn func(*gorm.DB) error) error {
	close(s.entered)
	<-s.release
	return s.ConfigStore.ExecuteTransaction(ctx, fn)
}

type lostProviderKeyAcknowledgmentStore struct {
	configstore.ConfigStore
	configstore.ProviderKeyTransactionStore
	readFailures int
}

func (s *lostProviderKeyAcknowledgmentStore) ExecuteTransaction(ctx context.Context, fn func(*gorm.DB) error) error {
	if err := s.ConfigStore.ExecuteTransaction(ctx, fn); err != nil {
		return err
	}
	return configstore.ErrProviderKeyCommitUncertain
}

func (s *lostProviderKeyAcknowledgmentStore) GetResolvedProviderKeys(ctx context.Context, provider schemas.ModelProvider) ([]schemas.Key, error) {
	if s.readFailures > 0 {
		s.readFailures--
		return nil, errors.New("temporary read failure")
	}
	return s.ProviderKeyTransactionStore.GetResolvedProviderKeys(ctx, provider)
}

func (m *modelDiscoveryCallback) OnKeysChanged(_ context.Context, _ schemas.ModelProvider, _ []lib.ProviderKeyChange) error {
	m.afterCommit()
	return nil
}

func TestProviderKeyBatchModelEditUsesListEntryIdentity(t *testing.T) {
	upper, lower := "regex:(?-i:A)", "regex:(?-i:a)"
	list, err := editProviderKeyModels([]string{upper, "literal-model"}, &providerKeyModelListEdit{Operation: "add", Values: []string{lower, "Literal-Model"}})
	require.NoError(t, err)
	require.Equal(t, []string{upper, "literal-model", lower}, list)
	require.NoError(t, schemas.WhiteList(list).Validate())
	list, err = editProviderKeyModels(list, &providerKeyModelListEdit{Operation: "remove", Values: []string{lower, "LITERAL-MODEL"}})
	require.NoError(t, err)
	require.Equal(t, []string{upper}, list)
}

func TestProviderKeyMutationPublishesOnlyCommittedState(t *testing.T) {
	SetLogger(&mockLogger{})
	lib.SetLogger(&mockLogger{})
	ctx := context.Background()
	provider := schemas.OpenAI
	db, err := configstore.NewConfigStore(ctx, &configstore.Config{
		Enabled: true, Type: configstore.ConfigStoreTypeSQLite,
		Config: &configstore.SQLiteConfig{Path: filepath.Join(t.TempDir(), "config.db")},
	}, bifrost.NewNoOpLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(ctx) })
	const synthetic = "synthetic-credential-for-native-key-mutation-test"
	require.NoError(t, db.AddProvider(ctx, provider, configstore.ProviderConfig{Keys: []schemas.Key{
		{ID: "key-1", Name: "first", Value: *schemas.NewSecretVar(synthetic), Models: schemas.WhiteList{"model-1"}, Weight: 1},
		{ID: "key-2", Name: "second", Value: *schemas.NewSecretVar("synthetic-second-credential"), Models: schemas.WhiteList{"model-2"}, Weight: 1},
	}}))
	providers, err := db.GetProvidersConfig(ctx)
	require.NoError(t, err)
	catalog := modelcatalog.NewTestCatalog(nil)
	catalog.SetKeyConfigForProvider(provider, providers[provider].Keys)
	catalog.UpsertLive(provider, "key-1", false, []string{"model-1"})
	store := &lib.Config{ConfigStore: db, ModelCatalog: catalog, Providers: providers}
	client, err := bifrost.Init(ctx, schemas.BifrostConfig{Account: lib.NewBaseAccount(store), Logger: bifrost.NewNoOpLogger()})
	require.NoError(t, err)
	t.Cleanup(client.Shutdown)
	store.SetBifrostClient(client)
	h := &ProviderHandler{inMemoryStore: store, dbStore: db, modelsManager: &mockModelsManager{}}
	call := func(body string, want int) *fasthttp.RequestCtx {
		t.Helper()
		r := datasheetRequest("PUT", "/api/providers/openai/keys", body)
		r.SetUserValue("provider", string(provider))
		h.updateProviderKeyBatch(r)
		require.Equal(t, want, r.Response.StatusCode(), "%s", r.Response.Body())
		return r
	}
	assertUnchanged := func(active schemas.Provider, generation uint64) {
		t.Helper()
		persisted, err := db.GetProviderKey(ctx, provider, "key-1")
		require.NoError(t, err)
		require.Equal(t, float64(1), persisted.Weight)
		require.Equal(t, synthetic, persisted.Value.GetValue())
		require.Same(t, active, client.GetProviderByKey(provider))
		require.Equal(t, generation, catalog.LiveGeneration(provider, "key-1"))
		require.Contains(t, catalog.GetModelsForProvider(provider), "model-1")
	}
	const patch = `{"key_ids":["key-1"],"patch":{"weight":0.4,"models":{"operation":"replace","values":[]}}}`
	generation := catalog.LiveGeneration(provider, "key-1")
	active := client.GetProviderByKey(provider)
	require.Error(t, store.SetGlobalProxyConfig(&tables.GlobalProxyConfig{Enabled: true, EnableForInference: true, URL: "http://["}))
	failed := call(patch, fasthttp.StatusInternalServerError)
	require.Nil(t, failed.UserValue(configstore.AuditChangesUserValueKey))
	assertUnchanged(active, generation)
	require.NoError(t, store.SetGlobalProxyConfig(nil))
	active = client.GetProviderByKey(provider)

	// The write statements succeed. SQLite rejects the actual commit.
	for _, stmt := range []string{
		`CREATE TABLE key_commit_parent (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE key_commit_child (id INTEGER REFERENCES key_commit_parent(id) DEFERRABLE INITIALLY DEFERRED)`,
		`CREATE TRIGGER key_commit_failure AFTER UPDATE ON config_keys BEGIN INSERT INTO key_commit_child VALUES (1); END`,
	} {
		require.NoError(t, db.DB().Exec(stmt).Error)
	}
	failed = call(patch, fasthttp.StatusInternalServerError)
	require.Nil(t, failed.UserValue(configstore.AuditChangesUserValueKey))
	assertUnchanged(active, generation)
	require.NoError(t, db.DB().Exec("DROP TRIGGER key_commit_failure").Error)

	stale, err := store.GetProviderConfigRaw(provider)
	require.NoError(t, err)
	external, err := db.GetProviderKey(ctx, provider, "key-2")
	require.NoError(t, err)
	external.Weight = 0.2
	require.NoError(t, db.UpdateProviderKey(ctx, provider, external.ID, *external))
	// key-2 would be a no-op against the selection created from memory.
	call(`{"key_ids":["key-1","key-2"],"patch":{"models":{"operation":"remove","values":["model-1"]}}}`, fasthttp.StatusConflict)
	call(`{"key_ids":["key-2"],"patch":{}}`, fasthttp.StatusOK)
	assertUnchanged(active, generation)
	call(`{"key_ids":["key-1"],"patch":null}`, fasthttp.StatusBadRequest)

	require.NoError(t, db.UpdateStatus(ctx, provider, "key-1", string(schemas.KeyStatusSuccess), "last SQL status"))
	h.modelsManager = &modelDiscoveryCallback{afterCommit: func() {
		// A newer successful write during discovery must not rewrite the first
		// request's response or before/after audit snapshots.
		key, err := store.GetProviderKeyRaw(provider, "key-1")
		require.NoError(t, err)
		next := *key
		next.Weight = 0.8
		_, err = store.ApplyProviderKeyChanges(ctx, provider, []lib.ProviderKeyChange{{Before: key, After: &next}})
		require.NoError(t, err)
	}}
	response := call(patch, fasthttp.StatusOK)
	require.NotContains(t, string(response.Response.Body()), synthetic)
	var payload ListProviderKeysResponse
	require.NoError(t, json.Unmarshal(response.Response.Body(), &payload))
	require.Equal(t, float64(0.4), payload.Keys[0].Weight)
	require.Equal(t, float64(0.2), payload.Keys[1].Weight)
	currentOtherKey, err := store.GetProviderKeyRaw(provider, "key-2")
	require.NoError(t, err)
	require.Equal(t, float64(0.2), currentOtherKey.Weight)
	audits := response.UserValue(configstore.AuditChangesUserValueKey).([]configstore.AuditChange)
	require.Len(t, audits, 1)
	var before, after schemas.Key
	require.NoError(t, json.Unmarshal(audits[0].Before, &before))
	require.NoError(t, json.Unmarshal(audits[0].After, &after))
	require.Equal(t, float64(1), before.Weight)
	require.Equal(t, "last SQL status", before.Description)
	require.Equal(t, float64(0.4), after.Weight)
	require.NotContains(t, string(audits[0].After), synthetic)

	require.NoError(t, store.UpdateProviderConfig(ctx, provider, *stale))
	persisted, err := db.GetProviderKey(ctx, provider, "key-1")
	require.NoError(t, err)
	require.Equal(t, float64(0.8), persisted.Weight, "settings save must preserve newer keys")
	require.Empty(t, persisted.Models)
	require.NotContains(t, catalog.GetModelsForProvider(provider), "model-1")
	inferenceCtx := schemas.NewBifrostContext(ctx, time.Now().Add(time.Second))
	t.Cleanup(inferenceCtx.Cancel)
	_, err = client.SelectKeyForProviderRequestType(inferenceCtx, schemas.ChatCompletionRequest, provider, "model-1")
	require.Error(t, err, "empty allowlist must deny native key selection")

	// Simulate an acknowledgment lost after SQLite has committed. Readback
	// proves which key set made it to storage before runtime publication.
	h.modelsManager = &mockModelsManager{}
	lost := &lostProviderKeyAcknowledgmentStore{ConfigStore: db, ProviderKeyTransactionStore: db.(configstore.ProviderKeyTransactionStore), readFailures: 1}
	store.ConfigStore = lost
	call(`{"key_ids":["key-1"],"patch":{"weight":0.6}}`, fasthttp.StatusOK)
	current, err := store.GetProviderKeyRaw(provider, "key-1")
	require.NoError(t, err)
	require.Equal(t, float64(0.6), current.Weight)

	lost.readFailures = 8
	call(`{"key_ids":["key-1"],"patch":{"weight":0.65}}`, fasthttp.StatusInternalServerError)
	account := lib.NewBaseAccount(store)
	_, err = account.GetKeysForProvider(ctx, provider)
	require.Error(t, err, "uncertain credentials must not be served while readback fails")
	lost.readFailures = 0
	reconciled, err := account.GetKeysForProvider(ctx, provider)
	require.NoError(t, err)
	require.Equal(t, float64(0.65), reconciled[0].Weight)
	current, err = store.GetProviderKeyRaw(provider, "key-1")
	require.NoError(t, err)

	blocked := &pausedProviderKeyStore{db, db.(configstore.ProviderKeyTransactionStore), make(chan struct{}), make(chan struct{})}
	store.ConfigStore = blocked
	done := make(chan error, 1)
	go func() {
		next := *current
		next.Weight = 0.7
		_, err := store.ApplyProviderKeyChanges(ctx, provider, []lib.ProviderKeyChange{{Before: current, After: &next}})
		done <- err
	}()
	select {
	case <-blocked.entered:
	case <-time.After(3 * time.Second):
		close(blocked.release)
		t.Fatal("management transaction never started")
	}
	keyRead := make(chan error, 1)
	go func() {
		bfCtx := schemas.NewBifrostContext(ctx, time.Now().Add(3*time.Second))
		defer bfCtx.Cancel()
		_, err := client.SelectKeyForProviderRequestType(bfCtx, schemas.ChatCompletionRequest, provider, "model-2")
		keyRead <- err
	}()
	var readErr error
	var timedOut bool
	select {
	case readErr = <-keyRead:
	case <-time.After(3 * time.Second):
		timedOut = true
	}
	close(blocked.release)
	require.NoError(t, <-done)
	require.False(t, timedOut, "native key reads must not wait for SQL writes")
	require.NoError(t, readErr)
}

func TestProviderKeyImportReturnsOneValidationError(t *testing.T) {
	SetLogger(&mockLogger{})
	h := &ProviderHandler{inMemoryStore: &lib.Config{Providers: map[schemas.ModelProvider]configstore.ProviderConfig{schemas.OpenAI: {}}}}
	r := datasheetRequest("POST", "/api/providers/openai/keys", `{"keys":[{"models":["*"]}]}`)
	r.SetUserValue("provider", "openai")
	h.createProviderKeyBatch(r)
	require.Equal(t, fasthttp.StatusBadRequest, r.Response.StatusCode())
	var response map[string]any
	require.NoError(t, json.Unmarshal(r.Response.Body(), &response), "response must contain exactly one JSON value")
	require.Contains(t, string(r.Response.Body()), "Row 1")
	require.Contains(t, string(r.Response.Body()), "Key value must not be empty")
}
