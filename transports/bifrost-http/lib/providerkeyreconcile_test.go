package lib

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/stretchr/testify/require"
)

func TestAuthoritativeProviderPruneWithVault(t *testing.T) {
	ctx := context.Background()
	store, err := configstore.NewConfigStore(ctx, &configstore.Config{Enabled: true, Type: configstore.ConfigStoreTypeSQLite, Config: &configstore.SQLiteConfig{Path: filepath.Join(t.TempDir(), "config.db")}}, bifrost.NewNoOpLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(ctx) })
	oldStore, oldResolve, oldRemove := schemas.VaultStoreHook, schemas.VaultResolveHook, schemas.VaultRemoveHook
	t.Cleanup(func() {
		schemas.VaultStoreHook, schemas.VaultResolveHook, schemas.VaultRemoveHook = oldStore, oldResolve, oldRemove
	})
	secrets := map[string]string{}
	schemas.VaultStoreHook = func(_ context.Context, path string, value *string) error {
		secrets[path] = *value
		*value = "vault." + path
		return nil
	}
	schemas.VaultResolveHook = func(_ context.Context, value *string) error {
		v, ok := secrets[strings.TrimPrefix(*value, "vault.")]
		if !ok {
			return errors.New("missing synthetic secret")
		}
		*value = v
		return nil
	}
	schemas.VaultRemoveHook = func(_ context.Context, path string) error { delete(secrets, path); return nil }
	configstore.RegisterVaultCallbacks(store.DB())
	require.NoError(t, store.AddProvider(ctx, schemas.OpenAI, configstore.ProviderConfig{}))
	require.NoError(t, store.CreateProviderKey(ctx, schemas.OpenAI, schemas.Key{ID: "gone", Name: "gone", Value: *schemas.NewSecretVar("synthetic-test-key")}))
	before, err := store.GetProvidersConfig(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, secrets)
	require.NoError(t, syncAuthoritativeProvidersInStore(ctx, store, before, map[schemas.ModelProvider]configstore.ProviderConfig{schemas.OpenAI: {}}))
	keys, err := store.GetProviderKeys(ctx, schemas.OpenAI)
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, secrets)
}
