package configstore

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mattn/go-sqlite3"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func providerKeyTestVault(t *testing.T) (map[string]string, *[]string) {
	t.Helper()
	stored, removed := stubVaultHooks(t)
	previousResolve := schemas.VaultResolveHook
	schemas.VaultResolveHook = func(_ context.Context, value *string) error {
		if secret, ok := stored[strings.TrimPrefix(*value, "vault.")]; ok {
			*value = secret
			return nil
		}
		return errors.New("missing vault path")
	}
	t.Cleanup(func() { schemas.VaultResolveHook = previousResolve })
	recordRemove := schemas.VaultRemoveHook
	schemas.VaultRemoveHook = func(ctx context.Context, path string) error {
		require.NoError(t, ctx.Err())
		delete(stored, path)
		return recordRemove(ctx, path)
	}
	return stored, removed
}

func TestProviderKeyVaultFollowsSQLTransaction(t *testing.T) {
	ctx := context.Background()
	store := setupRDBTestStore(t)
	RegisterVaultCallbacks(store.DB())
	stored, removed := providerKeyTestVault(t)
	provider := schemas.OpenAI
	require.NoError(t, store.AddProvider(ctx, provider, ProviderConfig{}))
	const external = "external/user-managed"
	stored[external] = "external-test-secret"
	key := schemas.Key{
		ID: "first", Name: "first", Value: *schemas.NewSecretVar("first-test-key"),
		Models: schemas.WhiteList{"*"}, Weight: 1,
		OAuthKeyConfig: &schemas.OAuthKeyConfig{
			GrantType: schemas.OAuthGrantClientCredentials,
			TokenURL:  *schemas.NewSecretVar("https://example.test/token"),
			ClientID:  schemas.NewSecretVar("test-client"), ClientSecret: schemas.NewSecretVar("vault." + external),
			ExtraParams: map[string]string{"tag": "private-test-parameter"},
		},
	}
	second := schemas.Key{ID: "second", Name: "second", Value: *schemas.NewSecretVar("second-test-key"), Models: schemas.WhiteList{"*"}}
	require.NoError(t, store.CreateProviderKey(ctx, provider, key))
	require.NoError(t, store.CreateProviderKey(ctx, provider, second))
	firstStored, err := store.GetProviderKey(ctx, provider, key.ID)
	require.NoError(t, err)
	secondStored, err := store.GetProviderKey(ctx, provider, second.ID)
	require.NoError(t, err)
	firstPath, secondPath := firstStored.Value.VaultPath(), secondStored.Value.VaultPath()
	require.NotEmpty(t, firstPath)
	require.NotEmpty(t, secondPath)
	require.Equal(t, "first-test-key", stored[firstPath])
	require.Equal(t, "second-test-key", stored[secondPath])

	// A metadata-only update leaves every credential and the serialized OAuth
	// settings at the same paths, and works without any successful Vault put.
	put := schemas.VaultStoreHook
	schemas.VaultStoreHook = func(context.Context, string, *string) error {
		return errors.New("unexpected metadata vault write")
	}
	firstStored.Weight = 3
	require.NoError(t, store.UpdateProviderKey(ctx, provider, key.ID, *firstStored))
	require.Empty(t, *removed)
	schemas.VaultStoreHook = put

	// The store can receive an error after the secret backend accepted a put.
	// Its unique, uncommitted path is safe to clean up, even on that error.
	var ambiguousPath string
	schemas.VaultStoreHook = func(ctx context.Context, path string, value *string) error {
		require.NoError(t, put(ctx, path, value))
		ambiguousPath = path
		return errors.New("vault transport failed after put")
	}
	replacement := *firstStored
	replacement.Value = *schemas.NewSecretVar("replacement-test-key")
	require.Error(t, store.UpdateProviderKey(ctx, provider, key.ID, replacement))
	require.NotEmpty(t, ambiguousPath)
	require.NotEqual(t, firstPath, ambiguousPath)
	require.NotContains(t, stored, ambiguousPath)
	require.Equal(t, "first-test-key", stored[firstPath])
	schemas.VaultStoreHook = put
	*removed = nil

	// Both old rows still work if a later SQL statement rolls back the batch.
	var replacementPath string
	apply := func(ctx context.Context, tx *gorm.DB) error {
		require.NoError(t, store.LockProviderKeyMutation(ctx, provider, true, tx))
		require.NoError(t, store.UpdateProviderKey(ctx, provider, key.ID, replacement, tx))
		require.NoError(t, store.DeleteProviderKey(ctx, provider, second.ID, tx))
		keys, err := store.GetProviderKeysInTransaction(ctx, provider, tx)
		require.NoError(t, err)
		require.Len(t, keys, 1)
		require.NotNil(t, keys[0].OAuthKeyConfig)
		require.Equal(t, map[string]string{"tag": "private-test-parameter"}, keys[0].OAuthKeyConfig.ExtraParams)
		require.Equal(t, "external-test-secret", keys[0].OAuthKeyConfig.ClientSecret.GetValue())
		newKey, err := store.GetProviderKeyInTransaction(ctx, provider, key.ID, tx)
		require.NoError(t, err)
		replacementPath = newKey.Value.VaultPath()
		require.NotEqual(t, firstPath, replacementPath)
		require.Equal(t, "replacement-test-key", stored[replacementPath])
		require.Equal(t, "first-test-key", stored[firstPath])
		require.Equal(t, "second-test-key", stored[secondPath])
		require.Empty(t, *removed)
		return nil
	}
	vaultCtx, finish := WithProviderKeyVaultChanges(ctx)
	err = store.ExecuteTransaction(vaultCtx, func(tx *gorm.DB) error {
		require.NoError(t, apply(vaultCtx, tx))
		// Duplicate name violates a real SQL constraint after its field was staged.
		duplicate := schemas.Key{ID: "new-id", Name: key.Name, Value: *schemas.NewSecretVar("duplicate-test-key")}
		return store.CreateProviderKey(vaultCtx, provider, duplicate, tx)
	})
	finish(err == nil)
	require.Error(t, err)
	require.NotContains(t, stored, replacementPath)
	require.Len(t, *removed, 2)
	require.NotContains(t, *removed, firstPath)
	require.NotContains(t, *removed, secondPath)
	readback, err := store.GetProviderKey(ctx, provider, key.ID)
	require.NoError(t, err)
	require.Equal(t, "first-test-key", readback.Value.GetValue())
	readback, err = store.GetProviderKey(ctx, provider, second.ID)
	require.NoError(t, err)
	require.Equal(t, "second-test-key", readback.Value.GetValue())
	*removed = nil

	// A constraint deferred until COMMIT exercises the same cleanup path when
	// every statement and callback completed, but SQL rejects the transaction.
	require.NoError(t, store.DB().Exec("PRAGMA foreign_keys = ON").Error)
	require.NoError(t, store.DB().Exec(`CREATE TABLE key_vault_commit_guard (
		key_id TEXT NOT NULL REFERENCES config_keys(key_id) DEFERRABLE INITIALLY DEFERRED
	)`).Error)
	vaultCtx, finish = WithProviderKeyVaultChanges(ctx)
	err = store.ExecuteTransaction(vaultCtx, func(tx *gorm.DB) error {
		require.NoError(t, apply(vaultCtx, tx))
		require.NoError(t, tx.Exec("INSERT INTO key_vault_commit_guard (key_id) VALUES (?)", "missing").Error)
		return nil
	})
	finish(err == nil)
	require.ErrorContains(t, err, "FOREIGN KEY constraint failed")
	require.Equal(t, []string{replacementPath}, *removed)
	require.NotContains(t, stored, replacementPath)
	require.Equal(t, "first-test-key", stored[firstPath])
	require.Equal(t, "second-test-key", stored[secondPath])
	*removed = nil

	// After SQL commit, old owned paths can be removed. A canceled request
	// between commit and cleanup cannot skip retirement of those paths.
	remove := schemas.VaultRemoveHook
	attempts := make(map[string]int)
	schemas.VaultRemoveHook = func(ctx context.Context, path string) error {
		attempts[path]++
		if attempts[path] == 1 {
			return errors.New("temporary vault delete failure")
		}
		return remove(ctx, path)
	}
	commitCtx, cancel := context.WithCancel(ctx)
	vaultCtx, finish = WithProviderKeyVaultChanges(commitCtx)
	err = store.ExecuteTransaction(vaultCtx, func(tx *gorm.DB) error { return apply(vaultCtx, tx) })
	cancel()
	finish(err == nil)
	require.NoError(t, err)
	require.Equal(t, map[string]int{firstPath: 2, secondPath: 2}, attempts)
	schemas.VaultRemoveHook = remove
	require.ElementsMatch(t, []string{firstPath, secondPath}, *removed)
	require.NotContains(t, stored, firstPath)
	require.NotContains(t, stored, secondPath)
	require.Equal(t, "replacement-test-key", stored[replacementPath])
	require.Equal(t, "external-test-secret", stored[external])
	readback, err = store.GetProviderKey(ctx, provider, key.ID)
	require.NoError(t, err)
	require.Equal(t, "replacement-test-key", readback.Value.GetValue())
	_, err = store.GetProviderKey(ctx, provider, second.ID)
	require.ErrorIs(t, err, ErrNotFound)

	// Standalone store calls own the same transaction scope as batch calls.
	require.NoError(t, store.DeleteProviderKey(ctx, provider, key.ID))
	require.Equal(t, map[string]string{external: "external-test-secret"}, stored)
}

func TestProviderKeyVaultPreservesLegacySharedReferences(t *testing.T) {
	ctx := context.Background()
	store := setupRDBTestStore(t)
	RegisterVaultCallbacks(store.DB())
	stored, removed := providerKeyTestVault(t)
	require.NoError(t, store.AddProvider(ctx, schemas.OpenAI, ProviderConfig{}))
	require.NoError(t, store.AddProvider(ctx, schemas.Azure, ProviderConfig{}))
	owner := schemas.Key{
		ID: "owner", Name: "owner", Value: *schemas.NewSecretVar("legacy-shared-credential"),
		AzureKeyConfig: &schemas.AzureKeyConfig{ClientSecret: schemas.NewSecretVar("legacy-shared-alias-value")},
	}
	require.NoError(t, store.CreateProviderKey(ctx, schemas.OpenAI, owner))
	old, err := store.GetProviderKey(ctx, schemas.OpenAI, owner.ID)
	require.NoError(t, err)
	flatPath, nestedPath := old.Value.VaultPath(), old.AzureKeyConfig.ClientSecret.VaultPath()
	require.NotEmpty(t, flatPath)
	require.NotEmpty(t, nestedPath)
	plain := schemas.Key{ID: "plain-borrower", Name: "plain-borrower", Value: old.Value}
	nested := schemas.Key{ID: "nested-borrower", Name: "nested-borrower", Aliases: schemas.KeyAliases{
		"test-alias": {ModelID: "model", Region: schemas.NewSecretVar("vault." + nestedPath + "#region")},
	}}
	require.ErrorIs(t, store.CreateProviderKey(ctx, schemas.Azure, plain), ErrProviderKeyVaultReference)
	require.ErrorIs(t, store.CreateProviderKey(ctx, schemas.Azure, nested), ErrProviderKeyVaultReference)

	// Recreate what older versions could persist, including a nested fragment
	// inside an encrypted alias configuration on another provider.
	provider, err := store.GetProvider(ctx, schemas.Azure)
	require.NoError(t, err)
	for _, key := range []schemas.Key{plain, nested} {
		legacy, err := tableKeyFromSchemaKey(tables.TableProvider{ID: provider.ID, Name: provider.Name}, key)
		require.NoError(t, err)
		require.NoError(t, store.DB().Create(&legacy).Error)
		key.Weight = 3
		require.NoError(t, store.UpdateProviderKey(ctx, schemas.Azure, key.ID, key))
	}
	external := schemas.Key{ID: "external", Name: "external", Value: *schemas.NewSecretVar("vault.external-managed#token")}
	require.NoError(t, store.CreateProviderKey(ctx, schemas.Azure, external))

	owner.Value = *schemas.NewSecretVar("replacement-credential")
	owner.AzureKeyConfig.ClientSecret = schemas.NewSecretVar("replacement-alias-value")
	require.NoError(t, store.UpdateProviderKey(ctx, schemas.OpenAI, owner.ID, owner))
	require.Empty(t, *removed)
	require.NoError(t, store.DeleteProviderKey(ctx, schemas.OpenAI, owner.ID))
	require.Len(t, *removed, 2) // The owner's replacement secrets were not shared.
	require.Equal(t, "legacy-shared-credential", stored[flatPath])
	require.Equal(t, "legacy-shared-alias-value", stored[nestedPath])
	borrower, err := store.GetProviderKey(ctx, schemas.Azure, plain.ID)
	require.NoError(t, err)
	require.Equal(t, "legacy-shared-credential", borrower.Value.GetValue())
}

func TestProviderKeyVaultRetainsSecretsWhenCommitIsUncertain(t *testing.T) {
	_, removed := stubVaultHooks(t)
	for _, tt := range []struct {
		name      string
		dialect   string
		err       error
		uncertain bool
	}{
		{"lost response", "postgres", io.EOF, true},
		{"unknown SQL completion", "postgres", &pgconn.PgError{Code: "40003"}, true},
		{"SQL connection exception", "postgres", &pgconn.PgError{Code: "08006"}, true},
		{"SQL constraint", "postgres", &pgconn.PgError{Code: "23503"}, false},
		{"driver confirmed rollback", "postgres", pgx.ErrTxCommitRollback, false},
		{"SQLite I/O error", "sqlite", sqlite3.Error{Code: sqlite3.ErrIoErr}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			*removed = nil
			ctx, finish := WithProviderKeyVaultChanges(context.Background())
			changes := providerKeyVaultScope(ctx)
			changes.staged["new-path"] = struct{}{}
			changes.retired["old-path"] = struct{}{}
			changes.recordCommitError(tt.dialect, tt.err)
			finish(false)
			if tt.uncertain {
				require.Empty(t, *removed)
			} else {
				require.Equal(t, []string{"new-path"}, *removed)
			}
		})
	}
}

func TestProviderKeyVaultCanFinalizeAfterVerifiedCommit(t *testing.T) {
	_, removed := stubVaultHooks(t)
	ctx, finish := WithProviderKeyVaultChanges(context.Background())
	changes := providerKeyVaultScope(ctx)
	changes.staged["new-path"] = struct{}{}
	changes.retired["old-path"] = struct{}{}
	changes.recordCommitError("postgres", io.EOF)
	finish(true)
	require.Equal(t, []string{"old-path"}, *removed)
}

func TestProviderKeyCommitUncertainWithoutVault(t *testing.T) {
	put, remove := schemas.VaultStoreHook, schemas.VaultRemoveHook
	schemas.VaultStoreHook, schemas.VaultRemoveHook = nil, nil
	t.Cleanup(func() { schemas.VaultStoreHook, schemas.VaultRemoveHook = put, remove })
	store := setupRDBTestStore(t)
	pool, err := store.DB().DB()
	require.NoError(t, err)
	var first sync.Once
	db, err := gorm.Open(sqlite.Dialector{Conn: &lostKeyCommitDB{DB: pool, first: &first}}, &gorm.Config{})
	require.NoError(t, err)
	store.db.Store(db)

	ctx, finish := WithProviderKeyVaultChanges(context.Background())
	defer finish(false)
	err = store.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
		return tx.Create(&tables.TableProvider{Name: string(schemas.OpenAI)}).Error
	})
	require.ErrorIs(t, err, ErrProviderKeyCommitUncertain)
	require.ErrorIs(t, err, io.EOF)
	_, err = store.GetProvider(ctx, schemas.OpenAI)
	require.NoError(t, err)
	finish(true)
}

type lostKeyCommitDB struct {
	*sql.DB
	first *sync.Once
}

func (db *lostKeyCommitDB) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := db.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &lostKeyCommitTx{Tx: tx, first: db.first}, nil
}

type lostKeyCommitTx struct {
	*sql.Tx
	first *sync.Once
}

func (tx *lostKeyCommitTx) Commit() error {
	err := tx.Tx.Commit()
	if err == nil {
		tx.first.Do(func() { err = io.EOF })
	}
	return err
}

func TestProviderKeyVaultChecksFreshSecretReadback(t *testing.T) {
	ctx := context.Background()
	store := setupRDBTestStore(t)
	RegisterVaultCallbacks(store.DB())
	stored, _ := providerKeyTestVault(t)
	require.NoError(t, store.AddProvider(ctx, schemas.OpenAI, ProviderConfig{}))
	resolve := schemas.VaultResolveHook
	key := schemas.Key{
		ID: "fresh", Name: "fresh", Value: *schemas.NewSecretVar("test-key-value"),
		AzureKeyConfig: &schemas.AzureKeyConfig{ClientSecret: schemas.NewSecretVar("nested-client-secret")},
		OAuthKeyConfig: &schemas.OAuthKeyConfig{
			GrantType:   schemas.OAuthGrantClientCredentials,
			ExtraParams: map[string]string{"setting": "retained"},
		},
	}
	for _, suffix := range []string{"/value", "/azure_client_secret", "/oauth_settings_json"} {
		t.Run(suffix, func(t *testing.T) {
			schemas.VaultResolveHook = func(ctx context.Context, value *string) error {
				if strings.HasSuffix(*value, suffix) {
					return errors.New("temporary read failure after vault put")
				}
				return resolve(ctx, value)
			}
			t.Cleanup(func() { schemas.VaultResolveHook = resolve })
			vaultCtx, finish := WithProviderKeyVaultChanges(ctx)
			defer finish(false)
			err := store.ExecuteTransaction(vaultCtx, func(tx *gorm.DB) error {
				// Direct composed transactions must enforce readback themselves.
				return store.CreateProviderKey(vaultCtx, schemas.OpenAI, key, tx)
			})
			finish(err == nil)
			require.ErrorIs(t, err, ErrProviderKeyVaultUnavailable)
			_, err = store.GetProviderKey(ctx, schemas.OpenAI, key.ID)
			require.ErrorIs(t, err, ErrNotFound)
			require.Empty(t, stored)
			require.ErrorIs(t, store.CreateProviderKey(ctx, schemas.OpenAI, key), ErrProviderKeyVaultUnavailable)
			_, err = store.GetProviderKey(ctx, schemas.OpenAI, key.ID)
			require.ErrorIs(t, err, ErrNotFound)
			require.Empty(t, stored)
		})
	}
}

func TestProviderKeyVaultFullReplacementDefersRetirement(t *testing.T) {
	ctx := context.Background()
	store := setupRDBTestStore(t)
	RegisterVaultCallbacks(store.DB())
	stored, removed := providerKeyTestVault(t)
	require.NoError(t, store.AddProvider(ctx, schemas.OpenAI, ProviderConfig{}))
	key := schemas.Key{ID: "retired", Name: "retired", Value: *schemas.NewSecretVar("synthetic-key")}
	require.NoError(t, store.CreateProviderKey(ctx, schemas.OpenAI, key))
	read, err := store.GetProviderKey(ctx, schemas.OpenAI, key.ID)
	require.NoError(t, err)
	path := read.Value.VaultPath()
	for _, commit := range []bool{false, true} {
		vaultCtx, finish := WithProviderKeyVaultChanges(ctx)
		err = store.ExecuteTransaction(vaultCtx, func(tx *gorm.DB) error {
			if err := store.UpdateProvider(vaultCtx, schemas.OpenAI, ProviderConfig{}, tx); err != nil {
				return err
			}
			require.Contains(t, stored, path)
			if !commit {
				return errors.New("later statement failed")
			}
			return nil
		})
		finish(err == nil)
		if commit {
			require.NoError(t, err)
			require.NotContains(t, stored, path)
			require.Contains(t, *removed, path)
		} else {
			require.Error(t, err)
			require.Contains(t, stored, path)
			_, err = store.GetProviderKey(ctx, schemas.OpenAI, key.ID)
			require.NoError(t, err)
		}
	}
}

func TestProviderKeyResolvedReadRejectsUnavailableVault(t *testing.T) {
	ctx := context.Background()
	store := setupRDBTestStore(t)
	RegisterVaultCallbacks(store.DB())
	providerKeyTestVault(t)
	require.NoError(t, store.AddProvider(ctx, schemas.OpenAI, ProviderConfig{}))
	require.NoError(t, store.CreateProviderKey(ctx, schemas.OpenAI, schemas.Key{
		ID: "readback", Name: "readback", Value: *schemas.NewSecretVar("synthetic-readback"),
		OAuthKeyConfig: &schemas.OAuthKeyConfig{
			GrantType: schemas.OAuthGrantClientCredentials,
			TokenURL:  *schemas.NewSecretVar("https://example.test/token"),
			ClientID:  schemas.NewSecretVar("test-client"), ClientSecret: schemas.NewSecretVar("test-secret"),
		},
	}))
	resolve := schemas.VaultResolveHook
	for _, column := range []string{"value", "oauth_settings_json"} {
		t.Run(column, func(t *testing.T) {
			var ref string
			require.NoError(t, store.DB().Raw("SELECT "+column+" FROM config_keys WHERE key_id = ?", "readback").Scan(&ref).Error)
			require.True(t, strings.HasPrefix(ref, "vault."))
			schemas.VaultResolveHook = func(ctx context.Context, value *string) error {
				if *value == ref {
					return errors.New("synthetic vault unavailable")
				}
				return resolve(ctx, value)
			}
			t.Cleanup(func() { schemas.VaultResolveHook = resolve })
			_, err := store.GetResolvedProviderKeys(ctx, schemas.OpenAI)
			require.ErrorIs(t, err, ErrProviderKeyVaultUnavailable)
			schemas.VaultResolveHook = resolve
			keys, err := store.GetResolvedProviderKeys(ctx, schemas.OpenAI)
			require.NoError(t, err)
			require.Equal(t, "synthetic-readback", keys[0].Value.GetValue())
			require.Equal(t, schemas.OAuthGrantClientCredentials, keys[0].OAuthKeyConfig.GrantType)
		})
	}
}
