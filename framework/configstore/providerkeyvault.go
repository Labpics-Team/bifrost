package configstore

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mattn/go-sqlite3"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/encrypt"
	"gorm.io/gorm"
)

type providerKeyVaultContextKey struct{}

var (
	// ErrProviderKeyCommitUncertain means the SQL engine did not confirm whether its commit ran.
	ErrProviderKeyCommitUncertain = errors.New("provider key transaction commit outcome is unknown")
	// ErrProviderKeyVaultReference rejects newly supplied references to vault values managed by Bifrost.
	ErrProviderKeyVaultReference = errors.New("provider key cannot newly reference a managed vault secret")
	// ErrProviderKeyVaultUnavailable means a required Vault value could not be read back.
	ErrProviderKeyVaultUnavailable   = errors.New("provider key secret could not be read back from vault")
	errProviderKeyVaultScopeRequired = errors.New("provider key vault writes require a transaction scope")
)

type providerKeyVaultChanges struct {
	staged               map[string]struct{}
	retired              map[string]struct{}
	commitUncertain      bool
	retirementUnverified bool
}

// WithProviderKeyVaultChanges binds provider key operations to one SQL
// transaction. Pass the returned context to both the transaction and its key
// operations. Call finish(true) after a confirmed commit, including confirmation
// by readback, or finish(false) otherwise.
func WithProviderKeyVaultChanges(ctx context.Context) (context.Context, func(committed bool)) {
	changes := &providerKeyVaultChanges{}
	if schemas.VaultStoreWriteEnabled() {
		changes.staged, changes.retired = make(map[string]struct{}), make(map[string]struct{})
	}
	var once sync.Once
	return context.WithValue(ctx, providerKeyVaultContextKey{}, changes), func(committed bool) {
		once.Do(func() {
			if changes.commitUncertain && !committed {
				if len(changes.staged)+len(changes.retired) > 0 {
					log.Print("vault: retaining provider key secrets because the SQL commit outcome is unknown")
				}
				return
			}
			paths := changes.staged
			if committed {
				paths = changes.retired
				if changes.retirementUnverified {
					log.Print("vault: retaining retired provider key secrets because stored references could not be verified")
					return
				}
			}
			if len(paths) == 0 {
				return
			}
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			var retry []string
			for path := range paths {
				if err := schemas.VaultRemoveHook(cleanup, path); err != nil {
					retry = append(retry, path)
				}
			}
			if len(retry) > 0 {
				timer := time.NewTimer(100 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-timer.C:
					for _, path := range retry {
						if err := schemas.VaultRemoveHook(cleanup, path); err != nil {
							log.Print("vault: failed to clean up an owned provider key secret after retry")
						}
					}
				case <-cleanup.Done():
					log.Printf("vault: provider key secret cleanup timed out with %d failed removal(s)", len(retry))
				}
			}
		})
	}
}

// A lost COMMIT response can mean either outcome, so keep both sets of paths
// unless the engine definitively rejected the commit.
func (changes *providerKeyVaultChanges) recordCommitError(dialect string, err error) {
	changes.commitUncertain = err != nil && !commitWasRejected(dialect, err)
}

func commitWasRejected(dialect string, err error) bool {
	switch dialect {
	case "sqlite":
		var sqliteErr sqlite3.Error
		return errors.As(err, &sqliteErr) && (sqliteErr.Code == sqlite3.ErrConstraint || sqliteErr.Code == sqlite3.ErrBusy || sqliteErr.Code == sqlite3.ErrLocked)
	case "postgres":
		if errors.Is(err, pgx.ErrTxCommitRollback) {
			return true
		}
		var pgErr *pgconn.PgError
		// A connection error or statement_completion_unknown can replace
		// the PostgreSQL COMMIT acknowledgment.
		return errors.As(err, &pgErr) && pgErr.Severity != "FATAL" && pgErr.Severity != "PANIC" &&
			pgErr.SeverityUnlocalized != "FATAL" && pgErr.SeverityUnlocalized != "PANIC" &&
			!strings.HasPrefix(pgErr.Code, "08") && pgErr.Code != "40003"
	default:
		return false
	}
}

func providerKeyVaultScope(ctx context.Context) *providerKeyVaultChanges {
	changes, _ := ctx.Value(providerKeyVaultContextKey{}).(*providerKeyVaultChanges)
	return changes
}

func (changes *providerKeyVaultChanges) replace(old, after *tables.TableKey) {
	if changes == nil || changes.retired == nil {
		return
	}
	if old != nil {
		base := schemas.VaultBasePath(old.TableName(), old.VaultPathKey())
		for _, path := range schemas.OwnedVaultSecretPaths(base, old) {
			changes.retired[path] = struct{}{}
		}
	}
	if after != nil {
		base := schemas.VaultBasePath(after.TableName(), after.VaultPathKey())
		for _, path := range schemas.OwnedVaultSecretPaths(base, after) {
			delete(changes.retired, path)
		}
	}
}

func providerKeyVaultWriteContext(ctx context.Context, old *tables.TableKey) context.Context {
	changes := providerKeyVaultScope(ctx)
	return tables.WithProviderKeyVaultWriter(ctx, func(ctx context.Context, key *tables.TableKey) error {
		if err := validateProviderKeyVaultReferences(old, key); err != nil {
			return err
		}
		if !schemas.VaultStoreWriteEnabled() {
			return nil
		}
		base := schemas.VaultBasePath(key.TableName(), key.VaultPathKey())
		if changes == nil || changes.staged == nil {
			return errProviderKeyVaultScopeRequired
		}
		return schemas.StageOwnedVaultSecretVars(ctx, base, uuid.NewString(), old, key, func(path string) {
			changes.staged[path] = struct{}{}
		})
	})
}

func validateProviderKeyVaultReferences(old, after *tables.TableKey) error {
	managedPrefix := schemas.VaultBasePath(after.TableName(), "")
	var existing map[string]struct{}
	if old != nil {
		existing = make(map[string]struct{})
		visitKeyVaultRefs(reflect.ValueOf(schemaKeyFromTableKey(*old)), func(secret schemas.SecretVar) {
			existing[secret.VaultPath()] = struct{}{}
		})
	}
	var rejected bool
	visitKeyVaultRefs(reflect.ValueOf(schemaKeyFromTableKey(*after)), func(secret schemas.SecretVar) {
		path := secret.VaultPath()
		if _, preserved := existing[path]; !preserved && strings.HasPrefix(path, managedPrefix) {
			rejected = true
		}
	})
	if rejected {
		return ErrProviderKeyVaultReference
	}
	return nil
}

// CheckStagedProviderKeySecrets verifies the readiness of freshly written
// credential values using the store readback already performed in this scope.
func CheckStagedProviderKeySecrets(ctx context.Context, keys []schemas.Key) error {
	changes := providerKeyVaultScope(ctx)
	if changes == nil || len(changes.staged) == 0 {
		return nil
	}
	for _, key := range keys {
		unresolved := false
		visitKeyVaultRefs(reflect.ValueOf(key), func(secret schemas.SecretVar) {
			unresolved = unresolved || changes.stagedSecretUnavailable(&secret)
		})
		if unresolved {
			return ErrProviderKeyVaultUnavailable
		}
	}
	return nil
}

// Readback must inspect both stored columns and reconstructed key settings:
// an unavailable serialized OAuth setting otherwise becomes an absent config.
func checkResolvedProviderKeySecrets(value any) error {
	unresolved := false
	visitKeyVaultRefs(reflect.ValueOf(value), func(secret schemas.SecretVar) {
		unresolved = unresolved || secret.GetValue() == ""
	})
	if unresolved {
		return ErrProviderKeyVaultUnavailable
	}
	return nil
}

func (changes *providerKeyVaultChanges) stagedSecretUnavailable(secret *schemas.SecretVar) bool {
	if changes == nil || secret == nil || secret.GetValue() != "" {
		return false
	}
	_, staged := changes.staged[secret.VaultPath()]
	return staged
}

func visitKeyVaultRefs(value reflect.Value, visit func(schemas.SecretVar)) {
	if value.Type() == reflect.TypeFor[schemas.SecretVar]() {
		secret := value.Interface().(schemas.SecretVar)
		if secret.IsFromVault() {
			visit(secret)
		}
		return
	}
	switch value.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !value.IsNil() {
			visitKeyVaultRefs(value.Elem(), visit)
		}
	case reflect.Struct:
		for i := range value.NumField() {
			if value.Field(i).CanInterface() {
				visitKeyVaultRefs(value.Field(i), visit)
			}
		}
	case reflect.Map:
		iter := value.MapRange()
		for iter.Next() {
			visitKeyVaultRefs(iter.Value(), visit)
		}
	case reflect.Array, reflect.Slice:
		for i := range value.Len() {
			visitKeyVaultRefs(value.Index(i), visit)
		}
	}
}

// retainReferencedSecrets checks the final SQL rows without resolving vault
// values. Legacy rows can refer to secrets automatically created for another key.
func (changes *providerKeyVaultChanges) retainReferencedSecrets(ctx context.Context, tx *gorm.DB) error {
	if len(changes.retired) == 0 {
		return nil
	}
	model := &tables.TableKey{}
	stmt := &gorm.Statement{DB: tx}
	if err := stmt.Parse(model); err != nil {
		return err
	}
	columns := []string{stmt.Schema.LookUpField("EncryptionStatus").DBName}
	var serialized []int
	for _, field := range stmt.Schema.Fields {
		switch {
		case field.DBName == "":
		case field.IndirectFieldType == reflect.TypeFor[schemas.SecretVar]():
			columns = append(columns, field.DBName)
		case field.Tag.Get("vault") == "refs":
			serialized = append(serialized, len(columns))
			columns = append(columns, field.DBName)
		}
	}
	rows, err := tx.WithContext(ctx).Model(model).Select(columns).Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	values := make([]*string, len(columns))
	inputs := make([]any, len(columns))
	for i := range values {
		inputs[i] = &values[i]
	}
	for len(changes.retired) > 0 && rows.Next() {
		if err := rows.Scan(inputs...); err != nil {
			return err
		}
		for _, value := range values[1:] {
			if value != nil {
				changes.retainReference(*value)
			}
		}
		for _, i := range serialized {
			if values[i] == nil || *values[i] == "" {
				continue
			}
			data := *values[i]
			if values[0] != nil && *values[0] == tables.EncryptionStatusEncrypted {
				data, err = encrypt.Decrypt(data)
				if err != nil {
					changes.retirementUnverified = true
					return rows.Close()
				}
			}
			var decoded any
			if !strings.Contains(data, "vault.") && !strings.Contains(data, `\u`) {
				continue
			}
			if err := json.Unmarshal([]byte(data), &decoded); err != nil {
				changes.retirementUnverified = true
				return rows.Close()
			}
			changes.retainSerializedReferences(decoded)
		}
	}
	return rows.Err()
}

func (changes *providerKeyVaultChanges) retainReference(value string) {
	if path, ok := strings.CutPrefix(strings.TrimSpace(value), "vault."); ok {
		base, _, _ := strings.Cut(path, "#")
		delete(changes.retired, base)
	}
}

func (changes *providerKeyVaultChanges) retainSerializedReferences(value any) {
	switch value := value.(type) {
	case string:
		changes.retainReference(value)
	case map[string]any:
		for _, field := range value {
			changes.retainSerializedReferences(field)
		}
	case []any:
		for _, item := range value {
			changes.retainSerializedReferences(item)
		}
	}
}

func (s *RDBConfigStore) providerKeyTransaction(ctx context.Context, fn func(context.Context, *gorm.DB) error) error {
	if providerKeyVaultScope(ctx) != nil {
		return s.ExecuteTransaction(ctx, func(tx *gorm.DB) error { return fn(ctx, tx) })
	}
	ctx, finish := WithProviderKeyVaultChanges(ctx)
	defer finish(false)
	err := s.ExecuteTransaction(ctx, func(tx *gorm.DB) error { return fn(ctx, tx) })
	finish(err == nil)
	return err
}
