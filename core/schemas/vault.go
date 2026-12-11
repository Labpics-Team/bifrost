package schemas

import (
	"context"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"unicode"
)

const defaultVaultPrefix = "bifrost"

// VaultResolveHook is wired by enterprise startup to the vault registry's ResolveString.
// It is nil in OSS deployments; GetValue() is a no-op when nil.
var VaultResolveHook func(ctx context.Context, value *string) error

// VaultRemoveHook deletes the secret at path (best-effort; errors are ignored by callers).
// It is nil in OSS deployments.
var VaultRemoveHook func(ctx context.Context, path string) error

// VaultStoreHook stores a plaintext secret at path and rewrites *value to a
// "vault.<canonical>" reference. It is wired by enterprise startup to the vault
// registry's StoreString and is nil in OSS deployments (store helpers no-op).
var VaultStoreHook func(ctx context.Context, path string, value *string) error

// VaultPrefixHook returns the configured vault path prefix (e.g. "bifrost").
// It is nil in OSS deployments; VaultPrefix() falls back to "bifrost".
var VaultPrefixHook func() string

// VaultStoreWriteEnabled reports whether vault write storage is available (i.e. VaultStoreHook
// has been wired by enterprise startup). Use this to guard StoreOwnedVaultSecretVars / RemoveOwnedVaultSecretVars calls in BeforeSave hooks, since those
// calls in BeforeSave hooks.
func VaultStoreWriteEnabled() bool {
	return VaultStoreHook != nil && VaultRemoveHook != nil
}

// VaultPrefix returns the configured vault path prefix, defaulting to "bifrost".
func VaultPrefix() string {
	if VaultPrefixHook != nil {
		return VaultPrefixHook()
	}
	return defaultVaultPrefix
}

// VaultBasePath returns the standard vault path prefix for a table row.
func VaultBasePath(tableName, primaryKey string) string {
	return fmt.Sprintf("%s/%s/%s", VaultPrefix(), tableName, primaryKey)
}

// LookupVault resolves a vault reference string (e.g. "vault.path/to/secret") via
// the registered resolver, returning the resolved secret and true on success —
// analogous to os.LookupEnv. Returns ("", false) when ref doesn't have the "vault."
// prefix or no resolver is registered (OSS deployments / before enterprise startup).
func LookupVault(ref string) (string, bool) {
	if !strings.HasPrefix(ref, "vault.") || VaultResolveHook == nil {
		return "", false
	}
	val := ref
	if err := VaultResolveHook(context.Background(), &val); err != nil {
		return "", false
	}
	return val, true
}

// VaultPathKeyer is implemented by GORM models that own vault secrets. The
// global vault callback uses VaultPathKey() (together with the table name) to
// build the base path for auto-store and auto-remove, so individual models do
// not need to wire StoreOwnedVaultSecretVars / RemoveOwnedVaultSecretVars manually.
type VaultPathKeyer interface {
	VaultPathKey() string
}

var (
	secretVarType    = reflect.TypeOf(SecretVar{})
	secretVarPtrType = reflect.TypeOf((*SecretVar)(nil))
	secretVarMapType = reflect.TypeOf(map[string]SecretVar{})
)

// RemoveOwnedVaultSecretVars best-effort deletes the vault secret for every
// SecretVar / *SecretVar field in model whose VaultRef starts with
// ownedPrefix+"/". Refs outside that prefix are user-provided and are left alone.
// Returns one error per field whose deletion failed; callers should log these but
// must not treat them as fatal (the DB row is already deleted).
func RemoveOwnedVaultSecretVars(ctx context.Context, ownedPrefix string, model interface{}) []error {
	if VaultRemoveHook == nil {
		return nil
	}
	var errs []error
	for _, path := range OwnedVaultSecretPaths(ownedPrefix, model) {
		if err := VaultRemoveHook(ctx, path); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

// OwnedVaultSecretPaths lists a row's owned vault secrets for deferred cleanup.
// Fragment refs (#key) point at shared secrets and are never auto-deleted.
func OwnedVaultSecretPaths(ownedPrefix string, model any) []string {
	var paths []string
	prefix := ownedPrefix + "/"
	_ = visitVaultSecretVars(model, func(_ string, field *SecretVar) error {
		if path := ownedVaultSecretPath(prefix, field); path != "" {
			paths = append(paths, path)
		}
		return nil
	})
	return paths
}

func ownedVaultSecretPath(prefix string, field *SecretVar) string {
	path := field.VaultPath()
	if strings.HasPrefix(path, prefix) && !strings.ContainsRune(path, '#') {
		return path
	}
	return ""
}

// StoreVaultSecretVar pushes a single plaintext SecretVar value into the vault at path
// and converts the field to a vault reference. No-op when vault disabled, field
// is nil, env/vault-sourced, empty, or redacted.
func StoreVaultSecretVar(ctx context.Context, path string, e *SecretVar) error {
	return storeVaultSecretVar(ctx, path, e, nil)
}

func storeVaultSecretVar(ctx context.Context, path string, e *SecretVar, beforePut func(string)) error {
	if VaultStoreHook == nil || e == nil {
		return nil
	}
	if e.IsFromSecret() || e.Val == "" || e.IsRedacted() {
		return nil
	}
	if beforePut != nil {
		beforePut(path)
	}
	if err := VaultStoreHook(ctx, path, &e.Val); err != nil {
		return err
	}
	e.ref = "vault." + path
	e.SecretType = SecretTypeVault
	return nil
}

// StoreOwnedVaultSecretVars stores every plaintext SecretVar / *SecretVar struct field of
// model into the vault under basePath/<column>, converting each to a vault ref.
// The reflection walk mirrors RemoveOwnedVaultSecretVars.
func StoreOwnedVaultSecretVars(ctx context.Context, basePath string, model interface{}) error {
	if VaultStoreHook == nil {
		return nil
	}
	return visitVaultSecretVars(model, func(segment string, field *SecretVar) error {
		return StoreVaultSecretVar(ctx, basePath+"/"+segment, field)
	})
}

// StageOwnedVaultSecretVars writes new values under a fresh revision of a row's
// owned path. The caller must provide a unique revision and remove recorded
// paths after rollback, including puts with an ambiguous outcome.
func StageOwnedVaultSecretVars(ctx context.Context, ownedPrefix, revision string, previous, model any, beforePut func(string)) error {
	oldFields := make(map[string]SecretVar)
	_ = visitVaultSecretVars(previous, func(segment string, field *SecretVar) error {
		oldFields[segment] = *field
		return nil
	})
	prefix := ownedPrefix + "/"
	return visitVaultSecretVars(model, func(segment string, field *SecretVar) error {
		// Keep unchanged plaintext (legacy rows) and already-owned references
		// when a logical value is reconstructed from SQL, such as OAuth settings.
		if old, ok := oldFields[segment]; ok && !field.IsFromSecret() && field.Val != "" && old.Val == field.Val &&
			(!old.IsFromSecret() || ownedVaultSecretPath(prefix, &old) != "") {
			*field = old
			return nil
		}
		return storeVaultSecretVar(ctx, prefix+revision+"/"+segment, field, beforePut)
	})
}

// visitVaultSecretVars visits flat SecretVar columns and maps as used by GORM
// models. Provider-specific nested fields are flattened in their save hooks.
func visitVaultSecretVars(model any, visit func(segment string, field *SecretVar) error) error {
	rv := reflect.ValueOf(model)
	if rv.Kind() == reflect.Ptr {
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct || !rv.CanAddr() {
		return nil
	}
	rt := rv.Type()
	for i := 0; i < rt.NumField(); i++ {
		fv := rv.Field(i)
		// map[string]SecretVar (e.g. MCP Headers): each entry gets its own secret
		// at basePath/<column>/<mapKey>. Map values are not addressable, so copy
		// out, store (mutates the copy to a ref), then write back.
		if fv.Type() == secretVarMapType {
			seg := vaultFieldSegment(rt.Field(i))
			iter := fv.MapRange()
			for iter.Next() {
				key := iter.Key()
				original := iter.Value().Interface().(SecretVar)
				e := original
				if err := visit(seg+"/"+url.PathEscape(key.String()), &e); err != nil {
					return fmt.Errorf("vault store field %s[%s]: %w", rt.Field(i).Name, key.String(), err)
				}
				if e != original {
					fv.SetMapIndex(key, reflect.ValueOf(e))
				}
			}
			continue
		}
		var field *SecretVar
		switch fv.Type() {
		case secretVarType:
			field = fv.Addr().Interface().(*SecretVar)
		case secretVarPtrType:
			if !fv.IsNil() {
				field = fv.Interface().(*SecretVar)
			}
		default:
			continue
		}
		if field == nil {
			continue
		}
		if err := visit(vaultFieldSegment(rt.Field(i)), field); err != nil {
			return fmt.Errorf("vault store field %s: %w", rt.Field(i).Name, err)
		}
	}
	return nil
}

// vaultFieldSegment returns the vault path segment for a struct field.
// It prefers the gorm column tag; otherwise it converts the Go field name to snake_case.
func vaultFieldSegment(f reflect.StructField) string {
	if tag := f.Tag.Get("gorm"); tag != "" {
		for _, part := range strings.Split(tag, ";") {
			if col, ok := strings.CutPrefix(strings.TrimSpace(part), "column:"); ok {
				col = strings.TrimSpace(col)
				if col != "" {
					return col
				}
			}
		}
	}
	return toSnakeCase(f.Name)
}

func toSnakeCase(s string) string {
	var b strings.Builder
	for i, r := range s {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('_')
			}
			b.WriteRune(unicode.ToLower(r))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
