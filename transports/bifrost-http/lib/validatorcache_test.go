package lib

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestConfigSchemaCachePreservesOverrideIdentity(t *testing.T) {
	var cache configSchemaCache
	content := []byte(`{"type":"string"}`)
	first, err := cache.compile(content)
	if err != nil {
		t.Fatal(err)
	}
	reused, err := cache.compile(content)
	if err != nil || reused != first {
		t.Fatalf("unchanged schema was not reused: %v", err)
	}

	// Reusing the caller's buffer must not change the identity of the old entry.
	copy(content, `{"type":"number"}`)
	second, err := cache.compile(content)
	if err != nil {
		t.Fatal(err)
	}
	if second == first || second.Validate(float64(1)) != nil || second.Validate("one") == nil {
		t.Fatal("changed override did not replace the compiled schema")
	}
	if err := first.Validate("one"); err != nil {
		t.Fatalf("replacing the cached schema mutated an existing validator: %v", err)
	}
}

func TestValidateConfigSchemaReloadsSchemaSources(t *testing.T) {
	for _, source := range []string{"file", "http"} {
		t.Run(source, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "schema.json")
			writeSchema := func(schema string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(schema), 0600); err != nil {
					t.Fatal(err)
				}
			}
			writeSchema(`{"type":"string"}`)
			location := path
			if source == "http" {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					content, err := os.ReadFile(path)
					if err != nil {
						http.NotFound(w, r)
						return
					}
					_, _ = w.Write(content)
				}))
				t.Cleanup(server.Close)
				location = server.URL
			}
			t.Setenv(ConfigSchemaURLEnv, location)
			if err := ValidateConfigSchema([]byte(`"one"`)); err != nil {
				t.Fatal(err)
			}
			writeSchema(`{"type":"number"}`)
			if err := ValidateConfigSchema([]byte(`1`)); err != nil {
				t.Fatalf("updated source was not loaded: %v", err)
			}
			if err := ValidateConfigSchema([]byte(`"one"`)); err == nil {
				t.Fatal("updated source still accepts the previous type")
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := ValidateConfigSchema([]byte(`1`)); err == nil {
				t.Fatal("cached compilation hid a schema source failure")
			}
		})
	}
}

func TestConfigSchemaCacheDoesNotRetainExternalResources(t *testing.T) {
	for _, keyword := range []string{"$ref", "$schema"} {
		t.Run(keyword, func(t *testing.T) {
			var cache configSchemaCache
			path := filepath.Join(t.TempDir(), "dependency.json")
			if err := os.WriteFile(path, []byte(`{"$schema":"http://json-schema.org/draft-04/schema#"}`), 0600); err != nil {
				t.Fatal(err)
			}
			resourcePath := "/" + strings.TrimPrefix(filepath.ToSlash(path), "/")
			location := (&url.URL{Scheme: "file", Path: resourcePath}).String()
			content := []byte(`{"` + keyword + `":"` + location + `","type":"string"}`)
			updatedDependency := `false`
			if keyword == "$schema" {
				// The external dialect determines whether const is an assertion.
				content = []byte(`{"$schema":"` + location + `","type":"string","const":"another"}`)
				updatedDependency = `{"$schema":"https://json-schema.org/draft/2020-12/schema"}`
			}
			first, err := cache.compile(content)
			if err != nil || first.Validate("one") != nil {
				t.Fatalf("initial external schema did not accept a string: %v", err)
			}
			if cache.compiled != nil {
				t.Fatal("schema with an external dependency was retained")
			}
			if err := os.WriteFile(path, []byte(updatedDependency), 0600); err != nil {
				t.Fatal(err)
			}
			second, err := cache.compile(content)
			if err != nil || second.Validate("one") == nil {
				t.Fatalf("updated external reference was not applied: %v", err)
			}
		})
	}
}

func TestConfigSchemaCacheIncludesResourceLocation(t *testing.T) {
	var cache configSchemaCache
	content := []byte(`{"type":"string"}`)
	dir := filepath.Join(t.TempDir(), "schema#test")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	first, err := cache.compile(content)
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	second, err := cache.compile(content)
	if err != nil {
		t.Fatal(err)
	}
	if first == second || first.Location == second.Location {
		t.Fatal("schema location did not follow the working directory")
	}
}

func TestConfigSchemaCacheConcurrentValidation(t *testing.T) {
	var cache configSchemaCache
	content := []byte(`{"type":"object","properties":{"value":{"type":"integer"}},"required":["value"]}`)
	compiled, err := cache.compile(content)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			reused, err := cache.compile(content)
			if err != nil || reused != compiled {
				t.Errorf("concurrent lookup did not reuse schema: %v", err)
				return
			}
			for i := range 10 {
				if err := reused.Validate(map[string]any{"value": float64(i)}); err != nil {
					t.Errorf("valid instance rejected: %v", err)
				}
				if err := reused.Validate(map[string]any{"value": "invalid"}); err == nil {
					t.Error("invalid instance accepted")
				}
			}
		})
	}
	wg.Wait()
}
