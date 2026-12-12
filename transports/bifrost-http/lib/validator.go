// Package lib provides core functionality for the Bifrost HTTP service.
// This file contains JSON schema validation for config files.
package lib

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	DefaultConfigSchemaURL = "https://www.getbifrost.ai/schema"
	ConfigSchemaURLEnv     = "BIFROST_SCHEMA_URL"
)

const schemaFetchTimeout = 10 * time.Second

// Retain only the last self-contained schema. Sources are still read on every
// validation; the bytes and resource location identify the compiled result.
var cachedConfigSchema configSchemaCache

type configSchemaCache struct {
	mu       sync.Mutex
	location string
	content  []byte
	compiled *jsonschema.Schema
}

// Keep the library's default loader, but do not retain compilations that read
// external resources: their contents can change independently of the root.
type configSchemaLoader struct{ used bool }

func (l *configSchemaLoader) Load(location string) (any, error) {
	l.used = true
	return (jsonschema.FileLoader{}).Load(location)
}

func (cache *configSchemaCache) compile(content []byte) (*jsonschema.Schema, error) {
	location, err := filepath.Abs("config.schema.json")
	if err != nil {
		return nil, fmt.Errorf("failed to add config schema resource: %w", err)
	}
	// Escape URL delimiters in the directory, and keep Windows drive letters
	// in the URL path rather than its host.
	resourcePath := "/" + strings.TrimPrefix(filepath.ToSlash(location), "/")
	location = (&url.URL{Scheme: "file", Path: resourcePath}).String()
	cache.mu.Lock()
	if cache.compiled != nil && cache.location == location && bytes.Equal(cache.content, content) {
		compiled := cache.compiled
		cache.mu.Unlock()
		return compiled, nil
	}
	cache.mu.Unlock()

	// Compile outside the lock so external file I/O cannot block a cached
	// validation. Concurrent cold misses may compile independently.
	schemaDoc, err := jsonschema.UnmarshalJSON(bytes.NewReader(content))
	if err != nil {
		return nil, fmt.Errorf("failed to parse config schema JSON: %w", err)
	}
	c := jsonschema.NewCompiler()
	loader := &configSchemaLoader{}
	c.UseLoader(loader)
	if err := c.AddResource(location, schemaDoc); err != nil {
		return nil, fmt.Errorf("failed to add config schema resource: %w", err)
	}
	compiled, err := c.Compile(location)
	if err != nil {
		return nil, fmt.Errorf("failed to compile config schema: %w", err)
	}
	if !loader.used {
		cache.mu.Lock()
		cache.location, cache.content, cache.compiled = location, bytes.Clone(content), compiled
		cache.mu.Unlock()
	}
	return compiled, nil
}

func configuredConfigSchemaLocation() string {
	return strings.TrimSpace(os.Getenv(ConfigSchemaURLEnv))
}

// loadSchemaFromLocation reads schema bytes from an HTTP(S) URL, a file:// URL,
// or a plain filesystem path.
func loadSchemaFromLocation(location string) ([]byte, error) {
	if strings.HasPrefix(location, "http://") || strings.HasPrefix(location, "https://") {
		client := http.Client{Timeout: schemaFetchTimeout}
		resp, err := client.Get(location)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
			return nil, fmt.Errorf("unexpected HTTP status %d fetching schema", resp.StatusCode)
		}
		return io.ReadAll(resp.Body)
	}
	return os.ReadFile(filePathFromSchemaLocation(location))
}

// filePathFromSchemaLocation converts a file:// URL to a filesystem path,
// honoring the optional localhost host (RFC 8089) and percent-encoding.
// Plain paths are returned unchanged.
func filePathFromSchemaLocation(location string) string {
	if !strings.HasPrefix(location, "file://") {
		return location
	}
	parsed, err := url.Parse(location)
	if err != nil {
		return strings.TrimPrefix(location, "file://")
	}
	if parsed.Opaque != "" {
		return parsed.Opaque
	}
	if parsed.Host != "" && parsed.Host != "localhost" {
		return parsed.Host + parsed.Path
	}
	return parsed.Path
}

func schemaLocationFromConfig(data []byte) string {
	var config map[string]any
	if err := json.Unmarshal(data, &config); err != nil {
		return ""
	}
	schemaLocation, ok := config["$schema"].(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(schemaLocation)
}

// localSchemaCandidates lists paths (relative to CWD) where config.schema.json may be found
// when running from a source checkout. Checked in order before falling back to the remote URL.
var localSchemaCandidates = []string{
	"config.schema.json",            // running from transports/
	"../config.schema.json",         // running from transports/bifrost-http/
	"../../config.schema.json",      // running from transports/bifrost-http/lib/
	"transports/config.schema.json", // running from repo root
}

// tryLoadLocalSchema attempts to read config.schema.json from known local paths.
// Returns nil if none are found.
func tryLoadLocalSchema() []byte {
	for _, p := range localSchemaCandidates {
		data, err := os.ReadFile(p)
		if err == nil {
			return data
		}
	}
	return nil
}

// ValidateConfigSchema validates config data against the JSON schema.
// Returns nil if valid, or a formatted error describing all validation failures.
// An optional schemaOverride can be provided to use a local schema instead of loading from the configured location.
// Schema resolution order: schemaOverride arg, BIFROST_SCHEMA_URL env, the config's
// own non-default $schema value, a local source-checkout copy, the default public URL.
func ValidateConfigSchema(data []byte, schemaOverride ...[]byte) error {
	var configSchemaJSONBytes []byte
	if len(schemaOverride) > 0 && len(schemaOverride[0]) > 0 {
		configSchemaJSONBytes = schemaOverride[0]
	} else {
		schemaLocation := configuredConfigSchemaLocation()
		if schemaLocation == "" {
			if fromConfig := schemaLocationFromConfig(data); fromConfig != "" && fromConfig != DefaultConfigSchemaURL {
				schemaLocation = fromConfig
			}
		}
		if schemaLocation == "" {
			if localSchema := tryLoadLocalSchema(); localSchema != nil {
				// Prefer the local schema file from the source checkout when available.
				// This avoids validating against a potentially stale remote schema.
				configSchemaJSONBytes = localSchema
			} else {
				schemaLocation = DefaultConfigSchemaURL
			}
		}
		if configSchemaJSONBytes == nil {
			var err error
			configSchemaJSONBytes, err = loadSchemaFromLocation(schemaLocation)
			if err != nil {
				return fmt.Errorf("failed to get config schema from %s: %w", schemaLocation, err)
			}
		}
	}
	compiledSchema, err := cachedConfigSchema.compile(configSchemaJSONBytes)
	if err != nil {
		return err
	}
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	err = compiledSchema.Validate(v)
	if err == nil {
		return nil
	}
	// Format validation errors for better readability
	return formatValidationError(err)
}

// formatValidationError converts jsonschema validation errors into user-friendly messages
func formatValidationError(err error) error {
	validationErr, ok := err.(*jsonschema.ValidationError)
	if !ok {
		return err
	}

	// Use the GoString format which provides detailed hierarchical output
	return fmt.Errorf("schema validation failed:\n%s", validationErr.GoString())
}
