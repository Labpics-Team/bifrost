package handlers

import (
	"bytes"
	"io/fs"
	"mime"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/valyala/fasthttp"
)

const uiAssetCacheControl = "public, max-age=31536000, immutable"

// uiDevServerAddr is the Vite dev server address; a BIFROST_UI_PORT outside 1-65535 falls back to 3000, as in vite.config.mts.
func uiDevServerAddr() string {
	if port, err := strconv.ParseUint(strings.TrimSpace(os.Getenv("BIFROST_UI_PORT")), 10, 16); err == nil && port != 0 {
		return "localhost:" + strconv.FormatUint(port, 10)
	}
	return "localhost:3000"
}

// ShellRewriter may rewrite the pre-hydration HTML shell before it is served.
//
// It is the seam the enterprise build uses to point the shell's logo at a
// custom asset, so a branded deployment does not flash the Bifrost mark
// for the moment before the bundle boots. OSS leaves it nil and serves the
// embedded document exactly as bundled.
//
// It runs on the request path for every HTML document, so an implementation
// must be cheap and must return data unchanged when it has nothing to do.
type ShellRewriter func(ctx *fasthttp.RequestCtx, data []byte) []byte

// UIHandler handles UI routes.
type UIHandler struct {
	uiContent fs.FS
	// uiDevClient proxies dashboard requests to the local Vite dev server.
	// It is only set when dev mode is enabled (see NewUIHandler); nil otherwise.
	uiDevClient *fasthttp.HostClient
	// uiDevAddr is the host:port uiDevClient dials.
	uiDevAddr string
	// shellRewriter rewrites the pre-hydration shell. nil disables the rewrite
	// entirely, which is the OSS path.
	shellRewriter ShellRewriter
	// basePathShells maps embedded HTML paths to their base-path-adjusted copy; nil without a base path.
	basePathShells map[string][]byte
}

// NewUIHandler creates a new UIHandler instance. shellRewriter may be nil, in
// which case index.html is always served exactly as embedded. basePath is the
// normalized server.base_path ("" at the domain root); when set, every
// embedded HTML document is rewritten for it once, here, and served from
// memory afterwards.
func NewUIHandler(uiContent fs.FS, shellRewriter ShellRewriter, basePath string) *UIHandler {
	h := &UIHandler{
		uiContent:      uiContent,
		shellRewriter:  shellRewriter,
		basePathShells: buildBasePathShells(uiContent, basePath),
	}
	// Only wire the dev-server proxy client when running in dev mode. Timeouts
	// guard against the local Vite server hanging dashboard requests if it is
	// unresponsive, falling back to the embedded UI instead.
	if IsDevMode() {
		h.uiDevAddr = uiDevServerAddr()
		h.uiDevClient = &fasthttp.HostClient{
			Addr:         h.uiDevAddr,
			ReadTimeout:  5 * time.Second,
			WriteTimeout: 5 * time.Second,
		}
	}
	return h
}

// RegisterRoutes registers the UI routes with the provided router.
func (h *UIHandler) RegisterRoutes(router *router.Router, middlewares ...schemas.BifrostHTTPMiddleware) {
	router.GET("/", lib.ChainMiddlewares(h.serveDashboard, middlewares...))
	router.GET("/{filepath:*}", lib.ChainMiddlewares(h.serveDashboard, middlewares...))
}

// serveDashboard serves the dashboard UI.
func (h *UIHandler) serveDashboard(ctx *fasthttp.RequestCtx) {
	// Get the request path
	requestPath := string(ctx.Path())

	// An /api path that reached this catch-all has no handler (for example the
	// logging plugin is not loaded). Answer with a JSON 404 rather than the SPA
	// shell, which clients would parse as HTML.
	if requestPath == "/api" || strings.HasPrefix(requestPath, "/api/") {
		SendError(ctx, fasthttp.StatusNotFound, "Route not found: "+requestPath)
		return
	}

	if IsDevMode() && h.serveDevDashboard(ctx) {
		return
	}

	// Clean the path to prevent directory traversal
	cleanPath := path.Clean(requestPath)

	// Handle .txt files - map from /{page}.txt to /{page}/index.txt
	if strings.HasSuffix(cleanPath, ".txt") {
		// Remove .txt extension and add /index.txt
		basePath := strings.TrimSuffix(cleanPath, ".txt")
		if basePath == "/" || basePath == "" {
			basePath = "/index"
		}
		cleanPath = basePath + "/index.txt"
	}

	// Remove leading slash and add ui prefix
	if cleanPath == "/" {
		cleanPath = "ui/index.html"
	} else {
		cleanPath = "ui" + cleanPath
	}

	// Block hidden directories and files (any path segment starting with .)
	segments := strings.Split(cleanPath, "/")
	for _, segment := range segments {
		if strings.HasPrefix(segment, ".") {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			ctx.SetBodyString("404 - Not found")
			return
		}
	}

	// Block sensitive files
	baseName := filepath.Base(cleanPath)
	sensitiveFiles := []string{"package.json", "package-lock.json"}
	for _, sensitive := range sensitiveFiles {
		if baseName == sensitive {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			ctx.SetBodyString("404 - Not found")
			return
		}
	}

	if h.serveCompressedAsset(ctx, cleanPath) {
		return
	}

	// Check if this is a static asset request (has file extension)
	hasExtension := strings.Contains(filepath.Base(cleanPath), ".")

	// Try to read the file from embedded filesystem
	data, err := fs.ReadFile(h.uiContent, cleanPath)
	if err != nil {

		// If it's a static asset (has extension) and not found, return 404
		if hasExtension {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			ctx.SetBodyString("404 - Static asset not found: " + requestPath)
			return
		}

		// For routes without extensions (SPA routing), try {path}/index.html first
		if !hasExtension {
			indexPath := cleanPath + "/index.html"
			data, err = fs.ReadFile(h.uiContent, indexPath)
			if err == nil {
				cleanPath = indexPath
			} else {
				// If that fails, serve root index.html as fallback
				data, err = fs.ReadFile(h.uiContent, "ui/index.html")
				if err != nil {
					ctx.SetStatusCode(fasthttp.StatusNotFound)
					ctx.SetBodyString("404 - File not found")
					return
				}
				cleanPath = "ui/index.html"
			}
		} else {
			ctx.SetStatusCode(fasthttp.StatusNotFound)
			ctx.SetBodyString("404 - File not found")
			return
		}
	}

	if h.basePathShells != nil {
		if shell, ok := h.basePathShells[cleanPath]; ok {
			data = shell
			if h.shellRewriter != nil {
				// The rewriter may edit its input in place; keep the cached shell intact.
				data = bytes.Clone(shell)
			}
		}
	}

	// Give the build a chance to rewrite the static skeleton before it goes out
	// — see ShellRewriter. nil on OSS, where the embedded bytes are served
	// untouched.
	if h.shellRewriter != nil && filepath.Ext(cleanPath) == ".html" {
		data = h.shellRewriter(ctx, data)
	}

	// Set content type based on file extension
	ext := filepath.Ext(cleanPath)
	ctx.SetContentType(uiContentType(ext))

	// Set cache headers for static assets
	if strings.HasPrefix(cleanPath, "ui/assets/") {
		ctx.Response.Header.Set("Cache-Control", uiAssetCacheControl)
	} else if ext == ".html" {
		ctx.Response.Header.Set("Cache-Control", "no-cache")
	} else {
		ctx.Response.Header.Set("Cache-Control", "public, max-age=3600")
	}

	// Send the file content
	ctx.SetBody(data)
}

func uiContentType(ext string) string {
	if t := mime.TypeByExtension(ext); t != "" {
		return t
	}
	return "application/octet-stream"
}

// The production UI build writes gzip beside the final asset bytes in a
// private subtree. Source and dev builds without that output keep serving identity.
func (h *UIHandler) serveCompressedAsset(ctx *fasthttp.RequestCtx, name string) bool {
	if h.uiDevClient != nil || !strings.HasPrefix(name, "ui/assets/") {
		return false
	}
	ext := filepath.Ext(name)
	if ext != ".js" && ext != ".css" {
		return false
	}
	file, err := h.uiContent.Open("ui/.compressed/" + strings.TrimPrefix(name, "ui/"))
	if err != nil {
		return false
	}
	info, err := file.Stat()
	if err != nil || info.IsDir() {
		_ = file.Close()
		return false
	}

	ctx.Response.Header.Add("Vary", "Accept-Encoding")
	switch uiAssetEncoding(ctx.Request.Header.PeekAll("Accept-Encoding")) {
	case "gzip":
		ctx.Response.Header.Set("Cache-Control", uiAssetCacheControl)
		ctx.Response.Header.SetContentEncoding("gzip")
		ctx.SetContentType(uiContentType(ext))
		ctx.Response.SetBodyStream(file, int(info.Size()))
		return true
	case "":
		_ = file.Close()
		ctx.Response.Header.Set("Cache-Control", "no-store")
		ctx.SetStatusCode(fasthttp.StatusNotAcceptable)
		ctx.SetContentType("text/plain; charset=utf-8")
		ctx.SetBodyString("No acceptable content encoding")
		return true
	}
	_ = file.Close()
	return false
}

var uiEncodingQuality = regexp.MustCompile(`^[01](\.[0-9]{0,3})?$`)

// uiAssetEncoding negotiates the two available representations. Explicit
// entries override the wildcard; identity stays the default without a choice.
// An empty result means the client explicitly refused both representations.
func uiAssetEncoding(fields [][]byte) string {
	gzip, identity, wildcard := -1.0, -1.0, -1.0
	for _, field := range fields {
		for item := range strings.SplitSeq(string(field), ",") {
			coding, params, err := mime.ParseMediaType(strings.TrimSpace(item))
			if err != nil {
				continue
			}
			var slot *float64
			switch coding {
			case "gzip":
				slot = &gzip
			case "identity":
				slot = &identity
			case "*":
				slot = &wildcard
			default:
				continue
			}
			quality := 1.0
			if raw, ok := params["q"]; ok {
				quality, _ = strconv.ParseFloat(raw, 64)
				if !uiEncodingQuality.MatchString(raw) || quality > 1 {
					quality = 0
				}
			}
			if *slot < 0 || quality < *slot {
				*slot = quality
			}
		}
	}
	if gzip < 0 {
		gzip = wildcard
	}
	if gzip > 0 && (identity < 0 || gzip >= identity) {
		return "gzip"
	}
	if identity == 0 || (identity < 0 && wildcard == 0) {
		return ""
	}
	return "identity"
}

// rootAbsoluteRef matches a src/href attribute pointing at a root-absolute path,
// double-quoted, single-quoted or unquoted (the shell's inline "upgrading"
// markup is unquoted), but not a protocol-relative "//host" URL.
var rootAbsoluteRef = regexp.MustCompile(`\b(src|href)=(["']?)/([^/])`)

// openingHeadTag matches <head> with or without attributes, but not <header>.
var openingHeadTag = regexp.MustCompile(`(?i)<head(\s[^>]*)?>`)

// buildBasePathShells returns a copy of every embedded HTML document adjusted
// for basePath, or nil when basePath is empty. Root-absolute src/href
// references get the prefix, and window.__BIFROST_BASE_PATH__ is set at the
// top of <head> so the bundle can resolve chunks, API calls and routes
// against it (see ui/lib/utils/basePath.ts and renderBuiltUrl in
// ui/vite.config.mts). basePath is spliced into HTML attributes and a JS
// string literal unescaped, so only a value lib.NormalizeBasePath returns
// unchanged is used: that limits it to URL-unreserved characters and "/". Any
// other value is refused and the shell is served as embedded.
func buildBasePathShells(uiContent fs.FS, basePath string) map[string][]byte {
	if basePath == "" {
		return nil
	}
	if normalized, err := lib.NormalizeBasePath(basePath); err != nil || normalized != basePath {
		logger.Error("ui: refusing to rewrite the UI shell for non-canonical base path %q", basePath)
		return nil
	}
	shells := make(map[string][]byte)
	_ = fs.WalkDir(uiContent, "ui", func(filePath string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(filePath) != ".html" {
			return nil
		}
		data, readErr := fs.ReadFile(uiContent, filePath)
		if readErr != nil {
			return nil
		}
		shells[filePath] = applyBasePathToShell(data, basePath)
		return nil
	})
	return shells
}

// applyBasePathToShell prefixes root-absolute src/href references in one HTML
// document with basePath and injects the window.__BIFROST_BASE_PATH__ script
// right after the opening <head> tag (or at the start, when there is none).
func applyBasePathToShell(data []byte, basePath string) []byte {
	out := rootAbsoluteRef.ReplaceAll(data, []byte("${1}=${2}"+basePath+"/${3}"))
	script := []byte(`<script>window.__BIFROST_BASE_PATH__="` + basePath + `"</script>`)
	if loc := openingHeadTag.FindIndex(out); loc != nil {
		at := loc[1]
		return append(out[:at:at], append(script, out[at:]...)...)
	}
	return append(script, out...)
}

// serveDevDashboard proxies dashboard requests to the local Vite dev server.
// Restricted to loopback clients: if the dev server happens to be bound to a
// non-loopback address, a remote client must not be able to tunnel to
// Vite-internal endpoints (e.g. /@fs/) via this proxy.
func (h *UIHandler) serveDevDashboard(ctx *fasthttp.RequestCtx) bool {
	if h.uiDevClient == nil {
		return false
	}
	if !ctx.RemoteIP().IsLoopback() {
		return false
	}

	var req fasthttp.Request
	var resp fasthttp.Response
	ctx.Request.CopyTo(&req)
	req.URI().SetScheme("http")
	req.URI().SetHost(h.uiDevAddr)
	req.Header.SetHost(h.uiDevAddr)

	if err := h.uiDevClient.Do(&req, &resp); err != nil {
		// Dev server unreachable (e.g. Vite not running); fall back to the
		// embedded UI by signalling the caller to serve from uiContent.
		return false
	}

	resp.CopyTo(&ctx.Response)
	return true
}
