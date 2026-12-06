package utils

import "strings"

// IsStoredResourceURI reports whether a URI names credential-scoped stored data.
// Public URLs and inline bytes carry no such requirement.
// Cloud storage URIs likewise depend on the serving credential's access.
func IsStoredResourceURI(uri string) bool {
	if strings.HasPrefix(uri, "gs://") || strings.HasPrefix(uri, "s3://") || strings.HasPrefix(uri, "asset://") || strings.HasPrefix(uri, "files/") {
		return true
	}
	var rest string
	if strings.HasPrefix(uri, "https://") {
		rest = uri[len("https://"):]
	} else if strings.HasPrefix(uri, "http://") {
		rest = uri[len("http://"):]
	} else {
		// In particular, do not scan an inline data URI's encoded payload.
		return false
	}
	host, path, _ := strings.Cut(rest, "/")
	if !strings.EqualFold(host, "generativelanguage.googleapis.com") {
		return false
	}
	_, resource, _ := strings.Cut(path, "/") // API version, then resource name.
	return strings.HasPrefix(resource, "files/")
}
