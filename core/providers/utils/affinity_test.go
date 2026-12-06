package utils

import "testing"

func TestIsStoredResourceURI(t *testing.T) {
	for _, tc := range []struct {
		uri  string
		want bool
	}{
		{"asset://private-image", true},
		{"gs://bucket/image.png", true},
		{"s3://bucket/image.png", true},
		{"files/private-image", true},
		{"https://generativelanguage.googleapis.com/v1beta/files/private-image", true},
		{"https://example.com/asset://image.png", false},
		{"data:image/png;base64,asset://not-a-resource", false},
		{"", false},
	} {
		t.Run(tc.uri, func(t *testing.T) {
			if got := IsStoredResourceURI(tc.uri); got != tc.want {
				t.Fatalf("IsStoredResourceURI(%q) = %t, want %t", tc.uri, got, tc.want)
			}
		})
	}
}
