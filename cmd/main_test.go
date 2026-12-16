// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/datacommonsorg/mixer/internal/server/mcp"
	"github.com/google/go-cmp/cmp"
)

func TestMCPServerOptionsGating(t *testing.T) {
	tests := []struct {
		name           string
		defaultVersion string
		enablePreview  bool
		enableV2       bool
		wantRoutes     map[string]string
	}{
		{
			name:           "v2 disabled and preview disabled serves v1 on default and blocks /v2 and /preview",
			defaultVersion: "v2",
			enablePreview:  false,
			enableV2:       false,
			wantRoutes: map[string]string{
				"/":        "v1",
				"/v1":      "v1",
				"/v2":      "404",
				"/preview": "404",
			},
		},
		{
			name:           "v2 disabled and preview enabled serves v2 only at /preview",
			defaultVersion: "v2",
			enablePreview:  true,
			enableV2:       false,
			wantRoutes: map[string]string{
				"/":        "v1",
				"/v1":      "v1",
				"/v2":      "404",
				"/preview": "v2",
			},
		},
		{
			name:           "v2 enabled and preview disabled serves v2 on default and /v2",
			defaultVersion: "v2",
			enablePreview:  false,
			enableV2:       true,
			wantRoutes: map[string]string{
				"/":        "v2",
				"/v1":      "v1",
				"/v2":      "v2",
				"/preview": "404",
			},
		},
		{
			name:           "v2 enabled and preview enabled serves v2 on default, /v2, and /preview",
			defaultVersion: "v2",
			enablePreview:  true,
			enableV2:       true,
			wantRoutes: map[string]string{
				"/":        "v2",
				"/v1":      "v1",
				"/v2":      "v2",
				"/preview": "v2",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := mcpServerOptions("", "", tc.defaultVersion, tc.enablePreview, tc.enableV2)
			srv, err := mcp.NewDcMcpServer(context.Background(), nil, opts)
			if err != nil {
				t.Fatalf("NewDcMcpServer failed: %v", err)
			}
			ts := httptest.NewServer(srv)
			defer ts.Close()

			gotRoutes := make(map[string]string, len(tc.wantRoutes))
			for path := range tc.wantRoutes {
				gotRoutes[path] = fetchMCPHealthVersion(t, ts.Client(), ts.URL+path)
			}
			if diff := cmp.Diff(tc.wantRoutes, gotRoutes); diff != "" {
				t.Errorf("route versions mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// fetchMCPHealthVersion sends a plain GET to url and returns the health JSON version or "404".
func fetchMCPHealthVersion(t *testing.T, client *http.Client, url string) string {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s failed: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return "404"
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200 or 404", url, resp.StatusCode)
	}
	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode health JSON for %s: %v", url, err)
	}
	return body["version"]
}
