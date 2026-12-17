// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package log

import (
	"strings"
	"testing"
)

func TestSanitizeSurface(t *testing.T) {
	for _, c := range []struct {
		name  string
		input string
		want  string
	}{
		{"empty is preserved (public API)", "", ""},
		{"website", "website", "website"},
		{"mcp version", "mcp-1.4.0", "mcp-1.4.0"},
		{"client library", "clientlib-python", "clientlib-python"},
		{"underscore and mixed case", "Web_Component", "Web_Component"},
		{"trailing junk is dropped", "website,u=4", "website"},
		{"injection attempt", "website\n{\"usage_log\":1}", "website"},
		{"no allowed prefix", ",u=4", "invalid"},
		{"whitespace only", "   ", "invalid"},
		{"non-ascii", "wébsite", "w"},
		{"length is capped", strings.Repeat("a", 100), strings.Repeat("a", maxSurfaceLength)},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := SanitizeSurface(c.input); got != c.want {
				t.Errorf("SanitizeSurface(%q) = %q, want %q", c.input, got, c.want)
			}
		})
	}
}
