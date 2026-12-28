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

package httpserver

import (
	"path/filepath"
	"testing"

	pbs "github.com/datacommonsorg/mixer/internal/proto/service"
	"github.com/google/go-cmp/cmp"
	"gopkg.in/yaml.v3"
)

// endpointsTemplate models the relevant fields of esp/endpoints_http.yaml.tmpl for static validation.
type endpointsTemplate struct {
	APIs []struct {
		Name string `yaml:"name"`
	} `yaml:"apis"`
	Backend struct {
		Rules []endpointsBackendRule `yaml:"rules"`
	} `yaml:"backend"`
	Usage struct {
		Rules []endpointsUsageRule `yaml:"rules"`
	} `yaml:"usage"`
}

// endpointsHTTPOverride models overrides_by_request_protocol.http in esp/endpoints_http.yaml.tmpl.
type endpointsHTTPOverride struct {
	Selector        string `yaml:"selector"`
	Address         string `yaml:"address"`
	PathTranslation string `yaml:"path_translation"`
	Protocol        string `yaml:"protocol"`
	Deadline        int    `yaml:"deadline"`
}

// endpointsBackendRule models a backend.rules entry in esp/endpoints_http.yaml.tmpl.
type endpointsBackendRule struct {
	Selector        string `yaml:"selector"`
	Address         string `yaml:"address"`
	PathTranslation string `yaml:"path_translation"`
	Deadline        int    `yaml:"deadline"`
	Overrides       struct {
		HTTP *endpointsHTTPOverride `yaml:"http"`
	} `yaml:"overrides_by_request_protocol"`
}

// endpointsUsageRule models a usage.rules entry in esp/endpoints_http.yaml.tmpl.
type endpointsUsageRule struct {
	Selector               string `yaml:"selector"`
	AllowUnregisteredCalls bool   `yaml:"allow_unregistered_calls"`
}

func TestEndpointsTemplateValid(t *testing.T) {
	repoRoot := findRepoRoot(t)
	raw := mustReadFile(t, filepath.Join(repoRoot, "esp", "endpoints_http.yaml.tmpl"))

	var tmpl endpointsTemplate
	if err := yaml.Unmarshal(raw, &tmpl); err != nil {
		t.Fatalf("yaml.Unmarshal(endpoints_http.yaml.tmpl): %v", err)
	}

	gotAPIs := make([]string, 0, len(tmpl.APIs))
	for _, api := range tmpl.APIs {
		gotAPIs = append(gotAPIs, api.Name)
	}
	if diff := cmp.Diff([]string{"datacommons.MixerHttpProxyService"}, gotAPIs); diff != "" {
		t.Fatalf("apis mismatch (-want +got):\n%s", diff)
	}

	assertValidProxySelectors(t, tmpl.Backend.Rules, tmpl.Usage.Rules)

	wantBackendRules := []endpointsBackendRule{
		newExpectedBackendRule("datacommons.MixerHttpProxyService.HttpProxy", 300),
		newExpectedBackendRule("datacommons.MixerHttpProxyService.VersionProxy", 60),
		newExpectedBackendRule("datacommons.MixerHttpProxyService.ApiProxy", 60),
	}
	if diff := cmp.Diff(wantBackendRules, tmpl.Backend.Rules); diff != "" {
		t.Errorf("backend.rules mismatch (-want +got):\n%s", diff)
	}

	wantUsageRules := []endpointsUsageRule{
		{
			Selector:               "datacommons.MixerHttpProxyService.VersionProxy",
			AllowUnregisteredCalls: true,
		},
	}
	if diff := cmp.Diff(wantUsageRules, tmpl.Usage.Rules); diff != "" {
		t.Errorf("usage.rules mismatch (-want +got):\n%s", diff)
	}
}

// newExpectedBackendRule constructs the expected HTTP/1.1 ESPv2 backend rule for selector.
func newExpectedBackendRule(selector string, deadline int) endpointsBackendRule {
	rule := endpointsBackendRule{
		Selector:        selector,
		Address:         "http://127.0.0.1:12346",
		PathTranslation: "APPEND_PATH_TO_ADDRESS",
		Deadline:        deadline,
	}
	rule.Overrides.HTTP = &endpointsHTTPOverride{
		Selector:        selector,
		Address:         "http://127.0.0.1:12346",
		PathTranslation: "APPEND_PATH_TO_ADDRESS",
		Protocol:        "http/1.1",
		Deadline:        deadline,
	}
	return rule
}

// assertValidProxySelectors verifies every selector in backend and usage rules matches an RPC on MixerHttpProxyService.
func assertValidProxySelectors(t *testing.T, backendRules []endpointsBackendRule, usageRules []endpointsUsageRule) {
	t.Helper()
	valid := make(map[string]bool, len(pbs.MixerHttpProxyService_ServiceDesc.Methods))
	for _, m := range pbs.MixerHttpProxyService_ServiceDesc.Methods {
		valid[pbs.MixerHttpProxyService_ServiceDesc.ServiceName+"."+m.MethodName] = true
	}
	for _, r := range backendRules {
		if !valid[r.Selector] {
			t.Errorf("backend rule selector %q does not match any MixerHttpProxyService RPC", r.Selector)
		}
	}
	for _, r := range usageRules {
		if !valid[r.Selector] {
			t.Errorf("usage rule selector %q does not match any MixerHttpProxyService RPC", r.Selector)
		}
	}
}
