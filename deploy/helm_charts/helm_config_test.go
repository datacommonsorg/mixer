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

package helmcharts_test

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"gopkg.in/yaml.v3"
)

var (
	cloudDeployEnvs = []string{"dev", "autopush", "staging", "prod"}
	goMemLimitRe    = regexp.MustCompile(`^[0-9]+(B|KiB|MiB|GiB|TiB)$`)
)

func loadYAMLMap(t *testing.T, relPath string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(relPath)
	if err != nil {
		t.Fatalf("reading %s: %v", relPath, err)
	}
	var parsed map[string]any
	if err := yaml.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("unmarshaling %s: %v", relPath, err)
	}
	if parsed == nil {
		t.Fatalf("expected non-empty YAML mapping in %s", relPath)
	}
	return parsed
}

// coalesceTables mimics Helm v3 values merging: nested maps merge recursively
// and explicit nil values delete the key from the base map.
func coalesceTables(base, override map[string]any) map[string]any {
	merged := make(map[string]any, len(base))
	for k, v := range base {
		merged[k] = deepCopyValue(v)
	}
	for k, v := range override {
		if v == nil {
			delete(merged, k)
			continue
		}
		overrideMap, overrideIsMap := v.(map[string]any)
		baseMap, baseIsMap := merged[k].(map[string]any)
		if overrideIsMap && baseIsMap {
			merged[k] = coalesceTables(baseMap, overrideMap)
		} else {
			merged[k] = deepCopyValue(v)
		}
	}
	return merged
}

func deepCopyValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		cp := make(map[string]any, len(val))
		for k, elem := range val {
			cp[k] = deepCopyValue(elem)
		}
		return cp
	case []any:
		cp := make([]any, len(val))
		for i, elem := range val {
			cp[i] = deepCopyValue(elem)
		}
		return cp
	default:
		return val
	}
}

func getSubMap(t *testing.T, m map[string]any, key, ctx string) map[string]any {
	t.Helper()
	raw, ok := m[key]
	if !ok {
		t.Fatalf("%s: missing key %q", ctx, key)
	}
	sub, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("%s: key %q is %T, want map[string]any", ctx, key, raw)
	}
	return sub
}

func getString(m map[string]any, key string) string {
	val, ok := m[key].(string)
	if !ok {
		return ""
	}
	return val
}

func validateServiceGroups(t *testing.T, merged map[string]any, required []string, ctx string) map[string]bool {
	t.Helper()
	groups := getSubMap(t, merged, "serviceGroups", ctx)
	deployed := make(map[string]bool, len(groups))
	for name, rawCfg := range groups {
		if rawCfg == nil {
			continue
		}
		cfg, ok := rawCfg.(map[string]any)
		if !ok {
			t.Errorf("%s: serviceGroups.%s is %T, want map[string]any", ctx, name, rawCfg)
			continue
		}
		deployed[name] = true
		replicas, ok := cfg["replicas"].(int)
		if !ok || replicas <= 0 {
			t.Errorf("%s: serviceGroups.%s.replicas = %v, want positive int", ctx, name, cfg["replicas"])
		}
		if limit, hasLimit := cfg["goMemLimit"]; hasLimit && limit != nil {
			limitStr := fmt.Sprint(limit)
			if !goMemLimitRe.MatchString(limitStr) {
				t.Errorf("%s: serviceGroups.%s.goMemLimit = %q does not match %s", ctx, name, limitStr, goMemLimitRe.String())
			}
		}
	}
	for _, req := range required {
		if !deployed[req] {
			t.Errorf("%s: missing required service group %q", ctx, req)
		}
	}
	return deployed
}

func TestWebsiteMixerEnvConfigs(t *testing.T) {
	// Test: Website bundled Mixer per-environment overrides satisfy Helm and ESP contracts.
	// Situation: Merge mixer/values.yaml with each envs/website_mixer_<env>.yaml file.
	// Expectation: Script metadata, hostProject, serviceName, Redis config, serviceAccount,
	//   dead-key absence, goMemLimit units, and required serviceGroups all validate cleanly.
	base := loadYAMLMap(t, filepath.Join("mixer", "values.yaml"))
	requiredGroups := []string{"svg", "observation", "node", "default"}

	for _, env := range cloudDeployEnvs {
		t.Run(env, func(t *testing.T) {
			envPath := filepath.Join("envs", fmt.Sprintf("website_mixer_%s.yaml", env))
			override := loadYAMLMap(t, envPath)
			merged := coalesceTables(base, override)

			project := getString(override, "project")
			if project == "" {
				t.Fatalf("%s: top-level project must be non-empty", envPath)
			}
			if got := getString(override, "cluster_prefix"); got != "website" {
				t.Errorf("%s: top-level cluster_prefix = %q, want %q", envPath, got, "website")
			}

			mixerCfg := getSubMap(t, merged, "mixer", envPath)
			if got := getString(mixerCfg, "hostProject"); got != project {
				t.Errorf("%s: mixer.hostProject = %q, want %q", envPath, got, project)
			}
			wantServiceName := fmt.Sprintf("website-esp.endpoints.%s.cloud.goog", project)
			if got := getString(mixerCfg, "serviceName"); got != wantServiceName {
				t.Errorf("%s: mixer.serviceName = %q, want %q", envPath, got, wantServiceName)
			}
			if _, exists := mixerCfg["useRedis"]; exists {
				t.Errorf("%s: dead key mixer.useRedis should not be set", envPath)
			}
			if _, exists := mixerCfg["cacheSVFormula"]; exists {
				t.Errorf("%s: dead key mixer.cacheSVFormula should not be set", envPath)
			}

			redisCfg := getSubMap(t, mixerCfg, "redis", envPath)
			if enabled, ok := redisCfg["enabled"].(bool); ok && enabled {
				if getString(redisCfg, "configFile") == "" {
					t.Errorf("%s: mixer.redis.configFile must be non-empty when redis is enabled", envPath)
				}
			}

			saCfg := getSubMap(t, merged, "serviceAccount", envPath)
			if got := getString(saCfg, "name"); got != "website-ksa" {
				t.Errorf("%s: serviceAccount.name = %q, want %q", envPath, got, "website-ksa")
			}

			ingressCfg := getSubMap(t, merged, "ingress", envPath)
			if enabled, ok := ingressCfg["enabled"].(bool); !ok || enabled {
				t.Errorf("%s: ingress.enabled = %v, want false", envPath, ingressCfg["enabled"])
			}

			deployed := validateServiceGroups(t, merged, requiredGroups, envPath)
			if len(deployed) != len(requiredGroups) {
				t.Errorf("%s: deployed serviceGroups = %v, want only %v", envPath, deployed, requiredGroups)
			}
		})
	}
}

func TestStandaloneMixerEnvConfigs(t *testing.T) {
	// Test: Standalone Mixer per-environment overrides satisfy Helm and ESP contracts.
	// Situation: Merge mixer/values.yaml with each envs/mixer_<env>.yaml file.
	// Expectation: Script metadata, hostProject, serviceName, goMemLimit units,
	//   and standard serviceGroups all validate cleanly.
	base := loadYAMLMap(t, filepath.Join("mixer", "values.yaml"))
	requiredGroups := []string{"svg", "recon", "observation", "node", "default"}

	for _, env := range cloudDeployEnvs {
		t.Run(env, func(t *testing.T) {
			envPath := filepath.Join("envs", fmt.Sprintf("mixer_%s.yaml", env))
			override := loadYAMLMap(t, envPath)
			merged := coalesceTables(base, override)

			project := getString(override, "project")
			if project == "" {
				t.Fatalf("%s: top-level project must be non-empty", envPath)
			}
			if got := getString(override, "cluster_prefix"); got != "mixer" {
				t.Errorf("%s: top-level cluster_prefix = %q, want %q", envPath, got, "mixer")
			}

			mixerCfg := getSubMap(t, merged, "mixer", envPath)
			if got := getString(mixerCfg, "hostProject"); got != project {
				t.Errorf("%s: mixer.hostProject = %q, want %q", envPath, got, project)
			}
			if getString(mixerCfg, "serviceName") == "" {
				t.Errorf("%s: mixer.serviceName must be non-empty", envPath)
			}

			validateServiceGroups(t, merged, requiredGroups, envPath)
		})
	}
}
