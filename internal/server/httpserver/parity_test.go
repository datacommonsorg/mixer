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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	pbs "github.com/datacommonsorg/mixer/internal/proto/service"
	"github.com/datacommonsorg/mixer/internal/server/healthcheck"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
	"gopkg.in/yaml.v3"
)

// legacyEnvoyGRPCConfigTemplate mirrors Mixer's pre-migration gRPC-transcoding Envoy
// configuration (with standalone Mixer's query_param_unescape_plus: true setting) so
// differential parity checks and benchmarks keep comparing against the legacy gRPC path.
const legacyEnvoyGRPCConfigTemplate = `
static_resources:
  listeners:
    - name: restlistener
      address:
        socket_address: { address: 127.0.0.1, port_value: 8081 }
      per_connection_buffer_limit_bytes: 1073741824
      filter_chains:
        - filters:
            - name: envoy.filters.network.http_connection_manager
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
                stat_prefix: grpc_json
                codec_type: AUTO
                route_config:
                  name: local_route
                  virtual_hosts:
                    - name: local_service
                      domains: ["*"]
                      routes:
                        - match:
                            prefix: "/mcp"
                          route:
                            cluster: mcp_http_server
                            timeout: 300s
                        - match:
                            prefix: "/"
                          route:
                            cluster: grpcserver
                            timeout: 60s
                http_filters:
                  - name: envoy.filters.http.grpc_json_transcoder
                    typed_config:
                      "@type": type.googleapis.com/envoy.extensions.filters.http.grpc_json_transcoder.v3.GrpcJsonTranscoder
                      proto_descriptor: "mixer-grpc.pb"
                      services: ["datacommons.Mixer"]
                      convert_grpc_status: true
                      print_options:
                        always_print_enums_as_ints: false
                        preserve_proto_field_names: false
                      ignore_unknown_query_parameters: true
                      query_param_unescape_plus: true
                  - name: envoy.filters.http.router
                    typed_config:
                      "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router
  clusters:
    - name: mcp_http_server
      connect_timeout: 60s
      type: logical_dns
      lb_policy: round_robin
      dns_lookup_family: V4_ONLY
      load_assignment:
        cluster_name: mcp_http_server
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: 127.0.0.1
                      port_value: 12346
    - name: grpcserver
      connect_timeout: 60s
      per_connection_buffer_limit_bytes: 1073741824
      type: logical_dns
      lb_policy: round_robin
      dns_lookup_family: V4_ONLY
      http2_protocol_options: {}
      load_assignment:
        cluster_name: grpcserver
        endpoints:
          - lb_endpoints:
              - endpoint:
                  address:
                    socket_address:
                      address: 127.0.0.1
                      port_value: 12345
`

// parityCase defines one differential HTTP request sent across Envoy and httpserver.
type parityCase struct {
	name             string
	method           string
	pathAndQuery     string
	body             []byte
	headers          map[string]string
	wantStatus       int
	compareRawBytes  bool
	checkResponseID  bool
	checkContentDisp bool
}

// envoyHarness holds a running in-process gRPC server, in-process httpserver, legacy
// gRPC-transcoding Envoy, and HTTP pass-through Envoy.
type envoyHarness struct {
	envoyGRPCBaseURL string
	envoyHTTPBaseURL string
	gatewayBaseURL   string
	client           *http.Client
}

// parityResponse captures the HTTP status, headers, and body from a parity request.
type parityResponse struct {
	status  int
	headers http.Header
	body    []byte
}

// errorPayload represents the standard JSON error shape returned by Envoy and grpc-gateway.
type errorPayload struct {
	Code    *int    `json:"code"`
	Message *string `json:"message"`
}

// lockedBuffer is a concurrency-safe bytes.Buffer for capturing subprocess stderr.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p safely under the mutex.
func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String returns the captured bytes safely under the mutex.
func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// harnessOptions selects which Envoy instances to start for a parity test or benchmark.
type harnessOptions struct {
	withGRPCEnvoy bool
	withHTTPEnvoy bool
}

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

func TestEnvoyGatewayParity(t *testing.T) {
	envoyBin := findEnvoyBinary()
	if envoyBin == "" {
		t.Skip("envoy binary not found; skipping differential Envoy parity test")
	}

	repoRoot := findRepoRoot(t)
	largeNodeBody := mustReadFile(t, filepath.Join(repoRoot, "tools", "migration_testing", "v2_node_request_with_large_response.json"))
	h := startEnvoyParityHarness(t, envoyBin, repoRoot, harnessOptions{withGRPCEnvoy: true})

	runDifferentialParitySuite(t, h.client, h.envoyGRPCBaseURL, h.gatewayBaseURL, buildParityCases(largeNodeBody))
}

func TestEnvoyHTTPPassthrough(t *testing.T) {
	envoyBin := findEnvoyBinary()
	if envoyBin == "" {
		t.Skip("envoy binary not found; skipping Envoy HTTP pass-through test")
	}

	repoRoot := findRepoRoot(t)
	largeNodeBody := mustReadFile(t, filepath.Join(repoRoot, "tools", "migration_testing", "v2_node_request_with_large_response.json"))
	h := startEnvoyParityHarness(t, envoyBin, repoRoot, harnessOptions{withHTTPEnvoy: true})

	cases := append(buildParityCases(largeNodeBody), parityCase{
		name:            "GET /healthz via Envoy HTTP pass-through",
		method:          http.MethodGet,
		pathAndQuery:    "/healthz",
		wantStatus:      http.StatusOK,
		compareRawBytes: true,
	})
	runDifferentialParitySuite(t, h.client, h.gatewayBaseURL, h.envoyHTTPBaseURL, cases)
}

func BenchmarkEnvoyVsGateway(b *testing.B) {
	envoyBin := findEnvoyBinary()
	if envoyBin == "" {
		b.Skip("envoy binary not found; skipping Envoy vs gateway benchmark")
	}

	repoRoot := findRepoRoot(b)
	largeNodeBody := mustReadFile(b, filepath.Join(repoRoot, "tools", "migration_testing", "v2_node_request_with_large_response.json"))
	h := startEnvoyParityHarness(b, envoyBin, repoRoot, harnessOptions{withGRPCEnvoy: true, withHTTPEnvoy: true})

	payloads := []struct {
		name string
		body []byte
	}{
		{
			name: "small_v2_node",
			body: []byte(`{"nodes":["geoId/06","geoId/36"],"property":"->name"}`),
		},
		{
			name: "large_v2_node",
			body: largeNodeBody,
		},
	}

	targets := []struct {
		name    string
		baseURL string
	}{
		{name: "envoy_grpc", baseURL: h.envoyGRPCBaseURL},
		{name: "envoy_http_passthrough", baseURL: h.envoyHTTPBaseURL},
		{name: "direct_http_gateway", baseURL: h.gatewayBaseURL},
	}

	for _, p := range payloads {
		for _, target := range targets {
			b.Run(p.name+"/"+target.name, func(b *testing.B) {
				runNodeBenchmark(b, h.client, target.baseURL, p.body)
			})
		}
	}
}

// runNodeBenchmark measures throughput, allocations, and p50/p95 latency for POST /v2/node.
func runNodeBenchmark(b *testing.B, client *http.Client, baseURL string, body []byte) {
	b.Helper()
	b.ReportAllocs()
	latencies := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		req, err := http.NewRequest(http.MethodPost, baseURL+"/v2/node", bytes.NewReader(body))
		if err != nil {
			b.Fatalf("NewRequest() error = %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			b.Fatalf("Do() error = %v", err)
		}
		n, err := io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			b.Fatalf("io.Copy() error = %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		b.SetBytes(n)
		latencies = append(latencies, time.Since(start))
	}
	b.StopTimer()
	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		b.ReportMetric(float64(percentile(latencies, 0.50).Microseconds())/1000.0, "p50_ms")
		b.ReportMetric(float64(percentile(latencies, 0.95).Microseconds())/1000.0, "p95_ms")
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

// runDifferentialParitySuite sends each case to baselineBaseURL and candidateBaseURL and
// verifies identical status codes, payloads, media types, and allowlisted headers.
func runDifferentialParitySuite(t *testing.T, client *http.Client, baselineBaseURL, candidateBaseURL string, cases []parityCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseResp := doParityRequest(t, client, baselineBaseURL, tc)
			candResp := doParityRequest(t, client, candidateBaseURL, tc)

			if baseResp.status != tc.wantStatus {
				t.Fatalf("baseline status = %d, want %d; body = %s", baseResp.status, tc.wantStatus, truncateBody(baseResp.body))
			}
			if candResp.status != baseResp.status {
				t.Fatalf("candidate status = %d, baseline status = %d; candidate body = %s; baseline body = %s",
					candResp.status, baseResp.status, truncateBody(candResp.body), truncateBody(baseResp.body))
			}

			if tc.wantStatus < 400 {
				compareResponseBodies(t, tc.compareRawBytes, baseResp.body, candResp.body)
				if baseCT, candCT := baseResp.headers.Get("Content-Type"), candResp.headers.Get("Content-Type"); baseCT != "" || candCT != "" {
					compareMediaTypes(t, baseCT, candCT)
				}
			} else {
				compareErrorJSONShape(t, baseResp.body, candResp.body)
			}

			if tc.checkResponseID {
				if got, want := candResp.headers.Get("X-Response-Id"), baseResp.headers.Get("X-Response-Id"); got != want || got == "" {
					t.Errorf("X-Response-Id candidate = %q, baseline = %q", got, want)
				}
			}
			if tc.checkContentDisp {
				if got, want := candResp.headers.Get("Content-Disposition"), baseResp.headers.Get("Content-Disposition"); got != want || got == "" {
					t.Errorf("Content-Disposition candidate = %q, baseline = %q", got, want)
				}
			}
		})
	}
}

// buildParityCases returns the full differential request matrix covering V0/V1/V2/V3,
// SDMX, MCP, custom headers, query-param quirks, error codes, and large responses.
func buildParityCases(largeNodeBody []byte) []parityCase {
	return []parityCase{
		{
			name:         "V0 GET /version",
			method:       http.MethodGet,
			pathAndQuery: "/version",
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V0 GET /query",
			method:       http.MethodGet,
			pathAndQuery: "/query?sparql=SELECT+%3Fx+WHERE+%7B%7D",
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V0 POST /query",
			method:       http.MethodPost,
			pathAndQuery: "/query",
			body:         []byte(`{"sparql":"SELECT ?x WHERE {}"}`),
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V0 POST /bulk/stats",
			method:       http.MethodPost,
			pathAndQuery: "/bulk/stats",
			body:         []byte(`{"place":["geoId/06","geoId/36"],"statsVar":"Count_Person"}`),
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V1 GET /v1/bulk/property/values/{direction}",
			method:       http.MethodGet,
			pathAndQuery: "/v1/bulk/property/values/out?nodes=geoId/06&nodes=geoId/36",
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V1 POST /v1/bulk/property/values/{direction}",
			method:       http.MethodPost,
			pathAndQuery: "/v1/bulk/property/values/in",
			body:         []byte(`{"nodes":["country/USA"]}`),
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V1 GET wildcard /v1/internal/page/place/{node=**}",
			method:       http.MethodGet,
			pathAndQuery: "/v1/internal/page/place/geoId/06",
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V1 GET multi-segment wildcard /v1/variable/ancestors/{node=**}",
			method:       http.MethodGet,
			pathAndQuery: "/v1/variable/ancestors/dc/g/Root",
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V1 GET /v1/variable/search with plus unescaping",
			method:       http.MethodGet,
			pathAndQuery: "/v1/variable/search?query=population+count",
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V2 GET /v2/node with unknown query param and custom headers",
			method:       http.MethodGet,
			pathAndQuery: "/v2/node?nodes=geoId/06&nodes=geoId/36&property=->name+label&unknown_param=ignored",
			headers: map[string]string{
				"X-Surface":        "website",
				"X-Remote":         "true",
				"X-Divert-Spanner": "true",
			},
			wantStatus: http.StatusOK,
		},
		{
			name:         "V2 GET /v2/node with percent-encoded slash",
			method:       http.MethodGet,
			pathAndQuery: "/v2/node?nodes=geoId%2F06&property=->name",
			wantStatus:   http.StatusOK,
		},
		{
			name:            "V2 GET /v2/observation nested query params and x-response-id",
			method:          http.MethodGet,
			pathAndQuery:    "/v2/observation?entity.dcids=country/USA&variable.dcids=Count_Person&select=variable&select=entity&select=date",
			wantStatus:      http.StatusOK,
			checkResponseID: true,
		},
		{
			name:            "V2 POST /v2/observation",
			method:          http.MethodPost,
			pathAndQuery:    "/v2/observation",
			body:            []byte(`{"entity":{"dcids":["country/USA"]},"variable":{"dcids":["Count_Person"]},"select":["variable","entity"]}`),
			wantStatus:      http.StatusOK,
			checkResponseID: true,
		},
		{
			name:         "V2 POST /v2/resolve with X-V2Resolve-Index header",
			method:       http.MethodPost,
			pathAndQuery: "/v2/resolve",
			body:         []byte(`{"nodes":["California"],"property":"<-description->dcid"}`),
			headers:      map[string]string{"X-V2Resolve-Index": "multi-entity"},
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V2 POST /v2/event",
			method:       http.MethodPost,
			pathAndQuery: "/v2/event",
			body:         []byte(`{"node":"geoId/06","property":"<-location{typeOf:FireEvent}"}`),
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V2 POST /v2/variable/filter",
			method:       http.MethodPost,
			pathAndQuery: "/v2/variable/filter",
			body:         []byte(`{"entities":["country/USA"],"statVars":[{"dcid":"Count_Person"}]}`),
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V3 GET /v3/node",
			method:       http.MethodGet,
			pathAndQuery: "/v3/node?nodes=country/USA&property=->name",
			wantStatus:   http.StatusOK,
		},
		{
			name:            "V3 POST /v3/observation",
			method:          http.MethodPost,
			pathAndQuery:    "/v3/observation",
			body:            []byte(`{"entity":{"dcids":["country/USA"]},"variable":{"dcids":["Count_Person"]},"select":["date"]}`),
			wantStatus:      http.StatusOK,
			checkResponseID: true,
		},
		{
			name:         "V3 POST /v3/resolve",
			method:       http.MethodPost,
			pathAndQuery: "/v3/resolve",
			body:         []byte(`{"nodes":["New York"],"property":"<-description->dcid"}`),
			wantStatus:   http.StatusOK,
		},
		{
			name:         "V3 GET /v3/node_search",
			method:       http.MethodGet,
			pathAndQuery: "/v3/node_search?query=median+income",
			wantStatus:   http.StatusOK,
		},
		{
			name:             "SDMX GET /sdmx/v3/data/{tail=**}",
			method:           http.MethodGet,
			pathAndQuery:     "/sdmx/v3/data/dataflow/DC/all/latest?c[TIME_PERIOD]=ge:2020",
			headers:          map[string]string{"Accept": "application/vnd.sdmx.data+csv", "X-Log-SDMX": "true"},
			wantStatus:       http.StatusOK,
			compareRawBytes:  true,
			checkContentDisp: true,
		},
		{
			name:             "SDMX GET /sdmx/v3/data bare",
			method:           http.MethodGet,
			pathAndQuery:     "/sdmx/v3/data",
			wantStatus:       http.StatusOK,
			compareRawBytes:  true,
			checkContentDisp: true,
		},
		{
			name:            "SDMX GET /sdmx/v3/availability/{tail=**}",
			method:          http.MethodGet,
			pathAndQuery:    "/sdmx/v3/availability/dataflow/DC/all/latest",
			wantStatus:      http.StatusOK,
			compareRawBytes: true,
		},
		{
			name:            "MCP GET /mcp/tools",
			method:          http.MethodGet,
			pathAndQuery:    "/mcp/tools",
			wantStatus:      http.StatusOK,
			compareRawBytes: true,
		},
		{
			name:         "Unknown POST JSON field ignored matching Envoy",
			method:       http.MethodPost,
			pathAndQuery: "/v2/node",
			body:         []byte(`{"nodes":["geoId/06"],"property":"->name","bogusField":true}`),
			wantStatus:   http.StatusOK,
		},
		{
			name:         "gRPC InvalidArgument maps to 400",
			method:       http.MethodPost,
			pathAndQuery: "/v2/node",
			body:         []byte(`{"nodes":["geoId/06"],"property":"trigger_invalid"}`),
			wantStatus:   http.StatusBadRequest,
		},
		{
			name:         "gRPC NotFound maps to 404",
			method:       http.MethodPost,
			pathAndQuery: "/v2/node",
			body:         []byte(`{"nodes":["geoId/06"],"property":"trigger_not_found"}`),
			wantStatus:   http.StatusNotFound,
		},
		{
			name:         "gRPC Unimplemented maps to 501",
			method:       http.MethodPost,
			pathAndQuery: "/v2/node",
			body:         []byte(`{"nodes":["geoId/06"],"property":"trigger_unimplemented"}`),
			wantStatus:   http.StatusNotImplemented,
		},
		{
			name:         "gRPC Internal maps to 500",
			method:       http.MethodPost,
			pathAndQuery: "/v2/node",
			body:         []byte(`{"nodes":["geoId/06"],"property":"trigger_internal"}`),
			wantStatus:   http.StatusInternalServerError,
		},
		{
			name:         "gRPC DeadlineExceeded maps to 504",
			method:       http.MethodPost,
			pathAndQuery: "/v2/node",
			body:         []byte(`{"nodes":["geoId/06"],"property":"trigger_deadline"}`),
			wantStatus:   http.StatusGatewayTimeout,
		},
		{
			name:         "Large POST /v2/node payload parity",
			method:       http.MethodPost,
			pathAndQuery: "/v2/node",
			body:         largeNodeBody,
			wantStatus:   http.StatusOK,
		},
	}
}

// startEnvoyParityHarness starts the in-process httpserver and only the Envoy/gRPC
// components requested in opts.
func startEnvoyParityHarness(tb testing.TB, envoyBin, repoRoot string, opts harnessOptions) *envoyHarness {
	tb.Helper()

	fake := &fakeMixerServer{}
	hc := healthcheck.NewHealthChecker()
	httpPort, gatewayBaseURL := startGatewayServer(tb, fake, hc)
	client := &http.Client{Timeout: 30 * time.Second}
	tmpDir := tb.TempDir()

	var envoyGRPCBaseURL string
	if opts.withGRPCEnvoy {
		grpcPort := startFakeGRPCServer(tb, fake, hc)
		envoyGRPCBaseURL = startGRPCEnvoy(tb, envoyBin, repoRoot, tmpDir, client, grpcPort, httpPort)
	}

	var envoyHTTPBaseURL string
	if opts.withHTTPEnvoy {
		envoyHTTPBaseURL = startHTTPEnvoy(tb, envoyBin, repoRoot, tmpDir, client, httpPort)
	}

	return &envoyHarness{
		envoyGRPCBaseURL: envoyGRPCBaseURL,
		envoyHTTPBaseURL: envoyHTTPBaseURL,
		gatewayBaseURL:   gatewayBaseURL,
		client:           client,
	}
}

// startFakeGRPCServer launches an in-process gRPC server for fake and registers cleanup.
func startFakeGRPCServer(tb testing.TB, fake pbs.MixerServer, hc *healthcheck.HealthChecker) int {
	tb.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen gRPC: %v", err)
	}
	srv := grpc.NewServer()
	pbs.RegisterMixerServer(srv, fake)
	grpc_health_v1.RegisterHealthServer(srv, hc)
	go func() { _ = srv.Serve(lis) }()
	tb.Cleanup(srv.Stop)
	return lis.Addr().(*net.TCPAddr).Port
}

// startGatewayServer launches an in-process httpserver for fake and registers cleanup.
func startGatewayServer(tb testing.TB, fake pbs.MixerServer, hc *healthcheck.HealthChecker) (int, string) {
	tb.Helper()
	mcpEcho := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "mcp:"+r.URL.Path)
	})
	handler, err := NewHandler(context.Background(), Options{
		MixerServer:   fake,
		MCPHandler:    mcpEcho,
		HealthChecker: hc,
		EnableCORS:    false,
	})
	if err != nil {
		tb.Fatalf("NewHandler(): %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen HTTP: %v", err)
	}
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(lis) }()
	tb.Cleanup(func() { _ = srv.Close() })
	return lis.Addr().(*net.TCPAddr).Port, fmt.Sprintf("http://%s", lis.Addr().String())
}

// startGRPCEnvoy compiles a fresh descriptor set and launches Envoy with the legacy gRPC transcoder config.
func startGRPCEnvoy(tb testing.TB, envoyBin, repoRoot, tmpDir string, client *http.Client, grpcPort, httpPort int) string {
	tb.Helper()
	descriptorPath := compileDescriptorSet(tb, repoRoot, tmpDir)
	cfgPath, envoyPort := writeTemplatedEnvoyConfig(
		tb,
		legacyEnvoyGRPCConfigTemplate,
		filepath.Join(tmpDir, "envoy-grpc.yaml"),
		grpcPort,
		httpPort,
		descriptorPath,
	)
	return startEnvoyProcess(tb, envoyBin, client, cfgPath, envoyPort)
}

// startHTTPEnvoy launches Envoy with esp/envoy-config.yaml forwarding HTTP to httpPort.
func startHTTPEnvoy(tb testing.TB, envoyBin, repoRoot, tmpDir string, client *http.Client, httpPort int) string {
	tb.Helper()
	passthroughRaw := string(mustReadFile(tb, filepath.Join(repoRoot, "esp", "envoy-config.yaml")))
	cfgPath, envoyPort := writeTemplatedEnvoyConfig(
		tb,
		passthroughRaw,
		filepath.Join(tmpDir, "envoy-http.yaml"),
		0,
		httpPort,
		"",
	)
	return startEnvoyProcess(tb, envoyBin, client, cfgPath, envoyPort)
}

// startEnvoyProcess launches Envoy with cfgPath, registers cleanup, and waits for /version 200.
func startEnvoyProcess(tb testing.TB, envoyBin string, client *http.Client, cfgPath string, envoyPort int) string {
	tb.Helper()
	cmd := exec.Command(envoyBin, "-c", cfgPath, "--log-level", "error", "--base-id", fmt.Sprintf("%d", envoyPort))
	stderr := &lockedBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		tb.Fatalf("start envoy (%s): %v", cfgPath, err)
	}
	tb.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", envoyPort)
	waitForEndpointReady(tb, client, baseURL+"/version", stderr)
	return baseURL
}

// compileDescriptorSet compiles proto/ into a fresh FileDescriptorSet in tmpDir
// so parity tests never depend on a stale untracked mixer-grpc.pb file.
func compileDescriptorSet(tb testing.TB, repoRoot, tmpDir string) string {
	tb.Helper()
	outPath := filepath.Join(tmpDir, "mixer-grpc.pb")
	protoFiles, err := collectProtoFiles(filepath.Join(repoRoot, "proto"))
	if err != nil {
		tb.Fatalf("collect proto files: %v", err)
	}
	args := append([]string{
		"--proto_path=" + filepath.Join(repoRoot, "proto"),
		"--include_imports",
		"--include_source_info",
		"--experimental_allow_proto3_optional",
		"--descriptor_set_out=" + outPath,
	}, protoFiles...)
	cmd := exec.Command("protoc", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		tb.Fatalf("protoc descriptor set failed: %v\n%s", err, string(out))
	}
	return outPath
}

// collectProtoFiles returns all .proto paths beneath root.
func collectProtoFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".proto") {
			files = append(files, p)
		}
		return nil
	})
	return files, err
}

// writeTemplatedEnvoyConfig adapts an Envoy YAML template to ephemeral localhost ports
// and returns the written file path along with the reserved Envoy listener port.
func writeTemplatedEnvoyConfig(tb testing.TB, rawTemplate, outPath string, grpcPort, httpPort int, descriptorPath string) (string, int) {
	tb.Helper()
	envoyPort := reserveFreePort(tb)
	replacer := strings.NewReplacer(
		"port_value: 8081", fmt.Sprintf("port_value: %d", envoyPort),
		"port_value: 12345", fmt.Sprintf("port_value: %d", grpcPort),
		"port_value: 12346", fmt.Sprintf("port_value: %d", httpPort),
		`proto_descriptor: "mixer-grpc.pb"`, fmt.Sprintf("proto_descriptor: %q", descriptorPath),
		"address: 0.0.0.0", "address: 127.0.0.1",
	)
	if err := os.WriteFile(outPath, []byte(replacer.Replace(rawTemplate)), 0o600); err != nil {
		tb.Fatalf("write envoy config %s: %v", outPath, err)
	}
	return outPath, envoyPort
}

// reserveFreePort finds an available localhost TCP port for Envoy to bind.
func reserveFreePort(tb testing.TB) int {
	tb.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("reserveFreePort: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return port
}

// waitForEndpointReady polls url until it returns HTTP 200 or times out.
func waitForEndpointReady(tb testing.TB, client *http.Client, url string, stderr *lockedBuffer) {
	tb.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	tb.Fatalf("envoy failed to become ready at %s; stderr:\n%s", url, stderr.String())
}

// doParityRequest executes tc against baseURL and reads the full response.
func doParityRequest(t *testing.T, client *http.Client, baseURL string, tc parityCase) parityResponse {
	t.Helper()
	var bodyReader io.Reader
	if tc.body != nil {
		bodyReader = bytes.NewReader(tc.body)
	}
	req, err := http.NewRequest(tc.method, baseURL+tc.pathAndQuery, bodyReader)
	if err != nil {
		t.Fatalf("NewRequest(%s): %v", tc.pathAndQuery, err)
	}
	if tc.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range tc.headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do(%s%s): %v", baseURL, tc.pathAndQuery, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return parityResponse{
		status:  resp.StatusCode,
		headers: resp.Header.Clone(),
		body:    data,
	}
}

// compareResponseBodies compares raw bytes or semantically unmarshaled JSON.
func compareResponseBodies(t *testing.T, raw bool, baseBody, candBody []byte) {
	t.Helper()
	if raw {
		if diff := cmp.Diff(string(baseBody), string(candBody)); diff != "" {
			t.Errorf("raw body mismatch (-baseline +candidate):\n%s", diff)
		}
		return
	}
	var baseVal, candVal any
	if err := json.Unmarshal(baseBody, &baseVal); err != nil {
		t.Fatalf("unmarshal baseline JSON: %v; body = %s", err, truncateBody(baseBody))
	}
	if err := json.Unmarshal(candBody, &candVal); err != nil {
		t.Fatalf("unmarshal candidate JSON: %v; body = %s", err, truncateBody(candBody))
	}
	if diff := cmp.Diff(baseVal, candVal); diff != "" {
		t.Errorf("JSON body mismatch (-baseline +candidate):\n%s", diff)
	}
}

// compareErrorJSONShape verifies both endpoints return JSON error payloads with matching code and message fields.
func compareErrorJSONShape(t *testing.T, baseBody, candBody []byte) {
	t.Helper()
	var baseErr, candErr errorPayload
	if err := json.Unmarshal(baseBody, &baseErr); err != nil {
		if err2 := json.Unmarshal(candBody, &candErr); err2 != nil || candErr.Code == nil || candErr.Message == nil {
			t.Errorf("expected candidate JSON error with code and message, got %s", truncateBody(candBody))
		}
		return
	}
	if err := json.Unmarshal(candBody, &candErr); err != nil {
		t.Fatalf("unmarshal candidate error JSON: %v; body = %s", err, truncateBody(candBody))
	}
	if baseErr.Code == nil || baseErr.Message == nil || candErr.Code == nil || candErr.Message == nil {
		t.Fatalf("error payload missing code or message: baseline=%s candidate=%s", truncateBody(baseBody), truncateBody(candBody))
	}
	if diff := cmp.Diff(baseErr, candErr); diff != "" {
		t.Errorf("error JSON mismatch (-baseline +candidate):\n%s", diff)
	}
}

// compareMediaTypes verifies the base MIME type matches (ignoring optional charset params).
func compareMediaTypes(t *testing.T, baseCT, candCT string) {
	t.Helper()
	bType, _, err := mime.ParseMediaType(baseCT)
	if err != nil {
		t.Fatalf("parse baseline Content-Type %q: %v", baseCT, err)
	}
	cType, _, err := mime.ParseMediaType(candCT)
	if err != nil {
		t.Fatalf("parse candidate Content-Type %q: %v", candCT, err)
	}
	if bType != cType {
		t.Errorf("Content-Type media type candidate = %q, baseline = %q", cType, bType)
	}
}

// findEnvoyBinary returns the local envoy executable path if available.
func findEnvoyBinary() string {
	if p, err := exec.LookPath("envoy"); err == nil {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	candidate := filepath.Join(home, ".local", "bin", "envoy")
	if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
		return candidate
	}
	return ""
}

// findRepoRoot returns the absolute path to the repository root.
func findRepoRoot(tb testing.TB) string {
	tb.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		tb.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", ".."))
}

// mustReadFile reads path or fails the test.
func mustReadFile(tb testing.TB, path string) []byte {
	tb.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		tb.Fatalf("read %s: %v", path, err)
	}
	return data
}

// truncateBody limits diagnostic output for large bodies.
func truncateBody(b []byte) string {
	const limit = 500
	if len(b) <= limit {
		return string(b)
	}
	return string(b[:limit]) + "...(truncated)"
}

// percentile returns the p-th percentile duration from a sorted slice.
func percentile(sorted []time.Duration, p float64) time.Duration {
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
