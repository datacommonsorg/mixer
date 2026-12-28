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
)

// parityCase defines one differential HTTP request sent to both Envoy and httpserver.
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

// envoyHarness holds a running in-process gRPC server, in-process httpserver, and local Envoy process.
type envoyHarness struct {
	envoyBaseURL   string
	gatewayBaseURL string
	client         *http.Client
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

func TestEnvoyGatewayParity(t *testing.T) {
	envoyBin := findEnvoyBinary()
	if envoyBin == "" {
		t.Skip("envoy binary not found; skipping differential Envoy parity test")
	}

	repoRoot := findRepoRoot(t)
	largeNodeBody := mustReadFile(t, filepath.Join(repoRoot, "tools", "migration_testing", "v2_node_request_with_large_response.json"))
	h := startEnvoyParityHarness(t, envoyBin, repoRoot)

	tests := buildParityCases(largeNodeBody)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			envoyResp := doParityRequest(t, h.client, h.envoyBaseURL, tc)
			gwResp := doParityRequest(t, h.client, h.gatewayBaseURL, tc)

			if envoyResp.status != tc.wantStatus {
				t.Fatalf("envoy status = %d, want %d; body = %s", envoyResp.status, tc.wantStatus, truncateBody(envoyResp.body))
			}
			if gwResp.status != envoyResp.status {
				t.Fatalf("gateway status = %d, envoy status = %d; gw body = %s; envoy body = %s",
					gwResp.status, envoyResp.status, truncateBody(gwResp.body), truncateBody(envoyResp.body))
			}

			if tc.wantStatus < 400 {
				compareResponseBodies(t, tc.compareRawBytes, envoyResp.body, gwResp.body)
				compareMediaTypes(t, envoyResp.headers.Get("Content-Type"), gwResp.headers.Get("Content-Type"))
			} else {
				compareErrorJSONShape(t, envoyResp.body, gwResp.body)
			}

			if tc.checkResponseID {
				if got, want := gwResp.headers.Get("X-Response-Id"), envoyResp.headers.Get("X-Response-Id"); got != want || got == "" {
					t.Errorf("X-Response-Id gateway = %q, envoy = %q", got, want)
				}
			}
			if tc.checkContentDisp {
				if got, want := gwResp.headers.Get("Content-Disposition"), envoyResp.headers.Get("Content-Disposition"); got != want || got == "" {
					t.Errorf("Content-Disposition gateway = %q, envoy = %q", got, want)
				}
			}
		})
	}
}

func BenchmarkEnvoyVsGateway(b *testing.B) {
	envoyBin := findEnvoyBinary()
	if envoyBin == "" {
		b.Skip("envoy binary not found; skipping Envoy vs gateway benchmark")
	}

	repoRoot := findRepoRoot(b)
	largeNodeBody := mustReadFile(b, filepath.Join(repoRoot, "tools", "migration_testing", "v2_node_request_with_large_response.json"))
	h := startEnvoyParityHarness(b, envoyBin, repoRoot)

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

	for _, p := range payloads {
		for _, target := range []struct {
			name    string
			baseURL string
		}{
			{name: "envoy_grpc", baseURL: h.envoyBaseURL},
			{name: "direct_http_gateway", baseURL: h.gatewayBaseURL},
		} {
			b.Run(p.name+"/"+target.name, func(b *testing.B) {
				b.ReportAllocs()
				latencies := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					start := time.Now()
					req, err := http.NewRequest(http.MethodPost, target.baseURL+"/v2/node", bytes.NewReader(p.body))
					if err != nil {
						b.Fatalf("NewRequest() error = %v", err)
					}
					req.Header.Set("Content-Type", "application/json")
					resp, err := h.client.Do(req)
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
			})
		}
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

// startEnvoyParityHarness starts an in-process gRPC server, in-process httpserver, and a
// local Envoy configured from esp/envoy-config.yaml pointing at the test ports.
func startEnvoyParityHarness(tb testing.TB, envoyBin, repoRoot string) *envoyHarness {
	tb.Helper()

	fake := &fakeMixerServer{}
	hc := healthcheck.NewHealthChecker()

	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen gRPC: %v", err)
	}
	grpcSrv := grpc.NewServer()
	pbs.RegisterMixerServer(grpcSrv, fake)
	grpc_health_v1.RegisterHealthServer(grpcSrv, hc)
	go func() { _ = grpcSrv.Serve(grpcLis) }()
	tb.Cleanup(grpcSrv.Stop)

	mcpEcho := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "mcp:"+r.URL.Path)
	})
	httpHandler, err := NewHandler(context.Background(), Options{
		MixerServer:   fake,
		MCPHandler:    mcpEcho,
		HealthChecker: hc,
		EnableCORS:    false,
	})
	if err != nil {
		tb.Fatalf("NewHandler(): %v", err)
	}
	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen HTTP: %v", err)
	}
	httpSrv := &http.Server{Handler: httpHandler}
	go func() { _ = httpSrv.Serve(httpLis) }()
	tb.Cleanup(func() { _ = httpSrv.Close() })

	envoyPort := reserveFreePort(tb)
	tmpDir := tb.TempDir()
	descriptorPath := compileDescriptorSet(tb, repoRoot, tmpDir)
	envoyCfgPath := writeTemplatedEnvoyConfig(
		tb,
		filepath.Join(repoRoot, "esp", "envoy-config.yaml"),
		tmpDir,
		envoyPort,
		grpcLis.Addr().(*net.TCPAddr).Port,
		httpLis.Addr().(*net.TCPAddr).Port,
		descriptorPath,
	)

	envoyCmd := exec.Command(envoyBin, "-c", envoyCfgPath, "--log-level", "error", "--base-id", fmt.Sprintf("%d", envoyPort))
	envoyStderr := &lockedBuffer{}
	envoyCmd.Stderr = envoyStderr
	if err := envoyCmd.Start(); err != nil {
		tb.Fatalf("start envoy: %v", err)
	}
	tb.Cleanup(func() {
		_ = envoyCmd.Process.Kill()
		_ = envoyCmd.Wait()
	})

	envoyBaseURL := fmt.Sprintf("http://127.0.0.1:%d", envoyPort)
	gatewayBaseURL := fmt.Sprintf("http://%s", httpLis.Addr().String())
	client := &http.Client{Timeout: 30 * time.Second}
	waitForEndpointReady(tb, client, envoyBaseURL+"/version", envoyStderr)

	return &envoyHarness{
		envoyBaseURL:   envoyBaseURL,
		gatewayBaseURL: gatewayBaseURL,
		client:         client,
	}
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

// writeTemplatedEnvoyConfig adapts esp/envoy-config.yaml to ephemeral ports and descriptor path.
func writeTemplatedEnvoyConfig(tb testing.TB, srcPath, tmpDir string, envoyPort, grpcPort, httpPort int, descriptorPath string) string {
	tb.Helper()
	raw := string(mustReadFile(tb, srcPath))
	replacer := strings.NewReplacer(
		"port_value: 8081", fmt.Sprintf("port_value: %d", envoyPort),
		"port_value: 12345", fmt.Sprintf("port_value: %d", grpcPort),
		"port_value: 12346", fmt.Sprintf("port_value: %d", httpPort),
		`proto_descriptor: "mixer-grpc.pb"`, fmt.Sprintf("proto_descriptor: %q", descriptorPath),
		"ignore_unknown_query_parameters: true", "ignore_unknown_query_parameters: true\n                      query_param_unescape_plus: true",
		"address: 0.0.0.0", "address: 127.0.0.1",
	)
	outPath := filepath.Join(tmpDir, "envoy-test.yaml")
	if err := os.WriteFile(outPath, []byte(replacer.Replace(raw)), 0o600); err != nil {
		tb.Fatalf("write envoy config: %v", err)
	}
	return outPath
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
func compareResponseBodies(t *testing.T, raw bool, envoyBody, gwBody []byte) {
	t.Helper()
	if raw {
		if diff := cmp.Diff(string(envoyBody), string(gwBody)); diff != "" {
			t.Errorf("raw body mismatch (-envoy +gateway):\n%s", diff)
		}
		return
	}
	var envoyVal, gwVal any
	if err := json.Unmarshal(envoyBody, &envoyVal); err != nil {
		t.Fatalf("unmarshal envoy JSON: %v; body = %s", err, truncateBody(envoyBody))
	}
	if err := json.Unmarshal(gwBody, &gwVal); err != nil {
		t.Fatalf("unmarshal gateway JSON: %v; body = %s", err, truncateBody(gwBody))
	}
	if diff := cmp.Diff(envoyVal, gwVal); diff != "" {
		t.Errorf("JSON body mismatch (-envoy +gateway):\n%s", diff)
	}
}

// compareErrorJSONShape verifies both Envoy and gateway return JSON error payloads with matching code and message fields.
func compareErrorJSONShape(t *testing.T, envoyBody, gwBody []byte) {
	t.Helper()
	var envoyErr, gwErr errorPayload
	if err := json.Unmarshal(envoyBody, &envoyErr); err != nil {
		// Envoy sometimes returns plain-text 400 on malformed JSON; verify gateway still returns JSON error.
		if err2 := json.Unmarshal(gwBody, &gwErr); err2 != nil || gwErr.Code == nil || gwErr.Message == nil {
			t.Errorf("expected gateway JSON error with code and message, got %s", truncateBody(gwBody))
		}
		return
	}
	if err := json.Unmarshal(gwBody, &gwErr); err != nil {
		t.Fatalf("unmarshal gateway error JSON: %v; body = %s", err, truncateBody(gwBody))
	}
	if envoyErr.Code == nil || envoyErr.Message == nil || gwErr.Code == nil || gwErr.Message == nil {
		t.Fatalf("error payload missing code or message: envoy=%s gateway=%s", truncateBody(envoyBody), truncateBody(gwBody))
	}
	if diff := cmp.Diff(envoyErr, gwErr); diff != "" {
		t.Errorf("error JSON mismatch (-envoy +gateway):\n%s", diff)
	}
}

// compareMediaTypes verifies the base MIME type matches (ignoring optional charset params).
func compareMediaTypes(t *testing.T, envoyCT, gwCT string) {
	t.Helper()
	eType, _, err := mime.ParseMediaType(envoyCT)
	if err != nil {
		t.Fatalf("parse envoy Content-Type %q: %v", envoyCT, err)
	}
	gType, _, err := mime.ParseMediaType(gwCT)
	if err != nil {
		t.Fatalf("parse gateway Content-Type %q: %v", gwCT, err)
	}
	if eType != gType {
		t.Errorf("Content-Type media type gateway = %q, envoy = %q", gType, eType)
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
