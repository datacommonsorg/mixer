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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/datacommonsorg/mixer/internal/server/healthcheck"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewServerValidationAndTimeouts(t *testing.T) {
	tests := []struct {
		name             string
		opts             Options
		wantErr          bool
		wantWriteTimeout time.Duration
	}{
		{
			name:    "missing MixerServer fails",
			opts:    Options{Port: 12346},
			wantErr: true,
		},
		{
			name:             "default timeouts applied",
			opts:             Options{Port: 12346, MixerServer: &fakeMixerServer{}},
			wantWriteTimeout: 310 * time.Second,
		},
		{
			name: "custom MCP timeout extends WriteTimeout",
			opts: Options{
				Port:        12346,
				MixerServer: &fakeMixerServer{},
				MCPTimeout:  45 * time.Second,
			},
			wantWriteTimeout: 70 * time.Second,
		},
		{
			name: "DefaultTimeout larger than MCPTimeout governs WriteTimeout",
			opts: Options{
				Port:           12346,
				MixerServer:    &fakeMixerServer{},
				DefaultTimeout: 90 * time.Second,
				MCPTimeout:     30 * time.Second,
			},
			wantWriteTimeout: 100 * time.Second,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := NewServer(context.Background(), tc.opts)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("NewServer() error = nil, want non-nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("NewServer() error = %v", err)
			}
			if srv.WriteTimeout != tc.wantWriteTimeout {
				t.Errorf("WriteTimeout = %v, want %v", srv.WriteTimeout, tc.wantWriteTimeout)
			}
			if srv.ReadTimeout != readTimeout {
				t.Errorf("ReadTimeout = %v, want %v", srv.ReadTimeout, readTimeout)
			}
		})
	}
}

func TestIncomingAndOutgoingHeaders(t *testing.T) {
	fake := &fakeMixerServer{}
	handler, err := NewHandler(context.Background(), Options{
		MixerServer:   fake,
		HealthChecker: healthcheck.NewHealthChecker(),
	})
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}

	tests := []struct {
		name               string
		method             string
		target             string
		reqHeaders         map[string]string
		wantMetadata       map[string]string
		wantAbsentMetadata []string
		wantRespHeaders    map[string]string
		wantAbsentHeaders  []string
		wantGatewayMethod  string
		wantStatus         int
	}{
		{
			name:   "custom x-* headers and auto original URI forwarded on V2Node",
			method: http.MethodGet,
			target: "http://example.com/v2/node?nodes=geoId/06&property=->name",
			reqHeaders: map[string]string{
				"X-Surface":                     "website",
				"X-Remote":                      "true",
				"X-Skip-Cache":                  "true",
				"X-Log-SQL":                     "true",
				"X-Log-SDMX":                    "true",
				"X-V2Resolve-Index":             "multi-entity",
				"X-V2Resolve-Indicator-Spanner": "true",
				"X-Divert-Spanner":              "true",
				"Accept":                        "application/json",
			},
			wantMetadata: map[string]string{
				"x-surface":                     "website",
				"x-remote":                      "true",
				"x-skip-cache":                  "true",
				"x-log-sql":                     "true",
				"x-log-sdmx":                    "true",
				"x-v2resolve-index":             "multi-entity",
				"x-v2resolve-indicator-spanner": "true",
				"x-divert-spanner":              "true",
				"x-dc-original-uri":             "/v2/node?nodes=geoId/06&property=->name",
				"accept":                        "application/json",
			},
			wantGatewayMethod: "/datacommons.Mixer/V2Node",
			wantStatus:        http.StatusOK,
		},
		{
			name:   "x-response-id forwarded without Grpc-Metadata leakage",
			method: http.MethodGet,
			target: "http://example.com/v2/observation?entity.dcids=country/USA&variable.dcids=Count_Person",
			wantRespHeaders: map[string]string{
				"X-Response-Id": testResponseID,
			},
			wantAbsentHeaders: []string{
				"Grpc-Metadata-X-Response-Id",
				"Grpc-Metadata-X-Internal-Secret",
				"X-Internal-Secret",
				"Access-Control-Allow-Origin",
			},
			wantGatewayMethod: "/datacommons.Mixer/V2Observation",
			wantStatus:        http.StatusOK,
		},
		{
			name:   "explicit x-envoy-original-path preserved without duplicate x-dc-original-uri",
			method: http.MethodGet,
			target: "http://example.com/sdmx/v3/availability/dataflow/DC/all",
			reqHeaders: map[string]string{
				"X-Envoy-Original-Path": "/sdmx/v3/availability/dataflow/DC/all?c[TIME]=2020",
			},
			wantMetadata: map[string]string{
				"x-envoy-original-path": "/sdmx/v3/availability/dataflow/DC/all?c[TIME]=2020",
			},
			wantAbsentMetadata: []string{
				"x-dc-original-uri",
			},
			wantGatewayMethod: "/datacommons.Mixer/V3SdmxAvailability",
			wantStatus:        http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, nil)
			for k, v := range tc.reqHeaders {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			md := fake.snapshotMetadata()
			for k, want := range tc.wantMetadata {
				vals := md.Get(k)
				if len(vals) == 0 || vals[0] != want {
					t.Errorf("metadata[%q] = %v, want [%q]", k, vals, want)
				}
			}
			for _, absent := range tc.wantAbsentMetadata {
				if vals := md.Get(absent); len(vals) != 0 {
					t.Errorf("metadata[%q] = %v, want absent", absent, vals)
				}
			}
			for k, want := range tc.wantRespHeaders {
				if got := rec.Header().Get(k); got != want {
					t.Errorf("response header %q = %q, want %q", k, got, want)
				}
			}
			for _, absent := range tc.wantAbsentHeaders {
				if got := rec.Header().Get(absent); got != "" {
					t.Errorf("response header %q = %q, want absent", absent, got)
				}
			}
			if got := fake.snapshotGatewayMethod(); got != tc.wantGatewayMethod {
				t.Errorf("RPCMethod = %q, want %q", got, tc.wantGatewayMethod)
			}
		})
	}
}

func TestSDMXHandlers(t *testing.T) {
	tests := []struct {
		name              string
		fake              *fakeMixerServer
		method            string
		target            string
		contentType       string
		wantStatus        int
		wantContentType   string
		wantContentDisp   string
		wantBody          string
		wantBodySubstr    string
		wantGatewayMethod string
	}{
		{
			name:              "V3SdmxAvailability returns raw HttpBody bytes",
			fake:              &fakeMixerServer{},
			method:            http.MethodGet,
			target:            "http://example.com/sdmx/v3/availability/dataflow/DC/all/latest",
			wantStatus:        http.StatusOK,
			wantContentType:   "application/vnd.sdmx.structure+json; version=2.0.0",
			wantBody:          `{"tail":"dataflow/DC/all/latest","hasOriginalURI":true}`,
			wantGatewayMethod: "/datacommons.Mixer/V3SdmxAvailability",
		},
		{
			name: "V3SdmxData multi-chunk stream writes raw bytes without extra newlines",
			fake: &fakeMixerServer{
				sdmxChunks:      [][]byte{[]byte("COL1,COL2\n"), []byte("a,1\n"), []byte("b,2\n")},
				sdmxContentDisp: `attachment; filename="multi.csv"`,
			},
			method:            http.MethodGet,
			target:            "http://example.com/sdmx/v3/data/dataflow/DC/all/latest",
			wantStatus:        http.StatusOK,
			wantContentType:   "application/vnd.sdmx.data+csv; version=2.0.0",
			wantContentDisp:   `attachment; filename="multi.csv"`,
			wantBody:          "COL1,COL2\na,1\nb,2\n",
			wantGatewayMethod: "/datacommons.Mixer/V3SdmxData",
		},
		{
			name: "V3SdmxData post-write error does not append JSON error to partial CSV",
			fake: &fakeMixerServer{
				sdmxChunks:         [][]byte{[]byte("COL1,COL2\n")},
				sdmxPostWriteError: status.Error(codes.Internal, "stream broke"),
			},
			method:            http.MethodGet,
			target:            "http://example.com/sdmx/v3/data/dataflow/DC",
			wantStatus:        http.StatusOK,
			wantContentType:   "application/vnd.sdmx.data+csv; version=2.0.0",
			wantBody:          "COL1,COL2\n",
			wantGatewayMethod: "/datacommons.Mixer/V3SdmxData",
		},
		{
			name:              "V3SdmxData bare path without tail",
			fake:              &fakeMixerServer{},
			method:            http.MethodGet,
			target:            "http://example.com/sdmx/v3/data",
			wantStatus:        http.StatusOK,
			wantContentType:   "application/vnd.sdmx.data+csv; version=2.0.0",
			wantContentDisp:   `attachment; filename="sdmx.csv"`,
			wantBody:          "DATAFLOW,TAIL,ACCEPT,LOG\nDC,,,\n",
			wantGatewayMethod: "/datacommons.Mixer/V3SdmxData",
		},
		{
			name: "V3SdmxData pre-write error maps via grpc-gateway error handler",
			fake: &fakeMixerServer{
				sdmxError: status.Error(codes.Unimplemented, "SDMX API is not enabled"),
			},
			method:            http.MethodGet,
			target:            "http://example.com/sdmx/v3/data/dataflow/DC",
			wantStatus:        http.StatusNotImplemented,
			wantBodySubstr:    "SDMX API is not enabled",
			wantGatewayMethod: "/datacommons.Mixer/V3SdmxData",
		},
		{
			name:       "V3SdmxData rejects POST with 405",
			fake:       &fakeMixerServer{},
			method:     http.MethodPost,
			target:     "http://example.com/sdmx/v3/data/dataflow/DC",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:        "GET-only route rejects form POST fallback with 405",
			fake:        &fakeMixerServer{},
			method:      http.MethodPost,
			target:      "http://example.com/version",
			contentType: "application/x-www-form-urlencoded",
			wantStatus:  http.StatusMethodNotAllowed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, err := NewHandler(context.Background(), Options{MixerServer: tc.fake})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			req := httptest.NewRequest(tc.method, tc.target, nil)
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantContentType != "" {
				if got := rec.Header().Get("Content-Type"); got != tc.wantContentType {
					t.Errorf("Content-Type = %q, want %q", got, tc.wantContentType)
				}
			}
			if tc.wantContentDisp != "" {
				if got := rec.Header().Get("Content-Disposition"); got != tc.wantContentDisp {
					t.Errorf("Content-Disposition = %q, want %q", got, tc.wantContentDisp)
				}
			}
			if tc.wantBody != "" {
				if diff := cmp.Diff(tc.wantBody, rec.Body.String()); diff != "" {
					t.Errorf("body mismatch (-want +got):\n%s", diff)
				}
			}
			if tc.wantBodySubstr != "" && !strings.Contains(rec.Body.String(), tc.wantBodySubstr) {
				t.Errorf("body %q does not contain %q", rec.Body.String(), tc.wantBodySubstr)
			}
			if tc.wantGatewayMethod != "" {
				if got := tc.fake.snapshotGatewayMethod(); got != tc.wantGatewayMethod {
					t.Errorf("RPCMethod = %q, want %q", got, tc.wantGatewayMethod)
				}
			}
		})
	}
}

func TestRoutesHealthzMCPAndCORS(t *testing.T) {
	mcpEcho := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "mcp:"+r.URL.Path)
	})

	tests := []struct {
		name           string
		enableCORS     bool
		method         string
		target         string
		wantStatus     int
		wantBody       string
		wantCORSOrigin string
		wantCORSExpose string
	}{
		{
			name:       "healthz GET returns 200",
			method:     http.MethodGet,
			target:     "http://example.com/healthz",
			wantStatus: http.StatusOK,
		},
		{
			name:       "healthz POST returns 405",
			method:     http.MethodPost,
			target:     "http://example.com/healthz",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "exact /mcp routes to MCP handler",
			method:     http.MethodGet,
			target:     "http://example.com/mcp",
			wantStatus: http.StatusOK,
			wantBody:   "mcp:",
		},
		{
			name:       "/mcp/v2 strips /mcp prefix",
			method:     http.MethodGet,
			target:     "http://example.com/mcp/v2",
			wantStatus: http.StatusOK,
			wantBody:   "mcp:/v2",
		},
		{
			name:       "/mcp2 does not match MCP prefix",
			method:     http.MethodGet,
			target:     "http://example.com/mcp2",
			wantStatus: http.StatusNotFound,
		},
		{
			name:           "CORS enabled handles OPTIONS preflight",
			enableCORS:     true,
			method:         http.MethodOptions,
			target:         "http://example.com/v2/node",
			wantStatus:     http.StatusOK,
			wantCORSOrigin: "*",
			wantCORSExpose: corsExposedHeaders,
		},
		{
			name:           "CORS enabled attaches headers to GET responses",
			enableCORS:     true,
			method:         http.MethodGet,
			target:         "http://example.com/version",
			wantStatus:     http.StatusOK,
			wantCORSOrigin: "*",
			wantCORSExpose: corsExposedHeaders,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, err := NewHandler(context.Background(), Options{
				MixerServer:   &fakeMixerServer{},
				MCPHandler:    mcpEcho,
				HealthChecker: healthcheck.NewHealthChecker(),
				EnableCORS:    tc.enableCORS,
			})
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			req := httptest.NewRequest(tc.method, tc.target, nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantBody != "" && rec.Body.String() != tc.wantBody {
				t.Errorf("body = %q, want %q", rec.Body.String(), tc.wantBody)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != tc.wantCORSOrigin {
				t.Errorf("Access-Control-Allow-Origin = %q, want %q", got, tc.wantCORSOrigin)
			}
			if got := rec.Header().Get("Access-Control-Expose-Headers"); got != tc.wantCORSExpose {
				t.Errorf("Access-Control-Expose-Headers = %q, want %q", got, tc.wantCORSExpose)
			}
		})
	}
}

func TestRequestLimitsAndContextErrors(t *testing.T) {
	slowMCP := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(60 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			http.Error(w, "timed out", http.StatusGatewayTimeout)
		}
	})

	tests := []struct {
		name           string
		opts           Options
		method         string
		target         string
		body           []byte
		chunked        bool
		cancelReq      bool
		wantStatus     int
		wantConnHeader string
	}{
		{
			name: "Content-Length exceeding MaxBodyBytes returns 413 with Connection close",
			opts: Options{
				MixerServer:  &fakeMixerServer{},
				MaxBodyBytes: 16,
			},
			method:         http.MethodPost,
			target:         "http://example.com/v2/node",
			body:           bytes.Repeat([]byte("a"), 32),
			wantStatus:     http.StatusRequestEntityTooLarge,
			wantConnHeader: "close",
		},
		{
			name: "chunked body exceeding MaxBodyBytes returns 413 with Connection close",
			opts: Options{
				MixerServer:  &fakeMixerServer{},
				MaxBodyBytes: 16,
			},
			method:         http.MethodPost,
			target:         "http://example.com/v2/node",
			body:           []byte(`{"nodes":["geoId/06","geoId/36"],"property":"->name"}`),
			chunked:        true,
			wantStatus:     http.StatusRequestEntityTooLarge,
			wantConnHeader: "close",
		},
		{
			name: "raw context.DeadlineExceeded maps to 504",
			opts: Options{
				MixerServer:    &fakeMixerServer{blockUntilCanceled: true},
				DefaultTimeout: 20 * time.Millisecond,
			},
			method:     http.MethodPost,
			target:     "http://example.com/v2/node",
			body:       []byte(`{"nodes":["geoId/06"],"property":"->name"}`),
			wantStatus: http.StatusGatewayTimeout,
		},
		{
			name: "raw context.Canceled maps to 499",
			opts: Options{
				MixerServer:    &fakeMixerServer{blockUntilCanceled: true},
				DefaultTimeout: 5 * time.Second,
			},
			method:     http.MethodPost,
			target:     "http://example.com/v2/node",
			body:       []byte(`{"nodes":["geoId/06"],"property":"->name"}`),
			cancelReq:  true,
			wantStatus: 499,
		},
		{
			name: "MCP route uses MCPTimeout instead of shorter DefaultTimeout",
			opts: Options{
				MixerServer:    &fakeMixerServer{},
				MCPHandler:     slowMCP,
				DefaultTimeout: 20 * time.Millisecond,
				MCPTimeout:     2 * time.Second,
			},
			method:     http.MethodGet,
			target:     "http://example.com/mcp/tools",
			wantStatus: http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, err := NewHandler(context.Background(), tc.opts)
			if err != nil {
				t.Fatalf("NewHandler() error = %v", err)
			}
			reqCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelReq {
				cancel()
			}
			var bodyReader io.Reader
			if tc.body != nil {
				bodyReader = bytes.NewReader(tc.body)
			}
			req := httptest.NewRequest(tc.method, tc.target, bodyReader).WithContext(reqCtx)
			if tc.body != nil {
				req.Header.Set("Content-Type", "application/json")
			}
			if tc.chunked {
				req.ContentLength = -1
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantConnHeader != "" {
				if got := rec.Header().Get("Connection"); got != tc.wantConnHeader {
					t.Errorf("Connection = %q, want %q", got, tc.wantConnHeader)
				}
			}
		})
	}
}
