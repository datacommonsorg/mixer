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

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// trackingReadCloser delegates Read to reader or returns err, while recording
// whether Close was called.
type trackingReadCloser struct {
	reader io.Reader
	err    error
	closed bool
}

// Read returns the configured error or reads from reader.
func (r *trackingReadCloser) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	return r.reader.Read(p)
}

// Close records that the reader was closed.
func (r *trackingReadCloser) Close() error {
	r.closed = true
	return nil
}

func TestMCPRequestBodySizeLimit(t *testing.T) {
	srv, err := NewDcMcpServer(context.Background(), &fakeAgentBackend{}, nil)
	if err != nil {
		t.Fatalf("NewDcMcpServer failed: %v", err)
	}

	var gotContentLength atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotContentLength.Store(r.ContentLength)
		srv.ServeHTTP(w, r)
	}))
	defer ts.Close()

	tests := []struct {
		name              string
		method            string
		path              string
		accept            string
		bodyBytes         int
		chunked           bool
		wantStatus        int
		wantJSONRPCResult bool
	}{
		{
			name:              "normal POST under 1 MiB succeeds",
			method:            http.MethodPost,
			path:              "/",
			bodyBytes:         1024,
			wantStatus:        http.StatusOK,
			wantJSONRPCResult: true,
		},
		{
			name:              "POST at exact 1 MiB limit with Content-Length succeeds",
			method:            http.MethodPost,
			path:              "/",
			bodyBytes:         int(maxMCPRequestBodyBytes),
			wantStatus:        http.StatusOK,
			wantJSONRPCResult: true,
		},
		{
			name:              "chunked POST at exact 1 MiB limit succeeds",
			method:            http.MethodPost,
			path:              "/",
			bodyBytes:         int(maxMCPRequestBodyBytes),
			chunked:           true,
			wantStatus:        http.StatusOK,
			wantJSONRPCResult: true,
		},
		{
			name:       "oversize POST with Content-Length over 1 MiB returns 413",
			method:     http.MethodPost,
			path:       "/",
			bodyBytes:  int(maxMCPRequestBodyBytes) + 1,
			wantStatus: http.StatusRequestEntityTooLarge,
		},
		{
			name:       "oversize POST on versioned /v1 route with Content-Length over 1 MiB returns 413",
			method:     http.MethodPost,
			path:       "/v1",
			bodyBytes:  int(maxMCPRequestBodyBytes) + 1,
			wantStatus: http.StatusRequestEntityTooLarge,
		},
		{
			name:       "oversize chunked POST over 1 MiB returns 413",
			method:     http.MethodPost,
			path:       "/",
			bodyBytes:  int(maxMCPRequestBodyBytes) + 1,
			chunked:    true,
			wantStatus: http.StatusRequestEntityTooLarge,
		},
		{
			name:       "plain GET health check is unaffected",
			method:     http.MethodGet,
			path:       "/",
			wantStatus: http.StatusOK,
		},
		{
			name:       "SSE GET with Accept text/event-stream is unaffected",
			method:     http.MethodGet,
			path:       "/",
			accept:     "text/event-stream",
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:       "DELETE request is unaffected",
			method:     http.MethodDelete,
			path:       "/",
			wantStatus: http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotContentLength.Store(0)
			req := newMCPBodyLimitTestRequest(t, ts.URL+tc.path, tc.method, tc.accept, tc.bodyBytes, tc.chunked)
			resp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatalf("%s %s failed: %v", tc.method, tc.path, err)
			}
			defer func() { _ = resp.Body.Close() }()

			if tc.chunked && gotContentLength.Load() != -1 {
				t.Errorf("server observed ContentLength = %d, want -1 for chunked request", gotContentLength.Load())
			}
			if resp.StatusCode != tc.wantStatus {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("%s %s status = %d, want %d (body: %q)", tc.method, tc.path, resp.StatusCode, tc.wantStatus, string(body))
			}
			if tc.wantJSONRPCResult {
				var out map[string]any
				if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
					t.Fatalf("failed to decode JSON-RPC response: %v", err)
				}
				if _, ok := out["result"].(map[string]any); !ok {
					t.Fatalf("expected JSON-RPC result object, got: %+v", out)
				}
			}
		})
	}
}

func TestServePostWithBodyLimit(t *testing.T) {
	tests := []struct {
		name                 string
		newBody              func() *trackingReadCloser
		contentLength        int64
		maxBytes             int64
		wantStatus           int
		wantNextCalled       bool
		wantClosed           bool
		wantBody             string
		wantContentLength    int64
		wantConnectionHeader string
	}{
		{
			name: "known-length oversize body returns 413 with Connection close without invoking next",
			newBody: func() *trackingReadCloser {
				return &trackingReadCloser{reader: strings.NewReader("0123456789abcdef")}
			},
			contentLength:        16,
			maxBytes:             8,
			wantStatus:           http.StatusRequestEntityTooLarge,
			wantNextCalled:       false,
			wantClosed:           false,
			wantConnectionHeader: "close",
		},
		{
			name:              "nil body passes through to next without panicking",
			maxBytes:          32,
			wantStatus:        http.StatusOK,
			wantNextCalled:    true,
			wantContentLength: 0,
		},
		{
			name: "chunked within-limit body closes original reader and updates ContentLength",
			newBody: func() *trackingReadCloser {
				return &trackingReadCloser{reader: strings.NewReader(`{"hello":"world"}`)}
			},
			contentLength:     -1,
			maxBytes:          32,
			wantStatus:        http.StatusOK,
			wantNextCalled:    true,
			wantClosed:        true,
			wantBody:          `{"hello":"world"}`,
			wantContentLength: int64(len(`{"hello":"world"}`)),
		},
		{
			name: "chunked oversize body returns 413 and closes original reader without invoking next",
			newBody: func() *trackingReadCloser {
				return &trackingReadCloser{reader: strings.NewReader("0123456789abcdef")}
			},
			contentLength:  -1,
			maxBytes:       8,
			wantStatus:     http.StatusRequestEntityTooLarge,
			wantNextCalled: false,
			wantClosed:     true,
		},
		{
			name: "os.ErrDeadlineExceeded read error returns 408 and closes body without invoking next",
			newBody: func() *trackingReadCloser {
				return &trackingReadCloser{err: fmt.Errorf("read tcp: %w", os.ErrDeadlineExceeded)}
			},
			contentLength:  -1,
			maxBytes:       32,
			wantStatus:     http.StatusRequestTimeout,
			wantNextCalled: false,
			wantClosed:     true,
		},
		{
			name: "context.DeadlineExceeded read error returns 408 and closes body without invoking next",
			newBody: func() *trackingReadCloser {
				return &trackingReadCloser{err: context.DeadlineExceeded}
			},
			contentLength:  -1,
			maxBytes:       32,
			wantStatus:     http.StatusRequestTimeout,
			wantNextCalled: false,
			wantClosed:     true,
		},
		{
			name: "context.Canceled read error returns 400 and closes body without invoking next",
			newBody: func() *trackingReadCloser {
				return &trackingReadCloser{err: context.Canceled}
			},
			contentLength:  -1,
			maxBytes:       32,
			wantStatus:     http.StatusBadRequest,
			wantNextCalled: false,
			wantClosed:     true,
		},
		{
			name: "generic read error returns 400 and closes body without invoking next",
			newBody: func() *trackingReadCloser {
				return &trackingReadCloser{err: errors.New("simulated stream reset")}
			},
			contentLength:  -1,
			maxBytes:       32,
			wantStatus:     http.StatusBadRequest,
			wantNextCalled: false,
			wantClosed:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			var tracked *trackingReadCloser
			if tc.newBody != nil {
				tracked = tc.newBody()
				req.Body = tracked
			} else {
				req.Body = nil
			}
			req.ContentLength = tc.contentLength

			var (
				nextCalled        bool
				gotBody           string
				gotContentLength  int64
				gotNextBodyNotNil bool
			)
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				nextCalled = true
				gotContentLength = r.ContentLength
				if r.Body != nil {
					gotNextBodyNotNil = true
					data, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("next failed to read buffered body: %v", err)
					}
					gotBody = string(data)
				}
				w.WriteHeader(http.StatusOK)
			})

			rec := httptest.NewRecorder()
			servePostWithBodyLimit(rec, req, tc.maxBytes, next)

			if rec.Code != tc.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			if gotConn := rec.Header().Get("Connection"); gotConn != tc.wantConnectionHeader {
				t.Errorf("Connection header = %q, want %q", gotConn, tc.wantConnectionHeader)
			}
			if nextCalled != tc.wantNextCalled {
				t.Errorf("nextCalled = %v, want %v", nextCalled, tc.wantNextCalled)
			}
			if tracked != nil && tracked.closed != tc.wantClosed {
				t.Errorf("original body closed = %v, want %v", tracked.closed, tc.wantClosed)
			}
			if tc.wantNextCalled {
				if gotContentLength != tc.wantContentLength {
					t.Errorf("next ContentLength = %d, want %d", gotContentLength, tc.wantContentLength)
				}
				if tc.newBody != nil && !gotNextBodyNotNil {
					t.Errorf("expected non-nil body passed to next")
				}
				if gotBody != tc.wantBody {
					t.Errorf("next body = %q, want %q", gotBody, tc.wantBody)
				}
			}
		})
	}
}

// newMCPBodyLimitTestRequest builds an HTTP request for body-limit tests, optionally
// forcing chunked transfer encoding (unknown Content-Length).
func newMCPBodyLimitTestRequest(t *testing.T, url, method, accept string, bodyBytes int, chunked bool) *http.Request {
	t.Helper()
	var bodyReader io.Reader
	if bodyBytes > 0 {
		payload := buildPaddedJSONRPCPayload(t, bodyBytes)
		if chunked {
			bodyReader = struct{ io.Reader }{bytes.NewReader(payload)}
		} else {
			bodyReader = bytes.NewReader(payload)
		}
	}
	req, err := http.NewRequest(method, url, bodyReader)
	if err != nil {
		t.Fatalf("failed to create %s request: %v", method, err)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if chunked {
			req.ContentLength = -1
		}
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	return req
}

// buildPaddedJSONRPCPayload returns a valid JSON-RPC tools/list request padded with
// trailing spaces to exactly targetBytes bytes.
func buildPaddedJSONRPCPayload(t *testing.T, targetBytes int) []byte {
	t.Helper()
	base, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
		"params":  map[string]any{},
	})
	if err != nil {
		t.Fatalf("failed to marshal base JSON-RPC payload: %v", err)
	}
	if len(base) > targetBytes {
		t.Fatalf("base payload (%d bytes) exceeds target (%d bytes)", len(base), targetBytes)
	}
	padded := make([]byte, targetBytes)
	copy(padded, base)
	for i := len(base); i < targetBytes; i++ {
		padded[i] = ' '
	}
	return padded
}
