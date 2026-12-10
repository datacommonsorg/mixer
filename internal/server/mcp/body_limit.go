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
	"errors"
	"io"
	"net/http"
	"os"
)

// maxMCPRequestBodyBytes caps incoming POST /mcp request bodies at 1 MiB.
const maxMCPRequestBodyBytes int64 = 1 << 20

// servePostWithBodyLimit enforces maxBytes on a POST request body before handing
// the request to next. It returns HTTP 413 for known-length and chunked oversize
// payloads, HTTP 408 for body read timeouts, and HTTP 400 for other body read errors.
func servePostWithBodyLimit(w http.ResponseWriter, r *http.Request, maxBytes int64, next http.Handler) {
	if r.ContentLength > maxBytes {
		w.Header().Set("Connection", "close")
		http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
		return
	}
	if r.Body != nil {
		body, err := readLimitedBody(w, r.Body, maxBytes)
		if err != nil {
			writeBodyReadError(w, err)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
	}
	next.ServeHTTP(w, r)
}

// readLimitedBody reads up to maxBytes from body via http.MaxBytesReader and
// closes body before returning. Passing the original ResponseWriter lets net/http
// close oversize connections without draining the remaining payload.
func readLimitedBody(w http.ResponseWriter, body io.ReadCloser, maxBytes int64) ([]byte, error) {
	limited := http.MaxBytesReader(w, body, maxBytes)
	defer func() { _ = limited.Close() }()
	return io.ReadAll(limited)
}

// writeBodyReadError maps MaxBytesError to HTTP 413, read deadlines to HTTP 408,
// and other read errors to HTTP 400.
func writeBodyReadError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
		return
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		http.Error(w, http.StatusText(http.StatusRequestTimeout), http.StatusRequestTimeout)
		return
	}
	http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
}
