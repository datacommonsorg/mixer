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

// Package httpserver serves Mixer's REST, SDMX, MCP, and healthz endpoints over HTTP.
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	pbs "github.com/datacommonsorg/mixer/internal/proto/service"
	"github.com/datacommonsorg/mixer/internal/server/healthcheck"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

const (
	defaultMaxBodyBytes = 200 << 20 // 200 MiB, matching GKE ESPv2 buffer limit.
	defaultAPITimeout   = 60 * time.Second
	defaultMCPTimeout   = 300 * time.Second
	readHeaderTimeout   = 10 * time.Second
	readTimeout         = 60 * time.Second
	idleTimeout         = 120 * time.Second
	writeTimeoutBuffer  = 10 * time.Second
	originalURIHeader   = "x-dc-original-uri"
	envoyPathHeader     = "x-envoy-original-path"
	responseIDHeader    = "x-response-id"
	contentDisposHeader = "content-disposition"
	corsAllowedMethods  = "GET, POST, PUT, PATCH, DELETE, OPTIONS"
	corsAllowedHeaders  = "Authorization, Content-Type, Accept, Origin, X-Requested-With, X-API-Key, X-Surface, X-DC-Enable-Documentation"
	corsExposedHeaders  = "x-response-id, content-disposition"
	corsPreflightMaxAge = "3600"
)

// Options configures Mixer's unified HTTP server.
type Options struct {
	Port           int
	MixerServer    pbs.MixerServer
	MCPHandler     http.Handler
	HealthChecker  *healthcheck.HealthChecker
	MaxBodyBytes   int64
	DefaultTimeout time.Duration
	MCPTimeout     time.Duration
	EnableCORS     bool
}

type bodyLimitContextKey struct{}

// bodyLimitState tracks whether a chunked request body exceeded MaxBodyBytes so
// httpErrorHandler can return HTTP 413 even after grpc-gateway wraps the read error.
type bodyLimitState struct {
	exceeded atomic.Bool
}

// trackingBodyReader wraps an http.MaxBytesReader to record MaxBytesError hits.
type trackingBodyReader struct {
	io.ReadCloser
	state *bodyLimitState
}

// Read delegates to the underlying reader and records *http.MaxBytesError hits.
func (r *trackingBodyReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		r.state.exceeded.Store(true)
	}
	return n, err
}

// NewHandler constructs the HTTP handler serving grpc-gateway, SDMX data streaming,
// MCP, and healthz routes.
func NewHandler(ctx context.Context, opts Options) (http.Handler, error) {
	resolved, err := resolveOptions(opts)
	if err != nil {
		return nil, err
	}

	gwMux, err := newGatewayMux(ctx, resolved.MixerServer)
	if err != nil {
		return nil, err
	}

	var healthzHandler http.Handler
	if resolved.HealthChecker != nil {
		healthzHandler = newHealthzHandler(resolved.HealthChecker)
	}

	handler := newRouteHandler(gwMux, resolved.MCPHandler, healthzHandler)
	handler = requestLimitsMiddleware(resolved.MaxBodyBytes, resolved.DefaultTimeout, resolved.MCPTimeout, handler)
	if resolved.EnableCORS {
		handler = corsMiddleware(handler)
	}
	return handler, nil
}

// NewServer constructs an *http.Server configured with timeouts and Mixer's HTTP handler.
func NewServer(ctx context.Context, opts Options) (*http.Server, error) {
	resolved, err := resolveOptions(opts)
	if err != nil {
		return nil, err
	}
	handler, err := NewHandler(ctx, resolved)
	if err != nil {
		return nil, err
	}

	return &http.Server{
		Addr:              fmt.Sprintf(":%d", resolved.Port),
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      max(resolved.DefaultTimeout, resolved.MCPTimeout) + writeTimeoutBuffer,
		IdleTimeout:       idleTimeout,
	}, nil
}

// resolveOptions validates required Options fields and applies production defaults.
func resolveOptions(opts Options) (Options, error) {
	if opts.MixerServer == nil {
		return Options{}, errors.New("httpserver: MixerServer is required")
	}
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = defaultMaxBodyBytes
	}
	if opts.DefaultTimeout <= 0 {
		opts.DefaultTimeout = defaultAPITimeout
	}
	if opts.MCPTimeout <= 0 {
		opts.MCPTimeout = defaultMCPTimeout
	}
	return opts, nil
}

// newGatewayMux initializes the in-process grpc-gateway ServeMux with Mixer's
// JSON marshaling, header propagation, error mapping, and SDMX data streaming handler.
func newGatewayMux(ctx context.Context, srv pbs.MixerServer) (*runtime.ServeMux, error) {
	gwMux := runtime.NewServeMux(
		runtime.WithMarshalerOption(runtime.MIMEWildcard, newHTTPBodyMarshaler()),
		runtime.WithIncomingHeaderMatcher(incomingHeaderMatcher),
		runtime.WithOutgoingHeaderMatcher(outgoingHeaderMatcher),
		runtime.WithMetadata(injectOriginalURI),
		runtime.WithErrorHandler(httpErrorHandler),
		runtime.WithRoutingErrorHandler(routingErrorHandler),
		runtime.WithDisablePathLengthFallback(),
		runtime.WithDisableHTTPMethodOverride(),
	)
	if err := pbs.RegisterMixerHandlerServer(ctx, gwMux, srv); err != nil {
		return nil, fmt.Errorf("register mixer gateway handlers: %w", err)
	}
	if err := registerSDMXDataHandlers(gwMux, srv); err != nil {
		return nil, fmt.Errorf("register SDMX data handlers: %w", err)
	}
	return gwMux, nil
}

// newHTTPBodyMarshaler returns a marshaler that passes google.api.HttpBody payloads
// through as raw bytes while transcoding standard proto messages with Envoy-compatible JSON options.
func newHTTPBodyMarshaler() runtime.Marshaler {
	return &runtime.HTTPBodyMarshaler{
		Marshaler: &runtime.JSONPb{
			MarshalOptions: protojson.MarshalOptions{
				UseProtoNames:   false,
				UseEnumNumbers:  false,
				EmitUnpopulated: false,
			},
			UnmarshalOptions: protojson.UnmarshalOptions{
				DiscardUnknown: true,
			},
		},
	}
}

// incomingHeaderMatcher forwards Mixer's custom x-* headers and Accept header into
// gRPC incoming metadata without the Grpc-Metadata- prefix.
func incomingHeaderMatcher(key string) (string, bool) {
	lower := strings.ToLower(key)
	if strings.HasPrefix(lower, "x-") || lower == "accept" {
		return lower, true
	}
	return runtime.DefaultHeaderMatcher(key)
}

// outgoingHeaderMatcher exposes only explicitly allowlisted response metadata headers
// and suppresses default Grpc-Metadata-* header leakage.
func outgoingHeaderMatcher(key string) (string, bool) {
	lower := strings.ToLower(key)
	switch lower {
	case responseIDHeader, contentDisposHeader:
		return lower, true
	default:
		return "", false
	}
}

// injectOriginalURI populates x-dc-original-uri from the incoming HTTP request URI
// when neither x-dc-original-uri nor x-envoy-original-path is already present.
func injectOriginalURI(_ context.Context, r *http.Request) metadata.MD {
	if r.Header.Get(originalURIHeader) != "" || r.Header.Get(envoyPathHeader) != "" {
		return nil
	}
	uri := r.URL.RequestURI()
	if uri == "" {
		return nil
	}
	return metadata.Pairs(originalURIHeader, uri)
}

// httpErrorHandler maps oversize request bodies to HTTP 413 and normalizes raw context
// deadline/cancellation errors into canonical gRPC status codes before calling
// grpc-gateway's default error handler.
func httpErrorHandler(
	ctx context.Context,
	mux *runtime.ServeMux,
	marshaler runtime.Marshaler,
	w http.ResponseWriter,
	r *http.Request,
	err error,
) {
	if bodyLimitExceeded(r.Context()) || bodyLimitExceeded(ctx) {
		writeRequestTooLarge(w)
		return
	}
	if _, ok := status.FromError(err); !ok {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			err = status.FromContextError(err).Err()
		}
	}
	runtime.DefaultHTTPErrorHandler(ctx, mux, marshaler, w, r, err)
}

// bodyLimitExceeded reports whether the request's trackingBodyReader hit MaxBytesError.
func bodyLimitExceeded(ctx context.Context) bool {
	state, ok := ctx.Value(bodyLimitContextKey{}).(*bodyLimitState)
	return ok && state != nil && state.exceeded.Load()
}

// writeRequestTooLarge writes a 413 response with Connection: close to avoid draining oversize bodies.
func writeRequestTooLarge(w http.ResponseWriter) {
	w.Header().Set("Connection", "close")
	http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
}

// routingErrorHandler returns HTTP 405 Method Not Allowed for disallowed methods
// (matching Envoy and Apigee) instead of grpc-gateway's default 501, and delegates
// all other routing errors to DefaultRoutingErrorHandler.
func routingErrorHandler(ctx context.Context, mux *runtime.ServeMux, marshaler runtime.Marshaler, w http.ResponseWriter, r *http.Request, httpStatus int) {
	if httpStatus == http.StatusMethodNotAllowed {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusMethodNotAllowed)
		_, _ = w.Write([]byte(`{"code":12,"message":"Method Not Allowed"}`))
		return
	}
	runtime.DefaultRoutingErrorHandler(ctx, mux, marshaler, w, r, httpStatus)
}

// newHealthzHandler exposes a lightweight HTTP health check endpoint backed by HealthChecker.
func newHealthzHandler(hc *healthcheck.HealthChecker) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		resp, err := hc.Check(r.Context(), &grpc_health_v1.HealthCheckRequest{})
		if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			http.Error(w, "not serving", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

// newRouteHandler dispatches /healthz and /mcp traffic directly and forwards all other
// requests to the grpc-gateway ServeMux.
func newRouteHandler(gwMux *runtime.ServeMux, mcpHandler, healthzHandler http.Handler) http.Handler {
	var strippedMCP http.Handler
	if mcpHandler != nil {
		strippedMCP = http.StripPrefix("/mcp", mcpHandler)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" && healthzHandler != nil {
			healthzHandler.ServeHTTP(w, r)
			return
		}
		if strippedMCP != nil && isMCPPath(r.URL.Path) {
			strippedMCP.ServeHTTP(w, r)
			return
		}
		gwMux.ServeHTTP(w, r)
	})
}

// isMCPPath reports whether path targets the /mcp endpoint or a subpath beneath it.
func isMCPPath(path string) bool {
	return path == "/mcp" || strings.HasPrefix(path, "/mcp/")
}

// requestLimitsMiddleware enforces body size limits and per-route request timeouts.
func requestLimitsMiddleware(maxBytes int64, defaultTimeout, mcpTimeout time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > maxBytes {
			writeRequestTooLarge(w)
			return
		}
		limitState := &bodyLimitState{}
		r.Body = &trackingBodyReader{
			ReadCloser: http.MaxBytesReader(w, r.Body, maxBytes),
			state:      limitState,
		}

		timeout := defaultTimeout
		if isMCPPath(r.URL.Path) {
			timeout = mcpTimeout
		}
		ctx := context.WithValue(r.Context(), bodyLimitContextKey{}, limitState)
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// corsMiddleware attaches permissive CORS headers matching ESPv2's basic preset
// and handles OPTIONS preflight requests directly.
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers := w.Header()
		headers.Set("Access-Control-Allow-Origin", "*")
		headers.Set("Access-Control-Allow-Methods", corsAllowedMethods)
		headers.Set("Access-Control-Allow-Headers", corsAllowedHeaders)
		headers.Set("Access-Control-Expose-Headers", corsExposedHeaders)
		headers.Set("Access-Control-Max-Age", corsPreflightMaxAge)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
