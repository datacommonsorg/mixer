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
	"context"
	"log/slog"
	"net/http"

	sdmxpb "github.com/datacommonsorg/mixer/internal/proto/sdmx"
	pbs "github.com/datacommonsorg/mixer/internal/proto/service"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	httpbody "google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const sdmxDataFullMethod = "/datacommons.Mixer/V3SdmxData"

// httpBodyStream adapts an http.ResponseWriter into a Mixer_V3SdmxDataServer so
// streaming google.api.HttpBody responses can be served directly in-process without gRPC.
type httpBodyStream struct {
	ctx        context.Context
	writer     http.ResponseWriter
	headers    metadata.MD
	wroteBytes bool
}

// Context returns the stream's request context.
func (s *httpBodyStream) Context() context.Context {
	return s.ctx
}

// SetHeader records outgoing metadata headers to flush before writing the first body chunk.
func (s *httpBodyStream) SetHeader(md metadata.MD) error {
	s.headers = metadata.Join(s.headers, md)
	return nil
}

// SendHeader records outgoing metadata headers (flushed on first body write).
func (s *httpBodyStream) SendHeader(md metadata.MD) error {
	return s.SetHeader(md)
}

// SetTrailer is a no-op for raw HTTP body streaming responses.
func (s *httpBodyStream) SetTrailer(metadata.MD) {}

// SendMsg implements grpc.ServerStream by delegating google.api.HttpBody values to Send.
func (s *httpBodyStream) SendMsg(m any) error {
	body, ok := m.(*httpbody.HttpBody)
	if !ok {
		return status.Error(codes.Internal, "unexpected stream message type")
	}
	return s.Send(body)
}

// RecvMsg is unsupported for server-streaming RPCs.
func (s *httpBodyStream) RecvMsg(any) error {
	return status.Error(codes.Unimplemented, "server stream does not accept client messages")
}

// Send writes outgoing headers and Content-Type on the first chunk and streams raw body bytes
// without adding framing delimiters.
func (s *httpBodyStream) Send(body *httpbody.HttpBody) error {
	if !s.wroteBytes {
		writeStreamHeaders(s.writer, s.headers, body.GetContentType())
		s.writer.WriteHeader(http.StatusOK)
		s.wroteBytes = true
	}
	if len(body.GetData()) == 0 {
		return nil
	}
	if _, err := s.writer.Write(body.GetData()); err != nil {
		return err
	}
	// Flush each chunk when supported so streaming callers receive bytes immediately.
	_ = http.NewResponseController(s.writer).Flush()
	return nil
}

// registerSDMXDataHandlers overrides the generated Unimplemented stub for streaming
// V3SdmxData on gwMux so it reuses gwMux's path matcher and returns 405 on non-GET.
func registerSDMXDataHandlers(gwMux *runtime.ServeMux, srv pbs.MixerServer) error {
	for _, pattern := range []string{"/sdmx/v3/data/{tail=**}", "/sdmx/v3/data"} {
		pat := pattern
		handler := func(w http.ResponseWriter, r *http.Request, pathParams map[string]string) {
			handleSDMXData(gwMux, srv, pat, w, r, pathParams)
		}
		if err := gwMux.HandlePath(http.MethodGet, pat, handler); err != nil {
			return err
		}
	}
	return nil
}

// handleSDMXData annotates the incoming request context through gwMux and invokes
// Mixer's V3SdmxData handler over an in-process httpBodyStream.
func handleSDMXData(
	gwMux *runtime.ServeMux,
	srv pbs.MixerServer,
	pattern string,
	w http.ResponseWriter,
	r *http.Request,
	pathParams map[string]string,
) {
	_, outboundMarshaler := runtime.MarshalerForRequest(gwMux, r)
	ctx, err := runtime.AnnotateIncomingContext(
		r.Context(),
		gwMux,
		r,
		sdmxDataFullMethod,
		runtime.WithHTTPPathPattern(pattern),
	)
	if err != nil {
		runtime.HTTPError(r.Context(), gwMux, outboundMarshaler, w, r, err)
		return
	}

	stream := &httpBodyStream{
		ctx:    ctx,
		writer: w,
	}
	req := &sdmxpb.SdmxRestRequest{
		Tail: pathParams["tail"],
	}
	if err := srv.V3SdmxData(req, stream); err != nil {
		if !stream.wroteBytes {
			runtime.HTTPError(ctx, gwMux, outboundMarshaler, w, r, err)
			return
		}
		slog.Error("SDMX data stream failed after writing response", "error", err)
	}
}

// writeStreamHeaders flushes allowlisted metadata headers and Content-Type to the HTTP response.
func writeStreamHeaders(w http.ResponseWriter, md metadata.MD, contentType string) {
	for key, vals := range md {
		headerKey, ok := outgoingHeaderMatcher(key)
		if !ok {
			continue
		}
		for _, v := range vals {
			w.Header().Add(headerKey, v)
		}
	}
	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
}
