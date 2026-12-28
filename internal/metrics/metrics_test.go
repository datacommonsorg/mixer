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

package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
)

func TestGetRpcMethod(t *testing.T) {
	gwMux := runtime.NewServeMux()
	req := httptest.NewRequest(http.MethodGet, "http://example.com/v2/node", nil)
	gwCtx, err := runtime.AnnotateIncomingContext(context.Background(), gwMux, req, "/datacommons.Mixer/V2Node")
	if err != nil {
		t.Fatalf("runtime.AnnotateIncomingContext() error = %v", err)
	}

	tests := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{
			name: "explicit full method",
			ctx:  contextWithRPCMethod(context.Background(), "/datacommons.Mixer/V2Observation"),
			want: "V2Observation",
		},
		{
			name: "grpc-gateway annotated context fallback",
			ctx:  gwCtx,
			want: "V2Node",
		},
		{
			name: "explicit context takes precedence over grpc-gateway",
			ctx:  contextWithRPCMethod(gwCtx, "/datacommons.Mixer/V3Node"),
			want: "V3Node",
		},
		{
			name: "NewContext copies grpc-gateway fallback",
			ctx:  NewContext(gwCtx),
			want: "V2Node",
		},
		{
			name: "unset context falls back to UnknownMethod",
			ctx:  context.Background(),
			want: unknownMethodName,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := getRpcMethod(tc.ctx); got != tc.want {
				t.Errorf("getRpcMethod() = %q, want %q", got, tc.want)
			}
		})
	}
}
