# Copyright 2023 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Image for mixer server

# Stage 1: Build protobuf descriptors and static Go binaries.
FROM golang:1.26-alpine3.24 AS builder

ENV PROTOC_GEN_GO_VERSION="1.30.0"
ENV PROTOC_GEN_GO_GRPC_VERSION="1.3.0"

WORKDIR /mixer

# Install protoc and Go protobuf plugins.
RUN apk update && \
    apk upgrade --no-cache && \
    apk add --no-cache protobuf-dev && \
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v${PROTOC_GEN_GO_VERSION} && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v${PROTOC_GEN_GO_GRPC_VERSION}

# Docker cache: Download modules
COPY go.mod go.sum /mixer/
RUN go mod download -x

# Copy files
COPY proto/ proto
COPY internal/ internal

# Build protobuf
RUN protoc \
    --descriptor_set_out mixer-grpc.pb \
    --include_imports \
    --include_source_info \
    --proto_path=proto \
    --go_out=paths=source_relative:internal/proto \
    --go-grpc_out=paths=source_relative:internal/proto \
    --go-grpc_opt=require_unimplemented_servers=false \
    --experimental_allow_proto3_optional \
    proto/*.proto proto/**/*.proto

# Add the grpc_health_probe
ARG TARGETARCH
RUN GRPC_HEALTH_PROBE_VERSION=v0.4.64 && \
    wget -qO/bin/grpc_health_probe https://github.com/grpc-ecosystem/grpc-health-probe/releases/download/${GRPC_HEALTH_PROBE_VERSION}/grpc_health_probe-linux-${TARGETARCH:-amd64} && \
    chmod +x /bin/grpc_health_probe

# Build static binaries
COPY cmd/ cmd
RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH:-amd64} go build -o /go/bin/mixer cmd/main.go && \
    CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH:-amd64} go build -o /go/bin/tools/clearcache cmd/tools/clearcache.go

# Stage 2: Export compiled gRPC descriptor for Cloud Build GCS upload without
# shipping mixer-grpc.pb in the runtime container.
FROM scratch AS proto-export
COPY --from=builder /mixer/mixer-grpc.pb /mixer-grpc.pb

# Stage 3: Minimal Alpine runtime image (Helm startup script requires /bin/sh).
FROM alpine:3.24 AS server

RUN apk update && \
    apk upgrade --no-cache && \
    apk add --no-cache ca-certificates tzdata

WORKDIR /mixer

COPY --from=builder /go/bin/mixer /go/bin/mixer
COPY --from=builder /go/bin/tools/clearcache /go/bin/tools/clearcache
COPY --from=builder /bin/grpc_health_probe /bin/grpc_health_probe

# Runtime config files resolved relative to /mixer/internal/... via runtime.Caller(0).
COPY --from=builder /mixer/internal/translator/table_types.json /mixer/internal/translator/table_types.json
COPY --from=builder /mixer/internal/server/resource/synonyms.json /mixer/internal/server/resource/synonyms.json
COPY --from=builder /mixer/internal/server/spanner/spanner_config/ /mixer/internal/server/spanner/spanner_config/
COPY --from=builder /mixer/internal/util/resource/place_types.yaml /mixer/internal/util/resource/place_types.yaml

# Configure non-root user (UID/GID 10001) with read-only permissions.
RUN addgroup -g 10001 appuser && \
    adduser -u 10001 -D -G appuser -H -h /tmp -s /sbin/nologin appuser && \
    find /mixer /go/bin ! -type l \( -perm /022 -o ! -perm -444 -o \( -type d ! -perm -111 \) -o \( -perm /111 ! -perm -111 \) \) -exec chmod go-w,a+rX {} +
USER 10001:10001

ENTRYPOINT ["/go/bin/mixer"]
