#!/bin/bash
#
# Copyright 2026 Google LLC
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


# Script to compile proto files.

set -euo pipefail

# Canonical toolchain versions (single source of truth for local dev and CI).
PROTOC_VERSION="3.21.12"
PROTOC_GEN_GO_VERSION="v1.30.0"
PROTOC_GEN_GO_GRPC_VERSION="v1.3.0"
PROTOC_GEN_GRPC_GATEWAY_VERSION="v2.30.0"

# Check for protoc and exact version
if ! command -v protoc &> /dev/null; then
  echo "Error: 'protoc' compiler not found. Please install version $PROTOC_VERSION (see docs/developer_guide.md)." >&2
  exit 1
fi

protoc_version=$(protoc --version | cut -d ' ' -f 2)
if [[ "$protoc_version" != "$PROTOC_VERSION" ]]; then
  echo "Error: 'protoc' version must be exactly $PROTOC_VERSION. Found $protoc_version." >&2
  exit 1
fi

# Check for go (needed to inspect and install Go protoc plugins)
if ! command -v go &> /dev/null; then
  echo "Error: 'go' compiler not found. Please install Go (see docs/developer_guide.md)." >&2
  exit 1
fi

# Navigate to repo root directory
DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
ROOT="$(dirname "$DIR")"
TOOLS_DIR="$ROOT/bin"
export PATH="$TOOLS_DIR:$PATH"
cd "$ROOT"

# Ensures a Go protoc plugin is at the required version, installing it into TOOLS_DIR when missing or mismatched.
ensure_go_plugin_version() {
  local bin="$1" pkg="$2" want="$3"
  local path got=""
  if path=$(command -v "$bin" 2>/dev/null); then
    got=$(go version -m "$path" 2>/dev/null | awk '$1 == "mod" { print $3 }' || true)
  fi
  if [[ "$got" == "$want" ]]; then
    return 0
  fi
  if [[ -n "$got" ]]; then
    echo "Installing ${bin}@${want} locally into bin/ (found ${got})..."
  else
    echo "Installing ${bin}@${want} locally into bin/..."
  fi
  mkdir -p "$TOOLS_DIR"
  (cd /tmp && GOBIN="$TOOLS_DIR" go install "${pkg}@${want}")
}

ensure_go_plugin_version protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go "$PROTOC_GEN_GO_VERSION"
ensure_go_plugin_version protoc-gen-go-grpc google.golang.org/grpc/cmd/protoc-gen-go-grpc "$PROTOC_GEN_GO_GRPC_VERSION"
ensure_go_plugin_version protoc-gen-grpc-gateway github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-grpc-gateway "$PROTOC_GEN_GRPC_GATEWAY_VERSION"

echo "Compiling proto files..."

protoc \
  --proto_path=proto \
  --go_out=paths=source_relative:internal/proto \
  --go-grpc_out=paths=source_relative:internal/proto \
  --go-grpc_opt=require_unimplemented_servers=false \
  --experimental_allow_proto3_optional \
  --include_imports \
  --include_source_info \
  --descriptor_set_out mixer-grpc.pb \
  proto/*.proto proto/**/*.proto

protoc \
  --proto_path=proto \
  --grpc-gateway_out=paths=source_relative:internal/proto \
  --grpc-gateway_opt=generate_unbound_methods=false \
  --experimental_allow_proto3_optional \
  proto/service/mixer.proto

echo "Compilation successful!"