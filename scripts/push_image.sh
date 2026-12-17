#!/bin/bash
# Copyright 2025 Google LLC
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

# This script builds and pushes a Mixer Docker image to Artifact Registry in
# datcom-ci and uploads its gRPC descriptor to GCS (gs://datcom-mixer-grpc).
# It is intended for manual or dev builds and avoids triggering CI/CD.
#
# Usage: ./scripts/push_image.sh [TAG]
#
# Arguments:
#   TAG (Optional): Image tag to push (prefer dev-* by convention).
#                   Defaults to dev-<short-git-sha>.
#
# Examples:
#   ./scripts/push_image.sh
#   ./scripts/push_image.sh dev-my-feature
#
# Configuration:
#   Calls build/ci/cloudbuild.manual_push_image.yaml

set -e

if [[ $# -gt 1 ]]; then
  echo "Usage: $0 [TAG]" >&2
  echo "  TAG (optional): Image tag (prefer dev-* by convention; defaults to dev-<short-sha>)." >&2
  exit 1
fi

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
ROOT="$(dirname "$DIR")"

cd "$ROOT"

TAG="${1:-dev-$(git rev-parse --short=7 HEAD)}"

case "$TAG" in
  latest|cicd|stable)
    echo "Error: Tag '$TAG' is reserved for CI/CD. Use a custom tag (for example, dev-<name>)." >&2
    exit 1
    ;;
esac

if [[ "$TAG" =~ ^[0-9a-fA-F]{7,40}$ ]]; then
  echo "Error: Tag '$TAG' looks like a bare commit SHA reserved for CI/CD. Prefix it with 'dev-' (for example, dev-$TAG)." >&2
  exit 1
fi

echo "Building and pushing mixer image to gcr.io/datcom-ci/datacommons-mixer:$TAG"

gcloud builds submit . \
  --async \
  --project=datcom-ci \
  --config=build/ci/cloudbuild.manual_push_image.yaml \
  --substitutions=_TAG="$TAG"
