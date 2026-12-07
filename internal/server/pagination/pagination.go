// Copyright 2022 Google LLC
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

package pagination

import (
	"errors"
	"fmt"

	pbv1 "github.com/datacommonsorg/mixer/internal/proto/v1"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	// maxPaginationTokenBytes is the maximum allowed size (1 MB) for a
	// pagination token, protecting against zip bomb attacks.
	maxPaginationTokenBytes = 1024 * 1024
	// maxRemotePaginationDepth bounds recursive nesting of RemotePaginationInfo.
	maxRemotePaginationDepth = 5
	// MaxSpannerOffset caps Spanner pagination offsets to bound linear OFFSET scans.
	MaxSpannerOffset = 1_000_000
)

// Decode decodes a compressed token string into PaginationInfo.
func Decode(s string) (*pbv1.PaginationInfo, error) {
	result, err := decodeToken(s, &pbv1.PaginationInfo{})
	if err != nil {
		return nil, err
	}
	if err := validatePaginationInfo(result, 0); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid pagination token: %v", err)
	}
	return result, nil
}

// DecodeNextToken decodes a compressed token string into Pagination.
func DecodeNextToken(s string) (*pbv2.Pagination, error) {
	result, err := decodeToken(s, &pbv2.Pagination{})
	if err != nil {
		return nil, err
	}
	if err := validatePagination(result); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid pagination token: %v", err)
	}
	return result, nil
}

// FindDataSourceInfo returns the pagination entry for id, falling back to an
// optional legacyID during rollout. If both id and legacyID are present in p,
// it returns an InvalidArgument error rather than letting legacyID shadow id.
func FindDataSourceInfo(p *pbv2.Pagination, id, legacyID string) (*pbv2.Pagination_DataSourceInfo, bool, error) {
	var exactMatch, legacyMatch *pbv2.Pagination_DataSourceInfo
	for _, dsi := range p.GetInfo() {
		switch dsi.GetId() {
		case id:
			exactMatch = dsi
		default:
			if legacyID != "" && legacyID != id && dsi.GetId() == legacyID {
				legacyMatch = dsi
			}
		}
	}
	if exactMatch != nil && legacyMatch != nil {
		return nil, false, status.Errorf(codes.InvalidArgument, "invalid pagination token: ambiguous entries for data source %q", id)
	}
	if exactMatch != nil {
		return exactMatch, true, nil
	}
	if legacyMatch != nil {
		return legacyMatch, true, nil
	}
	return nil, false, nil
}

func decodeToken[T proto.Message](s string, dst T) (T, error) {
	var zero T
	if s == "" {
		return zero, status.Errorf(codes.InvalidArgument, "empty pagination token string")
	}

	data, err := util.UnzipAndDecodeWithLimit(s, maxPaginationTokenBytes)
	if err != nil {
		return zero, status.Errorf(codes.InvalidArgument, "invalid pagination token: %v", err)
	}
	if err := proto.Unmarshal(data, dst); err != nil {
		return zero, status.Errorf(codes.InvalidArgument, "malformed pagination token: %v", err)
	}
	return dst, nil
}

// validatePaginationInfo and validatePagination return plain errors. Decode and
// DecodeNextToken attach the InvalidArgument status, so it is applied once.
func validatePaginationInfo(pi *pbv1.PaginationInfo, depth int) error {
	if pi == nil {
		return errors.New("pagination info must not be nil")
	}
	if depth > maxRemotePaginationDepth {
		return fmt.Errorf("remote pagination info exceeds maximum depth of %d", maxRemotePaginationDepth)
	}
	for _, cg := range pi.GetCursorGroups() {
		if cg == nil {
			return errors.New("cursor group must not be nil")
		}
		for _, c := range cg.GetCursors() {
			if c == nil {
				return errors.New("cursor must not be nil")
			}
			if c.GetImportGroup() < 0 || c.GetPage() < 0 || c.GetItem() < 0 || c.GetOffset() < 0 {
				return errors.New("cursor values must be non-negative")
			}
		}
	}
	if pi.GetRemotePaginationInfo() != nil {
		return validatePaginationInfo(pi.GetRemotePaginationInfo(), depth+1)
	}
	return nil
}

func validatePagination(p *pbv2.Pagination) error {
	if p == nil {
		return errors.New("pagination must not be nil")
	}
	seenIDs := make(map[string]struct{}, len(p.GetInfo()))
	for _, dsi := range p.GetInfo() {
		if dsi == nil {
			return errors.New("data source info must not be nil")
		}
		if dsi.GetId() == "" {
			return errors.New("data source id must not be empty")
		}
		if _, exists := seenIDs[dsi.GetId()]; exists {
			return fmt.Errorf("duplicate data source id %q", dsi.GetId())
		}
		seenIDs[dsi.GetId()] = struct{}{}
		switch info := dsi.GetDataSourceInfo().(type) {
		case *pbv2.Pagination_DataSourceInfo_SpannerInfo:
			if err := validateSpannerInfo(info.SpannerInfo); err != nil {
				return err
			}
		case *pbv2.Pagination_DataSourceInfo_BigtableInfo:
			if info.BigtableInfo == nil {
				return errors.New("bigtable pagination info must not be nil")
			}
			if err := validatePaginationInfo(info.BigtableInfo, 0); err != nil {
				return err
			}
		case *pbv2.Pagination_DataSourceInfo_StringInfo:
			// Validated by the target data source when decoded.
		default:
			return errors.New("data source info must specify a valid source type")
		}
	}
	return nil
}

// validateSpannerInfo verifies that Spanner pagination metadata is non-nil and
// carries an offset within [0, MaxSpannerOffset].
func validateSpannerInfo(info *pbv2.SpannerInfo) error {
	if info == nil || info.GetOffset() < 0 {
		return errors.New("spanner offset must be non-negative")
	}
	if info.GetOffset() > MaxSpannerOffset {
		return fmt.Errorf("spanner offset exceeds maximum of %d", MaxSpannerOffset)
	}
	return nil
}
