// Copyright 2024 Google LLC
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

package datasource

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/datacommonsorg/mixer/internal/nodefetcher"
	pb "github.com/datacommonsorg/mixer/internal/proto"
	sdmxpb "github.com/datacommonsorg/mixer/internal/proto/sdmx"
	pbv1 "github.com/datacommonsorg/mixer/internal/proto/v1"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
)

// DataSourceType represents the type of data source.
type DataSourceType string

const (
	TypeRemote  DataSourceType = "remote"
	TypeSpanner DataSourceType = "spanner"
	TypeSQL     DataSourceType = "sql"
	TypeMock    DataSourceType = "mock"
)

// defaultFetchAllPageSize is the default page size for NodeFetchAll sequential queries.
const defaultFetchAllPageSize = 1000

// hashedIDBytes is the number of SHA-256 bytes (8 hex characters) used for opaque data source IDs.
const hashedIDBytes = 4

// DataSource interface defines the common methods for all data sources.
type DataSource interface {
	Type() DataSourceType
	Id() string
	Node(context.Context, *pbv2.NodeRequest, int) (*pbv2.NodeResponse, error)
	Observation(context.Context, *pbv2.ObservationRequest) (*pbv2.ObservationResponse, error)
	NodeSearch(context.Context, *pbv2.NodeSearchRequest) (*pbv2.NodeSearchResponse, error)
	Resolve(context.Context, *pbv2.ResolveRequest) (*pbv2.ResolveResponse, error)
	Sparql(context.Context, *pb.SparqlRequest) (*pb.QueryResponse, error)
	Event(context.Context, *pbv2.EventRequest) (*pbv2.EventResponse, error)
	BulkVariableInfo(context.Context, *pbv1.BulkVariableInfoRequest) (*pbv1.BulkVariableInfoResponse, error)
	BulkVariableGroupInfo(context.Context, *pbv1.BulkVariableGroupInfoRequest) (*pbv1.BulkVariableGroupInfoResponse, error)
	SdmxData(context.Context, *sdmxpb.SdmxDataQuery) (*sdmxpb.SdmxDataResult, error)
	SdmxAvailability(context.Context, *sdmxpb.SdmxAvailabilityQuery) (*sdmxpb.SdmxAvailabilityResult, error)
	FilterStatVarsByEntity(context.Context, *pb.FilterStatVarsByEntityRequest) (*pb.FilterStatVarsByEntityResponse, error)
	ChildTypes(context.Context, *pbv2.ChildTypesRequest) (*pbv2.ChildTypesResponse, error)
	SampleChildEntities(context.Context, *pbv2.SampleChildEntitiesRequest) (*pbv2.SampleChildEntitiesResponse, error)
}

// HashedID returns a deterministic opaque data source ID in the form
// "<sourceType>-<8-char sha256 hex>" so pagination tokens and /version do not
// expose raw database URIs, file paths, or remote URLs.
func HashedID(sourceType DataSourceType, rawID string) string {
	sum := sha256.Sum256([]byte(rawID))
	return fmt.Sprintf("%s-%x", sourceType, sum[:hashedIDBytes])
}

// NodeFetchAll fetches all NodeResponse pages for a given request by repeatedly calling ds.Node
// as long as a NextToken is returned and merges into single response.
// It automatically partitions multi-node requests into chunks and executes
// them in parallel to prevent exceeding database pagination/truncation limits and maximize performance.
func NodeFetchAll(ctx context.Context, ds DataSource, req *pbv2.NodeRequest, pageSize int) (*pbv2.NodeResponse, error) {
	if pageSize <= 0 {
		return nil, fmt.Errorf("pageSize must be positive")
	}

	return nodefetcher.NodeFetchAllChunkedFunc(ctx, func(ctx context.Context, req *pbv2.NodeRequest) (*pbv2.NodeResponse, error) {
		return ds.Node(ctx, req, pageSize)
	}, req)
}

// NewNodeFetcher returns a nodefetcher.NodeAllFetcher for the given DataSource using the default page size.
func NewNodeFetcher(ds DataSource) nodefetcher.NodeAllFetcher {
	return nodefetcher.NewFuncNodeFetcher(func(ctx context.Context, req *pbv2.NodeRequest) (*pbv2.NodeResponse, error) {
		return NodeFetchAll(ctx, ds, req, defaultFetchAllPageSize)
	})
}
