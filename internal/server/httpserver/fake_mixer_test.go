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
	"fmt"
	"strings"
	"sync"

	pb "github.com/datacommonsorg/mixer/internal/proto"
	sdmxpb "github.com/datacommonsorg/mixer/internal/proto/sdmx"
	pbs "github.com/datacommonsorg/mixer/internal/proto/service"
	pbv1 "github.com/datacommonsorg/mixer/internal/proto/v1"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/util"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	httpbody "google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const testResponseID = "resp-12345"

// fakeMixerServer implements a deterministic subset of MixerServer for unit, parity,
// and benchmark tests without external GCP dependencies.
type fakeMixerServer struct {
	pbs.UnimplementedMixerServer

	mu                 sync.Mutex
	lastMetadata       metadata.MD
	lastGatewayMethod  string
	blockUntilCanceled bool
	sdmxError          error
	sdmxPostWriteError error
	sdmxChunks         [][]byte
	sdmxContentDisp    string
}

// recordContext snapshots incoming metadata and grpc-gateway RPC method for assertions.
func (f *fakeMixerServer) recordContext(ctx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		f.lastMetadata = md.Copy()
	} else {
		f.lastMetadata = nil
	}
	f.lastGatewayMethod, _ = runtime.RPCMethod(ctx)
}

// snapshotMetadata returns the last recorded incoming metadata safely.
func (f *fakeMixerServer) snapshotMetadata() metadata.MD {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lastMetadata == nil {
		return nil
	}
	return f.lastMetadata.Copy()
}

// snapshotGatewayMethod returns the last recorded grpc-gateway RPC method safely.
func (f *fakeMixerServer) snapshotGatewayMethod() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastGatewayMethod
}

// GetVersion returns deterministic version metadata.
func (f *fakeMixerServer) GetVersion(ctx context.Context, _ *pb.GetVersionRequest) (*pb.GetVersionResponse, error) {
	f.recordContext(ctx)
	return &pb.GetVersionResponse{
		GitHash:         "abc123",
		DataSourceIds:   []string{"base-spanner"},
		SpannerReadMode: pb.SpannerReadMode(1),
	}, nil
}

// Query echoes SPARQL queries and supports error-code triggers via query text.
func (f *fakeMixerServer) Query(ctx context.Context, req *pb.QueryRequest) (*pb.QueryResponse, error) {
	f.recordContext(ctx)
	if err := maybeTriggerError(req.GetSparql()); err != nil {
		return nil, err
	}
	return &pb.QueryResponse{
		Header: []string{"?x"},
		Rows: []*pb.QueryResponseRow{
			{Cells: []*pb.QueryResponseCell{{Value: req.GetSparql()}}},
		},
	}, nil
}

// GetStats echoes V0 bulk stats requests.
func (f *fakeMixerServer) GetStats(ctx context.Context, req *pb.GetStatsRequest) (*pb.GetStatsResponse, error) {
	f.recordContext(ctx)
	return &pb.GetStatsResponse{
		Payload: fmt.Sprintf("places=%d,sv=%s", len(req.GetPlace()), req.GetStatsVar()),
	}, nil
}

// BulkPropertyValues echoes V1 path-parameter direction and node inputs.
func (f *fakeMixerServer) BulkPropertyValues(ctx context.Context, req *pbv1.BulkPropertyValuesRequest) (*pbv1.BulkPropertyValuesResponse, error) {
	f.recordContext(ctx)
	return &pbv1.BulkPropertyValuesResponse{
		Data: []*pb.NodePropertyValues{
			{
				Node: req.GetDirection() + ":" + strings.Join(req.GetNodes(), ","),
			},
		},
	}, nil
}

// PlacePage echoes V1 wildcard node paths.
func (f *fakeMixerServer) PlacePage(ctx context.Context, req *pbv1.PlacePageRequest) (*pbv1.PlacePageResponse, error) {
	f.recordContext(ctx)
	return &pbv1.PlacePageResponse{
		ParentPlaces: []string{req.GetNode()},
	}, nil
}

// VariableAncestors echoes V1 wildcard StatVar ancestor paths.
func (f *fakeMixerServer) VariableAncestors(ctx context.Context, req *pbv1.VariableAncestorsRequest) (*pbv1.VariableAncestorsResponse, error) {
	f.recordContext(ctx)
	return &pbv1.VariableAncestorsResponse{
		Ancestors: []string{req.GetNode(), "dc/g/Root"},
	}, nil
}

// SearchStatVar echoes V1 variable search queries.
func (f *fakeMixerServer) SearchStatVar(ctx context.Context, req *pb.SearchStatVarRequest) (*pb.SearchStatVarResponse, error) {
	f.recordContext(ctx)
	return &pb.SearchStatVarResponse{
		StatVars: []*pb.EntityInfo{
			{Name: req.GetQuery(), Dcid: "Count_Person"},
		},
	}, nil
}

// V2Node returns deterministic graph responses, supports error triggers, echoes custom
// header metadata, and scales response size when given many nodes (for large payload tests).
func (f *fakeMixerServer) V2Node(ctx context.Context, req *pbv2.NodeRequest) (*pbv2.NodeResponse, error) {
	f.recordContext(ctx)
	if f.blockUntilCanceled {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := maybeTriggerError(req.GetProperty()); err != nil {
		return nil, err
	}
	data := make(map[string]*pbv2.LinkedGraph, len(req.GetNodes()))
	surface, toRemote := util.GetMetadata(ctx)
	divert := util.GetSingleHeaderValue(ctx, util.XDivertSpanner)
	for _, node := range req.GetNodes() {
		nodes := []*pb.EntityInfo{
			{
				Dcid:  node,
				Name:  fmt.Sprintf("%s|%s|surface=%s|remote=%t|divert=%s", node, req.GetProperty(), surface, toRemote, divert),
				Types: []string{"County", "AdministrativeArea2"},
			},
		}
		data[node] = &pbv2.LinkedGraph{
			Arcs: map[string]*pbv2.Nodes{
				"name": {Nodes: nodes},
			},
		}
	}
	return &pbv2.NodeResponse{
		Data:      data,
		NextToken: req.GetNextToken(),
	}, nil
}

// V2Observation echoes nested request fields and sets x-response-id plus a non-allowlisted
// header to verify outgoing header filtering.
func (f *fakeMixerServer) V2Observation(ctx context.Context, req *pbv2.ObservationRequest) (*pbv2.ObservationResponse, error) {
	f.recordContext(ctx)
	if err := grpc.SetHeader(ctx, metadata.Pairs(
		responseIDHeader, testResponseID,
		"x-internal-secret", "must-not-leak",
	)); err != nil {
		return nil, err
	}
	byVar := map[string]*pbv2.VariableObservation{}
	for _, v := range req.GetVariable().GetDcids() {
		byEntity := map[string]*pbv2.EntityObservation{}
		for _, e := range req.GetEntity().GetDcids() {
			byEntity[e] = &pbv2.EntityObservation{
				OrderedFacets: []*pbv2.FacetObservation{
					{
						FacetId:  "1",
						ObsCount: 42,
						Observations: []*pb.PointStat{
							{Date: "2024", Value: float64Ptr(123.5)},
						},
					},
				},
			}
		}
		byVar[v] = &pbv2.VariableObservation{ByEntity: byEntity}
	}
	return &pbv2.ObservationResponse{
		ByVariable: byVar,
		Facets: map[string]*pb.Facet{
			"1": {ImportName: strings.Join(req.GetSelect(), ",")},
		},
	}, nil
}

// V2Resolve echoes nodes and property expressions along with X-V2Resolve-Index metadata.
func (f *fakeMixerServer) V2Resolve(ctx context.Context, req *pbv2.ResolveRequest) (*pbv2.ResolveResponse, error) {
	f.recordContext(ctx)
	idx := util.GetSingleHeaderValue(ctx, util.XV2ResolveIndex)
	entities := make([]*pbv2.ResolveResponse_Entity, 0, len(req.GetNodes()))
	for _, n := range req.GetNodes() {
		entities = append(entities, &pbv2.ResolveResponse_Entity{
			Node: n,
			Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
				{Dcid: fmt.Sprintf("resolved:%s:%s:%s", n, req.GetProperty(), idx)},
			},
		})
	}
	return &pbv2.ResolveResponse{Entities: entities}, nil
}

// V2Event echoes event requests.
func (f *fakeMixerServer) V2Event(ctx context.Context, req *pbv2.EventRequest) (*pbv2.EventResponse, error) {
	f.recordContext(ctx)
	return &pbv2.EventResponse{
		EventCollection: &pbv1.EventCollection{
			Events: []*pbv1.EventCollection_Event{
				{Dcid: req.GetNode() + ":" + req.GetProperty()},
			},
		},
	}, nil
}

// FilterStatVarsByEntity echoes filtered stat vars.
func (f *fakeMixerServer) FilterStatVarsByEntity(ctx context.Context, req *pb.FilterStatVarsByEntityRequest) (*pb.FilterStatVarsByEntityResponse, error) {
	f.recordContext(ctx)
	return &pb.FilterStatVarsByEntityResponse{
		StatVars: req.GetStatVars(),
	}, nil
}

// V3Node delegates to V2Node for parity testing.
func (f *fakeMixerServer) V3Node(ctx context.Context, req *pbv2.NodeRequest) (*pbv2.NodeResponse, error) {
	return f.V2Node(ctx, req)
}

// V3Observation delegates to V2Observation for parity testing.
func (f *fakeMixerServer) V3Observation(ctx context.Context, req *pbv2.ObservationRequest) (*pbv2.ObservationResponse, error) {
	return f.V2Observation(ctx, req)
}

// V3Resolve delegates to V2Resolve for parity testing.
func (f *fakeMixerServer) V3Resolve(ctx context.Context, req *pbv2.ResolveRequest) (*pbv2.ResolveResponse, error) {
	return f.V2Resolve(ctx, req)
}

// V3NodeSearch echoes query text.
func (f *fakeMixerServer) V3NodeSearch(ctx context.Context, req *pbv2.NodeSearchRequest) (*pbv2.NodeSearchResponse, error) {
	f.recordContext(ctx)
	return &pbv2.NodeSearchResponse{
		Results: []*pbv2.NodeSearchResult{
			{Node: &pb.EntityInfo{Name: req.GetQuery(), Dcid: "Median_Income_Person"}},
		},
	}, nil
}

// V3SdmxData streams raw SDMX CSV bytes and sets Content-Disposition metadata.
func (f *fakeMixerServer) V3SdmxData(req *sdmxpb.SdmxRestRequest, stream pbs.Mixer_V3SdmxDataServer) error {
	f.recordContext(stream.Context())
	if f.sdmxError != nil {
		return f.sdmxError
	}
	if err := maybeTriggerError(req.GetTail()); err != nil {
		return err
	}
	disp := f.sdmxContentDisp
	if disp == "" {
		disp = `attachment; filename="sdmx.csv"`
	}
	if err := stream.SetHeader(metadata.Pairs(contentDisposHeader, disp)); err != nil {
		return err
	}
	if len(f.sdmxChunks) > 0 {
		for _, chunk := range f.sdmxChunks {
			if err := stream.Send(&httpbody.HttpBody{
				ContentType: "application/vnd.sdmx.data+csv; version=2.0.0",
				Data:        chunk,
			}); err != nil {
				return err
			}
		}
		return f.sdmxPostWriteError
	}
	accept := util.GetSingleHeaderValue(stream.Context(), "accept")
	logSDMX := util.GetSingleHeaderValue(stream.Context(), util.XLogSDMX)
	payload := fmt.Sprintf("DATAFLOW,TAIL,ACCEPT,LOG\nDC,%s,%s,%s\n", req.GetTail(), accept, logSDMX)
	return stream.Send(&httpbody.HttpBody{
		ContentType: "application/vnd.sdmx.data+csv; version=2.0.0",
		Data:        []byte(payload),
	})
}

// V3SdmxAvailability returns raw HttpBody bytes (non-JSON-wrapped) with custom Content-Type.
func (f *fakeMixerServer) V3SdmxAvailability(ctx context.Context, req *sdmxpb.SdmxRestRequest) (*httpbody.HttpBody, error) {
	f.recordContext(ctx)
	if err := maybeTriggerError(req.GetTail()); err != nil {
		return nil, err
	}
	origURI := util.GetSingleHeaderValue(ctx, originalURIHeader)
	if origURI == "" {
		origURI = util.GetSingleHeaderValue(ctx, envoyPathHeader)
	}
	body := fmt.Sprintf(`{"tail":%q,"hasOriginalURI":%t}`, req.GetTail(), origURI != "")
	return &httpbody.HttpBody{
		ContentType: "application/vnd.sdmx.structure+json; version=2.0.0",
		Data:        []byte(body),
	}, nil
}

// maybeTriggerError returns a canonical gRPC status error when token matches an error trigger.
func maybeTriggerError(token string) error {
	switch token {
	case "trigger_invalid":
		return status.Error(codes.InvalidArgument, "bad input")
	case "trigger_not_found":
		return status.Error(codes.NotFound, "missing entity")
	case "trigger_unimplemented":
		return status.Error(codes.Unimplemented, "not enabled")
	case "trigger_internal":
		return status.Error(codes.Internal, "internal boom")
	case "trigger_deadline":
		return status.Error(codes.DeadlineExceeded, "timed out")
	default:
		return nil
	}
}

// float64Ptr returns a pointer to v.
func float64Ptr(v float64) *float64 {
	return &v
}
