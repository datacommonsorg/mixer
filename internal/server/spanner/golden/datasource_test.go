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

package golden

import (
	"context"
	"errors"
	"fmt"
	"path"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/datacommonsorg/mixer/internal/maps"
	pb "github.com/datacommonsorg/mixer/internal/proto"
	sdmxpb "github.com/datacommonsorg/mixer/internal/proto/sdmx"
	pbv1 "github.com/datacommonsorg/mixer/internal/proto/v1"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/server/datasources"
	"github.com/datacommonsorg/mixer/internal/server/dispatcher"
	"github.com/datacommonsorg/mixer/internal/server/pagination"
	"github.com/datacommonsorg/mixer/internal/server/spanner"
	v2 "github.com/datacommonsorg/mixer/internal/server/v2"
	"github.com/datacommonsorg/mixer/internal/store/files"
	"github.com/datacommonsorg/mixer/internal/translator/types"
	"github.com/datacommonsorg/mixer/internal/util"
	"github.com/datacommonsorg/mixer/test"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
)

type mockSpannerClient struct {
	resolveByIDRes                     map[string][]string
	getNodeEdgesRes                    map[string][]*spanner.Edge
	getNodeEdgesErr                    error
	getNodeEdgesCalls                  int
	getNodeEdgesIDs                    [][]string
	checkVariableExistenceRes          [][]string
	checkVariableSourceExistenceRes    [][]string
	checkGroupPlaceExistenceRes        [][]string
	checkVariableSourceExistenceErr    error
	filterNodesByTypeRes               map[string][]string
	getObservationsRes                 []*spanner.Observation
	getObservationsCalls               int
	getObservationsContainedInPlaceRes []*spanner.Observation
}

func (m *mockSpannerClient) GetNodeProps(ctx context.Context, ids []string, out bool) (map[string][]*spanner.Property, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetNodeEdgesByID(ctx context.Context, ids []string, arc *v2.Arc, pageSize, offset int) (map[string][]*spanner.Edge, error) {
	m.getNodeEdgesCalls++
	m.getNodeEdgesIDs = append(m.getNodeEdgesIDs, slices.Clone(ids))
	if m.getNodeEdgesErr != nil {
		return nil, m.getNodeEdgesErr
	}
	return m.getNodeEdgesRes, nil
}
func (m *mockSpannerClient) GetObservations(ctx context.Context, variables []string, entities []string, date string) ([]*spanner.Observation, error) {
	m.getObservationsCalls++
	return m.getObservationsRes, nil
}
func (m *mockSpannerClient) CheckVariableExistence(ctx context.Context, variables []string, entities []string) ([][]string, error) {
	return m.checkVariableExistenceRes, nil
}
func (m *mockSpannerClient) CheckVariableSourceExistence(ctx context.Context, variables []string, sources []string, predicate string) ([][]string, error) {
	if m.checkVariableSourceExistenceErr != nil {
		return nil, m.checkVariableSourceExistenceErr
	}
	return m.checkVariableSourceExistenceRes, nil
}
func (m *mockSpannerClient) CheckVariableGroupPlaceExistence(ctx context.Context, variableGroups []string, entities []string, predicate string) ([][]string, error) {
	return m.checkGroupPlaceExistenceRes, nil
}
func (m *mockSpannerClient) GetObservationsContainedInPlace(ctx context.Context, variables []string, containedInPlace *v2.ContainedInPlace, date string) ([]*spanner.Observation, error) {
	return m.getObservationsContainedInPlaceRes, nil
}
func (m *mockSpannerClient) GetSdmxObservations(ctx context.Context, req *sdmxpb.SdmxDataQuery) (*sdmxpb.SdmxDataResult, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetSdmxAvailability(ctx context.Context, req *sdmxpb.SdmxAvailabilityQuery) (*sdmxpb.SdmxAvailabilityResult, error) {
	return nil, nil
}
func (m *mockSpannerClient) SearchNodes(ctx context.Context, query string, types []string) ([]*spanner.SearchNode, error) {
	return nil, nil
}
func (m *mockSpannerClient) ResolveByID(ctx context.Context, nodes []string, in, out string) (map[string][]string, error) {
	// ResolveByID mocks the Spanner lookup of placeId to DCID.
	// Maps-specific fallbacks are not required for these unit tests.
	return m.resolveByIDRes, nil
}
func (m *mockSpannerClient) Sparql(ctx context.Context, nodes []types.Node, queries []*types.Query, opts *types.QueryOptions) ([][]string, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetProvenanceSummary(ctx context.Context, ids []string) (map[string]map[string]*pb.StatVarSummary_ProvenanceSummary, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetChildTypes(ctx context.Context, ancestors []string) (map[string][]string, error) {
	return nil, nil
}
func (m *mockSpannerClient) SampleChildEntities(ctx context.Context, ancestors []string, childType string, limit int) (map[string][]string, error) {
	return nil, nil
}
func (m *mockSpannerClient) FilterNodesByTypes(ctx context.Context, nodes []string, typeFilters []string) (map[string][]string, error) {
	res := map[string][]string{}
	for _, typeFilter := range typeFilters {
		allowedNodes := m.filterNodesByTypeRes[typeFilter]
		for _, node := range nodes {
			if slices.Contains(allowedNodes, node) {
				res[node] = append(res[node], typeFilter)
			}
		}
	}
	return res, nil
}
func (m *mockSpannerClient) VectorSearchQuery(ctx context.Context, tableName string, limit int, embeddings []float64, numLeaves int, threshold float64, nodeTypes []string, embeddingLabel string) ([]*spanner.VectorSearchResult, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetEventCollectionDate(ctx context.Context, placeID, eventType string) ([]string, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetEventCollectionDcids(ctx context.Context, placeID, eventType, date string) ([]spanner.EventIdWithMagnitudeDcid, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetEventCollection(ctx context.Context, req *pbv1.EventCollectionRequest) (*pbv1.EventCollection, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetStatVarGroupNode(ctx context.Context, nodes []string, includeDefinitions bool) ([]*spanner.StatVarGroupNode, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetFilteredStatVarGroupNode(ctx context.Context, nodes []string, constrainedPlaces []string, constrainedImport string, numEntitiesExistence int, includeDefinitions bool) (map[string]*spanner.FilteredStatVarGroupNode, error) {
	return nil, nil
}
func (m *mockSpannerClient) GetFilteredTopic(ctx context.Context, nodes []string, constrainedPlaces []string, constrainedImport string, numEntitiesExistence int) (map[string]int, error) {
	return nil, nil
}
func (m *mockSpannerClient) Id() string { return "mock" }
func (m *mockSpannerClient) Start()     {}
func (m *mockSpannerClient) Close()     {}
func (m *mockSpannerClient) SpannerStalenessTimestamp() (time.Time, error) {
	return time.Time{}, errors.New("Spanner staleness timestamp not available")
}
func (m *mockSpannerClient) SpannerReadStatus() (pb.SpannerReadMode, time.Time) {
	return pb.SpannerReadMode_NEAR_LIVE, time.Time{}
}

func TestSpannerResolve(t *testing.T) {
	client := test.NewSpannerClient()
	if client == nil {
		client = &mockSpannerClient{
			getNodeEdgesRes: map[string][]*spanner.Edge{
				"geoId/06": {{SubjectID: "geoId/06", Value: "State", Resolved: true}},
			},
		}
	}
	// Minimal RecogPlaceStore for testing
	recogPlaceStore := &files.RecogPlaceStore{
		DcidToNames: map[string][]string{
			"geoId/06": {"California"},
		},
		RecogPlaceMap: map[string]*pb.RecogPlaces{
			"california": {
				Places: []*pb.RecogPlace{
					{
						Dcid: "geoId/06",
						Names: []*pb.RecogPlace_Name{
							{Parts: []string{"california"}},
						},
					},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(client, &spanner.SpannerDataSourceOptions{
		RecogPlaceStore: recogPlaceStore,
		MapsClient:      &maps.FakeMapsClient{},
	})

	t.Parallel()
	ctx := context.Background()
	_, filename, _, _ := runtime.Caller(0)
	goldenDir := path.Join(path.Dir(filename), "datasource")

	for _, c := range []struct {
		req        *pbv2.ResolveRequest
		goldenFile string
	}{
		{
			req: &pbv2.ResolveRequest{
				Nodes:    []string{"California"},
				Property: "<-description->dcid",
			},
			goldenFile: "resolve_description.json",
		},
		{
			req: &pbv2.ResolveRequest{
				Nodes:    []string{"California"},
				Property: "<-description{typeOf:State}->dcid",
			},
			goldenFile: "resolve_description_type_filter.json",
		},
	} {
		got, err := ds.Resolve(ctx, c.req)
		if err != nil {
			t.Fatalf("Resolve error (%v): %v", c.goldenFile, err)
		}

		if test.GenerateGolden {
			test.UpdateProtoGolden(got, goldenDir, c.goldenFile)
			continue
		}

		var want pbv2.ResolveResponse
		if err = test.ReadJSON(goldenDir, c.goldenFile, &want); err != nil {
			t.Fatalf("ReadJSON error (%v): %v", c.goldenFile, err)
		}

		cmpOpts := cmp.Options{
			protocmp.Transform(),
		}
		if diff := cmp.Diff(got, &want, cmpOpts); diff != "" {
			t.Errorf("%v payload mismatch:\n%v", c.goldenFile, diff)
		}
	}
}

func TestSpannerResolveDescriptionPreservesPopulationOrder(t *testing.T) {
	const (
		mountainViewCalifornia = "geoId/0649670"
		mountainViewArkansas   = "geoId/0547540"
	)

	recogPlaceStore := &files.RecogPlaceStore{
		DcidToNames: map[string][]string{
			mountainViewCalifornia: {"Mountain View"},
			mountainViewArkansas:   {"Mountain View"},
		},
		RecogPlaceMap: map[string]*pb.RecogPlaces{
			"mountain": {
				Places: []*pb.RecogPlace{
					{
						Dcid:       mountainViewArkansas,
						Population: 10,
						Names: []*pb.RecogPlace_Name{
							{Parts: []string{"mountain", "view"}},
						},
					},
					{
						Dcid:       mountainViewCalifornia,
						Population: 100,
						Names: []*pb.RecogPlace_Name{
							{Parts: []string{"mountain", "view"}},
						},
					},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(&mockSpannerClient{}, &spanner.SpannerDataSourceOptions{
		RecogPlaceStore: recogPlaceStore,
		MapsClient:      &maps.FakeMapsClient{},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"Mountain View"},
		Property: "<-description->dcid",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}
	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "Mountain View",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{Dcid: mountainViewCalifornia},
					{Dcid: mountainViewArkansas},
				},
			},
		},
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("Resolve() mismatch (-want +got):\n%s", diff)
	}
}

func TestSpannerNode(t *testing.T) {
	client := test.NewSpannerClient()
	if client == nil {
		return
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	t.Parallel()
	ctx := context.Background()
	_, filename, _, _ := runtime.Caller(0)
	goldenDir := path.Join(path.Dir(filename), "datasource")

	for _, c := range []struct {
		req        *pbv2.NodeRequest
		goldenFile string
	}{
		{
			req: &pbv2.NodeRequest{
				Nodes:    []string{"Person", "Count_Person"},
				Property: "->",
			},
			goldenFile: "node_properties.json",
		},
		{
			req: &pbv2.NodeRequest{
				Nodes:    []string{"Monthly_Average_RetailPrice_Electricity_Residential", "Aadhaar", "foo"},
				Property: "->[typeOf, name, statType]",
			},
			goldenFile: "node_property_values.json",
		},
	} {
		got, err := ds.Node(ctx, c.req, datasources.DefaultPageSize)
		if err != nil {
			t.Fatalf("Node error (%v): %v", c.goldenFile, err)
		}

		if test.GenerateGolden {
			test.UpdateProtoGolden(got, goldenDir, c.goldenFile)
			return
		}

		var want pbv2.NodeResponse
		if err = test.ReadJSON(goldenDir, c.goldenFile, &want); err != nil {
			t.Fatalf("ReadJSON error (%v): %v", c.goldenFile, err)
		}

		cmpOpts := cmp.Options{
			protocmp.Transform(),
		}
		if diff := cmp.Diff(got, &want, cmpOpts); diff != "" {
			t.Errorf("%v payload mismatch:\n%v", c.goldenFile, diff)
		}
	}
}

func TestSpannerSparql(t *testing.T) {
	client := test.NewSpannerClient()
	if client == nil {
		return
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	t.Parallel()
	ctx := context.Background()
	_, filename, _, _ := runtime.Caller(0)
	goldenDir := path.Join(path.Dir(filename), "datasource")

	for _, c := range []struct {
		req        *pb.SparqlRequest
		goldenFile string
	}{
		{
			req: &pb.SparqlRequest{
				Query: `SELECT ?name
		                WHERE {
		                  ?country typeOf Country .
		                  ?country name ?name .
		                }
		                ORDER BY DESC(?name)
		                LIMIT 10
						`,
			},
			goldenFile: "sparql_country_names_desc.json",
		},
		{
			req: &pb.SparqlRequest{
				Query: `SELECT ?dcid ?name
                WHERE {
                  ?state typeOf State .
				  ?state dcid geoId/10 .
                  ?dcid containedInPlace ?state .
				  ?dcid typeOf County .
				  ?dcid name ?name .
                }
                ORDER BY ASC(?dcid)
				`,
			},
			goldenFile: "sparql_delaware_counties.json",
		},
	} {
		got, err := ds.Sparql(ctx, c.req)
		if err != nil {
			t.Fatalf("Sparql error (%v): %v", c.goldenFile, err)
		}

		if test.GenerateGolden {
			test.UpdateProtoGolden(got, goldenDir, c.goldenFile)
			return
		}

		var want pb.QueryResponse
		if err = test.ReadJSON(goldenDir, c.goldenFile, &want); err != nil {
			t.Fatalf("ReadJSON error (%v): %v", c.goldenFile, err)
		}

		cmpOpts := cmp.Options{
			protocmp.Transform(),
		}
		if diff := cmp.Diff(got, &want, cmpOpts); diff != "" {
			t.Errorf("%v payload mismatch:\n%v", c.goldenFile, diff)
		}
	}
}

func TestSpannerEvent(t *testing.T) {
	client := test.NewSpannerClient()
	if client == nil {
		return
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	t.Parallel()
	ctx := context.Background()
	_, filename, _, _ := runtime.Caller(0)
	goldenDir := path.Join(path.Dir(filename), "datasource")

	for _, c := range []struct {
		req        *pbv2.EventRequest
		goldenFile string
	}{
		{
			req: &pbv2.EventRequest{
				Node:     "country/LBR",
				Property: "<-location{typeOf:FireEvent}->date",
			},
			goldenFile: "event_collection_date_lbr.json",
		},
		{
			req: &pbv2.EventRequest{
				Node:     "country/LBR",
				Property: "<-location{typeOf:FireEvent,date:2020-10}",
			},
			goldenFile: "event_collection_lbr.json",
		},
		{
			req: &pbv2.EventRequest{
				Node:     "country/LBR",
				Property: "<-location{typeOf:FireEvent,date:2020-10,area:100#200#SquareKilometer}",
			},
			goldenFile: "event_collection_lbr_filtered.json",
		},
	} {
		got, err := ds.Event(ctx, c.req)
		if err != nil {
			t.Fatalf("Event error (%v): %v", c.goldenFile, err)
		}
		// Trim to 10 events to avoid very large golden files.
		if got.EventCollection != nil && len(got.EventCollection.Events) > 10 {
			got.EventCollection.Events = got.EventCollection.Events[:10]
		}

		if test.GenerateGolden {
			test.UpdateProtoGolden(got, goldenDir, c.goldenFile)
			continue
		}

		var want pbv2.EventResponse
		if err = test.ReadJSON(goldenDir, c.goldenFile, &want); err != nil {
			t.Fatalf("ReadJSON error (%v): %v", c.goldenFile, err)
		}

		cmpOpts := cmp.Options{
			protocmp.Transform(),
		}
		if diff := cmp.Diff(got, &want, cmpOpts); diff != "" {
			t.Errorf("%v payload mismatch:\n%v", c.goldenFile, diff)
		}
	}
}

func TestSpannerObservation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, filename, _, _ := runtime.Caller(0)
	goldenDir := path.Join(path.Dir(filename), "datasource")

	for _, c := range []struct {
		desc              string
		req               *pbv2.ObservationRequest
		mockRes           [][]string
		mockGroupRes      [][]string
		mockGroupPlaceRes [][]string
		mockGroupErr      error
		mockTypes         map[string][]string
		goldenFile        string
		wantErr           bool
	}{
		{
			desc: "Basic existence check (single entity)",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{"Count_Person", "Median_Income_Person", "NonExistent"},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"geoId/06"},
				},
				Select: []string{"variable", "entity"},
			},
			mockRes: [][]string{
				{"Count_Person", "geoId/06"},
				{"Median_Income_Person", "geoId/06"},
			},
			goldenFile: "observation_existence.json",
		},
		{
			desc: "Existence check for StatVarGroup",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{"dc/g/Root"},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"dc/s/WorldBank"},
				},
				Select: []string{"variable", "entity"},
			},
			mockTypes: map[string][]string{
				"StatVarGroup": {"dc/g/Root"},
			},
			mockGroupRes: [][]string{
				{"dc/g/Root", "dc/s/WorldBank"},
			},
			goldenFile: "observation_existence_svg.json",
		},
		{
			desc: "Multi-entity existence check",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{"Count_Person"},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"geoId/06", "geoId/01"},
				},
				Select: []string{"variable", "entity"},
			},
			mockRes: [][]string{
				{"Count_Person", "geoId/06"},
				{"Count_Person", "geoId/01"},
			},
			goldenFile: "observation_existence_multi_entity.json",
		},
		{
			desc: "No variables requested (returns all vars for entity)",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"geoId/06"},
				},
				Select: []string{"variable", "entity"},
			},
			mockRes: [][]string{
				{"Count_Person", "geoId/06"},
				{"Median_Income_Person", "geoId/06"},
			},
			goldenFile: "observation_existence_no_vars.json",
		},
		{
			desc: "No variables requested with facet (returns all vars for entity)",
			req: &pbv2.ObservationRequest{
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"geoId/06"},
				},
				Select: []string{"variable", "entity", "facet"},
			},
			mockRes: [][]string{
				{"Count_Person", "geoId/06"},
				{"Median_Income_Person", "geoId/06"},
			},
			goldenFile: "observation_existence_no_vars.json",
		},
		{
			desc: "Single entity existence check",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{"Count_Person"},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"geoId/06"},
				},
				Select: []string{"variable", "entity"},
			},
			mockRes: [][]string{
				{"Count_Person", "geoId/06"},
			},
			goldenFile: "observation_existence_single.json",
		},
		{
			desc: "No entities requested (error case)",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{"Count_Person"},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{},
				},
				Select: []string{"variable", "entity"},
			},
			mockRes: [][]string{},
			wantErr: true,
		},
		{
			desc: "Existence check for StatVarGroup and Place",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{"dc/g/Root"},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"geoId/06"},
				},
				Select: []string{"variable", "entity"},
			},
			mockTypes: map[string][]string{
				"StatVarGroup": {"dc/g/Root"},
			},
			mockGroupPlaceRes: [][]string{
				{"dc/g/Root", "geoId/06"},
			},
			goldenFile: "observation_existence_svg_place.json",
			wantErr:    false,
		},
		{
			desc: "Existence check for Topic and Place",
			req: &pbv2.ObservationRequest{
				Variable: &pbv2.DcidOrExpression{
					Dcids: []string{"dc/topic/Root"},
				},
				Entity: &pbv2.DcidOrExpression{
					Dcids: []string{"geoId/06"},
				},
				Select: []string{"variable", "entity"},
			},
			mockTypes: map[string][]string{
				"Topic": {"dc/topic/Root"},
			},
			mockGroupPlaceRes: [][]string{
				{"dc/topic/Root", "geoId/06"},
			},
			goldenFile: "observation_existence_topic_place.json",
			wantErr:    false,
		},
	} {
		client := &mockSpannerClient{
			checkVariableExistenceRes:       c.mockRes,
			checkVariableSourceExistenceRes: c.mockGroupRes,
			checkVariableSourceExistenceErr: c.mockGroupErr,
			filterNodesByTypeRes:            c.mockTypes,
			checkGroupPlaceExistenceRes:     c.mockGroupPlaceRes,
		}
		ds := spanner.NewSpannerDataSource(client, nil)

		got, err := ds.Observation(ctx, c.req)
		if (err != nil) != c.wantErr {
			t.Fatalf("%s: Observation error = %v, wantErr %v", c.desc, err, c.wantErr)
		}
		if c.wantErr {
			continue
		}

		if test.GenerateGolden {
			test.UpdateProtoGolden(got, goldenDir, c.goldenFile)
			continue
		}

		var want pbv2.ObservationResponse
		if err = test.ReadJSON(goldenDir, c.goldenFile, &want); err != nil {
			t.Fatalf("%s: ReadJSON error (%v): %v", c.desc, c.goldenFile, err)
		}

		cmpOpts := cmp.Options{
			protocmp.Transform(),
		}
		if diff := cmp.Diff(got, &want, cmpOpts); diff != "" {
			t.Errorf("%s: %v payload mismatch:\n%v", c.desc, c.goldenFile, diff)
		}
	}
}

func TestSpannerObservationNoVariablesDoesNotFetchValues(t *testing.T) {
	t.Parallel()

	client := &mockSpannerClient{}
	ds := spanner.NewSpannerDataSource(client, nil)
	got, err := ds.Observation(context.Background(), &pbv2.ObservationRequest{
		Entity: &pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}},
		Select: []string{"variable", "entity", "date", "value"},
	})
	if err != nil {
		t.Fatalf("Observation() returned error: %v", err)
	}
	if client.getObservationsCalls != 0 {
		t.Fatalf("GetObservations() called %d times, want 0", client.getObservationsCalls)
	}
	if diff := cmp.Diff(&pbv2.ObservationResponse{}, got, protocmp.Transform()); diff != "" {
		t.Errorf("Observation() response mismatch (-want +got):\n%s", diff)
	}
}

func TestSpannerObservation_SkipsProvenanceURLLookupWhenPresent(t *testing.T) {
	ctx := context.Background()
	client := &mockSpannerClient{
		getObservationsRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06",
				FacetId:          "facet-1",
				ProvenanceID:     "dc/base/prov-1",
				ProvenanceURL:    "https://legacy.test/source",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	resp, err := ds.Observation(ctx, observationHydrationRequest(&pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}}))
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}
	if got := client.getNodeEdgesCalls; got != 0 {
		t.Fatalf("GetNodeEdgesByID calls = %d, want 0", got)
	}
	if got, want := resp.GetFacets()["facet-1"].GetProvenanceUrl(), "https://legacy.test/source"; got != want {
		t.Fatalf("facet provenanceUrl = %q, want %q", got, want)
	}
}

func TestSpannerObservation_HydratesMissingProvenanceURLs(t *testing.T) {
	ctx := context.Background()
	client := &mockSpannerClient{
		getNodeEdgesRes: map[string][]*spanner.Edge{
			"dc/base/prov-1": {
				{Predicate: "url", Value: "https://resolved.test/source", Resolved: true},
			},
		},
		getObservationsRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06",
				FacetId:          "facet-1",
				ProvenanceID:     "dc/base/prov-1",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
			{
				VariableMeasured: "Median_Income_Person",
				ObservationAbout: "geoId/06",
				FacetId:          "facet-2",
				ProvenanceID:     "dc/base/prov-1",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "67890"},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	resp, err := ds.Observation(ctx, observationHydrationRequest(&pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}}))
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}
	if got := client.getNodeEdgesCalls; got != 1 {
		t.Fatalf("GetNodeEdgesByID calls = %d, want 1", got)
	}
	if got, want := client.getNodeEdgesIDs[0], []string{"dc/base/prov-1"}; !slices.Equal(got, want) {
		t.Fatalf("GetNodeEdgesByID ids = %v, want %v", got, want)
	}
	for _, facetID := range []string{"facet-1", "facet-2"} {
		if got, want := resp.GetFacets()[facetID].GetProvenanceUrl(), "https://resolved.test/source"; got != want {
			t.Fatalf("%s provenanceUrl = %q, want %q", facetID, got, want)
		}
	}
}

func TestSpannerObservation_MissingProvenanceURLEdgeDoesNotFail(t *testing.T) {
	ctx := context.Background()
	client := &mockSpannerClient{
		getNodeEdgesRes: map[string][]*spanner.Edge{},
		getObservationsRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06",
				FacetId:          "facet-1",
				ProvenanceID:     "dc/base/prov-1",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	resp, err := ds.Observation(ctx, observationHydrationRequest(&pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}}))
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}
	if got := resp.GetFacets()["facet-1"].GetProvenanceUrl(); got != "" {
		t.Fatalf("facet provenanceUrl = %q, want empty", got)
	}
}

func TestSpannerObservation_ProvenanceURLLookupErrorFails(t *testing.T) {
	ctx := context.Background()
	client := &mockSpannerClient{
		getNodeEdgesErr: errors.New("node lookup failed"),
		getObservationsRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06",
				FacetId:          "facet-1",
				ProvenanceID:     "dc/base/prov-1",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	_, err := ds.Observation(ctx, observationHydrationRequest(&pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}}))
	if err == nil || !strings.Contains(err.Error(), "error resolving provenance URLs") {
		t.Fatalf("Observation error = %v, want provenance URL lookup error", err)
	}
}

func TestSpannerObservation_HydratesBeforeDomainFilter(t *testing.T) {
	ctx := context.Background()
	client := &mockSpannerClient{
		getNodeEdgesRes: map[string][]*spanner.Edge{
			"dc/base/prov-1": {
				{Predicate: "url", Value: "https://source.example.org/data", Resolved: true},
			},
			"dc/base/prov-2": {
				{Predicate: "url", Value: "https://other.test/data", Resolved: true},
			},
		},
		getObservationsRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06",
				FacetId:          "facet-1",
				ProvenanceID:     "dc/base/prov-1",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06",
				FacetId:          "facet-2",
				ProvenanceID:     "dc/base/prov-2",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "67890"},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(client, nil)
	req := observationHydrationRequest(&pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}})
	req.Filter = &pbv2.FacetFilter{Domains: []string{"example.org"}}

	resp, err := ds.Observation(ctx, req)
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}
	if _, ok := resp.GetFacets()["facet-1"]; !ok {
		t.Fatal("facet-1 missing, want domain-matching facet")
	}
	if _, ok := resp.GetFacets()["facet-2"]; ok {
		t.Fatal("facet-2 present, want non-matching domain filtered out")
	}
}

func TestSpannerObservation_HydratesContainedInPlaceProvenanceURL(t *testing.T) {
	ctx := context.Background()
	client := &mockSpannerClient{
		getNodeEdgesRes: map[string][]*spanner.Edge{
			"dc/base/prov-1": {
				{Predicate: "url", Value: "https://contained.test/source", Resolved: true},
			},
		},
		getObservationsContainedInPlaceRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06001",
				FacetId:          "facet-1",
				ProvenanceID:     "dc/base/prov-1",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
		},
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	resp, err := ds.Observation(ctx, observationHydrationRequest(&pbv2.DcidOrExpression{Expression: "geoId/06<-containedInPlace+{typeOf:County}"}))
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}
	if got, want := resp.GetFacets()["facet-1"].GetProvenanceUrl(), "https://contained.test/source"; got != want {
		t.Fatalf("facet provenanceUrl = %q, want %q", got, want)
	}
}

func observationHydrationRequest(entity *pbv2.DcidOrExpression) *pbv2.ObservationRequest {
	return &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{"Count_Person", "Median_Income_Person"}},
		Entity:   entity,
		Select:   []string{"variable", "entity", "date", "value", "facet"},
	}
}

func TestBulkVariableGroupInfo_Filtering(t *testing.T) {
	ctx := context.Background()

	// Setup mock to return specific nodes for specific types
	client := &mockSpannerClient{
		filterNodesByTypeRes: map[string][]string{
			"StatVarGroup": {"dc/g/Demographics", "WHO/Root"},
			"Topic":        {"dc/topic/Demographics"},
		},
	}
	ds := spanner.NewSpannerDataSource(client, nil)

	// Test Case 1: Valid SVGs including WHO/Root
	req1 := &pbv1.BulkVariableGroupInfoRequest{
		Nodes: []string{"dc/g/Demographics", "WHO/Root"},
	}
	_, err := ds.BulkVariableGroupInfo(ctx, req1)
	// We expect no error here regarding node validation
	if err != nil && strings.Contains(err.Error(), "is not a valid StatVarGroup") {
		t.Errorf("Expected WHO/Root to be valid, got error: %v", err)
	}

	// Test Case 2: Invalid node (neither SVG nor Topic) should return empty result without duplication
	req2 := &pbv1.BulkVariableGroupInfoRequest{
		Nodes: []string{"InvalidNode", "InvalidNode"},
	}
	resp, err := ds.BulkVariableGroupInfo(ctx, req2)
	if err != nil {
		t.Errorf("Expected no error for InvalidNode, got: %v", err)
	}
	count := 0
	for _, data := range resp.GetData() {
		if data.Node == "InvalidNode" {
			count++
			if data.Info != nil && (data.Info.AbsoluteName != "" || len(data.Info.ChildStatVars) > 0) {
				t.Errorf("Expected empty result for InvalidNode, got: %v", data.Info)
			}
		}
	}
	if count != 1 {
		t.Errorf("Expected exactly one InvalidNode in response, got: %d", count)
	}

	// Test Case 3: Mixed nodes (Topics and SVGs)
	req3 := &pbv1.BulkVariableGroupInfoRequest{
		Nodes: []string{"dc/g/Demographics", "dc/topic/Demographics"},
	}
	_, err = ds.BulkVariableGroupInfo(ctx, req3)
	if err == nil || !strings.Contains(err.Error(), "cannot mix Topic and StatVarGroup nodes") {
		t.Errorf("Expected error for mixed nodes, got: %v", err)
	}

	// Test Case 4: Excluded node should return empty result
	req4 := &pbv1.BulkVariableGroupInfoRequest{
		Nodes: []string{"dc/g/Hidden"},
	}
	// Update mock to return it as a StatVarGroup
	client.filterNodesByTypeRes["StatVarGroup"] = append(client.filterNodesByTypeRes["StatVarGroup"], "dc/g/Hidden")

	resp4, err := ds.BulkVariableGroupInfo(ctx, req4)
	if err != nil {
		t.Errorf("Expected no error for ExcludedNode, got: %v", err)
	}
	found := false
	for _, data := range resp4.GetData() {
		if data.Node == "dc/g/Hidden" {
			found = true
			if data.Info != nil && (data.Info.AbsoluteName != "" || len(data.Info.ChildStatVars) > 0) {
				t.Errorf("Expected empty result for ExcludedNode, got: %v", data.Info)
			}
		}
	}
	if !found {
		t.Errorf("Expected ExcludedNode in response, but it was missing")
	}
}

// TODO: Move unit tests to a separate test file since this file is meant for golden tests.
func TestSpannerObservation_ExpressionExpansion(t *testing.T) {
	ctx := context.Background()

	// Mock Spanner client
	client := &mockSpannerClient{
		// Mock GetNodeEdgesByID to return local child places
		getNodeEdgesRes: map[string][]*spanner.Edge{
			"geoId/06": {
				{Value: "geoId/06002", Predicate: "linkedContainedInPlace"},
			},
		},
		// Mock GetObservations to return observations for merged list
		getObservationsRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06001", // Remote place
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06002", // Local place
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "67890"},
				},
			},
		},
	}

	ds := spanner.NewSpannerDataSource(client, nil)

	// Test Case 1: Expression with Remote Data in Context
	req := &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{"Count_Person"}},
		Entity:   &pbv2.DcidOrExpression{Expression: "geoId/06<-containedInPlace+{typeOf:County}"},
		Select:   []string{"variable", "entity", "value"},
	}

	// Add remote DCIDs to context
	remoteDCIDs := []string{"geoId/06001"}
	ctxWithRemote := context.WithValue(ctx, dispatcher.RelationExpressionExpandedEntities, remoteDCIDs)

	resp, err := ds.Observation(ctxWithRemote, req)
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}

	if resp == nil {
		t.Fatal("Expected non-nil response")
		return
	}

	// Verify that we have data for both geoId/06001 and geoId/06002
	byVariable := resp.ByVariable
	if byVariable == nil {
		t.Fatal("Expected ByVariable to be populated")
	}
	countPerson, ok := byVariable["Count_Person"]
	if !ok {
		t.Fatal("Expected Count_Person in response")
	}
	byEntity := countPerson.ByEntity
	if byEntity == nil {
		t.Fatal("Expected ByEntity to be populated")
	}

	if _, ok := byEntity["geoId/06001"]; !ok {
		t.Errorf("Expected data for geoId/06001 (remote place)")
	}
	if _, ok := byEntity["geoId/06002"]; !ok {
		t.Errorf("Expected data for geoId/06002 (local place)")
	}
}

func TestSpannerObservation_ExpressionExpansion_Fallback(t *testing.T) {
	ctx := context.Background()

	// Mock Spanner client
	client := &mockSpannerClient{
		// Mock GetObservationsContainedInPlace to return observations
		getObservationsContainedInPlaceRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06002", // Local place
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "67890"},
				},
			},
		},
	}

	ds := spanner.NewSpannerDataSource(client, nil)

	req := &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{"Count_Person"}},
		Entity:   &pbv2.DcidOrExpression{Expression: "geoId/06<-containedInPlace+{typeOf:County}"},
		Select:   []string{"variable", "entity", "value"},
	}

	resp, err := ds.Observation(ctx, req)
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}

	if resp == nil {
		t.Fatal("Expected non-nil response")
		return
	}

	byVariable := resp.ByVariable
	countPerson := byVariable["Count_Person"]
	byEntity := countPerson.ByEntity

	if _, ok := byEntity["geoId/06002"]; !ok {
		t.Errorf("Expected data for geoId/06002 (local place)")
	}
}

func TestSpannerObservation_NoExpression(t *testing.T) {
	ctx := context.Background()

	// Mock Spanner client
	client := &mockSpannerClient{
		// Mock GetObservations to return observations
		getObservationsRes: []*spanner.Observation{
			{
				VariableMeasured: "Count_Person",
				ObservationAbout: "geoId/06",
				Observations: []*spanner.DateValue{
					{Date: "2020", Value: "12345"},
				},
			},
		},
	}

	ds := spanner.NewSpannerDataSource(client, nil)

	req := &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{"Count_Person"}},
		Entity:   &pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}},
		Select:   []string{"variable", "entity", "value"},
	}

	resp, err := ds.Observation(ctx, req)
	if err != nil {
		t.Fatalf("Observation failed: %v", err)
	}

	if resp == nil {
		t.Fatal("Expected non-nil response")
		return
	}

	byVariable := resp.ByVariable
	countPerson := byVariable["Count_Person"]
	byEntity := countPerson.ByEntity

	if _, ok := byEntity["geoId/06"]; !ok {
		t.Errorf("Expected data for geoId/06")
	}
}

func TestSpannerFilterStatVarsByEntity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, filename, _, _ := runtime.Caller(0)
	goldenDir := path.Join(path.Dir(filename), "datasource")

	for _, c := range []struct {
		desc       string
		req        *pb.FilterStatVarsByEntityRequest
		mockExist  [][]string
		goldenFile string
	}{
		{
			desc: "Happy path - Filter SVs",
			req: &pb.FilterStatVarsByEntityRequest{
				StatVars: []*pb.EntityInfo{
					{Dcid: "Count_Person"},
					{Dcid: "Median_Income_Person"},
					{Dcid: "NonExistent"},
				},
				Entities: []string{"geoId/06"},
			},
			mockExist: [][]string{
				{"Count_Person", "geoId/06"},
				{"Median_Income_Person", "geoId/06"},
			},
			goldenFile: "filter_stat_vars_happy.json",
		},
		{
			desc: "Empty entities list",
			req: &pb.FilterStatVarsByEntityRequest{
				StatVars: []*pb.EntityInfo{
					{Dcid: "Count_Person"},
				},
				Entities: []string{},
			},
			mockExist:  [][]string{},
			goldenFile: "filter_stat_vars_empty_entities.json",
		},
		{
			desc: "Empty stat vars list",
			req: &pb.FilterStatVarsByEntityRequest{
				StatVars: []*pb.EntityInfo{},
				Entities: []string{"geoId/06"},
			},
			mockExist:  [][]string{},
			goldenFile: "filter_stat_vars_empty_statvars.json",
		},
		{
			desc: "Zero matches from DB",
			req: &pb.FilterStatVarsByEntityRequest{
				StatVars: []*pb.EntityInfo{
					{Dcid: "Count_Person"},
				},
				Entities: []string{"geoId/06"},
			},
			mockExist:  [][]string{},
			goldenFile: "filter_stat_vars_no_matches.json",
		},
		{
			desc: "Multiple entities",
			req: &pb.FilterStatVarsByEntityRequest{
				StatVars: []*pb.EntityInfo{
					{Dcid: "Count_Person"},
					{Dcid: "Median_Income_Person"},
				},
				Entities: []string{"geoId/06", "geoId/08"},
			},
			mockExist: [][]string{
				{"Count_Person", "geoId/06"},
				{"Median_Income_Person", "geoId/08"},
			},
			goldenFile: "filter_stat_vars_multi_entity.json",
		},
	} {
		t.Run(c.desc, func(t *testing.T) {
			client := &mockSpannerClient{
				checkVariableExistenceRes: c.mockExist,
			}
			ds := spanner.NewSpannerDataSource(client, nil)

			got, err := ds.FilterStatVarsByEntity(ctx, c.req)
			if err != nil {
				t.Fatalf("FilterStatVarsByEntity error: %v", err)
			}

			if test.GenerateGolden {
				test.UpdateProtoGolden(got, goldenDir, c.goldenFile)
				return
			}

			var want pb.FilterStatVarsByEntityResponse
			if err = test.ReadJSON(goldenDir, c.goldenFile, &want); err != nil {
				t.Fatalf("ReadJSON error (%v): %v", c.goldenFile, err)
			}

			cmpOpts := cmp.Options{
				protocmp.Transform(),
			}
			if diff := cmp.Diff(got, &want, cmpOpts); diff != "" {
				t.Errorf("%v payload mismatch:\n%v", c.goldenFile, diff)
			}
		})
	}
}

func TestSpannerNode_DanglingEdges(t *testing.T) {
	ctx := context.Background()

	// Mock Spanner client
	client := &mockSpannerClient{
		getNodeEdgesRes: map[string][]*spanner.Edge{
			"geoId/06": {
				{
					SubjectID: "geoId/06",
					Predicate: "containedInPlace",
					ObjectID:  "unresolved_geo_entity",
					Resolved:  false,
				},
			},
		},
	}

	ds := spanner.NewSpannerDataSource(client, nil)

	req := &pbv2.NodeRequest{
		Nodes:    []string{"geoId/06"},
		Property: "->containedInPlace",
	}

	got, err := ds.Node(ctx, req, 100)
	if err != nil {
		t.Fatalf("Node failed: %v", err)
	}

	if got == nil {
		t.Fatal("Expected non-nil response")
	}

	nodes := got.Data["geoId/06"].Arcs["containedInPlace"].Nodes
	if len(nodes) != 1 {
		t.Fatalf("Expected 1 node, got %d", len(nodes))
	}

	if nodes[0].Dcid != "unresolved_geo_entity" {
		t.Errorf("Expected Dcid 'unresolved_geo_entity', got '%s'", nodes[0].Dcid)
	}

	if len(nodes[0].Types) != 1 || nodes[0].Types[0] != "Thing" {
		t.Errorf("Expected Types ['Thing'], got %v", nodes[0].Types)
	}
}

func TestSpannerNode_ExhaustedSourceDoesNotRestart(t *testing.T) {
	ctx := context.Background()

	client := &mockSpannerClient{}
	ds := spanner.NewSpannerDataSource(client, nil)

	// MergeMultiNode drops a source from the merged token once it stops
	// returning a cursor, so a later page carries a cursor for other sources
	// only. This source must return nothing rather than restart at offset 0.
	nextToken, err := util.EncodeProto(&pbv2.Pagination{
		Info: []*pbv2.Pagination_DataSourceInfo{
			{
				Id: "spanner-other",
				DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
					SpannerInfo: &pbv2.SpannerInfo{Offset: 100},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("util.EncodeProto() error = %v", err)
	}

	req := &pbv2.NodeRequest{
		Nodes:     []string{"geoId/06"},
		Property:  "->containedInPlace",
		NextToken: nextToken,
	}

	got, err := ds.Node(ctx, req, 100)
	if err != nil {
		t.Fatalf("Node() error = %v", err)
	}

	cmpOpts := cmp.Options{
		protocmp.Transform(),
	}
	if diff := cmp.Diff(got, &pbv2.NodeResponse{}, cmpOpts); diff != "" {
		t.Errorf("Node() payload mismatch:\n%v", diff)
	}
	if client.getNodeEdgesCalls != 0 {
		t.Errorf("Node() issued %d edge queries, want 0", client.getNodeEdgesCalls)
	}
}

func TestSpannerNode_InvalidNextToken(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name        string
		offset      int32
		wantMessage string
	}{
		{
			name:        "negative offset",
			offset:      -1,
			wantMessage: "invalid pagination token: spanner offset must be non-negative",
		},
		{
			name:        "offset exceeds maximum",
			offset:      pagination.MaxSpannerOffset + 1,
			wantMessage: fmt.Sprintf("invalid pagination token: spanner offset exceeds maximum of %d", pagination.MaxSpannerOffset),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockSpannerClient{}
			ds := spanner.NewSpannerDataSource(client, nil)

			nextToken, err := util.EncodeProto(&pbv2.Pagination{
				Info: []*pbv2.Pagination_DataSourceInfo{
					{
						Id: ds.Id(),
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: tc.offset},
						},
					},
				},
			})
			if err != nil {
				t.Fatalf("util.EncodeProto() error = %v", err)
			}

			req := &pbv2.NodeRequest{
				Nodes:     []string{"geoId/06"},
				Property:  "->containedInPlace",
				NextToken: nextToken,
			}

			_, err = ds.Node(ctx, req, datasources.DefaultPageSize)
			st := status.Convert(err)
			if st.Code() != codes.InvalidArgument {
				t.Fatalf("Node() code = %v, want %v (err: %v)", st.Code(), codes.InvalidArgument, err)
			}
			// The decode error is returned as-is, so the status text is not nested.
			if st.Message() != tc.wantMessage {
				t.Errorf("Node() message = %q, want %q", st.Message(), tc.wantMessage)
			}
			if client.getNodeEdgesCalls != 0 {
				t.Errorf("Node() issued %d edge queries, want 0", client.getNodeEdgesCalls)
			}
		})
	}
}
