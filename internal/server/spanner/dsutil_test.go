// Copyright 2025 Google LLC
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

package spanner

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/datacommonsorg/mixer/internal/merger"
	pb "github.com/datacommonsorg/mixer/internal/proto"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/server/datasource"
	"github.com/datacommonsorg/mixer/internal/server/pagination"
	v2 "github.com/datacommonsorg/mixer/internal/server/v2"
	"github.com/datacommonsorg/mixer/internal/util"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestAddOptimizationsToNodeRequest(t *testing.T) {
	cmpOpts := cmp.Options{
		protocmp.Transform(),
	}

	for _, c := range []struct {
		description string
		in          *v2.Arc
		out         *v2.Arc
		artifacts   *nodeArtifacts
	}{
		{
			"no change",
			&v2.Arc{
				SingleProp: "name",
			},
			&v2.Arc{
				SingleProp: "name",
			},
			&nodeArtifacts{},
		},
		{
			"linkedContainedInPlace",
			&v2.Arc{
				SingleProp: "containedInPlace",
				Decorator:  "+",
				Filter: map[string][]string{
					"typeOf": {"State"},
				},
			},
			&v2.Arc{
				SingleProp: "linkedContainedInPlace",
				Filter: map[string][]string{
					"typeOf": {"State"},
				},
			},
			&nodeArtifacts{
				chainProp: "containedInPlace",
			},
		},
	} {
		actual := addOptimizationsToNodeRequest(c.in)

		if diff := cmp.Diff(c.in, c.out, cmpOpts); diff != "" {
			t.Errorf("ProcessNodeRequest(%v) got diff: %s", c.in, diff)
		}

		if !reflect.DeepEqual(actual, c.artifacts) {
			t.Errorf("Artifacts are not equal.\nExpected: %+v\nActual:   %+v", c.artifacts, actual)
		}
	}
}

func TestRemoveOptimizationsFromNodeResponse(t *testing.T) {
	cmpOpts := cmp.Options{
		protocmp.Transform(),
	}

	for _, c := range []struct {
		description string
		in          *pbv2.NodeResponse
		artifacts   *nodeArtifacts
		out         *pbv2.NodeResponse
	}{
		{
			"no change",
			&pbv2.NodeResponse{
				Data: map[string]*pbv2.LinkedGraph{
					"dcid1": {
						Arcs: map[string]*pbv2.Nodes{
							"name": {
								Nodes: []*pb.EntityInfo{
									{
										Value:        "name1",
										ProvenanceId: "dc/base/test",
									},
								},
							},
						},
					},
				},
			},
			&nodeArtifacts{},
			&pbv2.NodeResponse{
				Data: map[string]*pbv2.LinkedGraph{
					"dcid1": {
						Arcs: map[string]*pbv2.Nodes{
							"name": {
								Nodes: []*pb.EntityInfo{
									{
										Value:        "name1",
										ProvenanceId: "dc/base/test",
									},
								},
							},
						},
					},
				},
			},
		},
		{
			"linkedContainedInPlace",
			&pbv2.NodeResponse{
				Data: map[string]*pbv2.LinkedGraph{
					"dcid1": {
						Arcs: map[string]*pbv2.Nodes{
							"linkedContainedInPlace": {
								Nodes: []*pb.EntityInfo{
									{
										Dcid:         "place1",
										ProvenanceId: "dc/base/GeneratedGraphs",
									},
								},
							},
						},
					},
				},
			},
			&nodeArtifacts{
				chainProp: "containedInPlace",
			},
			&pbv2.NodeResponse{
				Data: map[string]*pbv2.LinkedGraph{
					"dcid1": {
						Arcs: map[string]*pbv2.Nodes{
							"containedInPlace+": {
								Nodes: []*pb.EntityInfo{
									{Dcid: "place1"},
								},
							},
						},
					},
				},
			},
		},
	} {
		removeOptimizationsFromNodeResponse(c.in, c.artifacts)

		if diff := cmp.Diff(c.in, c.out, cmpOpts); diff != "" {
			t.Errorf("ProcessNodeResponse(%v) got diff: %s", c.in, diff)
		}
	}
}

func TestFilterObservationsByDateAndFacet(t *testing.T) {
	tests := []struct {
		name     string
		obs      []*Observation
		date     string
		expected []*Observation
	}{
		// Test: Filter matches some data.
		// Situation: Two entities are provided. One has data for the requested date (2012), the other only has data for 2011.
		// Expectation: Only the entity with data for 2012 is returned, and its observations are filtered to that date.
		{
			name: "Filter matches some data",
			obs: []*Observation{
				{
					ObservationAbout: "entity1",
					Observations: TimeSeries{
						{Date: "2011", Value: "10"},
						{Date: "2012", Value: "20"},
					},
				},
				{
					ObservationAbout: "entity2",
					Observations: TimeSeries{
						{Date: "2011", Value: "15"},
					},
				},
			},
			date: "2012",
			expected: []*Observation{
				{
					ObservationAbout: "entity1",
					Observations: TimeSeries{
						{Date: "2012", Value: "20"},
					},
				},
			},
		},
		// Test: Filter matches no data.
		// Situation: Two entities are provided, but neither has data for the requested date (2012).
		// Expectation: No observations are returned (empty slice).
		{
			name: "Filter matches no data",
			obs: []*Observation{
				{
					ObservationAbout: "entity1",
					Observations: TimeSeries{
						{Date: "2011", Value: "10"},
					},
				},
				{
					ObservationAbout: "entity2",
					Observations: TimeSeries{
						{Date: "2011", Value: "15"},
					},
				},
			},
			date:     "2012",
			expected: nil,
		},
		// Test: Empty date filter keeps all.
		// Situation: Date filter is empty.
		// Expectation: All observations are retained as they were.
		{
			name: "Empty date filter keeps all",
			obs: []*Observation{
				{
					ObservationAbout: "entity1",
					Observations: TimeSeries{
						{Date: "2011", Value: "10"},
					},
				},
			},
			date: "",
			expected: []*Observation{
				{
					ObservationAbout: "entity1",
					Observations: TimeSeries{
						{Date: "2011", Value: "10"},
					},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			filtered := filterObservationsByDateAndFacet(tc.obs, tc.date, nil)
			if diff := cmp.Diff(tc.expected, filtered); diff != "" {
				t.Errorf("Test %s: unexpected filtered results (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

func TestIncludeObsMetadata(t *testing.T) {
	tests := []struct {
		name string
		req  *pbv2.ObservationRequest
		want bool
	}{
		{
			name: "contained in all dates",
			req: &pbv2.ObservationRequest{
				Entity: &pbv2.DcidOrExpression{Expression: "geoId/06<-containedInPlace+{typeOf:County}"},
			},
			want: true,
		},
		{
			name: "contained in specific date",
			req: &pbv2.ObservationRequest{
				Entity: &pbv2.DcidOrExpression{Expression: "geoId/06<-containedInPlace+{typeOf:County}"},
				Date:   "2020",
			},
			want: false,
		},
		{
			name: "contained in latest",
			req: &pbv2.ObservationRequest{
				Entity: &pbv2.DcidOrExpression{Expression: "geoId/06<-containedInPlace+{typeOf:County}"},
				Date:   "LATEST",
			},
			want: false,
		},
		{
			name: "direct latest",
			req: &pbv2.ObservationRequest{
				Entity: &pbv2.DcidOrExpression{Dcids: []string{"geoId/06"}},
				Date:   "LATEST",
			},
			want: true,
		},
		{
			name: "missing entity",
			req:  &pbv2.ObservationRequest{},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := includeObsMetadata(tc.req); got != tc.want {
				t.Errorf("includeObsMetadata() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestDatedExpressionResponseOmitsMetadataAndPreservesFacetRanking(t *testing.T) {
	const (
		variable = "Count_Person"
		entity   = "geoId/06001"
	)
	observations := []*Observation{
		{
			VariableMeasured:  variable,
			ObservationAbout:  entity,
			FacetId:           "latest-facet",
			ImportName:        "CensusACS5YearSurvey",
			MeasurementMethod: "CensusACS5yrSurvey",
			ProvenanceURL:     "z.example",
			Observations:      TimeSeries{{Date: "2020", Value: "2"}},
		},
		{
			VariableMeasured:  variable,
			ObservationAbout:  entity,
			FacetId:           "older-facet",
			ImportName:        "CensusACS5YearSurvey",
			MeasurementMethod: "CensusACS5yrSurvey",
			ProvenanceURL:     "a.example",
			Observations:      TimeSeries{{Date: "2019", Value: "1"}},
		},
	}
	containedInReq := &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{variable}},
		Entity:   &pbv2.DcidOrExpression{Expression: "geoId/06<-containedInPlace+{typeOf:County}"},
		Date:     "LATEST",
	}

	response := obsToObsResponse(containedInReq, observations)
	orderedFacets := response.ByVariable[variable].ByEntity[entity].OrderedFacets
	if got, want := len(orderedFacets), 2; got != want {
		t.Fatalf("len(orderedFacets) = %d, want %d", got, want)
	}
	if got, want := orderedFacets[0].FacetId, "latest-facet"; got != want {
		t.Errorf("orderedFacets[0].FacetId = %q, want %q", got, want)
	}
	for _, facet := range orderedFacets {
		if facet.ObsCount != 0 || facet.EarliestDate != "" || facet.LatestDate != "" {
			t.Errorf("facet %q metadata = (%d, %q, %q), want omitted", facet.FacetId, facet.ObsCount, facet.EarliestDate, facet.LatestDate)
		}
	}

	facetResponse := obsToFacetResponse(containedInReq, observations)
	for _, facet := range facetResponse.ByVariable[variable].ByEntity[entityPlaceholder].OrderedFacets {
		if facet.ObsCount != 0 || facet.EarliestDate != "" || facet.LatestDate != "" {
			t.Errorf("facet-only response metadata = (%d, %q, %q), want omitted", facet.ObsCount, facet.EarliestDate, facet.LatestDate)
		}
	}

	directReq := &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{variable}},
		Entity:   &pbv2.DcidOrExpression{Dcids: []string{entity}},
		Date:     "LATEST",
	}
	directResponse := obsToObsResponse(directReq, observations)
	directFacet := directResponse.ByVariable[variable].ByEntity[entity].OrderedFacets[0]
	if directFacet.ObsCount == 0 || directFacet.EarliestDate == "" || directFacet.LatestDate == "" {
		t.Errorf("direct response metadata = (%d, %q, %q), want populated", directFacet.ObsCount, directFacet.EarliestDate, directFacet.LatestDate)
	}
}

func TestProcessSpecializedEntities(t *testing.T) {
	tests := []struct {
		name     string
		parentID string
		node     *pb.StatVarGroupNode
		want     []string // Expected SpecializedEntity values for children in order (after processing)
	}{
		{
			name:     "unique child specialized entities remain unchanged",
			parentID: "dc/g/Demographics",
			node: &pb.StatVarGroupNode{
				ChildStatVarGroups: []*pb.StatVarGroupNode_ChildSVG{
					{Id: "dc/g/Person_Female", DisplayName: "Female"},
					{Id: "dc/g/Person_Male", DisplayName: "Male"},
				},
			},
			want: []string{"Female", "Male"},
		},
		{
			name:     "duplicate child specialized entities get appended with displayPopType",
			parentID: "dc/g/Demographics",
			node: &pb.StatVarGroupNode{
				ChildStatVarGroups: []*pb.StatVarGroupNode_ChildSVG{
					{Id: "dc/g/Person_Female", DisplayName: "Female"},
					{Id: "dc/g/USCWorker_Female", DisplayName: "Female"},
					{Id: "dc/g/Person_Male", DisplayName: "Male"},
				},
			},
			want: []string{"Female (Individual)", "Female (USC Worker)", "Male"},
		},
		{
			name:     "curated hierarchy child is not modified",
			parentID: "dc/g/Root",
			node: &pb.StatVarGroupNode{
				ChildStatVarGroups: []*pb.StatVarGroupNode_ChildSVG{
					{Id: "dc/g/SDG_1", DisplayName: "1: No Poverty"},
					{Id: "dc/g/SDG_2", DisplayName: "2: Zero Hunger"},
				},
			},
			want: []string{"1: No Poverty", "2: Zero Hunger"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			processSpecializedEntities(tc.parentID, tc.node)
			sortSVGNode(tc.node)
			var got []string
			for _, child := range tc.node.ChildStatVarGroups {
				got = append(got, child.SpecializedEntity)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("processSpecializedEntities() (-want +got):\n%s", diff)
			}
		})
	}
}

func TestGetSpecializedEntity(t *testing.T) {
	tests := []struct {
		name        string
		parent      string
		child       string
		childName   string
		wantSpec    string
		wantPopType string
	}{
		{
			name:        "age bucket child under age vertical",
			parent:      "dc/g/Person_Age",
			child:       "dc/g/Person_Age-Years86",
			childName:   "Person With Age = Years 86",
			wantSpec:    "Years 86",
			wantPopType: "Individual",
		},
		{
			name:        "age range child under age vertical",
			parent:      "dc/g/Person_Age",
			child:       "dc/g/Person_Age-Years90To94",
			childName:   "Person With Age = Years 90 To 94",
			wantSpec:    "Years 90 To 94",
			wantPopType: "Individual",
		},
		{
			name:        "open ended age child under age vertical",
			parent:      "dc/g/Person_Age",
			child:       "dc/g/Person_Age-Years90Onwards",
			childName:   "Person With Age = Years 90 Onwards",
			wantSpec:    "Years 90 Onwards",
			wantPopType: "Individual",
		},
		{
			name:        "non-basic population type direct child",
			parent:      "dc/g/Child",
			child:       "dc/g/Child_BenefitsStatus",
			childName:   "Child With Benefits Status",
			wantSpec:    "Benefits Status",
			wantPopType: "Child",
		},
		{
			name:        "nested non-basic population type child",
			parent:      "dc/g/Child",
			child:       "dc/g/Child_FoodSecurityStatus-FoodInSecure",
			childName:   "Child With Food Security Status = Food In Secure",
			wantSpec:    "Food In Secure",
			wantPopType: "Child",
		},
		{
			name:        "basic population type female child",
			parent:      "dc/g/Demographics",
			child:       "dc/g/Person_Female",
			childName:   "Female",
			wantSpec:    "Female",
			wantPopType: "Individual",
		},
		{
			name:        "worker population type female child",
			parent:      "dc/g/Demographics",
			child:       "dc/g/USCWorker_Female",
			childName:   "Female",
			wantSpec:    "Female",
			wantPopType: "USC Worker",
		},
		{
			name:        "curated SDG hierarchy child",
			parent:      "dc/g/Root",
			child:       "dc/g/SDG_1",
			childName:   "SDG 1",
			wantSpec:    "SDG 1",
			wantPopType: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSpec, gotPopType := getSpecializedEntity(tc.parent, tc.child, tc.childName)
			if gotSpec != tc.wantSpec {
				t.Errorf("getSpecializedEntity(%q, %q, %q) spec = %q, want %q", tc.parent, tc.child, tc.childName, gotSpec, tc.wantSpec)
			}
			if gotPopType != tc.wantPopType {
				t.Errorf("getSpecializedEntity(%q, %q, %q) popType = %q, want %q", tc.parent, tc.child, tc.childName, gotPopType, tc.wantPopType)
			}
		})
	}
}

// testEdge returns a resolved edge to a literal value.
func testEdge(subject, predicate, value string) *Edge {
	return &Edge{SubjectID: subject, Predicate: predicate, Value: value, Resolved: true}
}

// The request's node slice is shared with other data sources that read it
// concurrently, so building the response must not reorder it.
func TestNodeEdgesToNodeResponseDoesNotReorderNodes(t *testing.T) {
	nodes := []string{"geoId/06", "geoId/02", "geoId/04"}
	want := slices.Clone(nodes)
	edges := map[string][]*Edge{
		"geoId/02": {testEdge("geoId/02", "name", "Alaska")},
	}

	if _, err := nodeEdgesToNodeResponse(nodes, edges, "spanner-test", 10, 0); err != nil {
		t.Fatalf("nodeEdgesToNodeResponse() error = %v", err)
	}
	if diff := cmp.Diff(want, nodes); diff != "" {
		t.Errorf("nodeEdgesToNodeResponse() reordered the request nodes (-want +got):\n%s", diff)
	}
}

// Spanner returns each node's rows once even when the request repeats the node,
// so a repeated node must not be counted twice when finding the page boundary.
func TestNodeEdgesToNodeResponseDuplicateNodes(t *testing.T) {
	const id = "spanner-test"
	values := func(vs ...string) *pbv2.Nodes {
		nodes := &pbv2.Nodes{}
		for _, v := range vs {
			nodes.Nodes = append(nodes.Nodes, &pb.EntityInfo{Value: v})
		}
		return nodes
	}
	nextToken, err := getNextToken(4, id)
	if err != nil {
		t.Fatalf("getNextToken() error = %v", err)
	}

	for _, tc := range []struct {
		desc     string
		nodes    []string
		edges    map[string][]*Edge
		pageSize int
		want     *pbv2.NodeResponse
	}{
		{
			desc:  "full page",
			nodes: []string{"a", "a", "b"},
			// pageSize 4 asks Spanner for 5 rows, and it returned 5.
			edges: map[string][]*Edge{
				"a": {testEdge("a", "p", "a1"), testEdge("a", "p", "a2"), testEdge("a", "p", "a3")},
				"b": {testEdge("b", "p", "b1"), testEdge("b", "p", "b2")},
			},
			pageSize: 4,
			want: &pbv2.NodeResponse{
				Data: map[string]*pbv2.LinkedGraph{
					"a": {Arcs: map[string]*pbv2.Nodes{"p": values("a1", "a2", "a3")}},
					"b": {Arcs: map[string]*pbv2.Nodes{"p": values("b1")}},
				},
				NextToken: nextToken,
			},
		},
		{
			desc:     "page that is not full",
			nodes:    []string{"a", "a"},
			edges:    map[string][]*Edge{"a": {testEdge("a", "p", "a1"), testEdge("a", "p", "a2")}},
			pageSize: 3,
			want: &pbv2.NodeResponse{
				Data: map[string]*pbv2.LinkedGraph{
					"a": {Arcs: map[string]*pbv2.Nodes{"p": values("a1", "a2")}},
				},
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			got, err := nodeEdgesToNodeResponse(tc.nodes, tc.edges, id, tc.pageSize, 0)
			if err != nil {
				t.Fatalf("nodeEdgesToNodeResponse() error = %v", err)
			}
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); diff != "" {
				t.Errorf("nodeEdgesToNodeResponse() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestNodeEdgesToLinkedGraph(t *testing.T) {
	cmpOpts := cmp.Options{
		protocmp.Transform(),
	}

	compressedBytes, err := util.Zip([]byte("Compressed description text"))
	if err != nil {
		t.Fatalf("util.Zip() failed: %v", err)
	}

	tests := []struct {
		name    string
		edges   []*Edge
		want    *pbv2.LinkedGraph
		wantErr bool
	}{
		{
			name:  "empty edges",
			edges: []*Edge{},
			want: &pbv2.LinkedGraph{
				Arcs: make(map[string]*pbv2.Nodes),
			},
		},
		{
			name: "unresolved reference node",
			edges: []*Edge{
				{
					SubjectID:  "country/USA",
					Predicate:  "specializationOf",
					ObjectID:   "country/UNRESOLVED_GEO",
					Provenance: "dc/base/WikidataOtherIdGeos",
					Resolved:   false,
					Value:      "",
					Bytes:      nil,
					Name:       "",
					Types:      nil,
				},
			},
			want: &pbv2.LinkedGraph{
				Arcs: map[string]*pbv2.Nodes{
					"specializationOf": {
						Nodes: []*pb.EntityInfo{
							{
								Dcid:         "country/UNRESOLVED_GEO",
								Types:        []string{"Thing"},
								ProvenanceId: "dc/base/WikidataOtherIdGeos",
							},
						},
					},
				},
			},
		},
		{
			name: "resolved reference node",
			edges: []*Edge{
				{
					SubjectID:  "country/USA",
					Predicate:  "typeOf",
					ObjectID:   "Country",
					Provenance: "dc/base/WikidataOtherIdGeos",
					Resolved:   true,
					Value:      "Country",
					Name:       "Country",
					Types:      []string{"Class"},
				},
			},
			want: &pbv2.LinkedGraph{
				Arcs: map[string]*pbv2.Nodes{
					"typeOf": {
						Nodes: []*pb.EntityInfo{
							{
								Dcid:         "Country",
								Name:         "Country",
								Types:        []string{"Class"},
								ProvenanceId: "dc/base/WikidataOtherIdGeos",
							},
						},
					},
				},
			},
		},
		{
			name: "terminal literal string value",
			edges: []*Edge{
				{
					SubjectID:  "country/USA",
					Predicate:  "name",
					ObjectID:   generateObjectValue("UnitedStates"),
					Provenance: "dc/base/HumanReadableStatVars",
					Resolved:   true,
					Value:      "United States",
					Types:      nil,
				},
			},
			want: &pbv2.LinkedGraph{
				Arcs: map[string]*pbv2.Nodes{
					"name": {
						Nodes: []*pb.EntityInfo{
							{
								Value:        "United States",
								ProvenanceId: "dc/base/HumanReadableStatVars",
							},
						},
					},
				},
			},
		},
		{
			name: "terminal literal compressed bytes",
			edges: []*Edge{
				{
					SubjectID:  "country/USA",
					Predicate:  "description",
					ObjectID:   "desc_object",
					Provenance: "dc/base/HumanReadableStatVars",
					Resolved:   true,
					Bytes:      compressedBytes,
					Types:      nil,
				},
			},
			want: &pbv2.LinkedGraph{
				Arcs: map[string]*pbv2.Nodes{
					"description": {
						Nodes: []*pb.EntityInfo{
							{
								Value:        "Compressed description text",
								ProvenanceId: "dc/base/HumanReadableStatVars",
							},
						},
					},
				},
			},
		},
		{
			name: "multiple arcs with mixed resolved, unresolved, and literal nodes with deterministic sorting",
			edges: []*Edge{
				{
					SubjectID:  "country/USA",
					Predicate:  "containedInPlace",
					ObjectID:   "place/Z_Unresolved",
					Provenance: "dc/base/WikidataOtherIdGeos",
					Resolved:   false,
				},
				{
					SubjectID:  "country/USA",
					Predicate:  "containedInPlace",
					ObjectID:   "northamerica",
					Provenance: "dc/base/WikidataOtherIdGeos",
					Resolved:   true,
					Value:      "northamerica",
					Name:       "North America",
					Types:      []string{"Continent"},
				},
				{
					SubjectID:  "country/USA",
					Predicate:  "name",
					ObjectID:   generateObjectValue("United States"),
					Provenance: "dc/base/HumanReadableStatVars",
					Resolved:   true,
					Value:      "United States",
				},
			},
			want: &pbv2.LinkedGraph{
				Arcs: map[string]*pbv2.Nodes{
					"containedInPlace": {
						Nodes: []*pb.EntityInfo{
							{
								Dcid:         "northamerica",
								Name:         "North America",
								Types:        []string{"Continent"},
								ProvenanceId: "dc/base/WikidataOtherIdGeos",
							},
							{
								Dcid:         "place/Z_Unresolved",
								Types:        []string{"Thing"},
								ProvenanceId: "dc/base/WikidataOtherIdGeos",
							},
						},
					},
					"name": {
						Nodes: []*pb.EntityInfo{
							{
								Value:        "United States",
								ProvenanceId: "dc/base/HumanReadableStatVars",
							},
						},
					},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := nodeEdgesToLinkedGraph(tc.edges)
			if (err != nil) != tc.wantErr {
				t.Fatalf("nodeEdgesToLinkedGraph() error = %v, wantErr %v", err, tc.wantErr)
			}
			if diff := cmp.Diff(tc.want, got, cmpOpts); diff != "" {
				t.Errorf("nodeEdgesToLinkedGraph() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestGetOffset(t *testing.T) {
	const dataSourceID = "spanner-test-db"

	tokenForThisSource, err := getNextToken(100, dataSourceID)
	if err != nil {
		t.Fatalf("getNextToken(100, %q) error = %v", dataSourceID, err)
	}
	tokenForOtherSource, err := getNextToken(100, "spanner-other-db")
	if err != nil {
		t.Fatalf("getNextToken(100, %q) error = %v", "spanner-other-db", err)
	}
	tokenWithRemoteInfo, err := util.EncodeProto(&pbv2.Pagination{
		Info: []*pbv2.Pagination_DataSourceInfo{
			{
				Id:             dataSourceID,
				DataSourceInfo: &pbv2.Pagination_DataSourceInfo_StringInfo{StringInfo: "remote cursor"},
			},
		},
	})
	if err != nil {
		t.Fatalf("util.EncodeProto() error = %v", err)
	}

	tests := []struct {
		name            string
		nextToken       string
		wantOffset      int
		wantIsExhausted bool
		wantErr         bool
	}{
		{
			name: "first page",
		},
		{
			name:       "cursor for this source",
			nextToken:  tokenForThisSource,
			wantOffset: 100,
		},
		{
			name:            "source dropped from token",
			nextToken:       tokenForOtherSource,
			wantIsExhausted: true,
		},
		{
			name:      "non-spanner info for this source",
			nextToken: tokenWithRemoteInfo,
			wantErr:   true,
		},
		{
			name:      "malformed token",
			nextToken: "!!!",
			wantErr:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			offset, isExhausted, err := getOffset(tc.nextToken, dataSourceID)
			if (err != nil) != tc.wantErr {
				t.Fatalf("getOffset(%q, %q) error = %v, wantErr %v", tc.nextToken, dataSourceID, err, tc.wantErr)
			}
			if offset != tc.wantOffset || isExhausted != tc.wantIsExhausted {
				t.Errorf("getOffset(%q, %q) = (%d, %t), want (%d, %t)", tc.nextToken, dataSourceID, offset, isExhausted, tc.wantOffset, tc.wantIsExhausted)
			}
		})
	}
}

type idMockSpannerClient struct {
	SpannerClient
	id string
}

func (m *idMockSpannerClient) Id() string { return m.id }

func TestSpannerDataSourceId(t *testing.T) {
	tests := []struct {
		name     string
		clientID string
		otherID  string
	}{
		{
			name:     "hashes database uri and distinguishes different databases",
			clientID: "projects/datcom-store/instances/dc-graph-prod/databases/dc_graph",
			otherID:  "projects/datcom-store/instances/dc-graph-staging/databases/dc_graph",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ds := NewSpannerDataSource(&idMockSpannerClient{id: tc.clientID}, nil)
			want := datasource.HashedID(datasource.TypeSpanner, tc.clientID)
			if got := ds.Id(); got != want {
				t.Errorf("Id() = %q, want %q", got, want)
			}
			if strings.Contains(ds.Id(), "datcom-store") || strings.Contains(ds.Id(), "dc_graph") {
				t.Errorf("Id() = %q leaked raw database URI", ds.Id())
			}
			other := NewSpannerDataSource(&idMockSpannerClient{id: tc.otherID}, nil)
			if ds.Id() == other.Id() {
				t.Errorf("distinct database URIs produced identical Id() = %q", ds.Id())
			}
		})
	}
}

func TestNodeEdgesToNodeResponseMaxSpannerOffsetBoundary(t *testing.T) {
	const pageSize = 2
	wantNodeA := &pbv2.LinkedGraph{
		Arcs: map[string]*pbv2.Nodes{
			"p": {
				Nodes: []*pb.EntityInfo{
					{Value: "v1"},
					{Value: "v2"},
				},
			},
		},
	}

	tests := []struct {
		name          string
		nodes         []string
		edges         map[string][]*Edge
		offset        int
		wantData      map[string]*pbv2.LinkedGraph
		wantNextToken bool
		wantNextOff   int32
	}{
		{
			name:          "next offset equal to MaxSpannerOffset emits valid next token",
			nodes:         []string{"a"},
			edges:         map[string][]*Edge{"a": {testEdge("a", "p", "v1"), testEdge("a", "p", "v2"), testEdge("a", "p", "v3")}},
			offset:        pagination.MaxSpannerOffset - pageSize,
			wantData:      map[string]*pbv2.LinkedGraph{"a": wantNodeA},
			wantNextToken: true,
			wantNextOff:   pagination.MaxSpannerOffset,
		},
		{
			name:     "next offset exceeding MaxSpannerOffset omits next token",
			nodes:    []string{"a"},
			edges:    map[string][]*Edge{"a": {testEdge("a", "p", "v1"), testEdge("a", "p", "v2"), testEdge("a", "p", "v3")}},
			offset:   pagination.MaxSpannerOffset - pageSize + 1,
			wantData: map[string]*pbv2.LinkedGraph{"a": wantNodeA},
		},
		{
			name:     "offset at MaxSpannerOffset omits next token",
			nodes:    []string{"a"},
			edges:    map[string][]*Edge{"a": {testEdge("a", "p", "v1"), testEdge("a", "p", "v2"), testEdge("a", "p", "v3")}},
			offset:   pagination.MaxSpannerOffset,
			wantData: map[string]*pbv2.LinkedGraph{"a": wantNodeA},
		},
		{
			name:  "multi-node request with empty trailing node at MaxSpannerOffset boundary does not panic",
			nodes: []string{"a", "b"},
			edges: map[string][]*Edge{
				"a": {testEdge("a", "p", "v1"), testEdge("a", "p", "v2"), testEdge("a", "p", "v3")},
				"b": {},
			},
			offset:   pagination.MaxSpannerOffset,
			wantData: map[string]*pbv2.LinkedGraph{"a": wantNodeA, "b": {}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := nodeEdgesToNodeResponse(tc.nodes, tc.edges, "spanner", pageSize, tc.offset)
			if err != nil {
				t.Fatalf("nodeEdgesToNodeResponse() unexpected error: %v", err)
			}
			merged, err := merger.MergeMultiNode([]*pbv2.NodeResponse{resp})
			if err != nil {
				t.Fatalf("MergeMultiNode() unexpected error: %v", err)
			}
			if diff := cmp.Diff(tc.wantData, merged.GetData(), protocmp.Transform()); diff != "" {
				t.Errorf("MergeMultiNode() data mismatch (-want +got):\n%s", diff)
			}
			if tc.wantNextToken {
				if merged.GetNextToken() == "" {
					t.Fatalf("MergeMultiNode() next_token = empty, want token for offset %d", tc.wantNextOff)
				}
				decoded, err := pagination.DecodeNextToken(merged.GetNextToken())
				if err != nil {
					t.Fatalf("DecodeNextToken() unexpected error: %v", err)
				}
				want := &pbv2.Pagination{
					Info: []*pbv2.Pagination_DataSourceInfo{{
						Id: "spanner",
						DataSourceInfo: &pbv2.Pagination_DataSourceInfo_SpannerInfo{
							SpannerInfo: &pbv2.SpannerInfo{Offset: tc.wantNextOff},
						},
					}},
				}
				if diff := cmp.Diff(want, decoded, protocmp.Transform()); diff != "" {
					t.Errorf("decoded next_token mismatch (-want +got):\n%s", diff)
				}
			} else if merged.GetNextToken() != "" {
				t.Errorf("MergeMultiNode() next_token = %q, want empty", merged.GetNextToken())
			}
		})
	}
}

func TestOrderedFacetsRankingByProvenanceWithoutImportName(t *testing.T) {
	const (
		variable = "Count_Person"
		entity   = "country/USA"
	)
	observations := []*Observation{
		{
			VariableMeasured:  variable,
			ObservationAbout:  entity,
			FacetId:           "wikidata",
			ProvenanceID:      "dc/base/WikidataPopulation",
			MeasurementMethod: "WikidataPopulation",
			Observations:      TimeSeries{{Date: "2026", Value: "345000000"}},
		},
		{
			VariableMeasured:  variable,
			ObservationAbout:  entity,
			FacetId:           "wdi",
			ProvenanceID:      "dc/base/WorldDevelopmentIndicators",
			ObservationPeriod: "P1Y",
			Observations:      TimeSeries{{Date: "2025", Value: "340000000"}},
		},
		{
			VariableMeasured:  variable,
			ObservationAbout:  entity,
			FacetId:           "acs",
			ProvenanceID:      "dc/base/CensusACS5YearSurvey",
			MeasurementMethod: "CensusACS5yrSurvey",
			Observations:      TimeSeries{{Date: "2024", Value: "335000000"}},
		},
		{
			VariableMeasured:  variable,
			ObservationAbout:  entity,
			FacetId:           "pep",
			ProvenanceID:      "dc/base/USCensusPEP_Annual_Population",
			MeasurementMethod: "CensusPEPSurvey",
			ObservationPeriod: "P1Y",
			Observations:      TimeSeries{{Date: "2023", Value: "334000000"}},
		},
	}

	// 1. All dates request: includes all facets ranked by ProvenanceId (pep -> acs -> wdi -> wikidata).
	allDatesReq := &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{variable}},
		Entity:   &pbv2.DcidOrExpression{Dcids: []string{entity}},
	}
	allResp := obsToObsResponse(allDatesReq, observations)
	var gotAllIDs []string
	for _, f := range allResp.ByVariable[variable].ByEntity[entity].OrderedFacets {
		gotAllIDs = append(gotAllIDs, f.FacetId)
	}
	wantAllIDs := []string{"pep", "acs", "wdi", "wikidata"}
	if diff := cmp.Diff(wantAllIDs, gotAllIDs); diff != "" {
		t.Errorf("all dates OrderedFacets mismatch (-want +got):\n%s", diff)
	}

	// 2. LATEST request: filters out inferior facet (wikidata) even though it has the newest date (2026).
	latestReq := &pbv2.ObservationRequest{
		Variable: &pbv2.DcidOrExpression{Dcids: []string{variable}},
		Entity:   &pbv2.DcidOrExpression{Dcids: []string{entity}},
		Date:     "LATEST",
	}
	latestResp := obsToObsResponse(latestReq, observations)
	var gotLatestIDs []string
	for _, f := range latestResp.ByVariable[variable].ByEntity[entity].OrderedFacets {
		gotLatestIDs = append(gotLatestIDs, f.FacetId)
	}
	wantLatestIDs := []string{"pep", "acs", "wdi"}
	if diff := cmp.Diff(wantLatestIDs, gotLatestIDs); diff != "" {
		t.Errorf("LATEST OrderedFacets mismatch (-want +got):\n%s", diff)
	}
	if _, exists := latestResp.Facets["wikidata"]; exists {
		t.Errorf("expected inferior facet 'wikidata' to be removed from Facets map on LATEST request")
	}
}
