package spanner

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/server/v2/resolve"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
)

type mockEmbedder struct {
	embeddingsRes []float64
	err           error
}

func (m *mockEmbedder) Embed(ctx context.Context, endpoint, taskType, text string) ([]float64, error) {
	return m.embeddingsRes, m.err
}

func TestResolveEmbeddingsEmpty(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{}},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"California"},
		Resolver: "indicator",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node:       "California",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveEmbeddingsSuccess(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{
		vectorSearchRes: []*VectorSearchResult{
			{
				SubjectID:        "dc/topic/Climate",
				Name:             "Climate Change",
				CosineSimilarity: 0.85,
				Types:            []string{"Topic"},
			},
		},
	}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"Climate"},
		Resolver: "indicator",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "Climate",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "dc/topic/Climate",
						Name:   "Climate Change",
						TypeOf: []string{"Topic"},
						Metadata: map[string]string{
							"score":    "0.8500",
							"sentence": "Climate Change",
						},
					},
				},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveEmbeddingsConcurrentSuccess(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{
		vectorSearchRes: []*VectorSearchResult{
			{
				SubjectID:        "dc/topic/Climate",
				Name:             "Climate Change",
				CosineSimilarity: 0.85,
				Types:            []string{"Topic"},
			},
		},
	}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"Climate", "Environment", "Weather"},
		Resolver: "indicator",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "Climate",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "dc/topic/Climate",
						Name:   "Climate Change",
						TypeOf: []string{"Topic"},
						Metadata: map[string]string{
							"score":    "0.8500",
							"sentence": "Climate Change",
						},
					},
				},
			},
			{
				Node: "Environment",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "dc/topic/Climate",
						Name:   "Climate Change",
						TypeOf: []string{"Topic"},
						Metadata: map[string]string{
							"score":    "0.8500",
							"sentence": "Climate Change",
						},
					},
				},
			},
			{
				Node: "Weather",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "dc/topic/Climate",
						Name:   "Climate Change",
						TypeOf: []string{"Topic"},
						Metadata: map[string]string{
							"score":    "0.8500",
							"sentence": "Climate Change",
						},
					},
				},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveTopic_NoExpander(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(nil, nil)

	_, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"dc/topic/Climate"},
		Resolver: "topic",
	})
	if err == nil {
		t.Fatalf("Resolve() expected error, got nil")
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Resolve() expected FailedPrecondition error, got: %v", err)
	}
}

type mockTopicExpander struct {
	resolve.TopicExpander
	expandTopicRes []*pbv2.ResolveResponse_Entity_Candidate
	expandTopicErr error
	displayNameRes string
	svInfos        map[string]resolve.SVPropertyInfo
}

func (m *mockTopicExpander) ExpandTopic(ctx context.Context, topicDcid string, expandTopics bool) ([]*pbv2.ResolveResponse_Entity_Candidate, error) {
	return m.expandTopicRes, m.expandTopicErr
}

func (m *mockTopicExpander) GetTopicDisplayName(ctx context.Context, topicDcid string) string {
	return m.displayNameRes
}

func (m *mockTopicExpander) GetSVPropertyInfos(ctx context.Context, svDcids []string) (map[string]resolve.SVPropertyInfo, error) {
	return m.svInfos, nil
}

func TestResolveEmbeddings_StatVarNames(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{
		vectorSearchRes: []*VectorSearchResult{
			{SubjectID: "Count_Person", Name: "population count", CosineSimilarity: 0.9, Types: []string{"StatisticalVariable"}},
			{SubjectID: "Count_Unnamed", Name: "unnamed count", CosineSimilarity: 0.8, Types: []string{"StatisticalVariable"}},
		},
	}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
		TopicExpander: &mockTopicExpander{svInfos: map[string]resolve.SVPropertyInfo{
			"Count_Person":  {Name: "Total population", ObservationProperties: []string{"observationAbout"}},
			"Count_Unnamed": {ObservationProperties: []string{"observationAbout"}},
		}},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"population"},
		Resolver: "indicator",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	// The variable's own name replaces the matched sentence, which stays in metadata; a variable without a
	// name keeps the sentence.
	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "population",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:                  "Count_Person",
						Name:                  "Total population",
						TypeOf:                []string{"StatisticalVariable"},
						Metadata:              map[string]string{"score": "0.9000", "sentence": "population count"},
						ObservationProperties: []string{"observationAbout"},
					},
					{
						Dcid:                  "Count_Unnamed",
						Name:                  "unnamed count",
						TypeOf:                []string{"StatisticalVariable"},
						Metadata:              map[string]string{"score": "0.8000", "sentence": "unnamed count"},
						ObservationProperties: []string{"observationAbout"},
					},
				},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveTopic_Success(t *testing.T) {
	t.Parallel()

	mockExpander := &mockTopicExpander{
		displayNameRes: "Climate",
		expandTopicRes: []*pbv2.ResolveResponse_Entity_Candidate{
			{
				Dcid:   "dc/topic/ClimateChange",
				TypeOf: []string{"Topic"},
			},
		},
	}

	ds := NewSpannerDataSource(nil, &SpannerDataSourceOptions{
		TopicExpander: mockExpander,
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"dc/topic/Climate"},
		Resolver: "topic",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "dc/topic/Climate",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "dc/topic/Climate",
						TypeOf: []string{"Topic"},
						Name:   "Climate",
						Children: []*pbv2.ResolveResponse_Entity_Candidate{
							{
								Dcid:   "dc/topic/ClimateChange",
								TypeOf: []string{"Topic"},
							},
						},
					},
				},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveEmbeddings_NonPlaceEntity(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{
		vectorSearchRes: []*VectorSearchResult{
			{
				SubjectID:        "dc/school/LincolnElementary",
				Name:             "Lincoln Elementary School",
				CosineSimilarity: 0.95,
				Types:            []string{"School", "ElementarySchool"},
			},
		},
	}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"Lincoln Elementary School"},
		Resolver: resolve.ResolveResolverNonPlace,
		Property: "<-description{typeOf:ElementarySchool}->dcid",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "Lincoln Elementary School",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "dc/school/LincolnElementary",
						Name:   "Lincoln Elementary School",
						TypeOf: []string{"School", "ElementarySchool"},
						Metadata: map[string]string{
							"score":    "0.9500",
							"sentence": "Lincoln Elementary School",
						},
					},
				},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveEmbeddings_NonPlaceEntity_InvalidType(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
	})

	_, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"Some Entity"},
		Resolver: resolve.ResolveResolverNonPlace,
		Property: "<-description{typeOf:StatisticalVariable}->dcid",
	})
	wantErr := "invalid typeOfs [StatisticalVariable] for resolver non_place"
	if err == nil || !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("Resolve() expected error containing %q, got: %v", wantErr, err)
	}
}

func TestResolveEmbeddings_NonPlaceEntity_NoTypeOf(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{
		vectorSearchRes: []*VectorSearchResult{
			{
				SubjectID:        "dc/school/LincolnElementary",
				Name:             "Lincoln Elementary School",
				CosineSimilarity: 0.95,
				Types:            []string{"School", "ElementarySchool"},
			},
		},
	}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"Lincoln Elementary School"},
		Resolver: resolve.ResolveResolverNonPlace,
		Property: "<-description->dcid",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "Lincoln Elementary School",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "dc/school/LincolnElementary",
						Name:   "Lincoln Elementary School",
						TypeOf: []string{"School", "ElementarySchool"},
						Metadata: map[string]string{
							"score":    "0.9500",
							"sentence": "Lincoln Elementary School",
						},
					},
				},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveEmbeddings_MissingSearchConfig(t *testing.T) {
	t.Parallel()

	// dcp_default only defines the "indicator" search config, not "non_place".
	ds := NewSpannerDataSource(&coordinateMockSpannerClient{}, &SpannerDataSourceOptions{
		Embedder:         &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
		SearchConfigPath: "dcp_default",
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"Lincoln Elementary School"},
		Resolver: resolve.ResolveResolverNonPlace,
		Property: "<-description->dcid",
	})
	if err != nil {
		t.Fatalf("Resolve() unexpected error: %v", err)
	}

	want := &pbv2.ResolveResponse{}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestResolveEmbeddings_Type(t *testing.T) {
	t.Parallel()

	ds := NewSpannerDataSource(&coordinateMockSpannerClient{
		vectorSearchRes: []*VectorSearchResult{
			{
				SubjectID:        "ElementarySchool",
				Name:             "Elementary School",
				CosineSimilarity: 0.92,
				Types:            []string{"Class"},
			},
		},
	}, &SpannerDataSourceOptions{
		Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
	})

	got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
		Nodes:    []string{"elementary school"},
		Resolver: resolve.ResolveResolverType,
		Property: "<-description->dcid",
	})
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}

	want := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{
			{
				Node: "elementary school",
				Candidates: []*pbv2.ResolveResponse_Entity_Candidate{
					{
						Dcid:   "ElementarySchool",
						Name:   "Elementary School",
						TypeOf: []string{"Class"},
						Metadata: map[string]string{
							"score":    "0.9200",
							"sentence": "Elementary School",
						},
					},
				},
			},
		},
	}

	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatalf("Resolve() diff (-want +got):\n%s", diff)
	}
}

func TestValidateAndNormalizeVectorSearchTypes(t *testing.T) {
	t.Parallel()

	indicatorCfg := SearchConfig{
		IncludedTypes: []string{TypeStatisticalVariable, TypeTopic},
	}
	typeCfg := SearchConfig{
		IncludedTypes: []string{"Class"},
	}
	nonPlaceCfg := SearchConfig{
		ExcludedTypes: []string{TypeStatisticalVariable, TypeTopic},
	}
	combinedCfg := SearchConfig{
		IncludedTypes: []string{TypeStatisticalVariable, TypeTopic},
		ExcludedTypes: []string{TypeTopic},
	}

	tests := []struct {
		name      string
		cfg       SearchConfig
		typeOfs   []string
		wantTypes []string
		wantOK    bool
	}{
		{
			name:      "indicator default omits SQL node_types filter",
			cfg:       indicatorCfg,
			typeOfs:   nil,
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "indicator empty slice omits SQL node_types filter",
			cfg:       indicatorCfg,
			typeOfs:   []string{},
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "indicator full included set omits SQL node_types filter",
			cfg:       indicatorCfg,
			typeOfs:   []string{TypeStatisticalVariable, TypeTopic},
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "indicator full included set reversed omits SQL node_types filter",
			cfg:       indicatorCfg,
			typeOfs:   []string{TypeTopic, TypeStatisticalVariable},
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "indicator single subset keeps SQL node_types filter",
			cfg:       indicatorCfg,
			typeOfs:   []string{TypeStatisticalVariable},
			wantTypes: []string{TypeStatisticalVariable},
			wantOK:    true,
		},
		{
			name:      "indicator duplicate subset keeps SQL node_types filter",
			cfg:       indicatorCfg,
			typeOfs:   []string{TypeStatisticalVariable, TypeStatisticalVariable},
			wantTypes: []string{TypeStatisticalVariable, TypeStatisticalVariable},
			wantOK:    true,
		},
		{
			name:      "indicator topic subset keeps SQL node_types filter",
			cfg:       indicatorCfg,
			typeOfs:   []string{TypeTopic},
			wantTypes: []string{TypeTopic},
			wantOK:    true,
		},
		{
			name:      "indicator rejects unsupported type",
			cfg:       indicatorCfg,
			typeOfs:   []string{"City"},
			wantTypes: nil,
			wantOK:    false,
		},
		{
			name:      "indicator rejects mix of supported and unsupported types",
			cfg:       indicatorCfg,
			typeOfs:   []string{TypeStatisticalVariable, "City"},
			wantTypes: nil,
			wantOK:    false,
		},
		{
			name:      "type default omits SQL node_types filter",
			cfg:       typeCfg,
			typeOfs:   nil,
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "type explicit Class omits SQL node_types filter",
			cfg:       typeCfg,
			typeOfs:   []string{"Class"},
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "type rejects unsupported type",
			cfg:       typeCfg,
			typeOfs:   []string{"Place"},
			wantTypes: nil,
			wantOK:    false,
		},
		{
			name:      "non_place default omits SQL node_types filter",
			cfg:       nonPlaceCfg,
			typeOfs:   nil,
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "non_place empty slice omits SQL node_types filter",
			cfg:       nonPlaceCfg,
			typeOfs:   []string{},
			wantTypes: nil,
			wantOK:    true,
		},
		{
			name:      "non_place specific type keeps SQL node_types filter",
			cfg:       nonPlaceCfg,
			typeOfs:   []string{"ElementarySchool"},
			wantTypes: []string{"ElementarySchool"},
			wantOK:    true,
		},
		{
			name:      "non_place rejects excluded type",
			cfg:       nonPlaceCfg,
			typeOfs:   []string{TypeStatisticalVariable},
			wantTypes: nil,
			wantOK:    false,
		},
		{
			name:      "excluded types validated before full-set normalization",
			cfg:       combinedCfg,
			typeOfs:   []string{TypeStatisticalVariable, TypeTopic},
			wantTypes: nil,
			wantOK:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gotTypes, gotOK := validateAndNormalizeVectorSearchTypes(tc.cfg, tc.typeOfs)
			if gotOK != tc.wantOK {
				t.Fatalf("validateAndNormalizeVectorSearchTypes() ok = %v, want %v", gotOK, tc.wantOK)
			}
			if diff := cmp.Diff(tc.wantTypes, gotTypes); diff != "" {
				t.Fatalf("validateAndNormalizeVectorSearchTypes() types diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveEmbeddings_VectorSearchNodeTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		searchConfigPath string
		nodes            []string
		resolver         string
		property         string
		wantNodeTypes    []string
		wantLabel        string
	}{
		{
			name:          "default indicator uses untyped ANN query",
			nodes:         []string{"population"},
			resolver:      resolve.ResolveResolverIndicator,
			property:      "",
			wantNodeTypes: nil,
			wantLabel:     "nl_stat_var_embedding",
		},
		{
			name:          "multi-node indicator uses untyped ANN query concurrently",
			nodes:         []string{"population", "unemployment rate"},
			resolver:      resolve.ResolveResolverIndicator,
			property:      "",
			wantNodeTypes: nil,
			wantLabel:     "nl_stat_var_embedding",
		},
		{
			name:             "dcp_default indicator uses untyped ANN query on base_text_embedding",
			searchConfigPath: "dcp_default",
			nodes:            []string{"population"},
			resolver:         resolve.ResolveResolverIndicator,
			property:         "",
			wantNodeTypes:    nil,
			wantLabel:        "base_text_embedding",
		},
		{
			name:          "indicator with all included types uses untyped ANN query",
			nodes:         []string{"population"},
			resolver:      resolve.ResolveResolverIndicator,
			property:      "<-description{typeOf:StatisticalVariable,Topic}->dcid",
			wantNodeTypes: nil,
			wantLabel:     "nl_stat_var_embedding",
		},
		{
			name:          "indicator narrowed to StatisticalVariable passes nodeTypes",
			nodes:         []string{"population"},
			resolver:      resolve.ResolveResolverIndicator,
			property:      "<-description{typeOf:StatisticalVariable}->dcid",
			wantNodeTypes: []string{TypeStatisticalVariable},
			wantLabel:     "nl_stat_var_embedding",
		},
		{
			name:          "default type uses untyped ANN query",
			nodes:         []string{"elementary school"},
			resolver:      resolve.ResolveResolverType,
			property:      "<-description->dcid",
			wantNodeTypes: nil,
			wantLabel:     "type_embedding",
		},
		{
			name:          "non_place without typeOf uses untyped ANN query",
			nodes:         []string{"Lincoln Elementary School"},
			resolver:      resolve.ResolveResolverNonPlace,
			property:      "<-description->dcid",
			wantNodeTypes: nil,
			wantLabel:     "non_place_entity_experimental_embedding",
		},
		{
			name:          "non_place with specific typeOf passes nodeTypes",
			nodes:         []string{"Lincoln Elementary School"},
			resolver:      resolve.ResolveResolverNonPlace,
			property:      "<-description{typeOf:ElementarySchool}->dcid",
			wantNodeTypes: []string{"ElementarySchool"},
			wantLabel:     "non_place_entity_experimental_embedding",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32
			ds := NewSpannerDataSource(&coordinateMockSpannerClient{
				assertVectorSearch: func(nodeTypes []string, embeddingLabel string) {
					calls.Add(1)
					if diff := cmp.Diff(tc.wantNodeTypes, nodeTypes); diff != "" {
						t.Errorf("VectorSearchQuery() nodeTypes diff (-want +got):\n%s", diff)
					}
					if embeddingLabel != tc.wantLabel {
						t.Errorf("VectorSearchQuery() embeddingLabel = %q, want %q", embeddingLabel, tc.wantLabel)
					}
				},
			}, &SpannerDataSourceOptions{
				Embedder:         &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
				SearchConfigPath: tc.searchConfigPath,
			})

			if _, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
				Nodes:    tc.nodes,
				Resolver: tc.resolver,
				Property: tc.property,
			}); err != nil {
				t.Fatalf("Resolve() error: %v", err)
			}
			if gotCalls := calls.Load(); gotCalls != int32(len(tc.nodes)) {
				t.Fatalf("VectorSearchQuery() call count = %d, want %d", gotCalls, len(tc.nodes))
			}
		})
	}
}

func TestResolveEmbeddings_FiltersDisallowedTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		resolver  string
		property  string
		results   []*VectorSearchResult
		wantDcids []string
	}{
		{
			name:     "indicator keeps matching single and multi-type rows and drops non-included or empty types",
			resolver: resolve.ResolveResolverIndicator,
			results: []*VectorSearchResult{
				{SubjectID: "geoId/06", Name: "California", CosineSimilarity: 0.99, Types: []string{"State", "Place"}},
				{SubjectID: "empty_types", Name: "Untyped", CosineSimilarity: 0.95, Types: nil},
				{SubjectID: "Count_Person", Name: "Total population", CosineSimilarity: 0.90, Types: []string{"Property", TypeStatisticalVariable}},
				{SubjectID: "dc/topic/Demographics", Name: "Demographics", CosineSimilarity: 0.85, Types: []string{TypeTopic}},
			},
			wantDcids: []string{"Count_Person", "dc/topic/Demographics"},
		},
		{
			name:     "type keeps Class rows and drops non-Class rows",
			resolver: resolve.ResolveResolverType,
			property: "<-description->dcid",
			results: []*VectorSearchResult{
				{SubjectID: "geoId/06", Name: "California", CosineSimilarity: 0.95, Types: []string{"Place"}},
				{SubjectID: "ElementarySchool", Name: "Elementary School", CosineSimilarity: 0.92, Types: []string{"Class", "SchoolTypeEnum"}},
			},
			wantDcids: []string{"ElementarySchool"},
		},
		{
			name:     "non_place drops excluded types and keeps allowed or untyped rows",
			resolver: resolve.ResolveResolverNonPlace,
			property: "<-description->dcid",
			results: []*VectorSearchResult{
				{SubjectID: "Count_Person", Name: "Population", CosineSimilarity: 0.98, Types: []string{TypeStatisticalVariable}},
				{SubjectID: "dc/school/Lincoln", Name: "Lincoln School", CosineSimilarity: 0.95, Types: []string{"School"}},
				{SubjectID: "dc/entity/Untyped", Name: "Untyped Entity", CosineSimilarity: 0.90, Types: nil},
			},
			wantDcids: []string{"dc/school/Lincoln", "dc/entity/Untyped"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ds := NewSpannerDataSource(&coordinateMockSpannerClient{
				vectorSearchRes: tc.results,
			}, &SpannerDataSourceOptions{
				Embedder: &mockEmbedder{embeddingsRes: []float64{0.1, 0.2}},
			})

			got, err := ds.Resolve(context.Background(), &pbv2.ResolveRequest{
				Nodes:    []string{"query"},
				Resolver: tc.resolver,
				Property: tc.property,
			})
			if err != nil {
				t.Fatalf("Resolve() error: %v", err)
			}

			var gotDcids []string
			if len(got.GetEntities()) > 0 {
				for _, c := range got.GetEntities()[0].GetCandidates() {
					gotDcids = append(gotDcids, c.GetDcid())
				}
			}
			if diff := cmp.Diff(tc.wantDcids, gotDcids); diff != "" {
				t.Fatalf("Resolve() candidate DCIDs diff (-want +got):\n%s", diff)
			}
		})
	}
}
