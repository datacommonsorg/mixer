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

package spanner

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/datacommonsorg/mixer/internal/embedder"
	internalmaps "github.com/datacommonsorg/mixer/internal/maps"
	pb "github.com/datacommonsorg/mixer/internal/proto"
	sdmxpb "github.com/datacommonsorg/mixer/internal/proto/sdmx"
	pbv1 "github.com/datacommonsorg/mixer/internal/proto/v1"
	pbv2 "github.com/datacommonsorg/mixer/internal/proto/v2"
	"github.com/datacommonsorg/mixer/internal/server/datasource"
	"github.com/datacommonsorg/mixer/internal/server/dispatcher"
	"github.com/datacommonsorg/mixer/internal/server/recon"
	v2 "github.com/datacommonsorg/mixer/internal/server/v2"
	v2e "github.com/datacommonsorg/mixer/internal/server/v2/event"
	resolvev2 "github.com/datacommonsorg/mixer/internal/server/v2/resolve"
	v3 "github.com/datacommonsorg/mixer/internal/server/v3"
	"github.com/datacommonsorg/mixer/internal/store/files"
	"github.com/datacommonsorg/mixer/internal/translator/sparql"
	"github.com/datacommonsorg/mixer/internal/util"
	"github.com/golang/geo/s2"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fetchAllPageSize is used when we want to fetch all pages of nodes.
// 1000 is chosen as an initial balance between minimizing round-trips and OOM risks.
const fetchAllPageSize = 1000

// svgGroupInfoExclusionList contains StatVarGroup IDs that should be excluded
// from BulkVariableGroupInfo responses (e.g., hidden nodes).
var svgGroupInfoExclusionList = map[string]struct{}{
	"dc/g/Hidden": {},
}

// SpannerDataSource represents a data source that interacts with Spanner.
type SpannerDataSource struct {
	client          SpannerClient
	recogPlaceStore *files.RecogPlaceStore
	mapsClient      internalmaps.MapsClient
	searchConfig    *SpannerSearchConfig
	topicExpander   resolvev2.TopicExpander
	embedder        embedder.Embedder
}

const (
	maxContainedInPlaceEdgesPerS2Cell = 50
	s2CellIDPrefix                    = "s2CellId/"
	s2CellTypePrefix                  = "S2CellLevel"
)

type SpannerDataSourceOptions struct {
	RecogPlaceStore  *files.RecogPlaceStore
	MapsClient       internalmaps.MapsClient
	TopicExpander    resolvev2.TopicExpander
	Embedder         embedder.Embedder
	SearchConfigPath string
}

func NewSpannerDataSource(
	client SpannerClient,
	opts *SpannerDataSourceOptions,
) *SpannerDataSource {
	var searchConfigPath string
	if opts != nil {
		searchConfigPath = opts.SearchConfigPath
	}
	cfg, err := loadSpannerSearchConfig(searchConfigPath)
	if err != nil {
		slog.Error("Failed to load Spanner search config", "path", searchConfigPath, "error", err)
	}
	sds := &SpannerDataSource{
		client:       client,
		searchConfig: cfg,
	}
	if opts != nil {
		sds.recogPlaceStore = opts.RecogPlaceStore
		sds.mapsClient = opts.MapsClient
		sds.topicExpander = opts.TopicExpander
		sds.embedder = opts.Embedder
	}

	return sds
}

// SearchConfig returns the loaded Spanner search config.
func (sds *SpannerDataSource) SearchConfig() *SpannerSearchConfig {
	if sds == nil {
		return nil
	}
	return sds.searchConfig
}

// Type returns the type of the data source.
func (sds *SpannerDataSource) Type() datasource.DataSourceType {
	return datasource.TypeSpanner
}

// Id returns the hashed id of the data source.
func (sds *SpannerDataSource) Id() string {
	return datasource.HashedID(sds.Type(), sds.client.Id())
}

// Node retrieves node data from Spanner.
func (sds *SpannerDataSource) Node(ctx context.Context, req *pbv2.NodeRequest, pageSize int) (*pbv2.NodeResponse, error) {
	arcs, err := v2.ParseProperty(req.GetProperty())
	if err != nil {
		return nil, err
	}
	if len(arcs) == 0 {
		return &pbv2.NodeResponse{}, nil
	}
	// Validate input.
	if len(arcs) > 1 {
		return nil, fmt.Errorf("multiple arcs in node request")
	}
	arc := arcs[0]
	if arc.Decorator != "" && (arc.SingleProp == "" || arc.SingleProp == v3.Wildcard || len(arc.BracketProps) > 0) {
		return nil, fmt.Errorf("chain expressions are only supported for a single property")
	}

	// A source that has returned all of its rows is dropped from the merged
	// pagination token, so a token with no entry for this source means there is
	// nothing left to return. Querying anyway would restart at offset 0.
	offset, isExhausted, err := getOffset(req.GetNextToken(), sds.Id())
	if err != nil {
		return nil, err
	}
	if isExhausted {
		return &pbv2.NodeResponse{}, nil
	}

	artifacts := addOptimizationsToNodeRequest(arc)
	var resp *pbv2.NodeResponse
	if arc.SingleProp == "" && len(arc.BracketProps) == 0 {
		props, err := sds.client.GetNodeProps(ctx, req.Nodes, arc.Out)
		if err != nil {
			return nil, fmt.Errorf("error getting node properties: %v", err)
		}
		resp = nodePropsToNodeResponse(props)
	} else {
		edges, err := sds.client.GetNodeEdgesByID(ctx, req.Nodes, arc, pageSize, offset)
		if err != nil {
			return nil, fmt.Errorf("error getting node edges: %v", err)
		}
		resp, err = nodeEdgesToNodeResponse(req.Nodes, edges, sds.Id(), pageSize, offset)
		if err != nil {
			return nil, err
		}
	}
	removeOptimizationsFromNodeResponse(resp, artifacts)
	return resp, nil
}

// Observation retrieves observation data from Spanner.
func (sds *SpannerDataSource) Observation(ctx context.Context, req *pbv2.ObservationRequest) (*pbv2.ObservationResponse, error) {
	if req.Entity == nil {
		return nil, fmt.Errorf("entity must be specified")
	}

	entities, entityExpr := req.Entity.Dcids, req.Entity.Expression
	if len(entities) > 0 && entityExpr != "" {
		return nil, fmt.Errorf("only one of entity.dcids and entity.expression should be specified")
	}
	if len(entities) == 0 && entityExpr == "" {
		return nil, fmt.Errorf("entity must be specified")
	}

	variables := []string{}
	if req.Variable != nil {
		// Variable expressions are not yet supported in Spanner.
		if req.Variable.Expression != "" {
			slog.Warn("Received spanner request with variable expression. Variable expressions are not yet supported in Spanner.", "expression", req.Variable.Expression)
			return nil, nil
		}
		variables = req.Variable.Dcids
	}
	if entityExpr != "" && len(variables) == 0 {
		return nil, fmt.Errorf("variable must be specified for entity.expression")
	}

	qo := selectFieldsToQueryOptions(req.Select)

	// A request without date/value is existence-only unless facets were
	// requested for explicitly specified variables.
	isExistenceRequest := entityExpr == "" &&
		!qo.date &&
		!qo.value &&
		(!qo.facet || len(variables) == 0)

	switch {
	case isExistenceRequest:
		return sds.handleExistenceRequest(ctx, req, variables, entities)
	case len(variables) == 0:
		// Match legacy behavior: observation fields without variables return no data.
		return &pbv2.ObservationResponse{}, nil
	}

	observations, err := sds.fetchObservations(ctx, req)
	if err != nil {
		return nil, err
	}

	if err := sds.hydrateMissingProvenanceURLs(ctx, observations); err != nil {
		return nil, err
	}

	observations = filterObservationsByDateAndFacet(observations, req.Date, req.Filter)

	return observationsToObservationResponse(req, observations), nil
}

func (sds *SpannerDataSource) hydrateMissingProvenanceURLs(ctx context.Context, observations []*Observation) error {
	provenanceIDSet := map[string]struct{}{}
	for _, observation := range observations {
		if observation.ProvenanceURL == "" && observation.ProvenanceID != "" {
			provenanceIDSet[observation.ProvenanceID] = struct{}{}
		}
	}
	if len(provenanceIDSet) == 0 {
		return nil
	}

	provenanceIDs := slices.Sorted(maps.Keys(provenanceIDSet))

	nodeResp, err := datasource.NodeFetchAll(ctx, sds, &pbv2.NodeRequest{
		Nodes:    provenanceIDs,
		Property: "->" + predUrl,
	}, fetchAllPageSize)
	if err != nil {
		return fmt.Errorf("error resolving provenance URLs: %w", err)
	}

	provenanceIDToURL := provenanceURLMapFromNodeResponse(nodeResp)

	for _, observation := range observations {
		if observation.ProvenanceURL == "" {
			observation.ProvenanceURL = provenanceIDToURL[observation.ProvenanceID]
		}
	}
	return nil
}

func provenanceURLMapFromNodeResponse(nodeResp *pbv2.NodeResponse) map[string]string {
	provenanceIDToURL := map[string]string{}
	for provenanceID, linkedGraph := range nodeResp.GetData() {
		for _, node := range linkedGraph.GetArcs()[predUrl].GetNodes() {
			if node.GetValue() != "" {
				provenanceIDToURL[provenanceID] = node.GetValue()
				break
			}
		}
	}
	return provenanceIDToURL
}

// fetchObservations retrieves observations from Spanner, supporting both direct entity lists and relation expressions (federated or local-only).
func (sds *SpannerDataSource) fetchObservations(ctx context.Context, req *pbv2.ObservationRequest) ([]*Observation, error) {
	entityExpr := req.GetEntity().GetExpression()
	variables := req.GetVariable().GetDcids()
	entities := req.GetEntity().GetDcids()

	if entityExpr == "" {
		// Path 1: Direct fetch for list of entities.
		slog.Debug("SpannerDataSource: fetching observations for direct entity list", "count", len(entities))
		return sds.client.GetObservations(ctx, variables, entities, req.Date)
	}

	containedInPlace, err := v2.ParseContainedInPlace(entityExpr)
	if err != nil {
		slog.Error("Spanner.Observation: failed to parse containedInPlace expression", "expression", entityExpr, "error", err)
		return nil, fmt.Errorf("error parsing containedInPlace: %v", err)
	}

	// Check if expanded DCIDs are available in context (passed by preprocessor).
	preExpandedDcids, ok := ctx.Value(dispatcher.RelationExpressionExpandedEntities).([]string)
	if !ok {
		// Path 2: Local-only execution using one-shot containment query.
		slog.Debug("Spanner.Observation: no expanded entities found in context, using one-shot containment query")
		return sds.client.GetObservationsContainedInPlace(ctx, variables, containedInPlace, req.Date)
	}

	// Path 3: We have pre-expanded entities from the context (e.g., from a remote source).
	// We must combine them by expanding the expression locally, then query for observations for the merged set.
	mergedDcids, err := sds.expandAndMergeEntities(ctx, containedInPlace, preExpandedDcids)
	if err != nil {
		return nil, err
	}

	if len(mergedDcids) == 0 {
		slog.Info("Spanner.Observation: no child DCIDs found after merging local and pre-expanded")
		return []*Observation{}, nil
	}

	slog.Debug("Spanner.Observation: fetching observations for merged entities", "count", len(mergedDcids))
	return sds.client.GetObservations(ctx, variables, mergedDcids, req.Date)
}

// handleExistenceRequest handles existence-only requests for observations.
// Note: 'variables' can contain stat var IDs, stat var group IDs, or topic IDs.
// 'entities' can contain place IDs or source/dataset IDs.
func (sds *SpannerDataSource) handleExistenceRequest(
	ctx context.Context,
	req *pbv2.ObservationRequest,
	variables []string,
	entities []string,
) (*pbv2.ObservationResponse, error) {
	if len(variables) == 0 {
		rows, err := sds.client.CheckVariableExistence(ctx, variables, entities)
		if err != nil {
			return nil, fmt.Errorf("error checking variable existence: %w", err)
		}
		obs := existenceRowsToObservations(rows)
		return obsToExistenceResponse(req, obs), nil
	}

	// Split entities into sources and places.
	sources, places := splitEntities(entities)

	// Split variables into stat vars, stat var groups, and topics.
	statVars, svgs, topics, err := sds.splitVariables(ctx, variables)
	if err != nil {
		return nil, err
	}

	var allRows [][]string

	// TODO (nick-nlb): Update these three checks so that the occur in parallel.
	// 1. StatVars + Places
	if len(statVars) > 0 && len(places) > 0 {
		rows, err := sds.client.CheckVariableExistence(ctx, statVars, places)
		if err != nil {
			return nil, fmt.Errorf("error checking variable existence: %w", err)
		}
		allRows = append(allRows, rows...)
	}

	// 2. StatVars + Sources
	if len(statVars) > 0 && len(sources) > 0 {
		rows, err := sds.client.CheckVariableSourceExistence(ctx, statVars, sources, "")
		if err != nil {
			return nil, fmt.Errorf("error checking SV source existence: %w", err)
		}
		allRows = append(allRows, rows...)
	}

	// 3. SVGs + Sources
	if len(svgs) > 0 && len(sources) > 0 {
		rows, err := sds.client.CheckVariableSourceExistence(ctx, svgs, sources, "linkedMemberOf")
		if err != nil {
			return nil, fmt.Errorf("error checking SVG source existence: %w", err)
		}
		allRows = append(allRows, rows...)
	}

	// 4. Topics + Sources
	if len(topics) > 0 && len(sources) > 0 {
		rows, err := sds.client.CheckVariableSourceExistence(ctx, topics, sources, "linkedMember")
		if err != nil {
			return nil, fmt.Errorf("error checking Topic source existence: %w", err)
		}
		allRows = append(allRows, rows...)
	}

	// 5. SVGs + Places
	if len(svgs) > 0 && len(places) > 0 {
		rows, err := sds.client.CheckVariableGroupPlaceExistence(ctx, svgs, places, "linkedMemberOf")
		if err != nil {
			return nil, fmt.Errorf("error checking SVG place existence: %w", err)
		}
		allRows = append(allRows, rows...)
	}

	// 6. Topics + Places
	if len(topics) > 0 && len(places) > 0 {
		rows, err := sds.client.CheckVariableGroupPlaceExistence(ctx, topics, places, "linkedMember")
		if err != nil {
			return nil, fmt.Errorf("error checking Topic place existence: %w", err)
		}
		allRows = append(allRows, rows...)
	}

	obs := existenceRowsToObservations(allRows)
	return obsToExistenceResponse(req, obs), nil
}

// existenceRowsToObservations converts raw database rows from existence checks to Observation structs.
func existenceRowsToObservations(rows [][]string) []*Observation {
	obs := make([]*Observation, 0, len(rows))
	for _, row := range rows {
		if len(row) != 2 {
			slog.Warn("Existence check returned row with unexpected length", "length", len(row))
			continue
		}
		obs = append(obs, &Observation{
			VariableMeasured: row[0],
			ObservationAbout: row[1],
		})
	}
	return obs
}

// splitEntities splits a list of entities into sources and places based on prefix.
func splitEntities(entities []string) (sources []string, places []string) {
	for _, e := range entities {
		if strings.HasPrefix(e, prefixSource) || strings.HasPrefix(e, prefixDataset) {
			sources = append(sources, e)
		} else {
			places = append(places, e)
		}
	}
	return
}

// splitVariables splits a list of variables into SVs, SVGs, and Topics.
func (sds *SpannerDataSource) splitVariables(ctx context.Context, variables []string) (statVars []string, svgs []string, topics []string, err error) {
	for _, v := range variables {
		if util.IsStatVarGroupDcid(v) {
			svgs = append(svgs, v)
		} else if util.IsTopicDcid(v) {
			topics = append(topics, v)
		} else {
			statVars = append(statVars, v)
		}
	}
	return
}

// expandAndMergeEntities fetches local child places and merges them with pre-expanded DCIDs.
func (sds *SpannerDataSource) expandAndMergeEntities(ctx context.Context, containedInPlace *v2.ContainedInPlace, preExpandedDcids []string) ([]string, error) {
	slog.Info("Spanner.Observation: using pre-expanded entities from context", "count", len(preExpandedDcids))

	// 1. Fetch local child places from Spanner.
	localDcids, err := sds.fetchLocalChildPlaces(ctx, containedInPlace.Ancestor, containedInPlace.ChildPlaceType)
	if err != nil {
		return nil, err
	}
	slog.Info("Spanner.Observation: fetched local child places", "count", len(localDcids))

	// 2. Merge local and remote DCIDs.
	mergedDcids := append(localDcids, preExpandedDcids...)
	slices.Sort(mergedDcids)
	mergedDcids = slices.Compact(mergedDcids)

	return mergedDcids, nil
}

// fetchLocalChildPlaces fetches child places from Spanner.
// Example:
//
//	Inputs: ancestor="geoId/06", childType="County"
//	Outputs: []string{"geoId/06001", "geoId/06002"}, nil
func (sds *SpannerDataSource) fetchLocalChildPlaces(ctx context.Context, ancestor, childType string) ([]string, error) {
	property := fmt.Sprintf("<-%s+{typeOf:%s}", v2.ContainedInPlaceProperty, childType)
	nodeReq := &pbv2.NodeRequest{
		Nodes:    []string{ancestor},
		Property: property,
	}

	// Call Node API to let it handle optimizations (e.g., mapping to linkedContainedInPlace).
	resp, err := datasource.NodeFetchAll(ctx, sds, nodeReq, fetchAllPageSize)
	if err != nil {
		slog.Error("Spanner.Observation: failed to get local child places", "error", err)
		return nil, fmt.Errorf("error getting local child places: %w", err)
	}

	var localDcids []string
	for _, graph := range resp.Data {
		for _, nodes := range graph.Arcs {
			for _, node := range nodes.Nodes {
				if node.Dcid != "" {
					localDcids = append(localDcids, node.Dcid)
				}
			}
		}
	}
	return localDcids, nil
}

// NodeSearch searches nodes in the spanner graph.
func (sds *SpannerDataSource) NodeSearch(ctx context.Context, req *pbv2.NodeSearchRequest) (*pbv2.NodeSearchResponse, error) {
	nodes, err := sds.client.SearchNodes(ctx, req.Query, req.Types)
	if err != nil {
		return nil, fmt.Errorf("error searching nodes: %v", err)
	}
	return searchNodesToNodeSearchResponse(nodes), nil
}

// Resolve searches for nodes in the graph.
func (sds *SpannerDataSource) Resolve(ctx context.Context, req *pbv2.ResolveRequest) (*pbv2.ResolveResponse, error) {
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is nil")
	}
	normalizedResolveRequest, err := resolvev2.ValidateAndParseResolveInputs(req)
	if err != nil {
		return nil, err
	}

	resolver := normalizedResolveRequest.Request.GetResolver()
	if sds.searchConfig != nil {
		if searchConfig, ok := sds.searchConfig.SearchConfigs[resolver]; ok {
			slog.Info("SpannerDataSource: Starting resolution", "resolver", resolver, "num_nodes", len(req.GetNodes()), "inProp", normalizedResolveRequest.InProp)
			return sds.vectorSearchResolution(ctx, normalizedResolveRequest, searchConfig)
		}
	}

	if resolver == resolvev2.ResolveResolverTopic {
		if sds.topicExpander == nil {
			slog.Error("SpannerDataSource: topic expander is not initialized")
			return nil, status.Errorf(codes.FailedPrecondition, "Topic expander is not initialized in SpannerDataSource")
		}
		slog.Info("SpannerDataSource: Starting resolution", "resolver", resolver, "num_nodes", len(req.GetNodes()))
		return resolvev2.ResolveTopics(ctx, sds.topicExpander, req.GetNodes(), req.GetExpandTopics())
	}

	switch normalizedResolveRequest.InProp {
	case resolvev2.GeoCoordinateProperty:
		return sds.resolveCoordinate(ctx, normalizedResolveRequest)
	case resolvev2.DescriptionProperty:
		return sds.resolveDescription(ctx, normalizedResolveRequest)
	default:
		return sds.resolveID(ctx, normalizedResolveRequest)
	}
}

func resolveSearchConfigPath(path string) string {
	if path != "" {
		if _, err := os.Stat(path); err == nil {
			return path
		}
		if profilePath := GetSpannerSearchConfigPath(path); profilePath != "" {
			if _, err := os.Stat(profilePath); err == nil {
				return profilePath
			}
		}
		return path
	}
	return GetSpannerSearchConfigPath("default")
}

// loadSpannerSearchConfig loads the search config for Spanner.
func loadSpannerSearchConfig(path string) (*SpannerSearchConfig, error) {
	resolvedPath := resolveSearchConfigPath(path)
	if resolvedPath == "" {
		return nil, fmt.Errorf("failed to resolve search config path")
	}
	cfg, err := ReadSpannerSearchConfig(resolvedPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load search config from %s: %w", resolvedPath, err)
	}
	embeddingLabels := make(map[string]string, len(cfg.SearchConfigs))
	for k, sc := range cfg.SearchConfigs {
		embeddingLabels[k] = sc.EmbeddingLabel
	}
	slog.Info("Loaded Spanner search config", "path", resolvedPath, "embeddingLabels", embeddingLabels)
	return cfg, nil
}

// validateAndNormalizeVectorSearchTypes validates requested typeOfs against searchConfig
// and returns the SQL node_types filter to apply. When no narrowing typeOf filter is needed
// (empty typeOfs or typeOfs covering all configured IncludedTypes), it returns nil so
// VectorSearchQuery can use the untyped NodeEmbeddingIndex ANN path.
func validateAndNormalizeVectorSearchTypes(searchConfig SearchConfig, typeOfs []string) ([]string, bool) {
	if len(searchConfig.IncludedTypes) > 0 {
		for _, t := range typeOfs {
			if !slices.Contains(searchConfig.IncludedTypes, t) {
				slog.Warn("Embeddings resolution requested for unsupported type.", "type", t, "includedTypes", searchConfig.IncludedTypes)
				return nil, false
			}
		}
	}
	if len(searchConfig.ExcludedTypes) > 0 {
		for _, t := range typeOfs {
			if slices.Contains(searchConfig.ExcludedTypes, t) {
				slog.Warn("Embeddings resolution requested for excluded type.", "type", t, "excludedTypes", searchConfig.ExcludedTypes)
				return nil, false
			}
		}
	}
	if len(typeOfs) == 0 {
		return nil, true
	}
	if len(searchConfig.IncludedTypes) > 0 && coversAllTypes(typeOfs, searchConfig.IncludedTypes) {
		return nil, true
	}
	return typeOfs, true
}

// coversAllTypes reports whether every type in allowed appears in requested.
func coversAllTypes(requested, allowed []string) bool {
	for _, t := range allowed {
		if !slices.Contains(requested, t) {
			return false
		}
	}
	return true
}

// vectorSearchResolution resolves nodes using Spanner vector search.
func (sds *SpannerDataSource) vectorSearchResolution(
	ctx context.Context,
	req *resolvev2.NormalizedResolveRequest,
	searchConfig SearchConfig,
) (*pbv2.ResolveResponse, error) {
	if searchConfig.EmbeddingTable == "" {
		slog.Warn("Embedding table is not configured in SearchConfig.", "resolver", req.Request.GetResolver())
		return &pbv2.ResolveResponse{}, nil
	}

	typeOfs, ok := validateAndNormalizeVectorSearchTypes(searchConfig, req.TypeOfValues)
	if !ok {
		return nil, fmt.Errorf("invalid typeOfs %v for resolver %s", req.TypeOfValues, req.Request.GetResolver())
	}

	resolveResponse := &pbv2.ResolveResponse{
		Entities: []*pbv2.ResolveResponse_Entity{},
	}

	nodes := req.Request.GetNodes()
	errGroup, errCtx := errgroup.WithContext(ctx)
	resolveResponse.Entities = make([]*pbv2.ResolveResponse_Entity, len(nodes))

	if sds.embedder == nil {
		return nil, status.Errorf(codes.Internal, "Embedder is not initialized in SpannerDataSource")
	}
	if searchConfig.EmbeddingModelEndpoint == "" {
		return nil, fmt.Errorf("EmbeddingModelEndpoint is required in SearchConfig")
	}

	for i, node := range nodes {
		i, node := i, node // Capture loop variables
		errGroup.Go(func() error {
			entity := &pbv2.ResolveResponse_Entity{
				Node: node,
			}

			// Get term embedding.
			embeddings, err := sds.embedder.Embed(errCtx, searchConfig.EmbeddingModelEndpoint, string(searchConfig.QueryTaskType), node)
			if err != nil {
				return err
			}
			if len(embeddings) == 0 {
				resolveResponse.Entities[i] = entity
				return nil
			}

			// Vector search (fetch 2x limit to ensure unique candidates count reaches limit after deduplication).
			fetchLimit := searchConfig.Limit * 2
			if fetchLimit <= 0 {
				fetchLimit = searchConfig.Limit
			}

			searchResults, err := sds.client.VectorSearchQuery(
				errCtx,
				searchConfig.EmbeddingTable,
				fetchLimit,
				embeddings,
				searchConfig.NumLeaves,
				searchConfig.Threshold,
				typeOfs,
				searchConfig.EmbeddingLabel,
			)
			if err != nil {
				return status.Errorf(codes.Internal, "failed to perform vector search for %s: %v", node, err)
			}

			// Build candidates with deduplication by SubjectID (highest score first).
			candidates := make([]*pbv2.ResolveResponse_Entity_Candidate, 0, searchConfig.Limit)
			seen := make(map[string]bool, len(searchResults))
			var svDcids []string
			droppedByType := 0
			for _, res := range searchResults {
				if !matchesSearchConfigTypes(res.Types, searchConfig) {
					droppedByType++
					continue
				}
				if seen[res.SubjectID] {
					continue
				}
				seen[res.SubjectID] = true

				c := &pbv2.ResolveResponse_Entity_Candidate{
					Dcid:   res.SubjectID,
					Name:   res.Name,
					TypeOf: res.Types,
					Metadata: map[string]string{
						"score":    fmt.Sprintf("%.4f", res.CosineSimilarity),
						"sentence": res.Name,
					},
				}
				if slices.Contains(res.Types, TypeTopic) && sds.topicExpander != nil {
					if name := sds.topicExpander.GetTopicDisplayName(errCtx, res.SubjectID); name != "" {
						c.Name = name
					}
					children, err := sds.topicExpander.ExpandTopic(errCtx, res.SubjectID, req.Request.GetExpandTopics())
					if err != nil {
						slog.Error("Failed to expand topic during Spanner embedding resolution", "topic", res.SubjectID, "error", err)
					}
					c.Children = children
				}
				candidates = append(candidates, c)
				if slices.Contains(res.Types, TypeStatisticalVariable) {
					svDcids = append(svDcids, res.SubjectID)
				}
				if searchConfig.Limit > 0 && len(candidates) >= searchConfig.Limit {
					break
				}
			}
			if droppedByType > 0 {
				slog.Warn(
					"Dropped vector search results not matching search config types.",
					"resolver", req.Request.GetResolver(),
					"embeddingLabel", searchConfig.EmbeddingLabel,
					"dropped", droppedByType,
					"total", len(searchResults),
				)
			}
			sds.populateStatVarInfo(errCtx, candidates, svDcids)
			entity.Candidates = candidates
			resolveResponse.Entities[i] = entity
			return nil
		})
	}

	if err := errGroup.Wait(); err != nil {
		return nil, err
	}

	return resolveResponse, nil
}

// matchesSearchConfigTypes reports whether nodeTypes is permitted by searchConfig:
// when IncludedTypes is non-empty, at least one type must match; when ExcludedTypes
// is non-empty, no type may match.
func matchesSearchConfigTypes(nodeTypes []string, searchConfig SearchConfig) bool {
	if len(searchConfig.IncludedTypes) > 0 {
		matched := false
		for _, t := range nodeTypes {
			if slices.Contains(searchConfig.IncludedTypes, t) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, t := range nodeTypes {
		if slices.Contains(searchConfig.ExcludedTypes, t) {
			return false
		}
	}
	return true
}

// populateStatVarInfo sets the name and observation properties of statistical variable candidates from
// their variable metadata. The vector search returns the embedding sentence that matched the query as the
// name (e.g. "population count" for Count_Person), so it is replaced with the variable's own name (e.g.
// "Total population"), as the embeddings-server resolver does; the sentence stays in the "sentence"
// metadata. Candidates without metadata keep the sentence as their name.
func (sds *SpannerDataSource) populateStatVarInfo(
	ctx context.Context,
	candidates []*pbv2.ResolveResponse_Entity_Candidate,
	svDcids []string,
) {
	if sds.topicExpander == nil || len(svDcids) == 0 {
		return
	}
	svInfos, err := sds.topicExpander.GetSVPropertyInfos(ctx, svDcids)
	if err != nil {
		slog.Warn("Failed to fetch SV property infos during vector search", "error", err)
		return
	}
	for _, c := range candidates {
		if info, ok := svInfos[c.GetDcid()]; ok {
			if info.Name != "" {
				c.Name = info.Name
			}
			c.ObservationProperties = info.ObservationProperties
		}
	}
}

// Sparql executes a SPARQL query against the Spanner data source.
func (sds *SpannerDataSource) Sparql(ctx context.Context, req *pb.SparqlRequest) (*pb.QueryResponse, error) {
	nodes, queries, opts, err := sparql.ParseQuery(req.GetQuery())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "error parsing sparql request: %v", err)
	}
	results, err := sds.client.Sparql(ctx, nodes, queries, opts)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error executing sparql query: %v", err)
	}
	response, err := sparqlResultsToQueryResponse(nodes, results)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error converting sparql results to query response: %v", err)
	}
	return response, nil
}

// resolveCoordinate resolves geo coordinates to DCIDs using S2 level-10 cell mappings.
func (sds *SpannerDataSource) resolveCoordinate(
	ctx context.Context,
	req *resolvev2.NormalizedResolveRequest,
) (*pbv2.ResolveResponse, error) {
	type coordinateNode struct {
		node   string
		cellID string
	}

	coordinateNodes := []coordinateNode{}
	cellIDSet := map[string]struct{}{}
	for _, node := range req.Request.GetNodes() {
		lat, lng, err := resolvev2.ParseCoordinate(node)
		if err != nil {
			return nil, err
		}
		cellID := level10S2CellID(lat, lng)
		coordinateNodes = append(coordinateNodes, coordinateNode{
			node:   node,
			cellID: cellID,
		})
		cellIDSet[cellID] = struct{}{}
	}

	containedInPlaceArc := &v2.Arc{SingleProp: v2.ContainedInPlaceProperty, Out: true}
	// GetNodeEdgesByIDQuery always applies LIMIT pageSize+1. Coordinate resolve
	// expects at most 50 relevant place edges per S2 cell, so size the batched
	// lookup by the number of unique cells in the request.
	cellToEdges, err := sds.client.GetNodeEdgesByID(
		ctx,
		util.StringSetToSlice(cellIDSet),
		containedInPlaceArc,
		len(cellIDSet)*maxContainedInPlaceEdgesPerS2Cell,
		0,
	)
	if err != nil {
		return nil, err
	}

	resp := &pbv2.ResolveResponse{}
	for _, coordinateNode := range coordinateNodes {
		candidateSet := map[string]struct{}{}
		places := []*pb.ResolveCoordinatesResponse_Place{}
		for _, edge := range cellToEdges[coordinateNode.cellID] {
			// Skip S2 cells to return actual places only (S2 cells can point to other
			// S2 cells via containedInPlace).
			if edge.Value == "" || isS2CellNode(edge) {
				continue
			}
			dominantType, err := util.GetDominantType(edge.Types)
			if err != nil {
				return nil, err
			}
			// Coordinate resolve filters by dominant type only. Secondary types on
			// the place node do not qualify a candidate for a typeOf match.
			if len(req.TypeOfValues) > 0 && !matchesRequestedType(dominantType, req.TypeOfValues) {
				continue
			}
			if _, ok := candidateSet[edge.Value]; ok {
				continue
			}
			candidateSet[edge.Value] = struct{}{}
			places = append(places, &pb.ResolveCoordinatesResponse_Place{
				Dcid:         edge.Value,
				DominantType: dominantType,
			})
		}
		resp.Entities = append(resp.Entities, &pbv2.ResolveResponse_Entity{
			Node:       coordinateNode.node,
			Candidates: resolvev2.GetSortedResolvedPlaceCandidates(places),
		})
	}

	return resp, nil
}

// resolveDescription resolves entity descriptions to DCIDs.
func (sds *SpannerDataSource) resolveDescription(
	ctx context.Context,
	req *resolvev2.NormalizedResolveRequest,
) (*pbv2.ResolveResponse, error) {
	if sds.recogPlaceStore == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "Description resolution is not configured (recogPlaceStore is nil)")
	}
	typeOfs := req.TypeOfValues
	if len(typeOfs) == 0 {
		typeOfs = []string{""}
	}

	// Prepare entity info set.
	entityInfoSet := map[recon.EntityInfo]struct{}{}
	for _, node := range req.Request.GetNodes() {
		for _, typeOf := range typeOfs {
			entityInfoSet[recon.EntityInfo{Description: node, TypeOf: typeOf}] = struct{}{}
		}
	}

	// Define Spanner-specific lookup functions.
	placeIdToDcidFunc := func(ctx context.Context, placeIds []string) (map[string][]string, error) {
		return sds.client.ResolveByID(ctx, placeIds, "placeId", "dcid")
	}

	// Resolve DCIDs.
	entityInfoToDCIDs, dcidSet, err := recon.ResolveDCIDs(
		ctx, sds.mapsClient, sds.recogPlaceStore, placeIdToDcidFunc, entityInfoSet)
	if err != nil {
		return nil, err
	}

	// Get types of the DCIDs from Spanner.
	dcidToTypeSet, err := sds.fetchTypes(ctx, dcidSet)
	if err != nil {
		return nil, err
	}

	// Assemble results.
	resp := &pbv2.ResolveResponse{}
	for _, node := range req.Request.GetNodes() {
		resEntity := &pbv2.ResolveResponse_Entity{
			Node: node,
		}
		// Deduplicate without changing the population-ranked order from ResolveDCIDs.
		seen := map[string]struct{}{}
		for _, typeOf := range typeOfs {
			e := recon.EntityInfo{Description: node, TypeOf: typeOf}
			if dcids, ok := entityInfoToDCIDs[e]; ok {
				for _, dcid := range dcids {
					if typeOf != "" {
						// Filter by type.
						types, ok := dcidToTypeSet[dcid]
						if !ok {
							continue
						}
						if _, ok := types[typeOf]; !ok {
							continue
						}
					}
					if _, ok := seen[dcid]; ok {
						continue
					}
					seen[dcid] = struct{}{}
					resEntity.Candidates = append(resEntity.Candidates, &pbv2.ResolveResponse_Entity_Candidate{
						Dcid: dcid,
					})
				}
			}
		}
		resp.Entities = append(resp.Entities, resEntity)
	}

	return resp, nil
}

func (sds *SpannerDataSource) resolveID(ctx context.Context, req *resolvev2.NormalizedResolveRequest) (*pbv2.ResolveResponse, error) {
	nodeToCandidates, err := sds.client.ResolveByID(ctx, req.Request.GetNodes(), req.InProp, req.OutProp)
	if err != nil {
		return nil, fmt.Errorf("error resolving ids: %v", err)
	}
	return candidatesToResolveResponse(nodeToCandidates), nil
}

// fetchTypes gets the types of the provided DCIDs from Spanner.
func (sds *SpannerDataSource) fetchTypes(
	ctx context.Context,
	dcidSet map[string]struct{},
) (map[string]map[string]struct{}, error) {
	dcidToTypeSet := map[string]map[string]struct{}{}
	if len(dcidSet) == 0 {
		return dcidToTypeSet, nil
	}

	typeArc := &v2.Arc{SingleProp: "typeOf", Out: true}
	dcidToEdges, err := sds.client.GetNodeEdgesByID(ctx, util.StringSetToSlice(dcidSet), typeArc, unpaginatedLookupPageSize, 0)
	if err != nil {
		return nil, err
	}
	for dcid, edges := range dcidToEdges {
		dcidToTypeSet[dcid] = map[string]struct{}{}
		for _, edge := range edges {
			dcidToTypeSet[dcid][edge.Value] = struct{}{}
		}
	}
	return dcidToTypeSet, nil
}

func level10S2CellID(lat, lng float64) string {
	cellID := s2.CellIDFromLatLng(s2.LatLngFromDegrees(lat, lng)).Parent(10)
	return fmt.Sprintf("%s0x%016x", s2CellIDPrefix, uint64(cellID))
}

func matchesRequestedType(candidateType string, filterTypes []string) bool {
	for _, filterType := range filterTypes {
		if candidateType == filterType {
			return true
		}
	}
	return false
}

// isS2CellNode checks if the edge points to an S2 cell node by checking its types.
func isS2CellNode(edge *Edge) bool {
	for _, nodeType := range edge.Types {
		if strings.HasPrefix(nodeType, s2CellTypePrefix) {
			return true
		}
	}
	return false
}

type eventCollectionDateRequest struct {
	placeID   string
	eventType string
}

// Event retrieves event data from Spanner.
func (sds *SpannerDataSource) Event(ctx context.Context, req *pbv2.EventRequest) (*pbv2.EventResponse, error) {
	arcs, err := v2.ParseProperty(req.GetProperty())
	if err != nil {
		return nil, err
	}

	if parsedReq := parseEventCollectionDate(req, arcs); parsedReq != nil {
		return sds.handleEventCollectionDate(ctx, parsedReq)
	}

	parsedReq, err := parseEventCollection(req, arcs)
	if err != nil {
		return nil, err
	}
	if parsedReq != nil {
		return sds.handleEventCollection(ctx, parsedReq)
	}

	return nil, status.Errorf(codes.InvalidArgument, "unsupported event request property: %s", req.GetProperty())
}

// parseEventCollectionDate checks if the arcs match the pattern for EventCollectionDate and returns the parsed elements.
// Pattern: <-location{typeOf:EventType}->date
func parseEventCollectionDate(req *pbv2.EventRequest, arcs []*v2.Arc) *eventCollectionDateRequest {
	if len(arcs) != 2 {
		return nil
	}
	// arcs[0] should be <-location
	// arcs[1] should be ->date
	if arcs[0].Out || !arcs[1].Out {
		return nil
	}
	if arcs[0].SingleProp != "location" || arcs[1].SingleProp != "date" {
		return nil
	}
	typeOfs, ok := arcs[0].Filter["typeOf"]
	if !ok || len(typeOfs) == 0 {
		return nil
	}
	return &eventCollectionDateRequest{
		placeID:   req.GetNode(),
		eventType: typeOfs[0],
	}
}

// handleEventCollectionDate handles EventCollectionDate requests.
func (sds *SpannerDataSource) handleEventCollectionDate(ctx context.Context, req *eventCollectionDateRequest) (*pbv2.EventResponse, error) {
	dates, err := sds.client.GetEventCollectionDate(ctx, req.placeID, req.eventType)
	if err != nil {
		return nil, fmt.Errorf("error getting event collection date: %v", err)
	}

	return &pbv2.EventResponse{
		EventCollectionDate: &pbv1.EventCollectionDate{
			Dates: dates,
		},
	}, nil
}

func (sds *SpannerDataSource) BulkVariableInfo(ctx context.Context, req *pbv1.BulkVariableInfoRequest) (*pbv1.BulkVariableInfoResponse, error) {
	metadata, err := sds.client.GetProvenanceSummary(ctx, req.GetNodes())
	if err != nil {
		return nil, fmt.Errorf("error getting variable metadata from Spanner: %v", err)
	}
	return generateBulkVariableInfoResponse(metadata), nil
}

// parseEventCollection checks if the arcs match the pattern for EventCollection and returns the parsed request.
// Pattern: <-location{typeOf:EventType, date:Date, filter_prop:filter_val}
func parseEventCollection(req *pbv2.EventRequest, arcs []*v2.Arc) (*pbv1.EventCollectionRequest, error) {
	if len(arcs) != 1 {
		return nil, nil
	}
	arc := arcs[0]
	if arc.Out || arc.SingleProp != "location" {
		return nil, nil
	}
	typeOfs, ok := arc.Filter["typeOf"]
	if !ok || len(typeOfs) == 0 {
		return nil, fmt.Errorf("event collection requires 'typeOf' filter")
	}

	res := &pbv1.EventCollectionRequest{
		EventType:         typeOfs[0],
		AffectedPlaceDcid: req.GetNode(),
	}

	if dates, ok := arc.Filter["date"]; ok && len(dates) > 0 {
		res.Date = dates[0]
	}

	// Handle standard filters (e.g. area).
	for k, v := range arc.Filter {
		if k == "typeOf" || k == "date" {
			continue
		}
		if len(v) != 1 {
			return nil, fmt.Errorf("extra filter '%s' can only have one value", k)
		}
		spec, err := v2e.ParseEventCollectionFilter(k, v[0])
		if err != nil {
			return nil, fmt.Errorf("invalid filter format for '%s': %v", k, err)
		}
		res.FilterProp = spec.Prop
		res.FilterLowerLimit = spec.LowerLimit
		res.FilterUpperLimit = spec.UpperLimit
		res.FilterUnit = spec.Unit
		break // V2 supports at most one extra filter
	}

	return res, nil
}

// handleEventCollection handles EventCollection requests.
func (sds *SpannerDataSource) handleEventCollection(ctx context.Context, req *pbv1.EventCollectionRequest) (*pbv2.EventResponse, error) {
	collection, err := sds.client.GetEventCollection(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("error getting event collection: %v", err)
	}

	return &pbv2.EventResponse{
		EventCollection: collection,
	}, nil

}

func (sds *SpannerDataSource) BulkVariableGroupInfo(ctx context.Context, req *pbv1.BulkVariableGroupInfoRequest) (*pbv1.BulkVariableGroupInfoResponse, error) {
	// Validate input.
	if len(req.GetNodes()) == 0 {
		return nil, status.Errorf(codes.InvalidArgument, "request must specify at least one node")
	}
	if req.NumEntitiesExistence < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "numEntitiesExistence must be non-negative")
	}
	nodeToTypes, err := sds.client.FilterNodesByTypes(ctx, req.GetNodes(), []string{"StatVarGroup", "Topic"})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error filtering nodes: %v", err)
	}

	foundNodes := map[string]bool{}
	invalidNodeMap := map[string]bool{}
	var svgs []string
	var topics []string

	for node, matchedTypes := range nodeToTypes {
		foundNodes[node] = true
		for _, t := range matchedTypes {
			switch t {
			case "StatVarGroup":
				if _, ok := svgGroupInfoExclusionList[node]; ok {
					invalidNodeMap[node] = true
				} else {
					svgs = append(svgs, node)
				}
			case "Topic":
				topics = append(topics, node)
			}
		}
	}
	for _, node := range req.GetNodes() {
		if !foundNodes[node] {
			invalidNodeMap[node] = true
		}
	}
	var invalidNodes []string
	for node := range invalidNodeMap {
		invalidNodes = append(invalidNodes, node)
	}
	if len(svgs) > 0 && len(topics) > 0 {
		return nil, status.Errorf(codes.InvalidArgument, "cannot mix Topic and StatVarGroup nodes in request")
	}

	// Unfiltered case.
	if len(req.ConstrainedEntities) == 0 {
		svgInfo, err := sds.client.GetStatVarGroupNode(ctx, svgs, req.GetIncludeDefinitions())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "error getting StatVarGroupNode from Spanner: %v", err)
		}
		resp := svgInfoToBulkVariableGroupInfoResponse(svgInfo, svgs)
		resp.Data = filterVariableGroupInfo(resp.GetData(), invalidNodes)
		return resp, nil
	}

	var constrainedPlaces []string
	var constrainedImport string
	for _, constraint := range req.ConstrainedEntities {
		if strings.HasPrefix(constraint, prefixDataset) || strings.HasPrefix(constraint, prefixSource) {
			if constrainedImport != "" {
				return nil, status.Errorf(codes.InvalidArgument, "only one import constraint can be specified")
			}
			constrainedImport = constraint
		} else {
			constrainedPlaces = append(constrainedPlaces, constraint)
		}
	}

	// Filter Topic.
	if len(topics) > 0 {
		counts, err := sds.client.GetFilteredTopic(ctx, req.GetNodes(), constrainedPlaces, constrainedImport, int(req.NumEntitiesExistence))
		if err != nil {
			return nil, status.Errorf(codes.Internal, "error getting filtered topic count from Spanner: %v", err)
		}
		resp := filteredTopicInfoToBulkVariableGroupInfoResponse(counts, topics)
		resp.Data = filterVariableGroupInfo(resp.GetData(), invalidNodes)
		return resp, nil
	}

	// Filter StatVarGroup.
	filteredSVGInfo, err := sds.client.GetFilteredStatVarGroupNode(ctx, svgs, constrainedPlaces, constrainedImport, int(req.NumEntitiesExistence), req.GetIncludeDefinitions())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error getting filtered StatVarGroupNode from Spanner: %v", err)
	}
	resp := filteredSVGInfoToBulkVariableGroupInfoResponse(filteredSVGInfo)
	resp.Data = filterVariableGroupInfo(resp.GetData(), invalidNodes)
	return resp, nil
}

// SdmxData retrieves observations from Spanner.
func (sds *SpannerDataSource) SdmxData(ctx context.Context, req *sdmxpb.SdmxDataQuery) (*sdmxpb.SdmxDataResult, error) {
	return sds.client.GetSdmxObservations(ctx, req)
}

// SdmxAvailability retrieves available SDMX component values from Spanner.
func (sds *SpannerDataSource) SdmxAvailability(ctx context.Context, req *sdmxpb.SdmxAvailabilityQuery) (*sdmxpb.SdmxAvailabilityResult, error) {
	return sds.client.GetSdmxAvailability(ctx, req)
}

// ChildTypes returns the child entity types of each requested ancestor from the LinkedEdge table, or from
// Edge when LinkedEdge is disabled.
func (sds *SpannerDataSource) ChildTypes(ctx context.Context, req *pbv2.ChildTypesRequest) (*pbv2.ChildTypesResponse, error) {
	childTypes, err := sds.client.GetChildTypes(ctx, req.GetAncestors())
	if err != nil {
		return nil, err
	}
	resp := &pbv2.ChildTypesResponse{ChildTypes: map[string]*pbv2.ChildTypesResponse_ChildTypes{}}
	for ancestor, types := range childTypes {
		resp.ChildTypes[ancestor] = &pbv2.ChildTypesResponse_ChildTypes{Types: types}
	}
	return resp, nil
}

// SampleChildEntities returns a sample of each requested ancestor's child entities of one type from the
// LinkedEdge table, or from Edge when LinkedEdge is disabled.
func (sds *SpannerDataSource) SampleChildEntities(ctx context.Context, req *pbv2.SampleChildEntitiesRequest) (*pbv2.SampleChildEntitiesResponse, error) {
	samples, err := sds.client.SampleChildEntities(ctx, req.GetAncestors(), req.GetChildType(), int(req.GetLimitPerAncestor()))
	if err != nil {
		return nil, err
	}
	resp := &pbv2.SampleChildEntitiesResponse{ChildEntities: map[string]*pbv2.SampleChildEntitiesResponse_ChildEntities{}}
	for ancestor, children := range samples {
		resp.ChildEntities[ancestor] = &pbv2.SampleChildEntitiesResponse_ChildEntities{Dcids: children}
	}
	return resp, nil
}

// filterVariableGroupInfo filters out excluded SVGs from the response data and appends invalid nodes.
func filterVariableGroupInfo(data []*pbv1.VariableGroupInfoResponse, invalidNodes []string) []*pbv1.VariableGroupInfoResponse {
	filteredData := make([]*pbv1.VariableGroupInfoResponse, 0, len(data)+len(invalidNodes))

	for _, item := range data {
		itemToAppend := item
		needsModification := false

		if item.GetInfo() != nil {
			for _, child := range item.GetInfo().GetChildStatVarGroups() {
				if _, ok := svgGroupInfoExclusionList[child.Id]; ok {
					needsModification = true
					break
				}
			}
		}

		if needsModification {
			// Only clone items that needs mutation
			itemToAppend = proto.Clone(item).(*pbv1.VariableGroupInfoResponse)
			childGroups := itemToAppend.GetInfo().GetChildStatVarGroups()
			filteredChildren := make([]*pb.StatVarGroupNode_ChildSVG, 0, len(childGroups))
			for _, child := range childGroups {
				if _, ok := svgGroupInfoExclusionList[child.Id]; ok {
					itemToAppend.Info.DescendentStatVarCount -= child.DescendentStatVarCount
				} else {
					filteredChildren = append(filteredChildren, child)
				}
			}
			if itemToAppend.Info.DescendentStatVarCount < 0 {
				itemToAppend.Info.DescendentStatVarCount = 0
			}
			itemToAppend.Info.ChildStatVarGroups = filteredChildren
		}

		filteredData = append(filteredData, itemToAppend)
	}

	for _, node := range invalidNodes {
		filteredData = append(filteredData, &pbv1.VariableGroupInfoResponse{
			Node: node,
			Info: &pb.StatVarGroupNode{},
		})
	}

	return filteredData
}

// FilterStatVarsByEntity filters a list of stat vars by entity existence.
func (sds *SpannerDataSource) FilterStatVarsByEntity(ctx context.Context, req *pb.FilterStatVarsByEntityRequest) (*pb.FilterStatVarsByEntityResponse, error) {
	svList := req.GetStatVars()
	entities := req.GetEntities()

	if len(svList) == 0 {
		return &pb.FilterStatVarsByEntityResponse{}, nil
	}

	if len(entities) == 0 {
		return &pb.FilterStatVarsByEntityResponse{
			StatVars: svList,
		}, nil
	}

	ids := make([]string, 0, len(svList))
	for _, item := range svList {
		ids = append(ids, item.Dcid)
	}

	rows, err := sds.client.CheckVariableExistence(ctx, ids, entities)
	if err != nil {
		slog.Error("Error checking variable existence",
			"error", err,
			"num_stat_vars", len(ids),
			"num_entities", len(entities),
			"stat_vars_sample", ids[:min(5, len(ids))],
			"entities_sample", entities[:min(5, len(entities))],
		)
		return nil, fmt.Errorf("error checking variable existence: %w", err)
	}

	// Build a set of valid variables
	validVars := make(map[string]struct{}, len(svList))
	for _, row := range rows {
		if len(row) < 1 {
			continue
		}
		v := row[0]
		validVars[v] = struct{}{}
	}

	// Filter the input list based on the set above
	result := make([]*pb.EntityInfo, 0, len(svList))
	for _, node := range svList {
		if _, exists := validVars[node.Dcid]; exists {
			result = append(result, node)
		}
	}

	return &pb.FilterStatVarsByEntityResponse{
		StatVars: result,
	}, nil
}
