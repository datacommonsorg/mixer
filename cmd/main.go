// Copyright 2023 Google LLC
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

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"runtime"
	"runtime/pprof"
	"time"

	"github.com/datacommonsorg/mixer/internal/agent"
	"github.com/datacommonsorg/mixer/internal/embedder"
	"github.com/datacommonsorg/mixer/internal/featureflags"
	logger "github.com/datacommonsorg/mixer/internal/log"
	"github.com/datacommonsorg/mixer/internal/maps"
	"github.com/datacommonsorg/mixer/internal/metrics"
	"github.com/datacommonsorg/mixer/internal/nodefetcher"
	pbs "github.com/datacommonsorg/mixer/internal/proto/service"
	"github.com/datacommonsorg/mixer/internal/server"
	"github.com/datacommonsorg/mixer/internal/server/cache"
	"github.com/datacommonsorg/mixer/internal/server/datasource"
	"github.com/datacommonsorg/mixer/internal/server/datasources"
	"github.com/datacommonsorg/mixer/internal/server/dispatcher"
	"github.com/datacommonsorg/mixer/internal/server/healthcheck"
	"github.com/datacommonsorg/mixer/internal/server/mcp"
	"github.com/datacommonsorg/mixer/internal/server/redis"
	"github.com/datacommonsorg/mixer/internal/server/remote"
	"github.com/datacommonsorg/mixer/internal/server/spanner"
	"github.com/datacommonsorg/mixer/internal/server/topic"
	"github.com/datacommonsorg/mixer/internal/server/v2/resolve"
	"github.com/datacommonsorg/mixer/internal/server/v3/observation"
	"github.com/datacommonsorg/mixer/internal/sqldb"
	"github.com/datacommonsorg/mixer/internal/store"
	"github.com/datacommonsorg/mixer/internal/store/bigtable"
	"golang.org/x/oauth2/google"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/profiler"
	"google.golang.org/api/compute/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"

	cbt "cloud.google.com/go/bigtable"
)

const (
	// Refresh interval for server hooks.
	periodicRefreshInterval = 1 * time.Hour
)

var (
	// Server config
	port                = flag.Int("port", 12345, "Port on which to run the server.")
	httpPort            = flag.Int("http_port", 12346, "Port on which to run the HTTP server.")
	mcpInstructionsDir  = flag.String("mcp_instructions_dir", os.Getenv("DC_INSTRUCTIONS_DIR"), "Custom directory path (local or gs://) for MCP server/tool/skill instructions.")
	mcpSearchScope      = flag.String("mcp_search_scope", os.Getenv("DC_SEARCH_SCOPE"), "Optional search scope target for MCP indicator searches (e.g. custom_only, base_only, base_and_custom).")
	mcpDefaultVersion   = flag.String("mcp_default_version", mcp.DefaultVersionID, "Default MCP version backing the unversioned /mcp alias.")
	enableMcpPreview    = flag.Bool("enable_mcp_preview", false, "Whether to mount the /mcp/preview alias (serving the preview-stage MCP version, or the latest stable version if none).")
	hostProject         = flag.String("host_project", "", "The GCP project to run the mixer instance.")
	genAIClientLocation = flag.String("genai_client_location", "", "The GCP location for GenAI client.")
	writeUsageLogs      = flag.Bool("write_usage_logs", false, "Whether to write usage logs.")
	// BigQuery (Sparql)
	useBigquery      = flag.Bool("use_bigquery", true, "Use Bigquery to serve Sparql Query.")
	bigQueryDataset  = flag.String("bq_dataset", "", "DataCommons BigQuery dataset.")
	schemaPath       = flag.String("schema_path", "", "The directory that contains the schema mapping files")
	bqBillingProject = flag.String("bq_billing_project", "", "The bigquery client project. Query is billed to this project.")
	// Base Bigtable Cache
	useBaseBigtable  = flag.Bool("use_base_bigtable", true, "Use base bigtable cache")
	baseBigtableInfo = flag.String("base_bigtable_info", "", "Yaml formatted text containing information for base Bigtable")
	// Custom Bigtable Cache
	useCustomBigtable  = flag.Bool("use_custom_bigtable", false, "Use custom bigtable cache")
	customBigtableInfo = flag.String("custom_bigtable_info", "", "Yaml formatted text containing information for custom Bigtable")
	// Branch Bigtable Cache
	useBranchBigtable = flag.Bool("use_branch_bigtable", true, "Use branch bigtable cache")
	// SQLite database
	useSQLite  = flag.Bool("use_sqlite", false, "Use SQLite as database.")
	sqlitePath = flag.String("sqlite_path", "", "SQLite database file path.")
	// CloudSQL
	useCloudSQL      = flag.Bool("use_cloudsql", false, "Use Google CloudSQL as database.")
	cloudSQLInstance = flag.String("cloudsql_instance", "", "CloudSQL instance name: e.g. project:region:instance")
	// SQL data path
	// Cache SV/SVG data
	cacheSVG = flag.Bool("cache_svg", true, "Whether to cache stat var (group) info and search index")
	// Include maps client
	useMapsApi = flag.Bool("use_maps_api", true, "Uses maps API for place recognition.")
	// Remote mixer url. The API serves merged data from local and remote mixer
	remoteMixerDomain = flag.String("remote_mixer_domain", "", "Remote mixer domain to fetch and merge data for API response.")
	// Profile startup memory instead of listening for requests
	startupMemoryProfile = flag.String("startup_memprof", "", "File path to write the memory profile of mixer startup to")
	// Serve live profiles of the process (CPU, memory, etc.) over HTTP on this port
	httpProfilePort   = flag.Int("httpprof_port", 0, "Port to serve HTTP profiles from")
	foldRemoteRootSvg = flag.Bool("fold_remote_root_svg", false, "Whether to fold root SVG from remote mixer")
	// Spanner Graph
	useSpannerGraph  = flag.Bool("use_spanner_graph", false, "Use Cloud Spanner Graph as database.")
	spannerGraphInfo = flag.String("spanner_graph_info", "", "Yaml formatted text containing information for Spanner Graph.")
	// Redis.
	useRedis  = flag.Bool("use_redis", false, "Use Redis cache.")
	redisInfo = flag.String("redis_info", "", "Yaml formatted text containing information for redis instances.")
	// OpenTelemetry metrics exporter
	metricsExporter = flag.String(
		"metrics_exporter",
		"",
		"Which exporter to use for OpenTelemetry metrics. Valid values are otlp, prometheus, and console (or blank for no-op).",
	)
	featureFlagsPath = flag.String(
		"feature_flags_path",
		"",
		"Path to the feature flags config file.",
	)
	embeddingsServerURL = flag.String(
		"embeddings_server_url",
		"",
		"URL for the embeddings server.",
	)
	resolveEmbeddingsIndexes = flag.String(
		"resolve_embeddings_indexes",
		"",
		"Comma separated list of indexes to use for embeddings resolution.",
	)
	spannerSearchConfigPath = flag.String(
		"spanner_search_config_path",
		"",
		"Path to Spanner search config YAML file.",
	)
	agentDefaultExpandTopics = flag.Bool(
		"agent_default_expand_topics",
		true,
		"Default value for expand_topics in agent search_indicators if not specified in request.",
	)
)

func main() {
	// Sets up structured logger defaults.
	logger.SetUpLogger()

	slog.Info("Enter mixer main() function")
	// Parse flag
	flag.Parse()
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	var err error
	flags, err := featureflags.NewFlags(*featureFlagsPath)
	if err != nil {
		slog.Error("Failed to create feature flags", "error", err)
		os.Exit(1)
	}
	slog.Info("Created feature flags")

	ctx := context.Background()

	// The new Spanner-based backend can be enabled either by a server config flag (for stable configuration) or a feature flag (for experimental configuration).
	// After launch, only the server config should be used.
	shouldUseSpannerGraph := *useSpannerGraph || flags.UseSpannerGraph

	credentials, err := google.FindDefaultCredentials(ctx, compute.ComputeScope)
	if err == nil && credentials.ProjectID != "" {
		cfg := profiler.Config{
			Service:        "datacommons-api",
			ServiceVersion: *baseBigtableInfo + *customBigtableInfo,
		}
		err := profiler.Start(cfg)
		if err != nil {
			slog.Warn("Failed to start profiler", "error", err)
		}
	}

	// Configure metrics exporter.
	if *metricsExporter == "otlp" {
		// Push to an OTLP collector.
		err := metrics.ExportOtlpOverGrpc(ctx)
		if err != nil {
			slog.Error("Failed to start metrics server", "error", err)
			os.Exit(1)
		}
	} else if *metricsExporter == "prometheus" {
		// Serve an HTTP endpoint that can be scraped by Prometheus.
		err := metrics.ExportPrometheusOverHttp()
		if err != nil {
			slog.Error("Failed to start metrics server", "error", err)
			os.Exit(1)
		}
	} else if *metricsExporter == "console" {
		// Print to the console.
		metrics.ExportToConsole()
	} else if *metricsExporter != "" {
		slog.Error("Unknown metrics exporter", "exporter", *metricsExporter)
		os.Exit(1)
	}
	defer func() {
		metrics.ShutdownWithTimeout()
	}()

	// Create grpc server.
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			metrics.InjectMethodNameUnaryInterceptor,
		),
		grpc.ChainStreamInterceptor(
			metrics.InjectMethodNameStreamInterceptor,
		),
	)

	// Data sources.
	sources := []datasource.DataSource{}

	// Spanner Graph.
	var spannerClient spanner.SpannerClient
	if shouldUseSpannerGraph {
		queryConfig := spanner.QueryConfig{
			BulkSVGBuildRightNodes:                         flags.BulkSVGBuildRightNodes,
			ContainedInPlaceAncestorFirstTypes:             flags.ContainedInPlaceAncestorFirstTypes,
			ContainedInPlacePreferTimeSeriesScanPlaceTypes: flags.ContainedInPlacePreferTimeSeriesScanPlaceTypes,
			ContainedInPlaceEntityScanMinVariables:         flags.ContainedInPlaceEntityScanMinVariables,
			UseMaterializedLinkedEdge:                      flags.UseMaterializedLinkedEdge,
		}
		if err := queryConfig.Validate(); err != nil {
			slog.Error("Invalid Spanner query config", "error", err)
			os.Exit(1)
		}

		var err error
		spannerClient, err = spanner.NewSpannerClient(ctx, *spannerGraphInfo, &spanner.SpannerClientOptions{
			DatabaseOverride:             flags.SpannerGraphDatabase,
			UseNewIngestionHistorySchema: flags.UseNewIngestionHistorySchema,
			QueryConfig:                  queryConfig,
		})
		if err != nil {
			slog.Error("Failed to create Spanner client", "error", err)
			os.Exit(1)
		}
		spannerClient.Start()
		defer spannerClient.Close()
	}
	slog.Info("After Spanner client creation")

	// Bigtable cache
	var tables []*bigtable.Table
	if *useBaseBigtable {
		baseTables, err := bigtable.CreateBigtables(
			ctx, *baseBigtableInfo, false /*isCustom=*/)
		if err != nil {
			slog.Error("Failed to create base Bigtables", "error", err)
			os.Exit(1)
		}
		tables = append(tables, baseTables...)
	}
	slog.Info("After base bigtable setup")
	if *useCustomBigtable {
		customTables, err := bigtable.CreateBigtables(
			ctx, *customBigtableInfo, true /*isCustom=*/)
		if err != nil {
			slog.Error("Failed to create custom Bigtables", "error", err)
			os.Exit(1)
		}
		// Custom tables ranked highere than base tables.
		tables = append(customTables, tables...)
	}

	// BigQuery
	var bqClient *bigquery.Client
	if *useBigquery {
		if *bqBillingProject == "" {
			*bqBillingProject = *hostProject
		}
		bqClient, err = bigquery.NewClient(ctx, *bqBillingProject)
		if err != nil {
			slog.Error("Failed to create Bigquery client", "error", err)
			os.Exit(1)
		}
	}
	slog.Info("After BQ setup")

	// Branch Bigtable cache
	var branchTableName string
	if *useBranchBigtable {
		branchTableName, err = bigtable.ReadBranchTableName(ctx)
		if err != nil {
			slog.Error("Failed to read branch cache folder", "error", err)
			os.Exit(1)
		}
		btClient, err := cbt.NewClient(
			ctx,
			bigtable.BranchBigtableProject,
			bigtable.BranchBigtableInstance,
		)
		if err != nil {
			slog.Error("Failed to create branch bigtable client", "error", err)
			os.Exit(1)

		}
		branchTable := bigtable.NewBtTable(
			btClient,
			branchTableName,
		)
		tables = append(tables, bigtable.NewTable(branchTableName, branchTable, false /*isCustom=*/))
	}
	slog.Info("After branch setup")

	// Metadata.
	// Don't set the BigQuery dataset if BigQuery is not enabled.
	bqDataset := *bigQueryDataset
	if !*useBigquery {
		bqDataset = ""
	}
	metadata, err := server.NewMetadata(
		ctx,
		*hostProject,
		bqDataset,
		*schemaPath,
		*remoteMixerDomain,
		*foldRemoteRootSvg,
	)
	if err != nil {
		slog.Error("Failed to create metadata", "error", err)
		os.Exit(1)
	}
	slog.Info("After metadata creation")

	// Remote Mixer.
	// Create remote data source here but don't add it to sources yet since we want it to be the last source added.
	// TODO: clean up how we create and add data sources.
	var remoteDataSource datasource.DataSource
	if shouldUseSpannerGraph && *remoteMixerDomain != "" {
		remoteClient, err := remote.NewRemoteClient(metadata)
		if err != nil {
			slog.Error("Failed to create remote client", "error", err)
			os.Exit(1)
		}
		remoteDataSource = remote.NewRemoteDataSource(remoteClient)
	}
	slog.Info("After remote setup")

	// SQL client
	var sqlClient sqldb.SQLClient
	if *useSQLite {
		client, err := sqldb.NewSQLiteClient(*sqlitePath)
		if err != nil {
			slog.Error("Cannot open sqlite database", "path", *sqlitePath, "error", err)
			os.Exit(1)
		}
		sqlClient.UseConnections(client)
		//nolint:errcheck // TODO: Fix pre-existing issue and remove comment.
		defer sqlClient.Close()
	}

	if *useCloudSQL {
		if sqldb.IsConnected(&sqlClient) {
			slog.Warn("SQL client has already been created, will not use CloudSQL")
		} else {
			client, err := sqldb.NewCloudSQLClient(*cloudSQLInstance)
			if err != nil {
				slog.Error("Cannot open cloud sql database", "instance", *cloudSQLInstance, "error", err)
				os.Exit(1)
			}
			sqlClient.UseConnections(client)
			//nolint:errcheck // TODO: Fix pre-existing issue and remove comment.
			defer sqlClient.Close()
		}
	}

	// Check SQL tables and schema.
	if *useSQLite || *useCloudSQL {
		err = sqlClient.ValidateDatabase()
		if err != nil {
			slog.Error("SQL database validation failed", "error", err)
			os.Exit(1)
		}
	}

	// SQL Data Source
	if shouldUseSpannerGraph && sqldb.IsConnected(&sqlClient) {
		var ds datasource.DataSource = sqldb.NewSQLDataSource(&sqlClient, remoteDataSource)
		sources = append(sources, ds)
	}

	// Store
	// An empty store is allowed *only* when there's a stable Spanner configuration.
	// In particular, feature-flag-enabled Spanner configurations should still require Bigtable as a fallback.
	if len(tables) == 0 && *remoteMixerDomain == "" && !sqldb.IsConnected(&sqlClient) && !*useSpannerGraph {
		slog.Error("No bigtables, remote mixer domain, SQL database, or Spanner client provided")
		os.Exit(1)
	}
	store, err := store.NewStore(
		bqClient, sqlClient, tables, branchTableName, metadata)
	if err != nil {
		slog.Error("Failed to create a new store", "error", err)
		os.Exit(1)
	}

	// Build the cache that includes stat var group info, stat var search index
	// and custom provenance.
	cacheOptions := cache.CacheOptions{
		FetchSVG:       *cacheSVG,
		SearchSVG:      *cacheSVG,
		CacheSQL:       sqldb.IsConnected(&store.SQLClient),
		CacheSVFormula: flags.UseStatisticalCalculation,
	}
	c, err := cache.NewCache(ctx, store, cacheOptions, metadata)
	if err != nil {
		slog.Error("Failed to create cache", "error", err)
		os.Exit(1)
	}
	slog.Info("After cache creation")

	// Setup Redis client for L2 caching if configured.
	var redisCacheClient redis.CacheClient
	if *useRedis && *redisInfo != "" {
		slog.Info("Setting up Redis cache client")
		client, err := redis.NewCacheClient(*redisInfo, &redis.CacheClientOptions{
			Password: os.Getenv("REDIS_PASSWORD"),
			CaCert:   os.Getenv("REDIS_CA_CERT"),
		})
		if err != nil {
			slog.Error("Failed to create Redis client", "error", err)
			os.Exit(1)
		}
		//nolint:errcheck // TODO: Fix pre-existing issue and remove comment.
		defer client.Close()

		redisCacheClient = client
	}

	// Topic Cache Manager: Manages the lifecycle of the topic hierarchy cache.
	// It handles loading topic data from the database (Bigtable/Spanner)
	// and maintaining the in-memory cache representation.
	slog.Info("Initializing topic cache manager")
	topicCacheManager := topic.NewTopicCacheManager(redisCacheClient)

	// Topic Expander: Implements the resolve.TopicExpander interface wrapping the TopicCacheManager.
	topicExpander := server.NewTopicExpander(topicCacheManager)

	// Maps client
	var mapsClient maps.MapsClient
	if *useMapsApi {
		mapsClient, err = maps.NewMapsClient(ctx, metadata.HostProject)
		if err != nil {
			slog.Error("Failed to create Maps client", "error", err)
			os.Exit(1)
		}
	}

	// Embedder: Generates vector embeddings for Spanner vector search.
	var embedderClient embedder.Embedder
	if spannerClient != nil {
		embedderClient, err = embedder.NewEmbedder(ctx, *hostProject, *genAIClientLocation)
		if err != nil {
			slog.Error("Failed to initialize GenAI Embedder", "error", err)
		} else {
			slog.Info("Successfully initialized GenAI Embedder", "project", *hostProject, "location", *genAIClientLocation)
		}
	}

	// Initialize SpannerDataSource now that dependencies are ready.
	var spannerDS *spanner.SpannerDataSource
	if spannerClient != nil {
		spannerDS = spanner.NewSpannerDataSource(spannerClient, &spanner.SpannerDataSourceOptions{
			RecogPlaceStore:  store.RecogPlaceStore,
			MapsClient:       mapsClient,
			TopicExpander:    topicExpander,
			Embedder:         embedderClient,
			SearchConfigPath: *spannerSearchConfigPath,
		})
		if *spannerSearchConfigPath != "" && spannerDS.SearchConfig() == nil {
			slog.Error("Failed to load specified Spanner search config, exiting", "path", *spannerSearchConfigPath)
			os.Exit(1)
		}
		// TODO: Order sources by priority once other implementations are added.
		sources = append(sources, spannerDS)
	}

	// Add remote data source if it was created.
	if remoteDataSource != nil {
		sources = append(sources, remoteDataSource)
	}

	// DataSources
	dataSources := datasources.NewDataSources(sources, remoteDataSource)
	slog.Info("DataSources initialized", "sources", dataSources.GetSources())

	// Processors
	processors := []*dispatcher.Processor{}
	if shouldUseSpannerGraph {
		slog.Info("New backend enabled, setting up processors")
		// Mixer in-memory cache.
		dataSourceCache, err := cache.NewDataSourceCache(ctx, dataSources, cacheOptions)
		if err != nil {
			slog.Error("Failed to create data source cache", "error", err)
			os.Exit(1)
		}
		slog.Info("In-memory data source cache initialized successfully")

		// Cache Processor
		if redisCacheClient != nil {
			slog.Info("Setting up Redis cache processor")
			var redisProcessor dispatcher.Processor = redis.NewCacheProcessor(redisCacheClient)
			processors = append(processors, &redisProcessor)
		}

		if remoteDataSource != nil {
			// Relation Expression Processor
			slog.Info("remoteDataSource is configured, setting up relation expression processor")
			var relationExpressionProcessor dispatcher.Processor = dispatcher.NewRelationExpressionProcessor(
				remoteDataSource,
				flags.SDMXRemotePlaceExpansionLimit,
			)
			processors = append(processors, &relationExpressionProcessor)

			// Unresolved Node Processor
			slog.Info("remoteDataSource is configured, setting up unresolved node processor")
			var unresolvedNodeProcessor dispatcher.Processor = dispatcher.NewUnresolvedNodeProcessor(
				remoteDataSource,
			)
			processors = append(processors, &unresolvedNodeProcessor)
		}

		// Calculation Processor
		if flags.UseStatisticalCalculation {
			slog.Info("Setting up calculation processor")
			var calculationProcessor dispatcher.Processor = observation.NewCalculationProcessor(dataSources, dataSourceCache.SVFormula(ctx))
			processors = append(processors, &calculationProcessor)

		}
	}

	// Dispatcher
	dispatcher := dispatcher.NewDispatcher(processors, dataSources)
	slog.Info("Dispatcher initialized", "processorsCount", len(processors))

	embeddingsServiceClient := resolve.NewEmbeddingsServiceClient(
		*embeddingsServerURL,
		&resolve.EmbeddingsServiceClientOptions{
			DefaultIndexes: *resolveEmbeddingsIndexes,
		},
	)

	// Create server object
	mixerServer := server.NewMixerServer(
		store,
		metadata,
		dispatcher,
		flags,
		&server.MixerServerOptions{
			CacheData:                         c,
			SpannerStalenessTimestampProvider: spannerClient,
			MapsClient:                        mapsClient,
			WriteUsageLogs:                    *writeUsageLogs,
			EmbeddingsServiceClient:           embeddingsServiceClient,
			UseSpannerGraph:                   *useSpannerGraph,
			TopicExpander:                     topicExpander,
		},
	)
	pbs.RegisterMixerServer(srv, mixerServer)

	agentSvc := agent.NewService(
		mixerServer,
		agent.NewCache(mixerServer),
		&agent.ServiceOptions{
			DefaultExpandTopics: agentDefaultExpandTopics,
		},
	)

	// If Topic Cache is enabled, construct and initialize the NodeFetcher.
	if topicCacheManager != nil {
		var nodeFetcher nodefetcher.NodeAllFetcher
		if shouldUseSpannerGraph && spannerDS != nil {
			slog.Info("Setting up Spanner NodeFetcher for topic cache")
			nodeFetcher = datasource.NewNodeFetcher(spannerDS)
		} else {
			slog.Info("Setting up Store V2NodeCore NodeFetcher for topic cache")
			nodeFetcher = nodefetcher.NewFuncNodeFetcher(mixerServer.V2NodeCore)
		}
		topicCacheManager.InitFetcher(nodeFetcher)
	}

	// Register component lifecycles
	registerTopicCacheLifecycle(mixerServer, topicCacheManager)
	registerAgentServiceLifecycle(mixerServer, agentSvc)

	// Run all startup initialization hooks
	if err := mixerServer.RunInitHooks(ctx); err != nil {
		slog.Error("Failed to initialize server components during startup", "error", err)
		os.Exit(1)
	}

	// Start the periodic scheduler
	mixerServer.StartPeriodicRefresher(ctx, periodicRefreshInterval)
	defer mixerServer.ClosePeriodicRefresher()

	// Subscribe to branch cache update
	if *useBranchBigtable {
		err := mixerServer.SubscribeBranchCacheUpdate(ctx)
		if err != nil {
			slog.Error("Failed to subscribe to branch cache update", "error", err)
			os.Exit(1)
		}
	}

	// Register for healthcheck
	healthService := healthcheck.NewHealthChecker()
	grpc_health_v1.RegisterHealthServer(srv, healthService)

	// Gather and write memory profile and quit right before listening for
	// requests
	if *startupMemoryProfile != "" {
		// Code from https://pkg.go.dev/runtime/pprof README
		f, err := os.Create(*startupMemoryProfile)
		if err != nil {
			slog.Error("could not create memory profile", "error", err)
			os.Exit(1)
		}
		//nolint:errcheck // TODO: Fix pre-existing issue and remove comment.
		defer f.Close()
		// explicitly trigger garbage collection to accurately understand memory
		// still in use
		runtime.GC()
		if err := pprof.WriteHeapProfile(f); err != nil {
			slog.Error("could not write memory profile", "error", err)
			os.Exit(1)
		}
		return
	}

	// Launch a goroutine that will serve memory requests using net/http/pprof
	if *httpProfilePort != 0 {
		go func() {
			// Code from https://pkg.go.dev/net/http/pprof README
			httpProfileFrom := fmt.Sprintf("localhost:%d", *httpProfilePort)
			slog.Info("Serving profile over HTTP", "address", httpProfileFrom)
			slog.Error("Error serving HTTP profile", "error", http.ListenAndServe(httpProfileFrom, nil))
		}()
	}
	startMCPServer(ctx, agentSvc, flags)

	slog.Info("About to listen")
	// Listen on network
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		slog.Error("Failed to listen on network", "error", err)
		os.Exit(1)
	}
	slog.Info("Mixer ready to serve!!")
	if err := srv.Serve(lis); err != nil {
		slog.Error("Failed to serve", "error", err)
		os.Exit(1)
	}
}

// startMCPServer initializes and launches the Streamable HTTP MCP server on httpPort in a background goroutine.
func startMCPServer(ctx context.Context, agentBackend mcp.AgentBackend, flags *featureflags.Flags) {
	opts := mcpServerOptions(*mcpInstructionsDir, *mcpSearchScope, *mcpDefaultVersion, *enableMcpPreview, flags.EnableMcpV2)
	mcpServer, err := mcp.NewDcMcpServer(ctx, agentBackend, opts)
	if err != nil {
		slog.Error("Failed to initialize MCP HTTP server", "error", err)
		os.Exit(1)
	}

	go func() {
		slog.Info("Starting MCP HTTP server", "port", *httpPort, "defaultVersion", opts.DefaultVersion, "enablePreview", opts.EnablePreview, "enableV2", flags.EnableMcpV2)
		mux := http.NewServeMux()
		handler := http.StripPrefix("/mcp", mcpServer)
		mux.Handle("/mcp", handler)
		mux.Handle("/mcp/", handler)

		httpSrv := &http.Server{
			Addr:              fmt.Sprintf(":%d", *httpPort),
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      300 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
		if err := httpSrv.ListenAndServe(); err != nil {
			slog.Error("Failed to start MCP HTTP server", "error", err)
		}
	}()
}

// mcpServerOptions builds MCP server options, keeping v2 in preview and /mcp on v1 unless enableV2 is set.
func mcpServerOptions(instructionsDir, searchScope, defaultVersion string, enablePreview, enableV2 bool) *mcp.ServerOptions {
	versions := mcp.AllVersions()
	if !enableV2 {
		defaultVersion = "v1"
		for i := range versions {
			if versions[i].ID == "v2" {
				versions[i].Stage = mcp.StagePreview
			}
		}
	}
	return &mcp.ServerOptions{
		InstructionsDir: instructionsDir,
		SearchScope:     searchScope,
		DefaultVersion:  defaultVersion,
		EnablePreview:   enablePreview,
		Versions:        versions,
	}
}

func registerTopicCacheLifecycle(s *server.Server, tcm *topic.TopicCacheManager) {
	if tcm != nil {
		s.RegisterLifecycle("topic-cache",
			func(ctx context.Context) error {
				_, err := tcm.LoadHierarchy(ctx)
				if err != nil && spanner.IsTableNotFoundError(err) {
					slog.Warn("Failed to load topic cache hierarchy on startup because Spanner database is uninitialized (will retry in background)", "error", err)
					return nil
				}
				return err
			},
			func(ctx context.Context) error {
				_, err := tcm.LoadHierarchy(ctx)
				if err != nil && spanner.IsTableNotFoundError(err) {
					slog.Warn("Failed to reload topic cache hierarchy because Spanner database is uninitialized", "error", err)
					return nil
				}
				return err
			},
		)
	}
}

// registerAgentServiceLifecycle registers startup and periodic cache reset hooks for agentSvc.
func registerAgentServiceLifecycle(s *server.Server, agentSvc *agent.Service) {
	if agentSvc != nil {
		s.RegisterLifecycle("agent-service-cache",
			func(ctx context.Context) error {
				agentSvc.Reset()
				return nil
			},
			func(ctx context.Context) error {
				agentSvc.Reset()
				return nil
			},
		)
	}
}
