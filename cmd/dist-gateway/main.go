// dist-gateway runs the distributed search gateway. It discovers cluster
// topology by polling a cluster node's HTTP API, fans out search queries
// to shard nodes via gRPC, and merges results using Reciprocal Rank Fusion.
//
// Usage:
//
//	dist-gateway --cluster-http http://localhost:9100 --http-port 8000
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/efathom/yase/internal/app"
	"github.com/efathom/yase/internal/gateway"
	"github.com/efathom/yase/internal/query"
	"github.com/efathom/yase/internal/shard"
	"github.com/efathom/yase/pkg/auth"
	"github.com/efathom/yase/pkg/config"
	"github.com/efathom/yase/pkg/embedder"
	"github.com/efathom/yase/pkg/logging"
	"github.com/efathom/yase/pkg/metrics"
	"github.com/efathom/yase/pkg/vector"
)

func main() {
	configPath := flag.String("config", "", "Path to config file")
	clusterHTTP := flag.String("cluster-http", "", "Cluster node HTTP address for topology discovery")
	httpPort := flag.Int("http-port", 0, "HTTP port (overrides config)")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		slog.Error("Failed to load config", "error", err)
		os.Exit(1)
	}
	if err := cfg.Validate(); err != nil {
		slog.Error("Invalid config", "error", err)
		os.Exit(1)
	}

	logging.Setup(logging.Config{Format: cfg.Logging.Format, Level: cfg.Logging.Level, Output: cfg.Logging.Output})
	defer logging.Close()

	if *httpPort != 0 {
		cfg.Server.HTTPPort = *httpPort
	}
	if *clusterHTTP == "" {
		*clusterHTTP = "http://localhost:9100"
	}

	go func() {
		if err := metrics.ServeMetrics(cfg.Metrics.Addr); err != nil {
			slog.Error("Metrics error", "error", err)
		}
	}()

	// Embedder
	emb, err := embedder.NewFromConfig(cfg.Embedder)
	if err != nil {
		slog.Error("failed to initialize embedder", "error", err)
		os.Exit(1)
	}

	// Remote shard searcher — routes queries to cluster nodes via gRPC
	dialOpts, err := auth.ClientDialOptions(cfg.Auth, cfg.TLS)
	if err != nil {
		slog.Error("failed to configure TLS", "error", err)
		os.Exit(1)
	}
	searcher := shard.NewRemoteShardSearcher(dialOpts...)
	defer searcher.Close()

	// Topology sync — polls cluster node for shard→node mapping
	topoSync := shard.NewTopologySync(*clusterHTTP, searcher, 2*time.Second).SetToken(cfg.Cluster.JoinToken)
	if cfg.TLS.Enabled {
		clientTLS, err := auth.LoadClientTLSConfig(auth.TLSConfig{
			Enabled:  true,
			CertPath: cfg.TLS.CertPath,
			KeyPath:  cfg.TLS.KeyPath,
			CAPath:   cfg.TLS.CAPath,
		})
		if err != nil {
			slog.Error("failed to configure cluster HTTP TLS", "error", err)
			os.Exit(1)
		}
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.TLSClientConfig = clientTLS
		topoSync.SetHTTPClient(&http.Client{Timeout: 5 * time.Second, Transport: tr})
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go topoSync.Start(ctx)

	// Wait (bounded) for the first topology sync before serving.
	for deadline := time.Now().Add(10 * time.Second); topoSync.Version() == 0 && time.Now().Before(deadline); {
		time.Sleep(100 * time.Millisecond)
	}
	slog.Info("Initial topology version", "version", topoSync.Version())

	// Coordinator
	coordinator := &query.Coordinator{
		Resolver: topoSync,
		Searcher: searcher,
		Timeout:  2 * time.Second,
	}

	opts := gateway.ChainOptions{
		BodyLimit:   1 << 20,
		LoadShedder: auth.NewLoadShedder(200),
		RateScope:   "search",
	}
	if cfg.Auth.Enabled {
		authn, err := auth.NewFromConfig(cfg.Auth)
		if err != nil {
			slog.Error("Failed to build authenticator", "error", err)
			os.Exit(1)
		}
		opts.Authenticator = authn
	}
	if rl := app.RateLimiter(cfg); rl != nil {
		defer rl.Close()
		opts.RateLimiter = rl
	}

	// HTTP server
	mux := http.NewServeMux()
	requireSearch := func(h http.HandlerFunc) http.Handler {
		if opts.Authenticator != nil {
			return auth.RequireScope("search")(h)
		}
		return h
	}
	mux.Handle("POST /search", requireSearch(func(w http.ResponseWriter, r *http.Request) {
		handleSearch(w, r, coordinator, emb)
	}))
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 200, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		if topoSync.Version() == 0 {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "reason": "no topology"})
			return
		}
		writeJSON(w, 200, map[string]string{"status": "ready"})
	})
	mux.Handle("GET /topology", requireSearch(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 200, map[string]any{
			"cluster_http": *clusterHTTP,
			"version":      topoSync.Version(),
		})
	}))

	addr := fmt.Sprintf(":%d", cfg.Server.HTTPPort)
	server := app.NewHTTPServer(addr, gateway.Chain(mux, opts))

	go func() {
		slog.Info("Distributed gateway", "addr", addr, "cluster", *clusterHTTP, "tls", cfg.TLS.Enabled)
		if err := app.ListenAndServe(server, cfg.TLS); err != nil {
			slog.Error("HTTP", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	slog.Info("Shutting down")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownGrace)
	defer shutCancel()
	_ = server.Shutdown(shutCtx)
	cancel()
	slog.Info("Distributed gateway shut down")
}

type searchRequest struct {
	Alias       string            `json:"alias"`
	Query       string            `json:"query,omitempty"`
	QueryVector []float32         `json:"query_vector,omitempty"`
	Filters     map[string]string `json:"filters,omitempty"`
	TopK        int               `json:"top_k"`
}

func handleSearch(w http.ResponseWriter, r *http.Request, coord *query.Coordinator, emb embedder.Embedder) {
	start := time.Now()

	var req searchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid JSON"})
		return
	}
	if len(req.Query) > 4096 {
		writeJSON(w, 400, map[string]string{"error": "query too long (max 4096 bytes)"})
		return
	}
	if req.Query == "" && len(req.QueryVector) == 0 {
		writeJSON(w, 400, map[string]string{"error": "query or query_vector is required"})
		return
	}
	if len(req.QueryVector) > 0 {
		if err := vector.ValidateFinite(req.QueryVector); err != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid query_vector: " + err.Error()})
			return
		}
	}
	if req.Alias == "" {
		req.Alias = "default"
	}
	if req.TopK <= 0 {
		req.TopK = 10
	}
	if req.TopK > 1000 {
		req.TopK = 1000
	}
	// Tenant scoping is injected server-side and cannot be overridden.
	req.Filters = auth.InjectTenantFilter(auth.FromContext(r.Context()), req.Filters)

	queryVec := req.QueryVector
	if len(queryVec) == 0 {
		if embedder.IsExternal(emb) {
			writeJSON(w, 400, map[string]string{"error": embedder.ErrExternalEmbedder.Error()})
			return
		}
		var err error
		queryVec, err = emb.Embed(r.Context(), req.Query)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": "embedding failed"})
			return
		}
	}

	resp, err := coord.Search(r.Context(), &query.SearchRequest{
		Alias: req.Alias, Query: req.Query, QueryVector: queryVec,
		Filters: req.Filters, TopK: req.TopK,
	})
	if err != nil {
		slog.Error("distributed search failed", "error", err)
		writeJSON(w, 503, map[string]string{"error": "search unavailable"})
		return
	}
	for _, e := range resp.Errors {
		slog.Warn("distributed search: shard failed", "error", e)
	}

	elapsed := time.Since(start)
	metrics.SearchLatency.WithLabelValues("distributed").Observe(elapsed.Seconds())

	results := make([]map[string]any, len(resp.Results))
	for i, r := range resp.Results {
		results[i] = map[string]any{
			"id": r.ID, "shard_id": r.ShardID, "fused_score": r.FusedScore,
			"bm25_score": r.BM25Score, "semantic_score": r.SemanticScore,
		}
	}

	writeJSON(w, 200, map[string]any{
		"status": "success", "count": len(resp.Results),
		"duration_ms": elapsed.Milliseconds(), "shards": resp.ShardCount,
		"partial": resp.Partial, "failed_shards": len(resp.Errors),
		"results": results,
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
