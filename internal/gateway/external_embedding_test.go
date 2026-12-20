package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/efathom/yase/pkg/auth"
	"github.com/efathom/yase/pkg/cache"
	"github.com/efathom/yase/pkg/collection"
	"github.com/efathom/yase/pkg/config"
	"github.com/efathom/yase/pkg/embedder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExternalEmbeddingsHTTPFlow(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := collection.NewFileStore(dir)
	require.NoError(t, err)

	// Global embedder is "external" (no server-side embedding service required).
	cfg := &config.Config{
		Embedder: config.EmbedderConfig{Provider: "external", Dimension: 4},
	}
	mgr := collection.NewManager(store, dir, cfg, nil)
	require.NoError(t, mgr.RestoreAll(ctx))
	defer mgr.Close()

	defaultEng, err := mgr.GetEngine(collection.DefaultCollectionID)
	require.NoError(t, err)
	defaultEmb, err := mgr.GetEmbedder(collection.DefaultCollectionID)
	require.NoError(t, err)

	handler := NewHandler(&LocalSearcher{Engine: defaultEng}, defaultEmb).
		WithCollectionSearcher(collection.NewSearcher(mgr)).
		WithIngester(&LocalDocumentIngester{Manager: mgr}).
		SetCache(cache.NewSearchCache(collection.DefaultCollectionID, 100, time.Minute).SetGeneration(defaultEng.Generation))
	colHandler := NewCollectionHandler(mgr)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)
	colHandler.RegisterRoutes(mux)

	doJSON := func(method, path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			require.NoError(t, json.NewEncoder(&buf).Encode(body))
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		return w
	}

	// 1. Readiness probe succeeds immediately when embedder is "external".
	w := doJSON("GET", "/ready", nil)
	assert.Equal(t, http.StatusOK, w.Code)

	// 2. Create two heterogeneous collections: ext6 (6-dim external) and managed8 (8-dim mock).
	w = doJSON("POST", "/v1/collections", map[string]any{
		"id":   "ext6",
		"name": "External 6D",
		"config": map[string]any{
			"vec_dim":  6,
			"embedder": map[string]any{"provider": "external"},
		},
	})
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())

	w = doJSON("POST", "/v1/collections", map[string]any{
		"id":   "managed8",
		"name": "Managed 8D",
		"config": map[string]any{
			"vec_dim":  8,
			"embedder": map[string]any{"provider": "mock", "dimension": 8},
		},
	})
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())

	// 3. Ingest batch into _default (4d external) and single doc into ext6 (6d) and managed8 (auto-embedded).
	w = doJSON("POST", "/v1/documents", map[string]any{
		"documents": []map[string]any{
			{"text": "alpha doc", "vector": []float32{1, 0, 0, 0}, "metadata": map[string]string{"tag": "a"}},
			{"vector": []float32{0, 1, 0, 0}, "metadata": map[string]string{"tag": "b"}},
		},
	})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var ingResp IngestDocumentsResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ingResp))
	assert.Equal(t, 2, ingResp.Indexed)
	assert.Len(t, ingResp.DocIDs, 2)

	// Missing vector on external collection fails with 400.
	w = doJSON("POST", "/v1/collections/ext6/documents", map[string]any{
		"text": "missing vector",
	})
	assert.Equal(t, http.StatusBadRequest, w.Code)

	// Wrong vector dimension fails with 400.
	w = doJSON("POST", "/v1/collections/ext6/documents", map[string]any{
		"text":   "bad dim",
		"vector": []float32{1, 0},
	})
	assert.Equal(t, http.StatusBadRequest, w.Code)

	// Valid single-document ingest into ext6 (6d) and managed8 (auto-embedded from text).
	w = doJSON("POST", "/v1/collections/ext6/documents", map[string]any{
		"text":   "six dimensional item",
		"vector": []float32{0, 0, 1, 0, 0, 0},
	})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	w = doJSON("POST", "/v1/collections/managed8/documents", map[string]any{
		"text": "managed collection document",
	})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	// 4. Legacy /search: missing query_vector on external _default returns 400.
	w = doJSON("POST", "/search", map[string]any{"query": "alpha"})
	assert.Equal(t, http.StatusBadRequest, w.Code)

	// Pure vector search on /search with two distinct vectors (verifies cache doesn't collide).
	w = doJSON("POST", "/search", map[string]any{"query_vector": []float32{1, 0, 0, 0}, "top_k": 1})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var s1 SearchResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &s1))
	require.Len(t, s1.Results, 1)
	assert.Equal(t, ingResp.DocIDs[0], s1.Results[0].ID)

	w = doJSON("POST", "/search", map[string]any{"query_vector": []float32{0, 1, 0, 0}, "top_k": 1})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var s2 SearchResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &s2))
	require.Len(t, s2.Results, 1)
	assert.Equal(t, ingResp.DocIDs[1], s2.Results[0].ID)

	// 5. Single-collection search on ext6 (pure vector + missing vector -> 400).
	w = doJSON("POST", "/v1/collections/ext6/search", map[string]any{"query": "six"})
	assert.Equal(t, http.StatusBadRequest, w.Code)

	w = doJSON("POST", "/v1/collections/ext6/search", map[string]any{
		"query_vector": []float32{0, 0, 1, 0, 0, 0},
		"top_k":        5,
	})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var colSearch SearchResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &colSearch))
	require.Len(t, colSearch.Results, 1)
	assert.Equal(t, "ext6", colSearch.Results[0].CollectionID)

	// 6. Cross-collection search with per-collection query_vectors across _default (4d), ext6 (6d), managed8 (8d auto).
	w = doJSON("POST", "/v1/collections/search", map[string]any{
		"query":       "managed collection document",
		"collections": []string{"_default", "ext6", "managed8"},
		"query_vectors": map[string][]float32{
			"_default": {1, 0, 0, 0},
			"ext6":     {0, 0, 1, 0, 0, 0},
		},
		"top_k": 10,
	})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var crossResp SearchResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &crossResp))
	cols := map[string]bool{}
	for _, r := range crossResp.Results {
		cols[r.CollectionID] = true
	}
	assert.True(t, cols["_default"])
	assert.True(t, cols["ext6"])
	assert.True(t, cols["managed8"])

	// 7. RAG with query_vector on external _default succeeds.
	w = doJSON("POST", "/v1/rag", map[string]any{
		"query_vector": []float32{1, 0, 0, 0},
		"top_k":        1,
		"include_text": true,
	})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var ragResp RAGResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ragResp))
	require.Len(t, ragResp.Citations, 1)
	assert.Equal(t, "alpha doc", ragResp.Citations[0].ChunkText)
}

func TestIngestHTTPScopeAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := collection.NewFileStore(dir)
	require.NoError(t, err)

	mgr := collection.NewManager(store, dir, &config.Config{
		Embedder: config.EmbedderConfig{Provider: "external", Dimension: 4},
	}, nil)
	require.NoError(t, mgr.RestoreAll(ctx))
	defer mgr.Close()

	defaultEng, err := mgr.GetEngine(collection.DefaultCollectionID)
	require.NoError(t, err)

	handler := NewHandler(&LocalSearcher{Engine: defaultEng}, embedder.NewExternalEmbedder(4)).
		WithIngester(&LocalDocumentIngester{Manager: mgr}).
		SetAuthEnabled(true)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	authn := auth.NewAPIKeyAuthenticator([]auth.APIKeyEntry{
		{Key: "reader-key", TenantID: "t1", Roles: []string{"reader"}},
		{Key: "t1-ingest-key", TenantID: "t1", Roles: []string{"writer"}},
		{Key: "t2-ingest-key", TenantID: "t2", Roles: []string{"writer"}},
	})
	root := Chain(mux, ChainOptions{Authenticator: authn})

	send := func(apiKey string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		require.NoError(t, json.NewEncoder(&buf).Encode(body))
		req := httptest.NewRequest("POST", "/v1/documents", &buf)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-API-Key", apiKey)
		w := httptest.NewRecorder()
		root.ServeHTTP(w, req)
		return w
	}

	// Reader (search-only) cannot ingest -> 403.
	w := send("reader-key", map[string]any{"id": 7, "vector": []float32{1, 0, 0, 0}})
	assert.Equal(t, http.StatusForbidden, w.Code)

	// Ingestor for tenant t1 writes doc ID 7.
	w = send("t1-ingest-key", map[string]any{"id": 7, "text": "t1 secret", "vector": []float32{1, 0, 0, 0}})
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	// Ingestor for tenant t2 cannot overwrite tenant t1's doc ID 7 -> 403.
	w = send("t2-ingest-key", map[string]any{"id": 7, "text": "hijack", "vector": []float32{0, 1, 0, 0}})
	assert.Equal(t, http.StatusForbidden, w.Code)
}
