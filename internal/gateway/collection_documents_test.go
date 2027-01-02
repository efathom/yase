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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newLocalDeployment mirrors cmd/local: gateway and collections in one process.
func newLocalDeployment(t *testing.T) *http.ServeMux {
	t.Helper()
	dir := t.TempDir()
	store, err := collection.NewFileStore(dir)
	require.NoError(t, err)
	cfg := &config.Config{Embedder: config.EmbedderConfig{Provider: "mock", Dimension: 16}}
	mgr := collection.NewManager(store, dir, cfg, nil)
	require.NoError(t, mgr.RestoreAll(context.Background()))
	t.Cleanup(func() { mgr.Close() })
	eng, err := mgr.GetEngine(collection.DefaultCollectionID)
	require.NoError(t, err)
	emb, err := mgr.GetEmbedder(collection.DefaultCollectionID)
	require.NoError(t, err)

	h := NewHandler(&LocalSearcher{Engine: eng}, emb).
		WithCollectionSearcher(collection.NewSearcher(mgr)).
		WithIngester(&LocalDocumentIngester{Manager: mgr})
	h.SetCache(cache.NewSearchCache(collection.DefaultCollectionID, 100, time.Hour).SetGeneration(eng.Generation))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	NewCollectionHandler(mgr).RegisterRoutes(mux)
	return mux
}

// newRemoteDeployment mirrors cmd/gateway + cmd/indexer.
func newRemoteDeployment(t *testing.T) *http.ServeMux {
	t.Helper()
	d := newSplitDeployment(t)
	d.handler.WithIngester(&RemoteDocumentIngester{Client: d.remote.Client})
	return d.mux
}

var deployments = []struct {
	name string
	make func(*testing.T) *http.ServeMux
}{
	{"local", newLocalDeployment},
	{"remote", newRemoteDeployment},
}

// call sends a request as tenant ("" = unauthenticated, auth disabled).
func call(t *testing.T, mux *http.ServeMux, tenant, method, path string, body any) (int, map[string]any) {
	t.Helper()
	b, err := json.Marshal(body)
	require.NoError(t, err)
	req := httptest.NewRequest(method, path, bytes.NewReader(b))
	if tenant != "" {
		req = req.WithContext(auth.WithContext(req.Context(), &auth.AuthContext{
			TenantID: tenant, UserID: "u", Scopes: []string{"search", "ingest", "delete", "admin"},
		}))
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func seed(t *testing.T, mux *http.ServeMux, tenant, colID string) {
	t.Helper()
	if colID != collection.DefaultCollectionID {
		code, out := call(t, mux, tenant, "POST", "/v1/collections", map[string]any{"id": colID, "name": colID})
		require.Equal(t, http.StatusCreated, code, out)
	}
	code, out := call(t, mux, tenant, "POST", "/v1/collections/"+colID+"/documents", map[string]any{
		"documents": []map[string]any{
			{"id": 1, "text": "red running shoes", "metadata": map[string]string{"sku": "a", "kind": "shoe"}},
			{"id": 2, "text": "blue running shoes", "metadata": map[string]string{"sku": "b", "kind": "shoe"}},
			{"id": 3, "text": "running hat", "metadata": map[string]string{"sku": "c", "kind": "hat"}},
		},
	})
	require.Equal(t, http.StatusOK, code, out)
}

// resultsByID searches colID and returns the hits keyed by document ID.
func resultsByID(t *testing.T, mux *http.ServeMux, tenant, path string, extra map[string]any) map[int]map[string]any {
	t.Helper()
	body := map[string]any{"query": "running", "top_k": 10}
	for k, v := range extra {
		body[k] = v
	}
	code, out := call(t, mux, tenant, "POST", path, body)
	require.Equal(t, http.StatusOK, code, out)
	got := map[int]map[string]any{}
	results, _ := out["results"].([]any)
	for _, r := range results {
		m := r.(map[string]any)
		got[int(m["id"].(float64))] = m
	}
	return got
}

func TestSearchIncludeDocuments(t *testing.T) {
	paths := []struct{ name, colID, path string }{
		{"default", collection.DefaultCollectionID, "/search"},
		{"single collection", "products", "/v1/collections/products/search"},
		{"cross collection", "products", "/v1/collections/search"},
	}
	for _, d := range deployments {
		for _, p := range paths {
			t.Run(d.name+"/"+p.name, func(t *testing.T) {
				mux := d.make(t)
				seed(t, mux, "", p.colID)

				plain := resultsByID(t, mux, "", p.path, nil)
				require.Len(t, plain, 3)
				assert.NotContains(t, plain[1], "text", "documents are opt-in")
				assert.NotContains(t, plain[1], "metadata", "documents are opt-in")

				full := resultsByID(t, mux, "", p.path, map[string]any{"include_documents": true})
				require.Len(t, full, 3)
				assert.Equal(t, "red running shoes", full[1]["text"])
				require.Contains(t, full[1], "metadata")
				assert.Equal(t, "a", full[1]["metadata"].(map[string]any)["sku"])
				assert.Equal(t, "running hat", full[3]["text"])
			})
		}
	}
}

// Two collections can hold the same document ID; each hit must get its own text.
func TestCrossCollectionDocumentsAreNotMixedUp(t *testing.T) {
	for _, d := range deployments {
		t.Run(d.name, func(t *testing.T) {
			mux := d.make(t)
			for _, col := range []string{"one", "two"} {
				code, _ := call(t, mux, "", "POST", "/v1/collections", map[string]any{"id": col, "name": col})
				require.Equal(t, http.StatusCreated, code)
				code, _ = call(t, mux, "", "POST", "/v1/collections/"+col+"/documents",
					map[string]any{"id": 7, "text": "running in " + col})
				require.Equal(t, http.StatusOK, code)
			}
			_, out := call(t, mux, "", "POST", "/v1/collections/search", map[string]any{
				"query": "running", "collections": []string{"one", "two"}, "include_documents": true})
			results := out["results"].([]any)
			require.Len(t, results, 2)
			for _, r := range results {
				m := r.(map[string]any)
				assert.Equal(t, "running in "+m["collection_id"].(string), m["text"])
			}
		})
	}
}

func TestCollectionDeleteDocuments(t *testing.T) {
	cases := []struct {
		name, colID, suffix string
		body                map[string]any
		wantCode, deleted   int
		left                []int
	}{
		{"by id", "products", "", map[string]any{"doc_ids": []int{1, 99}}, 200, 1, []int{2, 3}},
		{"by filter", "products", "/query", map[string]any{"filters": map[string]string{"kind": "shoe"}}, 200, 2, []int{3}},
		{"default collection by id", "_default", "", map[string]any{"doc_ids": []int{1}}, 200, 1, []int{2, 3}},
		{"no ids", "products", "", map[string]any{"doc_ids": []int{}}, 400, 0, []int{1, 2, 3}},
		{"no filters", "products", "/query", map[string]any{"filters": map[string]string{}}, 400, 0, []int{1, 2, 3}},
		{"too many ids", "products", "", map[string]any{"doc_ids": make([]int, maxDeleteDocIDs+1)}, 400, 0, []int{1, 2, 3}},
	}
	for _, d := range deployments {
		for _, tc := range cases {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				mux := d.make(t)
				seed(t, mux, "", tc.colID)

				code, out := call(t, mux, "", "DELETE", "/v1/collections/"+tc.colID+"/documents"+tc.suffix, tc.body)
				require.Equal(t, tc.wantCode, code, out)
				if tc.wantCode == http.StatusOK {
					assert.EqualValues(t, tc.deleted, out["deleted_count"])
				}
				left := resultsByID(t, mux, "", "/v1/collections/"+tc.colID+"/search", nil)
				assert.Len(t, left, len(tc.left))
				for _, id := range tc.left {
					assert.Contains(t, left, id)
				}
			})
		}
	}
}

func TestCollectionDeleteUnknownCollection(t *testing.T) {
	for _, d := range deployments {
		t.Run(d.name, func(t *testing.T) {
			mux := d.make(t)
			code, _ := call(t, mux, "", "DELETE", "/v1/collections/nope/documents", map[string]any{"doc_ids": []int{1}})
			assert.Equal(t, http.StatusNotFound, code)
			code, _ = call(t, mux, "", "DELETE", "/v1/collections/nope/documents/query",
				map[string]any{"filters": map[string]string{"a": "b"}})
			assert.Equal(t, http.StatusNotFound, code)
		})
	}
}

func TestCollectionDeleteIsTenantScoped(t *testing.T) {
	for _, d := range deployments {
		t.Run(d.name, func(t *testing.T) {
			mux := d.make(t)
			seed(t, mux, "tenant-a", "a-docs")
			seed(t, mux, "tenant-a", collection.DefaultCollectionID)

			// Another tenant's collection looks like it does not exist.
			code, _ := call(t, mux, "tenant-b", "DELETE", "/v1/collections/a-docs/documents", map[string]any{"doc_ids": []int{1}})
			assert.Equal(t, http.StatusNotFound, code)
			// In the shared _default collection, other tenants' documents never match,
			// even when the caller forges the tenant filter.
			for _, del := range []struct {
				suffix string
				body   map[string]any
			}{
				{"", map[string]any{"doc_ids": []int{1, 2, 3}}},
				{"/query", map[string]any{"filters": map[string]string{"_tenant": "tenant-a"}}},
			} {
				code, out := call(t, mux, "tenant-b", "DELETE", "/v1/collections/_default/documents"+del.suffix, del.body)
				require.Equal(t, http.StatusOK, code, out)
				assert.EqualValues(t, 0, out["deleted_count"])
			}
			assert.Len(t, resultsByID(t, mux, "tenant-a", "/v1/collections/a-docs/search", nil), 3)
			assert.Len(t, resultsByID(t, mux, "tenant-a", "/v1/collections/_default/search", nil), 3)
		})
	}
}

func TestCollectionDeleteRequiresDeleteScope(t *testing.T) {
	_, _, mux := newRecordingHandler(t) // auth enabled
	for _, suffix := range []string{"", "/query"} {
		req := httptest.NewRequest("DELETE", "/v1/collections/x/documents"+suffix, bytes.NewReader([]byte(`{}`)))
		req = req.WithContext(auth.WithContext(req.Context(), &auth.AuthContext{TenantID: "t", Scopes: []string{"search", "ingest"}}))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusForbidden, rec.Code)
	}
}

// Deleting from _default through the collection route must drop cached hits.
func TestCollectionDeleteInvalidatesDefaultCache(t *testing.T) {
	mux := newLocalDeployment(t)
	seed(t, mux, "", collection.DefaultCollectionID)
	require.Len(t, resultsByID(t, mux, "", "/search", nil), 3)

	code, _ := call(t, mux, "", "DELETE", "/v1/collections/_default/documents", map[string]any{"doc_ids": []int{1}})
	require.Equal(t, http.StatusOK, code)
	assert.Len(t, resultsByID(t, mux, "", "/search", nil), 2)
}
