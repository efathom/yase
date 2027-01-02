package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientOperations(t *testing.T) {
	ctx := context.Background()

	var gotMethod, gotPath, gotAPIKey string
	var gotBody map[string]any

	c := New("http://yase.test/", "secret-key")
	c.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotMethod = r.Method
			gotPath = r.URL.Path
			gotAPIKey = r.Header.Get("X-API-Key")
			gotBody = nil
			if r.Body != nil {
				data, _ := io.ReadAll(r.Body)
				if len(data) > 0 {
					_ = json.Unmarshal(data, &gotBody)
				}
			}
			var respBody string
			switch {
			case r.URL.Path == "/health":
				respBody = `{"status":"ok"}`
			case strings.HasSuffix(r.URL.Path, "/documents") && r.Method == "POST":
				respBody = `{"status":"success","indexed":1,"doc_ids":[42]}`
			case strings.HasSuffix(r.URL.Path, "/documents") && r.Method == "DELETE":
				respBody = `{"status":"success","deleted_count":2}`
			case r.URL.Path == "/v1/rag":
				respBody = `{"status":"success","query":"q","citations":[{"doc_id":1,"chunk_text":"hi"}],"context":"[1] hi"}`
			default:
				respBody = `{"status":"success","count":1,"total":1,"results":[{"id":42,"collection_id":"products","fused_score":0.9}]}`
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(respBody)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	// Trailing slash trimmed properly.
	require.NoError(t, c.Health(ctx))
	assert.Equal(t, "/health", gotPath)

	// IndexCollectionDocumentsSync sets sync=true and X-API-Key.
	ing, err := c.IndexCollectionDocumentsSync(ctx, "products", Document{
		Text:   "shoes",
		Vector: []float32{1, 0, 0, 0},
	})
	require.NoError(t, err)
	assert.Equal(t, "POST", gotMethod)
	assert.Equal(t, "/v1/collections/products/documents", gotPath)
	assert.Equal(t, "secret-key", gotAPIKey)
	assert.Equal(t, true, gotBody["sync"])
	assert.Equal(t, []uint32{42}, ing.DocIDs)

	// CollectionSearch with query_vector.
	sr, err := c.CollectionSearch(ctx, "products", SearchRequest{
		QueryVector: []float32{1, 0, 0, 0},
		TopK:        5,
	})
	require.NoError(t, err)
	assert.Equal(t, "/v1/collections/products/search", gotPath)
	require.Len(t, sr.Results, 1)
	assert.Equal(t, uint32(42), sr.Results[0].ID)

	// CrossCollectionSearch with query_vectors map.
	cr, err := c.CrossCollectionSearch(ctx, CrossCollectionSearchRequest{
		Collections: []string{"products", "docs"},
		QueryVectors: map[string][]float32{
			"products": {1, 0, 0, 0},
			"docs":     {0, 1, 0, 0, 0, 0},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "/v1/collections/search", gotPath)
	assert.Len(t, cr.Results, 1)
	assert.Contains(t, gotBody, "query_vectors")

	// RAG & Delete.
	rag, err := c.RAG(ctx, RAGRequest{QueryVector: []float32{1, 0, 0, 0}, IncludeText: true})
	require.NoError(t, err)
	assert.Equal(t, "[1] hi", rag.Context)

	deleted, err := c.Delete(ctx, []uint32{1, 2})
	require.NoError(t, err)
	assert.Equal(t, 2, deleted)
}

func TestClientCollectionDocuments(t *testing.T) {
	var gotMethod, gotPath, gotBody string
	c := New("http://yase.test", "")
	c.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		data, _ := io.ReadAll(r.Body)
		gotMethod, gotPath, gotBody = r.Method, r.URL.Path, string(data)
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader(`{"status":"success","deleted_count":2}`))}, nil
	})}
	ctx := context.Background()

	tests := []struct {
		name               string
		do                 func() (int, error)
		method, path, body string
		want               int
	}{
		{"delete by id", func() (int, error) { return c.DeleteCollectionDocuments(ctx, "p", []uint32{1, 2}) },
			"DELETE", "/v1/collections/p/documents", `{"doc_ids":[1,2]}`, 2},
		{"delete by filter", func() (int, error) {
			return c.DeleteCollectionDocumentsByFilter(ctx, "p", map[string]string{"k": "v"})
		}, "DELETE", "/v1/collections/p/documents/query", `{"filters":{"k":"v"}}`, 2},
		{"search with documents", func() (int, error) {
			_, err := c.CollectionSearch(ctx, "p", SearchRequest{Query: "q", IncludeDocuments: true})
			return 0, err
		}, "POST", "/v1/collections/p/search", `{"query":"q","include_documents":true}`, 0},
		{"cross search with documents", func() (int, error) {
			_, err := c.CrossCollectionSearch(ctx, CrossCollectionSearchRequest{Query: "q", IncludeDocuments: true})
			return 0, err
		}, "POST", "/v1/collections/search", `{"query":"q","include_documents":true}`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := tt.do()
			require.NoError(t, err)
			assert.Equal(t, tt.want, n)
			assert.Equal(t, tt.method, gotMethod)
			assert.Equal(t, tt.path, gotPath)
			assert.JSONEq(t, tt.body, gotBody)
		})
	}
}
