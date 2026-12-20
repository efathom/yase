package main

import (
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

func TestYaseCtlExternalEmbeddingCommands(t *testing.T) {
	origClient := httpClient
	origKey := apiKey
	defer func() {
		httpClient = origClient
		apiKey = origKey
	}()

	var lastMethod, lastPath, lastKey string
	var lastBody map[string]any

	httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			lastMethod = r.Method
			lastPath = r.URL.Path
			lastKey = r.Header.Get("X-API-Key")
			lastBody = nil
			if r.Body != nil {
				data, _ := io.ReadAll(r.Body)
				if len(data) > 0 {
					_ = json.Unmarshal(data, &lastBody)
				}
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"status":"ok"}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}
	apiKey = "test-key"

	// 1. collection create --provider external --vec-dim 4
	err := handleCollection("http://gw", []string{
		"create", "--id", "products", "--name", "Products",
		"--provider", "external", "--vec-dim", "4", "--model", "v1",
	})
	require.NoError(t, err)
	assert.Equal(t, "POST", lastMethod)
	assert.Equal(t, "/v1/collections", lastPath)
	assert.Equal(t, "test-key", lastKey)
	cfg := lastBody["config"].(map[string]any)
	assert.Equal(t, float64(4), cfg["vec_dim"])
	emb := cfg["embedder"].(map[string]any)
	assert.Equal(t, "external", emb["provider"])
	assert.Equal(t, "v1", emb["model"])

	// 2. ingest --collection products --vector 1,0,0,0 --sync
	err = handleIngest("http://gw", []string{
		"--collection", "products", "--text", "shoes",
		"--vector", "1,0,0,0", "--meta", "sku=123", "--sync",
	})
	require.NoError(t, err)
	assert.Equal(t, "POST", lastMethod)
	assert.Equal(t, "/v1/collections/products/documents", lastPath)
	assert.Equal(t, true, lastBody["sync"])
	docs := lastBody["documents"].([]any)
	require.Len(t, docs, 1)
	doc0 := docs[0].(map[string]any)
	assert.Equal(t, "shoes", doc0["text"])
	assert.Len(t, doc0["vector"].([]any), 4)

	// 3. cross-collection search with --vectors map
	err = handleSearch("http://gw", []string{
		"--collections", "products,docs",
		"--vectors", "products=1,0,0,0",
		"--vectors", "docs=0,1,0,0,0,0",
		"--top-k", "5",
	})
	require.NoError(t, err)
	assert.Equal(t, "POST", lastMethod)
	assert.Equal(t, "/v1/collections/search", lastPath)
	qvecs := lastBody["query_vectors"].(map[string]any)
	assert.Len(t, qvecs["products"].([]any), 4)
	assert.Len(t, qvecs["docs"].([]any), 6)
}
