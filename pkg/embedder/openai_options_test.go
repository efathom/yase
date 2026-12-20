package embedder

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

func TestOpenAIEmbedderDimensionsAndCustomEndpointAuth(t *testing.T) {
	var gotPath, gotAPIKeyHeader, gotAuthHeader string
	var gotReq embeddingRequest

	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotPath = r.URL.RequestURI()
			gotAPIKeyHeader = r.Header.Get("api-key")
			gotAuthHeader = r.Header.Get("Authorization")
			data, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(data, &gotReq)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"data":[{"index":0,"embedding":[0.1,0.2,0.3]}]}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	emb := NewOpenAIEmbedder(
		"azure-secret",
		"text-embedding-3-small",
		3,
		WithBaseURL("https://my-azure.openai.azure.com"),
		WithEndpointPath("/openai/deployments/emb/embeddings?api-version=2024-02-01"),
		WithAuthHeader("api-key", ""),
		WithSendDimensions(true),
		WithHTTPClient(hc),
	)

	vec, err := emb.Embed(context.Background(), "hello world")
	require.NoError(t, err)
	assert.Equal(t, []float32{0.1, 0.2, 0.3}, vec)
	assert.Equal(t, "/openai/deployments/emb/embeddings?api-version=2024-02-01", gotPath)
	assert.Equal(t, "azure-secret", gotAPIKeyHeader)
	assert.Empty(t, gotAuthHeader)
	assert.Equal(t, 3, gotReq.Dimensions)
}
