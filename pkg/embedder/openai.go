package embedder

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"strings"
	"time"

	"github.com/efathom/yase/pkg/tracing"
)

// OpenAIEmbedder calls OpenAI-compatible embeddings APIs (OpenAI, TEI, Ollama,
// Azure OpenAI, vLLM, LiteLLM) with retry and batching.
type OpenAIEmbedder struct {
	apiKey         string
	model          string
	dim            int
	sendDimensions bool
	baseURL        string
	endpointPath   string
	authHeader     string
	authPrefix     string
	maxBatch       int
	httpClient     *http.Client
}

// OpenAIOption configures an OpenAIEmbedder.
type OpenAIOption func(*OpenAIEmbedder)

// WithBaseURL overrides the default OpenAI API base URL (useful for testing).
func WithBaseURL(url string) OpenAIOption {
	return func(o *OpenAIEmbedder) { o.baseURL = strings.TrimRight(url, "/") }
}

// WithEndpointPath overrides the embeddings endpoint path (default "/v1/embeddings").
// Useful for providers such as Azure OpenAI ("/openai/deployments/{id}/embeddings?api-version=...").
func WithEndpointPath(path string) OpenAIOption {
	return func(o *OpenAIEmbedder) {
		if path != "" {
			if !strings.HasPrefix(path, "/") {
				path = "/" + path
			}
			o.endpointPath = path
		}
	}
}

// WithAuthHeader overrides the HTTP auth header name and value prefix
// (default "Authorization", "Bearer "). For Azure OpenAI pass ("api-key", "").
func WithAuthHeader(headerName, prefix string) OpenAIOption {
	return func(o *OpenAIEmbedder) {
		if headerName != "" {
			o.authHeader = headerName
			o.authPrefix = prefix
		}
	}
}

// WithSendDimensions includes the "dimensions" field in the embeddings JSON
// request body (supported by OpenAI text-embedding-3-* models for Matryoshka
// dimension reduction).
func WithSendDimensions(enabled bool) OpenAIOption {
	return func(o *OpenAIEmbedder) { o.sendDimensions = enabled }
}

// WithHTTPClient overrides the default HTTP client.
func WithHTTPClient(c *http.Client) OpenAIOption {
	return func(o *OpenAIEmbedder) { o.httpClient = c }
}

// WithMaxBatch overrides the maximum number of texts per API call (default 2048).
func WithMaxBatch(n int) OpenAIOption {
	return func(o *OpenAIEmbedder) {
		if n > 0 {
			o.maxBatch = n
		}
	}
}

// NewOpenAIEmbedder creates an OpenAI embeddings client.
// Model examples: "text-embedding-3-small" (1536-dim), "text-embedding-3-large" (3072-dim).
func NewOpenAIEmbedder(apiKey, model string, dim int, opts ...OpenAIOption) *OpenAIEmbedder {
	e := &OpenAIEmbedder{
		apiKey:       apiKey,
		model:        model,
		dim:          dim,
		baseURL:      "https://api.openai.com",
		endpointPath: "/v1/embeddings",
		authHeader:   "Authorization",
		authPrefix:   "Bearer ",
		maxBatch:     2048,
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
		},
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

type embeddingRequest struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions,omitempty"`
}

type embeddingResponse struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
		Index     int       `json:"index"`
	} `json:"data"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// Embed returns the vector for a single text.
func (o *OpenAIEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	vecs, err := o.EmbedBatch(ctx, []string{text})
	if err != nil {
		return nil, err
	}
	return vecs[0], nil
}

// EmbedBatch sends texts to the OpenAI embeddings API in batches of up to 2048.
// Retries on 429 and 5xx with exponential backoff + jitter.
func (o *OpenAIEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	ctx, span := tracing.StartSpan(ctx, "embedder.embed_batch")
	defer span.End()

	result := make([][]float32, len(texts))

	for start := 0; start < len(texts); start += o.maxBatch {
		end := start + o.maxBatch
		if end > len(texts) {
			end = len(texts)
		}
		batch := texts[start:end]

		vecs, err := o.callAPI(ctx, batch)
		if err != nil {
			return nil, fmt.Errorf("batch [%d:%d]: %w", start, end, err)
		}
		if len(vecs) != len(batch) {
			return nil, fmt.Errorf("batch [%d:%d]: embedder returned %d vectors for %d inputs", start, end, len(vecs), len(batch))
		}
		seen := make([]bool, len(batch))
		for _, v := range vecs {
			if v.index < 0 || v.index >= len(batch) {
				return nil, fmt.Errorf("batch [%d:%d]: embedding index %d out of range [0,%d)", start, end, v.index, len(batch))
			}
			if seen[v.index] {
				return nil, fmt.Errorf("batch [%d:%d]: duplicate embedding index %d", start, end, v.index)
			}
			seen[v.index] = true
			result[start+v.index] = v.embedding
		}
	}
	return result, nil
}

type indexedVec struct {
	index     int
	embedding []float32
}

func (o *OpenAIEmbedder) callAPI(ctx context.Context, texts []string) ([]indexedVec, error) {
	reqBody := embeddingRequest{Model: o.model, Input: texts}
	if o.sendDimensions && o.dim > 0 {
		reqBody.Dimensions = o.dim
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}

	const maxRetries = 4
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(math.Pow(2, float64(attempt-1))) * time.Second
			jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff + jitter):
			}
		}

		req, err := http.NewRequestWithContext(ctx, "POST", o.baseURL+o.endpointPath, bytes.NewReader(bodyBytes))
		if err != nil {
			return nil, fmt.Errorf("new request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if o.apiKey != "" {
			req.Header.Set(o.authHeader, o.authPrefix+o.apiKey)
		}

		resp, err := o.httpClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			continue
		}

		const maxEmbedRespBytes = 64 << 20 // 64 MiB cap
		respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxEmbedRespBytes+1))
		resp.Body.Close()
		if err != nil {
			lastErr = fmt.Errorf("read body: %w", err)
			continue
		}
		if len(respBody) > maxEmbedRespBytes {
			return nil, fmt.Errorf("embedding response exceeded %d bytes", maxEmbedRespBytes)
		}

		if resp.StatusCode == 429 || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
			continue
		}

		if resp.StatusCode != 200 {
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
		}

		var embResp embeddingResponse
		if err := json.Unmarshal(respBody, &embResp); err != nil {
			return nil, fmt.Errorf("unmarshal: %w", err)
		}
		if embResp.Error != nil {
			return nil, fmt.Errorf("API error: %s", embResp.Error.Message)
		}

		result := make([]indexedVec, len(embResp.Data))
		for i, d := range embResp.Data {
			result[i] = indexedVec{index: d.Index, embedding: d.Embedding}
		}
		return result, nil
	}
	return nil, fmt.Errorf("exhausted retries: %w", lastErr)
}

// Dimension returns the configured vector dimensionality.
func (o *OpenAIEmbedder) Dimension() int {
	return o.dim
}
