// Package client provides a Go SDK for the YASE search API.
// Handles authentication, retries, and JSON serialization.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client is a YASE search API client.
type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

// New creates a YASE client.
func New(baseURL, apiKey string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

// SearchRequest is the search query parameters.
type SearchRequest struct {
	Query       string            `json:"query,omitempty"`
	QueryVector []float32         `json:"query_vector,omitempty"`
	Filters     map[string]string `json:"filters,omitempty"`
	TopK        int               `json:"top_k,omitempty"`
	PageSize    int               `json:"page_size,omitempty"`
	Offset      int               `json:"offset,omitempty"`
	// IncludeDocuments adds each result's stored text and metadata.
	IncludeDocuments bool `json:"include_documents,omitempty"`
}

// CrossCollectionSearchRequest searches across multiple collections.
type CrossCollectionSearchRequest struct {
	Query        string               `json:"query,omitempty"`
	QueryVector  []float32            `json:"query_vector,omitempty"`
	QueryVectors map[string][]float32 `json:"query_vectors,omitempty"`
	Collections  []string             `json:"collections,omitempty"`
	Filters      map[string]string    `json:"filters,omitempty"`
	TopK         int                  `json:"top_k,omitempty"`
	PageSize     int                  `json:"page_size,omitempty"`
	Offset       int                  `json:"offset,omitempty"`
	// IncludeDocuments adds each result's stored text and metadata.
	IncludeDocuments bool `json:"include_documents,omitempty"`
}

// Document is a document submitted for indexing over HTTP.
type Document struct {
	ID       *uint32           `json:"id,omitempty"`
	Text     string            `json:"text,omitempty"`
	Vector   []float32         `json:"vector,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// IngestResponse is returned by IndexDocuments and IndexCollectionDocuments.
type IngestResponse struct {
	Status  string   `json:"status"`
	Indexed int      `json:"indexed"`
	DocIDs  []uint32 `json:"doc_ids,omitempty"`
}

// SearchResponse contains search results.
type SearchResponse struct {
	Status     string         `json:"status"`
	Count      int            `json:"count"`
	Total      int            `json:"total"`
	Offset     int            `json:"offset"`
	DurationMs int64          `json:"duration_ms"`
	Results    []SearchResult `json:"results"`
}

// SearchResult is a single search hit.
type SearchResult struct {
	ID            uint32            `json:"id"`
	Text          string            `json:"text,omitempty"`
	CollectionID  string            `json:"collection_id,omitempty"`
	FusedScore    float64           `json:"fused_score"`
	BM25Score     float64           `json:"bm25_score"`
	SemanticScore float32           `json:"semantic_score"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// RAGRequest is the RAG query parameters.
type RAGRequest struct {
	Query       string            `json:"query,omitempty"`
	QueryVector []float32         `json:"query_vector,omitempty"`
	Filters     map[string]string `json:"filters,omitempty"`
	TopK        int               `json:"top_k,omitempty"`
	IncludeText bool              `json:"include_text"`
}

// RAGResponse contains RAG results with citations.
type RAGResponse struct {
	Status     string     `json:"status"`
	Query      string     `json:"query"`
	Citations  []Citation `json:"citations"`
	Context    string     `json:"context"`
	DurationMs int64      `json:"duration_ms"`
}

// Citation is a source passage with provenance.
type Citation struct {
	DocID          uint32            `json:"doc_id"`
	ChunkText      string            `json:"chunk_text,omitempty"`
	SourceURL      string            `json:"source_url,omitempty"`
	RelevanceScore float64           `json:"relevance_score"`
	BM25Score      float64           `json:"bm25_score"`
	SemanticScore  float32           `json:"semantic_score"`
	Metadata       map[string]string `json:"metadata,omitempty"`
}

// Search executes a hybrid search query against the _default collection.
func (c *Client) Search(ctx context.Context, req SearchRequest) (*SearchResponse, error) {
	var resp SearchResponse
	if err := c.doJSON(ctx, "POST", "/search", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CollectionSearch executes a search against a specific collection.
func (c *Client) CollectionSearch(ctx context.Context, collectionID string, req SearchRequest) (*SearchResponse, error) {
	var resp SearchResponse
	if err := c.doJSON(ctx, "POST", "/v1/collections/"+collectionID+"/search", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CrossCollectionSearch executes a search across multiple collections,
// optionally providing per-collection external query embeddings via QueryVectors.
func (c *Client) CrossCollectionSearch(ctx context.Context, req CrossCollectionSearchRequest) (*SearchResponse, error) {
	var resp SearchResponse
	if err := c.doJSON(ctx, "POST", "/v1/collections/search", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// IndexDocuments indexes one or more documents into the _default collection.
func (c *Client) IndexDocuments(ctx context.Context, docs ...Document) (*IngestResponse, error) {
	return c.indexDocuments(ctx, "/v1/documents", docs, false)
}

// IndexDocumentsSync indexes one or more documents into _default and fsyncs
// the vector WAL before returning.
func (c *Client) IndexDocumentsSync(ctx context.Context, docs ...Document) (*IngestResponse, error) {
	return c.indexDocuments(ctx, "/v1/documents", docs, true)
}

// IndexCollectionDocuments indexes one or more documents into a specific collection.
func (c *Client) IndexCollectionDocuments(ctx context.Context, collectionID string, docs ...Document) (*IngestResponse, error) {
	return c.indexDocuments(ctx, "/v1/collections/"+collectionID+"/documents", docs, false)
}

// IndexCollectionDocumentsSync indexes one or more documents into a specific
// collection and fsyncs the vector WAL before returning.
func (c *Client) IndexCollectionDocumentsSync(ctx context.Context, collectionID string, docs ...Document) (*IngestResponse, error) {
	return c.indexDocuments(ctx, "/v1/collections/"+collectionID+"/documents", docs, true)
}

func (c *Client) indexDocuments(ctx context.Context, path string, docs []Document, sync bool) (*IngestResponse, error) {
	var resp IngestResponse
	body := map[string]any{"documents": docs}
	if sync {
		body["sync"] = true
	}
	if err := c.doJSON(ctx, "POST", path, body, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// RAG executes a RAG query with citation enrichment.
func (c *Client) RAG(ctx context.Context, req RAGRequest) (*RAGResponse, error) {
	var resp RAGResponse
	if err := c.doJSON(ctx, "POST", "/v1/rag", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Delete removes documents from the _default collection by ID.
func (c *Client) Delete(ctx context.Context, docIDs []uint32) (int, error) {
	return c.deleteDocuments(ctx, "/v1/documents", map[string]any{"doc_ids": docIDs})
}

// DeleteByFilter removes documents matching metadata filters from the
// _default collection.
func (c *Client) DeleteByFilter(ctx context.Context, filters map[string]string) (int, error) {
	return c.deleteDocuments(ctx, "/v1/documents/query", map[string]any{"filters": filters})
}

// DeleteCollectionDocuments removes documents from a specific collection by ID.
func (c *Client) DeleteCollectionDocuments(ctx context.Context, collectionID string, docIDs []uint32) (int, error) {
	return c.deleteDocuments(ctx, "/v1/collections/"+collectionID+"/documents", map[string]any{"doc_ids": docIDs})
}

// DeleteCollectionDocumentsByFilter removes documents matching metadata
// filters from a specific collection.
func (c *Client) DeleteCollectionDocumentsByFilter(ctx context.Context, collectionID string, filters map[string]string) (int, error) {
	return c.deleteDocuments(ctx, "/v1/collections/"+collectionID+"/documents/query", map[string]any{"filters": filters})
}

func (c *Client) deleteDocuments(ctx context.Context, path string, body map[string]any) (int, error) {
	var resp struct {
		DeletedCount int `json:"deleted_count"`
	}
	if err := c.doJSON(ctx, "DELETE", path, body, &resp); err != nil {
		return 0, err
	}
	return resp.DeletedCount, nil
}

// Health checks if the service is alive.
func (c *Client) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
	}()
	if resp.StatusCode != 200 {
		return fmt.Errorf("health check failed: HTTP %d", resp.StatusCode)
	}
	return nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, body, result interface{}) error {
	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	defer resp.Body.Close()

	const maxResponseSize = 10 * 1024 * 1024 // 10 MB
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseSize+1))
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if len(respBody) > maxResponseSize {
		return fmt.Errorf("response body exceeds maximum size (%d bytes)", maxResponseSize)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	if result != nil {
		if err := json.Unmarshal(respBody, result); err != nil {
			return fmt.Errorf("unmarshal response: %w", err)
		}
	}
	return nil
}
