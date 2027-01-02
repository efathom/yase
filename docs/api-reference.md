# API Reference

Full OpenAPI 3.1 specification at [`api/openapi.yaml`](../api/openapi.yaml).

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/search` | POST | Hybrid or vector search (→ `_default` collection; accepts `query`, `query_vector`, or both) |
| `/v1/collections` | POST | Create a collection (supports per-collection `embedder.provider: "external"`) |
| `/v1/collections` | GET | List collections |
| `/v1/collections/{id}` | GET | Get collection details |
| `/v1/collections/{id}` | PUT | Update collection |
| `/v1/collections/{id}` | DELETE | Delete collection (cascading) |
| `/v1/collections/{id}/documents` | POST | Index single or batch documents into a collection (requires `ingest` scope) |
| `/v1/collections/{id}/documents` | DELETE | Delete documents from a collection by ID (requires `delete` scope) |
| `/v1/collections/{id}/documents/query` | DELETE | Delete documents from a collection by metadata filter (requires `delete` scope) |
| `/v1/collections/{id}/search` | POST | Search a single collection (accepts `query`, `query_vector`, or both) |
| `/v1/collections/search` | POST | Cross-collection search (RRF merge; accepts `query`, `query_vector`, and per-collection `query_vectors`) |
| `/v1/collections/{id}/connectors` | POST | Bind connector to collection |
| `/v1/collections/{id}/connectors/{cid}` | DELETE | Unbind connector |
| `/v1/collections/{id}/stats` | GET | Collection stats |
| `/v1/rag` | POST | RAG with citations (accepts `query`, `query_vector`, or both) |
| `/v1/suggest` | GET | Autocomplete suggestions |
| `/v1/documents` | POST | Index single or batch documents into `_default` (requires `ingest` scope) |
| `/v1/documents` | DELETE | Delete by document IDs (`_default` collection) |
| `/v1/documents/query` | DELETE | Delete by metadata filter (`_default` collection) |
| `/health` | GET | Liveness probe |
| `/ready` | GET | Readiness probe (checks embedder reachability; skips probe for `external` embedder) |

The three search endpoints return IDs and scores. Add `"include_documents": true` to also get each result's stored `text` and `metadata`.

## Go Client SDK

```go
import "github.com/efathom/yase/client"

c := client.New("http://localhost:8000", "your-api-key")

// Index documents with external (caller-supplied) embeddings
ing, _ := c.IndexCollectionDocuments(ctx, "products",
    client.Document{
        Text:     "running shoes",
        Vector:   []float32{0.12, -0.34, ...},
        Metadata: map[string]string{"category": "footwear"},
    },
)

// Search (_default)
resp, _ := c.Search(ctx, client.SearchRequest{
    Query:       "hybrid search engine",
    QueryVector: []float32{0.12, -0.34, ...}, // optional unless _default uses provider: "external"
    TopK:        10,
})

// Single-collection search (pure vector or hybrid)
colResp, _ := c.CollectionSearch(ctx, "products", client.SearchRequest{
    QueryVector: []float32{0.12, -0.34, ...},
    TopK:        10,
})

// Cross-collection search with per-collection external query vectors
crossResp, _ := c.CrossCollectionSearch(ctx, client.CrossCollectionSearchRequest{
    Query:       "running shoes",
    Collections: []string{"products", "support-docs"},
    QueryVectors: map[string][]float32{
        "products":     {0.12, -0.34, ...}, // 1536d external collection
        "support-docs": {0.56, 0.78, ...},  // 768d external collection
    },
    TopK: 10,
})

// RAG
rag, _ := c.RAG(ctx, client.RAGRequest{
    Query:       "How does HNSW work?",
    IncludeText: true,
})

// Delete
c.Delete(ctx, []uint32{123, 456})
c.DeleteCollectionDocuments(ctx, "products", []uint32{123, 456})
c.DeleteCollectionDocumentsByFilter(ctx, "products", map[string]string{"category": "footwear"})
```
