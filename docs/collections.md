# Collections

Collections are logical containers that group related data sources into a single searchable unit. Each collection owns its own `HybridEngine` (Bluge + HNSW-IF + Arena) for physical data isolation.

A `_default` collection is auto-created at startup. Documents without an explicit collection land here.

## Create a Collection

```bash
curl -s -X POST http://localhost:8000/v1/collections \
  -H "Content-Type: application/json" \
  -d '{"id": "engineering-docs", "name": "Engineering Docs"}' | jq
```

## Ingest into a Collection

### Over HTTP (single or batch)

Requires the `ingest` scope when auth is enabled. Works for both managed-embedder collections (auto-embeds `text` when `vector` is omitted) and `external` collections (requires `vector`):

```bash
# Batch upsert into a collection (IDs are auto-assigned when omitted)
curl -s -X POST http://localhost:8000/v1/collections/engineering-docs/documents \
  -H "Content-Type: application/json" \
  -d '{
    "documents": [
      {"text": "Deployment guide", "metadata": {"url": "https://docs.internal/deploy"}},
      {"id": 42, "text": "Runbook", "vector": [0.1, 0.2, 0.3], "metadata": {"team": "sre"}}
    ]
  }' | jq
```

`POST /v1/documents` accepts the same payload for the `_default` collection.

### Over Kafka / gRPC

Set `_collection_id` in document metadata (or `CrawlRecord.collection_id`) when ingesting. Records without it go to `_default`. To supply a pre-computed embedding through Kafka, populate `CrawlRecord.vector` — the indexer skips semantic chunking and server-side embedding for that record.

## Per-Collection External Embeddings (BYO Vectors)

Set `config.embedder.provider` to `"external"` to disable server-side embedding for a collection and supply your own vectors on ingest and search. External collections can coexist alongside managed (`tei`/`ollama`/`openai`) collections in the same YASE instance:

```bash
# Create an external-embedding collection (1536d)
curl -s -X POST http://localhost:8000/v1/collections \
  -H "Content-Type: application/json" \
  -d '{
    "id": "products",
    "name": "Products",
    "config": {
      "vec_dim": 1536,
      "embedder": {"provider": "external", "dimension": 1536, "model": "custom-v1"}
    }
  }' | jq

# Index documents with pre-computed vectors (text is optional; omit for pure vector)
curl -s -X POST http://localhost:8000/v1/collections/products/documents \
  -H "Content-Type: application/json" \
  -d '{"text": "red running shoes", "vector": [0.12, -0.34, ...], "metadata": {"sku": "SKU-1"}}' | jq

# Hybrid search (BM25 + external vector) or pure vector search (omit query)
curl -s -X POST http://localhost:8000/v1/collections/products/search \
  -H "Content-Type: application/json" \
  -d '{"query": "running shoes", "query_vector": [0.12, -0.34, ...], "top_k": 5}' | jq
```

Notes:
- Vectors must match `vec_dim` and contain only finite floats (`NaN`/`±Inf` are rejected with `400`).
- Two `"external"` collections with no `model` tag are treated as distinct vector spaces and merged via rank-based RRF during cross-collection search; set the same `model` and `dimension` if they share an embedding space and can use pooled fusion.

## Search a Single Collection

```bash
curl -s -X POST http://localhost:8000/v1/collections/engineering-docs/search \
  -H "Content-Type: application/json" \
  -d '{"query": "deployment guide", "top_k": 5}' | jq
```

Results carry IDs and scores. Add `"include_documents": true` to also get each result's stored `text` and `metadata` (works on all three search tiers).

## Delete Documents from a Collection

```bash
# By ID (max 1000 per request)
curl -s -X DELETE http://localhost:8000/v1/collections/engineering-docs/documents \
  -H "Content-Type: application/json" \
  -d '{"doc_ids": [42, 43]}' | jq

# By metadata filter
curl -s -X DELETE http://localhost:8000/v1/collections/engineering-docs/documents/query \
  -H "Content-Type: application/json" \
  -d '{"filters": {"team": "sre"}}' | jq
```

Requires the `delete` scope when auth is enabled.

## Cross-Collection Search

Fan-out across multiple (or all) collections, merged via RRF:

```bash
# Search specific collections
curl -s -X POST http://localhost:8000/v1/collections/search \
  -H "Content-Type: application/json" \
  -d '{"query": "API reference", "collections": ["engineering-docs", "api-specs"], "top_k": 10}' | jq

# Search heterogeneous external (or mixed external + managed) collections
# using per-collection query_vectors
curl -s -X POST http://localhost:8000/v1/collections/search \
  -H "Content-Type: application/json" \
  -d '{
    "query": "running shoes",
    "collections": ["products", "support-docs", "engineering-docs"],
    "query_vectors": {
      "products": [0.12, -0.34, ...],
      "support-docs": [0.56, 0.78, ...]
    },
    "top_k": 10
  }' | jq

# Search ALL collections (omit or pass empty collections array)
curl -s -X POST http://localhost:8000/v1/collections/search \
  -H "Content-Type: application/json" \
  -d '{"query": "API reference", "top_k": 10}' | jq
```

## Legacy Search (backward compatible)

`POST /search` always routes to the `_default` collection. No client changes needed.

## Three Search Tiers

| Endpoint | Behavior |
|----------|----------|
| `POST /search` | Routes to `_default` collection (backward compat) |
| `POST /v1/collections/{id}/search` | Search a specific collection |
| `POST /v1/collections/search` | Fan-out across selected/all collections, merge via RRF |

## Manage Collections

```bash
# List all collections
curl -s http://localhost:8000/v1/collections | jq

# Get collection details
curl -s http://localhost:8000/v1/collections/engineering-docs | jq

# Get collection stats (HNSW nodes, connector count)
curl -s http://localhost:8000/v1/collections/engineering-docs/stats | jq

# Bind a connector to a collection
curl -s -X POST http://localhost:8000/v1/collections/engineering-docs/connectors \
  -d '{"connector_job_id": "confluence-engineering"}'

# Delete a collection (cascading — removes all data)
curl -s -X DELETE http://localhost:8000/v1/collections/engineering-docs
```

Note: The `_default` collection cannot be deleted.
