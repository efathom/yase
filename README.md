# YASE — Yet Another Search Engine

A distributed hybrid search engine in Go, purpose-built for **retrieval-augmented generation (RAG) and agent-native search**. YASE fuses lexical and semantic retrieval — BM25 full-text search (Bluge) and HNSW vector similarity — into a single pipeline using Reciprocal Rank Fusion and an optional cross-encoder reranker, then serves results as *citable, attributed evidence* for LLMs.

## Key Features

- **Hybrid search** — BM25 + HNSW-IF vector search, fused via Reciprocal Rank Fusion with an optional cross-encoder reranker.
- **Pre-filtering, not post-filtering** — metadata, tenant (`_tenant`), and document-level ACL (`_acl`) filters run *before* vector math via Bluge Roaring Bitmaps, so restricted users never see documents they can't access (a common failure mode of pure vector databases).
- **Agentic RAG API** — `/v1/rag` returns inline `[N]` citations, source URLs, chunk text, and per-result scores, ready to inject straight into an LLM prompt.
- **Semantic + AST-aware chunking** — cosine-similarity valley detection groups prose by topic; tree-sitter keeps code units (functions, classes) intact.
- **Flexible embeddings (self-hosted, cloud, or BYO)** — TEI with GTE-ModernBERT-base (768-dim, MTEB 64.38) keeps data in-house at zero per-token cost; Ollama, OpenAI (incl. v3 `send_dimensions` Matryoshka), Azure OpenAI (`endpoint_path`, `auth_header`), and per-collection **external / BYO embeddings** (`provider: "external"`) for caller-supplied vectors on ingest and search.
- **Collections & direct ingest** — physically isolated search spaces with per-collection embedders and config, direct HTTP batch ingest (`POST /v1/documents`, `POST /v1/collections/{id}/documents`) and single-RPC gRPC `IndexService.IngestBatch`, plus cross-collection RRF fan-out supporting per-collection `query_vectors` across heterogeneous embedding spaces.
- **10 enterprise connectors** — Confluence, Jira, S3, PostgreSQL, MySQL, Google Drive, Salesforce, SharePoint, Slack, Twitter/X, plus a go-plugin system for custom sources.
- **Distributed scale-out** — Raft consensus, consistent hashing, and scatter-gather across shards.
- **Operable** — durable, crash-reconciled indexes with per-generation CRC32 Vector WAL (`vectors.wal` + optional `?sync=true` `fsync`), checkpointed Kafka commits, and automatic compaction; API-key/JWT (incl. JWKS & group claims) auth, TLS, tenant isolation, document-level ACLs, Redis-backed rate limiting, audit logging, OpenTelemetry tracing, Prometheus metrics, `yase-ctl` CLI, and a hardened Helm chart.

## Why YASE for Agentic RAG

Retrieval for LLM agents differs from classic search: agents need **correctly-scoped, citable evidence with full provenance** — not just a ranked list of links. YASE is built around that contract.

| Agent requirement | How YASE delivers it |
|---|---|
| **Grounded answers** | `/v1/rag` returns citations with `doc_id`, `source_url`, `chunk_text`, and `[N]` markers to pin claims to evidence |
| **Correct access control** | `_tenant` and document-level `_acl` (`user`, `group`, `role`, `*`) filters are injected server-side and cannot be overridden, scoping every query to the caller's authorized documents |
| **Coherent context windows** | Semantic valley + AST-aware chunking keep topics and functions whole — no mid-thought splits |
| **Keyword + semantic precision** | 5-stage pipeline: BM25 pre-filter → HNSW traversal → cosine rescore → RRF → cross-encoder rerank |
| **Whole-corpus recall** | Cross-collection fan-out searches every collection (including heterogeneous vector models via per-collection `query_vectors`) and merges with RRF — no global "superset" duplication |
| **Data sovereignty** | Self-hosted TEI embeddings or bring-your-own external vectors — no documents or queries leave your infrastructure |
| **Fresh indexes** | Each re-ingest atomically replaces a URL's previous chunks, so updated sources never leave stale chunks |
| **Full provenance** | Every result carries its metadata (URL, author, timestamps) for transparent attribution |

**One call, ready for your LLM:**

```bash
curl -s -X POST http://localhost:8000/v1/rag \
  -H "Content-Type: application/json" \
  -d '{"query": "How does HNSW work?", "top_k": 5, "include_text": true}' | jq
```

```json
{
  "status": "success",
  "query": "How does HNSW work?",
  "citations": [
    {
      "doc_id": 12345,
      "chunk_text": "HNSW builds a multi-layer graph where top layers provide long-range shortcuts...",
      "source_url": "https://example.com/hnsw.md",
      "relevance_score": 0.0421,
      "bm25_score": 8.2,
      "semantic_score": 0.87,
      "metadata": { "source": "confluence", "space": "ENG" }
    }
  ],
  "context": "[1] HNSW builds a multi-layer graph where...\n\n[2] Reciprocal Rank Fusion merges...",
  "duration_ms": 42
}
```

The assembled `context` string with `[1]`, `[2]`, … markers can be injected directly into a system or user prompt for grounded generation.

## Quick Start

### Bring Your Own Embeddings (No Embedder Setup)

```bash
# 1. Start the combined indexer + gateway in external-embedding mode
YASE_EMBEDDER_PROVIDER=external go run cmd/local/main.go &

# 2. Create a collection with caller-supplied vectors
go run cmd/yase-ctl/main.go collection create \
  --id products --name Products --provider external --vec-dim 4

# 3. Ingest a document with an explicit vector (fsync Vector WAL before returning)
go run cmd/yase-ctl/main.go ingest \
  --collection products --text "lightweight running shoes" --vector 1,0,0,0 --sync

# 4. Hybrid search (BM25 + caller-supplied query_vector)
go run cmd/yase-ctl/main.go search \
  --collection products --query "running shoes" --vector 1,0,0,0 --top-k 5
```

### Full Stack (TEI + Kafka)

```bash
# 1. Start infrastructure
docker compose -f deploy/docker-compose.yml up -d redis kafka

# 2. Start TEI embedder (builds from source on first run for Apple Silicon)
~/bin/text-embeddings-router --model-id Alibaba-NLP/gte-modernbert-base --port 8888 &

# 3. Start the combined indexer + gateway
YASE_EMBEDDER_PROVIDER=tei go run cmd/local/main.go &

# 4. Start ingestion
go run cmd/ingestion/main.go &

# 5. Search
curl -s -X POST http://localhost:8000/search \
  -H "Content-Type: application/json" \
  -d '{"query": "Go programming language", "top_k": 5}' | jq
```

See [Getting Started](docs/getting-started.md) for the full walkthrough (RAG, autocomplete, delete, crawler, connectors).

## Documentation

| Doc | Description |
|---|---|
| [Getting Started](docs/getting-started.md) | Full local setup, RAG, autocomplete, delete, crawler, connectors |
| [Architecture](docs/architecture.md) | Services, search pipeline, Vector WAL, project structure |
| [Collections](docs/collections.md) | Data isolation, external/BYO embeddings, cross-collection `query_vectors`, management |
| [Connectors & Embeddings](docs/connectors.md) | Enterprise data sources and embedding providers (TEI, Ollama, OpenAI, Azure, External) |
| [Configuration & Security](docs/configuration.md) | Config reference, auth, TLS, tenant isolation, document-level ACLs, observability |
| [API Reference](docs/api-reference.md) | HTTP/gRPC endpoints (search, RAG, batch ingest, `?sync=true`), `yase-ctl`, Go client SDK |
| [Deployment & Operations](docs/deployment.md) | Docker Compose, Helm, build & test |
| [End-to-End Testing](docs/end-to-end-testing.md) | Local 3-node distributed E2E: infra setup, colima, TEI, defects found |

## License

Apache 2.0
