package embedder

import "context"

// ErrExternalEmbedder is returned when an operation attempts server-side
// embedding on a collection configured with provider "external". Callers must
// supply pre-computed vectors on ingest and search requests instead.
var ErrExternalEmbedder = errExternalEmbedder("collection uses external embeddings; vector must be supplied by caller")

type errExternalEmbedder string

func (e errExternalEmbedder) Error() string { return string(e) }

// ExternalEmbedder represents a collection whose vectors are computed outside
// YASE and supplied directly on ingest and search requests. Calling Embed or
// EmbedBatch always fails with ErrExternalEmbedder.
type ExternalEmbedder struct {
	dim int
}

// NewExternalEmbedder creates a placeholder embedder for externally embedded
// collections with the given vector dimensionality.
func NewExternalEmbedder(dim int) *ExternalEmbedder {
	return &ExternalEmbedder{dim: dim}
}

// Embed always returns ErrExternalEmbedder.
func (e *ExternalEmbedder) Embed(_ context.Context, _ string) ([]float32, error) {
	return nil, ErrExternalEmbedder
}

// EmbedBatch always returns ErrExternalEmbedder.
func (e *ExternalEmbedder) EmbedBatch(_ context.Context, _ []string) ([][]float32, error) {
	return nil, ErrExternalEmbedder
}

// Dimension returns the configured vector dimensionality.
func (e *ExternalEmbedder) Dimension() int {
	return e.dim
}

// IsExternal reports whether emb is nil or backed by an ExternalEmbedder
// (unwrapping any CachedEmbedder wrapper).
func IsExternal(emb Embedder) bool {
	if emb == nil {
		return true
	}
	if u, ok := emb.(interface{ Unwrap() Embedder }); ok {
		return IsExternal(u.Unwrap())
	}
	_, ok := emb.(*ExternalEmbedder)
	return ok
}
