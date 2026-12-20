package collection

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/efathom/yase/pkg/config"
	"github.com/efathom/yase/pkg/embedder"
	"github.com/efathom/yase/pkg/index"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExternalCollectionLifecycleAndCrossSearch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := NewFileStore(dir)
	require.NoError(t, err)

	globalCfg := &config.Config{
		Embedder: config.EmbedderConfig{Provider: "mock", Dimension: 8},
	}
	mgr := NewManager(store, dir, globalCfg, nil)
	require.NoError(t, mgr.RestoreAll(ctx))
	defer mgr.Close()

	// Reject external embedder with base_url.
	_, err = mgr.Create(ctx, "", "bad-ext", "Bad", CollectionConfig{
		VecDim:   4,
		Embedder: &EmbedderRef{Provider: "external", BaseURL: "https://example.com"},
	})
	require.ErrorIs(t, err, ErrInvalidConfig)

	// Create two heterogeneous external collections (4d and 6d) plus one managed (8d).
	_, err = mgr.Create(ctx, "", "ext4", "External 4d", CollectionConfig{
		VecDim:   4,
		Embedder: &EmbedderRef{Provider: "external"},
	})
	require.NoError(t, err)

	_, err = mgr.Create(ctx, "", "ext6", "External 6d", CollectionConfig{
		VecDim:   6,
		Embedder: &EmbedderRef{Provider: "external"},
	})
	require.NoError(t, err)

	_, err = mgr.Create(ctx, "", "managed8", "Managed 8d", CollectionConfig{
		VecDim:   8,
		Embedder: &EmbedderRef{Provider: "mock", Dimension: 8},
	})
	require.NoError(t, err)

	// Untagged external collections must NOT be treated as sharing a vector space.
	assert.False(t, mgr.SameEmbedder([]string{"ext4", "ext6"}))

	// Two external collections with the same explicit model + dim DO share a vector space.
	_, err = mgr.Create(ctx, "", "ext4-a", "Ext4 A", CollectionConfig{
		VecDim:   4,
		Embedder: &EmbedderRef{Provider: "external", Model: "custom-v1", Dimension: 4},
	})
	require.NoError(t, err)
	_, err = mgr.Create(ctx, "", "ext4-b", "Ext4 B", CollectionConfig{
		VecDim:   4,
		Embedder: &EmbedderRef{Provider: "external", Model: "custom-v1", Dimension: 4},
	})
	require.NoError(t, err)
	assert.True(t, mgr.SameEmbedder([]string{"ext4-a", "ext4-b"}))

	// Index into ext4, ext6, and managed8.
	eng4, err := mgr.GetEngine("ext4")
	require.NoError(t, err)
	require.NoError(t, eng4.Ingest(ctx, index.Document{ID: 1, Text: "red shoes", Vector: []float32{1, 0, 0, 0}}))
	require.NoError(t, eng4.Ingest(ctx, index.Document{ID: 2, Text: "blue hat", Vector: []float32{0, 1, 0, 0}}))

	// Reject NaN vectors.
	err = eng4.Ingest(ctx, index.Document{ID: 3, Text: "bad", Vector: []float32{float32(math.NaN()), 0, 0, 0}})
	require.ErrorIs(t, err, index.ErrInvalidVector)

	eng6, err := mgr.GetEngine("ext6")
	require.NoError(t, err)
	require.NoError(t, eng6.Ingest(ctx, index.Document{ID: 10, Text: "running gear", Vector: []float32{0, 0, 1, 0, 0, 0}}))

	eng8, err := mgr.GetEngine("managed8")
	require.NoError(t, err)
	emb8, err := mgr.GetEmbedder("managed8")
	require.NoError(t, err)
	v8, err := emb8.Embed(ctx, "red shoes")
	require.NoError(t, err)
	require.NoError(t, eng8.Ingest(ctx, index.Document{ID: 20, Text: "red shoes", Vector: v8}))

	searcher := NewSearcher(mgr)

	// 1. External collection without vector fails with ErrExternalEmbedder.
	_, err = searcher.SearchEmbedded(ctx, "", []string{"ext4"}, "red shoes",
		NewQueryEmbedderWithMap("red shoes", nil, nil), nil, 5)
	require.Error(t, err)
	assert.True(t, errors.Is(err, embedder.ErrExternalEmbedder))

	// 2. Pure vector search (empty text) on ext4 succeeds.
	res, err := searcher.SearchEmbedded(ctx, "", []string{"ext4"}, "",
		NewQueryEmbedderWithMap("", nil, map[string][]float32{"ext4": {1, 0, 0, 0}}), nil, 2)
	require.NoError(t, err)
	require.NotEmpty(t, res)
	assert.Equal(t, uint32(1), res[0].ID)

	// 3. Dimension mismatch in per-collection query_vectors fails cleanly.
	_, err = searcher.SearchEmbedded(ctx, "", []string{"ext4"}, "red",
		NewQueryEmbedderWithMap("red", nil, map[string][]float32{"ext4": {1, 0}}), nil, 5)
	require.ErrorIs(t, err, index.ErrDimensionMismatch)

	// 4. Heterogeneous cross-collection search with per-collection query_vectors + managed collection.
	crossRes, err := searcher.SearchEmbedded(ctx, "", []string{"ext4", "ext6", "managed8"}, "red shoes",
		NewQueryEmbedderWithMap("red shoes", nil, map[string][]float32{
			"ext4": {1, 0, 0, 0},
			"ext6": {0, 0, 1, 0, 0, 0},
		}), nil, 10)
	require.NoError(t, err)
	seenCols := map[string]bool{}
	for _, r := range crossRes {
		seenCols[r.CollectionID] = true
	}
	assert.True(t, seenCols["ext4"])
	assert.True(t, seenCols["ext6"])
	assert.True(t, seenCols["managed8"])

	// 5. Reopen manager (triggers reconcile on external collections without failing).
	require.NoError(t, mgr.Close())
	mgr2 := NewManager(store, dir, globalCfg, nil)
	require.NoError(t, mgr2.RestoreAll(ctx))
	defer mgr2.Close()

	emb4Reopened, err := mgr2.GetEmbedder("ext4")
	require.NoError(t, err)
	assert.True(t, embedder.IsExternal(emb4Reopened))
	assert.Equal(t, 4, emb4Reopened.Dimension())
}
