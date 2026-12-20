package glue

import (
	"context"
	"math"
	"testing"

	"github.com/efathom/yase/pkg/collection"
	"github.com/efathom/yase/pkg/config"
	"github.com/efathom/yase/pkg/embedder"
	"github.com/efathom/yase/pkg/index"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestPipelineHandlerExternalVector(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := collection.NewFileStore(dir)
	require.NoError(t, err)

	mgr := collection.NewManager(store, dir, &config.Config{
		Embedder: config.EmbedderConfig{Provider: "mock", Dimension: 4},
	}, nil)
	require.NoError(t, mgr.RestoreAll(ctx))
	defer mgr.Close()

	_, err = mgr.Create(ctx, "", "ext", "External", collection.CollectionConfig{
		VecDim:   4,
		Embedder: &collection.EmbedderRef{Provider: "external"},
	})
	require.NoError(t, err)

	h := NewCollectionPipelineHandler(mgr, nil, 0.75)

	marshal := func(r *ingestionv1.CrawlRecord) kafka.Message {
		b, merr := proto.Marshal(r)
		require.NoError(t, merr)
		return kafka.Message{Key: []byte(r.Url), Value: b}
	}

	// 1. Pre-computed vector with CollectionId field (and no raw text) indexes directly.
	err = h.Handle(ctx, marshal(&ingestionv1.CrawlRecord{
		Url:          "https://example.com/vec-only",
		CollectionId: "ext",
		Vector:       []float32{1, 0, 0, 0},
	}))
	require.NoError(t, err)

	eng, err := mgr.GetEngine("ext")
	require.NoError(t, err)
	assert.Equal(t, 1, eng.DocCount())

	// 2. Pre-computed vector + text indexes both for hybrid search.
	err = h.Handle(ctx, marshal(&ingestionv1.CrawlRecord{
		Url:          "https://example.com/hybrid",
		RawContent:   []byte("external embedding hybrid content"),
		CollectionId: "ext",
		Vector:       []float32{0, 1, 0, 0},
	}))
	require.NoError(t, err)
	assert.Equal(t, 2, eng.DocCount())

	// 3. Missing vector on external collection fails permanently (goes straight to DLQ).
	err = h.Handle(ctx, marshal(&ingestionv1.CrawlRecord{
		Url:          "https://example.com/no-vec",
		RawContent:   []byte("no vector provided"),
		CollectionId: "ext",
	}))
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPermanent)
	assert.ErrorIs(t, err, embedder.ErrExternalEmbedder)

	// 4. Wrong dimension fails permanently.
	err = h.Handle(ctx, marshal(&ingestionv1.CrawlRecord{
		Url:          "https://example.com/wrong-dim",
		CollectionId: "ext",
		Vector:       []float32{1, 2},
	}))
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPermanent)
	assert.ErrorIs(t, err, index.ErrDimensionMismatch)

	// 5. NaN vector fails permanently.
	err = h.Handle(ctx, marshal(&ingestionv1.CrawlRecord{
		Url:          "https://example.com/nan",
		CollectionId: "ext",
		Vector:       []float32{float32(math.NaN()), 0, 0, 0},
	}))
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPermanent)
	assert.ErrorIs(t, err, index.ErrInvalidVector)
}
