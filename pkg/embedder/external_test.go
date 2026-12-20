package embedder

import (
	"context"
	"errors"
	"testing"

	"github.com/efathom/yase/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExternalEmbedderFromConfig(t *testing.T) {
	emb, err := NewFromConfig(config.EmbedderConfig{
		Provider:  "external",
		Dimension: 384,
		CacheSize: 1000, // should NOT wrap external embedder in cache
	})
	require.NoError(t, err)
	assert.Equal(t, 384, emb.Dimension())
	assert.True(t, IsExternal(emb))
	assert.True(t, IsExternal(nil))

	_, err = emb.Embed(context.Background(), "hello")
	assert.True(t, errors.Is(err, ErrExternalEmbedder))

	_, err = emb.EmbedBatch(context.Background(), []string{"a", "b"})
	assert.True(t, errors.Is(err, ErrExternalEmbedder))

	// Cached wrapper around external embedder is still detected.
	cached := NewCachedEmbedder(emb, 10)
	assert.True(t, IsExternal(cached))

	// Managed embedders report false.
	mock := NewMockEmbedder(16)
	assert.False(t, IsExternal(mock))
	assert.False(t, IsExternal(NewCachedEmbedder(mock, 10)))
}
