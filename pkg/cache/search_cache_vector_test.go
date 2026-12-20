package cache

import (
	"testing"
	"time"

	"github.com/efathom/yase/pkg/index"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSearchCacheDistinguishesQueryVectors(t *testing.T) {
	c := NewSearchCache("_default", 100, time.Minute)

	v1 := []float32{1, 0, 0, 0}
	v2 := []float32{0, 1, 0, 0}
	r1 := []index.ScoredResult{{ID: 1, SemanticScore: 0.99}}
	r2 := []index.ScoredResult{{ID: 2, SemanticScore: 0.98}}

	gen := c.Generation()
	c.PutIfGenerationWithVector("", v1, nil, 10, r1, gen)
	c.PutIfGenerationWithVector("", v2, nil, 10, r2, gen)

	got1 := c.GetWithVector("", v1, nil, 10)
	require.Len(t, got1, 1)
	assert.Equal(t, uint32(1), got1[0].ID)

	got2 := c.GetWithVector("", v2, nil, 10)
	require.Len(t, got2, 1)
	assert.Equal(t, uint32(2), got2[0].ID)

	// Query without vector must not collide with vectorized queries.
	assert.Nil(t, c.Get("", nil, 10))
}
