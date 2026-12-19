package index

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHighlightNoPanicsOnEdgeCases(t *testing.T) {
	tests := []struct {
		name    string
		content string
		query   string
		cfg     HighlightConfig
	}{
		{
			name:    "match inside token with no trailing whitespace",
			content: "hello world foobar-baz",
			query:   "baz",
			cfg:     HighlightConfig{FragmentSize: 10},
		},
		{
			name:    "single long URL without spaces",
			content: "https://example.com/very/long/path/containing/target/segment",
			query:   "target",
			cfg:     HighlightConfig{FragmentSize: 12},
		},
		{
			name:    "unicode case expansion Turkish dotted I",
			content: "İstanbul is a large city in Turkey",
			query:   "i\u0307stanbul",
			cfg:     HighlightConfig{FragmentSize: 30},
		},
		{
			name:    "CJK text without spaces",
			content: "検索エンジンは高速で正確です",
			query:   "高速",
			cfg:     HighlightConfig{FragmentSize: 6},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.NotPanics(t, func() {
				frags := Highlight(tt.content, tt.query, tt.cfg)
				assert.NotEmpty(t, frags)
			})
		})
	}
}

func TestComputeFacetsRespectsTextQueryWithFilters(t *testing.T) {
	bs, err := NewBlugeStore(t.TempDir())
	require.NoError(t, err)
	defer bs.Close()

	ctx := context.Background()
	require.NoError(t, bs.IndexDocument("1", "golang distributed search", map[string]string{"_tenant": "t1", "category": "eng"}))
	require.NoError(t, bs.IndexDocument("2", "cooking pasta recipes", map[string]string{"_tenant": "t1", "category": "food"}))
	require.NoError(t, bs.IndexDocument("3", "golang distributed search", map[string]string{"_tenant": "t2", "category": "other"}))

	facets, err := bs.ComputeFacets(ctx, "golang", map[string]string{"_tenant": "t1"}, []string{"category"}, 100)
	require.NoError(t, err)
	require.Len(t, facets, 1)
	assert.Equal(t, map[string]int{"eng": 1}, facets[0].Values,
		"ComputeFacets must intersect textQuery with _tenant filter")
}

func TestTTLSweeperRespectsExplicitTTLOverDefaultTTL(t *testing.T) {
	eng, err := NewHybridEngine(t.TempDir(), 4<<20, 4, 2)
	require.NoError(t, err)
	defer eng.Close()

	ctx := context.Background()
	old := fmt.Sprintf("%d", time.Now().Add(-48*time.Hour).Unix())
	recent := fmt.Sprintf("%d", time.Now().Add(-1*time.Hour).Unix())

	// Doc 1: explicit _ttl=720h (not expired), crawled_at=48h ago -> must survive 24h defaultTTL.
	require.NoError(t, eng.Ingest(ctx, Document{
		ID: 1, Text: "keep me", Vector: []float32{1, 0, 0, 0},
		Metadata: map[string]string{"_ttl": "720h", "_ingest_time": recent, "crawled_at": old},
	}))
	// Doc 2: no explicit _ttl, crawled_at=48h ago -> must expire under 24h defaultTTL.
	require.NoError(t, eng.Ingest(ctx, Document{
		ID: 2, Text: "expire me", Vector: []float32{0, 1, 0, 0},
		Metadata: map[string]string{"crawled_at": old},
	}))

	swept := eng.SweepExpired(ctx, 24*time.Hour)
	assert.Equal(t, 1, swept)

	docs, err := eng.GetDocumentsByIDs(ctx, []uint32{1, 2})
	require.NoError(t, err)
	assert.Contains(t, docs, uint32(1))
	assert.NotContains(t, docs, uint32(2))
}

func TestSpellCheckerTenantIsolationAndUnicode(t *testing.T) {
	sc := NewSpellChecker()
	sc.AddTermsForTenant("tenant-a", "secretproject café")
	sc.AddTermsForTenant("tenant-b", "publicdoc")

	assert.Equal(t, "secretproject", sc.SuggestForTenant("tenant-a", "secretprojct"))
	assert.Equal(t, "", sc.SuggestForTenant("tenant-b", "secretprojct"),
		"tenant-b must not learn tenant-a vocabulary")
	assert.Equal(t, "café", sc.SuggestForTenant("tenant-a", "cafè"))
}

func TestConcurrentIngestBatchAtomicURLReplacement(t *testing.T) {
	eng, err := NewHybridEngine(t.TempDir(), 8<<20, 4, 2)
	require.NoError(t, err)
	defer eng.Close()

	ctx := context.Background()
	const writers = 8
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			id, err := eng.NextID()
			if err != nil {
				return
			}
			_ = eng.IngestBatch(ctx, map[string]string{"url": "https://example.com/doc"}, []Document{
				{
					ID:       id,
					Text:     fmt.Sprintf("version %d content", n),
					Vector:   []float32{1, 0, 0, 0},
					Metadata: map[string]string{"url": "https://example.com/doc"},
				},
			})
		}(w)
	}
	wg.Wait()

	ids, _, err := eng.BlugeStore.FilteredIDs(ctx, map[string]string{"url": "https://example.com/doc"}, -1)
	require.NoError(t, err)
	assert.Len(t, ids, 1, "concurrent atomic URL replacement must leave exactly 1 live document")
}
