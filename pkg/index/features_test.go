package index

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDocumentLevelACLFiltering(t *testing.T) {
	ctx := context.Background()
	eng, err := NewHybridEngine(t.TempDir(), 4<<20, 4, 2)
	require.NoError(t, err)
	defer eng.Close()

	// Doc 1: no _acl -> defaults to "*" (tenant-public)
	// Doc 2: restricted to user:alice and group:eng
	// Doc 3: restricted to user:bob only
	require.NoError(t, eng.IngestBatch(ctx, nil, []Document{
		{ID: 1, Text: "handbook policy", Vector: []float32{1, 0, 0, 0}, Metadata: map[string]string{TenantField: "acme"}},
		{ID: 2, Text: "handbook engineering secret", Vector: []float32{0.9, 0.1, 0, 0}, Metadata: map[string]string{TenantField: "acme", ACLField: "user:alice, group:eng"}},
		{ID: 3, Text: "handbook bob private", Vector: []float32{0.9, 0, 0.1, 0}, Metadata: map[string]string{TenantField: "acme", ACLField: "user:bob"}},
	}))

	ids := func(res []ScoredResult) []uint32 {
		out := make([]uint32, len(res))
		for i, r := range res {
			out[i] = r.ID
		}
		return out
	}

	// Alice (group:eng) sees public doc 1 + eng doc 2, NOT bob's doc 3.
	res, err := eng.HybridSearch(ctx, "handbook", []float32{1, 0, 0, 0}, map[string]string{
		TenantField: "acme",
		ACLField:    "*,user:alice,group:eng",
	}, 10)
	require.NoError(t, err)
	assert.ElementsMatch(t, []uint32{1, 2}, ids(res))

	// Bob (no eng group) sees public doc 1 + bob's doc 3, NOT doc 2.
	res, err = eng.HybridSearch(ctx, "handbook", []float32{1, 0, 0, 0}, map[string]string{
		TenantField: "acme",
		ACLField:    "*,user:bob",
	}, 10)
	require.NoError(t, err)
	assert.ElementsMatch(t, []uint32{1, 3}, ids(res))

	// Charlie (only public) sees only doc 1.
	res, err = eng.HybridSearch(ctx, "handbook", []float32{1, 0, 0, 0}, map[string]string{
		TenantField: "acme",
		ACLField:    "*,user:charlie",
	}, 10)
	require.NoError(t, err)
	assert.ElementsMatch(t, []uint32{1}, ids(res))

	// Admin (no _acl filter, only tenant filter) sees all 3 tenant docs.
	res, err = eng.HybridSearch(ctx, "handbook", []float32{1, 0, 0, 0}, map[string]string{
		TenantField: "acme",
	}, 10)
	require.NoError(t, err)
	assert.ElementsMatch(t, []uint32{1, 2, 3}, ids(res))
}

func TestFacetsHighlightAndSpellChecker(t *testing.T) {
	ctx := context.Background()
	bs, err := NewBlugeStore(t.TempDir())
	require.NoError(t, err)
	defer bs.Close()

	require.NoError(t, bs.IndexDocument("1", "golang search engine", map[string]string{"lang": "go", "cat": "infra"}))
	require.NoError(t, bs.IndexDocument("2", "golang vector database", map[string]string{"lang": "go", "cat": "db"}))
	require.NoError(t, bs.IndexDocument("3", "python machine learning", map[string]string{"lang": "py", "cat": "ml"}))

	// ComputeFacets with text query + filter must apply BOTH (regression check).
	facets, err := bs.ComputeFacets(ctx, "golang", map[string]string{"cat": "infra"}, []string{"lang", "cat"}, 100)
	require.NoError(t, err)
	require.Len(t, facets, 2)
	assert.Equal(t, map[string]int{"go": 1}, facets[0].Values)
	assert.Equal(t, map[string]int{"infra": 1}, facets[1].Values)

	// Highlight with Unicode / long no-space token must not panic and wraps standalone matches.
	snips := Highlight("https://example.com/very-long-unbroken-token-with-search-inside and İstanbul search", "search", HighlightConfig{
		MaxFragments: 2,
		FragmentSize: 120,
		PreTag:       "<mark>",
		PostTag:      "</mark>",
	})
	require.NotEmpty(t, snips)
	assert.Contains(t, snips[0], "<mark>search</mark>")

	// SpellChecker tenant isolation + Unicode edit distance.
	sc := NewSpellChecker()
	sc.AddTermsForTenant("t1", "kubernetes deployment")
	sc.AddTermsForTenant("t2", "postgresql database")
	assert.Equal(t, "kubernetes", sc.SuggestForTenant("t1", "kubernets"))
	assert.Equal(t, "", sc.SuggestForTenant("t2", "kubernets"))
}
