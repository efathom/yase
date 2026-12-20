package indexsvc

import (
	"context"
	"math"
	"testing"

	"github.com/efathom/yase/pkg/collection"
	"github.com/efathom/yase/pkg/config"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIndexServiceExternalEmbeddingsAndQueryVectors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := collection.NewFileStore(dir)
	require.NoError(t, err)

	mgr := collection.NewManager(store, dir, &config.Config{
		Embedder: config.EmbedderConfig{Provider: "external", Dimension: 4},
	}, nil)
	require.NoError(t, mgr.RestoreAll(ctx))
	defer mgr.Close()

	_, err = mgr.Create(ctx, "tenant-a", "ext6", "Ext 6", collection.CollectionConfig{
		VecDim:   6,
		Embedder: &collection.EmbedderRef{Provider: "external"},
	})
	require.NoError(t, err)

	srv := NewCollectionServer(mgr)

	// Auto-assigned ID ingest with CallerTenant into _default.
	resp, err := srv.Ingest(ctx, &ingestionv1.IngestRequest{
		AssignId:     true,
		Text:         "doc in default",
		Vector:       []float32{1, 0, 0, 0},
		CallerTenant: "tenant-a",
	})
	require.NoError(t, err)
	assert.True(t, resp.Ok)

	// Missing vector on external collection -> InvalidArgument.
	_, err = srv.Ingest(ctx, &ingestionv1.IngestRequest{
		AssignId:     true,
		Text:         "no vector",
		CollectionId: "ext6",
		CallerTenant: "tenant-a",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// NaN vector -> InvalidArgument.
	_, err = srv.Ingest(ctx, &ingestionv1.IngestRequest{
		AssignId:     true,
		Vector:       []float32{float32(math.NaN()), 0, 0, 0, 0, 0},
		CollectionId: "ext6",
		CallerTenant: "tenant-a",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Cross-tenant overwrite on explicit doc_id -> PermissionDenied.
	_, err = srv.Ingest(ctx, &ingestionv1.IngestRequest{
		DocId:        resp.DocId,
		Vector:       []float32{0, 1, 0, 0},
		CallerTenant: "tenant-b",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Ingest into ext6.
	_, err = srv.Ingest(ctx, &ingestionv1.IngestRequest{
		AssignId:     true,
		Text:         "doc in ext6",
		Vector:       []float32{0, 0, 1, 0, 0, 0},
		CollectionId: "ext6",
		CallerTenant: "tenant-a",
	})
	require.NoError(t, err)

	// Cross-collection search with per-collection query_vectors map.
	searchResp, err := srv.Search(ctx, &ingestionv1.SearchRequest{
		CollectionIds:   []string{"_default", "ext6"},
		CrossCollection: true,
		CallerTenant:    "tenant-a",
		QueryVectors: map[string]*ingestionv1.FloatVector{
			"_default": {Values: []float32{1, 0, 0, 0}},
			"ext6":     {Values: []float32{0, 0, 1, 0, 0, 0}},
		},
		TopK: 10,
	})
	require.NoError(t, err)
	seen := map[string]bool{}
	for _, r := range searchResp.Results {
		seen[r.CollectionId] = true
	}
	assert.True(t, seen["_default"])
	assert.True(t, seen["ext6"])
}
