package indexsvc

import (
	"context"
	"testing"

	"github.com/efathom/yase/pkg/collection"
	"github.com/efathom/yase/pkg/config"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIndexServiceIngestBatch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := collection.NewFileStore(dir)
	require.NoError(t, err)

	mgr := collection.NewManager(store, dir, &config.Config{
		Embedder: config.EmbedderConfig{Provider: "mock", Dimension: 4},
	}, nil)
	require.NoError(t, mgr.RestoreAll(ctx))
	defer mgr.Close()

	_, err = mgr.Create(ctx, "tenant-a", "ext4", "Ext 4", collection.CollectionConfig{
		VecDim:   4,
		Embedder: &collection.EmbedderRef{Provider: "external"},
	})
	require.NoError(t, err)

	srv := NewCollectionServer(mgr)

	// 1. Atomic batch ingest with sync=true into an external collection.
	resp, err := srv.IngestBatch(ctx, &ingestionv1.IndexIngestBatchRequest{
		CollectionId: "ext4",
		CallerTenant: "tenant-a",
		Sync:         true,
		Documents: []*ingestionv1.IndexIngestItem{
			{AssignId: true, Text: "first", Vector: []float32{1, 0, 0, 0}},
			{DocId: 50, Text: "second", Vector: []float32{0, 1, 0, 0}},
		},
	})
	require.NoError(t, err)
	assert.True(t, resp.Ok)
	assert.Equal(t, int32(2), resp.Indexed)
	require.Len(t, resp.DocIds, 2)
	assert.Equal(t, uint32(50), resp.DocIds[1])

	// 2. Missing vector on external collection fails entire batch with InvalidArgument.
	_, err = srv.IngestBatch(ctx, &ingestionv1.IndexIngestBatchRequest{
		CollectionId: "ext4",
		CallerTenant: "tenant-a",
		Documents: []*ingestionv1.IndexIngestItem{
			{AssignId: true, Text: "valid", Vector: []float32{0, 0, 1, 0}},
			{AssignId: true, Text: "missing vector"},
		},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 3. Managed collection batch auto-embeds missing vectors in one EmbedBatch call.
	mResp, err := srv.IngestBatch(ctx, &ingestionv1.IndexIngestBatchRequest{
		CollectionId: collection.DefaultCollectionID,
		CallerTenant: "tenant-a",
		Documents: []*ingestionv1.IndexIngestItem{
			{DocId: 100, Text: "auto embedded one"},
			{DocId: 101, Text: "precomputed two", Vector: []float32{0, 0, 0, 1}},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(2), mResp.Indexed)

	// 4. Cross-tenant overwrite on any doc in batch rejects the whole batch (no partial writes).
	_, err = srv.IngestBatch(ctx, &ingestionv1.IndexIngestBatchRequest{
		CollectionId: collection.DefaultCollectionID,
		CallerTenant: "tenant-b",
		Documents: []*ingestionv1.IndexIngestItem{
			{DocId: 200, Text: "new b doc", Vector: []float32{1, 0, 0, 0}},
			{DocId: 100, Text: "hijack a doc", Vector: []float32{0, 1, 0, 0}},
		},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Verify doc 200 was NOT partially written.
	engDef, err := mgr.GetEngine(collection.DefaultCollectionID)
	require.NoError(t, err)
	_, has200 := engDef.VectorOffset(200)
	assert.False(t, has200)
}
