package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/efathom/yase/pkg/embedder"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type recordingIndexClient struct {
	ingestionv1.IndexServiceClient
	ingestCalls      int
	ingestBatchCalls int
	lastBatchReq     *ingestionv1.IndexIngestBatchRequest
}

func (r *recordingIndexClient) Ingest(_ context.Context, _ *ingestionv1.IngestRequest, _ ...grpc.CallOption) (*ingestionv1.IngestResponse, error) {
	r.ingestCalls++
	return &ingestionv1.IngestResponse{Ok: true, DocId: 1}, nil
}

func (r *recordingIndexClient) IngestBatch(_ context.Context, in *ingestionv1.IndexIngestBatchRequest, _ ...grpc.CallOption) (*ingestionv1.IndexIngestBatchResponse, error) {
	r.ingestBatchCalls++
	r.lastBatchReq = in
	ids := make([]uint32, len(in.Documents))
	for i := range in.Documents {
		ids[i] = uint32(i + 1)
	}
	return &ingestionv1.IndexIngestBatchResponse{Ok: true, Indexed: int32(len(ids)), DocIds: ids}, nil
}

func TestRemoteDocumentIngesterUsesSingleBatchRPCAndSyncFlag(t *testing.T) {
	rec := &recordingIndexClient{}
	h := NewHandler(stubDeleteSearcher{}, embedder.NewExternalEmbedder(4)).
		WithIngester(&RemoteDocumentIngester{Client: rec})

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	body, err := json.Marshal(map[string]any{
		"documents": []map[string]any{
			{"text": "a", "vector": []float32{1, 0, 0, 0}},
			{"text": "b", "vector": []float32{0, 1, 0, 0}},
			{"text": "c", "vector": []float32{0, 0, 1, 0}},
		},
	})
	require.NoError(t, err)

	// Query param ?sync=true forwards Sync=true in a single IngestBatch RPC.
	req := httptest.NewRequest("POST", "/v1/collections/products/documents?sync=true", bytes.NewReader(body))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, 0, rec.ingestCalls)
	assert.Equal(t, 1, rec.ingestBatchCalls)
	require.NotNil(t, rec.lastBatchReq)
	assert.Equal(t, "products", rec.lastBatchReq.CollectionId)
	assert.True(t, rec.lastBatchReq.Sync)
	assert.Len(t, rec.lastBatchReq.Documents, 3)

	// JSON body {"sync": true} also sets Sync=true.
	body2, err := json.Marshal(map[string]any{
		"sync":   true,
		"text":   "single",
		"vector": []float32{0, 0, 0, 1},
	})
	require.NoError(t, err)
	req2 := httptest.NewRequest("POST", "/v1/documents", bytes.NewReader(body2))
	w2 := httptest.NewRecorder()
	mux.ServeHTTP(w2, req2)

	require.Equal(t, http.StatusOK, w2.Code, w2.Body.String())
	assert.Equal(t, 2, rec.ingestBatchCalls)
	assert.True(t, rec.lastBatchReq.Sync)
	assert.Len(t, rec.lastBatchReq.Documents, 1)
}
