package glue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/efathom/yase/pkg/collection"
	"github.com/efathom/yase/pkg/config"
	"github.com/efathom/yase/pkg/connector"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type stubProducer struct {
	produced []*ingestionv1.CrawlRecord
	err      error
}

func (s *stubProducer) Produce(_ context.Context, r *ingestionv1.CrawlRecord) error {
	if s.err != nil {
		return s.err
	}
	s.produced = append(s.produced, r)
	return nil
}

func TestConnectorBridgeImmutabilityTimestampAndDelete(t *testing.T) {
	ctx := context.Background()
	prod := &stubProducer{}
	bridge := NewConnectorBridgeWithProducer(prod)

	origMeta := map[string]string{"_collection_id": "ext", "source": "jira"}
	recs := make(chan connector.Record, 2)
	errs := make(chan error, 1)

	recs <- connector.Record{
		ID:         "BUG-1",
		StreamName: "issues",
		Action:     connector.Upsert,
		URL:        "https://jira.test/BUG-1",
		Content:    []byte("login bug"),
		Metadata:   origMeta,
		// EmittedAt deliberately zero to verify time.Now() fallback
	}
	recs <- connector.Record{
		ID:         "BUG-1",
		StreamName: "issues",
		Action:     connector.Delete,
		URL:        "https://jira.test/BUG-1",
		Metadata:   map[string]string{"_collection_id": "ext"},
		EmittedAt:  time.Unix(1700000000, 0),
	}
	close(recs)
	close(errs)

	require.NoError(t, bridge.Sink()(ctx, recs, errs))
	require.Len(t, prod.produced, 2)

	// Caller's original metadata map must NOT be mutated.
	_, mutated := origMeta["_connector_stream"]
	assert.False(t, mutated)

	// Zero EmittedAt must fall back to current unix timestamp (> 0), not -62135596800.
	assert.Greater(t, prod.produced[0].CrawledAtUnix, int64(1700000000))
	assert.Equal(t, "ext", prod.produced[0].CollectionId)

	// Delete record carries _action=delete tombstone.
	assert.Equal(t, "delete", prod.produced[1].Metadata["_action"])

	// Verify PipelineHandler actually deletes the document on _action=delete.
	dir := t.TempDir()
	store, err := collection.NewFileStore(dir)
	require.NoError(t, err)
	mgr := collection.NewManager(store, dir, &config.Config{
		Embedder: config.EmbedderConfig{Provider: "mock", Dimension: 4},
	}, nil)
	require.NoError(t, mgr.RestoreAll(ctx))
	defer mgr.Close()
	_, err = mgr.Create(ctx, "", "ext", "Ext", collection.CollectionConfig{
		VecDim:   4,
		Embedder: &collection.EmbedderRef{Provider: "external"},
	})
	require.NoError(t, err)

	ph := NewCollectionPipelineHandler(mgr, nil, 0.75)
	prod.produced[0].Vector = []float32{1, 0, 0, 0}

	b0, _ := proto.Marshal(prod.produced[0])
	require.NoError(t, ph.Handle(ctx, kafka.Message{Value: b0}))
	eng, err := mgr.GetEngine("ext")
	require.NoError(t, err)
	assert.Equal(t, 1, eng.DocCount())

	b1, _ := proto.Marshal(prod.produced[1])
	require.NoError(t, ph.Handle(ctx, kafka.Message{Value: b1}))
	assert.Equal(t, 0, eng.DocCount())

	// Connector error channel surfaces error from Sink.
	recs2 := make(chan connector.Record)
	errs2 := make(chan error, 1)
	errs2 <- errors.New("upstream 500")
	close(recs2)
	close(errs2)
	assert.ErrorContains(t, bridge.Sink()(ctx, recs2, errs2), "upstream 500")
}
