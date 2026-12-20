package index

import (
	"context"
	"os"
	"testing"

	"github.com/efathom/yase/pkg/hnsw"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func walTestCfg(dir string) EngineConfig {
	return EngineConfig{
		Dir:          dir,
		ArenaSize:    8 << 20,
		HNSW:         hnsw.DefaultConfig(4),
		CentroidRate: 2,
	}
}

// simulateCrash releases OS resources without writing a final snapshot,
// mimicking SIGKILL / power loss after WAL writes.
func simulateCrash(t *testing.T, he *HybridEngine) {
	t.Helper()
	he.writeMu.Lock()
	he.store = nil
	he.writeMu.Unlock()
	require.NoError(t, he.Close())
}

func TestVectorWALCrashRecoveryExternalVectors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	he, err := OpenHybridEngine(walTestCfg(dir))
	require.NoError(t, err)

	// Ingest external vectors with WAL fsync (NO Checkpoint call).
	docs := []Document{
		{ID: 1, Text: "doc one", Vector: []float32{1, 0, 0, 0}},
		{ID: 2, Text: "doc two", Vector: []float32{0, 1, 0, 0}},
		{ID: 3, Text: "doc three", Vector: []float32{0, 0, 1, 0}},
	}
	require.NoError(t, he.IngestBatchSync(ctx, nil, docs))

	// Delete doc 2 without checkpointing.
	deleted, err := he.Delete(ctx, []uint32{2}, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, deleted)
	require.NoError(t, he.SyncWAL())

	// Simulate an abrupt crash before any Checkpoint() runs.
	simulateCrash(t, he)

	// Reopen and reconcile with nil embedder (as an "external" collection does).
	he2, err := OpenHybridEngine(walTestCfg(dir))
	require.NoError(t, err)
	defer he2.Close()

	assert.Equal(t, 2, he2.WALReplayed())
	st, err := he2.Reconcile(ctx, nil, 64)
	require.NoError(t, err)
	assert.Equal(t, 2, st.Documents)
	assert.Zero(t, st.MissingVectors)
	assert.Zero(t, st.DroppedVectors)
	assert.Equal(t, 2, he2.DocCount())

	// Deleted doc 2 stays deleted; docs 1 & 3 are searchable by pure vector.
	_, has2 := he2.VectorOffset(2)
	assert.False(t, has2)

	res, err := he2.HybridSearch(ctx, "", []float32{0, 0, 1, 0}, nil, 1)
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, uint32(3), res[0].ID)

	// NextID resumes past all WAL-recovered IDs.
	nextID, err := he2.NextID()
	require.NoError(t, err)
	assert.GreaterOrEqual(t, nextID, uint32(4))
}

func TestVectorWALTornTailTruncatedCleanly(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	he, err := OpenHybridEngine(walTestCfg(dir))
	require.NoError(t, err)
	gen := he.store.gen
	walPath := he.store.walPath(gen)

	require.NoError(t, he.IngestBatchSync(ctx, nil, []Document{
		{ID: 10, Text: "survives", Vector: []float32{1, 0, 0, 0}},
	}))
	simulateCrash(t, he)

	// Append a torn/corrupted tail record to simulate power loss mid-write.
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = f.Write([]byte{'Y', 'W', 'A', 'L', 1, 0x20, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef, 1, 2, 3})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	he2, err := OpenHybridEngine(walTestCfg(dir))
	require.NoError(t, err)
	defer he2.Close()

	assert.Equal(t, 1, he2.WALReplayed())
	st, err := he2.Reconcile(ctx, nil, 64)
	require.NoError(t, err)
	assert.Equal(t, 1, st.Documents)
	assert.Zero(t, st.MissingVectors)

	res, err := he2.HybridSearch(ctx, "", []float32{1, 0, 0, 0}, nil, 1)
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, uint32(10), res[0].ID)
}

func TestVectorWALTruncatedOnCheckpointAndRolledOnCompact(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	he, err := OpenHybridEngine(walTestCfg(dir))
	require.NoError(t, err)
	gen1 := he.store.gen
	wal1 := he.store.walPath(gen1)

	require.NoError(t, he.IngestBatchSync(ctx, nil, []Document{
		{ID: 1, Text: "one", Vector: []float32{1, 0, 0, 0}},
		{ID: 2, Text: "two", Vector: []float32{0, 1, 0, 0}},
	}))
	info, err := os.Stat(wal1)
	require.NoError(t, err)
	assert.Greater(t, info.Size(), int64(0))

	// Checkpoint must truncate the WAL to 0 bytes.
	require.NoError(t, he.Checkpoint())
	info, err = os.Stat(wal1)
	require.NoError(t, err)
	assert.Equal(t, int64(0), info.Size())

	// Compact rolls to a new generation with a fresh WAL that also survives crashes.
	_, err = he.Delete(ctx, []uint32{1}, nil)
	require.NoError(t, err)
	require.NoError(t, he.Compact())
	assert.Equal(t, gen1+1, he.store.gen)

	require.NoError(t, he.IngestBatchSync(ctx, nil, []Document{
		{ID: 3, Text: "post-compact", Vector: []float32{0, 0, 1, 0}},
	}))
	simulateCrash(t, he)

	he2, err := OpenHybridEngine(walTestCfg(dir))
	require.NoError(t, err)
	defer he2.Close()

	assert.Equal(t, 1, he2.WALReplayed())
	st, err := he2.Reconcile(ctx, nil, 64)
	require.NoError(t, err)
	assert.Equal(t, 2, st.Documents)
	assert.Zero(t, st.MissingVectors)
	assert.Equal(t, 2, he2.DocCount())
}
