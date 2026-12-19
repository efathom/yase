package connector

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileStateStoreRejectsPathTraversal(t *testing.T) {
	store, err := NewFileStateStore(t.TempDir())
	require.NoError(t, err)

	ctx := context.Background()
	for _, bad := range []string{"../escape", "a/b", "..", ".hidden"} {
		assert.Error(t, store.SaveState(ctx, bad, NewSyncState()), "SaveState should reject %q", bad)
		_, err := store.LoadState(ctx, bad)
		assert.Error(t, err, "LoadState should reject %q", bad)
		assert.Error(t, store.SaveJob(ctx, &SyncJob{ID: bad}), "SaveJob should reject %q", bad)
		assert.Error(t, store.DeleteJob(ctx, bad), "DeleteJob should reject %q", bad)
	}
}

func TestRedactConfigHandlesAccessKeyAndNestedSecrets(t *testing.T) {
	cfg := map[string]interface{}{
		"access_key": "AKIA123",
		"nested": map[string]interface{}{
			"secret_key": "top-secret",
			"safe":       "ok",
		},
	}
	redacted := redactConfig(cfg)
	assert.Equal(t, "[REDACTED]", redacted["access_key"])
	nested := redacted["nested"].(map[string]interface{})
	assert.Equal(t, "[REDACTED]", nested["secret_key"])
	assert.Equal(t, "ok", nested["safe"])
}

func TestSyncStateNilSafeAndClone(t *testing.T) {
	var nilState *SyncState
	assert.NotPanics(t, func() {
		nilState.SetStreamState("s", json.RawMessage(`{"x":1}`))
	})
	s := NewSyncState()
	s.SetStreamState("s", json.RawMessage(`{"x":1}`))
	cp := s.Clone()
	cp.SetStreamState("s", json.RawMessage(`{"x":2}`))
	assert.Equal(t, `{"x":1}`, string(s.GetStreamState("s")))
}

type failingSinkConnector struct{}

func (failingSinkConnector) ID() string                     { return "test" }
func (failingSinkConnector) DisplayName() string            { return "test" }
func (failingSinkConnector) Spec() *ConnectorSpec           { return &ConnectorSpec{} }
func (failingSinkConnector) Validate(context.Context) error { return nil }
func (failingSinkConnector) Discover(context.Context) (*Catalog, error) {
	return &Catalog{}, nil
}
func (failingSinkConnector) Read(ctx context.Context, _ []ConfiguredStream, state *SyncState) (<-chan Record, <-chan error) {
	recs := make(chan Record, 1)
	errs := make(chan error, 1)
	go func() {
		defer close(recs)
		defer close(errs)
		SendRecord(ctx, recs, Record{ID: "1", Content: []byte("doc")})
		state.SetStreamState("s", json.RawMessage(`{"cursor":"advanced"}`))
	}()
	return recs, errs
}
func (failingSinkConnector) Close() error { return nil }

func TestSchedulerDoesNotAdvanceStateOnSinkFailure(t *testing.T) {
	reg := NewRegistry()
	reg.Register("mock-fail", func(ConnectorConfig) (Connector, error) {
		return failingSinkConnector{}, nil
	})
	store, err := NewFileStateStore(t.TempDir())
	require.NoError(t, err)

	sinkDone := make(chan struct{})
	sched := NewScheduler(reg, store, func(ctx context.Context, records <-chan Record, errs <-chan error) error {
		defer close(sinkDone)
		for range records {
		}
		for range errs {
		}
		return errors.New("kafka unavailable")
	})

	initial := NewSyncState()
	initial.SetStreamState("s", json.RawMessage(`{"cursor":"initial"}`))
	require.NoError(t, sched.Add(&SyncJob{
		ID:           "job-1",
		ConnectorCfg: ConnectorConfig{Type: "mock-fail"},
		Streams:      []ConfiguredStream{{Name: "s", SyncMode: Incremental}},
		State:        initial,
	}))
	require.NoError(t, sched.Trigger("job-1"))
	<-sinkDone
	sched.Stop()

	st, err := sched.Status("job-1")
	require.NoError(t, err)
	assert.Equal(t, JobFailed, st.Status)
	assert.Equal(t, `{"cursor":"initial"}`, string(st.State.GetStreamState("s")),
		"failed sink must not advance in-memory job.State cursor")
}
