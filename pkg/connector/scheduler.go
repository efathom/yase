package connector

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
)

// RecordSink receives records from connectors for further processing.
type RecordSink func(ctx context.Context, records <-chan Record, errors <-chan error) error

// Scheduler manages periodic sync jobs for connectors.
// Each job runs on a cron schedule, tracks state for incremental sync,
// and feeds records into a RecordSink (typically the connector-to-pipeline bridge).
type Scheduler struct {
	registry    *Registry
	stateStore  StateStore
	sink        RecordSink
	cron        *cron.Cron
	jobs        map[string]*SyncJob
	cronIDs     map[string]cron.EntryID
	cancelFuncs map[string]context.CancelFunc
	mu          sync.RWMutex
	wg          sync.WaitGroup // tracks in-flight executeJob goroutines
	stopCtx     context.Context
	stopCancel  context.CancelFunc
	stopped     bool
}

// NewScheduler creates a connector sync scheduler.
func NewScheduler(registry *Registry, stateStore StateStore, sink RecordSink) *Scheduler {
	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &Scheduler{
		registry:    registry,
		stateStore:  stateStore,
		sink:        sink,
		cron:        cron.New(),
		jobs:        make(map[string]*SyncJob),
		cronIDs:     make(map[string]cron.EntryID),
		cancelFuncs: make(map[string]context.CancelFunc),
		stopCtx:     stopCtx,
		stopCancel:  stopCancel,
	}
}

// Add registers a sync job with the scheduler. If the job has a cron schedule,
// it will be executed automatically. CDC/streaming jobs (empty schedule) run continuously.
func (s *Scheduler) Add(job *SyncJob) error {
	if job.State == nil {
		state, err := s.stateStore.LoadState(context.Background(), job.ID)
		if err == nil {
			job.State = state
		} else {
			job.State = NewSyncState()
		}
	}

	s.mu.Lock()
	if oldCronID, ok := s.cronIDs[job.ID]; ok {
		s.cron.Remove(oldCronID)
		delete(s.cronIDs, job.ID)
	}
	if job.Schedule != "" {
		jobID := job.ID
		id, err := s.cron.AddFunc(job.Schedule, func() {
			s.launchJob(jobID)
		})
		if err != nil {
			s.mu.Unlock()
			return err
		}
		s.cronIDs[job.ID] = id
	}
	s.jobs[job.ID] = job
	snap := *job
	snap.State = job.State.Clone()
	s.mu.Unlock()

	// Persist job outside s.mu
	_ = s.stateStore.SaveJob(context.Background(), &snap)

	return nil
}

// ErrJobRunning is returned when Trigger is called for a job already running.
var ErrJobRunning = fmt.Errorf("job is already running")

// Trigger manually starts a sync job immediately.
func (s *Scheduler) Trigger(jobID string) error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return fmt.Errorf("scheduler is stopped")
	}
	job, ok := s.jobs[jobID]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("job %q not found", jobID)
	}
	if job.Status == JobRunning {
		s.mu.Unlock()
		return ErrJobRunning
	}
	job.Status = JobRunning
	job.LastError = ""
	job.RecordsRead = 0
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runStartedJob(jobID)
	return nil
}

// launchJob atomically claims a non-running job and starts it on a tracked goroutine.
func (s *Scheduler) launchJob(jobID string) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	job, ok := s.jobs[jobID]
	if !ok || job.Status == JobRunning {
		s.mu.Unlock()
		return
	}
	job.Status = JobRunning
	job.LastError = ""
	job.RecordsRead = 0
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runStartedJob(jobID)
}

// Remove stops and removes a sync job.
func (s *Scheduler) Remove(jobID string) error {
	s.mu.Lock()
	if cronID, ok := s.cronIDs[jobID]; ok {
		s.cron.Remove(cronID)
		delete(s.cronIDs, jobID)
	}
	if cancel, ok := s.cancelFuncs[jobID]; ok {
		cancel()
		delete(s.cancelFuncs, jobID)
	}
	delete(s.jobs, jobID)
	s.mu.Unlock()

	return s.stateStore.DeleteJob(context.Background(), jobID)
}

// Status returns a snapshot of the current state of a sync job.
func (s *Scheduler) Status(jobID string) (*SyncJob, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[jobID]
	if !ok {
		return nil, nil
	}
	cp := *job
	cp.State = job.State.Clone()
	return &cp, nil
}

// ListJobs returns snapshots of all registered sync jobs.
func (s *Scheduler) ListJobs() []SyncJob {
	s.mu.RLock()
	defer s.mu.RUnlock()
	jobs := make([]SyncJob, 0, len(s.jobs))
	for _, j := range s.jobs {
		cp := *j
		cp.State = j.State.Clone()
		jobs = append(jobs, cp)
	}
	return jobs
}

// Start begins the cron scheduler. Call after adding all jobs.
func (s *Scheduler) Start(ctx context.Context) error {
	s.cron.Start()

	// Start CDC/streaming jobs (empty schedule) immediately
	s.mu.RLock()
	var streamingIDs []string
	for id, job := range s.jobs {
		if job.Schedule == "" {
			streamingIDs = append(streamingIDs, id)
		}
	}
	s.mu.RUnlock()
	for _, id := range streamingIDs {
		s.launchJob(id)
	}

	<-ctx.Done()
	s.Stop()
	return nil
}

// Stop shuts down the cron scheduler, cancels running jobs, and waits for
// in-flight jobs to finish before returning. Safe to call multiple times.
func (s *Scheduler) Stop() {
	s.mu.Lock()
	s.stopped = true
	s.stopCancel()
	for _, cancel := range s.cancelFuncs {
		cancel()
	}
	s.mu.Unlock()

	ctx := s.cron.Stop()
	<-ctx.Done()

	// Wait for in-flight jobs to unwind (with panic recovery + cleanup).
	s.wg.Wait()
}

func (s *Scheduler) runStartedJob(jobID string) {
	defer s.wg.Done()

	s.mu.RLock()
	job, ok := s.jobs[jobID]
	if !ok {
		s.mu.RUnlock()
		return
	}
	cfg := job.ConnectorCfg
	streams := append([]ConfiguredStream(nil), job.Streams...)
	collectionID := job.CollectionID
	mode := job.Mode
	// Clone state so a failed sink never advances the durable in-memory cursor.
	runState := job.State.Clone()
	s.mu.RUnlock()

	defer func() {
		if r := recover(); r != nil {
			SyncStatus.WithLabelValues(jobID).Set(2) // failed
			RecordsErrorsTotal.WithLabelValues(jobID, "all").Inc()
			slog.Error("connector: job panic recovered", "job_id", jobID, "panic", r)
			s.mu.Lock()
			if j, ok := s.jobs[jobID]; ok {
				j.Status = JobFailed
				j.LastError = fmt.Sprintf("panic: %v", r)
				j.LastSyncAt = time.Now()
			}
			s.mu.Unlock()
		}
	}()

	slog.Info("connector: starting sync job", "job_id", jobID, "type", cfg.Type, "mode", mode)
	startTime := time.Now()
	SyncStatus.WithLabelValues(jobID).Set(1) // running

	ctx, cancel := context.WithCancel(s.stopCtx)
	defer cancel()

	// Store cancel func for graceful shutdown / Remove
	s.mu.Lock()
	if _, stillExists := s.jobs[jobID]; !stillExists {
		s.mu.Unlock()
		return
	}
	s.cancelFuncs[jobID] = cancel
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.cancelFuncs, jobID)
		s.mu.Unlock()
	}()

	// Create connector
	conn, err := s.registry.Create(cfg)
	if err != nil {
		s.failJob(jobID, fmt.Errorf("create connector: %w", err))
		return
	}
	defer conn.Close()

	// Validate connectivity
	if err := conn.Validate(ctx); err != nil {
		s.failJob(jobID, fmt.Errorf("validate: %w", err))
		return
	}

	// Read records into cloned runState
	records, errs := conn.Read(ctx, streams, runState)

	// Count records and inject collection ID as they flow through
	countedRecords := make(chan Record, 100)
	go func() {
		defer close(countedRecords)
		for r := range records {
			if collectionID != "" {
				meta := make(map[string]string, len(r.Metadata)+1)
				for k, v := range r.Metadata {
					meta[k] = v
				}
				meta["_collection_id"] = collectionID
				r.Metadata = meta
			}
			s.mu.Lock()
			if j, ok := s.jobs[jobID]; ok {
				j.RecordsRead++
			}
			s.mu.Unlock()
			select {
			case countedRecords <- r:
			case <-ctx.Done():
				return
			}
		}
	}()

	// Process through sink
	if err := s.sink(ctx, countedRecords, errs); err != nil {
		s.failJob(jobID, fmt.Errorf("sink: %w", err))
		return
	}

	// Sink succeeded — persist state and commit runState in memory.
	if err := s.stateStore.SaveState(ctx, jobID, runState); err != nil {
		slog.Error("connector: failed to save state", "job_id", jobID, "error", err)
	}

	elapsed := time.Since(startTime)
	var snap *SyncJob
	var recordsRead int64
	s.mu.Lock()
	if j, ok := s.jobs[jobID]; ok {
		j.State = runState
		j.Status = JobCompleted
		j.LastSyncAt = time.Now()
		recordsRead = j.RecordsRead
		cp := *j
		cp.State = j.State.Clone()
		snap = &cp
	}
	s.mu.Unlock()

	if snap != nil {
		_ = s.stateStore.SaveJob(ctx, snap)
	}

	SyncDuration.WithLabelValues(jobID, string(mode)).Observe(elapsed.Seconds())
	SyncStatus.WithLabelValues(jobID).Set(3) // completed
	LastSyncTimestamp.WithLabelValues(jobID).SetToCurrentTime()
	RecordsReadTotal.WithLabelValues(jobID, "all").Add(float64(recordsRead))
	slog.Info("connector: job completed", "job_id", jobID, "records", recordsRead, "duration", elapsed)
}

func (s *Scheduler) failJob(jobID string, err error) {
	SyncStatus.WithLabelValues(jobID).Set(2) // failed
	RecordsErrorsTotal.WithLabelValues(jobID, "all").Inc()
	slog.Error("connector: job failed", "job_id", jobID, "error", err)

	var snap *SyncJob
	s.mu.Lock()
	if j, ok := s.jobs[jobID]; ok {
		j.Status = JobFailed
		j.LastError = err.Error()
		j.LastSyncAt = time.Now()
		cp := *j
		cp.State = j.State.Clone()
		snap = &cp
	}
	s.mu.Unlock()

	if snap != nil {
		_ = s.stateStore.SaveJob(context.Background(), snap)
	}
}
