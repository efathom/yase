package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync"

	"github.com/efathom/yase/internal/idempotency"
	"github.com/efathom/yase/internal/worker"
	"github.com/efathom/yase/pkg/auth"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IngestionHandler implements the gRPC IngestionServiceServer.
type IngestionHandler struct {
	ingestionv1.UnimplementedIngestionServiceServer
	pool  *worker.Pool
	idemp *idempotency.Manager
}

// NewIngestionHandler creates an ingestion handler backed by a worker pool
// and an optional idempotency manager (nil disables idempotency).
func NewIngestionHandler(pool *worker.Pool, idemp *idempotency.Manager) *IngestionHandler {
	return &IngestionHandler{
		pool:  pool,
		idemp: idemp,
	}
}

// checkIngestAuth enforces the "ingest" scope when authentication is active
// and returns the AuthContext (nil when auth is disabled).
func checkIngestAuth(ctx context.Context) (*auth.AuthContext, error) {
	ac := auth.FromContext(ctx)
	if ac != nil && !ac.HasScope("ingest") {
		return nil, status.Error(codes.PermissionDenied, "insufficient permissions: ingest scope required")
	}
	return ac, nil
}

// stampTenant overwrites _tenant metadata from the authenticated caller so
// callers cannot spoof another tenant's documents.
func stampTenant(ac *auth.AuthContext, record *ingestionv1.CrawlRecord) {
	if record == nil || ac == nil || ac.TenantID == "" {
		return
	}
	record.Metadata = auth.InjectTenantMetadata(ac, record.Metadata)
}

// IngestBatch processes a batch of CrawlRecords as a unary RPC.
func (h *IngestionHandler) IngestBatch(ctx context.Context, req *ingestionv1.BatchIngestRequest) (*ingestionv1.BatchIngestResponse, error) {
	ac, err := checkIngestAuth(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil || len(req.Records) == 0 {
		return &ingestionv1.BatchIngestResponse{ProcessedCount: 0, Status: "EMPTY"}, nil
	}

	// Idempotency check
	var idemKey string
	if h.idemp != nil {
		key, dup, err := h.idemp.CheckAndLock(ctx)
		if err != nil {
			return nil, err
		}
		if dup {
			// Replay the original processed count from the completion marker.
			count := int32(0)
			if result, err := h.idemp.GetResult(ctx, key); err == nil && result != "" {
				if c, perr := strconv.Atoi(result); perr == nil {
					count = int32(c)
				}
			}
			return &ingestionv1.BatchIngestResponse{
				ProcessedCount: count,
				Status:         "DUPLICATE",
			}, nil
		}
		idemKey = key
	}

	ackCh := make(chan worker.Ack, len(req.Records))
	done := make(chan struct{})
	defer close(done)

	var submitted int
	for _, record := range req.Records {
		stampTenant(ac, record)
		if err := h.pool.SubmitWithDone(ctx, record, ackCh, done); err != nil {
			// Release the idempotency lock so the client can retry.
			if h.idemp != nil {
				h.idemp.Release(ctx, idemKey)
			}
			return &ingestionv1.BatchIngestResponse{
				ProcessedCount: int32(submitted),
				Status:         "PARTIAL",
			}, status.Errorf(codes.DeadlineExceeded, "context expired after %d records: %v", submitted, err)
		}
		submitted++
	}

	// Wait for durable Kafka produce acks before marking idempotency DONE so
	// broker errors are never silently acknowledged as SUCCESS.
	var succeeded int32
	var produceErr error
	for i := 0; i < submitted; i++ {
		select {
		case <-ctx.Done():
			if h.idemp != nil {
				h.idemp.Release(ctx, idemKey)
			}
			return &ingestionv1.BatchIngestResponse{
				ProcessedCount: succeeded,
				Status:         "PARTIAL",
			}, status.Errorf(codes.DeadlineExceeded, "context expired waiting for acks (%d/%d): %v", succeeded, submitted, ctx.Err())
		case ack := <-ackCh:
			if ack.Err != nil {
				if produceErr == nil {
					produceErr = ack.Err
				}
			} else {
				succeeded++
			}
		}
	}

	if produceErr != nil {
		if h.idemp != nil {
			h.idemp.Release(ctx, idemKey)
		}
		return &ingestionv1.BatchIngestResponse{
			ProcessedCount: succeeded,
			Status:         "PARTIAL",
		}, status.Errorf(codes.Unavailable, "broker produce failed (%d/%d succeeded): %v", succeeded, submitted, produceErr)
	}

	// Mark complete so late retries are deduplicated with the result.
	if h.idemp != nil {
		h.idemp.Complete(ctx, idemKey, fmt.Sprintf("%d", succeeded))
	}

	return &ingestionv1.BatchIngestResponse{
		ProcessedCount: succeeded,
		Status:         "SUCCESS",
	}, nil
}

// IngestStream handles bidirectional streaming ingestion.
// A dedicated sender goroutine writes acks back to the client,
// ensuring thread-safe access to stream.Send.
func (h *IngestionHandler) IngestStream(stream grpc.BidiStreamingServer[ingestionv1.StreamIngestRequest, ingestionv1.StreamIngestResponse]) error {
	ac, err := checkIngestAuth(stream.Context())
	if err != nil {
		return err
	}

	ackCh := make(chan worker.Ack, 100)

	// done is closed on termination so workers unblock immediately rather than
	// deadlocking on ackCh. On clean EOF, we wait for all in-flight acks first.
	done := make(chan struct{})
	var doneOnce sync.Once
	stop := func() { doneOnce.Do(func() { close(done) }) }

	var inFlight sync.WaitGroup

	// Sender goroutine: sole writer to stream.Send
	senderErr := make(chan error, 1)
	senderDone := make(chan struct{})
	go func() {
		defer close(senderDone)
		defer close(senderErr)
		for {
			select {
			case <-done:
				return
			case ack := <-ackCh:
				inFlight.Done()
				resp := &ingestionv1.StreamIngestResponse{
					Url:    ack.URL,
					Status: ack.Status,
				}
				if err := stream.Send(resp); err != nil {
					senderErr <- err
					stop()
					return
				}
			}
		}
	}()

	// Receive loop
	for {
		// Fail-fast if sender has errored
		select {
		case err := <-senderErr:
			if err != nil {
				stop()
				return status.Errorf(codes.Internal, "stream send error: %v", err)
			}
		default:
		}

		req, err := stream.Recv()
		if err == io.EOF {
			waitCh := make(chan struct{})
			go func() {
				inFlight.Wait()
				close(waitCh)
			}()
			select {
			case <-waitCh:
			case <-done:
			case <-stream.Context().Done():
			}
			stop()
			<-senderDone
			return nil
		}
		if err != nil {
			stop()
			return err
		}

		record := req.GetRecord()
		if record == nil {
			continue
		}
		stampTenant(ac, record)

		inFlight.Add(1)
		if submitErr := h.pool.SubmitWithDone(stream.Context(), record, ackCh, done); submitErr != nil {
			inFlight.Done()
			slog.Error("stream submit error", "url", record.GetUrl(), "error", submitErr)
			stop()
			return status.Errorf(codes.ResourceExhausted, "backpressure: %v", submitErr)
		}
	}
}
