package idempotency

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/efathom/yase/pkg/auth"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Manager provides idempotency guarantees for gRPC ingestion requests
// using Redis SETNX locks keyed by the x-idempotency-key header.
type Manager struct {
	rdb *redis.Client
}

// NewManager creates an idempotency manager backed by the given Redis client.
func NewManager(rdb *redis.Client) *Manager {
	return &Manager{rdb: rdb}
}

// CheckAndLock extracts the x-idempotency-key from gRPC incoming metadata
// and attempts to acquire a SETNX lock with a 24-hour TTL.
// Keys are scoped by tenant ID when authenticated to prevent cross-tenant collisions.
func (m *Manager) CheckAndLock(ctx context.Context) (key string, dup bool, err error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false, nil
	}
	vals := md.Get("x-idempotency-key")
	if len(vals) == 0 || strings.TrimSpace(vals[0]) == "" {
		return "", false, nil
	}

	rawKey := strings.TrimSpace(vals[0])
	if ac := auth.FromContext(ctx); ac != nil && ac.TenantID != "" {
		key = "idemp:lock:" + ac.TenantID + ":" + rawKey
	} else {
		key = "idemp:lock:" + rawKey
	}

	acquired, err := m.rdb.SetNX(ctx, key, "PROCESSING", 24*time.Hour).Result()
	if err != nil {
		return "", false, status.Errorf(codes.Internal, "redis error: %v", err)
	}

	return key, !acquired, nil // dup=true if lock was already held
}

// Complete marks an idempotency key as successfully processed, preserving the
// remaining TTL so late retries still report a duplicate with the result.
func (m *Manager) Complete(ctx context.Context, key, result string) {
	if key == "" {
		return
	}
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := m.rdb.Set(opCtx, key, "DONE:"+result, redis.KeepTTL).Err(); err != nil {
		slog.Warn("idempotency: failed to mark complete", "key", key, "error", err)
	}
}

// GetResult returns the cached completion result for a key, or "" if the key
// has not completed. Used to replay the original result on duplicate requests.
func (m *Manager) GetResult(ctx context.Context, key string) (string, error) {
	if key == "" {
		return "", nil
	}
	val, err := m.rdb.Get(ctx, key).Result()
	if err == redis.Nil {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(val, "DONE:") {
		return strings.TrimPrefix(val, "DONE:"), nil
	}
	return "", nil
}

// Release removes an idempotency lock so the client can safely retry after a
// partial/failed submission. Detaches from caller cancellation so an expired
// request context cannot leave the key locked for 24h.
func (m *Manager) Release(ctx context.Context, key string) {
	if key == "" {
		return
	}
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := m.rdb.Del(opCtx, key).Err(); err != nil {
		slog.Warn("idempotency: failed to release lock", "key", key, "error", err)
	}
}
