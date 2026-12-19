package shard

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/efathom/yase/internal/query"
	"github.com/efathom/yase/pkg/index"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// RemoteShardSearcher implements query.ShardSearcher by calling remote
// cluster nodes via gRPC ShardSearchService. Each shard may have several
// replicas; requests rotate across them and fail over to the next replica
// when one is unavailable.
type RemoteShardSearcher struct {
	mu       sync.RWMutex
	conns    map[string]*grpc.ClientConn // nodeAddr → conn
	active   map[string]bool             // currently known replica addresses
	replicas map[uint32][]string         // shardID → replica addresses
	closed   bool
	next     atomic.Uint64 // round-robin cursor
	dialOpts []grpc.DialOption
}

// NewRemoteShardSearcher creates a searcher that routes to remote shard nodes.
// Optional grpc.DialOption(s) configure transport credentials and per-RPC
// credentials. All options are retained — keeping only the first would
// silently drop the auth credentials alongside the transport option.
func NewRemoteShardSearcher(opts ...grpc.DialOption) *RemoteShardSearcher {
	if len(opts) == 0 {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	return &RemoteShardSearcher{
		conns:    make(map[string]*grpc.ClientConn),
		active:   make(map[string]bool),
		replicas: make(map[uint32][]string),
		dialOpts: opts,
	}
}

// UpdateTopology replaces the shard → replica-address mapping. Connections to
// addresses no longer present are closed.
func (r *RemoteShardSearcher) UpdateTopology(shardReplicas map[uint32][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}

	active := make(map[string]bool)
	for _, addrs := range shardReplicas {
		for _, a := range addrs {
			active[a] = true
		}
	}
	for addr, conn := range r.conns {
		if !active[addr] {
			conn.Close()
			delete(r.conns, addr)
		}
	}
	r.active = active

	r.replicas = make(map[uint32][]string, len(shardReplicas))
	for k, v := range shardReplicas {
		r.replicas[k] = append([]string(nil), v...)
	}
}

// retryable reports whether another replica might succeed.
func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted, codes.Internal, codes.Unknown:
		return true
	}
	return false
}

// SearchShard queries one replica of the shard, failing over to the others.
func (r *RemoteShardSearcher) SearchShard(ctx context.Context, shardID uint32, queryText string, queryVec []float32, filters map[string]string, topK int) ([]index.ScoredResult, error) {
	r.mu.RLock()
	addrs := r.replicas[shardID]
	r.mu.RUnlock()
	if len(addrs) == 0 {
		return nil, fmt.Errorf("no replica known for shard %d", shardID)
	}

	start := int(r.next.Add(1) % uint64(len(addrs)))
	var lastErr error
	for i := 0; i < len(addrs); i++ {
		if ctx.Err() != nil {
			break
		}
		addr := addrs[(start+i)%len(addrs)]
		client, err := r.getClient(addr)
		if err != nil {
			lastErr = fmt.Errorf("connect to %s: %w", addr, err)
			continue
		}
		// Split remaining deadline across remaining replica attempts so one
		// hung replica cannot starve failover to healthy replicas.
		attemptCtx := ctx
		var attemptCancel context.CancelFunc
		if remaining := len(addrs) - i; remaining > 1 {
			if dl, ok := ctx.Deadline(); ok {
				budget := time.Until(dl) / time.Duration(remaining)
				if budget > 0 {
					attemptCtx, attemptCancel = context.WithTimeout(ctx, budget)
				}
			}
		}
		resp, err := client.SearchShard(attemptCtx, &ingestionv1.ShardSearchRequest{
			ShardId:     shardID,
			Query:       queryText,
			QueryVector: queryVec,
			Filters:     filters,
			TopK:        int32(topK),
		})
		if attemptCancel != nil {
			attemptCancel()
		}
		if err != nil {
			lastErr = fmt.Errorf("replica %s: %w", addr, err)
			if !retryable(err) {
				return nil, lastErr
			}
			continue
		}
		results := make([]index.ScoredResult, len(resp.Results))
		for i, x := range resp.Results {
			results[i] = index.ScoredResult{
				ID:            x.Id,
				FusedScore:    x.FusedScore,
				BM25Score:     x.Bm25Score,
				SemanticScore: x.SemanticScore,
			}
		}
		return results, nil
	}
	if lastErr == nil {
		lastErr = ctx.Err()
	}
	return nil, lastErr
}

func (r *RemoteShardSearcher) getClient(addr string) (ingestionv1.ShardSearchServiceClient, error) {
	// Fast path: RLock for already-connected replicas so concurrent queries
	// do not serialize on a single mutex.
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return nil, errors.New("shard searcher closed")
	}
	if conn, ok := r.conns[addr]; ok {
		r.mu.RUnlock()
		return ingestionv1.NewShardSearchServiceClient(conn), nil
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("shard searcher closed")
	}
	if conn, ok := r.conns[addr]; ok {
		return ingestionv1.NewShardSearchServiceClient(conn), nil
	}
	if len(r.active) > 0 && !r.active[addr] {
		return nil, fmt.Errorf("replica %s no longer in active topology", addr)
	}

	conn, err := grpc.NewClient(addr, r.dialOpts...)
	if err != nil {
		return nil, err
	}
	r.conns[addr] = conn
	return ingestionv1.NewShardSearchServiceClient(conn), nil
}

// Close shuts down all gRPC connections.
func (r *RemoteShardSearcher) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	for addr, conn := range r.conns {
		conn.Close()
		delete(r.conns, addr)
	}
	r.active = nil
}

// Verify interface compliance.
var _ query.ShardSearcher = (*RemoteShardSearcher)(nil)
