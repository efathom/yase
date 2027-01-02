package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/efathom/yase/pkg/auth"
	"github.com/efathom/yase/pkg/collection"
	"github.com/efathom/yase/pkg/embedder"
	"github.com/efathom/yase/pkg/index"
	ingestionv1 "github.com/efathom/yase/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrPermissionDenied indicates the caller does not own the target resource.
var ErrPermissionDenied = errors.New("permission denied")

// CollectionAPI is the collection management surface the HTTP handlers use.
// *collection.Manager implements it in-process; RemoteCollections implements
// it over gRPC for a gateway running apart from the indexer.
type CollectionAPI interface {
	Create(ctx context.Context, tenantID, id, name string, cfg collection.CollectionConfig) (*collection.Collection, error)
	Get(ctx context.Context, callerTenant, id string) (*collection.Collection, error)
	List(ctx context.Context, tenantID string) ([]*collection.Collection, error)
	Update(ctx context.Context, callerTenant, id, name, description string) (*collection.Collection, error)
	Delete(ctx context.Context, callerTenant, id string) error
	BindConnector(ctx context.Context, callerTenant, collectionID, connectorJobID string) error
	UnbindConnector(ctx context.Context, callerTenant, collectionID, connectorJobID string) error
	Stats(ctx context.Context, callerTenant, id string) (*collection.Stats, error)
}

// CollectionSearchBackend runs searches against named collections. When
// queryVec / queryVectors are supplied, they are used directly instead of
// server-side embedding (required for collections with provider "external").
type CollectionSearchBackend interface {
	SearchCollections(ctx context.Context, callerTenant string, ids []string, cross bool,
		query string, queryVec []float32, queryVectors map[string][]float32,
		filters map[string]string, topK int) ([]collection.SearchResult, error)
}

// LocalCollectionSearch searches in-process collections.
type LocalCollectionSearch struct {
	Searcher *collection.Searcher
}

// SearchCollections implements CollectionSearchBackend.
func (l *LocalCollectionSearch) SearchCollections(ctx context.Context, callerTenant string, ids []string, cross bool,
	query string, queryVec []float32, queryVectors map[string][]float32,
	filters map[string]string, topK int) ([]collection.SearchResult, error) {
	qvecs := queryVectors
	if !cross && len(ids) == 1 && len(queryVec) > 0 && len(qvecs[ids[0]]) == 0 {
		cp := make(map[string][]float32, len(queryVectors)+1)
		for k, v := range queryVectors {
			cp[k] = v
		}
		cp[ids[0]] = queryVec
		qvecs = cp
	}
	return l.Searcher.SearchEmbedded(ctx, callerTenant, ids, query,
		collection.NewQueryEmbedderWithMap(query, queryVec, qvecs), filters, topK)
}

// CollectionDocuments reads and deletes stored documents in a named
// collection. Collections the caller's tenant does not own are reported as
// collection.ErrNotFound. Both CollectionSearchBackend implementations
// provide it.
type CollectionDocuments interface {
	// GetDocuments returns the stored content and metadata of ids, omitting
	// missing documents and those of other tenants.
	GetDocuments(ctx context.Context, callerTenant, collectionID string, ids []uint32) (map[uint32]index.SearchHit, error)
	// DeleteDocuments removes those of ids that also match filters.
	DeleteDocuments(ctx context.Context, callerTenant, collectionID string, ids []uint32, filters map[string]string) (int, error)
	// DeleteDocumentsByFilter removes every document matching filters.
	DeleteDocumentsByFilter(ctx context.Context, callerTenant, collectionID string, filters map[string]string) (int, error)
}

// engine resolves a collection the caller may use. The shared _default
// collection is open to every tenant; its documents are scoped by filter.
func (l *LocalCollectionSearch) engine(ctx context.Context, callerTenant, collectionID string) (*index.HybridEngine, error) {
	mgr := l.Searcher.Manager
	if collectionID != collection.DefaultCollectionID {
		if _, err := mgr.Get(ctx, callerTenant, collectionID); err != nil {
			return nil, err
		}
	}
	return mgr.GetEngine(collectionID)
}

// GetDocuments implements CollectionDocuments.
func (l *LocalCollectionSearch) GetDocuments(ctx context.Context, callerTenant, collectionID string, ids []uint32) (map[uint32]index.SearchHit, error) {
	eng, err := l.engine(ctx, callerTenant, collectionID)
	if err != nil {
		return nil, err
	}
	docs, err := eng.GetDocumentsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	if callerTenant != "" {
		for id, d := range docs {
			if d.Metadata[auth.TenantField] != callerTenant {
				delete(docs, id)
			}
		}
	}
	return docs, nil
}

// DeleteDocuments implements CollectionDocuments.
func (l *LocalCollectionSearch) DeleteDocuments(ctx context.Context, callerTenant, collectionID string, ids []uint32, filters map[string]string) (int, error) {
	eng, err := l.engine(ctx, callerTenant, collectionID)
	if err != nil {
		return 0, err
	}
	return eng.Delete(ctx, ids, filters)
}

// DeleteDocumentsByFilter implements CollectionDocuments.
func (l *LocalCollectionSearch) DeleteDocumentsByFilter(ctx context.Context, callerTenant, collectionID string, filters map[string]string) (int, error) {
	eng, err := l.engine(ctx, callerTenant, collectionID)
	if err != nil {
		return 0, err
	}
	return eng.DeleteByFilter(ctx, filters)
}

// IngestDocument is a single document submitted to the HTTP ingest endpoint.
type IngestDocument struct {
	ID       *uint32           `json:"id,omitempty"`
	Text     string            `json:"text,omitempty"`
	Vector   []float32         `json:"vector,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// DocumentIngester writes documents to a collection (locally or over gRPC).
type DocumentIngester interface {
	IngestDocument(ctx context.Context, callerTenant, collectionID string, doc IngestDocument) (uint32, error)
	IngestDocuments(ctx context.Context, callerTenant, collectionID string, docs []IngestDocument, sync bool) ([]uint32, error)
}

// LocalDocumentIngester ingests directly into in-process collections managed by Manager.
type LocalDocumentIngester struct {
	Manager *collection.Manager
}

// IngestDocument implements DocumentIngester.
func (l *LocalDocumentIngester) IngestDocument(ctx context.Context, callerTenant, collectionID string, doc IngestDocument) (uint32, error) {
	ids, err := l.IngestDocuments(ctx, callerTenant, collectionID, []IngestDocument{doc}, false)
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

// IngestDocuments atomically indexes a batch into an in-process collection.
func (l *LocalDocumentIngester) IngestDocuments(ctx context.Context, callerTenant, collectionID string, docs []IngestDocument, sync bool) ([]uint32, error) {
	if len(docs) == 0 {
		return nil, fmt.Errorf("%w: documents is required", collection.ErrInvalidConfig)
	}
	if collectionID == "" {
		collectionID = collection.DefaultCollectionID
	}
	if collectionID != collection.DefaultCollectionID {
		if _, err := l.Manager.Get(ctx, callerTenant, collectionID); err != nil {
			return nil, err
		}
	}
	eng, err := l.Manager.GetEngine(collectionID)
	if err != nil {
		return nil, err
	}

	vecs := make([][]float32, len(docs))
	var needEmbedIdx []int
	var needEmbedTexts []string
	for i, d := range docs {
		if len(d.Vector) > 0 {
			vecs[i] = d.Vector
			continue
		}
		if strings.TrimSpace(d.Text) == "" {
			return nil, fmt.Errorf("%w: vector or text is required", collection.ErrInvalidConfig)
		}
		needEmbedIdx = append(needEmbedIdx, i)
		needEmbedTexts = append(needEmbedTexts, d.Text)
	}
	if len(needEmbedIdx) > 0 {
		emb, err := l.Manager.GetEmbedder(collectionID)
		if err != nil {
			return nil, err
		}
		if embedder.IsExternal(emb) {
			return nil, embedder.ErrExternalEmbedder
		}
		embedded, err := emb.EmbedBatch(ctx, needEmbedTexts)
		if err != nil {
			return nil, fmt.Errorf("embed documents: %w", err)
		}
		if len(embedded) != len(needEmbedIdx) {
			return nil, fmt.Errorf("embedder returned %d vectors for %d documents", len(embedded), len(needEmbedIdx))
		}
		for k, idx := range needEmbedIdx {
			vecs[idx] = embedded[k]
		}
	}

	if callerTenant != "" {
		var explicitIDs []uint32
		for _, d := range docs {
			if d.ID != nil {
				explicitIDs = append(explicitIDs, *d.ID)
			}
		}
		if len(explicitIDs) > 0 {
			existing, err := eng.GetDocumentsByIDs(ctx, explicitIDs)
			if err != nil {
				return nil, err
			}
			for _, id := range explicitIDs {
				if existingDoc, ok := existing[id]; ok && existingDoc.Metadata[auth.TenantField] != callerTenant {
					return nil, fmt.Errorf("%w: document id belongs to another tenant", ErrPermissionDenied)
				}
			}
		}
	}

	idxDocs := make([]index.Document, len(docs))
	docIDs := make([]uint32, len(docs))
	for i, d := range docs {
		var docID uint32
		if d.ID == nil {
			docID, err = eng.NextID()
			if err != nil {
				return nil, err
			}
		} else {
			docID = *d.ID
		}
		meta := make(map[string]string, len(d.Metadata)+1)
		for k, v := range d.Metadata {
			meta[k] = v
		}
		if callerTenant != "" {
			meta[auth.TenantField] = callerTenant
		}
		idxDocs[i] = index.Document{
			ID:       docID,
			Text:     d.Text,
			Vector:   vecs[i],
			Metadata: meta,
		}
		docIDs[i] = docID
	}

	if sync {
		err = eng.IngestBatchSync(ctx, nil, idxDocs)
	} else {
		err = eng.IngestBatch(ctx, nil, idxDocs)
	}
	if err != nil {
		return nil, err
	}
	return docIDs, nil
}

// RemoteDocumentIngester forwards HTTP document writes to IndexService.
type RemoteDocumentIngester struct {
	Client ingestionv1.IndexServiceClient
}

// IngestDocument implements DocumentIngester.
func (r *RemoteDocumentIngester) IngestDocument(ctx context.Context, callerTenant, collectionID string, doc IngestDocument) (uint32, error) {
	ids, err := r.IngestDocuments(ctx, callerTenant, collectionID, []IngestDocument{doc}, false)
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

// IngestDocuments sends all documents in a single IndexService.IngestBatch RPC.
func (r *RemoteDocumentIngester) IngestDocuments(ctx context.Context, callerTenant, collectionID string, docs []IngestDocument, sync bool) ([]uint32, error) {
	items := make([]*ingestionv1.IndexIngestItem, len(docs))
	for i, d := range docs {
		it := &ingestionv1.IndexIngestItem{
			Text:     d.Text,
			Vector:   d.Vector,
			Metadata: d.Metadata,
			AssignId: d.ID == nil,
		}
		if d.ID != nil {
			it.DocId = *d.ID
		}
		items[i] = it
	}
	resp, err := r.Client.IngestBatch(ctx, &ingestionv1.IndexIngestBatchRequest{
		CollectionId: collectionID,
		CallerTenant: callerTenant,
		Documents:    items,
		Sync:         sync,
	})
	if err != nil {
		return nil, fromStatus(err)
	}
	return resp.DocIds, nil
}

// tenantOf returns the authenticated tenant of an HTTP request context.
func tenantOf(ctx context.Context) string {
	if ac := auth.FromContext(ctx); ac != nil {
		return ac.TenantID
	}
	return ""
}

// fromStatus maps gRPC errors back to domain errors so handlers keep their
// status-code mapping in remote mode.
func fromStatus(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	var sentinel error
	switch st.Code() {
	case codes.NotFound:
		sentinel = collection.ErrNotFound
	case codes.AlreadyExists:
		sentinel = collection.ErrAlreadyExists
	case codes.FailedPrecondition:
		sentinel = collection.ErrDefaultDelete
	case codes.InvalidArgument:
		sentinel = collection.ErrInvalidConfig
	case codes.PermissionDenied:
		sentinel = ErrPermissionDenied
	default:
		return err
	}
	return &remoteError{sentinel: sentinel, msg: st.Message()}
}

// remoteError carries the server's message while matching a domain sentinel.
type remoteError struct {
	sentinel error
	msg      string
}

func (e *remoteError) Error() string        { return e.msg }
func (e *remoteError) Is(target error) bool { return target == e.sentinel }

// RemoteCollections implements CollectionAPI via the CollectionService.
type RemoteCollections struct {
	Client ingestionv1.CollectionServiceClient
}

func fromResp(r *ingestionv1.CollectionResponse, err error) (*collection.Collection, error) {
	if err != nil {
		return nil, fromStatus(err)
	}
	return collection.FromProto(r.GetCollection())
}

func (rc *RemoteCollections) Create(ctx context.Context, tenantID, id, name string, cfg collection.CollectionConfig) (*collection.Collection, error) {
	return fromResp(rc.Client.CreateCollection(ctx, &ingestionv1.CreateCollectionRequest{
		Id: id, Name: name, TenantId: tenantID, Config: collection.ConfigToProto(cfg)}))
}

func (rc *RemoteCollections) Get(ctx context.Context, callerTenant, id string) (*collection.Collection, error) {
	return fromResp(rc.Client.GetCollection(ctx, &ingestionv1.GetCollectionRequest{Id: id, CallerTenant: callerTenant}))
}

func (rc *RemoteCollections) List(ctx context.Context, tenantID string) ([]*collection.Collection, error) {
	r, err := rc.Client.ListCollections(ctx, &ingestionv1.ListCollectionsRequest{TenantId: tenantID})
	if err != nil {
		return nil, fromStatus(err)
	}
	out := make([]*collection.Collection, 0, len(r.Collections))
	for _, pc := range r.Collections {
		c, err := collection.FromProto(pc)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func (rc *RemoteCollections) Update(ctx context.Context, callerTenant, id, name, description string) (*collection.Collection, error) {
	return fromResp(rc.Client.UpdateCollection(ctx, &ingestionv1.UpdateCollectionRequest{
		Id: id, Name: name, Description: description, CallerTenant: callerTenant}))
}

func (rc *RemoteCollections) Delete(ctx context.Context, callerTenant, id string) error {
	_, err := rc.Client.DeleteCollection(ctx, &ingestionv1.DeleteCollectionRequest{Id: id, CallerTenant: callerTenant})
	return fromStatus(err)
}

func (rc *RemoteCollections) BindConnector(ctx context.Context, callerTenant, collectionID, connectorJobID string) error {
	_, err := rc.Client.BindConnector(ctx, &ingestionv1.BindConnectorRequest{Id: collectionID, ConnectorJobId: connectorJobID, CallerTenant: callerTenant})
	return fromStatus(err)
}

func (rc *RemoteCollections) UnbindConnector(ctx context.Context, callerTenant, collectionID, connectorJobID string) error {
	_, err := rc.Client.UnbindConnector(ctx, &ingestionv1.BindConnectorRequest{Id: collectionID, ConnectorJobId: connectorJobID, CallerTenant: callerTenant})
	return fromStatus(err)
}

func (rc *RemoteCollections) Stats(ctx context.Context, callerTenant, id string) (*collection.Stats, error) {
	c, err := rc.Get(ctx, callerTenant, id)
	if err != nil {
		return nil, err
	}
	r, err := rc.Client.CollectionStats(ctx, &ingestionv1.GetCollectionRequest{Id: id, CallerTenant: callerTenant})
	if err != nil {
		return nil, fromStatus(err)
	}
	return &collection.Stats{
		ID: c.ID, Name: c.Name, Status: string(c.Status),
		HNSWNodes: int(r.HnswNodes), Centroids: int(r.Centroids), Leaves: int(r.Leaves),
		Documents: int(r.Documents), ArenaUsedBytes: uint64(r.ArenaUsedBytes), Connectors: len(c.Connectors),
	}, nil
}

// RemoteCollectionSearch implements CollectionSearchBackend via IndexService.
type RemoteCollectionSearch struct {
	Client ingestionv1.IndexServiceClient
}

// SearchCollections implements CollectionSearchBackend.
func (r *RemoteCollectionSearch) SearchCollections(ctx context.Context, callerTenant string, ids []string, cross bool,
	query string, queryVec []float32, queryVectors map[string][]float32,
	filters map[string]string, topK int) ([]collection.SearchResult, error) {
	var protoVecs map[string]*ingestionv1.FloatVector
	if len(queryVectors) > 0 {
		protoVecs = make(map[string]*ingestionv1.FloatVector, len(queryVectors))
		for k, v := range queryVectors {
			if len(v) > 0 {
				protoVecs[k] = &ingestionv1.FloatVector{Values: v}
			}
		}
	}
	req := &ingestionv1.SearchRequest{
		Query:           query,
		QueryVector:     queryVec,
		QueryVectors:    protoVecs,
		Filters:         filters,
		TopK:            int32(topK),
		CallerTenant:    callerTenant,
		CollectionIds:   ids,
		CrossCollection: cross,
	}
	if !cross && len(ids) == 1 {
		req.CollectionId = ids[0]
		req.CollectionIds = nil
	}
	resp, err := r.Client.Search(ctx, req)
	if err != nil {
		return nil, fromStatus(err)
	}
	out := make([]collection.SearchResult, len(resp.Results))
	for i, x := range resp.Results {
		out[i] = collection.SearchResult{CollectionID: x.CollectionId, ScoredResult: index.ScoredResult{
			ID: x.Id, FusedScore: x.FusedScore, BM25Score: x.Bm25Score, SemanticScore: x.SemanticScore}}
	}
	return out, nil
}

// GetDocuments implements CollectionDocuments.
func (r *RemoteCollectionSearch) GetDocuments(ctx context.Context, callerTenant, collectionID string, ids []uint32) (map[uint32]index.SearchHit, error) {
	resp, err := r.Client.GetDocuments(ctx, &ingestionv1.GetDocumentsRequest{
		CollectionId: collectionID, Ids: ids, CallerTenant: callerTenant})
	if err != nil {
		return nil, fromStatus(err)
	}
	out := make(map[uint32]index.SearchHit, len(resp.Documents))
	for _, d := range resp.Documents {
		out[d.Id] = index.SearchHit{Content: d.Content, Metadata: d.Metadata}
	}
	return out, nil
}

// DeleteDocuments implements CollectionDocuments.
func (r *RemoteCollectionSearch) DeleteDocuments(ctx context.Context, callerTenant, collectionID string, ids []uint32, filters map[string]string) (int, error) {
	if len(ids) == 0 {
		return 0, nil // the RPC treats "no IDs" as delete-by-filter
	}
	return r.deleteDocuments(ctx, callerTenant, collectionID, ids, filters)
}

// DeleteDocumentsByFilter implements CollectionDocuments.
func (r *RemoteCollectionSearch) DeleteDocumentsByFilter(ctx context.Context, callerTenant, collectionID string, filters map[string]string) (int, error) {
	return r.deleteDocuments(ctx, callerTenant, collectionID, nil, filters)
}

func (r *RemoteCollectionSearch) deleteDocuments(ctx context.Context, callerTenant, collectionID string, ids []uint32, filters map[string]string) (int, error) {
	resp, err := r.Client.DeleteDocuments(ctx, &ingestionv1.DeleteDocumentsRequest{
		CollectionId: collectionID, Ids: ids, Filters: filters, CallerTenant: callerTenant})
	if err != nil {
		return 0, fromStatus(err)
	}
	return int(resp.Deleted), nil
}

// RemoteSearcher calls the IndexService gRPC server for the _default
// collection. It supports search, RAG enrichment and deletes, and tracks the
// index generation for cache invalidation.
type RemoteSearcher struct {
	Client ingestionv1.IndexServiceClient

	gen atomic.Uint64
}

// HybridSearch implements Searcher.
func (s *RemoteSearcher) HybridSearch(ctx context.Context, textQuery string, queryVec []float32, filters map[string]string, topK int) ([]index.ScoredResult, error) {
	resp, err := s.Client.Search(ctx, &ingestionv1.SearchRequest{
		Query:        textQuery,
		QueryVector:  queryVec,
		Filters:      filters,
		TopK:         int32(topK),
		CallerTenant: tenantOf(ctx),
	})
	if err != nil {
		return nil, fromStatus(err)
	}
	results := make([]index.ScoredResult, len(resp.Results))
	for i, r := range resp.Results {
		results[i] = index.ScoredResult{
			ID:            r.Id,
			FusedScore:    r.FusedScore,
			BM25Score:     r.Bm25Score,
			SemanticScore: r.SemanticScore,
		}
	}
	return results, nil
}

// NodeCount implements Searcher.
func (s *RemoteSearcher) NodeCount() int {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := s.Client.Stats(ctx, &ingestionv1.StatsRequest{})
	if err != nil {
		return 0
	}
	return int(resp.HnswNodes)
}

// GetDocumentsByIDs implements RAGSearcher.
func (s *RemoteSearcher) GetDocumentsByIDs(ctx context.Context, ids []uint32) (map[uint32]index.SearchHit, error) {
	resp, err := s.Client.GetDocuments(ctx, &ingestionv1.GetDocumentsRequest{Ids: ids, CallerTenant: tenantOf(ctx)})
	if err != nil {
		return nil, err
	}
	out := make(map[uint32]index.SearchHit, len(resp.Documents))
	for _, d := range resp.Documents {
		out[d.Id] = index.SearchHit{Content: d.Content, Metadata: d.Metadata}
	}
	return out, nil
}

// Delete implements DeleteSearcher.
func (s *RemoteSearcher) Delete(ctx context.Context, docIDs []uint32, filters map[string]string) (int, error) {
	resp, err := s.Client.DeleteDocuments(ctx, &ingestionv1.DeleteDocumentsRequest{Ids: docIDs, Filters: filters, CallerTenant: tenantOf(ctx)})
	if err != nil {
		return 0, err
	}
	return int(resp.Deleted), nil
}

// DeleteByFilter implements DeleteSearcher.
func (s *RemoteSearcher) DeleteByFilter(ctx context.Context, filters map[string]string) (int, error) {
	resp, err := s.Client.DeleteDocuments(ctx, &ingestionv1.DeleteDocumentsRequest{Filters: filters, CallerTenant: tenantOf(ctx)})
	if err != nil {
		return 0, err
	}
	return int(resp.Deleted), nil
}

// Generation returns the last observed index generation.
func (s *RemoteSearcher) Generation() uint64 { return s.gen.Load() }

// WatchGeneration polls the index generation until ctx is done, so a gateway
// cache drops entries soon after the indexer ingests or deletes.
func (s *RemoteSearcher) WatchGeneration(ctx context.Context, every time.Duration) {
	if every <= 0 {
		every = time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		c, cancel := context.WithTimeout(ctx, every)
		resp, err := s.Client.Stats(c, &ingestionv1.StatsRequest{})
		cancel()
		if err == nil {
			s.gen.Store(resp.Generation)
		} else if ctx.Err() == nil {
			// Unknown state: force misses by moving the generation.
			s.gen.Add(1)
			slog.Debug("gateway: generation poll failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
