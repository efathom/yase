package gateway

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/efathom/yase/pkg/auth"
	"github.com/efathom/yase/pkg/collection"
)

type deleteRequest struct {
	DocIDs []uint32 `json:"doc_ids"`
}

type deleteByQueryRequest struct {
	Filters map[string]string `json:"filters"`
}

type deleteResponse struct {
	Status       string `json:"status"`
	DeletedCount int    `json:"deleted_count"`
}

const (
	maxDeleteDocIDs = 1000
	maxFilters      = 32
)

// decodeDeleteIDs reads and validates a delete-by-ID body. On failure it
// writes the error response and returns false.
func decodeDeleteIDs(w http.ResponseWriter, r *http.Request) ([]uint32, bool) {
	var req deleteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return nil, false
	}
	if len(req.DocIDs) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "doc_ids is required"})
		return nil, false
	}
	if len(req.DocIDs) > maxDeleteDocIDs {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "too many doc_ids (max 1000)"})
		return nil, false
	}
	return req.DocIDs, true
}

// decodeDeleteFilters reads and validates a delete-by-filter body. On failure
// it writes the error response and returns false.
func decodeDeleteFilters(w http.ResponseWriter, r *http.Request) (map[string]string, bool) {
	var req deleteByQueryRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return nil, false
	}
	if len(req.Filters) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "filters is required"})
		return nil, false
	}
	if len(req.Filters) > maxFilters {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "too many filters"})
		return nil, false
	}
	return req.Filters, true
}

// finishDelete reports the outcome of a delete. defaultCollection says whether
// _default (the only cached collection) was the target.
func (h *Handler) finishDelete(w http.ResponseWriter, r *http.Request, count int, err error, defaultCollection bool) {
	if errors.Is(err, collection.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "collection not found"})
		return
	}
	if err != nil {
		slog.Error("delete error", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error during delete"})
		return
	}
	if h.Cache != nil && defaultCollection {
		h.Cache.Invalidate()
	}
	h.auditDelete(r, count)
	writeJSON(w, http.StatusOK, deleteResponse{Status: "success", DeletedCount: count})
}

func writeDeleteUnsupported(w http.ResponseWriter) {
	writeJSON(w, http.StatusNotImplemented, map[string]string{
		"error": "delete not supported by this search backend",
	})
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) {
	ds, ok := h.Searcher.(DeleteSearcher)
	if !ok {
		writeDeleteUnsupported(w)
		return
	}
	ids, ok := decodeDeleteIDs(w, r)
	if !ok {
		return
	}
	// The tenant filter constrains which of the requested IDs may actually be
	// removed — document IDs alone must not authorize a delete.
	filters := auth.InjectTenantFilter(auth.FromContext(r.Context()), nil)
	count, err := ds.Delete(r.Context(), ids, filters)
	h.finishDelete(w, r, count, err, true)
}

func (h *Handler) handleDeleteByQuery(w http.ResponseWriter, r *http.Request) {
	ds, ok := h.Searcher.(DeleteSearcher)
	if !ok {
		writeDeleteUnsupported(w)
		return
	}
	filters, ok := decodeDeleteFilters(w, r)
	if !ok {
		return
	}
	// Force tenant scoping so a caller cannot delete another tenant's
	// documents by supplying "_tenant" (or an over-broad filter) themselves.
	filters = auth.InjectTenantFilter(auth.FromContext(r.Context()), filters)
	count, err := ds.DeleteByFilter(r.Context(), filters)
	h.finishDelete(w, r, count, err, true)
}

// handleCollectionDelete handles DELETE /v1/collections/{id}/documents.
func (h *Handler) handleCollectionDelete(w http.ResponseWriter, r *http.Request) {
	docs, ok := h.Collections.(CollectionDocuments)
	if !ok {
		writeDeleteUnsupported(w)
		return
	}
	ids, ok := decodeDeleteIDs(w, r)
	if !ok {
		return
	}
	colID := r.PathValue("id")
	filters := auth.InjectTenantFilter(auth.FromContext(r.Context()), nil)
	count, err := docs.DeleteDocuments(r.Context(), callerTenant(r), colID, ids, filters)
	h.finishDelete(w, r, count, err, colID == collection.DefaultCollectionID)
}

// handleCollectionDeleteByQuery handles DELETE /v1/collections/{id}/documents/query.
func (h *Handler) handleCollectionDeleteByQuery(w http.ResponseWriter, r *http.Request) {
	docs, ok := h.Collections.(CollectionDocuments)
	if !ok {
		writeDeleteUnsupported(w)
		return
	}
	filters, ok := decodeDeleteFilters(w, r)
	if !ok {
		return
	}
	colID := r.PathValue("id")
	filters = auth.InjectTenantFilter(auth.FromContext(r.Context()), filters)
	count, err := docs.DeleteDocumentsByFilter(r.Context(), callerTenant(r), colID, filters)
	h.finishDelete(w, r, count, err, colID == collection.DefaultCollectionID)
}
