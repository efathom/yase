package gateway

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/efathom/yase/pkg/collection"
	"github.com/efathom/yase/pkg/embedder"
	"github.com/efathom/yase/pkg/index"
	"github.com/efathom/yase/pkg/tracing"
	"github.com/efathom/yase/pkg/vector"
)

const maxIngestBatch = 1000

// IngestDocumentsRequest accepts either a batch ("documents": [...]) or a
// single document at the top level ("text", "vector", "metadata", "id").
type IngestDocumentsRequest struct {
	Documents []IngestDocument  `json:"documents,omitempty"`
	ID        *uint32           `json:"id,omitempty"`
	Text      string            `json:"text,omitempty"`
	Vector    []float32         `json:"vector,omitempty"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Sync      bool              `json:"sync,omitempty"` // fsync vector WAL before returning
}

// IngestDocumentsResponse is the JSON response for POST /v1/documents and
// POST /v1/collections/{id}/documents.
type IngestDocumentsResponse struct {
	Status  string   `json:"status"`
	Indexed int      `json:"indexed"`
	DocIDs  []uint32 `json:"doc_ids,omitempty"`
}

func (h *Handler) handleDefaultIngest(w http.ResponseWriter, r *http.Request) {
	h.ingestIntoCollection(w, r, collection.DefaultCollectionID)
}

func (h *Handler) handleCollectionIngest(w http.ResponseWriter, r *http.Request) {
	colID := r.PathValue("id")
	if colID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "collection id is required"})
		return
	}
	h.ingestIntoCollection(w, r, colID)
}

func (h *Handler) ingestIntoCollection(w http.ResponseWriter, r *http.Request, colID string) {
	ctx, span := tracing.StartSpan(r.Context(), "gateway.ingest")
	defer span.End()
	r = r.WithContext(ctx)
	if h.Ingester == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{
			"error": "document ingest not enabled on this gateway",
		})
		return
	}

	var req IngestDocumentsRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}

	docs := req.Documents
	if len(docs) == 0 && (req.ID != nil || len(req.Vector) > 0 || strings.TrimSpace(req.Text) != "" || len(req.Metadata) > 0) {
		docs = []IngestDocument{{
			ID:       req.ID,
			Text:     req.Text,
			Vector:   req.Vector,
			Metadata: req.Metadata,
		}}
	}
	if len(docs) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "documents is required"})
		return
	}
	if len(docs) > maxIngestBatch {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "too many documents (max 1000)"})
		return
	}

	// Pre-validate every document before mutating the index so malformed
	// batches fail cleanly without partial writes.
	for i, d := range docs {
		if len(d.Vector) == 0 && strings.TrimSpace(d.Text) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "each document requires text or vector",
			})
			return
		}
		if len(d.Vector) > 0 {
			if err := vector.ValidateFinite(d.Vector); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": "invalid vector in document " + itoa(i) + ": " + err.Error(),
				})
				return
			}
		}
	}

	syncParam := r.URL.Query().Get("sync")
	syncWAL := req.Sync || syncParam == "true" || syncParam == "1"

	tenant := callerTenant(r)
	docIDs, err := h.Ingester.IngestDocuments(r.Context(), tenant, colID, docs, syncWAL)
	if err != nil {
		h.writeIngestError(w, err)
		return
	}

	if h.Cache != nil && (colID == "" || colID == collection.DefaultCollectionID) {
		h.Cache.Invalidate()
	}

	writeJSON(w, http.StatusOK, IngestDocumentsResponse{
		Status:  "success",
		Indexed: len(docIDs),
		DocIDs:  docIDs,
	})
}

func (h *Handler) writeIngestError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, collection.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "collection not found"})
	case errors.Is(err, ErrPermissionDenied):
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "permission denied"})
	case errors.Is(err, embedder.ErrExternalEmbedder):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	case errors.Is(err, index.ErrDimensionMismatch),
		errors.Is(err, index.ErrInvalidVector),
		errors.Is(err, collection.ErrInvalidConfig):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	default:
		slog.Error("document ingest failed", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "ingest failed"})
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
