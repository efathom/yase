package gateway

import (
	"log/slog"
	"net/http"
	"runtime/debug"

	"github.com/efathom/yase/pkg/auth"
)

// Recover returns middleware that recovers from panics in handlers, logging
// the panic and returning a 500 JSON response instead of resetting the connection.
func Recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				slog.Error("panic recovered in HTTP handler",
					"panic", rec,
					"path", r.URL.Path,
					"stack", string(debug.Stack()),
				)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// BodyLimit caps the request body size for all downstream handlers.
func BodyLimit(limit int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, limit)
			next.ServeHTTP(w, r)
		})
	}
}

// requireScope returns a middleware that enforces a scope when auth enforcement
// is enabled. Checking h.authEnabled at request time guarantees that route
// registration order cannot silently disable authorization.
func (h *Handler) requireScope(scope string, next http.Handler) http.Handler {
	guarded := auth.RequireScope(scope)(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !h.authEnabled {
			next.ServeHTTP(w, r)
			return
		}
		guarded.ServeHTTP(w, r)
	})
}
