package gateway

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/efathom/yase/pkg/auth"
	"github.com/efathom/yase/pkg/embedder"
	"github.com/efathom/yase/pkg/index"
	"github.com/stretchr/testify/assert"
)

type stubDeleteSearcher struct{}

func (stubDeleteSearcher) HybridSearch(_ context.Context, _ string, _ []float32, _ map[string]string, _ int) ([]index.ScoredResult, error) {
	return nil, nil
}
func (stubDeleteSearcher) NodeCount() int { return 0 }
func (stubDeleteSearcher) Delete(_ context.Context, _ []uint32, _ map[string]string) (int, error) {
	return 0, nil
}
func (stubDeleteSearcher) DeleteByFilter(_ context.Context, _ map[string]string) (int, error) {
	return 0, nil
}

// Regression test for C-1: registering routes BEFORE SetAuthEnabled(true) must
// still enforce scope checks on DELETE /v1/documents and DELETE /v1/documents/query.
func TestRequireScopeEnforcedRegardlessOfRegistrationOrder(t *testing.T) {
	h := NewHandler(stubDeleteSearcher{}, embedder.NewMockEmbedder(8))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)  // deliberately BEFORE SetAuthEnabled
	h.SetAuthEnabled(true) // mirrors legacy cmd/gateway and cmd/local order

	authn := auth.NewAPIKeyAuthenticator([]auth.APIKeyEntry{
		{Key: "reader-key", TenantID: "t1", Roles: []string{"reader"}},
		{Key: "empty-role-key", TenantID: "t1", Roles: nil},
		{Key: "admin-key", TenantID: "t1", Roles: []string{"admin"}},
	})
	root := Chain(mux, ChainOptions{Authenticator: authn})

	tests := []struct {
		name   string
		method string
		path   string
		body   string
		key    string
		want   int
	}{
		{"reader cannot delete by ID", "DELETE", "/v1/documents", `{"doc_ids":[1]}`, "reader-key", http.StatusForbidden},
		{"reader cannot delete by query", "DELETE", "/v1/documents/query", `{"filters":{"k":"v"}}`, "reader-key", http.StatusForbidden},
		{"admin can delete by ID", "DELETE", "/v1/documents", `{"doc_ids":[1]}`, "admin-key", http.StatusOK},
		{"role-less token denied on /search", "POST", "/search", `{"query":"hello"}`, "empty-role-key", http.StatusForbidden},
		{"role-less token denied on /v1/rag", "POST", "/v1/rag", `{"query":"hello"}`, "empty-role-key", http.StatusForbidden},
		{"reader allowed on /search", "POST", "/search", `{"query":"hello"}`, "reader-key", http.StatusOK},
		{"reader allowed on /v1/rag", "POST", "/v1/rag", `{"query":"hello"}`, "reader-key", http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, bytes.NewBufferString(tt.body))
			req.Header.Set("X-API-Key", tt.key)
			w := httptest.NewRecorder()
			root.ServeHTTP(w, req)
			assert.Equal(t, tt.want, w.Code)
		})
	}
}

func TestRAGInputValidation(t *testing.T) {
	h := NewHandler(stubDeleteSearcher{}, embedder.NewMockEmbedder(8))
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)

	oversized := `{"query":"` + strings.Repeat("a", maxQueryBytes+10) + `"}`
	req := httptest.NewRequest("POST", "/v1/rag", bytes.NewBufferString(oversized))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHealthBypassesLoadShedderAndRateLimiter(t *testing.T) {
	ls := auth.NewLoadShedder(1)
	// Saturate load shedder
	block := make(chan struct{})
	started := make(chan struct{})
	slow := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(started)
			<-block
		}
		w.WriteHeader(http.StatusOK)
	})
	rl := auth.NewRateLimiter(auth.RateLimitConfig{Enabled: true, DefaultSearchQPS: 0.1})
	root := Chain(slow, ChainOptions{LoadShedder: ls, RateLimiter: rl})

	go func() {
		req := httptest.NewRequest("GET", "/slow", nil)
		root.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-started
	defer close(block)

	// Normal traffic is shed with 503
	w503 := httptest.NewRecorder()
	root.ServeHTTP(w503, httptest.NewRequest("GET", "/search", nil))
	assert.Equal(t, http.StatusServiceUnavailable, w503.Code)

	// /health and /ready bypass load shedder and rate limiter
	for _, p := range []string{"/health", "/ready"} {
		w := httptest.NewRecorder()
		root.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
		assert.Equal(t, http.StatusOK, w.Code, "%s must bypass load shedding", p)
	}
}
