package auth

import "net/http"

// LoadShedder limits concurrent requests to prevent resource exhaustion.
// Returns 503 Service Unavailable when at capacity.
type LoadShedder struct {
	semaphore chan struct{}
}

// NewLoadShedder creates a load shedder with the given concurrency limit.
func NewLoadShedder(maxConcurrent int) *LoadShedder {
	if maxConcurrent <= 0 {
		maxConcurrent = 100
	}
	return &LoadShedder{
		semaphore: make(chan struct{}, maxConcurrent),
	}
}

// HTTPMiddleware returns middleware that sheds load when at capacity.
// Health and readiness probes bypass load shedding so orchestrators do not
// restart healthy pods during transient load spikes.
func (l *LoadShedder) HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" || r.URL.Path == "/ready" {
			next.ServeHTTP(w, r)
			return
		}
		select {
		case l.semaphore <- struct{}{}:
			defer func() { <-l.semaphore }()
			next.ServeHTTP(w, r)
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"service overloaded, try again later"}`))
		}
	})
}

// InFlight returns the current number of in-flight requests.
func (l *LoadShedder) InFlight() int {
	return len(l.semaphore)
}
