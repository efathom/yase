package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/efathom/yase/pkg/connector"

	_ "github.com/efathom/yase/internal/connector/twitter"
)

func TestTwitterConnectorE2E(t *testing.T) {
	// Fake X API v2 server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.URL.Path == "/2/users/me":
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data": map[string]string{"id": "123", "username": "testuser"},
			})

		case r.URL.Path == "/2/users/by":
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data": []map[string]string{
					{"id": "456", "username": "godev"},
				},
			})

		case r.URL.Path == "/2/users/456/tweets":
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data": []map[string]interface{}{
					{
						"id":         "tweet-001",
						"text":       "Go 1.26 is out! Great improvements to the standard library. #golang",
						"author_id":  "456",
						"created_at": "2026-03-28T10:00:00.000Z",
						"public_metrics": map[string]int{
							"retweet_count": 42,
							"reply_count":   15,
							"like_count":    128,
							"quote_count":   7,
						},
					},
					{
						"id":         "tweet-002",
						"text":       "Just shipped YASE v2.0 — now with cross-encoder reranking and BBQ search!",
						"author_id":  "456",
						"created_at": "2026-03-28T12:00:00.000Z",
						"public_metrics": map[string]int{
							"retweet_count": 89,
							"reply_count":   31,
							"like_count":    256,
							"quote_count":   12,
						},
					},
				},
				"meta": map[string]interface{}{
					"result_count": 2,
					"newest_id":    "tweet-002",
					"oldest_id":    "tweet-001",
				},
			})

		case r.URL.Path == "/2/tweets/search/recent":
			json.NewEncoder(w).Encode(map[string]interface{}{
				"data": []map[string]interface{}{
					{
						"id":         "tweet-100",
						"text":       "HNSW is the best algorithm for approximate nearest neighbor search",
						"author_id":  "789",
						"created_at": "2026-03-28T14:00:00.000Z",
					},
				},
				"meta": map[string]interface{}{
					"result_count": 1,
					"newest_id":    "tweet-100",
				},
			})

		default:
			w.WriteHeader(404)
			json.NewEncoder(w).Encode(map[string]string{"error": "not found: " + r.URL.Path})
		}
	}))
	defer server.Close()

	// Create connector pointing to the local httptest fake X API v2 server
	conn, err := connector.DefaultRegistry.Create(connector.ConnectorConfig{
		Type: "twitter",
		Config: map[string]interface{}{
			"base_url":       server.URL + "/2",
			"usernames":      []interface{}{"godev"},
			"search_queries": []interface{}{"#hnsw"},
			"max_results":    100,
		},
		Auth: &connector.AuthConfig{
			Method: connector.AuthBearer,
			APIKey: "test-bearer-token",
		},
	})
	if err != nil {
		t.Fatalf("Create twitter connector: %v", err)
	}
	defer conn.Close()

	ctx := context.Background()

	// Test Validate against fake server
	if err := conn.Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Test discovery
	catalog, err := conn.Discover(ctx)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(catalog.Streams) != 2 {
		t.Fatalf("expected 2 streams (timelines + search), got %d", len(catalog.Streams))
	}

	// Verify stream names
	streamNames := make(map[string]bool)
	for _, s := range catalog.Streams {
		streamNames[s.Name] = true
	}
	if !streamNames["timelines"] {
		t.Error("expected 'timelines' stream")
	}
	if !streamNames["search"] {
		t.Error("expected 'search' stream")
	}

	// Read both streams from fake server
	state := connector.NewSyncState()
	records, errs := conn.Read(ctx, []connector.ConfiguredStream{
		{Name: "timelines", SyncMode: connector.FullRefresh},
		{Name: "search", SyncMode: connector.FullRefresh},
	}, state)

	var collected []connector.Record
	for r := range records {
		collected = append(collected, r)
	}
	for err := range errs {
		t.Errorf("Read error: %v", err)
	}
	if len(collected) != 3 {
		t.Fatalf("expected 3 tweets (2 timeline + 1 search), got %d", len(collected))
	}
}

func TestTwitterConnectorRegistered(t *testing.T) {
	types := connector.DefaultRegistry.List()
	found := false
	for _, typ := range types {
		if typ == "twitter" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("twitter connector not registered. Available: %v", types)
	}
}

func TestMySQLConnectorRegistered(t *testing.T) {
	types := connector.DefaultRegistry.List()
	found := false
	for _, typ := range types {
		if typ == "mysql" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("mysql connector not registered. Available: %v", types)
	}
}
