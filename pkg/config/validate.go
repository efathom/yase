package config

import (
	"errors"
	"fmt"
	"net"
)

// knownEmbedderProviders are the valid embedder.provider values.
var knownEmbedderProviders = map[string]bool{
	"external": true,
	"mock":     true,
	"ollama":   true,
	"tei":      true,
	"openai":   true,
}

func validatePort(name string, port int, errs *[]error) {
	if port <= 0 || port > 65535 {
		*errs = append(*errs, fmt.Errorf("%s: invalid port %d", name, port))
	}
}

// isLoopbackListenAddr reports whether addr binds only to the loopback
// interface. An empty host (":9080") or 0.0.0.0 binds to every interface.
func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		// No port given — treat the whole value as the host.
		host = addr
	}
	if host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// validateCrawlerMaster ensures the master scheduler API is not exposed
// without a shared secret. /seed and /discover inject crawl targets, so an
// unauthenticated listener on a public interface lets anyone drive the crawler
// at arbitrary URLs.
func validateCrawlerMaster(c *Config, errs *[]error) {
	if c.Crawler.MasterAddr == "" || isLoopbackListenAddr(c.Crawler.MasterAddr) {
		return
	}
	const minTokenLen = 16
	if c.Crawler.MasterToken == "" {
		*errs = append(*errs, fmt.Errorf(
			"crawler.master_token: required when crawler.master_addr (%q) is not loopback",
			c.Crawler.MasterAddr))
		return
	}
	if len(c.Crawler.MasterToken) < minTokenLen {
		*errs = append(*errs, fmt.Errorf(
			"crawler.master_token: must be at least %d characters", minTokenLen))
	}
}

// validateClusterAPI requires a join token whenever the cluster management
// API (join/leave/shard assignment) listens beyond loopback.
func validateClusterAPI(c *Config, errs *[]error) {
	if c.Cluster.HTTPAddr == "" || isLoopbackListenAddr(c.Cluster.HTTPAddr) {
		return
	}
	const minTokenLen = 16
	if len(c.Cluster.JoinToken) < minTokenLen {
		*errs = append(*errs, fmt.Errorf(
			"cluster.join_token: at least %d characters required when cluster.http_addr (%q) is not loopback",
			minTokenLen, c.Cluster.HTTPAddr))
	}
}

// Validate checks the configuration for invalid or missing values.
// Returns an error describing all validation failures.
func (c *Config) Validate() error {
	var errs []error

	// Server
	validatePort("server.grpc_port", c.Server.GRPCPort, &errs)
	validatePort("server.http_port", c.Server.HTTPPort, &errs)
	if c.Server.ShutdownGrace <= 0 {
		errs = append(errs, fmt.Errorf("server.shutdown_grace: must be > 0"))
	}

	// Kafka
	if len(c.Kafka.Brokers) == 0 {
		errs = append(errs, fmt.Errorf("kafka.brokers: must contain at least one broker"))
	}
	if c.Kafka.Topic == "" {
		errs = append(errs, fmt.Errorf("kafka.topic: must not be empty"))
	}
	if c.Kafka.Partitions <= 0 {
		errs = append(errs, fmt.Errorf("kafka.partitions: must be > 0"))
	}
	if c.Kafka.ReplicationFactor <= 0 {
		errs = append(errs, fmt.Errorf("kafka.replication_factor: must be > 0"))
	}

	// Redis
	if c.Redis.Addr == "" {
		errs = append(errs, fmt.Errorf("redis.addr: must not be empty"))
	}

	// Embedder
	if c.Embedder.Dimension <= 0 {
		errs = append(errs, fmt.Errorf("embedder.dimension: must be > 0, got %d", c.Embedder.Dimension))
	}
	if c.Embedder.Provider == "" {
		errs = append(errs, fmt.Errorf("embedder.provider: must not be empty"))
	} else if !knownEmbedderProviders[c.Embedder.Provider] {
		errs = append(errs, fmt.Errorf("embedder.provider: unknown provider %q", c.Embedder.Provider))
	}

	// Index
	if c.Index.ArenaSize == 0 {
		errs = append(errs, fmt.Errorf("index.arena_size_bytes: must be > 0"))
	}
	if c.Index.CentroidRate <= 0 {
		errs = append(errs, fmt.Errorf("index.centroid_rate: must be > 0, got %d", c.Index.CentroidRate))
	}
	validatePort("index.grpc_port", c.Index.GRPCPort, &errs)

	// HNSW
	if c.HNSW.M < 2 {
		errs = append(errs, fmt.Errorf("hnsw.m: must be >= 2, got %d", c.HNSW.M))
	}
	if c.HNSW.Mmax0 < c.HNSW.M {
		errs = append(errs, fmt.Errorf("hnsw.mmax0: must be >= m (%d), got %d", c.HNSW.M, c.HNSW.Mmax0))
	}
	if c.HNSW.EfConstruction <= 0 {
		errs = append(errs, fmt.Errorf("hnsw.ef_construction: must be > 0, got %d", c.HNSW.EfConstruction))
	}
	if c.HNSW.EfSearch <= 0 {
		errs = append(errs, fmt.Errorf("hnsw.ef_search: must be > 0, got %d", c.HNSW.EfSearch))
	}

	// Crawler
	if c.Crawler.MaxWorkers <= 0 {
		errs = append(errs, fmt.Errorf("crawler.max_workers: must be > 0, got %d", c.Crawler.MaxWorkers))
	}
	if c.Crawler.MaxRetries < 0 {
		errs = append(errs, fmt.Errorf("crawler.max_retries: must be >= 0"))
	}
	validateCrawlerMaster(c, &errs)

	// TLS
	if c.TLS.Enabled {
		if c.TLS.CertPath == "" {
			errs = append(errs, fmt.Errorf("tls.cert_path: required when TLS enabled"))
		}
		if c.TLS.KeyPath == "" {
			errs = append(errs, fmt.Errorf("tls.key_path: required when TLS enabled"))
		}
		if c.TLS.ClientAuth && c.TLS.CAPath == "" {
			errs = append(errs, fmt.Errorf("tls.ca_path: required when tls.client_auth is enabled"))
		}
	}

	// Auth
	if c.Auth.Enabled {
		switch c.Auth.Method {
		case "api_key":
			if len(c.Auth.APIKeys) == 0 {
				errs = append(errs, fmt.Errorf("auth.api_keys: at least one API key required when method=api_key"))
			}
			for i, k := range c.Auth.APIKeys {
				if k.Key == "" {
					errs = append(errs, fmt.Errorf("auth.api_keys[%d].key: must not be empty", i))
				}
			}
		case "jwt":
			if c.Auth.JWT.Secret == "" && c.Auth.JWT.PublicKeyPath == "" && c.Auth.JWT.JWKSURL == "" {
				errs = append(errs, fmt.Errorf("auth.jwt: one of secret, public_key_path or jwks_url is required when method=jwt"))
			}
			if c.Auth.JWT.Secret != "" && len(c.Auth.JWT.Secret) < 16 {
				errs = append(errs, fmt.Errorf("auth.jwt.secret: must be at least 16 characters"))
			}
		case "none", "":
			errs = append(errs, fmt.Errorf("auth.method: must be \"api_key\" or \"jwt\" when auth.enabled is true"))
		default:
			errs = append(errs, fmt.Errorf("auth.method: unknown method %q", c.Auth.Method))
		}
	}

	// Reranker
	if c.Reranker.Enabled {
		if c.Reranker.Candidates <= 0 {
			errs = append(errs, fmt.Errorf("reranker.candidates: must be > 0 when enabled"))
		}
		if c.Reranker.Provider == "" {
			errs = append(errs, fmt.Errorf("reranker.provider: must not be empty when enabled"))
		}
	}

	// Collections
	if c.Collections.BasePath == "" {
		errs = append(errs, fmt.Errorf("collections.base_path: must not be empty"))
	}
	if c.Collections.DefaultCollection == "" {
		errs = append(errs, fmt.Errorf("collections.default_collection: must not be empty"))
	}

	// Cluster
	validatePort("cluster.shard_port", c.Cluster.ShardPort, &errs)
	validateClusterAPI(c, &errs)

	if b := c.RateLimit.Backend; b != "" && b != "memory" && b != "redis" {
		errs = append(errs, fmt.Errorf("rate_limit.backend: must be memory or redis, got %q", b))
	}

	// Index maintenance
	if c.Index.CompactDeadRatio < 0 || c.Index.CompactDeadRatio > 1 {
		errs = append(errs, fmt.Errorf("index.compact_dead_ratio: must be within [0, 1], got %v", c.Index.CompactDeadRatio))
	}
	if c.Index.DefaultTTL < 0 {
		errs = append(errs, fmt.Errorf("index.default_ttl: must be >= 0"))
	}
	if c.Kafka.Workers < 0 || c.Kafka.MaxAttempts < 0 {
		errs = append(errs, fmt.Errorf("kafka.workers / kafka.max_attempts: must be >= 0"))
	}

	// Connectors
	if c.Connectors.HTTPPort != 0 {
		validatePort("connectors.http_port", c.Connectors.HTTPPort, &errs)
	}

	return errors.Join(errs...)
}
