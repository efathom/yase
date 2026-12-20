// yase-ctl is the CLI for managing a YASE cluster and gateway collections.
//
// Usage:
//
//	yase-ctl --addr http://localhost:9100 status
//	yase-ctl --addr http://localhost:9100 topology
//	yase-ctl --addr http://localhost:9100 alias create --name prod --shards 0,1,2
//	yase-ctl --addr http://localhost:9100 alias delete --name prod
//	yase-ctl --addr http://localhost:9100 shard assign --shard 0 --replicas node-0,node-1
//	yase-ctl --addr http://localhost:9100 node join --node-id node-1 --raft-addr localhost:7001 --shard-addr localhost:50054
//	yase-ctl --addr http://localhost:9100 node remove --node-id node-1
//	yase-ctl --addr http://localhost:8000 collection create --id products --name Products --provider external --vec-dim 4
//	yase-ctl --addr http://localhost:8000 ingest --collection products --text "shoes" --vector 1,0,0,0 --sync
//	yase-ctl --addr http://localhost:8000 search --collection products --vector 1,0,0,0 --top-k 5
//	yase-ctl --addr http://localhost:8000 search --collections products,docs --vectors products=1,0,0,0 --vectors docs=0,1,0,0,0,0
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/efathom/yase/internal/consensus"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	addr := ""
	args := os.Args[1:]

	// Parse leading global flags (--addr, --api-key)
	for len(args) > 0 {
		switch args[0] {
		case "--addr":
			if len(args) < 3 {
				usage()
				os.Exit(1)
			}
			addr = args[1]
			args = args[2:]
		case "--api-key":
			if len(args) < 3 {
				usage()
				os.Exit(1)
			}
			apiKey = args[1]
			args = args[2:]
		default:
			goto doneFlags
		}
	}
doneFlags:

	if len(args) == 0 {
		usage()
		os.Exit(1)
	}

	cmd := args[0]
	args = args[1:]

	if addr == "" {
		switch cmd {
		case "collection", "ingest", "search":
			addr = "http://localhost:8000"
		default:
			addr = "http://localhost:9100"
		}
	}
	addr = strings.TrimRight(addr, "/")

	var err error
	switch cmd {
	case "status":
		err = doGet(addr + "/cluster/status")
	case "topology":
		err = doGet(addr + "/cluster/topology")
	case "alias":
		err = handleAlias(addr, args)
	case "shard":
		err = handleShard(addr, args)
	case "node":
		err = handleNode(addr, args)
	case "collection":
		err = handleCollection(addr, args)
	case "ingest":
		err = handleIngest(addr, args)
	case "search":
		err = handleSearch(addr, args)
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n", cmd)
		usage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func handleAlias(addr string, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("alias subcommand required: create, delete")
	}
	switch args[0] {
	case "create":
		name, shards := "", ""
		filters := map[string]string{}
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				break
			}
			switch args[i] {
			case "--name":
				name = args[i+1]
			case "--shards":
				shards = args[i+1]
			case "--filter":
				parts := strings.SplitN(args[i+1], "=", 2)
				if len(parts) == 2 {
					filters[parts[0]] = parts[1]
				}
			}
		}
		if name == "" || shards == "" {
			return fmt.Errorf("--name and --shards required")
		}
		shardIDs, err := parseUint32List(shards)
		if err != nil {
			return err
		}
		body := map[string]any{"name": name, "shard_ids": shardIDs}
		if len(filters) > 0 {
			body["filters"] = filters
		}
		return doPost(addr+"/cluster/alias", body)

	case "delete":
		name := ""
		for i := 1; i < len(args); i += 2 {
			if args[i] == "--name" && i+1 < len(args) {
				name = args[i+1]
			}
		}
		if name == "" {
			return fmt.Errorf("--name required")
		}
		return doDelete(addr + "/cluster/alias?name=" + name)

	default:
		return fmt.Errorf("unknown alias subcommand: %s", args[0])
	}
}

func handleShard(addr string, args []string) error {
	if len(args) == 0 || args[0] != "assign" {
		return fmt.Errorf("usage: shard assign --shard ID --replicas node-0,node-1")
	}
	shardID, replicas := "", ""
	for i := 1; i < len(args); i += 2 {
		if i+1 >= len(args) {
			break
		}
		switch args[i] {
		case "--shard":
			shardID = args[i+1]
		case "--replicas":
			replicas = args[i+1]
		}
	}
	if shardID == "" || replicas == "" {
		return fmt.Errorf("--shard and --replicas required")
	}
	sid, err := strconv.ParseUint(shardID, 10, 32)
	if err != nil {
		return fmt.Errorf("invalid shard ID: %v", err)
	}
	return doPost(addr+"/cluster/shard/assign", map[string]any{
		"shard_id": uint32(sid),
		"replicas": strings.Split(replicas, ","),
	})
}

func handleNode(addr string, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("node subcommand required: join, remove")
	}
	switch args[0] {
	case "join":
		nodeID, raftAddr, shardAddr := "", "", ""
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				break
			}
			switch args[i] {
			case "--node-id":
				nodeID = args[i+1]
			case "--raft-addr":
				raftAddr = args[i+1]
			case "--shard-addr":
				shardAddr = args[i+1]
			}
		}
		if nodeID == "" || raftAddr == "" {
			return fmt.Errorf("--node-id and --raft-addr required")
		}
		return doPost(addr+"/cluster/join", map[string]string{
			"node_id": nodeID, "raft_addr": raftAddr, "shard_addr": shardAddr,
		})

	case "remove":
		nodeID := ""
		for i := 1; i < len(args); i += 2 {
			if args[i] == "--node-id" && i+1 < len(args) {
				nodeID = args[i+1]
			}
		}
		if nodeID == "" {
			return fmt.Errorf("--node-id required")
		}
		return doPost(addr+"/cluster/leave", map[string]string{"node_id": nodeID})

	default:
		return fmt.Errorf("unknown node subcommand: %s", args[0])
	}
}

func handleCollection(addr string, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("collection subcommand required: list, create, get, stats, delete")
	}
	switch args[0] {
	case "list":
		return doGet(addr + "/v1/collections")

	case "create":
		id, name, provider, model, baseURL := "", "", "", "", ""
		vecDim := 0
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				break
			}
			switch args[i] {
			case "--id":
				id = args[i+1]
			case "--name":
				name = args[i+1]
			case "--provider":
				provider = args[i+1]
			case "--model":
				model = args[i+1]
			case "--base-url":
				baseURL = args[i+1]
			case "--vec-dim":
				d, err := strconv.Atoi(args[i+1])
				if err != nil || d <= 0 {
					return fmt.Errorf("invalid --vec-dim %q", args[i+1])
				}
				vecDim = d
			}
		}
		if id == "" || name == "" {
			return fmt.Errorf("--id and --name required")
		}
		cfg := map[string]any{}
		if vecDim > 0 {
			cfg["vec_dim"] = vecDim
		}
		if provider != "" || model != "" || baseURL != "" {
			emb := map[string]any{}
			if provider != "" {
				emb["provider"] = provider
			}
			if model != "" {
				emb["model"] = model
			}
			if baseURL != "" {
				emb["base_url"] = baseURL
			}
			if vecDim > 0 {
				emb["dimension"] = vecDim
			}
			cfg["embedder"] = emb
		}
		body := map[string]any{"id": id, "name": name}
		if len(cfg) > 0 {
			body["config"] = cfg
		}
		return doPost(addr+"/v1/collections", body)

	case "get", "stats", "delete":
		id := ""
		for i := 1; i < len(args); i += 2 {
			if args[i] == "--id" && i+1 < len(args) {
				id = args[i+1]
			}
		}
		if id == "" {
			return fmt.Errorf("--id required")
		}
		switch args[0] {
		case "get":
			return doGet(addr + "/v1/collections/" + id)
		case "stats":
			return doGet(addr + "/v1/collections/" + id + "/stats")
		case "delete":
			return doDelete(addr + "/v1/collections/" + id)
		}
		return nil

	default:
		return fmt.Errorf("unknown collection subcommand: %s", args[0])
	}
}

func handleIngest(addr string, args []string) error {
	colID, text, vecStr := "", "", ""
	var docID *uint32
	meta := map[string]string{}
	syncWAL := false

	for i := 0; i < len(args); i++ {
		if args[i] == "--sync" {
			syncWAL = true
			continue
		}
		if i+1 >= len(args) {
			break
		}
		switch args[i] {
		case "--collection":
			colID = args[i+1]
			i++
		case "--id":
			v, err := strconv.ParseUint(args[i+1], 10, 32)
			if err != nil {
				return fmt.Errorf("invalid --id %q: %v", args[i+1], err)
			}
			u := uint32(v)
			docID = &u
			i++
		case "--text":
			text = args[i+1]
			i++
		case "--vector":
			vecStr = args[i+1]
			i++
		case "--meta":
			parts := strings.SplitN(args[i+1], "=", 2)
			if len(parts) == 2 {
				meta[parts[0]] = parts[1]
			}
			i++
		}
	}

	doc := map[string]any{}
	if docID != nil {
		doc["id"] = *docID
	}
	if text != "" {
		doc["text"] = text
	}
	if vecStr != "" {
		vec, err := parseFloat32List(vecStr)
		if err != nil {
			return err
		}
		doc["vector"] = vec
	}
	if len(meta) > 0 {
		doc["metadata"] = meta
	}
	if len(doc) == 0 {
		return fmt.Errorf("--text or --vector required")
	}

	body := map[string]any{"documents": []any{doc}}
	if syncWAL {
		body["sync"] = true
	}
	path := "/v1/documents"
	if colID != "" {
		path = "/v1/collections/" + colID + "/documents"
	}
	return doPost(addr+path, body)
}

func handleSearch(addr string, args []string) error {
	colID, colsStr, query, vecStr := "", "", "", ""
	topK := 10
	filters := map[string]string{}
	queryVectors := map[string][]float32{}

	for i := 0; i < len(args); i += 2 {
		if i+1 >= len(args) {
			break
		}
		switch args[i] {
		case "--collection":
			colID = args[i+1]
		case "--collections":
			colsStr = args[i+1]
		case "--query":
			query = args[i+1]
		case "--vector":
			vecStr = args[i+1]
		case "--vectors":
			parts := strings.SplitN(args[i+1], "=", 2)
			if len(parts) != 2 || parts[0] == "" {
				return fmt.Errorf("invalid --vectors %q (want col=v1,v2,...)", args[i+1])
			}
			v, err := parseFloat32List(parts[1])
			if err != nil {
				return err
			}
			queryVectors[parts[0]] = v
		case "--filter":
			parts := strings.SplitN(args[i+1], "=", 2)
			if len(parts) == 2 {
				filters[parts[0]] = parts[1]
			}
		case "--top-k":
			k, err := strconv.Atoi(args[i+1])
			if err != nil || k <= 0 {
				return fmt.Errorf("invalid --top-k %q", args[i+1])
			}
			topK = k
		}
	}

	body := map[string]any{"top_k": topK}
	if query != "" {
		body["query"] = query
	}
	if vecStr != "" {
		v, err := parseFloat32List(vecStr)
		if err != nil {
			return err
		}
		body["query_vector"] = v
	}
	if len(filters) > 0 {
		body["filters"] = filters
	}

	if colsStr != "" || len(queryVectors) > 0 {
		if colsStr != "" {
			body["collections"] = strings.Split(colsStr, ",")
		}
		if len(queryVectors) > 0 {
			body["query_vectors"] = queryVectors
		}
		return doPost(addr+"/v1/collections/search", body)
	}
	if colID != "" {
		return doPost(addr+"/v1/collections/"+colID+"/search", body)
	}
	return doPost(addr+"/search", body)
}

// ── HTTP helpers ──

// clusterToken is sent with every request when YASE_CLUSTER_JOIN_TOKEN is set.
var clusterToken = os.Getenv("YASE_CLUSTER_JOIN_TOKEN")

// apiKey is sent as X-API-Key when --api-key or YASE_API_KEY is set.
var apiKey = os.Getenv("YASE_API_KEY")

var httpClient = &http.Client{Timeout: 30 * time.Second}

func do(method, url string, body any) error {
	var rdr io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if clusterToken != "" {
		req.Header.Set(consensus.TokenHeader, clusterToken)
	}
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("unauthorized: set YASE_CLUSTER_JOIN_TOKEN or --api-key / YASE_API_KEY")
	}
	_ = printJSON(resp.Body)
	if resp.StatusCode >= 400 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}

func doGet(url string) error            { return do(http.MethodGet, url, nil) }
func doPost(url string, body any) error { return do(http.MethodPost, url, body) }
func doDelete(url string) error         { return do(http.MethodDelete, url, nil) }

func printJSON(r io.Reader) error {
	data, _ := io.ReadAll(r)
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, data, "", "  "); err != nil {
		fmt.Println(string(data))
		return nil
	}
	fmt.Println(pretty.String())
	return nil
}

func parseUint32List(s string) ([]uint32, error) {
	parts := strings.Split(s, ",")
	result := make([]uint32, len(parts))
	for i, p := range parts {
		v, err := strconv.ParseUint(strings.TrimSpace(p), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid shard ID %q: %v", p, err)
		}
		result[i] = uint32(v)
	}
	return result, nil
}

func parseFloat32List(s string) ([]float32, error) {
	parts := strings.Split(s, ",")
	result := make([]float32, len(parts))
	for i, p := range parts {
		v, err := strconv.ParseFloat(strings.TrimSpace(p), 32)
		if err != nil {
			return nil, fmt.Errorf("invalid float %q: %v", p, err)
		}
		result[i] = float32(v)
	}
	return result, nil
}

func usage() {
	fmt.Fprintln(os.Stderr, `yase-ctl — YASE cluster and gateway CLI

Usage:
  yase-ctl [--addr http://host:port] [--api-key KEY] <command> [args]

Cluster Commands (default --addr http://localhost:9100):
  status                              Show cluster status
  topology                            Show full cluster topology
  alias create --name NAME --shards 0,1,2 [--filter key=val]
  alias delete --name NAME
  shard assign --shard ID --replicas node-0,node-1
  node join --node-id ID --raft-addr HOST:PORT [--shard-addr HOST:PORT]
  node remove --node-id ID

Gateway / Collection Commands (default --addr http://localhost:8000):
  collection list
  collection create --id ID --name NAME [--provider external|tei|ollama|openai|mock] [--vec-dim N] [--model MODEL]
  collection get --id ID
  collection stats --id ID
  collection delete --id ID
  ingest [--collection ID] [--id DOCID] [--text TEXT] [--vector 0.1,0.2,...] [--meta k=v] [--sync]
  search [--collection ID] [--collections c1,c2] [--query TEXT] [--vector 0.1,0.2,...] [--vectors col=0.1,0.2] [--filter k=v] [--top-k N]`)
}
