// quorumd runs one Quorum node.
//
//	quorumd --id n1 --peers n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003 \
//	        --http 127.0.0.1:8001 --data ./data/n1
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bever209/quorum/server"
)

func parsePeers(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", part)
		}
		out[id] = addr
	}
	return out, nil
}

func main() {
	id := flag.String("id", envOr("QUORUM_ID", ""), "node id")
	peers := flag.String("peers", envOr("QUORUM_PEERS", ""), "comma-separated id=host:port for every node, including this one")
	httpAddr := flag.String("http", envOr("QUORUM_HTTP", ""), "address for /status, /metrics and /kv")
	listen := flag.String("listen", envOr("QUORUM_LISTEN", ""), "gRPC listen address (default: this node's address from --peers)")
	data := flag.String("data", envOr("QUORUM_DATA", ""), "data directory (empty = in-memory, not durable)")
	et := flag.Duration("election-timeout", 300*time.Millisecond, "base election timeout")
	hb := flag.Duration("heartbeat", 50*time.Millisecond, "heartbeat interval")
	snapEvery := flag.Uint64("snapshot-every", 10000, "snapshot after this many applied entries (0 = never)")
	verbose := flag.Bool("v", false, "log Raft state changes")
	flag.Parse()

	pm, err := parsePeers(*peers)
	if err != nil || *id == "" || pm[*id] == "" {
		log.Fatalf("need --id and --peers containing it (err=%v)", err)
	}
	if *listen != "" {
		// In containers the advertised address (peer DNS name) differs from
		// the bind address.
		pm = copyWith(pm, *id, *listen)
	}
	cfg := server.Config{ID: *id, Peers: pm, HTTPAddr: *httpAddr, DataDir: *data,
		ElectionTimeout: *et, HeartbeatInterval: *hb, SnapshotEvery: *snapEvery}
	if *verbose {
		cfg.Logf = log.Printf
	}
	s, err := server.Start(cfg)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("quorumd %s: raft+kv on %s, http on %s, data in %q", *id, pm[*id], *httpAddr, *data)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("quorumd %s: shutting down", *id)
	s.Stop()
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func copyWith(m map[string]string, k, v string) map[string]string {
	out := map[string]string{}
	for a, b := range m {
		out[a] = b
	}
	out[k] = v
	return out
}
