// Command relay-coordinator runs the Relay gRPC coordinator.
//
// Without cluster flags it serves the single-node BoltDB journal.
// With -node-id, -raft-addr, and -peers it serves a Raft-replicated
// journal (internal/raftjournal): writes and replay reads go to the
// leader, and a follower answers UNAVAILABLE with a leader hint.
// Every cluster member is started with the same peer list; a member
// restarting on its data directory resumes from disk.
//
// OpenTelemetry spans (one trace per run, across restarts) export
// when OTEL_TRACES_EXPORTER is stdout or otlp, or when
// OTEL_EXPORTER_OTLP_ENDPOINT is set; OTEL_SERVICE_NAME overrides
// the service name. Default is no exporter, spans are no-ops.
//
// Prometheus metrics are served at /metrics on -metrics-addr
// (default 127.0.0.1:9090; empty disables). They count
// coordinator-observed runs, steps, resumes, duplicate side
// effects prevented, and resume recovery time; see
// internal/metrics for the exact definitions.
//
// No auth, no TLS. Bind to localhost or a private network only;
// nothing here is safe to expose on an untrusted network (see
// DESIGN.md).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/raftjournal"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/tracing"
)

type options struct {
	addr        string
	metricsAddr string
	dbPath      string
	nodeID      string
	raftAddr    string
	raftData    string
	peers       string
}

func main() {
	var opts options
	flag.StringVar(&opts.addr, "addr", "127.0.0.1:50051", "gRPC listen address")
	flag.StringVar(&opts.metricsAddr, "metrics-addr", "127.0.0.1:9090", "Prometheus /metrics listen address; empty disables")
	flag.StringVar(&opts.dbPath, "db", "relay-journal.db", "BoltDB journal path (single-node mode)")
	flag.StringVar(&opts.nodeID, "node-id", "", "Raft server ID; empty runs a single node without replication")
	flag.StringVar(&opts.raftAddr, "raft-addr", "", "Raft listen/advertise address, for example node1:7000 (cluster mode)")
	flag.StringVar(&opts.raftData, "raft-data", "", "directory holding Raft state and the journal (cluster mode)")
	flag.StringVar(&opts.peers, "peers", "", "comma-separated id=addr list of every cluster member, including this node (cluster mode)")
	flag.Parse()

	if err := run(opts); err != nil {
		log.Fatalf("relay-coordinator: %v", err)
	}
}

func run(opts options) error {
	shutdownTracing, err := tracing.Setup(context.Background())
	if err != nil {
		return err
	}
	defer func() {
		if err := shutdownTracing(context.Background()); err != nil {
			log.Printf("relay-coordinator: shutdown tracing: %v", err)
		}
	}()

	peers, err := parseClusterFlags(opts.nodeID, opts.raftAddr, opts.peers)
	if err != nil {
		return err
	}

	var store coordinator.JournalStore
	var shutdown func() error
	description := ""
	if opts.nodeID == "" {
		journalStore, err := journal.Open(opts.dbPath)
		if err != nil {
			return fmt.Errorf("open journal %s: %w", opts.dbPath, err)
		}
		store = journalStore
		shutdown = journalStore.Close
		description = fmt.Sprintf("single-node journal %s", opts.dbPath)
	} else {
		if opts.raftData == "" {
			return fmt.Errorf("-raft-data is required in cluster mode")
		}
		node, err := raftjournal.New(raftjournal.Config{
			ID:        opts.nodeID,
			Address:   opts.raftAddr,
			DataDir:   opts.raftData,
			Peers:     peers,
			LogOutput: os.Stderr,
		})
		if err != nil {
			return fmt.Errorf("start raft journal node: %w", err)
		}
		store = node
		shutdown = node.Shutdown
		description = fmt.Sprintf("raft node %s on %s, cluster of %d, data %s",
			opts.nodeID, opts.raftAddr, len(peers), opts.raftData)
	}
	defer func() {
		if err := shutdown(); err != nil {
			log.Printf("relay-coordinator: shutdown store: %v", err)
		}
	}()

	lis, err := net.Listen("tcp", opts.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", opts.addr, err)
	}

	coord := coordinator.New(store)
	gs := grpc.NewServer()
	coord.Register(gs)

	var metricsServer *http.Server
	if opts.metricsAddr != "" {
		metricsLis, err := net.Listen("tcp", opts.metricsAddr)
		if err != nil {
			return fmt.Errorf("listen metrics %s: %w", opts.metricsAddr, err)
		}
		mux := http.NewServeMux()
		mux.Handle("/metrics", coord.MetricsHandler())
		metricsServer = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			if err := metricsServer.Serve(metricsLis); err != nil && err != http.ErrServerClosed {
				log.Printf("relay-coordinator: metrics server: %v", err)
			}
		}()
		log.Printf("relay-coordinator: serving Prometheus metrics on http://%s/metrics", metricsLis.Addr())
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		coord.SetServing(false)
		if metricsServer != nil {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := metricsServer.Shutdown(shutdownCtx); err != nil {
				log.Printf("relay-coordinator: shutdown metrics server: %v", err)
			}
		}
		done := make(chan struct{})
		go func() {
			gs.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			gs.Stop()
		}
	}()

	log.Printf("relay-coordinator: serving relay.v1.RelayCoordinator and grpc.health.v1.Health on %s (%s)", lis.Addr(), description)
	if err := gs.Serve(lis); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

// parseClusterFlags validates the cluster flags and returns the
// peer list. All three flags must be set together, or none of them
// (single-node mode, which returns nil, nil). The peer list must
// include this node with the same address as -raft-addr, because
// Raft identifies members by that address.
func parseClusterFlags(nodeID, raftAddr, peersFlag string) ([]raftjournal.Server, error) {
	if nodeID == "" && raftAddr == "" && peersFlag == "" {
		return nil, nil
	}
	if nodeID == "" || raftAddr == "" || peersFlag == "" {
		return nil, fmt.Errorf("-node-id, -raft-addr, and -peers must be set together")
	}
	peers, err := parsePeers(peersFlag)
	if err != nil {
		return nil, err
	}
	for _, p := range peers {
		if p.ID == nodeID {
			if p.Address != raftAddr {
				return nil, fmt.Errorf("peer %s has address %s, but -raft-addr is %s", nodeID, p.Address, raftAddr)
			}
			return peers, nil
		}
	}
	return nil, fmt.Errorf("peer list does not include this node (%s)", nodeID)
}

// parsePeers parses "id=addr,id=addr" into Raft servers, rejecting
// empty entries and duplicate IDs or addresses.
func parsePeers(s string) ([]raftjournal.Server, error) {
	var peers []raftjournal.Server
	ids := map[string]bool{}
	addrs := map[string]bool{}
	for _, entry := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("peer %q is not id=addr", entry)
		}
		if ids[id] {
			return nil, fmt.Errorf("duplicate peer ID %q", id)
		}
		if addrs[addr] {
			return nil, fmt.Errorf("duplicate peer address %q", addr)
		}
		ids[id] = true
		addrs[addr] = true
		peers = append(peers, raftjournal.Server{ID: id, Address: addr})
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("peer list is empty")
	}
	return peers, nil
}
