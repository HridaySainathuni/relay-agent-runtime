// Command relay-coordinator runs the Relay gRPC coordinator over a
// local BoltDB journal store.
//
// This is the single-node skeleton: no Raft replication, no auth,
// no TLS. Bind to localhost or a private network only; nothing here
// is safe to expose on an untrusted network (see DESIGN.md).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/HridaySainathuni/relay-agent-runtime/internal/coordinator"
	"github.com/HridaySainathuni/relay-agent-runtime/internal/journal"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50051", "gRPC listen address")
	dbPath := flag.String("db", "relay-journal.db", "BoltDB journal path")
	flag.Parse()

	if err := run(*addr, *dbPath); err != nil {
		log.Fatalf("relay-coordinator: %v", err)
	}
}

func run(addr, dbPath string) error {
	store, err := journal.Open(dbPath)
	if err != nil {
		return fmt.Errorf("open journal %s: %w", dbPath, err)
	}
	defer store.Close()

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}

	coord := coordinator.New(store)
	gs := grpc.NewServer()
	coord.Register(gs)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		coord.SetServing(false)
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

	log.Printf("relay-coordinator: serving relay.v1.RelayCoordinator and grpc.health.v1.Health on %s (journal %s)", lis.Addr(), dbPath)
	if err := gs.Serve(lis); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}
