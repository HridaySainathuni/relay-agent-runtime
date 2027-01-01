package deploy

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The compose cluster is wiring, and wiring drifts silently: a peer
// address that no longer matches -raft-addr, a published Raft port, a
// tracing default that disables the exporter. These tests read the
// committed files and assert the agreements the coordinator depends
// on. They do not start Docker; deploy/validate-compose.sh runs the
// same checks plus `docker compose config -q` when Docker exists.

func readRepoFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(b)
}

func TestComposeClusterWiring(t *testing.T) {
	compose := readRepoFile(t, "docker-compose.yml")

	peers := "node1=node1:7000,node2=node2:7000,node3=node3:7000"
	if !strings.Contains(compose, peers) {
		t.Fatalf("compose peer list does not name all three nodes: want %q", peers)
	}
	if n := strings.Count(compose, "*peers"); n != 3 {
		t.Fatalf("shared peer list used %d times, want 3 (one per node)", n)
	}

	nodes := []struct {
		id         string
		grpcPort   string
		metricPort string
	}{
		{"node1", "50051", "9091"},
		{"node2", "50052", "9092"},
		{"node3", "50053", "9093"},
	}
	for _, node := range nodes {
		if !regexp.MustCompile(`(?m)^  ` + node.id + `:$`).MatchString(compose) {
			t.Errorf("compose does not define service %s", node.id)
		}
		for _, want := range []string{
			`"-node-id", "` + node.id + `"`,
			`"-raft-addr", "` + node.id + `:7000"`,
			`"127.0.0.1:` + node.grpcPort + `:50051"`,
			`"127.0.0.1:` + node.metricPort + `:9090"`,
			node.id + "-data:/data",
			`OTEL_SERVICE_NAME: "relay-coordinator-` + node.id + `"`,
		} {
			if !strings.Contains(compose, want) {
				t.Errorf("%s: compose missing %s", node.id, want)
			}
		}
		if !regexp.MustCompile(`(?m)^  ` + node.id + `-data:$`).MatchString(compose) {
			t.Errorf("volume %s-data is not declared", node.id)
		}
	}

	for _, want := range []string{
		`"-addr", "0.0.0.0:50051"`,
		`"-metrics-addr", "0.0.0.0:9090"`,
		`"-raft-data", "/data"`,
		"http://localhost:9090/metrics",
		"OTEL_TRACES_EXPORTER",
		"OTEL_EXPORTER_OTLP_ENDPOINT",
	} {
		if !strings.Contains(compose, want) {
			t.Errorf("compose missing %s", want)
		}
	}

	// The Raft port stays on the Compose network: no published
	// mapping (host:container) may target it. Peer and -raft-addr
	// addresses name it without a host-port segment, so they do
	// not match this pattern.
	if regexp.MustCompile(`"(?:[^"]*:[0-9]+|7000):7000"`).MatchString(compose) {
		t.Error("compose publishes the raft port 7000 to the host")
	}
	// No restart policy: a killed leader must stay dead until the
	// operator (or chaos harness) restarts it on its volume.
	if strings.Contains(compose, "restart:") {
		t.Error("compose sets a restart policy; a killed node would come back on its own")
	}
	// An exporter default of "none" would override the
	// endpoint-alone-selects-otlp rule in internal/tracing.
	if strings.Contains(compose, "${OTEL_TRACES_EXPORTER:-none}") {
		t.Error("OTEL_TRACES_EXPORTER defaults to none, which disables endpoint-only otlp")
	}
}

func TestDockerfileBuildsCoordinator(t *testing.T) {
	dockerfile := readRepoFile(t, "Dockerfile")
	for _, want := range []string{
		"./cmd/relay-coordinator",
		"CGO_ENABLED=0",
		"USER relay",
		`VOLUME ["/data"]`,
		"EXPOSE 50051 7000 9090",
		`ENTRYPOINT ["/usr/local/bin/relay-coordinator"]`,
	} {
		if !strings.Contains(dockerfile, want) {
			t.Errorf("Dockerfile missing %s", want)
		}
	}
	readRepoFile(t, ".dockerignore")
}
