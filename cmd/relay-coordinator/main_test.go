package main

import "testing"

func TestParseClusterFlags(t *testing.T) {
	peers, err := parseClusterFlags("", "", "")
	if err != nil || peers != nil {
		t.Fatalf("single-node: peers=%v err=%v, want nil, nil", peers, err)
	}

	peers, err = parseClusterFlags("node1", "127.0.0.1:7001",
		"node1=127.0.0.1:7001,node2=127.0.0.1:7002,node3=127.0.0.1:7003")
	if err != nil || len(peers) != 3 {
		t.Fatalf("cluster: peers=%v err=%v, want 3 peers", peers, err)
	}

	for name, args := range map[string][3]string{
		"missing peers":    {"node1", "127.0.0.1:7001", ""},
		"missing addr":     {"node1", "", "node1=127.0.0.1:7001"},
		"self not in list": {"node9", "127.0.0.1:7009", "node1=127.0.0.1:7001"},
		"addr mismatch":    {"node1", "127.0.0.1:7999", "node1=127.0.0.1:7001"},
		"duplicate id":     {"node1", "127.0.0.1:7001", "node1=127.0.0.1:7001,node1=127.0.0.1:7002"},
		"malformed entry":  {"node1", "127.0.0.1:7001", "node1-127.0.0.1:7001"},
	} {
		if _, err := parseClusterFlags(args[0], args[1], args[2]); err == nil {
			t.Fatalf("%s: expected error, got nil", name)
		}
	}
}
