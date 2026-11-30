package balancer

import (
	"fmt"
	"testing"
)

func TestRoundRobin(t *testing.T) {
	balancer, err := New(RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	nodes := []Backend{{ID: "a", Weight: 1, Healthy: true}, {ID: "b", Weight: 1, Healthy: true}}
	for i, want := range []string{"a", "b", "a", "b"} {
		got, err := balancer.Next("", nodes)
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != want {
			t.Fatalf("pick %d = %q, want %q", i, got.ID, want)
		}
	}
}

func TestWeightedRoundRobinDistribution(t *testing.T) {
	balancer, err := New(WeightedRoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	nodes := []Backend{
		{ID: "a", Weight: 5, Healthy: true},
		{ID: "b", Weight: 3, Healthy: true},
		{ID: "c", Weight: 2, Healthy: true},
	}
	counts := map[string]int{}
	for range 10_000 {
		node, err := balancer.Next("", nodes)
		if err != nil {
			t.Fatal(err)
		}
		counts[node.ID]++
	}
	for id, weight := range map[string]int{"a": 5, "b": 3, "c": 2} {
		if got, want := counts[id], weight*1_000; got != want {
			t.Errorf("%s selected %d times, want %d", id, got, want)
		}
	}
}

func TestSelectorsSkipUnhealthyBackends(t *testing.T) {
	for _, algorithm := range []Algorithm{RoundRobin, WeightedRoundRobin, LeastConnections, IPHash, LeastResponseTime, ConsistentHash} {
		t.Run(string(algorithm), func(t *testing.T) {
			balancer, err := New(algorithm)
			if err != nil {
				t.Fatal(err)
			}
			got, err := balancer.Next("client", []Backend{{ID: "down", Weight: 1}, {ID: "up", Weight: 1, Healthy: true}})
			if err != nil {
				t.Fatal(err)
			}
			if got.ID != "up" {
				t.Fatalf("selected %q, want up", got.ID)
			}
		})
	}
}

func TestSelectorsRejectEmptyHealthySet(t *testing.T) {
	for _, algorithm := range []Algorithm{RoundRobin, WeightedRoundRobin, LeastConnections, IPHash, LeastResponseTime, ConsistentHash} {
		balancer, err := New(algorithm)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := balancer.Next("", []Backend{{ID: "disabled", Weight: 0, Healthy: true}}); err != ErrNoBackend {
			t.Errorf("%s error = %v, want ErrNoBackend", algorithm, err)
		}
	}
}

func TestLeastConnectionsAndResponseTime(t *testing.T) {
	nodes := []Backend{
		{ID: "busy", Weight: 1, Healthy: true, Connections: 8, Latency: 20},
		{ID: "idle", Weight: 1, Healthy: true, Connections: 1, Latency: 50},
		{ID: "fast", Weight: 1, Healthy: true, Connections: 4, Latency: 5},
	}
	for algorithm, want := range map[Algorithm]string{LeastConnections: "idle", LeastResponseTime: "fast"} {
		balancer, err := New(algorithm)
		if err != nil {
			t.Fatal(err)
		}
		got, err := balancer.Next("", nodes)
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != want {
			t.Errorf("%s selected %q, want %q", algorithm, got.ID, want)
		}
	}
}

func TestConsistentHashRemapsFewKeysWhenAddingBackend(t *testing.T) {
	balancer, err := New(ConsistentHash)
	if err != nil {
		t.Fatal(err)
	}
	before := []Backend{{ID: "a", Weight: 1, Healthy: true}, {ID: "b", Weight: 1, Healthy: true}}
	after := append(append([]Backend{}, before...), Backend{ID: "c", Weight: 1, Healthy: true})
	remapped := 0
	const keys = 10_000
	for i := range keys {
		key := fmt.Sprintf("client-%d", i)
		oldNode, err := balancer.Next(key, before)
		if err != nil {
			t.Fatal(err)
		}
		newNode, err := balancer.Next(key, after)
		if err != nil {
			t.Fatal(err)
		}
		if oldNode.ID != newNode.ID {
			remapped++
		}
	}

	if remapped >= keys/2 {
		t.Fatalf("adding a node remapped %d/%d keys", remapped, keys)
	}
}

func BenchmarkAlgorithms(b *testing.B) {
	nodes := []Backend{
		{ID: "a", Weight: 5, Healthy: true},
		{ID: "b", Weight: 3, Healthy: true},
		{ID: "c", Weight: 2, Healthy: true},
	}
	for _, algorithm := range []Algorithm{RoundRobin, WeightedRoundRobin, LeastConnections, IPHash, LeastResponseTime, ConsistentHash} {
		b.Run(string(algorithm), func(b *testing.B) {
			balancer, err := New(algorithm)
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := balancer.Next("client", nodes); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
