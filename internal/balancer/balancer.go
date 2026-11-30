package balancer

import (
	"errors"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
)

type Algorithm string

const (
	RoundRobin         Algorithm = "round_robin"
	WeightedRoundRobin Algorithm = "weighted_round_robin"
	LeastConnections   Algorithm = "least_connections"
	IPHash             Algorithm = "ip_hash"
	LeastResponseTime  Algorithm = "least_response_time"
	ConsistentHash     Algorithm = "consistent_hash"
)

var ErrNoBackend = errors.New("no healthy backend available")

type Backend struct {
	ID          string
	Weight      int
	Healthy     bool
	Connections int64
	Latency     int64
}

type Balancer interface {
	Next(key string, backends []Backend) (Backend, error)
}

func New(algorithm Algorithm) (Balancer, error) {
	switch algorithm {
	case RoundRobin:
		return &roundRobin{}, nil
	case WeightedRoundRobin:
		return &weightedRoundRobin{}, nil
	case LeastConnections:
		return leastConnections{}, nil
	case IPHash:
		return ipHash{}, nil
	case LeastResponseTime:
		return leastResponseTime{}, nil
	case ConsistentHash:
		return consistentHash{}, nil
	default:
		return nil, errors.New("unsupported balancing algorithm")
	}
}

func available(backends []Backend) []Backend {
	result := make([]Backend, 0, len(backends))
	for _, backend := range backends {
		if backend.Healthy && backend.ID != "" && backend.Weight > 0 {
			result = append(result, backend)
		}
	}
	return result
}

func hash(key string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return h.Sum32()
}

type roundRobin struct{ next atomic.Uint64 }

func (b *roundRobin) Next(_ string, backends []Backend) (Backend, error) {
	nodes := available(backends)
	if len(nodes) == 0 {
		return Backend{}, ErrNoBackend
	}
	return nodes[(b.next.Add(1)-1)%uint64(len(nodes))], nil
}

type weightedRoundRobin struct {
	mu   sync.Mutex
	next uint64
}

func (b *weightedRoundRobin) Next(_ string, backends []Backend) (Backend, error) {
	nodes := available(backends)
	total := 0
	for _, node := range nodes {
		total += node.Weight
	}
	if total == 0 {
		return Backend{}, ErrNoBackend
	}
	b.mu.Lock()
	index := b.next % uint64(total)
	b.next++
	b.mu.Unlock()
	for _, node := range nodes {
		if index < uint64(node.Weight) {
			return node, nil
		}
		index -= uint64(node.Weight)
	}
	return Backend{}, ErrNoBackend
}

type leastConnections struct{}

func (leastConnections) Next(_ string, backends []Backend) (Backend, error) {
	nodes := available(backends)
	if len(nodes) == 0 {
		return Backend{}, ErrNoBackend
	}
	best := nodes[0]
	for _, node := range nodes[1:] {
		if float64(node.Connections)/float64(node.Weight) < float64(best.Connections)/float64(best.Weight) {
			best = node
		}
	}
	return best, nil
}

type ipHash struct{}

func (ipHash) Next(key string, backends []Backend) (Backend, error) {
	nodes := available(backends)
	if len(nodes) == 0 {
		return Backend{}, ErrNoBackend
	}
	return nodes[hash(key)%uint32(len(nodes))], nil
}

type leastResponseTime struct{}

func (leastResponseTime) Next(_ string, backends []Backend) (Backend, error) {
	nodes := available(backends)
	if len(nodes) == 0 {
		return Backend{}, ErrNoBackend
	}
	best := nodes[0]
	for _, node := range nodes[1:] {
		if node.Latency < best.Latency {
			best = node
		}
	}
	return best, nil
}

type consistentHash struct{}

type ringPoint struct {
	hash uint32
	node Backend
}

func (consistentHash) Next(key string, backends []Backend) (Backend, error) {
	nodes := available(backends)
	if len(nodes) == 0 {
		return Backend{}, ErrNoBackend
	}
	ring := make([]ringPoint, 0, len(nodes)*100)
	for _, node := range nodes {
		for replica := 0; replica < 100; replica++ {
			ring = append(ring, ringPoint{hash: hash(node.ID + "#" + string(rune(replica))), node: node})
		}
	}
	sort.Slice(ring, func(i, j int) bool { return ring[i].hash < ring[j].hash })
	position := sort.Search(len(ring), func(i int) bool { return ring[i].hash >= hash(key) })
	return ring[position%len(ring)].node, nil
}
