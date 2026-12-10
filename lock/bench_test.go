package lock

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

// TestSingleShardEquivalence re-runs the core safety property with one
// shard: the sharded manager must degrade gracefully to the global-mutex
// design.
func TestSingleShardEquivalence(t *testing.T) {
	m := NewSharded(1)
	if err := m.Acquire(context.Background(), "t1", []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	if got := m.Owner("a"); got != "t1" {
		t.Fatalf("owner=%q", got)
	}
	m.Release("t1", []string{"a", "b"})
	if got := m.Owner("a"); got != "" {
		t.Fatalf("owner after release=%q", got)
	}
}

// benchContention measures acquire/release throughput with G goroutines
// over disjoint two-document sets, for a given shard count. Disjoint sets
// isolate lock-manager overhead (map contention) from protocol conflicts.
func benchContention(b *testing.B, shards, goroutines int) {
	m := NewSharded(shards)
	var next atomic.Int64
	b.SetParallelism(goroutines)
	b.RunParallel(func(pb *testing.PB) {
		id := fmt.Sprintf("t%d", next.Add(1))
		keys := []string{id + "/a", id + "/b"}
		for pb.Next() {
			if err := m.Acquire(context.Background(), id, keys); err != nil {
				b.Fatal(err)
			}
			m.Release(id, keys)
		}
	})
}

func BenchmarkLock1Shard(b *testing.B)   { benchContention(b, 1, 32) }
func BenchmarkLock4Shards(b *testing.B)  { benchContention(b, 4, 32) }
func BenchmarkLock16Shards(b *testing.B) { benchContention(b, 16, 32) }
func BenchmarkLock64Shards(b *testing.B) { benchContention(b, 64, 32) }
