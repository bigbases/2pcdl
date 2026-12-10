package store

import (
	"fmt"
	"testing"
)

func rawFNVPart(s string, n int) int {
	if n <= 1 {
		return 0
	}
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h = (h ^ uint32(s[i])) * 16777619
	}
	return int(h % uint32(n))
}

func TestShardedCHStoreOrthogonalBalance(t *testing.T) {
	sh := NewShardedCHStore([]*CHStore{NewCHStore("http://s0"), NewCHStore("http://s1")})
	for _, P := range []int{1, 2, 4, 8} {
		counts := make([][2]int, P)
		for a := 0; a < 800; a++ {
			ag := fmt.Sprintf("a%d", a)
			p := rawFNVPart(ag, P)
			sidx := sh.docShardIdx(DocRef{Index: "agent-mem", ID: fmt.Sprintf("a%d-m0", a)})
			counts[p][sidx]++
			// Every doc of the same agent lands on the same shard.
			for d := 1; d < 5; d++ {
				if got := sh.docShardIdx(DocRef{Index: "agent-mem", ID: fmt.Sprintf("a%d-m%d", a, d)}); got != sidx {
					t.Fatalf("agent %d doc %d routed to shard %d, want %d", a, d, got, sidx)
				}
			}
		}
		want := 800.0 / float64(2*P)
		for p := 0; p < P; p++ {
			for s := 0; s < 2; s++ {
				if float64(counts[p][s]) < 0.65*want || float64(counts[p][s]) > 1.35*want {
					t.Fatalf("P=%d part=%d shard=%d got %d agents, expected ~%.1f", P, p, s, counts[p][s], want)
				}
			}
		}
	}
}
