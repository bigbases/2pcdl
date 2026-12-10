package txn

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/bigbases/2pcdl/store"
)

// runTransfers runs workers*per concurrent read-modify-write transfers over
// a small keyspace (high contention) and checks that the total balance is
// kept and nothing is left behind.
func runTransfers(t *testing.T, s *store.MemStore, m *Manager, keys, workers, per int) {
	t.Helper()
	for i := 0; i < keys; i++ {
		if _, err := s.PutDoc(ctx, ref(fmt.Sprint(i)), store.Doc{"bal": 1000.0}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < per; i++ {
				a, b := rng.Intn(keys), rng.Intn(keys)
				for b == a {
					b = rng.Intn(keys)
				}
				ra, rb := ref(fmt.Sprint(a)), ref(fmt.Sprint(b))
				amt := float64(1 + rng.Intn(100))
				err := m.Execute(ctx, Txn{
					ID:  fmt.Sprintf("w%d-%d", w, i),
					Ops: []Op{{Ref: ra}, {Ref: rb}},
					Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
						return map[string]store.Doc{
							ra.Key(): {"bal": o[ra.Key()]["bal"].(float64) - amt},
							rb.Key(): {"bal": o[rb.Key()]["bal"].(float64) + amt},
						}, nil
					},
				})
				if err != nil {
					t.Error(err)
				}
			}
		}(w)
	}
	wg.Wait()
	sum := 0.0
	var refs []store.DocRef
	for i := 0; i < keys; i++ {
		refs = append(refs, ref(fmt.Sprint(i)))
		sum += mustGet(t, s, ref(fmt.Sprint(i)))["bal"].(float64)
	}
	if sum != float64(keys*1000) {
		t.Fatalf("sum = %v, want %v", sum, keys*1000)
	}
	if left, _ := s.ListMeta(ctx); len(left) != 0 {
		t.Fatalf("%d records left behind", len(left))
	}
	for _, r := range refs {
		if o := m.Locks().Owner(r.Key()); o != "" {
			t.Fatalf("lock on %s still held by %q", r.Key(), o)
		}
	}
}

// TestConcurrentTransfersConserveSum runs the transfer workload without
// group commit and with group commit at one and four flushers.
func TestConcurrentTransfersConserveSum(t *testing.T) {
	cases := []struct {
		name string
		o    Options
	}{
		{"direct", Options{}},
		{"group-commit-1", Options{GroupCommit: true, Flushers: 1}},
		{"group-commit-4", Options{GroupCommit: true, Flushers: 4}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := store.NewMemStore()
			m := started(t, s, tc.o)
			runTransfers(t, s, m, 10, 8, 200)
			reqs, waves := m.BatchStats()
			if !tc.o.GroupCommit && (reqs != 0 || waves != 0) {
				t.Fatalf("BatchStats without group commit = %d, %d, want 0, 0", reqs, waves)
			}
			if tc.o.GroupCommit && (reqs == 0 || waves < reqs) {
				t.Fatalf("BatchStats = %d requests, %d waves", reqs, waves)
			}
		})
	}
}

// TestGroupCommitMergesWaves: with one flusher and 16 concurrent clients,
// waves queue while the flusher is busy and are merged, so the committer
// sends fewer engine requests than it receives waves.
func TestGroupCommitMergesWaves(t *testing.T) {
	s := store.NewMemStore()
	m := started(t, s, Options{GroupCommit: true, Flushers: 1})
	runTransfers(t, s, m, 64, 16, 100)
	reqs, waves := m.BatchStats()
	t.Logf("group commit: %d waves in %d requests (%.2f waves/request)", waves, reqs, float64(waves)/float64(reqs))
	if !(waves > reqs) {
		t.Fatalf("waves = %d, requests = %d: no wave was merged", waves, reqs)
	}
	// Every committed transfer issues create, writes, delete: 3 waves.
	if waves != 3*16*100 {
		t.Fatalf("waves = %d, want %d (3 per committed transaction)", waves, 3*16*100)
	}
}
