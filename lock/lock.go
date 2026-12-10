// Package lock implements the in-memory dwell-lock manager of Section 4.2 and
// Section S2 of the paper: an owner-aware striped lock map with atomic
// all-or-nothing acquisition and owner-validated idempotent release.
//
// Correctness properties, matching the paper's correctness analysis:
//
//   - No TOCTOU race: the multi-document check and set for one acquisition
//     attempt runs while holding the mutexes of every involved shard, so
//     two transactions can never both observe the same documents as free
//     and proceed. Two conflicting grants share at least one shard, whose
//     mutex serializes them.
//   - Internal deadlock freedom: shard mutexes are always taken in
//     ascending shard-index order, so the lock manager's own mutexes admit
//     no cycle.
//   - Transaction-level deadlock freedom: acquisition is all-or-nothing; a
//     transaction never waits while holding a partial set (no
//     hold-and-wait).
//   - Safe release: map values record the owning transaction ID; release
//     clears only entries owned by the releasing transaction and is
//     idempotent, so delayed or duplicated release messages are harmless.
//   - Arrival-order preference: waiters are queued FIFO and re-examined in
//     that order on every release, so earlier requesters get first claim
//     on freed documents.
package lock

import (
	"context"
	"hash/fnv"
	"sort"
	"sync"
)

// DefaultShards is the shard count used by New.
const DefaultShards = 16

// Manager is the sharded dwell-lock manager. Use New or NewSharded.
type Manager struct {
	shards []shard

	qmu     sync.Mutex
	waiters []*waiter // FIFO arrival order
}

type shard struct {
	mu    sync.Mutex
	owner map[string]string // doc key -> owning txn ID
}

type waiter struct {
	txnID   string
	keys    []string
	ready   chan struct{}
	granted bool // guarded by Manager.qmu
}

// New returns a lock manager with DefaultShards shards.
func New() *Manager { return NewSharded(DefaultShards) }

// NewSharded returns a lock manager with n shards (n >= 1).
func NewSharded(n int) *Manager {
	if n < 1 {
		n = 1
	}
	m := &Manager{shards: make([]shard, n)}
	for i := range m.shards {
		m.shards[i].owner = map[string]string{}
	}
	return m
}

func (m *Manager) shardOf(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(len(m.shards)))
}

// shardSet returns the sorted, de-duplicated shard indices touched by keys.
func (m *Manager) shardSet(keys []string) []int {
	seen := map[int]bool{}
	var out []int
	for _, k := range keys {
		s := m.shardOf(k)
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Ints(out)
	return out
}

// lockShards acquires the involved shard mutexes in ascending order
// (deadlock-free by ordering) and returns an unlock function.
func (m *Manager) lockShards(idx []int) func() {
	for _, i := range idx {
		m.shards[i].mu.Lock()
	}
	return func() {
		for j := len(idx) - 1; j >= 0; j-- {
			m.shards[idx[j]].mu.Unlock()
		}
	}
}

// tryAcquire attempts the atomic all-or-nothing check-and-set. Ownership by
// txnID itself counts as free (re-acquisition during recovery is a no-op).
func (m *Manager) tryAcquire(txnID string, keys []string) bool {
	idx := m.shardSet(keys)
	unlock := m.lockShards(idx)
	defer unlock()
	for _, k := range keys {
		if o, held := m.shards[m.shardOf(k)].owner[k]; held && o != txnID {
			return false
		}
	}
	for _, k := range keys {
		m.shards[m.shardOf(k)].owner[k] = txnID
	}
	return true
}

// Acquire blocks until exclusive locks on all keys are held by txnID, or
// until ctx is done.
func (m *Manager) Acquire(ctx context.Context, txnID string, keys []string) error {
	if m.tryAcquire(txnID, keys) {
		return nil
	}
	w := &waiter{txnID: txnID, keys: keys, ready: make(chan struct{})}
	m.qmu.Lock()
	m.waiters = append(m.waiters, w)
	m.qmu.Unlock()
	// Close the enqueue/release race: a release between the failed
	// tryAcquire and the enqueue would have scanned an empty queue, so
	// scan once more now that we are queued.
	m.grantScan()

	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		m.qmu.Lock()
		granted := w.granted
		if !granted {
			for i, q := range m.waiters {
				if q == w {
					m.waiters = append(m.waiters[:i], m.waiters[i+1:]...)
					break
				}
			}
		}
		m.qmu.Unlock()
		if granted {
			// Lost the race: the grant landed as we were cancelling.
			m.Release(txnID, keys)
			return ctx.Err()
		}
		return ctx.Err()
	}
}

// Release clears every key owned by txnID among keys (owner-validated,
// idempotent), then re-examines waiters in arrival order.
func (m *Manager) Release(txnID string, keys []string) {
	idx := m.shardSet(keys)
	unlock := m.lockShards(idx)
	for _, k := range keys {
		s := &m.shards[m.shardOf(k)]
		if s.owner[k] == txnID {
			delete(s.owner, k)
		}
	}
	unlock()
	m.grantScan()
}

// grantScan grants every waiter, scanned in arrival order, whose full set
// is currently free. Grant decisions run under qmu so concurrent scans
// cannot double-grant a waiter.
func (m *Manager) grantScan() {
	m.qmu.Lock()
	remaining := m.waiters[:0]
	for _, w := range m.waiters {
		if !w.granted && m.tryAcquire(w.txnID, w.keys) {
			w.granted = true
			close(w.ready)
		} else {
			remaining = append(remaining, w)
		}
	}
	m.waiters = remaining
	m.qmu.Unlock()
}

// Owner returns the transaction currently holding key ("" if free).
func (m *Manager) Owner(key string) string {
	s := &m.shards[m.shardOf(key)]
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.owner[key]
}

// Restore stamps ownership directly, used when rebuilding the in-memory
// map from persisted transaction metadata after a manager restart.
func (m *Manager) Restore(txnID string, keys []string) {
	idx := m.shardSet(keys)
	unlock := m.lockShards(idx)
	for _, k := range keys {
		m.shards[m.shardOf(k)].owner[k] = txnID
	}
	unlock()
}
