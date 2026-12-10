package txn

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bigbases/2pcdl/store"
)

// stallStore delays the first fenced document write to target, modelling a
// request stuck in the network: the client may give up on it (its context
// is cancelled), but the request itself still reaches the engine later,
// when gate is closed. landed reports the late write's outcome. stallStore
// does not implement store.Batcher, so the manager sends its document wave
// through the per-op fallback and every write passes through PutDocIf.
type stallStore struct {
	store.Store
	once    sync.Once
	target  string
	reached chan struct{}
	gate    chan struct{}
	landed  chan error
}

func newStallStore(s store.Store, target store.DocRef) *stallStore {
	return &stallStore{Store: s, target: target.Key(), reached: make(chan struct{}),
		gate: make(chan struct{}), landed: make(chan error, 1)}
}

func (s *stallStore) PutDocIf(ctx context.Context, r store.DocRef, d store.Doc, v store.Version) (store.Version, error) {
	stall := false
	if r.Key() == s.target {
		s.once.Do(func() { stall = true })
	}
	if !stall {
		return s.Store.PutDocIf(ctx, r, d, v)
	}
	go func() {
		<-s.gate
		_, err := s.Store.PutDocIf(context.Background(), r, d, v)
		s.landed <- err
	}()
	close(s.reached)
	<-ctx.Done() // the client gives up; the request is still in flight
	return store.Version{}, ctx.Err()
}

// TestStaleExecutorAfterWatchdogTakeover is the B5 scenario: transaction A
// stalls on its first document write, the watchdog cancels the live A, A
// rolls itself back and releases its locks, transaction B commits on the
// same documents, and only then does A's delayed write reach the engine.
// The late write must be rejected, B's committed values must survive, and
// A must leave no record behind.
func TestStaleExecutorAfterWatchdogTakeover(t *testing.T) {
	mem := store.NewMemStore()
	d1, d2 := ref("1"), ref("2")
	for _, r := range []store.DocRef{d1, d2} {
		if _, err := mem.PutDoc(ctx, r, store.Doc{"bal": 100.0}); err != nil {
			t.Fatal(err)
		}
	}
	ss := newStallStore(mem, d1)
	m := NewWith(ss, Options{})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}

	aDone := make(chan error, 1)
	go func() {
		aDone <- m.Execute(ctx, Txn{ID: "A", Ops: []Op{
			{Ref: d1, Doc: store.Doc{"bal": 90.0}},
			{Ref: d2, Doc: store.Doc{"bal": 110.0}},
		}})
	}()
	<-ss.reached // A is PREPARED with its first write in flight

	w := &Watchdog{Manager: m, Timeout: 0, Poll: time.Hour}
	if err := w.Sweep(ctx); err != nil {
		t.Fatalf("watchdog sweep: %v", err)
	}
	if err := <-aDone; err == nil {
		t.Fatal("A must not commit after a timeout")
	}
	if c, o := w.Cancelled.Load(), w.TakenOver.Load(); c != 1 || o != 0 {
		t.Fatalf("watchdog cancelled=%d takenOver=%d, want 1 and 0 (A was live)", c, o)
	}
	out.expect(t, "A", false)
	if err := m.Execute(ctx, Txn{ID: "B", Ops: []Op{
		{Ref: d1, Doc: store.Doc{"bal": 50.0}},
		{Ref: d2, Doc: store.Doc{"bal": 150.0}},
	}}); err != nil {
		t.Fatalf("B: %v", err)
	}

	close(ss.gate) // A's delayed write finally reaches the engine
	if err := <-ss.landed; !errors.Is(err, store.ErrVersionConflict) {
		t.Errorf("late write of A: err = %v, want version conflict", err)
	}

	if got := mustGet(t, mem, d1)["bal"]; got != 50.0 {
		t.Errorf("d1 = %v, want B's committed 50", got)
	}
	if got := mustGet(t, mem, d2)["bal"]; got != 150.0 {
		t.Errorf("d2 = %v, want B's committed 150", got)
	}
	assertClean(t, mem, m, "A", d1, d2)
	assertClean(t, mem, m, "B", d1, d2)
}

// TestStaleCreateAfterRollbackUnfenced documents the one case that version
// fencing cannot close on a store without versioned tombstones (MemStore,
// like Elasticsearch): d1 is absent before A, A's create-only write of d1
// stalls, the watchdog cancels A, A rolls back, and nobody writes d1
// afterwards. A's delayed create then lands, because a create checks only
// that the document is absent. The record and the locks are still clean.
// On ClickHouse the rollback writes a newer tombstone and the delayed
// create stays invisible (TestClickHouseStaleCreateFenced).
func TestStaleCreateAfterRollbackUnfenced(t *testing.T) {
	mem := store.NewMemStore()
	d1, d2 := ref("1"), ref("2")
	if _, err := mem.PutDoc(ctx, d2, store.Doc{"bal": 100.0}); err != nil {
		t.Fatal(err)
	}
	ss := newStallStore(mem, d1)
	m := started(t, ss, Options{})
	aDone := make(chan error, 1)
	go func() {
		aDone <- m.Execute(ctx, Txn{ID: "A", Ops: []Op{
			{Ref: d1, Doc: store.Doc{"bal": 10.0}}, // create
			{Ref: d2, Doc: store.Doc{"bal": 90.0}},
		}})
	}()
	<-ss.reached
	if err := (&Watchdog{Manager: m, Timeout: 0, Poll: time.Hour}).Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-aDone; err == nil {
		t.Fatal("A must not commit after a timeout")
	}
	if d := mustGet(t, mem, d1); d != nil {
		t.Fatalf("d1 after rollback = %v, want absent", d)
	}
	close(ss.gate)
	if err := <-ss.landed; err != nil {
		t.Fatalf("late create: err = %v; this store has no fence for it, so it is expected to land", err)
	}
	if d := mustGet(t, mem, d2); d["bal"] != 100.0 {
		t.Errorf("d2 = %v, want before-image 100", d)
	}
	assertClean(t, mem, m, "A", d1, d2)
}

// staleListStore returns a fixed, stale listing of records: the record it
// lists has already been deleted from the engine.
type staleListStore struct {
	store.Store
	listed []store.TxnMeta
}

func (s *staleListStore) ListMeta(context.Context) ([]store.TxnMeta, error) {
	return append([]store.TxnMeta(nil), s.listed...), nil
}

// TestWatchdogNeverStealsLocks: a stale listing shows an old record of a
// transaction that has finished; another transaction now holds the lock.
// The watchdog's claim (a conditional write on the listed record version)
// must fail, and the holder's lock and data stay untouched.
func TestWatchdogNeverStealsLocks(t *testing.T) {
	for _, st := range []store.TxnState{store.StatePrepared, store.StateRollingBack} {
		t.Run(string(st), func(t *testing.T) { watchdogNeverSteals(t, st) })
	}
}

// watchdogNeverSteals runs TestWatchdogNeverStealsLocks with the finished
// transaction's last listed record in state st: a stale ROLLING-BACK
// listing must be claimed (and the claim fail) like a PREPARED one.
func watchdogNeverSteals(t *testing.T, st store.TxnState) {
	mem := store.NewMemStore()
	d1 := ref("1")
	if _, err := mem.PutDoc(ctx, d1, store.Doc{"bal": 100.0}); err != nil {
		t.Fatal(err)
	}
	// The finished transaction X: its record existed (a real version) and
	// has been deleted.
	old := store.TxnMeta{
		TxnID: "X", CreatedAt: time.Now().Add(-time.Hour), UpdatedAt: time.Now().Add(-time.Hour),
		State: st, Targets: []store.DocRef{d1},
		OriginalDoc: map[string]store.Doc{d1.Key(): {"bal": 1.0}},
		UpdatedDoc:  map[string]store.Doc{d1.Key(): {"bal": 2.0}},
	}
	ver, err := mem.PutMetaIf(ctx, old, store.Version{})
	if err != nil {
		t.Fatal(err)
	}
	old.Ver = ver
	if err := mem.DeleteMeta(ctx, "X"); err != nil {
		t.Fatal(err)
	}

	ss := &staleListStore{Store: mem}
	m := started(t, ss, Options{}) // empty listing: nothing to recover
	out := watchOutcomes(m)
	if err := m.Locks().Acquire(ctx, "holder", []string{d1.Key()}); err != nil {
		t.Fatal(err)
	}
	ss.listed = []store.TxnMeta{old}
	seed := len(mem.Journal)

	w := &Watchdog{Manager: m, Timeout: time.Minute, Poll: time.Hour}
	if err := w.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if o := m.Locks().Owner(d1.Key()); o != "holder" {
		t.Errorf("lock owner = %q, want holder", o)
	}
	if d := mustGet(t, mem, d1); d == nil || d["bal"] != 100.0 {
		t.Errorf("d1 = %v, want untouched {bal:100}", d)
	}
	if extra := mem.Journal[seed:]; len(extra) != 0 {
		t.Errorf("watchdog wrote for a finished transaction: %v", extra)
	}
	if _, err := mem.GetMeta(ctx, "X"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("claim recreated the record of X: %v", err)
	}
	if c, o := w.Cancelled.Load(), w.TakenOver.Load(); c != 0 || o != 0 {
		t.Errorf("watchdog cancelled=%d takenOver=%d, want 0 and 0", c, o)
	}
	out.mu.Lock()
	if len(out.got) != 0 {
		t.Errorf("outcomes reported for a finished transaction: %v", out.got)
	}
	out.mu.Unlock()
}

// TestWatchdogTakeoverWithoutExecutor: a PREPARED record whose executor
// stopped with its locks held (it is not live in this process) and that is
// older than Timeout is rolled back by the watchdog to the before-images; a
// fresh record is left alone.
func TestWatchdogTakeoverWithoutExecutor(t *testing.T) {
	mem := store.NewMemStore()
	m := NewWith(mem, Options{})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	k1, k2 := ref("1").Key(), ref("2").Key()
	// The stopped executor wrote its record and doc 1's after-image; doc 2
	// was a CREATE target that it also wrote.
	stale := craft(t, mem, "crash", store.StatePrepared,
		map[string]store.Doc{k1: {"v": "old"}, k2: nil},
		map[string]store.Doc{k1: {"v": "new"}, k2: {"v": "new2"}},
		map[string]store.Doc{k1: {"v": "new"}, k2: {"v": "new2"}})
	stale.UpdatedAt = time.Now().Add(-time.Hour)
	if err := mem.PutMeta(ctx, stale); err != nil {
		t.Fatal(err)
	}
	m.Locks().Restore("crash", []string{k1, k2})

	fresh := store.TxnMeta{
		TxnID: "fresh", CreatedAt: time.Now(), UpdatedAt: time.Now(),
		State: store.StatePrepared, Targets: []store.DocRef{ref("9")},
		OriginalDoc: map[string]store.Doc{ref("9").Key(): nil},
		UpdatedDoc:  map[string]store.Doc{ref("9").Key(): {"v": 1.0}},
	}
	if err := mem.PutMeta(ctx, fresh); err != nil {
		t.Fatal(err)
	}

	w := &Watchdog{Manager: m, Timeout: time.Minute, Poll: time.Hour}
	if err := w.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if c, o := w.Cancelled.Load(), w.TakenOver.Load(); c != 0 || o != 1 {
		t.Fatalf("watchdog cancelled=%d takenOver=%d, want 0 and 1", c, o)
	}
	if d := mustGet(t, mem, ref("1")); d["v"] != "old" {
		t.Fatalf("stalled transaction not rolled back: %v", d)
	}
	if d := mustGet(t, mem, ref("2")); d != nil {
		t.Fatalf("CREATE target not compensated: %v", d)
	}
	assertClean(t, mem, m, "crash", ref("1"), ref("2"))
	out.expect(t, "crash", false)
	if _, err := mem.GetMeta(ctx, "fresh"); err != nil {
		t.Fatalf("fresh transaction must be untouched: %v", err)
	}
}
