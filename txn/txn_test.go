package txn

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigbases/2pcdl/store"
)

var ctx = context.Background()

func ref(id string) store.DocRef { return store.DocRef{Index: "orders", ID: id} }

func mustGet(t *testing.T, s store.Store, r store.DocRef) store.Doc {
	t.Helper()
	doc, _, err := s.GetDoc(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

// started returns a manager over s that has run recovery.
func started(t *testing.T, s store.Store, o Options) *Manager {
	t.Helper()
	m := NewWith(s, o)
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	return m
}

// outcomes records OnOutcome calls.
type outcomes struct {
	mu  sync.Mutex
	got map[string][]bool
}

func watchOutcomes(m *Manager) *outcomes {
	o := &outcomes{got: map[string][]bool{}}
	m.OnOutcome = func(id string, committed bool) {
		o.mu.Lock()
		o.got[id] = append(o.got[id], committed)
		o.mu.Unlock()
	}
	return o
}

// expect asserts that txnID was reported exactly once, with committed.
func (o *outcomes) expect(t *testing.T, txnID string, committed bool) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	if got := o.got[txnID]; len(got) != 1 || got[0] != committed {
		t.Errorf("OnOutcome(%s) = %v, want exactly [%v]", txnID, got, committed)
	}
}

// assertClean checks the terminal invariants shared by every outcome: no
// record left and no lock held by the transaction.
func assertClean(t *testing.T, s store.Store, m *Manager, txnID string, refs ...store.DocRef) {
	t.Helper()
	if _, err := s.GetMeta(ctx, txnID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("record of %s not deleted (err=%v)", txnID, err)
	}
	for _, r := range refs {
		if o := m.Locks().Owner(r.Key()); o != "" {
			t.Fatalf("lock on %s still held by %q", r.Key(), o)
		}
	}
}

func TestCommitFlow(t *testing.T) {
	s := store.NewMemStore()
	m := NewWith(s, Options{})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	err := m.Execute(ctx, Txn{ID: "t1", Ops: []Op{
		{Ref: ref("1"), Doc: store.Doc{"amount": 10.0}},
		{Ref: ref("2"), Doc: store.Doc{"amount": 20.0}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if d := mustGet(t, s, ref("1")); d["amount"] != 10.0 {
		t.Fatalf("doc 1 = %v", d)
	}
	if d := mustGet(t, s, ref("2")); d["amount"] != 20.0 {
		t.Fatalf("doc 2 = %v", d)
	}
	assertClean(t, s, m, "t1", ref("1"), ref("2"))
	out.expect(t, "t1", true)
}

// rollbackScene runs a three-op transaction on s: doc 1 exists and is
// updated, doc 2 is absent and created, doc 3 is absent and its write
// fails. It returns the Execute error.
func rollbackScene(t *testing.T, s *store.MemStore, m *Manager) (error, error) {
	t.Helper()
	if _, err := s.PutDoc(ctx, ref("1"), store.Doc{"amount": 1.0}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("engine failure")
	s.FailPut = func(r store.DocRef) error {
		if r == ref("3") {
			return boom
		}
		return nil
	}
	err := m.Execute(ctx, Txn{ID: "t1", Ops: []Op{
		{Ref: ref("1"), Doc: store.Doc{"amount": 99.0}}, // update
		{Ref: ref("2"), Doc: store.Doc{"amount": 2.0}},  // create, lands
		{Ref: ref("3"), Doc: store.Doc{"amount": 3.0}},  // create, fails
	}})
	s.FailPut = nil
	return err, boom
}

// TestRollbackOnFailure injects an engine failure on one write of a
// three-op transaction and asserts full compensation: the updated document
// is restored to its before-image and the CREATE target that was written is
// deleted.
func TestRollbackOnFailure(t *testing.T) {
	s := store.NewMemStore()
	m := NewWith(s, Options{})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	err, boom := rollbackScene(t, s, m)
	if !errors.Is(err, boom) {
		t.Fatalf("expected injected failure, got %v", err)
	}
	if d := mustGet(t, s, ref("1")); d["amount"] != 1.0 {
		t.Fatalf("doc 1 not restored to before-image: %v", d)
	}
	// The CREATE target must actually have been written by the forward
	// wave, so its absence now is compensation, not a write that never ran.
	created := false
	for _, e := range s.Journal {
		if e == "doc:put:orders/2" {
			created = true
		}
	}
	if !created {
		t.Fatalf("doc 2 was never written; scene does not exercise compensation: %v", s.Journal)
	}
	if d := mustGet(t, s, ref("2")); d != nil {
		t.Fatalf("CREATE target not compensated: %v", d)
	}
	if d := mustGet(t, s, ref("3")); d != nil {
		t.Fatalf("failed CREATE target exists: %v", d)
	}
	assertClean(t, s, m, "t1", ref("1"), ref("2"), ref("3"))
	out.expect(t, "t1", false)
}

func journalIndex(t *testing.T, j []string, entry string) int {
	t.Helper()
	for i, e := range j {
		if e == entry {
			return i
		}
	}
	t.Fatalf("journal missing %q in %v", entry, j)
	return -1
}

func docWrites(j []string) (first, last int) {
	first, last = -1, -1
	for i, e := range j {
		if strings.HasPrefix(e, "doc:put:orders/") || strings.HasPrefix(e, "doc:delete:orders/") {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	return
}

// TestWriteOrderingCommit asserts from the store's journal that the
// PREPARED record is durable before any document write and that the record
// is deleted only after the last one.
func TestWriteOrderingCommit(t *testing.T) {
	s := store.NewMemStore()
	m := started(t, s, Options{})
	if err := m.Execute(ctx, Txn{ID: "t1", Ops: []Op{
		{Ref: ref("1"), Doc: store.Doc{"v": 1.0}},
		{Ref: ref("2"), Doc: store.Doc{"v": 2.0}},
	}}); err != nil {
		t.Fatal(err)
	}
	j := s.Journal
	want := []string{"meta:t1:PREPARED", "doc:put:orders/1", "doc:put:orders/2", "meta:t1:deleted"}
	if len(j) != len(want) {
		t.Fatalf("journal = %v, want the four entries %v (in some doc order)", j, want)
	}
	first, last := docWrites(j)
	if !(journalIndex(t, j, "meta:t1:PREPARED") < first) {
		t.Fatalf("PREPARED must be durable before the first document write: %v", j)
	}
	if !(last < journalIndex(t, j, "meta:t1:deleted")) {
		t.Fatalf("record deletion must follow the last document write: %v", j)
	}
}

// TestWriteOrderingRollback asserts that ROLLING-BACK is durable before the
// first restore and that the record is deleted after the last restore.
func TestWriteOrderingRollback(t *testing.T) {
	s := store.NewMemStore()
	m := started(t, s, Options{})
	if err, _ := rollbackScene(t, s, m); err == nil {
		t.Fatal("expected failure")
	}
	j := s.Journal[1:] // drop the seed write of doc 1
	prep := journalIndex(t, j, "meta:t1:PREPARED")
	rb := journalIndex(t, j, "meta:t1:ROLLING-BACK")
	del := journalIndex(t, j, "meta:t1:deleted")
	first, last := docWrites(j)
	if !(prep < first && first < rb) {
		t.Fatalf("forward writes must lie between PREPARED and ROLLING-BACK: %v", j)
	}
	// The restores are the document writes after ROLLING-BACK: doc 1 put
	// back, doc 2 deleted.
	var restores []string
	for _, e := range j[rb+1:] {
		if strings.HasPrefix(e, "doc:") {
			restores = append(restores, e)
		}
	}
	if len(restores) != 2 || !contains(restores, "doc:put:orders/1") || !contains(restores, "doc:delete:orders/2") {
		t.Fatalf("restores after ROLLING-BACK = %v, want put of 1 and delete of 2 (journal %v)", restores, j)
	}
	if !(rb < last && last < del) {
		t.Fatalf("record deletion must follow the last restore: %v", j)
	}
	if del != len(j)-1 {
		t.Fatalf("writes after record deletion: %v", j)
	}
}

func contains(xs []string, x string) bool {
	for _, e := range xs {
		if e == x {
			return true
		}
	}
	return false
}

// TestNoPartialVisibility: a writer atomically updates two documents to the
// same value; concurrent lock-acquiring readers must never observe two
// different values.
func TestNoPartialVisibility(t *testing.T) {
	s := store.NewMemStore()
	m := started(t, s, Options{})
	refs := []store.DocRef{ref("a"), ref("b")}
	if err := m.Execute(ctx, Txn{ID: "seed", Ops: []Op{
		{Ref: refs[0], Doc: store.Doc{"v": 0.0}},
		{Ref: refs[1], Doc: store.Doc{"v": 0.0}},
	}}); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // writer
		defer wg.Done()
		defer close(stop)
		for i := 1; i <= 200; i++ {
			v := float64(i)
			if err := m.Execute(ctx, Txn{ID: fmt.Sprintf("w%d", i), Ops: []Op{
				{Ref: refs[0], Doc: store.Doc{"v": v}},
				{Ref: refs[1], Doc: store.Doc{"v": v}},
			}}); err != nil {
				t.Error(err)
				return
			}
		}
	}()

	var torn int
	wg.Add(1)
	go func() { // reader
		defer wg.Done()
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			i++
			snap, err := m.Read(ctx, fmt.Sprintf("r%d", i), refs)
			if err != nil {
				t.Error(err)
				return
			}
			if snap[refs[0].Key()]["v"] != snap[refs[1].Key()]["v"] {
				torn++
			}
		}
	}()
	wg.Wait()
	if torn != 0 {
		t.Fatalf("observed %d torn (partially visible) snapshots", torn)
	}
}

// craft prepares a store holding a crash scene: a record in a given state
// with given images, plus current document contents (nil: absent).
func craft(t *testing.T, s store.Store, id string, state store.TxnState, orig, updated, current map[string]store.Doc) store.TxnMeta {
	t.Helper()
	var refs []store.DocRef
	seen := map[string]bool{}
	for _, m := range []map[string]store.Doc{orig, updated} {
		for k := range m {
			if !seen[k] {
				seen[k] = true
				refs = append(refs, refFromKey(k))
			}
		}
	}
	meta := store.TxnMeta{
		TxnID: id, CreatedAt: time.Now(), UpdatedAt: time.Now(),
		State: state, Targets: refs, OriginalDoc: orig, UpdatedDoc: updated,
	}
	if err := s.PutMeta(ctx, meta); err != nil {
		t.Fatal(err)
	}
	for k, d := range current {
		if d == nil {
			continue
		}
		if _, err := s.PutDoc(ctx, refFromKey(k), d); err != nil {
			t.Fatal(err)
		}
	}
	return meta
}

func refFromKey(k string) store.DocRef {
	parts := strings.SplitN(k, "/", 2)
	return store.DocRef{Index: parts[0], ID: parts[1]}
}

// TestRecoveryOnStart: Start drives every unfinished record to an outcome
// before the manager accepts transactions. A PREPARED record is redone
// (commit); a ROLLING-BACK record is restored (abort). Both include a
// CREATE target (absent before-image) and a delete target (nil
// after-image).
func TestRecoveryOnStart(t *testing.T) {
	k1, k2, k3 := ref("1").Key(), ref("2").Key(), ref("3").Key()
	origs := map[string]store.Doc{k1: {"v": "old1"}, k2: {"v": "old2"}, k3: nil}
	upds := map[string]store.Doc{k1: {"v": "new1"}, k2: nil, k3: {"v": "new3"}}

	cases := []struct {
		name      string
		state     store.TxnState
		current   map[string]store.Doc // crash scene: partial application
		want      map[string]store.Doc
		committed bool
	}{
		// Crashed after the record and only doc 1's write: redo the rest.
		{"prepared-partial", store.StatePrepared,
			map[string]store.Doc{k1: {"v": "new1"}, k2: {"v": "old2"}}, upds, true},
		// Crashed after the record, before any write.
		{"prepared-none", store.StatePrepared, origs, upds, true},
		// Crashed after every write, before the record delete.
		{"prepared-all", store.StatePrepared, upds, upds, true},
		// Crashed mid-rollback with doc 1 already restored.
		{"rolling-back-partial", store.StateRollingBack,
			map[string]store.Doc{k1: {"v": "old1"}, k3: {"v": "new3"}}, origs, false},
		// Crashed after ROLLING-BACK, before any restore.
		{"rolling-back-none", store.StateRollingBack, upds, origs, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := store.NewMemStore()
			craft(t, s, "crash", tc.state, origs, upds, tc.current)
			m := NewWith(s, Options{})
			out := watchOutcomes(m)
			if err := m.Start(ctx); err != nil {
				t.Fatalf("start: %v", err)
			}
			for k, want := range tc.want {
				got := mustGet(t, s, refFromKey(k))
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s = %v, want %v", k, got, want)
				}
			}
			assertClean(t, s, m, "crash", ref("1"), ref("2"), ref("3"))
			out.expect(t, "crash", tc.committed)
			// Idempotent: a crash during recovery reduces to running it again.
			if err := m.Recover(ctx); err != nil {
				t.Fatalf("second recover: %v", err)
			}
			for k, want := range tc.want {
				if got := mustGet(t, s, refFromKey(k)); !reflect.DeepEqual(got, want) {
					t.Fatalf("after second recover %s = %v, want %v", k, got, want)
				}
			}
			// The manager serves once recovery is done.
			if err := m.Execute(ctx, Txn{ID: "next", Ops: []Op{{Ref: ref("1"), Doc: store.Doc{"v": "x"}}}}); err != nil {
				t.Fatalf("execute after recovery: %v", err)
			}
		})
	}
}

// TestExecuteBeforeStart: a manager that has not run recovery rejects
// transactions and reads, and touches nothing.
func TestExecuteBeforeStart(t *testing.T) {
	s := store.NewMemStore()
	m := New(s)
	err := m.Execute(ctx, Txn{ID: "t1", Ops: []Op{{Ref: ref("1"), Doc: store.Doc{"v": 1.0}}}})
	if !errors.Is(err, ErrNotReady) {
		t.Fatalf("Execute before Start: err = %v, want ErrNotReady", err)
	}
	if _, err := m.Read(ctx, "r1", []store.DocRef{ref("1")}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Read before Start: err = %v, want ErrNotReady", err)
	}
	if len(s.Journal) != 0 {
		t.Fatalf("store touched before Start: %v", s.Journal)
	}
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Execute(ctx, Txn{ID: "t1", Ops: []Op{{Ref: ref("1"), Doc: store.Doc{"v": 1.0}}}}); err != nil {
		t.Fatalf("Execute after Start: %v", err)
	}
}

// TestOwnsRejectsOutsidePartition: a transaction touching a document
// outside the manager's partition is rejected before anything is locked,
// read, or written.
func TestOwnsRejectsOutsidePartition(t *testing.T) {
	s := store.NewMemStore()
	m := NewWith(s, Options{Owns: func(r store.DocRef) bool { return strings.HasPrefix(r.ID, "a-") }})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	inside, outside := ref("a-1"), ref("b-1")
	err := m.Execute(ctx, Txn{ID: "x", Ops: []Op{
		{Ref: inside, Doc: store.Doc{"v": 1.0}},
		{Ref: outside, Doc: store.Doc{"v": 1.0}},
	}})
	if !errors.Is(err, ErrOutsidePartition) {
		t.Fatalf("err = %v, want ErrOutsidePartition", err)
	}
	if len(s.Journal) != 0 {
		t.Fatalf("rejected transaction wrote: %v", s.Journal)
	}
	assertClean(t, s, m, "x", inside, outside)
	if err := m.Execute(ctx, Txn{ID: "y", Ops: []Op{{Ref: inside, Doc: store.Doc{"v": 2.0}}}}); err != nil {
		t.Fatalf("transaction inside the partition: %v", err)
	}
	out.expect(t, "y", true)
}

// TestSerializedConflicts: two conflicting transactions submitted
// concurrently both commit, and the final state equals one of the two
// serial outcomes.
func TestSerializedConflicts(t *testing.T) {
	s := store.NewMemStore()
	m := started(t, s, Options{})
	a := Txn{ID: "ta", Ops: []Op{
		{Ref: ref("x"), Doc: store.Doc{"by": "ta"}},
		{Ref: ref("y"), Doc: store.Doc{"by": "ta"}},
	}}
	b := Txn{ID: "tb", Ops: []Op{
		{Ref: ref("y"), Doc: store.Doc{"by": "tb"}},
		{Ref: ref("x"), Doc: store.Doc{"by": "tb"}},
	}}
	ra, rb := m.Submit(ctx, a), m.Submit(ctx, b)
	if r := <-ra; r.Err != nil {
		t.Fatal(r.Err)
	}
	if r := <-rb; r.Err != nil {
		t.Fatal(r.Err)
	}
	x, y := mustGet(t, s, ref("x")), mustGet(t, s, ref("y"))
	if x["by"] != y["by"] {
		t.Fatalf("non-serializable outcome: x=%v y=%v", x, y)
	}
}

// failGetStore fails the before-image read of one document.
type failGetStore struct {
	store.Store
	target string
}

func (s *failGetStore) GetDoc(ctx context.Context, r store.DocRef) (store.Doc, store.Version, error) {
	if r.Key() == s.target {
		return nil, store.Version{}, errors.New("read failure")
	}
	return s.Store.GetDoc(ctx, r)
}

// TestBeforeImageReadFailureTouchesNothing: when the before-image read
// fails, nothing has been written, so nothing may be written: no record, no
// compensation (an unread target must not be mistaken for a CREATE and
// deleted), and the locks are released.
func TestBeforeImageReadFailureTouchesNothing(t *testing.T) {
	mem := store.NewMemStore()
	d1, d2 := ref("1"), ref("2")
	for _, r := range []store.DocRef{d1, d2} {
		if _, err := mem.PutDoc(ctx, r, store.Doc{"bal": 100.0}); err != nil {
			t.Fatal(err)
		}
	}
	seed := len(mem.Journal)
	m := NewWith(&failGetStore{Store: mem, target: d2.Key()}, Options{})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Execute(ctx, Txn{ID: "R", Ops: []Op{
		{Ref: d1, Doc: store.Doc{"bal": 90.0}},
		{Ref: d2, Doc: store.Doc{"bal": 110.0}},
	}}); err == nil {
		t.Fatal("expected failure")
	}
	if extra := mem.Journal[seed:]; len(extra) != 0 {
		t.Fatalf("failed read was followed by writes: %v", extra)
	}
	for _, r := range []store.DocRef{d1, d2} {
		if d := mustGet(t, mem, r); d == nil || d["bal"] != 100.0 {
			t.Errorf("%s = %v, want untouched {bal:100}", r.Key(), d)
		}
	}
	assertClean(t, mem, m, "R", d1, d2)
	out.expect(t, "R", false)
}

// uncertainCreateStore applies the record create and then reports a
// failure, as when the acknowledgment is lost after the engine applied it.
type uncertainCreateStore struct {
	store.Store
	fired atomic.Int32
}

func (s *uncertainCreateStore) PutMetaIf(ctx context.Context, meta store.TxnMeta, v store.Version) (store.Version, error) {
	ver, err := s.Store.PutMetaIf(ctx, meta, v)
	if err == nil && !v.Exists() {
		s.fired.Add(1)
		return store.Version{}, errors.New("connection reset after create")
	}
	return ver, err
}

// TestUncertainRecordCreate: the record create lands but its
// acknowledgment is lost. No document has been written, so the executor
// deletes the record, releases, and reports abort.
func TestUncertainRecordCreate(t *testing.T) {
	mem := store.NewMemStore()
	d1, d2 := ref("1"), ref("2")
	for _, r := range []store.DocRef{d1, d2} {
		if _, err := mem.PutDoc(ctx, r, store.Doc{"bal": 100.0}); err != nil {
			t.Fatal(err)
		}
	}
	us := &uncertainCreateStore{Store: mem}
	m := NewWith(us, Options{})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Execute(ctx, Txn{ID: "U", Ops: []Op{
		{Ref: d1, Doc: store.Doc{"bal": 90.0}},
		{Ref: d2, Doc: store.Doc{"bal": 110.0}},
	}}); err == nil {
		t.Fatal("expected an error for an unacknowledged record create")
	}
	if us.fired.Load() != 1 {
		t.Fatalf("uncertain create fired %d times, want 1", us.fired.Load())
	}
	journalIndex(t, mem.Journal, "meta:U:PREPARED") // the create did land
	journalIndex(t, mem.Journal, "meta:U:ABORTED")  // and was overwritten by a tombstone
	for _, r := range []store.DocRef{d1, d2} {
		if d := mustGet(t, mem, r); d["bal"] != 100.0 {
			t.Errorf("%s = %v, want untouched {bal:100}", r.Key(), d)
		}
		if o := m.Locks().Owner(r.Key()); o != "" {
			t.Fatalf("lock on %s still held by %q", r.Key(), o)
		}
	}
	// A delayed create of the record, arriving now, must fail.
	late := store.TxnMeta{TxnID: "U", State: store.StatePrepared, Targets: []store.DocRef{d1, d2}}
	if _, err := mem.PutMetaIf(ctx, late, store.Version{}); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("delayed create after abort: err = %v, want version conflict", err)
	}
	if rec, err := mem.GetMeta(ctx, "U"); err != nil || rec.State != store.StateAborted {
		t.Fatalf("record = %+v (err %v), want the ABORTED tombstone", rec, err)
	}
	// The watchdog removes the tombstone after its grace period and takes
	// nothing over.
	w := &Watchdog{Manager: m, Timeout: time.Hour, Poll: time.Hour, AbortedTTL: time.Nanosecond}
	time.Sleep(time.Millisecond)
	if err := w.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if w.TakenOver.Load() != 0 {
		t.Fatalf("watchdog took over an ABORTED tombstone")
	}
	assertClean(t, mem, m, "U", d1, d2)
	out.expect(t, "U", false)
}

// TestRecoveryDeletesAbortedTombstone: recovery removes ABORTED tombstones
// without touching documents or locks.
func TestRecoveryDeletesAbortedTombstone(t *testing.T) {
	mem := store.NewMemStore()
	d1 := ref("1")
	if _, err := mem.PutDoc(ctx, d1, store.Doc{"bal": 100.0}); err != nil {
		t.Fatal(err)
	}
	if err := mem.PutMeta(ctx, store.TxnMeta{TxnID: "X", State: store.StateAborted, Targets: []store.DocRef{d1}}); err != nil {
		t.Fatal(err)
	}
	m := NewWith(mem, Options{})
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if d := mustGet(t, mem, d1); d["bal"] != 100.0 {
		t.Fatalf("d1 = %v, want untouched", d)
	}
	assertClean(t, mem, m, "X", d1)
}

// lostDeleteAckStore deletes the record and then reports a failure the
// first time, as when the acknowledgment of the commit-point delete is lost.
type lostDeleteAckStore struct {
	store.Store
	fired atomic.Bool
}

func (s *lostDeleteAckStore) DeleteMeta(ctx context.Context, id string) error {
	if err := s.Store.DeleteMeta(ctx, id); err != nil {
		return err
	}
	if s.fired.CompareAndSwap(false, true) {
		return errors.New("connection reset after delete")
	}
	return nil
}

// TestLostDeleteAckCommits: every document write is acknowledged, so the
// transaction has committed; a lost acknowledgment of the record delete
// must not turn it into a rollback.
func TestLostDeleteAckCommits(t *testing.T) {
	mem := store.NewMemStore()
	d1, d2 := ref("1"), ref("2")
	ls := &lostDeleteAckStore{Store: mem}
	m := NewWith(ls, Options{})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Execute(ctx, Txn{ID: "D", Ops: []Op{
		{Ref: d1, Doc: store.Doc{"bal": 1.0}},
		{Ref: d2, Doc: store.Doc{"bal": 2.0}},
	}}); err != nil {
		t.Fatalf("Execute = %v, want nil (commit point passed)", err)
	}
	if !ls.fired.Load() {
		t.Fatal("lost delete acknowledgment was not injected")
	}
	if d := mustGet(t, mem, d1); d["bal"] != 1.0 {
		t.Errorf("d1 = %v, want committed 1", d)
	}
	if d := mustGet(t, mem, d2); d["bal"] != 2.0 {
		t.Errorf("d2 = %v, want committed 2", d)
	}
	for _, e := range mem.Journal {
		if e == "meta:D:ROLLING-BACK" {
			t.Fatalf("rolled back after the commit point: %v", mem.Journal)
		}
	}
	assertClean(t, mem, m, "D", d1, d2)
	out.expect(t, "D", true)
}

// TestParallelRecovery: many records with disjoint targets are recovered
// at once, and two records that share a document are never recovered at
// the same time: the later one in ListMeta order runs in a later round, so
// its image is the one left. Run with -race.
func TestParallelRecovery(t *testing.T) {
	s := store.NewMemStore()
	const n = 100
	for i := 0; i < n; i++ {
		k := ref(fmt.Sprint(i)).Key()
		craft(t, s, fmt.Sprintf("t%03d", i), store.StatePrepared,
			map[string]store.Doc{k: {"v": "old"}}, map[string]store.Doc{k: {"v": fmt.Sprint("new", i)}},
			map[string]store.Doc{k: {"v": "old"}})
	}
	m := NewWith(s, Options{RecoveryWorkers: 8})
	out := watchOutcomes(m)
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("t%03d", i)
		out.expect(t, id, true)
		if got := mustGet(t, s, ref(fmt.Sprint(i))); got["v"] != fmt.Sprint("new", i) {
			t.Fatalf("doc %d = %v", i, got)
		}
	}
	if left, _ := s.ListMeta(ctx); len(left) != 0 {
		t.Fatalf("%d records left", len(left))
	}

	// Two records on one document: rounds keep them apart.
	k := ref("x").Key()
	a := craft(t, s, "ra", store.StateRollingBack, map[string]store.Doc{k: {"v": "a0"}}, map[string]store.Doc{k: {"v": "a1"}}, nil)
	b := craft(t, s, "rb", store.StateAborted, map[string]store.Doc{k: {"v": "b0"}}, map[string]store.Doc{k: {"v": "b1"}}, nil)
	_, _ = a, b
	if err := m.Recover(ctx); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if got := mustGet(t, s, ref("x")); got["v"] != "a0" {
		t.Fatalf("x = %v, want the rolled-back image", got)
	}
}

// failPutStore fails every conditional document write while fail is set.
type failPutStore struct {
	store.Store
	fail atomic.Bool
}

func (s *failPutStore) PutDocIf(ctx context.Context, r store.DocRef, d store.Doc, v store.Version) (store.Version, error) {
	if s.fail.Load() {
		return store.Version{}, errors.New("injected write failure")
	}
	return s.Store.PutDocIf(ctx, r, d, v)
}

// TestRecoveryFailureKeepsRecordAndBlocksAdmission: if a redo or restore
// fails during startup recovery, the record stays, Start returns the error,
// and the manager admits no transaction; a later Start finishes the job.
func TestRecoveryFailureKeepsRecordAndBlocksAdmission(t *testing.T) {
	for _, st := range []store.TxnState{store.StatePrepared, store.StateRollingBack} {
		t.Run(string(st), func(t *testing.T) {
			mem := store.NewMemStore()
			k := ref("1").Key()
			craft(t, mem, "crash", st, map[string]store.Doc{k: {"v": "old"}}, map[string]store.Doc{k: {"v": "new"}},
				map[string]store.Doc{k: {"v": "mid"}})
			fs := &failPutStore{Store: mem}
			fs.fail.Store(true)
			m := NewWith(fs, Options{})
			if err := m.Start(ctx); err == nil {
				t.Fatal("Start succeeded although recovery could not write")
			}
			if _, err := mem.GetMeta(ctx, "crash"); err != nil {
				t.Fatalf("record lost after a failed recovery: %v", err)
			}
			if err := m.Execute(ctx, Txn{ID: "t", Ops: []Op{{Ref: ref("2"), Doc: store.Doc{"v": 1.0}}}}); !errors.Is(err, ErrNotReady) {
				t.Fatalf("Execute after failed recovery = %v, want ErrNotReady", err)
			}
			fs.fail.Store(false)
			m2 := NewWith(fs, Options{})
			if err := m2.Start(ctx); err != nil {
				t.Fatalf("second Start: %v", err)
			}
			want := map[store.TxnState]string{store.StatePrepared: "new", store.StateRollingBack: "old"}[st]
			if d := mustGet(t, mem, ref("1")); d["v"] != want {
				t.Fatalf("doc = %v, want %s", d, want)
			}
			if _, err := mem.GetMeta(ctx, "crash"); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("record left after successful recovery: %v", err)
			}
		})
	}
}
