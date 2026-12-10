package txn

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigbases/2pcdl/store"
)

// chStoreForTest returns a CHStore with a fresh record table and the name
// of a fresh document table; both are dropped when the test ends. Skipped
// unless CH_URL is set (e.g. CH_URL=http://localhost:18123).
func chStoreForTest(t *testing.T) (*store.CHStore, string) {
	t.Helper()
	chURL := os.Getenv("CH_URL")
	if chURL == "" {
		t.Skip("CH_URL not set; skipping live ClickHouse integration test")
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	c := store.NewCHStore(chURL)
	c.Username = os.Getenv("CH_USER")
	c.Password = os.Getenv("CH_PASS")
	c.MetaTable = "t_meta_" + suffix
	docs := "t_docs_" + suffix
	t.Cleanup(func() {
		for _, name := range []string{c.MetaTable, docs, docs + "_b"} {
			if tbl, err := c.Ident(name); err == nil {
				_, _ = c.Exec(context.Background(), c.DropDDL(tbl), nil)
			}
		}
	})
	return c, docs
}

// TestClickHouseEndToEnd validates the protocol on ClickHouse: commit
// across two tables, the versioned-mode conditional-write contract, recovery of a
// PREPARED record, and rollback, all through the same manager used for
// Elasticsearch.
func TestClickHouseEndToEnd(t *testing.T) {
	c, orders := chStoreForTest(t)
	payments := orders + "_b"
	m := started(t, c, Options{})

	oRef := store.DocRef{Index: orders, ID: "o-1"}
	pRef := store.DocRef{Index: payments, ID: "p-1"}

	// 1. Committed transaction across two tables.
	if err := m.Execute(ctx, Txn{ID: "ch-commit", Ops: []Op{
		{Ref: oRef, Doc: store.Doc{"item": "gpu", "amount": 900.0}},
		{Ref: pRef, Doc: store.Doc{"order": "o-1", "amount": 900.0}},
	}}); err != nil {
		t.Fatal(err)
	}
	doc, v, err := c.GetDoc(ctx, oRef)
	if err != nil || !v.Exists() || doc["item"] != "gpu" {
		t.Fatalf("committed doc: %v v=%v err=%v", doc, v, err)
	}
	assertClean(t, c, m, "ch-commit", oRef, pRef)

	// 2. Conditional write contract (R3 via lock-protected RMW).
	if _, err := c.PutDocIf(ctx, oRef, store.Doc{"item": "gpu", "amount": 1.0},
		store.Version{SeqNo: v.SeqNo + 99, PrimaryTerm: 1}); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("stale conditional write: want ErrVersionConflict, got %v", err)
	}

	// 3. Recovery: a PREPARED record whose CREATE target was not written.
	crashRef := store.DocRef{Index: orders, ID: "o-crash"}
	metaRec := store.TxnMeta{
		TxnID: "ch-crash", CreatedAt: time.Now(), UpdatedAt: time.Now(),
		State:       store.StatePrepared,
		Targets:     []store.DocRef{crashRef},
		OriginalDoc: map[string]store.Doc{crashRef.Key(): nil},
		UpdatedDoc:  map[string]store.Doc{crashRef.Key(): {"item": "ssd", "amount": 100.0}},
	}
	if _, err := c.PutMetaIf(ctx, metaRec, store.Version{}); err != nil {
		t.Fatal(err)
	}
	m2 := NewWith(c, Options{})
	out := watchOutcomes(m2)
	if err := m2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	out.expect(t, "ch-crash", true)
	doc, v, err = c.GetDoc(ctx, crashRef)
	if err != nil || !v.Exists() || doc["item"] != "ssd" {
		t.Fatalf("recovered doc: %v v=%v err=%v", doc, v, err)
	}
	assertClean(t, c, m2, "ch-crash", crashRef)

	// 4. Rollback: inject a failure on the payment write; the restore runs
	//    against the real engine and must put the before-images back.
	fs := &failingStore{Store: c, failKey: pRef.Key()}
	m3 := started(t, fs, Options{})
	err = m3.Execute(ctx, Txn{ID: "ch-rollback", Ops: []Op{
		{Ref: oRef, Doc: store.Doc{"item": "tampered", "amount": 0.0}},
		{Ref: pRef, Doc: store.Doc{"order": "o-1", "amount": 1.0}},
	}})
	if err == nil {
		t.Fatal("expected injected failure")
	}
	doc, _, err = c.GetDoc(ctx, oRef)
	if err != nil || doc["item"] != "gpu" {
		t.Fatalf("rollback did not restore before-image: %v err=%v", doc, err)
	}
	doc, _, err = c.GetDoc(ctx, pRef)
	if err != nil || doc["amount"] != 900.0 {
		t.Fatalf("payment altered by rolled-back txn: %v err=%v", doc, err)
	}
	assertClean(t, c, m3, "ch-rollback", oRef, pRef)
}

// failingStore delegates to a real Store but fails the first conditional
// write against failKey, simulating a transient engine failure. It does not
// implement store.Batcher, so every write passes through PutDocIf.
type failingStore struct {
	store.Store
	failKey string
	fired   atomic.Bool
}

func (f *failingStore) PutDocIf(ctx context.Context, ref store.DocRef, doc store.Doc, v store.Version) (store.Version, error) {
	if ref.Key() == f.failKey && f.fired.CompareAndSwap(false, true) {
		return store.Version{}, errors.New("injected transient engine failure")
	}
	return f.Store.PutDocIf(ctx, ref, doc, v)
}

// delayInsert arms c.InsertHook so the first verified insert to target is
// held back: the caller times out (its context is cancelled) while the
// insert itself is still in flight and reaches ClickHouse when gate closes.
// On the batched path the hook sees one INSERT per table, named by its
// first row's ref, so the held-back INSERT carries every row of that table.
func delayInsert(c *store.CHStore, target string) (reached, gate chan struct{}, landed chan error) {
	reached, gate, landed = make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var once sync.Once
	c.InsertHook = func(ctx context.Context, r store.DocRef, insert func(context.Context) error) error {
		stall := false
		if r.Key() == target {
			once.Do(func() { stall = true })
		}
		if !stall {
			return insert(ctx)
		}
		go func() { <-gate; landed <- insert(context.Background()) }()
		close(reached)
		<-ctx.Done()
		return ctx.Err()
	}
	return
}

// TestClickHouseStaleWriteShadowed is the B5 scenario on ClickHouse, which
// cannot reject a delayed write: the delayed write of a cancelled
// transaction lands after its rollback and after a later commit, and must
// stay invisible because later writes carry higher versions.
func TestClickHouseStaleWriteShadowed(t *testing.T) {
	c, docs := chStoreForTest(t)
	d1, d2 := store.DocRef{Index: docs, ID: "1"}, store.DocRef{Index: docs, ID: "2"}
	for _, r := range []store.DocRef{d1, d2} {
		if _, err := c.PutDoc(ctx, r, store.Doc{"bal": 100.0}); err != nil {
			t.Fatal(err)
		}
	}
	m := started(t, c, Options{})
	reached, gate, landed := delayInsert(c, d1.Key())
	aDone := make(chan error, 1)
	go func() {
		aDone <- m.Execute(ctx, Txn{ID: "A", Ops: []Op{
			{Ref: d1, Doc: store.Doc{"bal": 90.0}},
			{Ref: d2, Doc: store.Doc{"bal": 110.0}},
		}})
	}()
	<-reached
	time.Sleep(2 * time.Millisecond)
	w := &Watchdog{Manager: m, Timeout: 0, Poll: time.Hour}
	if err := w.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-aDone; err == nil {
		t.Fatal("A must not commit after a timeout")
	}
	if w.Cancelled.Load() != 1 {
		t.Fatalf("watchdog cancelled %d, want 1", w.Cancelled.Load())
	}
	if err := m.Execute(ctx, Txn{ID: "B", Ops: []Op{
		{Ref: d1, Doc: store.Doc{"bal": 50.0}},
		{Ref: d2, Doc: store.Doc{"bal": 150.0}},
	}}); err != nil {
		t.Fatalf("B: %v", err)
	}
	close(gate)
	if err := <-landed; err != nil { // the check passed long ago; the insert lands now
		t.Fatalf("late insert: %v", err)
	}
	for r, want := range map[store.DocRef]float64{d1: 50, d2: 150} {
		doc, _, err := c.GetDoc(ctx, r)
		if err != nil || doc["bal"] != want {
			t.Errorf("%s = %v (err %v), want B's committed %v", r.Key(), doc, err, want)
		}
	}
	assertClean(t, c, m, "A", d1, d2)
}

// TestClickHouseStaleWriteAfterRollbackOnly: the delayed write of a
// cancelled transaction lands after its rollback and nothing writes the
// documents afterwards. The rollback's restores carry strictly higher
// versions, so the rolled-back values stay visible.
func TestClickHouseStaleWriteAfterRollbackOnly(t *testing.T) {
	c, docs := chStoreForTest(t)
	d1, d2 := store.DocRef{Index: docs, ID: "1"}, store.DocRef{Index: docs, ID: "2"}
	for _, r := range []store.DocRef{d1, d2} {
		if _, err := c.PutDoc(ctx, r, store.Doc{"bal": 100.0}); err != nil {
			t.Fatal(err)
		}
	}
	m := started(t, c, Options{})
	reached, gate, landed := delayInsert(c, d1.Key())
	aDone := make(chan error, 1)
	go func() {
		aDone <- m.Execute(ctx, Txn{ID: "A", Ops: []Op{
			{Ref: d1, Doc: store.Doc{"bal": 90.0}},
			{Ref: d2, Doc: store.Doc{"bal": 110.0}},
		}})
	}()
	<-reached
	time.Sleep(2 * time.Millisecond)
	if err := (&Watchdog{Manager: m, Timeout: 0, Poll: time.Hour}).Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-aDone; err == nil {
		t.Fatal("A must not commit after a timeout")
	}
	close(gate)
	if err := <-landed; err != nil {
		t.Fatalf("late insert: %v", err)
	}
	for _, r := range []store.DocRef{d1, d2} {
		doc, _, err := c.GetDoc(ctx, r)
		if err != nil || doc["bal"] != 100.0 {
			t.Errorf("%s = %v (err %v), want rolled-back 100", r.Key(), doc, err)
		}
	}
	assertClean(t, c, m, "A", d1, d2)
}

// TestClickHouseStaleCreateFenced: the CREATE-target case of the delayed
// write. d1 is absent; A's insert creating d1 is delayed past A's rollback.
// The rollback writes a tombstone with a newer version, so the delayed row
// never becomes visible and d1 stays absent.
func TestClickHouseStaleCreateFenced(t *testing.T) {
	c, docs := chStoreForTest(t)
	d1, d2 := store.DocRef{Index: docs, ID: "1"}, store.DocRef{Index: docs, ID: "2"}
	if _, err := c.PutDoc(ctx, d2, store.Doc{"bal": 100.0}); err != nil {
		t.Fatal(err)
	}
	m := started(t, c, Options{})
	reached, gate, landed := delayInsert(c, d1.Key())
	aDone := make(chan error, 1)
	go func() {
		aDone <- m.Execute(ctx, Txn{ID: "A", Ops: []Op{
			{Ref: d1, Doc: store.Doc{"bal": 10.0}}, // create
			{Ref: d2, Doc: store.Doc{"bal": 90.0}},
		}})
	}()
	<-reached
	time.Sleep(2 * time.Millisecond)
	if err := (&Watchdog{Manager: m, Timeout: 0, Poll: time.Hour}).Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-aDone; err == nil {
		t.Fatal("A must not commit after a timeout")
	}
	close(gate)
	if err := <-landed; err != nil {
		t.Fatalf("late insert: %v", err)
	}
	if doc, v, err := c.GetDoc(ctx, d1); err != nil || doc != nil || v.Exists() {
		t.Errorf("d1 = %v (v %v, err %v), want absent", doc, v, err)
	}
	if doc, _, err := c.GetDoc(ctx, d2); err != nil || doc["bal"] != 100.0 {
		t.Errorf("d2 = %v (err %v), want rolled-back 100", doc, err)
	}
	assertClean(t, c, m, "A", d1, d2)
}

// TestClickHouseConcurrentTransfers: concurrent read-modify-write transfers
// on ClickHouse keep the total, without and with group commit.
func TestClickHouseConcurrentTransfers(t *testing.T) {
	for _, o := range []Options{{}, {GroupCommit: true, Flushers: 2}} {
		t.Run(fmt.Sprintf("group-commit=%v", o.GroupCommit), func(t *testing.T) {
			c, docs := chStoreForTest(t)
			m := started(t, c, o)
			const keys, workers, per = 6, 6, 15
			for i := 0; i < keys; i++ {
				if _, err := c.PutDoc(ctx, store.DocRef{Index: docs, ID: fmt.Sprint(i)}, store.Doc{"bal": 1000.0}); err != nil {
					t.Fatal(err)
				}
			}
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					for i := 0; i < per; i++ {
						a, b := (w+i)%keys, (w+2*i+1)%keys
						if a == b {
							b = (b + 1) % keys
						}
						ra, rb := store.DocRef{Index: docs, ID: fmt.Sprint(a)}, store.DocRef{Index: docs, ID: fmt.Sprint(b)}
						if err := m.Execute(ctx, Txn{ID: fmt.Sprintf("w%d-%d", w, i), Ops: []Op{{Ref: ra}, {Ref: rb}},
							Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
								return map[string]store.Doc{
									ra.Key(): {"bal": o[ra.Key()]["bal"].(float64) - 7},
									rb.Key(): {"bal": o[rb.Key()]["bal"].(float64) + 7},
								}, nil
							}}); err != nil {
							t.Error(err)
						}
					}
				}(w)
			}
			wg.Wait()
			sum := 0.0
			for i := 0; i < keys; i++ {
				doc, _, err := c.GetDoc(ctx, store.DocRef{Index: docs, ID: fmt.Sprint(i)})
				if err != nil {
					t.Fatal(err)
				}
				sum += doc["bal"].(float64)
			}
			if sum != keys*1000 {
				t.Fatalf("sum = %v, want %v", sum, keys*1000)
			}
			if left, err := c.ListMeta(ctx); err != nil || len(left) != 0 {
				t.Fatalf("records left: %d (err %v)", len(left), err)
			}
		})
	}
}
