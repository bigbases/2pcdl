// Command latecreate injects the delayed document create of Section
// "Delayed writes": a transaction creates a new document, the request that
// carries the create fails at once with a transport error, the transaction
// rolls back, and the request reaches the engine -delay later. Every
// transaction creates one fresh document and increments its client's
// counter document in the same unit (read-modify-write), so a unit is
// multi-document. After every delayed request has been answered, the run
// checks that no rolled-back transaction's document is visible (a
// resurrected create), that every committed one is, and that every counter
// equals its client's committed transactions. A watchdog runs as in the
// fault phases of agentbench: an executor whose rollback cannot finish
// leaves its record and locks to it. Outcomes are the final ones the
// manager reports (OnOutcome), and the checks wait until no record other
// than an ABORTED tombstone is left. One JSON line per run.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bigbases/2pcdl/internal/benchfx"
	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

// lateStore fails, with probability p, a write request that carries a
// document create (a conditional write on an absent version) and sends it
// to the engine d later. On Elasticsearch the engine checks the condition,
// so the whole request is sent late, and the run counts the late creates
// the engine rejected and those it applied. On ClickHouse the adapter
// checks the version before it sends the INSERT, so the check runs at
// once and the INSERTs it verified, with their versions, are the requests
// that land late (CHStore.InsertHook); whether such a row takes effect
// shows only in the final read.
type lateStore struct {
	store.Store
	b   store.Batcher
	ch  bool
	p   float64
	d   time.Duration
	mu  sync.Mutex
	rng *rand.Rand
	wg  sync.WaitGroup

	injected, fenced, applied, lateInserts atomic.Int64
}

type lateKey struct{}

// insertHook sends an INSERT of a failed request d later.
func (l *lateStore) insertHook(ctx context.Context, _ store.DocRef, insert func(context.Context) error) error {
	if ctx.Value(lateKey{}) == nil {
		return insert(ctx)
	}
	l.lateInserts.Add(1)
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		time.Sleep(l.d)
		_ = insert(context.Background())
	}()
	return errInjected
}

var errInjected = errors.New("injected transport error")

func (l *lateStore) GetDocs(ctx context.Context, refs []store.DocRef) ([]store.Doc, []store.Version, error) {
	return l.b.GetDocs(ctx, refs)
}

func (l *lateStore) Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error) {
	creates := false
	for _, op := range ops {
		if op.Kind == store.OpPutDocIf && !op.Ver.Exists() {
			creates = true
		}
	}
	l.mu.Lock()
	fail := creates && l.rng.Float64() < l.p
	l.mu.Unlock()
	if !fail {
		return l.b.Apply(ctx, ops)
	}
	l.injected.Add(1)
	if l.ch {
		return l.b.Apply(context.WithValue(ctx, lateKey{}, true), ops)
	}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		time.Sleep(l.d)
		res, err := l.b.Apply(context.Background(), ops)
		if err != nil {
			return
		}
		for i, r := range res {
			if ops[i].Kind != store.OpPutDocIf || ops[i].Ver.Exists() {
				continue
			}
			switch {
			case errors.Is(r.Err, store.ErrVersionConflict):
				l.fenced.Add(1)
			case r.Err == nil:
				l.applied.Add(1)
			}
		}
	}()
	return nil, errInjected
}

type report struct {
	Engine      string  `json:"engine"`
	Seed        int64   `json:"seed"`
	Clients     int     `json:"clients"`
	Txns        int     `json:"txns"`
	P           float64 `json:"p"`
	DelayMs     int64   `json:"delay_ms"`
	Committed   int     `json:"committed"`
	Aborted     int     `json:"aborted"`
	WdTakenOver int64   `json:"wd_taken_over"`
	Injected    int64   `json:"injected"`
	LateFenced  int64   `json:"late_creates_fenced"`
	LateApplied int64   `json:"late_creates_applied"`
	LateInserts int64   `json:"late_inserts"`
	Resurrected int     `json:"resurrected"`
	LostCommits int     `json:"lost_commits"`
	CounterBad  int     `json:"counters_wrong"`
	MetaLeft    int     `json:"meta_left"`
	OK          bool    `json:"ok"`
}

func main() {
	engine := flag.String("engine", "es", "es | ch")
	esURL := flag.String("es", "http://localhost:19401", "Elasticsearch URL")
	chURL := flag.String("ch", "http://localhost:18123", "ClickHouse HTTP URL")
	chCluster := flag.String("chcluster", "", "ClickHouse cluster name (replicated tables)")
	chQuorum := flag.Int("chquorum", 0, "ClickHouse insert_quorum (0: off)")
	clients := flag.Int("clients", 8, "concurrent clients")
	perClient := flag.Int("txns", 50, "transactions per client")
	p := flag.Float64("p", 0.2, "probability that a request carrying a document create fails and lands late")
	delay := flag.Duration("delay", 3*time.Second, "delay of a failed request")
	seed := flag.Int64("seed", 1, "PRNG seed")
	gc := flag.Bool("gc", true, "group commit")
	wdTimeout := flag.Duration("wdtimeout", 5*time.Second, "watchdog timeout")
	wdPoll := flag.Duration("wdpoll", time.Second, "watchdog poll interval")
	settle := flag.Duration("settle", 5*time.Minute, "longest wait for the watchdog to finish the remaining records")
	noTomb := flag.Bool("notomb", false, "Elasticsearch control: use physical deletes instead of document tombstones")
	flag.Parse()
	ctx := context.Background()

	cfg := benchfx.Config{Engine: *engine, ESURL: *esURL, CHURL: *chURL, CHCluster: *chCluster}
	if *chQuorum > 0 {
		cfg.CHSet = map[string]string{"insert_quorum": fmt.Sprint(*chQuorum), "insert_quorum_parallel": "1", "insert_deduplicate": "0"}
	} else if *chCluster != "" {
		cfg.CHSet = map[string]string{"insert_deduplicate": "0"}
	}
	eng, err := benchfx.New(cfg)
	if err != nil {
		fatal("%v", err)
	}
	if *noTomb && eng.ES != nil {
		eng.ES.PhysicalDeletes = true
	}
	const index = "latecreate"
	counter := func(c int) store.DocRef { return store.DocRef{Index: index, ID: fmt.Sprintf("counter-%d", c)} }
	fresh := func(c, i int) store.DocRef { return store.DocRef{Index: index, ID: fmt.Sprintf("new-%d-%d", c, i)} }
	var refs []store.DocRef
	var docs []store.Doc
	for c := 0; c < *clients; c++ {
		refs = append(refs, counter(c))
		docs = append(docs, store.Doc{"n": 0.0})
	}
	eng.UsePartition(0)
	if err := eng.Reset(ctx, benchfx.Indices(refs), 1, refs, docs); err != nil {
		fatal("reset: %v", err)
	}
	ls := &lateStore{Store: eng.St, b: eng.B, ch: eng.CH != nil, p: *p, d: *delay, rng: rand.New(rand.NewSource(*seed))}
	if ls.ch {
		eng.CH.InsertHook = ls.insertHook
	}
	m := txn.NewWith(ls, txn.Options{GroupCommit: *gc, Flushers: 2})
	var omu sync.Mutex
	outcomes := map[string]bool{}
	m.OnOutcome = func(id string, ok bool) { omu.Lock(); outcomes[id] = ok; omu.Unlock() }
	if err := m.Start(ctx); err != nil {
		fatal("start: %v", err)
	}
	wd := &txn.Watchdog{Manager: m, Timeout: *wdTimeout, Poll: *wdPoll}
	wdCtx, wdStop := context.WithCancel(ctx)
	go wd.Run(wdCtx)
	var wg sync.WaitGroup
	for c := 0; c < *clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < *perClient; i++ {
				id := fmt.Sprintf("t%d-%d", c, i)
				nd, ctr := fresh(c, i), counter(c)
				_ = m.Execute(ctx, txn.Txn{ID: id, Ops: []txn.Op{{Ref: nd}, {Ref: ctr}},
					Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
						n, _ := o[ctr.Key()]["n"].(float64)
						return map[string]store.Doc{nd.Key(): {"owner": id}, ctr.Key(): {"n": n + 1}}, nil
					}})
			}
		}(c)
	}
	wg.Wait()
	pending := func() int {
		left, err := eng.St.ListMeta(ctx)
		if err != nil {
			fatal("list: %v", err)
		}
		n := 0
		for _, mt := range left {
			if mt.State != store.StateAborted { // ABORTED tombstones stay for T_ttl
				n++
			}
		}
		return n
	}
	for end := time.Now().Add(*settle); pending() > 0 && time.Now().Before(end); {
		time.Sleep(*wdPoll)
	}
	wdStop()
	ls.wg.Wait() // every delayed request has been answered

	rep := report{Engine: *engine, Seed: *seed, Clients: *clients, Txns: *clients * *perClient, P: *p, DelayMs: delay.Milliseconds(),
		Injected: ls.injected.Load(), LateFenced: ls.fenced.Load(), LateApplied: ls.applied.Load(), LateInserts: ls.lateInserts.Load(), WdTakenOver: wd.TakenOver.Load()}
	omu.Lock()
	defer omu.Unlock()
	for c := 0; c < *clients; c++ {
		var check []store.DocRef
		for i := 0; i < *perClient; i++ {
			check = append(check, fresh(c, i))
		}
		check = append(check, counter(c))
		got, _, err := eng.B.GetDocs(ctx, check)
		if err != nil {
			fatal("read: %v", err)
		}
		n := 0
		for i := 0; i < *perClient; i++ {
			id := fmt.Sprintf("t%d-%d", c, i)
			visible := got[i] != nil
			ok, known := outcomes[id]
			switch {
			case !known:
				rep.MetaLeft++ // no final outcome
			case ok:
				n++
				rep.Committed++
				if !visible || got[i]["owner"] != id {
					rep.LostCommits++
				}
			default:
				rep.Aborted++
				if visible {
					rep.Resurrected++
				}
			}
		}
		if v, _ := got[*perClient]["n"].(float64); int(v) != n {
			rep.CounterBad++
		}
	}
	rep.MetaLeft += pending()
	rep.OK = rep.Resurrected == 0 && rep.LostCommits == 0 && rep.CounterBad == 0 && rep.MetaLeft == 0
	b, _ := json.Marshal(rep)
	fmt.Println(string(b))
}

func fatal(f string, a ...any) {
	fmt.Fprintf(os.Stderr, "latecreate: "+f+"\n", a...)
	os.Exit(1)
}
