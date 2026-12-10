// Command tmcrash is the crash-injection harness. It kills the
// transaction-manager process at a chosen point of the protocol and checks
// what recovery leaves behind.
//
// Phase "run": load the workload, start -clients concurrent clients, and
// terminate the whole process with os.Exit (no deferred cleanup, lock map
// lost) the -after'th time the crash point is reached. Every in-flight
// transaction dies wherever it happens to be, so one crash exercises the
// chosen point plus whatever states the other transactions were in.
// -failp makes the document-write request of a transaction fail with that
// probability, so rollbacks happen as well. A watchdog (2 s timeout, 500 ms
// scans) runs as in a deployment.
//
// Phase "recover": a fresh process (empty lock map) runs Start (recovery),
// then checks and prints one JSON line: the workload invariant holds on
// every document, no record is left, and every document can be written
// again by a new transaction (no lock leaked).
//
// Crash points, each right after the named event was acknowledged:
//
//	lock:acquired    dwell locks held, nothing read
//	read:done        before-images read
//	record:created   PREPARED record stored
//	doc:partial      the first document of the write request applied, the
//	                 others not (the process dies inside the request)
//	doc:written      every document write acknowledged
//	record:deleted   record deleted, locks not yet released
//	rb:recorded      ROLLING-BACK stored
//	rb:partial       the first restore applied, the others not
//	rb:restored      every restore acknowledged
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
	"github.com/bigbases/2pcdl/internal/workload"
	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

// Points lists the crash points.
var Points = []string{"lock:acquired", "read:done", "record:created", "doc:partial", "doc:written",
	"record:deleted", "rb:recorded", "rb:partial", "rb:restored"}

type crashStore struct {
	store.Store
	b     store.Batcher
	point string
	after int64
	hits  atomic.Int64
	failp float64

	mu     sync.Mutex
	rng    *rand.Rand
	rbKeys map[string]bool // documents of transactions that are rolling back
	m      *txn.Manager
}

func (c *crashStore) hit(p string) {
	if p == c.point && c.hits.Add(1) == c.after {
		os.Exit(3) // abrupt: no cleanup, lock map lost
	}
}

func (c *crashStore) GetDocs(ctx context.Context, refs []store.DocRef) ([]store.Doc, []store.Version, error) {
	return c.b.GetDocs(ctx, refs)
}

func (c *crashStore) Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error) {
	var docOps, restore bool
	for _, op := range ops {
		switch op.Kind {
		case store.OpPutDocIf, store.OpDeleteDocIf:
			docOps = true
			c.mu.Lock()
			restore = restore || c.rbKeys[op.Ref.Key()]
			c.mu.Unlock()
		}
	}
	if docOps {
		if !restore && c.failp > 0 {
			c.mu.Lock()
			fail := c.rng.Float64() < c.failp
			c.mu.Unlock()
			if fail {
				return nil, errors.New("injected engine failure")
			}
		}
		partial := "doc:partial"
		if restore {
			partial = "rb:partial"
		}
		if c.point == partial && len(ops) > 1 && c.hits.Add(1) == c.after {
			_, _ = c.b.Apply(ctx, ops[:1])
			os.Exit(3) // abrupt: the request is cut after its first write
		}
	}
	res, err := c.b.Apply(ctx, ops)
	if err != nil {
		return res, err
	}
	for i, op := range ops {
		if res[i].Err != nil {
			continue
		}
		switch op.Kind {
		case store.OpCreateMeta:
			c.hit("record:created")
		case store.OpPutMetaIf:
			if op.Meta.State == store.StateRollingBack {
				c.mu.Lock()
				for _, r := range op.Meta.Targets {
					c.rbKeys[r.Key()] = true
				}
				c.mu.Unlock()
				c.hit("rb:recorded")
			}
		case store.OpDeleteMeta:
			c.mu.Lock()
			for _, r := range op.Meta.Targets {
				delete(c.rbKeys, r.Key())
			}
			c.mu.Unlock()
			c.hit("record:deleted")
		}
	}
	if docOps {
		if restore {
			c.hit("rb:restored")
		} else {
			c.hit("doc:written")
		}
	}
	return res, nil
}

type report struct {
	Engine     string   `json:"engine"`
	Workload   string   `json:"workload"`
	Point      string   `json:"point"`
	After      int64    `json:"after"`
	Seed       int64    `json:"seed"`
	Incomplete int      `json:"incomplete_before_recovery"`
	States     []string `json:"states_before_recovery"`
	RecoverErr string   `json:"recover_error"`
	RecoverMs  float64  `json:"recover_ms"`
	InvOK      bool     `json:"invariant_ok"`
	PreInvOK   bool     `json:"pre_sweep_invariant_ok,omitempty"`
	InvDetail  string   `json:"invariant_detail,omitempty"`
	MetaLeft   int      `json:"meta_left"`
	StatusDocs int      `json:"status_docs_left,omitempty"`
	LiveOK     bool     `json:"liveness_ok"`
	// Outcome reconciliation: every acknowledged commit and every
	// transaction recovery committed must be in the final documents, every
	// abort must leave no trace, and the transactions the crash left
	// without a known outcome must each be applied entirely or not at all.
	Acked          int `json:"acked_commits"`
	AckedAborts    int `json:"acked_aborts"`
	RecCommits     int `json:"recovered_commits"`
	RecAborts      int `json:"recovered_aborts"`
	Unknown        int `json:"unknown_outcome"`
	UnknownApplied int `json:"unknown_applied"`
	// Effect markers: transactions whose marker is in some but not all of
	// their documents (partial), acknowledged or recovered commits whose
	// marker is missing somewhere, and aborts whose marker is present.
	MarkerPartial    int    `json:"marker_partial"`
	MarkerLostCommit int    `json:"marker_lost_commit"`
	MarkerAbortSeen  int    `json:"marker_abort_seen"`
	ReconcileOK      bool   `json:"reconcile_ok"`
	ReconcileMsg     string `json:"reconcile_detail,omitempty"`
	OK               bool   `json:"ok"`
}

func main() {
	phase := flag.String("phase", "run", "run | recover")
	mode := flag.String("mode", "pcdl", "pcdl | cg")
	engine := flag.String("engine", "es", "es | ch")
	esURL := flag.String("es", "http://localhost:19401", "Elasticsearch URL")
	chURL := flag.String("ch", "http://localhost:18123", "ClickHouse HTTP URL")
	chCluster := flag.String("chcluster", "", "ClickHouse cluster name (replicated tables)")
	chQuorum := flag.Int("chquorum", 0, "ClickHouse insert_quorum (0: off)")
	wl := flag.String("workload", "memory", "memory | tpcc | transfer")
	agents := flag.Int("agents", 10, "memory: agents")
	docsPer := flag.Int("docs", 10, "memory: documents per agent")
	k := flag.Int("k", 4, "memory: documents per consolidation")
	keys := flag.Int("keys", 100, "transfer: keyspace")
	wh := flag.Int("wh", 2, "tpcc: warehouses")
	point := flag.String("point", "record:created", "crash point")
	after := flag.Int64("after", 50, "crash on the n-th hit of the point")
	clients := flag.Int("clients", 8, "concurrent clients")
	seed := flag.Int64("seed", 1, "PRNG seed")
	failp := flag.Float64("failp", 0, "probability that a document-write request fails")
	gc := flag.Bool("gc", true, "group commit")
	logPath := flag.String("log", "tmcrash-outcomes.log", "outcome log written by run, read by recover")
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
	w, err := workload.New(*wl, workload.Params{Keys: *keys, Agents: *agents, DocsPer: *docsPer, K: *k, Warehouses: *wh, Customers: 30, Items: 100})
	if err != nil {
		fatal("%v", err)
	}
	refs, docs := w.Docs()
	eng.UsePartition(0)
	if *mode == "cg" {
		if *engine != "es" {
			fatal("-mode cg requires -engine es")
		}
		runCgCrash(ctx, *phase, eng, w, refs, docs, *point, *after, *clients, *seed, *failp, *logPath)
		return
	}

	switch *phase {
	case "run":
		if err := eng.Reset(ctx, benchfx.Indices(refs), 1, refs, docs); err != nil {
			fatal("reset: %v", err)
		}
		cs := &crashStore{Store: eng.St, b: eng.B, point: *point, after: *after, failp: *failp,
			rng: rand.New(rand.NewSource(*seed + 99)), rbKeys: map[string]bool{}}
		m := txn.NewWith(cs, txn.Options{GroupCommit: *gc, Flushers: 2})
		cs.m = m
		ol, err := newOutcomeLog(*logPath)
		if err != nil {
			fatal("log: %v", err)
		}
		m.OnOutcome = func(id string, committed bool) { ol.outcome(id, committed) }
		m.Trace = func(_ string, p txn.Phase, _ time.Duration) {
			switch p {
			case txn.PhaseLockAcquire:
				cs.hit("lock:acquired")
			case txn.PhaseBeforeImage:
				cs.hit("read:done")
			}
		}
		if err := m.Start(ctx); err != nil {
			fatal("start: %v", err)
		}
		// The watchdog runs as in a deployment: an executor that stops with
		// its locks held (for example when recording ROLLING-BACK fails
		// twice) leaves its transaction to the watchdog.
		go (&txn.Watchdog{Manager: m, Timeout: 2 * time.Second, Poll: 500 * time.Millisecond}).Run(ctx)
		var wg sync.WaitGroup
		for c := 0; c < *clients; c++ {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(*seed*1000 + int64(c)))
				for i := 0; ; i++ {
					u := w.Next(rng, -1, 1)
					ops := make([]txn.Op, len(u.Refs))
					for j, r := range u.Refs {
						ops[j] = txn.Op{Ref: r}
					}
					id := fmt.Sprintf("c%d-%d", c, i)
					_ = m.Execute(ctx, txn.Txn{ID: id, Ops: ops, Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
						after, err := u.Compute(o)
						if err != nil {
							return after, err
						}
						after = withMarker(id, o, after)
						ol.intent(id, u.Refs, deltas(w.Numeric(), o, after))
						return after, nil
					}})
				}
			}(c)
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Minute):
		}
		fatal("crash point %s never reached %d times", *point, *after)

	case "recover":
		rep := report{Engine: *engine, Workload: *wl, Point: *point, After: *after, Seed: *seed}
		before, err := eng.St.ListMeta(ctx)
		if err != nil {
			fatal("list: %v", err)
		}
		rep.Incomplete = len(before)
		for _, mt := range before {
			rep.States = append(rep.States, string(mt.State))
		}
		m := txn.New(eng.St) // fresh process: empty lock map
		recOut := map[string]bool{}
		var recMu sync.Mutex // recovery reports outcomes from parallel workers
		m.OnOutcome = func(id string, committed bool) { recMu.Lock(); recOut[id] = committed; recMu.Unlock() }
		prepared := map[string]bool{}
		for _, mt := range before {
			// An ABORTED tombstone's transaction was reported aborted by
			// its executor; recovery only deletes the tombstone.
			if mt.State != store.StateAborted {
				prepared[mt.TxnID] = mt.State == store.StatePrepared
			}
		}
		t0 := time.Now()
		if err := m.Start(ctx); err != nil {
			rep.RecoverErr = err.Error()
		}
		rep.RecoverMs = float64(time.Since(t0).Microseconds()) / 1000
		snap, err := eng.Snapshot(ctx, refs)
		if err != nil {
			fatal("read: %v", err)
		}
		bad, detail := w.Check(snap, refs)
		rep.InvOK, rep.InvDetail = bad == 0, detail
		left, _ := eng.St.ListMeta(ctx)
		rep.MetaLeft = len(left)
		// Recovery must commit every PREPARED record and abort every
		// ROLLING-BACK record.
		prescribed := true
		for id, prep := range prepared {
			if c, ok := recOut[id]; !ok || c != prep {
				prescribed = false
			}
		}
		initial := map[string]store.Doc{}
		for i, r := range refs {
			initial[r.Key()] = docs[i]
		}
		rr := reconcile(*logPath, w.Numeric(), refs, initial, snap, recOut)
		rep.Acked, rep.AckedAborts, rep.RecCommits, rep.RecAborts = rr.acked, rr.ackedAborts, rr.recCommits, rr.recAborts
		rep.Unknown, rep.UnknownApplied, rep.ReconcileOK, rep.ReconcileMsg = rr.unknown, rr.unknownApplied, rr.ok && prescribed, rr.msg
		rep.MarkerPartial, rep.MarkerLostCommit, rep.MarkerAbortSeen = rr.markerPartial, rr.markerLostCommit, rr.markerAbortSeen
		if !prescribed {
			rep.ReconcileMsg = "recovery outcome differs from the record state; " + rep.ReconcileMsg
		}
		// Liveness: every document must be lockable and writable again.
		rep.LiveOK = true
		for i, r := range refs {
			lctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := m.Execute(lctx, txn.Txn{ID: fmt.Sprintf("live-%d", i), Ops: []txn.Op{{Ref: r}},
				Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) { return o, nil }})
			cancel()
			if err != nil {
				rep.LiveOK = false
				fmt.Fprintf(os.Stderr, "liveness %s: %v\n", r.Key(), err)
				break
			}
		}
		rep.OK = rep.RecoverErr == "" && rep.InvOK && rep.MetaLeft == 0 && rep.LiveOK && rep.ReconcileOK
		b, _ := json.Marshal(rep)
		fmt.Println(string(b))
	default:
		fatal("unknown phase %q", *phase)
	}
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "tmcrash: "+format+"\n", args...)
	os.Exit(1)
}
