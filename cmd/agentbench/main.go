// Command agentbench is the measurement harness of the evaluation. One
// invocation runs one configuration of one partition and prints one JSON
// line; sweeps, repetitions, and multi-partition runs are driven by
// scripts.
//
// Workloads (-workload): memory (agents consolidating k memory documents,
// facts conserved per agent), tpcc (TPC-C-derived Payment and New-Order on
// the home warehouse), transfer (two documents, total conserved).
//
// Systems (-mode):
//
//	pcdl    2PCDL.
//	serial  2PCDL's records and recovery, but one transaction at a time
//	        (a global mutex in front of the manager): a serialized
//	        coordinator with the same guarantee.
//	occ     CW-retry: read, then write each document conditionally on the
//	        version read, one after another; on a conflict retry the whole
//	        unit from fresh reads, at most -maxretry times (Elasticsearch).
//	raw     Unprotected: read, then write every document unconditionally in
//	        one batched request.
//	rawgc   Unprotected with the same group commit as 2PCDL: the writes of
//	        concurrent units share engine requests.
//	rawdirect, rawdirectgc (ClickHouse)  Unprotected that inserts rows
//	        directly, without the adapter's version read and key mutexes,
//	        per unit or with group commit.
//	cg      (Elasticsearch) a client-coordinated protocol in the style of
//	        Cherry Garcia: pending writes in the documents and a status
//	        document per transaction (cg.go).
//	chtxn   ClickHouse's experimental transactions on non-replicated tables:
//	        BEGIN, read, insert, COMMIT in one HTTP session.
//
// Checks: a final invariant check of every document of the partition, a
// per-document reconciliation (final value = initial value + the changes
// of every committed unit), and an optional auditor that checks the
// invariant of one agent or warehouse at a time while the run goes on.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bigbases/2pcdl/internal/benchfx"
	"github.com/bigbases/2pcdl/internal/workload"
	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

type result struct {
	Engine    string  `json:"engine"`
	Workload  string  `json:"workload"`
	Mode      string  `json:"mode"`
	GC        bool    `json:"group_commit"`
	Flushers  int     `json:"flushers"`
	Parts     int     `json:"parts"`
	Part      int     `json:"part"`
	Clients   int     `json:"clients"`
	K         int     `json:"k"`
	Zipf      float64 `json:"zipf"`
	Agents    int     `json:"agents"`
	DocsPer   int     `json:"docs_per_agent"`
	Wh        int     `json:"warehouses"`
	Keys      int     `json:"keys"`
	Seed      int64   `json:"seed"`
	CrashP    float64 `json:"crash_p"`
	HangP     float64 `json:"hang_p"`
	HangMs    int     `json:"hang_ms"`
	TimeoutMs int     `json:"timeout_ms"`
	Audit     bool    `json:"audit"`
	Units     int     `json:"units"`
	MeasureS  float64 `json:"measure_s"`

	Committed int64            `json:"committed"`
	Aborted   int64            `json:"aborted"`
	Abandoned int64            `json:"abandoned"`
	Crashed   int64            `json:"crashed"`
	Errors    int64            `json:"errors"`
	Retries   int64            `json:"retries"`
	StartNs   int64            `json:"start_ns"`
	EndNs     int64            `json:"end_ns"`
	DurationS float64          `json:"duration_s"`
	TPS       float64          `json:"tps"`
	P50ms     float64          `json:"p50_ms"`
	P95ms     float64          `json:"p95_ms"`
	P99ms     float64          `json:"p99_ms"`
	ByKind    map[string]int64 `json:"committed_by_kind"`

	Audits    int64 `json:"audits"`
	AuditViol int64 `json:"audit_violations"`
	AuditSkip int64 `json:"audit_skipped"`

	FinalViol   int    `json:"final_violations"`
	FinalDetail string `json:"final_detail,omitempty"`
	DocMismatch int    `json:"doc_mismatches"`
	DocDetail   string `json:"doc_detail,omitempty"`
	RecordsLeft int    `json:"records_left"`
	DrainMs     int64  `json:"drain_ms"`
	Requests    int64  `json:"gc_requests"`
	Waves       int64  `json:"gc_waves"`
	WdCancelled int64  `json:"wd_cancelled"`
	WdTakenOver int64  `json:"wd_taken_over"`
	Hangs       int64  `json:"hangs"`
	FencedLate  int64  `json:"fenced_late_writes"`
	LateApplied int64  `json:"late_writes_applied"`

	HangCreate        float64 `json:"hang_create_p"`
	CreateErrs        int64   `json:"create_errors_injected"`
	LateCreateFenced  int64   `json:"late_creates_fenced"`
	LateCreateApplied int64   `json:"late_creates_applied"`
	CgTimeoutMs       int     `json:"cg_timeout_ms,omitempty"`
	// HTTP requests to the engine during the measured window, of every
	// kind (reads, writes, version reads, status lookups, auditor).
	EngineRequests int64 `json:"engine_requests"`
	PGRequests     int64 `json:"pg_requests,omitempty"`
	Failovers      int64 `json:"failovers,omitempty"`
	CompactedRows  int64 `json:"compacted_rows,omitempty"`

	// Every measured unit, committed or not, from submission to terminal
	// return.
	Measured int64   `json:"measured_units"`
	P95AllMs float64 `json:"p95_all_ms"`
	P99AllMs float64 `json:"p99_all_ms"`

	// Samples taken every -samplems during the measured window.
	Samples []sample `json:"samples,omitempty"`

	MaxMs         float64 `json:"max_ms"`
	LockMaxMs     float64 `json:"lock_max_ms"`
	Rejected429   int64   `json:"es_rejected_items"`
	DeleteRetries int64   `json:"delete_retries"`

	PhaseMs   map[string]float64 `json:"phase_ms,omitempty"`
	E2EMeanMs float64            `json:"e2e_mean_ms,omitempty"`
	ResidMs   float64            `json:"residual_ms,omitempty"`
}

type sample struct {
	T         float64 `json:"t_s"`
	Committed int64   `json:"committed"`
	Records   int     `json:"records"`
	benchfx.Storage
}

// httpRequests counts the HTTP requests sent to the engines.
var httpRequests atomic.Int64

type countingRT struct{ base http.RoundTripper }

func (c countingRT) RoundTrip(r *http.Request) (*http.Response, error) {
	httpRequests.Add(1)
	return c.base.RoundTrip(r)
}

func fatal(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "agentbench: "+format+"\n", a...)
	os.Exit(1)
}

// hangStore delays, with probability p, every engine request that carries
// document writes by d: the request is held back and then sent with a
// context of its own, so it reaches the engine even if the caller has given
// up on it. This models an engine request stuck in the network.
//
// With probability ce, a request that carries a record create fails at
// once with a transport error and is sent to the engine d later: the
// caller sees an unknown outcome and the request still lands. This is the
// schedule of a delayed record create.
type hangStore struct {
	store.Store
	b       store.Batcher
	p       float64
	ce      float64
	d       time.Duration
	mu      sync.Mutex
	rng     *rand.Rand
	hangs   atomic.Int64
	fenced  atomic.Int64
	applied atomic.Int64
	// Delayed record creates: injected errors, and late creates that the
	// engine rejected or applied.
	createErrs, lateCreateFenced, lateCreateApplied atomic.Int64
	wg                                              sync.WaitGroup
}

var errInjected = errors.New("injected transport error")

func (h *hangStore) GetDocs(ctx context.Context, refs []store.DocRef) ([]store.Doc, []store.Version, error) {
	return h.b.GetDocs(ctx, refs)
}

func (h *hangStore) CompactMeta(ctx context.Context, olderThan time.Duration, syncMode int) (int64, error) {
	if mc, ok := h.Store.(store.MetaCompactor); ok {
		return mc.CompactMeta(ctx, olderThan, syncMode)
	}
	return 0, nil
}

func (h *hangStore) Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error) {
	docs, creates := false, false
	for _, op := range ops {
		if op.Kind == store.OpPutDocIf || op.Kind == store.OpDeleteDocIf {
			docs = true
		}
		if op.Kind == store.OpCreateMeta {
			creates = true
		}
	}
	h.mu.Lock()
	hang := docs && h.rng.Float64() < h.p
	fail := !hang && creates && h.rng.Float64() < h.ce
	h.mu.Unlock()
	if fail {
		h.createErrs.Add(1)
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			time.Sleep(h.d)
			res, err := h.b.Apply(context.Background(), ops)
			if err != nil {
				return
			}
			for i, r := range res {
				fenced := errors.Is(r.Err, store.ErrVersionConflict)
				switch {
				case ops[i].Kind == store.OpCreateMeta && fenced:
					h.lateCreateFenced.Add(1)
				case ops[i].Kind == store.OpCreateMeta && r.Err == nil:
					h.lateCreateApplied.Add(1)
				case fenced:
					h.fenced.Add(1)
				case r.Err == nil:
					h.applied.Add(1)
				}
			}
		}()
		return nil, errInjected
	}
	if !hang {
		return h.b.Apply(ctx, ops)
	}
	h.hangs.Add(1)
	type out struct {
		res []store.WriteResult
		err error
	}
	done := make(chan out, 1)
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		time.Sleep(h.d)
		res, err := h.b.Apply(context.Background(), ops)
		if err == nil {
			// The request reached the engine late: count its writes that
			// the fence rejected and those that took effect. Under group
			// commit the request carries other transactions' writes too.
			for _, r := range res {
				if errors.Is(r.Err, store.ErrVersionConflict) {
					h.fenced.Add(1)
				} else if r.Err == nil {
					h.applied.Add(1)
				}
			}
		}
		done <- out{res, err}
	}()
	select {
	case o := <-done:
		return o.res, o.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// deltaLog accumulates the numeric changes of units per document.
type deltaLog struct {
	mu      sync.Mutex
	fields  []string
	pending map[string]map[string]map[string]float64 // txn -> doc -> field -> delta
	applied map[string]map[string]float64            // doc -> field -> delta
	kinds   map[string]string
	byKind  map[string]int64
}

func newDeltaLog(fields []string) *deltaLog {
	return &deltaLog{fields: fields, pending: map[string]map[string]map[string]float64{},
		applied: map[string]map[string]float64{}, kinds: map[string]string{}, byKind: map[string]int64{}}
}

func num(d store.Doc, f string) float64 {
	if d == nil {
		return 0
	}
	if v, ok := d[f].(float64); ok {
		return v
	}
	return 0
}

// note records the change a unit would make (before its outcome is known).
func (l *deltaLog) note(id, kind string, before, after map[string]store.Doc) {
	ch := map[string]map[string]float64{}
	for k, a := range after {
		m := map[string]float64{}
		for _, f := range l.fields {
			if d := num(a, f) - num(before[k], f); d != 0 {
				m[f] = d
			}
		}
		ch[k] = m
	}
	l.mu.Lock()
	l.pending[id] = ch
	l.kinds[id] = kind
	l.mu.Unlock()
}

// outcome applies (commit) or discards (abort) a noted change.
func (l *deltaLog) outcome(id string, committed bool, measured bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ch := l.pending[id]
	kind := l.kinds[id]
	delete(l.pending, id)
	delete(l.kinds, id)
	if !committed || ch == nil {
		return
	}
	if measured {
		l.byKind[kind]++
	}
	for k, m := range ch {
		if l.applied[k] == nil {
			l.applied[k] = map[string]float64{}
		}
		for f, d := range m {
			l.applied[k][f] += d
		}
	}
}

func (l *deltaLog) count(kind string) {
	l.mu.Lock()
	l.byKind[kind]++
	l.mu.Unlock()
}

func main() {
	engine := flag.String("engine", "es", "es | ch")
	esURL := flag.String("es", "http://localhost:19401", "Elasticsearch URL")
	esURLs := flag.String("esurls", "", "comma-separated Elasticsearch URLs for endpoint failover")
	esRR := flag.Bool("esrr", false, "round-robin Elasticsearch requests across -esurls")
	chURL := flag.String("ch", "http://localhost:18123", "ClickHouse HTTP URL (the replica the manager uses)")
	chURLs := flag.String("churls", "", "comma-separated ClickHouse URLs for replica failover")
	chURL2 := flag.String("ch2", "", "optional second ClickHouse shard HTTP URL (2-shard x 3-replica shared cluster)")
	chURLs2 := flag.String("churls2", "", "optional second ClickHouse shard failover URLs")
	chCluster := flag.String("chcluster", "", "ClickHouse cluster name (replicated tables)")
	chQuorum := flag.Int("chquorum", 0, "ClickHouse insert_quorum (0: off)")
	pgDSN := flag.String("pg", "", "PostgreSQL DSN for -mode extpg / extpgnogc")
	wl := flag.String("workload", "memory", "memory | tpcc | transfer")
	mode := flag.String("mode", "pcdl", "pcdl | extpg | extpgnogc | serial | occ | raw | rawgc | rawdirect | rawdirectgc | chtxn | cg | cggc")
	clients := flag.Int("clients", 8, "concurrent clients (closed loop)")
	total := flag.Int("txns", 2000, "measured units (when -duration is 0)")
	warmup := flag.Int("warmup", 200, "warm-up units (when -warmupdur is 0)")
	duration := flag.Duration("duration", 0, "measure for this long instead of -txns units")
	warmupDur := flag.Duration("warmupdur", 0, "warm up for this long instead of -warmup units")
	seed := flag.Int64("seed", 1, "PRNG seed")
	keys := flag.Int("keys", 1000, "transfer: keyspace size")
	agents := flag.Int("agents", 100, "memory: agents")
	docsPer := flag.Int("docs", 100, "memory: documents per agent")
	k := flag.Int("k", 4, "memory: documents per consolidation")
	zipfS := flag.Float64("zipf", 0, "memory: Zipf skew over agents and documents (0: uniform)")
	textB := flag.Int("text", 512, "memory: summary text bytes")
	wh := flag.Int("wh", 8, "tpcc: warehouses")
	gc := flag.Bool("gc", true, "pcdl: group commit")
	flushers := flag.Int("flushers", 1, "pcdl: group-commit requests in flight")
	maxBatch := flag.Int("maxbatch", 512, "pcdl: writes per group-commit request")
	shards := flag.Int("shards", 16, "lock map shards")
	parts := flag.Int("parts", 1, "number of partitions (one manager process each)")
	part := flag.Int("part", 0, "this process's partition")
	crashP := flag.Float64("crash", 0, "probability that a client disconnects mid-unit")
	hangP := flag.Float64("hang", 0, "probability that an engine request with document writes hangs")
	hangMs := flag.Int("hangms", 0, "hang duration in ms")
	hangCreate := flag.Float64("hangcreate", 0, "probability that a request with a record create fails at once and lands -hangms later")
	cgTimeout := flag.Duration("cgtimeout", 2*time.Second, "cg: age after which a pending write of a transaction with no status may be aborted")
	wdTimeout := flag.Duration("timeout", 20*time.Second, "watchdog timeout")
	wdPoll := flag.Duration("poll", 5*time.Second, "watchdog scan interval")
	abortedTTL := flag.Duration("abortedttl", 0, "watchdog ABORTED/deletion-row TTL (0: 10 x timeout)")
	compactPoll := flag.Duration("compactpoll", 0, "watchdog ClickHouse deletion-row compaction interval (0: off)")
	audit := flag.Bool("audit", true, "run the auditor")
	auditMs := flag.Int("auditms", 1000, "auditor period in ms")
	maxRetry := flag.Int("maxretry", 10, "occ: retry cap per unit")
	load := flag.Bool("load", false, "reset the engine, load the workload, and exit")
	verbose := flag.Bool("v", false, "log the first unit errors to stderr")
	esDiag := flag.Bool("esdiag", false, "Elasticsearch: samples also read merge, indexing, refresh, and node CPU counters")
	sampleMs := flag.Int("samplems", 0, "sample throughput, records, and storage every this many ms (0: off)")
	recScan := flag.Int("recscan", -1, "recovery scan: create this many PREPARED records, time recovery, and exit")
	recWorkers := flag.Int("recworkers", 16, "records recovered at once")
	startAt := flag.Int64("startat", 0, "unix ms at which to start the warm-up (aligns partitions)")
	partIndex := flag.Bool("partindex", false, "memory: place each partition's documents in agent-mem-p<part>")
	esShards := flag.Int("esshards", 0, "Elasticsearch primary shards per workload index (0: 3)")
	esMetaShards := flag.Int("esmetashards", 0, "Elasticsearch primary shards per record index (0: 3)")
	esPinShards := flag.Bool("espinshards", false, "Elasticsearch: route *-p<p> indices to nodes es<3p+1..3p+3>")
	loadPart := flag.Int("loadpart", -1, "with -load: load only documents of this partition (-1: all)")
	serveAddr := flag.String("serve", "", "run a dedicated HTTP partition manager server on host:port for -part")
	mgrURLs := flag.String("mgrs", "", "comma-separated http://host:port URLs of remote partition managers (P = len)")
	flag.Parse()
	store.SharedClient.Transport = countingRT{store.SharedClient.Transport}

	splitCSV := func(s string) []string {
		if s == "" {
			return nil
		}
		var out []string
		for _, x := range strings.Split(s, ",") {
			if x = strings.TrimSpace(x); x != "" {
				out = append(out, x)
			}
		}
		return out
	}
	ctx := context.Background()
	w, err := workload.New(*wl, workload.Params{Keys: *keys, Agents: *agents, DocsPer: *docsPer, K: *k,
		Zipf: *zipfS, TextBytes: *textB, PartIndex: *partIndex, Parts: *parts, Warehouses: *wh})
	if err != nil {
		fatal("%v", err)
	}
	refs, docs := w.Docs()
	if *mgrURLs != "" {
		urls := splitCSV(*mgrURLs)
		if len(urls) != *parts {
			fatal("-mgrs count (%d) must equal -parts (%d)", len(urls), *parts)
		}
		res := result{MeasureS: duration.Seconds(), Engine: *engine, Workload: *wl, Mode: *mode, GC: *gc, Flushers: *flushers,
			Parts: *parts, Part: -1, Clients: *clients, K: *k, Zipf: *zipfS, Agents: *agents, DocsPer: *docsPer,
			Wh: *wh, Keys: *keys, Seed: *seed, TimeoutMs: int(wdTimeout.Milliseconds()), Audit: *audit, Units: *total}
		runRemoteManagersClient(ctx, urls, w, refs, docs, res, *total, *warmup, *duration, *warmupDur, *auditMs)
		return
	}
	cfg := benchfx.Config{Engine: *engine, ESURL: *esURL, ESURLs: splitCSV(*esURLs), ESRoundRobin: *esRR, ESShards: *esShards, ESMetaShards: *esMetaShards,
		ESPinPerPart: *esPinShards, CHURL: *chURL, CHURLs: splitCSV(*chURLs), CHURL2: *chURL2, CHURLs2: splitCSV(*chURLs2),
		CHCluster: *chCluster, ESDiag: *esDiag}
	if *chQuorum > 0 {
		cfg.CHSet = map[string]string{"insert_quorum": fmt.Sprint(*chQuorum), "insert_quorum_parallel": "1", "insert_deduplicate": "0"}
	} else if *chCluster != "" {
		cfg.CHSet = map[string]string{"insert_deduplicate": "0"}
	}
	eng, err := benchfx.New(cfg)
	if err != nil {
		fatal("%v", err)
	}
	if *load {
		lRefs, lDocs := refs, docs
		lParts := *parts
		if *loadPart >= 0 {
			lRefs, lDocs = nil, nil
			for i, r := range refs {
				if w.Partition(r, *parts) == *loadPart {
					lRefs = append(lRefs, r)
					lDocs = append(lDocs, docs[i])
				}
			}
		}
		if err := eng.Reset(ctx, benchfx.Indices(lRefs), lParts, lRefs, lDocs); err != nil {
			fatal("load: %v", err)
		}
		fmt.Fprintf(os.Stderr, "loaded %d documents\n", len(lRefs))
		return
	}
	if *recScan >= 0 {
		recoveryScan(ctx, eng, refs, *k, *recScan, *recWorkers, *gc)
		return
	}
	if *mode == "occ" && *engine != "es" {
		fatal("occ needs a native per-document compare-and-swap (Elasticsearch only)")
	}
	if *parts > 1 && *wl == "transfer" {
		fatal("the transfer workload has no partition key")
	}
	eng.UsePartition(*part)

	//Documents of this partition and their initial values.
	var myRefs []store.DocRef
	initial := map[string]store.Doc{}
	for i, r := range refs {
		if w.Partition(r, *parts) == *part {
			myRefs = append(myRefs, r)
			initial[r.Key()] = docs[i]
		}
	}
	if *serveAddr != "" {
		servePartitionManager(ctx, *serveAddr, eng.St, eng, w, myRefs, *part, *parts,
			*gc, *flushers, *maxBatch, *shards, *recWorkers, *wdTimeout, *wdPoll, *abortedTTL, *compactPoll)
		return
	}

	hs := &hangStore{Store: eng.St, b: eng.B, p: *hangP, ce: *hangCreate, d: time.Duration(*hangMs) * time.Millisecond,
		rng: rand.New(rand.NewSource(*seed + 7777))}
	var st store.Store = eng.St
	var bt store.Batcher = eng.B
	if *hangP > 0 || *hangCreate > 0 {
		st, bt = hs, hs
	}

	var pgSt *store.PGMetaStore
	if *mode == "extpg" || *mode == "extpgnogc" {
		if *pgDSN == "" {
			fatal("-pg DSN required for mode %s", *mode)
		}
		var err error
		pgSt, err = store.NewPGMetaStore(ctx, *pgDSN, fmt.Sprintf("pcdl_meta_p%d", *part), st, bt)
		if err != nil {
			fatal("pgmeta: %v", err)
		}
		defer pgSt.Close()
		if err := pgSt.ResetMeta(ctx); err != nil {
			fatal("pgmeta reset: %v", err)
		}
		st, bt = pgSt, pgSt
	}

	useGC := *gc && (*mode == "pcdl" || *mode == "extpg")
	res := result{MeasureS: duration.Seconds(), Engine: *engine, Workload: *wl, Mode: *mode, GC: useGC, Flushers: *flushers,
		Parts: *parts, Part: *part, Clients: *clients, K: *k, Zipf: *zipfS, Agents: *agents, DocsPer: *docsPer,
		Wh: *wh, Keys: *keys, Seed: *seed, CrashP: *crashP, HangP: *hangP, HangMs: *hangMs,
		TimeoutMs: int(wdTimeout.Milliseconds()), Audit: *audit, Units: *total}

	dl := newDeltaLog(w.Numeric())
	var measuring atomic.Bool
	var committed, aborted, abandoned, crashed, errCount, retries, errLogged atomic.Int64

	// Per-transaction phase traces (pcdl, extpg, and serial).
	type trace struct {
		ph  map[txn.Phase]time.Duration
		e2e time.Duration
	}
	var trMu sync.Mutex
	traces := map[string]*trace{}
	cancels := sync.Map{} // txnID -> context.CancelFunc, for client disconnects

	var m *txn.Manager
	var wd *txn.Watchdog
	var serialMu sync.Mutex
	if *mode == "pcdl" || *mode == "serial" || *mode == "extpg" || *mode == "extpgnogc" {
		m = txn.NewWith(st, txn.Options{LockShards: *shards, GroupCommit: useGC,
			Flushers: *flushers, MaxBatchOps: *maxBatch,
			Owns: func(r store.DocRef) bool { return w.Partition(r, *parts) == *part }, RecoveryWorkers: *recWorkers})
		m.OnOutcome = func(id string, ok bool) {
			dl.outcome(id, ok, measuring.Load())
			if measuring.Load() && !ok {
				aborted.Add(1)
			}
		}
		m.Trace = func(id string, p txn.Phase, d time.Duration) {
			trMu.Lock()
			t := traces[id]
			if t == nil {
				t = &trace{ph: map[txn.Phase]time.Duration{}}
				traces[id] = t
			}
			t.ph[p] += d
			trMu.Unlock()
			if p == txn.PhaseRecordCreate {
				if c, ok := cancels.LoadAndDelete(id); ok {
					c.(context.CancelFunc)() // the client disconnects now
				}
			}
		}
		if err := m.Start(ctx); err != nil {
			fatal("start: %v", err)
		}
		wd = &txn.Watchdog{Manager: m, Timeout: *wdTimeout, Poll: *wdPoll, AbortedTTL: *abortedTTL, CompactEvery: *compactPoll}
	}
	_ = bt
	var rawW interface {
		Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error)
	} = eng.B
	if *mode == "rawgc" {
		rawW = txn.NewGroupCommitter(eng.B, *flushers, *maxBatch)
		res.GC = true
	}
	if *mode == "rawdirect" || *mode == "rawdirectgc" {
		if eng.CH == nil {
			fatal("%s is for ClickHouse (Unprotected on Elasticsearch already writes directly)", *mode)
		}
		d := &chDirect{ch: eng.CH}
		rawW = d
		if *mode == "rawdirectgc" {
			rawW = txn.NewGroupCommitter(d, *flushers, *maxBatch)
			res.GC = true
		}
	}
	if *mode == "chtxn" && *engine != "ch" {
		fatal("chtxn needs ClickHouse")
	}
	var cgc *cgClient
	if *mode == "cg" || *mode == "cggc" {
		if eng.ES == nil {
			fatal("cg needs Elasticsearch")
		}
		if err := cgReset(eng.ES); err != nil {
			fatal("cg: %v", err)
		}
		cgc = &cgClient{es: eng.ES, timeout: *cgTimeout, w: eng.ES}
		if *mode == "cggc" {
			cgc.w = txn.NewGroupCommitter(eng.B, *flushers, *maxBatch)
			res.GC = true
		}
	}
	wdCtx, wdStop := context.WithCancel(ctx)
	if wd != nil {
		go wd.Run(wdCtx)
	}

	runUnit := func(rng *rand.Rand, id string, u workload.Unit) (ok bool, lat time.Duration) {
		crash := *crashP > 0 && rng.Float64() < *crashP
		t0 := time.Now()
		switch *mode {
		case "pcdl", "serial", "extpg", "extpgnogc":
			uctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if crash {
				cancels.Store(id, cancel)
			}
			ops := make([]txn.Op, len(u.Refs))
			for i, r := range u.Refs {
				ops[i] = txn.Op{Ref: r}
			}
			t := txn.Txn{ID: id, Ops: ops, Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
				after, err := u.Compute(o)
				if err == nil {
					dl.note(id, u.Kind, o, after)
				}
				return after, err
			}}
			var err error
			if *mode == "serial" {
				serialMu.Lock()
				err = m.Execute(uctx, t)
				serialMu.Unlock()
			} else {
				err = m.Execute(uctx, t)
			}
			cancels.Delete(id)
			if err != nil {
				if *verbose && errLogged.Add(1) <= 5 {
					fmt.Fprintf(os.Stderr, "unit %s: %v\n", id, err)
				}
				if crash {
					crashed.Add(1)
				} else {
					errCount.Add(1)
				}
				return false, 0
			}
			lat = time.Since(t0)
			trMu.Lock()
			if tr := traces[id]; tr != nil {
				tr.e2e = lat
			}
			trMu.Unlock()
			return true, lat
		case "occ":
			for attempt := 0; attempt <= *maxRetry; attempt++ {
				if attempt > 0 {
					retries.Add(1)
					time.Sleep(time.Duration(1+rng.Intn(4)) * time.Millisecond)
				}
				before, vers, err := eng.B.GetDocs(ctx, u.Refs)
				if err != nil {
					errCount.Add(1)
					return false, 0
				}
				in := map[string]store.Doc{}
				for i, r := range u.Refs {
					in[r.Key()] = before[i]
				}
				after, _ := u.Compute(in)
				conflict := false
				for i, r := range u.Refs {
					if _, err := eng.St.PutDocIf(ctx, r, after[r.Key()], vers[i]); err != nil {
						if errors.Is(err, store.ErrVersionConflict) {
							conflict = true
							break
						}
						errCount.Add(1)
						return false, 0
					}
					// The write of document i is in place.
					dl.note(id+fmt.Sprintf("#%d", i), u.Kind, map[string]store.Doc{r.Key(): in[r.Key()]},
						map[string]store.Doc{r.Key(): after[r.Key()]})
					dl.outcome(id+fmt.Sprintf("#%d", i), true, false)
					if crash && i == 0 {
						crashed.Add(1)
						return false, 0
					}
				}
				if !conflict {
					if measuring.Load() {
						dl.count(u.Kind)
					}
					return true, time.Since(t0)
				}
			}
			abandoned.Add(1)
			return false, 0
		case "cg", "cggc":
			var n int64
			ok, before, after, err := cgc.unit(ctx, rng, id, u, *maxRetry, crash, &n)
			retries.Add(n)
			if err != nil {
				if *verbose && errLogged.Add(1) <= 5 {
					fmt.Fprintf(os.Stderr, "unit %s: %v\n", id, err)
				}
				if crash {
					crashed.Add(1)
				} else {
					errCount.Add(1)
				}
				return false, 0
			}
			if !ok {
				abandoned.Add(1)
				return false, 0
			}
			dl.note(id, u.Kind, before, after)
			dl.outcome(id, true, measuring.Load())
			return true, time.Since(t0)
		case "chtxn":
			ok, err := chTxnUnit(ctx, eng.CH, u, id, dl, crash)
			if err != nil {
				if *verbose && errLogged.Add(1) <= 5 {
					fmt.Fprintf(os.Stderr, "unit %s: %v\n", id, err)
				}
				if crash {
					crashed.Add(1)
				} else {
					errCount.Add(1)
				}
				return false, 0
			}
			if ok && measuring.Load() {
				dl.count(u.Kind)
			}
			return ok, time.Since(t0)
		case "raw", "rawgc", "rawdirect", "rawdirectgc":
			before, _, err := eng.B.GetDocs(ctx, u.Refs)
			if err != nil {
				errCount.Add(1)
				return false, 0
			}
			in := map[string]store.Doc{}
			for i, r := range u.Refs {
				in[r.Key()] = before[i]
			}
			after, _ := u.Compute(in)
			n := len(u.Refs)
			if crash {
				n = 1
			}
			ops := make([]store.WriteOp, 0, n)
			for _, r := range u.Refs[:n] {
				ops = append(ops, store.WriteOp{Kind: store.OpPutDoc, Ref: r, Doc: after[r.Key()]})
			}
			wres, err := rawW.Apply(ctx, ops)
			if err != nil {
				errCount.Add(1)
				return false, 0
			}
			for i, r := range u.Refs[:n] {
				if wres[i].Err == nil {
					key := id + fmt.Sprintf("#%d", i)
					dl.note(key, u.Kind, map[string]store.Doc{r.Key(): in[r.Key()]}, map[string]store.Doc{r.Key(): after[r.Key()]})
					dl.outcome(key, true, false)
				}
			}
			if crash {
				crashed.Add(1)
				return false, 0
			}
			if measuring.Load() {
				dl.count(u.Kind)
			}
			return true, time.Since(t0)
		}
		fatal("unknown mode %q", *mode)
		return false, 0
	}

	var allLats []time.Duration
	run := func(n int, dur time.Duration, measure bool, lats *[]time.Duration, latMu *sync.Mutex, salt int64) time.Duration {
		var next atomic.Int64
		var wg sync.WaitGroup
		start := time.Now()
		deadline := start.Add(dur)
		for c := 0; c < *clients; c++ {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(*seed*1000003 + int64(*part)*7919 + int64(c)*104729 + salt))
				for {
					i := next.Add(1)
					if dur > 0 {
						if time.Now().After(deadline) {
							return
						}
					} else if i > int64(n) {
						return
					}
					u := w.Next(rng, *part, *parts)
					id := fmt.Sprintf("s%d-p%d-c%d-%d-%d", *seed, *part, c, salt, i)
					t0 := time.Now()
					ok, lat := runUnit(rng, id, u)
					if measure {
						// Every measured unit, from submission to its
						// terminal return: committed, aborted, abandoned,
						// or failed.
						term := time.Since(t0)
						latMu.Lock()
						allLats = append(allLats, term)
						latMu.Unlock()
					}
					if ok && measure {
						committed.Add(1)
						latMu.Lock()
						*lats = append(*lats, lat)
						latMu.Unlock()
					}
				}
			}(c)
		}
		wg.Wait()
		return time.Since(start)
	}

	if *startAt > 0 {
		if d := time.Until(time.UnixMilli(*startAt)); d > 0 {
			time.Sleep(d)
		}
	}
	var lats []time.Duration
	var latMu sync.Mutex
	allLats = nil
	run(*warmup, *warmupDur, false, &lats, &latMu, 1)
	trMu.Lock()
	traces = map[string]*trace{}
	trMu.Unlock()
	r0, w0 := int64(0), int64(0)
	if m != nil {
		r0, w0 = m.BatchStats()
	}

	// Auditor.
	var audits, auditViol, auditSkip atomic.Int64
	audCtx, audStop := context.WithCancel(ctx)
	var audWG sync.WaitGroup
	if *audit {
		audWG.Add(1)
		go func() {
			defer audWG.Done()
			rng := rand.New(rand.NewSource(*seed + 31337))
			tick := time.NewTicker(time.Duration(*auditMs) * time.Millisecond)
			defer tick.Stop()
			n := 0
			for {
				select {
				case <-audCtx.Done():
					return
				case <-tick.C:
				}
				set := w.AuditSet(rng, *part, *parts)
				var snap map[string]store.Doc
				switch *mode {
				case "pcdl", "serial", "extpg", "extpgnogc":
					n++
					actx, cancel := context.WithTimeout(audCtx, 5*time.Second)
					if *mode == "serial" {
						serialMu.Lock()
					}
					s, err := m.Read(actx, fmt.Sprintf("audit-%d-%d", *part, n), set)
					if *mode == "serial" {
						serialMu.Unlock()
					}
					cancel()
					if err != nil {
						if audCtx.Err() == nil {
							auditSkip.Add(1)
						}
						continue
					}
					snap = s
				case "cg", "cggc":
					ds, _, err := eng.B.GetDocs(audCtx, set)
					if err != nil {
						continue
					}
					if snap, err = cgc.resolveView(audCtx, set, ds); err != nil {
						continue
					}
				default:
					ds, _, err := eng.B.GetDocs(audCtx, set)
					if err != nil {
						continue
					}
					snap = map[string]store.Doc{}
					for i, r := range set {
						snap[r.Key()] = ds[i]
					}
				}
				audits.Add(1)
				if bad, _ := w.Check(snap, set); bad > 0 {
					auditViol.Add(1)
				}
			}
		}()
	}

	smpCtx, smpStop := context.WithCancel(ctx)
	var smpWG sync.WaitGroup
	if *sampleMs > 0 {
		smpWG.Add(1)
		go func() {
			defer smpWG.Done()
			t0 := time.Now()
			tick := time.NewTicker(time.Duration(*sampleMs) * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-smpCtx.Done():
					return
				case <-tick.C:
				}
				sm := sample{T: time.Since(t0).Seconds(), Committed: committed.Load()}
				if recs, err := st.ListMeta(smpCtx); err == nil {
					for _, r := range recs {
						if r.State != store.StateAborted {
							sm.Records++
						}
					}
				}
				if stg, err := eng.StorageStats(smpCtx); err == nil {
					sm.Storage = stg
				}
				res.Samples = append(res.Samples, sm)
			}
		}()
	}
	measuring.Store(true)
	reqStart := httpRequests.Load()
	pgStart := int64(0)
	if pgSt != nil {
		pgStart = pgSt.PGRequests.Load()
	}
	startNs := time.Now().UnixNano()
	elapsed := run(*total, *duration, true, &lats, &latMu, 2)
	endNs := time.Now().UnixNano()
	reqEnd := httpRequests.Load()
	pgEnd := int64(0)
	if pgSt != nil {
		pgEnd = pgSt.PGRequests.Load()
	}
	smpStop()
	smpWG.Wait()
	measuring.Store(false)
	audStop()
	audWG.Wait()

	// Drain: wait until no record of this partition is left, so that every
	// transaction has an outcome before the final read.
	drainStart := time.Now()
	left := 0
	if m != nil {
		deadline := time.Now().Add(3 * *wdTimeout)
		for {
			recs, err := st.ListMeta(ctx)
			if err == nil {
				left = 0
				for _, r := range recs {
					if r.State != store.StateAborted {
						left++
					}
				}
				if left == 0 || time.Now().After(deadline) {
					break
				}
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	if cgc != nil {
		// Resolve every pending write left (those of crashed clients
		// time out), so the final read sees plain documents.
		deadline := time.Now().Add(3**cgTimeout + 10*time.Second)
		for i := 0; i < len(myRefs); i += 100 {
			ch := myRefs[i:min(i+100, len(myRefs))]
			for {
				_, _, err := cgc.read(ctx, ch)
				if err == nil || time.Now().After(deadline) {
					if err != nil {
						left++
					}
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
		}
	}
	hs.wg.Wait() // late writes have landed (or been fenced)
	res.DrainMs = time.Since(drainStart).Milliseconds()
	wdStop()

	snap, err := eng.Snapshot(ctx, myRefs)
	if err != nil {
		fatal("final read: %v", err)
	}
	res.FinalViol, res.FinalDetail = w.Check(snap, myRefs)
	// Per-document reconciliation.
	mism, detail := 0, ""
	for _, r := range myRefs {
		key := r.Key()
		for _, f := range w.Numeric() {
			want := num(initial[key], f) + dl.applied[key][f]
			if got := num(snap[key], f); math.Abs(got-want) > 1e-6 {
				mism++
				if detail == "" {
					detail = fmt.Sprintf("%s.%s = %v, want %v", key, f, got, want)
				}
				break
			}
		}
	}
	res.DocMismatch, res.DocDetail = mism, detail
	res.RecordsLeft = left

	res.Committed = committed.Load()
	res.Aborted = aborted.Load()
	res.Abandoned = abandoned.Load()
	res.Crashed = crashed.Load()
	res.Errors = errCount.Load()
	res.Retries = retries.Load()
	res.StartNs, res.EndNs = startNs, endNs
	res.DurationS = elapsed.Seconds()
	res.TPS = float64(res.Committed) / elapsed.Seconds()
	res.ByKind = dl.byKind
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pct := func(p float64) float64 {
		if len(lats) == 0 {
			return 0
		}
		return float64(lats[int(p*float64(len(lats)-1))].Microseconds()) / 1000
	}
	res.P50ms, res.P95ms, res.P99ms = pct(0.50), pct(0.95), pct(0.99)
	res.MaxMs = pct(1)
	sort.Slice(allLats, func(i, j int) bool { return allLats[i] < allLats[j] })
	if len(allLats) > 0 {
		at := func(p float64) float64 { return float64(allLats[int(p*float64(len(allLats)-1))].Microseconds()) / 1000 }
		res.Measured, res.P95AllMs, res.P99AllMs = int64(len(allLats)), at(0.95), at(0.99)
	}
	if eng.ES != nil {
		res.Rejected429 = eng.ES.Rejected.Load()
		res.Failovers = eng.ES.Failovers.Load()
	}
	if eng.CH != nil {
		res.Failovers = eng.CH.Failovers.Load()
	}
	res.Audits, res.AuditViol, res.AuditSkip = audits.Load(), auditViol.Load(), auditSkip.Load()
	if m != nil {
		r1, w1 := m.BatchStats()
		res.Requests, res.Waves = r1-r0, w1-w0
		res.WdCancelled, res.WdTakenOver = wd.Cancelled.Load(), wd.TakenOver.Load()
		res.CompactedRows = wd.CompactedRows.Load()
		res.DeleteRetries = m.DeleteRetries.Load()
		// Phase breakdown over committed, measured transactions.
		sum := map[txn.Phase]float64{}
		var e2e float64
		n := 0
		trMu.Lock()
		for _, t := range traces {
			if t.e2e == 0 {
				continue
			}
			n++
			e2e += float64(t.e2e.Microseconds()) / 1000
			for p, d := range t.ph {
				sum[p] += float64(d.Microseconds()) / 1000
			}
			if lw := float64(t.ph[txn.PhaseLockAcquire].Microseconds()) / 1000; lw > res.LockMaxMs {
				res.LockMaxMs = lw
			}
		}
		trMu.Unlock()
		if n > 0 {
			res.PhaseMs = map[string]float64{}
			tot := 0.0
			for _, p := range txn.Phases {
				res.PhaseMs[string(p)] = sum[p] / float64(n)
				tot += sum[p] / float64(n)
			}
			res.E2EMeanMs = e2e / float64(n)
			res.ResidMs = res.E2EMeanMs - tot
		}
	}
	res.Hangs, res.FencedLate, res.LateApplied = hs.hangs.Load(), hs.fenced.Load(), hs.applied.Load()
	res.HangCreate, res.CreateErrs = *hangCreate, hs.createErrs.Load()
	res.LateCreateFenced, res.LateCreateApplied = hs.lateCreateFenced.Load(), hs.lateCreateApplied.Load()
	if cgc != nil {
		res.CgTimeoutMs = int(cgTimeout.Milliseconds())
	}
	res.EngineRequests = reqEnd - reqStart
	res.PGRequests = pgEnd - pgStart
	b, _ := json.Marshal(res)
	fmt.Println(string(b))
}
