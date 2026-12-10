package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bigbases/2pcdl/internal/benchfx"
	"github.com/bigbases/2pcdl/internal/workload"
	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

type remoteUnitReq struct {
	ID   string                   `json:"id"`
	Spec workload.ConsolidateSpec `json:"spec"`
}

type remoteUnitResp struct {
	Committed bool                          `json:"committed"`
	Aborted   bool                          `json:"aborted"`
	Error     string                        `json:"error,omitempty"`
	Deltas    map[string]map[string]float64 `json:"deltas,omitempty"`
}

type remoteReadReq struct {
	ID   string         `json:"id"`
	Refs []store.DocRef `json:"refs"`
}

type remoteReadResp struct {
	Snap  map[string]store.Doc `json:"snap,omitempty"`
	Error string               `json:"error,omitempty"`
}

type remoteFinishResp struct {
	Part           int                  `json:"part"`
	RecordsLeft    int                  `json:"records_left"`
	DrainMs        int64                `json:"drain_ms"`
	EngineRequests int64                `json:"engine_requests"`
	GCRequests     int64                `json:"gc_requests"`
	GCWaves        int64                `json:"gc_waves"`
	WdCancelled    int64                `json:"wd_cancelled"`
	WdTakenOver    int64                `json:"wd_taken_over"`
	DeleteRetries  int64                `json:"delete_retries"`
	PhaseSumMs     map[string]float64   `json:"phase_sum_ms,omitempty"`
	PhaseCount     int64                `json:"phase_count,omitempty"`
	LockMaxMs      float64              `json:"lock_max_ms,omitempty"`
	Snap           map[string]store.Doc `json:"snap"`
	Error          string               `json:"error,omitempty"`
}

// newPartitionManagerHandler constructs the HTTP handler of one partition
// manager process (used by -serve on dedicated Manager hosts and by unit tests).
func newPartitionManagerHandler(ctx context.Context, st store.Store, snapshotFn func(context.Context, []store.DocRef) (map[string]store.Doc, error),
	w workload.Workload, myRefs []store.DocRef, part, parts int,
	useGC bool, flushers, maxBatch, shards, recWorkers int,
	wdTimeout, wdPoll, abortedTTL, compactPoll time.Duration) (http.Handler, func(), error) {

	m := txn.NewWith(st, txn.Options{
		LockShards:      shards,
		GroupCommit:     useGC,
		Flushers:        flushers,
		MaxBatchOps:     maxBatch,
		Owns:            func(r store.DocRef) bool { return w.Partition(r, parts) == part },
		RecoveryWorkers: recWorkers,
	})
	outcomes := sync.Map{} // txnID -> bool
	m.OnOutcome = func(id string, ok bool) {
		outcomes.Store(id, ok)
	}
	var trMu sync.Mutex
	inFlightPh := map[string]map[txn.Phase]time.Duration{}
	phaseSumMs := map[string]float64{}
	var phaseCount int64
	var lockMaxMs float64
	m.Trace = func(id string, p txn.Phase, d time.Duration) {
		trMu.Lock()
		ph := inFlightPh[id]
		if ph == nil {
			ph = map[txn.Phase]time.Duration{}
			inFlightPh[id] = ph
		}
		ph[p] += d
		trMu.Unlock()
	}
	if err := m.Start(ctx); err != nil {
		return nil, nil, err
	}
	wd := &txn.Watchdog{Manager: m, Timeout: wdTimeout, Poll: wdPoll, AbortedTTL: abortedTTL, CompactEvery: compactPoll}
	wdCtx, wdCancel := context.WithCancel(ctx)
	var wdWG sync.WaitGroup
	wdWG.Add(1)
	go func() {
		defer wdWG.Done()
		wd.Run(wdCtx)
	}()
	stopFn := func() {
		wdCancel()
		wdWG.Wait()
	}

	var statMu sync.Mutex
	reqStart := httpRequests.Load()
	r0, w0 := m.BatchStats()
	numeric := w.Numeric()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write([]byte("ok"))
	})
	mux.HandleFunc("/reset_stats", func(rw http.ResponseWriter, _ *http.Request) {
		statMu.Lock()
		reqStart = httpRequests.Load()
		r0, w0 = m.BatchStats()
		statMu.Unlock()
		trMu.Lock()
		inFlightPh = map[string]map[txn.Phase]time.Duration{}
		phaseSumMs = map[string]float64{}
		phaseCount = 0
		lockMaxMs = 0
		trMu.Unlock()
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/unit", func(rw http.ResponseWriter, r *http.Request) {
		var req remoteUnitReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		ops := make([]txn.Op, len(req.Spec.Refs))
		for i, ref := range req.Spec.Refs {
			ops[i] = txn.Op{Ref: ref}
		}
		var deltaMap map[string]map[string]float64
		err := m.Execute(r.Context(), txn.Txn{
			ID:  req.ID,
			Ops: ops,
			Compute: func(before map[string]store.Doc) (map[string]store.Doc, error) {
				after := workload.ApplyConsolidate(before, req.Spec)
				dm := make(map[string]map[string]float64, len(after))
				for k, a := range after {
					fm := map[string]float64{}
					for _, f := range numeric {
						if d := num(a, f) - num(before[k], f); d != 0 {
							fm[f] = d
						}
					}
					if len(fm) > 0 {
						dm[k] = fm
					}
				}
				deltaMap = dm
				return after, nil
			},
		})
		var resp remoteUnitResp
		if v, ok := outcomes.LoadAndDelete(req.ID); ok {
			if v.(bool) {
				resp.Committed = true
				resp.Deltas = deltaMap
			} else {
				resp.Aborted = true
			}
		} else if err == nil {
			resp.Committed = true
			resp.Deltas = deltaMap
		} else {
			resp.Aborted = true
		}
		if err != nil {
			resp.Error = err.Error()
		}
		trMu.Lock()
		if ph := inFlightPh[req.ID]; ph != nil {
			delete(inFlightPh, req.ID)
			if resp.Committed {
				phaseCount++
				for _, p := range txn.Phases {
					ms := float64(ph[p].Microseconds()) / 1000.0
					phaseSumMs[string(p)] += ms
				}
				if lw := float64(ph[txn.PhaseLockAcquire].Microseconds()) / 1000.0; lw > lockMaxMs {
					lockMaxMs = lw
				}
			}
		}
		trMu.Unlock()
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(resp)
	})
	mux.HandleFunc("/read", func(rw http.ResponseWriter, r *http.Request) {
		var req remoteReadReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		rctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		snap, err := m.Read(rctx, req.ID, req.Refs)
		cancel()
		var resp remoteReadResp
		if err != nil {
			resp.Error = err.Error()
		} else {
			resp.Snap = snap
		}
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(resp)
	})
	mux.HandleFunc("/finish", func(rw http.ResponseWriter, r *http.Request) {
		statMu.Lock()
		reqEnd := httpRequests.Load()
		r1, w1 := m.BatchStats()
		engReqs := reqEnd - reqStart
		gcReqs := r1 - r0
		gcWaves := w1 - w0
		statMu.Unlock()

		drainStart := time.Now()
		left := 0
		deadline := time.Now().Add(3 * wdTimeout)
		for {
			recs, err := st.ListMeta(r.Context())
			if err == nil {
				left = 0
				for _, rec := range recs {
					if rec.State != store.StateAborted {
						left++
					}
				}
				if left == 0 || time.Now().After(deadline) {
					break
				}
			}
			time.Sleep(200 * time.Millisecond)
		}
		drainMs := time.Since(drainStart).Milliseconds()
		snap, err := snapshotFn(r.Context(), myRefs)
		var resp remoteFinishResp
		resp.Part = part
		resp.RecordsLeft = left
		resp.DrainMs = drainMs
		resp.EngineRequests = engReqs
		resp.GCRequests = gcReqs
		resp.GCWaves = gcWaves
		resp.WdCancelled = wd.Cancelled.Load()
		resp.WdTakenOver = wd.TakenOver.Load()
		resp.DeleteRetries = m.DeleteRetries.Load()
		trMu.Lock()
		if phaseCount > 0 {
			cp := make(map[string]float64, len(phaseSumMs))
			for k, v := range phaseSumMs {
				cp[k] = v
			}
			resp.PhaseSumMs = cp
			resp.PhaseCount = phaseCount
			resp.LockMaxMs = lockMaxMs
		}
		trMu.Unlock()
		if err != nil {
			resp.Error = err.Error()
		} else {
			resp.Snap = snap
		}
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(resp)
	})
	return mux, stopFn, nil
}

func servePartitionManager(ctx context.Context, addr string, st store.Store, eng *benchfx.Engine,
	w workload.Workload, myRefs []store.DocRef, part, parts int,
	useGC bool, flushers, maxBatch, shards, recWorkers int,
	wdTimeout, wdPoll, abortedTTL, compactPoll time.Duration) {

	h, stopFn, err := newPartitionManagerHandler(ctx, st, eng.Snapshot, w, myRefs, part, parts,
		useGC, flushers, maxBatch, shards, recWorkers, wdTimeout, wdPoll, abortedTTL, compactPoll)
	if err != nil {
		fatal("serve start: %v", err)
	}
	defer stopFn()
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
	}
	fmt.Fprintf(os.Stderr, "partition manager p=%d/%d listening on %s (%d docs)\n", part, parts, addr, len(myRefs))
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fatal("listen: %v", err)
	}
}

func runRemoteManagersClient(ctx context.Context, urls []string, w workload.Workload,
	refs []store.DocRef, docs []store.Doc, res result,
	total, warmup int, duration, warmupDur time.Duration, auditMs int) {

	parts := len(urls)
	hc := &http.Client{
		Transport: &http.Transport{
			Proxy:               http.ProxyFromEnvironment,
			DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        2048,
			MaxIdleConnsPerHost: 512,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	postJSON := func(reqCtx context.Context, u string, in, out any) error {
		var body bytes.Buffer
		if in != nil {
			if err := json.NewEncoder(&body).Encode(in); err != nil {
				return err
			}
		}
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u, &body)
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := hc.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("POST %s: status %d", u, resp.StatusCode)
		}
		if out != nil {
			return json.NewDecoder(resp.Body).Decode(out)
		}
		return nil
	}

	initial := make(map[string]store.Doc, len(refs))
	for i, r := range refs {
		initial[r.Key()] = docs[i]
	}

	var appliedMu sync.Mutex
	applied := map[string]map[string]float64{}
	var measuring atomic.Bool
	var committed, aborted, errCount atomic.Int64
	var allLats []time.Duration

	runPhase := func(n int, dur time.Duration, measure bool, lats *[]time.Duration, latMu *sync.Mutex, salt int64) time.Duration {
		var next atomic.Int64
		var wg sync.WaitGroup
		start := time.Now()
		deadline := start.Add(dur)
		for c := 0; c < res.Clients; c++ {
			p := c % parts
			wg.Add(1)
			go func(c, p int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(res.Seed*1000003 + int64(p)*7919 + int64(c)*104729 + salt))
				for {
					i := next.Add(1)
					if dur > 0 {
						if time.Now().After(deadline) {
							return
						}
					} else if i > int64(n) {
						return
					}
					spec, ok := workload.DrawConsolidate(w, rng, p, parts)
					if !ok {
						fatal("-mgrs supports memory workload only")
					}
					id := fmt.Sprintf("s%d-p%d-c%d-%d-%d", res.Seed, p, c, salt, i)
					t0 := time.Now()
					var uresp remoteUnitResp
					err := postJSON(ctx, urls[p]+"/unit", remoteUnitReq{ID: id, Spec: spec}, &uresp)
					lat := time.Since(t0)
					if err != nil {
						errCount.Add(1)
					}
					if uresp.Committed {
						appliedMu.Lock()
						for k, fm := range uresp.Deltas {
							if applied[k] == nil {
								applied[k] = map[string]float64{}
							}
							for f, d := range fm {
								applied[k][f] += d
							}
						}
						appliedMu.Unlock()
					} else if measure && uresp.Aborted {
						aborted.Add(1)
					}
					if measure {
						latMu.Lock()
						allLats = append(allLats, lat)
						if uresp.Committed {
							*lats = append(*lats, lat)
						}
						latMu.Unlock()
						if uresp.Committed {
							committed.Add(1)
						}
					}
				}
			}(c, p)
		}
		wg.Wait()
		return time.Since(start)
	}

	var lats []time.Duration
	var latMu sync.Mutex
	runPhase(warmup, warmupDur, false, &lats, &latMu, 1)

	for p := 0; p < parts; p++ {
		if err := postJSON(ctx, urls[p]+"/reset_stats", nil, nil); err != nil {
			fatal("reset_stats p=%d: %v", p, err)
		}
	}

	var audits, auditViol, auditSkip atomic.Int64
	audCtx, audStop := context.WithCancel(ctx)
	var audWG sync.WaitGroup
	if res.Audit {
		for p := 0; p < parts; p++ {
			audWG.Add(1)
			go func(p int) {
				defer audWG.Done()
				rng := rand.New(rand.NewSource(res.Seed + 31337 + int64(p)*97))
				tick := time.NewTicker(time.Duration(auditMs) * time.Millisecond)
				defer tick.Stop()
				n := 0
				for {
					select {
					case <-audCtx.Done():
						return
					case <-tick.C:
					}
					n++
					set := w.AuditSet(rng, p, parts)
					var rresp remoteReadResp
					err := postJSON(audCtx, urls[p]+"/read", remoteReadReq{ID: fmt.Sprintf("audit-%d-%d", p, n), Refs: set}, &rresp)
					if err != nil || rresp.Error != "" {
						if audCtx.Err() == nil {
							auditSkip.Add(1)
						}
						continue
					}
					audits.Add(1)
					if bad, _ := w.Check(rresp.Snap, set); bad > 0 {
						auditViol.Add(1)
					}
				}
			}(p)
		}
	}

	measuring.Store(true)
	startNs := time.Now().UnixNano()
	elapsed := runPhase(total, duration, true, &lats, &latMu, 2)
	endNs := time.Now().UnixNano()
	measuring.Store(false)
	audStop()
	audWG.Wait()

	// Finish and collect partition snapshots in parallel.
	finishes := make([]remoteFinishResp, parts)
	var fwg sync.WaitGroup
	var ferrMu sync.Mutex
	var firstErr error
	for p := 0; p < parts; p++ {
		fwg.Add(1)
		go func(p int) {
			defer fwg.Done()
			var fr remoteFinishResp
			if err := postJSON(ctx, urls[p]+"/finish", nil, &fr); err != nil {
				ferrMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("finish p=%d: %w", p, err)
				}
				ferrMu.Unlock()
				return
			}
			if fr.Error != "" {
				ferrMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("finish p=%d snapshot: %s", p, fr.Error)
				}
				ferrMu.Unlock()
				return
			}
			finishes[p] = fr
		}(p)
	}
	fwg.Wait()
	if firstErr != nil {
		fatal("%v", firstErr)
	}

	allSnap := make(map[string]store.Doc, len(refs))
	totPhaseSum := map[string]float64{}
	var totPhaseCnt int64
	for p := 0; p < parts; p++ {
		fr := finishes[p]
		res.RecordsLeft += fr.RecordsLeft
		if fr.DrainMs > res.DrainMs {
			res.DrainMs = fr.DrainMs
		}
		res.EngineRequests += fr.EngineRequests
		res.Requests += fr.GCRequests
		res.Waves += fr.GCWaves
		res.WdCancelled += fr.WdCancelled
		res.WdTakenOver += fr.WdTakenOver
		res.DeleteRetries += fr.DeleteRetries
		if fr.LockMaxMs > res.LockMaxMs {
			res.LockMaxMs = fr.LockMaxMs
		}
		totPhaseCnt += fr.PhaseCount
		for k, v := range fr.PhaseSumMs {
			totPhaseSum[k] += v
		}
		for k, d := range fr.Snap {
			allSnap[k] = d
		}
	}
	if totPhaseCnt > 0 {
		res.PhaseMs = map[string]float64{}
		for _, ph := range txn.Phases {
			res.PhaseMs[string(ph)] = totPhaseSum[string(ph)] / float64(totPhaseCnt)
		}
	}

	res.FinalViol, res.FinalDetail = w.Check(allSnap, refs)
	mism, detail := 0, ""
	for _, r := range refs {
		key := r.Key()
		for _, f := range w.Numeric() {
			want := num(initial[key], f) + applied[key][f]
			if got := num(allSnap[key], f); math.Abs(got-want) > 1e-6 {
				mism++
				if detail == "" {
					detail = fmt.Sprintf("%s.%s = %v, want %v", key, f, got, want)
				}
				break
			}
		}
	}
	res.DocMismatch, res.DocDetail = mism, detail
	res.Committed = committed.Load()
	res.Aborted = aborted.Load()
	res.Errors = errCount.Load()
	res.StartNs, res.EndNs = startNs, endNs
	res.DurationS = elapsed.Seconds()
	res.TPS = float64(res.Committed) / elapsed.Seconds()
	res.ByKind = map[string]int64{"consolidate": res.Committed}
	res.Audits, res.AuditViol, res.AuditSkip = audits.Load(), auditViol.Load(), auditSkip.Load()

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pct := func(p float64) float64 {
		if len(lats) == 0 {
			return 0
		}
		return float64(lats[int(p*float64(len(lats)-1))].Microseconds()) / 1000
	}
	res.P50ms, res.P95ms, res.P99ms, res.MaxMs = pct(0.50), pct(0.95), pct(0.99), pct(1.0)
	sort.Slice(allLats, func(i, j int) bool { return allLats[i] < allLats[j] })
	if len(allLats) > 0 {
		at := func(p float64) float64 { return float64(allLats[int(p*float64(len(allLats)-1))].Microseconds()) / 1000 }
		res.Measured, res.P95AllMs, res.P99AllMs = int64(len(allLats)), at(0.95), at(0.99)
	}

	outMap := map[string]any{}
	rawJSON, _ := json.Marshal(res)
	_ = json.Unmarshal(rawJSON, &outMap)
	outMap["aggregate"] = true
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(outMap); err != nil {
		fatal("encode: %v", err)
	}
}
