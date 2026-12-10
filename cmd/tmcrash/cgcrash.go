package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
)

// CgPoints lists the 9 crash points of the client-coordinated (Cherry Garcia)
// protocol, mapped 1-to-1 to the protocol's state transitions:
//
//	read:done         documents read and encountered pending writes resolved
//	prepare:partial   first document prepared with cgpend, process killed mid-bulk
//	prepare:done      all documents prepared with cgpend, before COMMITTED status
//	status:committed  COMMITTED status created in cg-status, before roll-forward
//	rollfwd:partial   first document rolled forward, process killed mid-bulk
//	rollfwd:done      all documents rolled forward
//	abort:status      ABORTED status created after prepare conflict/failure
//	abort:partial     first pending write cleaned during abort, killed mid-bulk
//	abort:cleaned     all pending writes cleaned during abort
var CgPoints = []string{
	"read:done",
	"prepare:partial",
	"prepare:done",
	"status:committed",
	"rollfwd:partial",
	"rollfwd:done",
	"abort:status",
	"abort:partial",
	"abort:cleaned",
}

const (
	cgStatusIndex = "cg-status"
	cgField       = "cgpend"
	cgLease       = 2 * time.Second
)

type cgPending struct {
	Tx  string
	New store.Doc
	TS  float64
}

func cgSplit(d store.Doc) (store.Doc, *cgPending) {
	if d == nil {
		return nil, nil
	}
	app := store.Doc{}
	var p *cgPending
	for k, v := range d {
		if k != cgField {
			app[k] = v
			continue
		}
		m, ok := v.(map[string]any)
		if !ok {
			continue
		}
		p = &cgPending{}
		p.Tx, _ = m["tx"].(string)
		if nw, ok := m["new"].(map[string]any); ok {
			p.New = store.Doc(nw)
		}
		p.TS, _ = m["ts"].(float64)
	}
	return app, p
}

func cgWith(app store.Doc, tx string, nw store.Doc) store.Doc {
	d := store.Doc{}
	for k, v := range app {
		d[k] = v
	}
	d[cgField] = map[string]any{"tx": tx, "new": map[string]any(nw), "ts": float64(time.Now().UnixNano())}
	return d
}

var errCgBusy = errors.New("cg: document has a pending write of a running transaction")

type cgCrashHarness struct {
	es      *store.ESStore
	timeout time.Duration
	point   string
	after   int64
	hits    atomic.Int64
	failp   float64
	mu      sync.Mutex
	rng     *rand.Rand
	ol      *outcomeLog

	// Track outcomes resolved by readers during recovery.
	recMu  sync.Mutex
	recOut map[string]bool
}

func (c *cgCrashHarness) hit(p string) {
	if c.point != "" && p == c.point && c.hits.Add(1) == c.after {
		os.Exit(3) // abrupt: all in-flight client goroutines die with no cleanup
	}
}

func (c *cgCrashHarness) status(ctx context.Context, tx string) (string, error) {
	docs, _, err := c.es.GetDocs(ctx, []store.DocRef{{Index: cgStatusIndex, ID: tx}})
	if err != nil {
		return "", err
	}
	if docs[0] == nil {
		return "", nil
	}
	s, _ := docs[0]["state"].(string)
	return s, nil
}

func (c *cgCrashHarness) decide(ctx context.Context, tx, want string) (string, error) {
	res, err := c.es.Apply(ctx, []store.WriteOp{{
		Kind: store.OpPutDocIf,
		Ref:  store.DocRef{Index: cgStatusIndex, ID: tx},
		Doc:  store.Doc{"state": want},
	}})
	if err != nil {
		return "", err
	}
	if res[0].Err == nil {
		return want, nil
	}
	if errors.Is(res[0].Err, store.ErrVersionConflict) {
		return c.status(ctx, tx)
	}
	return "", res[0].Err
}

func (c *cgCrashHarness) read(ctx context.Context, refs []store.DocRef) (map[string]store.Doc, []store.Version, error) {
	for round := 0; round < 8; round++ {
		docs, vers, err := c.es.GetDocs(ctx, refs)
		if err != nil {
			return nil, nil, err
		}
		view := map[string]store.Doc{}
		var fix []store.WriteOp
		known := map[string]string{}
		for i, r := range refs {
			app, p := cgSplit(docs[i])
			view[r.Key()] = app
			if p == nil {
				continue
			}
			st, ok := known[p.Tx]
			if !ok {
				if st, err = c.status(ctx, p.Tx); err != nil {
					return nil, nil, err
				}
				if st == "" && time.Duration(float64(time.Now().UnixNano())-p.TS) > c.timeout {
					if st, err = c.decide(ctx, p.Tx, "ABORTED"); err != nil {
						return nil, nil, err
					}
				}
				known[p.Tx] = st
			}
			switch st {
			case "COMMITTED":
				if c.recOut != nil {
					c.recMu.Lock()
					c.recOut[p.Tx] = true
					c.recMu.Unlock()
				}
				fix = append(fix, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: p.New, Ver: vers[i]})
			case "ABORTED":
				if c.recOut != nil {
					c.recMu.Lock()
					c.recOut[p.Tx] = false
					c.recMu.Unlock()
				}
				fix = append(fix, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: app, Ver: vers[i]})
			default:
				return nil, nil, errCgBusy
			}
		}
		if len(fix) == 0 {
			return view, vers, nil
		}
		if _, err := c.es.Apply(ctx, fix); err != nil {
			return nil, nil, err
		}
	}
	return nil, nil, errCgBusy
}

func (c *cgCrashHarness) runOne(ctx context.Context, rng *rand.Rand, id string, u workload.Unit, numeric []string) {
	for attempt := 0; attempt <= 10; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(1+rng.Intn(4)) * time.Millisecond)
		}
		tx := fmt.Sprintf("%s-a%d", id, attempt)
		view, vers, err := c.read(ctx, u.Refs)
		if errors.Is(err, errCgBusy) {
			continue
		}
		if err != nil {
			return
		}
		c.hit("read:done")

		nw, err := u.Compute(view)
		if err != nil {
			return
		}
		nw = withMarker(tx, view, nw)
		if c.ol != nil {
			c.ol.intent(tx, u.Refs, deltas(numeric, view, nw))
		}

		prep := make([]store.WriteOp, len(u.Refs))
		for i, r := range u.Refs {
			prep[i] = store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: cgWith(view[r.Key()], tx, nw[r.Key()]), Ver: vers[i]}
		}

		injectFail := false
		if c.failp > 0 {
			c.mu.Lock()
			injectFail = c.rng.Float64() < c.failp
			c.mu.Unlock()
		}

		// Mid-bulk crash during prepare: write first doc only and exit!
		if c.point == "prepare:partial" && len(prep) > 1 && c.hits.Add(1) == c.after {
			_, _ = c.es.Apply(ctx, prep[:1])
			os.Exit(3)
		}

		var res []store.WriteResult
		if injectFail && len(prep) > 1 {
			// Apply only a prefix of prepare writes to exercise abort cleanup
			// with actual landed pending writes, matching 20% write-failure injection.
			resPrefix, err := c.es.Apply(ctx, prep[:len(prep)/2])
			if err != nil {
				return
			}
			res = make([]store.WriteResult, len(prep))
			copy(res, resPrefix)
			for j := len(prep) / 2; j < len(prep); j++ {
				res[j] = store.WriteResult{Err: store.ErrVersionConflict}
			}
		} else {
			res, err = c.es.Apply(ctx, prep)
			if err != nil {
				return
			}
		}

		conflict := false
		var undo []store.WriteOp
		pver := make([]store.Version, len(u.Refs))
		for i := range res {
			if res[i].Err != nil {
				conflict = true
				continue
			}
			pver[i] = res[i].Ver
			undo = append(undo, store.WriteOp{Kind: store.OpPutDocIf, Ref: u.Refs[i], Doc: view[u.Refs[i].Key()], Ver: res[i].Ver})
		}

		if conflict {
			if _, err := c.decide(ctx, tx, "ABORTED"); err != nil {
				return
			}
			c.hit("abort:status")
			if len(undo) > 0 {
				if c.point == "abort:partial" && len(undo) > 1 && c.hits.Add(1) == c.after {
					_, _ = c.es.Apply(ctx, undo[:1])
					os.Exit(3)
				}
				_, _ = c.es.Apply(ctx, undo)
				c.hit("abort:cleaned")
			}
			if c.ol != nil {
				c.ol.outcome(tx, false)
			}
			if injectFail {
				return
			}
			continue
		}

		c.hit("prepare:done")

		st, err := c.decide(ctx, tx, "COMMITTED")
		if err != nil {
			return
		}
		if st != "COMMITTED" {
			if c.ol != nil {
				c.ol.outcome(tx, false)
			}
			continue
		}
		c.hit("status:committed")

		roll := make([]store.WriteOp, len(u.Refs))
		for i, r := range u.Refs {
			roll[i] = store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: nw[r.Key()], Ver: pver[i]}
		}
		if c.point == "rollfwd:partial" && len(roll) > 1 && c.hits.Add(1) == c.after {
			_, _ = c.es.Apply(ctx, roll[:1])
			os.Exit(3)
		}
		_, _ = c.es.Apply(ctx, roll)
		c.hit("rollfwd:done")
		if c.ol != nil {
			c.ol.outcome(tx, true)
		}
		return
	}
}

func cgResetStatus(es *store.ESStore) error {
	base := es.ActiveURL()
	req, _ := http.NewRequest(http.MethodDelete, base+"/"+cgStatusIndex, nil)
	if resp, err := store.SharedClient.Do(req); err == nil {
		resp.Body.Close()
	}
	req, _ = http.NewRequest(http.MethodPut, base+"/"+cgStatusIndex,
		strings.NewReader(`{"settings":{"number_of_shards":3,"number_of_replicas":1}}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := store.SharedClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("create %s: status %d", cgStatusIndex, resp.StatusCode)
	}
	return nil
}

func cgCountStatus(es *store.ESStore) (int, error) {
	base := es.ActiveURL()
	req, _ := http.NewRequest(http.MethodPost, base+"/"+cgStatusIndex+"/_refresh", nil)
	if resp, err := store.SharedClient.Do(req); err == nil {
		resp.Body.Close()
	}
	resp, err := store.SharedClient.Get(base + "/" + cgStatusIndex + "/_count")
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var r struct {
		Count int `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return 0, err
	}
	return r.Count, nil
}

func runCgCrash(ctx context.Context, phase string, eng *benchfx.Engine, w workload.Workload,
	refs []store.DocRef, docs []store.Doc, point string, after int64, clients int, seed int64, failp float64, logPath string) {
	switch phase {
	case "run":
		if err := eng.Reset(ctx, benchfx.Indices(refs), 1, refs, docs); err != nil {
			fatal("reset: %v", err)
		}
		if err := cgResetStatus(eng.ES); err != nil {
			fatal("cg reset: %v", err)
		}
		ol, err := newOutcomeLog(logPath)
		if err != nil {
			fatal("log: %v", err)
		}
		ch := &cgCrashHarness{
			es: eng.ES, timeout: cgLease, point: point, after: after, failp: failp,
			rng: rand.New(rand.NewSource(seed + 99)), ol: ol,
		}
		var wg sync.WaitGroup
		for c := 0; c < clients; c++ {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(seed*1000 + int64(c)))
				for i := 0; ; i++ {
					u := w.Next(rng, -1, 1)
					id := fmt.Sprintf("c%d-%d", c, i)
					ch.runOne(ctx, rng, id, u, w.Numeric())
				}
			}(c)
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Minute):
		}
		fatal("cg crash point %s never reached %d times", point, after)

	case "recover":
		// Let any HTTP request sent right before os.Exit(3) finish on ES.
		time.Sleep(150 * time.Millisecond)
		rep := report{Engine: "es", Workload: w.Name(), Point: point, After: after, Seed: seed}
		rawBefore, _, err := eng.B.GetDocs(ctx, refs)
		if err != nil {
			fatal("raw read before: %v", err)
		}
		ch := &cgCrashHarness{es: eng.ES, timeout: cgLease, recOut: map[string]bool{}}
		pendingPre := map[string]string{} // tx -> pre-recovery status ("COMMITTED", "ABORTED", "UNDECIDED")
		preView := map[string]store.Doc{}
		for i, d := range rawBefore {
			app, p := cgSplit(d)
			preView[refs[i].Key()] = app
			if p == nil {
				continue
			}
			st, seen := pendingPre[p.Tx]
			if !seen {
				st, err = ch.status(ctx, p.Tx)
				if err != nil {
					fatal("status %s: %v", p.Tx, err)
				}
				if st == "" {
					st = "UNDECIDED"
				}
				pendingPre[p.Tx] = st
			}
			if st == "COMMITTED" {
				preView[refs[i].Key()] = p.New
			}
		}
		preBad, _ := w.Check(preView, refs)
		rep.PreInvOK = preBad == 0
		rep.Incomplete = len(pendingPre)
		var txList []string
		for tx := range pendingPre {
			txList = append(txList, tx)
		}
		sort.Strings(txList)
		for _, tx := range txList {
			rep.States = append(rep.States, pendingPre[tx])
		}

		// Wait out the 2 s pending-write lease when undecided pending writes exist,
		// then measure reader-driven resolution across all documents.
		t0 := time.Now()
		hasUndecided := false
		for _, st := range pendingPre {
			if st == "UNDECIDED" {
				hasUndecided = true
				break
			}
		}
		if hasUndecided {
			time.Sleep(cgLease + 150*time.Millisecond)
		}
		for i := 0; i < len(refs); i += 50 {
			end := i + 50
			if end > len(refs) {
				end = len(refs)
			}
			if _, _, err := ch.read(ctx, refs[i:end]); err != nil {
				rep.RecoverErr = err.Error()
				break
			}
		}
		rep.RecoverMs = float64(time.Since(t0).Microseconds()) / 1000.0

		rawAfter, _, err := eng.B.GetDocs(ctx, refs)
		if err != nil {
			fatal("raw read after: %v", err)
		}
		snap := map[string]store.Doc{}
		left := 0
		for i, r := range refs {
			app, p := cgSplit(rawAfter[i])
			if p != nil {
				left++
			}
			snap[r.Key()] = app
		}
		rep.MetaLeft = left
		if sc, err := cgCountStatus(eng.ES); err == nil {
			rep.StatusDocs = sc
		}
		bad, detail := w.Check(snap, refs)
		rep.InvOK, rep.InvDetail = bad == 0 && rep.PreInvOK, detail

		// Also check cg-status for any intent whose outcome wasn't logged before crash
		// (e.g., crashed at status:committed after all docs happened to be rolled forward
		// or before any doc had pending left).
		prescribed := true
		for tx, preSt := range pendingPre {
			wantCommit := preSt == "COMMITTED"
			if got, ok := ch.recOut[tx]; !ok || got != wantCommit {
				prescribed = false
			}
		}
		// Any transaction in the outcome log without a logged outcome whose cg-status
		// document is COMMITTED must also be counted as committed by recovery!
		if f, err := os.Open(logPath); err == nil {
			var unlogged []string
			logged := map[string]bool{}
			intents := []string{}
			var l logLine
			dec := json.NewDecoder(f)
			for dec.Decode(&l) == nil {
				if l.T == "intent" {
					intents = append(intents, l.ID)
				} else if l.T == "outcome" {
					logged[l.ID] = true
				}
			}
			f.Close()
			for _, id := range intents {
				if !logged[id] {
					if _, ok := ch.recOut[id]; !ok {
						unlogged = append(unlogged, id)
					}
				}
			}
			for _, id := range unlogged {
				if st, err := ch.status(ctx, id); err == nil && st != "" {
					ch.recOut[id] = (st == "COMMITTED")
				}
			}
		}

		initial := map[string]store.Doc{}
		for i, r := range refs {
			initial[r.Key()] = docs[i]
		}
		rr := reconcile(logPath, w.Numeric(), refs, initial, snap, ch.recOut)
		rep.Acked, rep.AckedAborts, rep.RecCommits, rep.RecAborts = rr.acked, rr.ackedAborts, rr.recCommits, rr.recAborts
		rep.Unknown, rep.UnknownApplied, rep.ReconcileOK, rep.ReconcileMsg = rr.unknown, rr.unknownApplied, rr.ok && prescribed, rr.msg
		rep.MarkerPartial, rep.MarkerLostCommit, rep.MarkerAbortSeen = rr.markerPartial, rr.markerLostCommit, rr.markerAbortSeen
		if !prescribed {
			rep.ReconcileMsg = "cg recovery outcome differs from pre-crash status; " + rep.ReconcileMsg
		}

		// Liveness: every document must be writable again via cg protocol.
		rep.LiveOK = true
		for i, r := range refs {
			_, vers, err := ch.read(ctx, []store.DocRef{r})
			if err != nil {
				rep.LiveOK = false
				break
			}
			tx := fmt.Sprintf("live-cg-%d", i)
			cur := snap[r.Key()]
			res, err := eng.ES.Apply(ctx, []store.WriteOp{{Kind: store.OpPutDocIf, Ref: r, Doc: cgWith(cur, tx, cur), Ver: vers[0]}})
			if err != nil || res[0].Err != nil {
				rep.LiveOK = false
				break
			}
			if _, err := ch.decide(ctx, tx, "COMMITTED"); err != nil {
				rep.LiveOK = false
				break
			}
			res2, err := eng.ES.Apply(ctx, []store.WriteOp{{Kind: store.OpPutDocIf, Ref: r, Doc: cur, Ver: res[0].Ver}})
			if err != nil || res2[0].Err != nil {
				rep.LiveOK = false
				break
			}
		}

		rep.OK = rep.RecoverErr == "" && rep.InvOK && rep.MetaLeft == 0 && rep.LiveOK && rep.ReconcileOK
		b, _ := json.Marshal(rep)
		fmt.Println(string(b))
	default:
		fatal("unknown phase %q", phase)
	}
}
