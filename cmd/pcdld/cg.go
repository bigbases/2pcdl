package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bigbases/2pcdl/store"
)

// ---------------------------------------------------------------------------
// Per-scope FIFO Turn Queue (for "pcdl_queue": serializes reconnaissance per
// workspace/agent while keeping cross-workspace turns concurrent).
// ---------------------------------------------------------------------------

var errQueueReset = errors.New("turn queue reset")

type turnWaiter struct {
	id      string
	ttl     time.Duration
	granted chan struct{}
	aborted chan struct{}
	done    chan struct{}
}

type scopeQueue struct {
	holder  string
	expires time.Time
	done    chan struct{}
	waiters []*turnWaiter
}

type turnQueue struct {
	mu     sync.Mutex
	seq    atomic.Uint64
	scopes map[string]*scopeQueue
}

func newTurnQueue() *turnQueue {
	return &turnQueue{scopes: map[string]*scopeQueue{}}
}

func (tq *turnQueue) reset() {
	tq.mu.Lock()
	defer tq.mu.Unlock()
	for _, sq := range tq.scopes {
		if sq.done != nil {
			close(sq.done)
			sq.done = nil
		}
		for _, w := range sq.waiters {
			close(w.aborted)
		}
		sq.waiters = nil
	}
	tq.scopes = map[string]*scopeQueue{}
}

func (tq *turnQueue) advanceExpiredLocked(scope string, now time.Time) {
	sq := tq.scopes[scope]
	if sq == nil || sq.holder == "" || !now.After(sq.expires) {
		return
	}
	tq.grantNextLocked(scope, now)
}

func (tq *turnQueue) grantNextLocked(scope string, now time.Time) {
	sq := tq.scopes[scope]
	if sq == nil {
		return
	}
	if sq.done != nil {
		close(sq.done)
		sq.done = nil
	}
	if len(sq.waiters) == 0 {
		sq.holder = ""
		sq.expires = time.Time{}
		return
	}
	nxt := sq.waiters[0]
	sq.waiters = sq.waiters[1:]
	sq.holder = nxt.id
	sq.expires = now.Add(nxt.ttl)
	sq.done = nxt.done
	close(nxt.granted)
}

func (tq *turnQueue) acquire(ctx context.Context, scope string, ttl time.Duration) (string, float64, <-chan struct{}, error) {
	if ttl <= 0 {
		ttl = 90 * time.Second
	}
	id := fmt.Sprintf("lease-%d", tq.seq.Add(1))
	done := make(chan struct{})
	t0 := time.Now()

	tq.mu.Lock()
	sq := tq.scopes[scope]
	if sq == nil {
		sq = &scopeQueue{}
		tq.scopes[scope] = sq
	}
	tq.advanceExpiredLocked(scope, t0)
	if sq.holder == "" && len(sq.waiters) == 0 {
		sq.holder = id
		sq.expires = t0.Add(ttl)
		sq.done = done
		tq.mu.Unlock()
		return id, 0, done, nil
	}
	w := &turnWaiter{id: id, ttl: ttl, granted: make(chan struct{}), aborted: make(chan struct{}), done: done}
	sq.waiters = append(sq.waiters, w)
	tq.mu.Unlock()

	tk := time.NewTicker(100 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-w.granted:
			return id, float64(time.Since(t0).Microseconds()) / 1000.0, done, nil
		case <-w.aborted:
			return "", 0, nil, errQueueReset
		case <-tk.C:
			tq.mu.Lock()
			tq.advanceExpiredLocked(scope, time.Now())
			tq.mu.Unlock()
		case <-ctx.Done():
			tq.mu.Lock()
			// Either remove w from waiters, or if it was already granted concurrently, release it.
			removed := false
			if sq2 := tq.scopes[scope]; sq2 != nil {
				for i, cand := range sq2.waiters {
					if cand == w {
						sq2.waiters = append(sq2.waiters[:i], sq2.waiters[i+1:]...)
						removed = true
						break
					}
				}
				if !removed && sq2.holder == id {
					tq.grantNextLocked(scope, time.Now())
				}
			}
			tq.mu.Unlock()
			return "", 0, nil, ctx.Err()
		}
	}
}

func (tq *turnQueue) release(scope, leaseID string) {
	tq.mu.Lock()
	defer tq.mu.Unlock()
	sq := tq.scopes[scope]
	if sq == nil || sq.holder != leaseID {
		return
	}
	tq.grantNextLocked(scope, time.Now())
}

// ---------------------------------------------------------------------------
// Client-coordinated protocol (Cherry Garcia style) over store.Batcher
// Supports creates, updates, and deletes via cg_absent + cgpend + cg_status.
// ---------------------------------------------------------------------------

const (
	cgStatusIndex = "cg_status"
	cgField       = "cgpend"
	cgAbsentField = "cg_absent"
)

var errCgBusy = errors.New("cg: document has a pending write of a running transaction")

type cgPending struct {
	Tx     string
	NewApp store.Doc // nil means the transaction deletes the document
	TS     int64
}

func cgIsAbsent(d store.Doc) bool {
	if d == nil {
		return true
	}
	ab, _ := d[cgAbsentField].(bool)
	return ab
}

func cgCleanApp(d store.Doc) store.Doc {
	if cgIsAbsent(d) {
		return nil
	}
	out := store.Doc{}
	for k, v := range d {
		if k != cgField && k != cgAbsentField {
			out[k] = v
		}
	}
	return out
}

func cgEncodeStored(app store.Doc) store.Doc {
	if app == nil {
		return store.Doc{cgAbsentField: true}
	}
	out := store.Doc{}
	for k, v := range app {
		if k != cgField && k != cgAbsentField {
			out[k] = v
		}
	}
	return out
}

func cgSplitDoc(raw store.Doc) (store.Doc, *cgPending) {
	if raw == nil {
		return nil, nil
	}
	app := cgCleanApp(raw)
	m, ok := raw[cgField].(map[string]any)
	if !ok {
		return app, nil
	}
	p := &cgPending{}
	p.Tx, _ = m["tx"].(string)
	switch ts := m["ts"].(type) {
	case float64:
		p.TS = int64(ts)
	case int64:
		p.TS = ts
	}
	if nw, ok := m["new"].(map[string]any); ok {
		p.NewApp = cgCleanApp(store.Doc(nw))
	}
	return app, p
}

func cgWithPending(app store.Doc, tx string, newApp store.Doc) store.Doc {
	base := cgEncodeStored(app)
	base[cgField] = map[string]any{
		"tx":  tx,
		"new": map[string]any(cgEncodeStored(newApp)),
		"ts":  time.Now().UnixNano(),
	}
	return base
}

type cgCoord struct {
	b       store.Batcher
	timeout time.Duration
}

func newCgCoord(b store.Batcher, timeout time.Duration) *cgCoord {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &cgCoord{b: b, timeout: timeout}
}

func (c *cgCoord) status(ctx context.Context, tx string) (string, error) {
	docs, _, err := c.b.GetDocs(ctx, []store.DocRef{{Index: cgStatusIndex, ID: tx}})
	if err != nil {
		return "", err
	}
	if len(docs) == 0 || docs[0] == nil {
		return "", nil
	}
	s, _ := docs[0]["state"].(string)
	return s, nil
}

func (c *cgCoord) decide(ctx context.Context, tx, want string) (string, error) {
	res, err := c.b.Apply(ctx, []store.WriteOp{{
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

// read resolves any committed, aborted, or expired pending writes on refs.
// If waitBusy is true, it polls briefly up to timeout+300ms when encountering
// an active in-progress pending write so a reader can wait out an expired lease.
func (c *cgCoord) read(ctx context.Context, refs []store.DocRef, waitBusy bool) (map[string]store.Doc, []store.Version, error) {
	if len(refs) == 0 {
		return map[string]store.Doc{}, nil, nil
	}
	deadline := time.Now().Add(c.timeout + 800*time.Millisecond)
	for {
		docs, vers, err := c.b.GetDocs(ctx, refs)
		if err != nil {
			return nil, nil, err
		}
		view := make(map[string]store.Doc, len(refs))
		var fix []store.WriteOp
		known := map[string]string{}
		busy := false

		for i, r := range refs {
			app, p := cgSplitDoc(docs[i])
			view[r.Key()] = app
			if p == nil {
				continue
			}
			st, ok := known[p.Tx]
			if !ok {
				if st, err = c.status(ctx, p.Tx); err != nil {
					return nil, nil, err
				}
				if st == "" && time.Duration(time.Now().UnixNano()-p.TS) > c.timeout {
					if st, err = c.decide(ctx, p.Tx, "ABORTED"); err != nil {
						return nil, nil, err
					}
				}
				known[p.Tx] = st
			}
			switch st {
			case "COMMITTED":
				view[r.Key()] = p.NewApp
				fix = append(fix, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: cgEncodeStored(p.NewApp), Ver: vers[i]})
			case "ABORTED":
				fix = append(fix, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: cgEncodeStored(app), Ver: vers[i]})
			default:
				busy = true
			}
		}
		if len(fix) > 0 {
			if _, err := c.b.Apply(ctx, fix); err != nil {
				return nil, nil, err
			}
			// Re-read so returned versions reflect post-cleanup revisions.
			continue
		}
		if !busy {
			return view, vers, nil
		}
		if !waitBusy || time.Now().After(deadline) {
			return nil, nil, errCgBusy
		}
		select {
		case <-time.After(60 * time.Millisecond):
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (c *cgCoord) execute(ctx context.Context, req txnReq) (committed bool, stale bool, err error) {
	var allRefs []store.DocRef
	seen := map[string]bool{}
	addRef := func(rf store.DocRef) {
		k := rf.Key()
		if !seen[k] {
			seen[k] = true
			allRefs = append(allRefs, rf)
		}
	}
	writeRefs := make([]store.DocRef, 0, len(req.Writes))
	writeMap := make(map[string]store.Doc, len(req.Writes))
	writeSeen := map[string]bool{}
	for _, wr := range req.Writes {
		rf := store.DocRef{Index: wr.Index, ID: wr.ID}
		addRef(rf)
		if !writeSeen[rf.Key()] {
			writeSeen[rf.Key()] = true
			writeRefs = append(writeRefs, rf)
		}
		writeMap[rf.Key()] = wr.Doc
	}
	for _, rf := range req.Reads {
		addRef(rf)
	}

	view, vers, err := c.read(ctx, allRefs, true)
	if err != nil {
		if errors.Is(err, errCgBusy) {
			return false, true, err
		}
		return false, false, err
	}
	verByKey := make(map[string]store.Version, len(allRefs))
	for i, rf := range allRefs {
		verByKey[rf.Key()] = vers[i]
	}

	// Revalidate reconnaissance expectations against resolved view.
	for k, exp := range req.Expect {
		cur := view[k]
		exists := cur != nil
		if exists != exp.Exists {
			return false, true, errStaleRecon
		}
		if exp.Exists && exp.Rev != nil {
			r, ok := docRev(cur)
			if !ok || r != *exp.Rev {
				return false, true, errStaleRecon
			}
		}
		if exp.Exists && exp.Epoch != "" {
			ep, _ := cur["epoch"].(string)
			if ep != exp.Epoch {
				return false, true, errStaleRecon
			}
		}
	}

	if req.AbortMidway && len(writeRefs) < 2 {
		return false, false, errInjectedMidBatch
	}

	tx := req.TxnID
	// Mid-turn fault injection: prepare only the first write and disconnect before
	// writing COMMITTED status, leaving an uncommitted pending write that readers
	// will clean up after the 2 s lease expires.
	if req.AbortMidway && len(writeRefs) >= 2 {
		r0 := writeRefs[0]
		op0 := store.WriteOp{
			Kind: store.OpPutDocIf,
			Ref:  r0,
			Doc:  cgWithPending(view[r0.Key()], tx, writeMap[r0.Key()]),
			Ver:  verByKey[r0.Key()],
		}
		_, _ = c.b.Apply(ctx, []store.WriteOp{op0})
		return false, false, errInjectedMidBatch
	}

	prep := make([]store.WriteOp, len(writeRefs))
	for i, rf := range writeRefs {
		k := rf.Key()
		prep[i] = store.WriteOp{
			Kind: store.OpPutDocIf,
			Ref:  rf,
			Doc:  cgWithPending(view[k], tx, writeMap[k]),
			Ver:  verByKey[k],
		}
	}
	res, err := c.b.Apply(ctx, prep)
	if err != nil {
		return false, false, err
	}

	conflict := false
	var undo []store.WriteOp
	pver := make([]store.Version, len(writeRefs))
	for i, rf := range writeRefs {
		if res[i].Err != nil {
			conflict = true
			continue
		}
		pver[i] = res[i].Ver
		undo = append(undo, store.WriteOp{
			Kind: store.OpPutDocIf,
			Ref:  rf,
			Doc:  cgEncodeStored(view[rf.Key()]),
			Ver:  res[i].Ver,
		})
	}
	if conflict {
		if _, derr := c.decide(ctx, tx, "ABORTED"); derr != nil {
			return false, false, derr
		}
		if len(undo) > 0 {
			_, _ = c.b.Apply(ctx, undo)
		}
		return false, true, errStaleRecon
	}

	st, err := c.decide(ctx, tx, "COMMITTED")
	if err != nil {
		return false, false, err
	}
	if st != "COMMITTED" {
		if len(undo) > 0 {
			_, _ = c.b.Apply(ctx, undo)
		}
		return false, true, errStaleRecon
	}

	roll := make([]store.WriteOp, len(writeRefs))
	for i, rf := range writeRefs {
		roll[i] = store.WriteOp{
			Kind: store.OpPutDocIf,
			Ref:  rf,
			Doc:  cgEncodeStored(writeMap[rf.Key()]),
			Ver:  pver[i],
		}
	}
	_, _ = c.b.Apply(ctx, roll)
	return true, false, nil
}
