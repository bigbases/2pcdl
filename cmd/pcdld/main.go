// Command pcdld exposes a 2PCDL Manager (and direct/conditional single-doc
// primitives for stock baselines) over localhost HTTP+JSON so Python agent
// frameworks (Mem0, Letta) can run end-to-end against Elasticsearch and
// three-replica ClickHouse.
//
// In 2PCDL mode, POST /txn runs optimistic reconnaissance revalidation inside
// Txn.Compute under dwell locks (Step 2, before creating the transaction
// record): if any read document's existence or "rev" field differs from what
// the caller observed during reconnaissance, Compute returns ErrStaleRecon and
// Manager releases the dwell locks immediately with zero engine writes.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bigbases/2pcdl/internal/benchfx"
	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

var errStaleRecon = errors.New("stale reconnaissance snapshot")
var errInjectedMidBatch = errors.New("injected mid-batch failure")

type expectSpec struct {
	Exists bool   `json:"exists"`
	Rev    *int64 `json:"rev,omitempty"`
	Epoch  string `json:"epoch,omitempty"`
}

type writeSpec struct {
	Index string    `json:"index"`
	ID    string    `json:"id"`
	Doc   store.Doc `json:"doc"` // nil => delete
}

type txnReq struct {
	TxnID        string                `json:"txn_id"`
	Reads        []store.DocRef        `json:"reads"`
	Expect       map[string]expectSpec `json:"expect"`
	Writes       []writeSpec           `json:"writes"`
	AbortMidway  bool                  `json:"abort_midway"` // cancels right after record create (crash_p test)
}

type txnResp struct {
	Committed  bool               `json:"committed"`
	StaleRecon bool               `json:"stale_recon,omitempty"`
	Error      string             `json:"error,omitempty"`
	CommitMs   float64            `json:"commit_ms"`
	PhasesMs   map[string]float64 `json:"phases_ms,omitempty"`
}

type mgetReq struct {
	Refs []store.DocRef `json:"refs"`
}

type verDTO struct {
	SeqNo       int64 `json:"seq_no"`
	PrimaryTerm int64 `json:"primary_term"`
}

type mgetResp struct {
	Docs     []store.Doc `json:"docs"`
	Versions []verDTO    `json:"versions"`
}

type rawOp struct {
	Kind  string       `json:"kind"` // "put", "put_if", "create", "delete", "delete_if"
	Index string       `json:"index"`
	ID    string       `json:"id"`
	Doc   store.Doc    `json:"doc,omitempty"`
	Ver   *verDTO      `json:"ver,omitempty"`
}

type rawSeqReq struct {
	Mode          string  `json:"mode"` // "unprotected" (direct per-op) or "cw_retry" (conditional per-op)
	Ops           []rawOp `json:"ops"`
	FailAfterOp   int     `json:"fail_after_op"` // >0: stop after applying this many ops (simulating mid-turn tool/network abort)
}

type rawSeqResp struct {
	Applied  int     `json:"applied"`
	Conflict bool    `json:"conflict,omitempty"`
	Aborted  bool    `json:"aborted,omitempty"`
	Error    string  `json:"error,omitempty"`
	WriteMs  float64 `json:"write_ms"`
}

type resetReq struct {
	Indices    []string `json:"indices"`
	VectorDims int      `json:"vector_dims,omitempty"`
}

type midFaultStore struct {
	store.Store
	b     store.Batcher
	mu    sync.Mutex
	armed map[string]bool
}

func newMidFaultStore(st store.Store, b store.Batcher) *midFaultStore {
	return &midFaultStore{Store: st, b: b, armed: map[string]bool{}}
}

func (f *midFaultStore) arm(key string) {
	f.mu.Lock()
	f.armed[key] = true
	f.mu.Unlock()
}

func (f *midFaultStore) disarm(key string) {
	f.mu.Lock()
	delete(f.armed, key)
	f.mu.Unlock()
}

func (f *midFaultStore) GetDocs(ctx context.Context, refs []store.DocRef) ([]store.Doc, []store.Version, error) {
	return f.b.GetDocs(ctx, refs)
}

func (f *midFaultStore) Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error) {
	var realOps []store.WriteOp
	var realIdx []int
	res := make([]store.WriteResult, len(ops))
	injected := false

	f.mu.Lock()
	for i, op := range ops {
		isDocWrite := op.Kind == store.OpPutDocIf || op.Kind == store.OpDeleteDocIf
		if isDocWrite && f.armed[op.Ref.Key()] {
			delete(f.armed, op.Ref.Key())
			res[i] = store.WriteResult{Err: errInjectedMidBatch}
			injected = true
			continue
		}
		realOps = append(realOps, op)
		realIdx = append(realIdx, i)
	}
	f.mu.Unlock()

	if !injected {
		return f.b.Apply(ctx, ops)
	}
	if len(realOps) == 0 {
		return res, nil
	}
	subRes, err := f.b.Apply(ctx, realOps)
	if err != nil {
		return nil, err
	}
	for j, origI := range realIdx {
		res[origI] = subRes[j]
	}
	return res, nil
}

type server struct {
	mu        sync.RWMutex
	eng       *benchfx.Engine
	faultSt   *midFaultStore
	mgr       *txn.Manager
	cg        *cgCoord
	tq        *turnQueue
	cgTimeout time.Duration
	wdCancel  context.CancelFunc
	flushers  int
	maxBatch  int
	wdTimeout time.Duration
	wdPoll    time.Duration

	trMu   sync.Mutex
	traces map[string]map[string]float64
}

func newServer(eng *benchfx.Engine, flushers, maxBatch int, wdTimeout, wdPoll time.Duration) (*server, error) {
	s := &server{
		eng:       eng,
		tq:        newTurnQueue(),
		cgTimeout: 2 * time.Second,
		flushers:  flushers,
		maxBatch:  maxBatch,
		wdTimeout: wdTimeout,
		wdPoll:    wdPoll,
		traces:    map[string]map[string]float64{},
	}
	if err := s.restartManager(context.Background()); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *server) shutdown() {
	s.mu.Lock()
	if s.wdCancel != nil {
		s.wdCancel()
		s.wdCancel = nil
	}
	s.mu.Unlock()
	s.tq.reset()
}

func (s *server) restartManager(ctx context.Context) error {
	if s.wdCancel != nil {
		s.wdCancel()
		s.wdCancel = nil
	}
	s.eng.UsePartition(0)
	fs := newMidFaultStore(s.eng.St, s.eng.B)
	s.faultSt = fs
	s.cg = newCgCoord(s.eng.B, s.cgTimeout)
	m := txn.NewWith(fs, txn.Options{
		GroupCommit: true,
		Flushers:    s.flushers,
		MaxBatchOps: s.maxBatch,
	})
	m.Trace = func(id string, p txn.Phase, d time.Duration) {
		s.trMu.Lock()
		mp := s.traces[id]
		if mp == nil {
			mp = map[string]float64{}
			s.traces[id] = mp
		}
		mp[string(p)] += float64(d.Microseconds()) / 1000.0
		s.trMu.Unlock()
	}
	if err := m.Start(ctx); err != nil {
		return err
	}
	wctx, cancel := context.WithCancel(context.Background())
	s.wdCancel = cancel
	wd := &txn.Watchdog{Manager: m, Timeout: s.wdTimeout, Poll: s.wdPoll}
	go wd.Run(wctx)
	s.mgr = m
	return nil
}

func docRev(d store.Doc) (int64, bool) {
	if d == nil {
		return 0, false
	}
	v, ok := d["rev"]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	}
	return 0, false
}

func (s *server) handleReset(w http.ResponseWriter, r *http.Request) {
	var req resetReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wdCancel != nil {
		s.wdCancel()
		s.wdCancel = nil
	}
	s.tq.reset()
	ctx := r.Context()
	indices := append([]string{}, req.Indices...)
	if s.eng.ES != nil {
		hasCg := false
		for _, ix := range indices {
			if ix == cgStatusIndex {
				hasCg = true
				break
			}
		}
		if !hasCg {
			indices = append(indices, cgStatusIndex)
		}
	}
	if err := s.eng.Reset(ctx, indices, 1, nil, nil); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if s.eng.ES != nil && req.VectorDims > 0 {
		for _, ix := range req.Indices {
			if strings.Contains(ix, "hist") || strings.Contains(ix, "recall") || strings.Contains(ix, "core") {
				continue
			}
			mapping := fmt.Sprintf(`{"properties":{"user_id":{"type":"keyword"},"agent_id":{"type":"keyword"},"embedding":{"type":"dense_vector","dims":%d}}}`, req.VectorDims)
			reqHTTP, _ := http.NewRequestWithContext(ctx, http.MethodPut, s.eng.ES.ActiveURL()+"/"+ix+"/_mapping", bytes.NewBufferString(mapping))
			reqHTTP.Header.Set("Content-Type", "application/json")
			resp, err := store.SharedClient.Do(reqHTTP)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			resp.Body.Close()
		}
	}
	if err := s.restartManager(ctx); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *server) handleReadTxn(w http.ResponseWriter, r *http.Request) {
	var req mgetReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	mgr := s.mgr
	b := s.eng.B
	s.mu.RUnlock()

	seen := map[string]bool{}
	var keys []string
	for _, rf := range req.Refs {
		k := rf.Key()
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	rid := fmt.Sprintf("ro-%d", time.Now().UnixNano())
	if err := mgr.Locks().Acquire(r.Context(), rid, keys); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer mgr.Locks().Release(rid, keys)

	docs, vers, err := b.GetDocs(r.Context(), req.Refs)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	vd := make([]verDTO, len(vers))
	for i, v := range vers {
		vd[i] = verDTO{SeqNo: v.SeqNo, PrimaryTerm: v.PrimaryTerm}
	}
	writeJSON(w, http.StatusOK, mgetResp{Docs: docs, Versions: vd})
}

func (s *server) handleMGet(w http.ResponseWriter, r *http.Request) {
	var req mgetReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	b := s.eng.B
	s.mu.RUnlock()
	docs, vers, err := b.GetDocs(r.Context(), req.Refs)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	vd := make([]verDTO, len(vers))
	for i, v := range vers {
		vd[i] = verDTO{SeqNo: v.SeqNo, PrimaryTerm: v.PrimaryTerm}
	}
	writeJSON(w, http.StatusOK, mgetResp{Docs: docs, Versions: vd})
}

func (s *server) handleCgMGet(w http.ResponseWriter, r *http.Request) {
	var req mgetReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	cg := s.cg
	s.mu.RUnlock()
	view, vers, err := cg.read(r.Context(), req.Refs, true)
	if err != nil {
		code := http.StatusInternalServerError
		if errors.Is(err, errCgBusy) {
			code = http.StatusConflict
		}
		http.Error(w, err.Error(), code)
		return
	}
	docs := make([]store.Doc, len(req.Refs))
	vd := make([]verDTO, len(req.Refs))
	for i, rf := range req.Refs {
		docs[i] = view[rf.Key()]
		if i < len(vers) {
			vd[i] = verDTO{SeqNo: vers[i].SeqNo, PrimaryTerm: vers[i].PrimaryTerm}
		}
	}
	writeJSON(w, http.StatusOK, mgetResp{Docs: docs, Versions: vd})
}

func (s *server) handleCgTxn(w http.ResponseWriter, r *http.Request) {
	var req txnReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	cg := s.cg
	s.mu.RUnlock()

	t0 := time.Now()
	committed, stale, err := cg.execute(r.Context(), req)
	ms := float64(time.Since(t0).Microseconds()) / 1000.0
	if err != nil {
		if stale {
			writeJSON(w, http.StatusConflict, txnResp{Committed: false, StaleRecon: true, Error: err.Error(), CommitMs: ms})
			return
		}
		writeJSON(w, http.StatusUnprocessableEntity, txnResp{Committed: false, Error: err.Error(), CommitMs: ms})
		return
	}
	writeJSON(w, http.StatusOK, txnResp{Committed: committed, CommitMs: ms})
}

type leaseReq struct {
	Scope   string `json:"scope"`
	LeaseID string `json:"lease_id,omitempty"`
	TtlMs   int    `json:"ttl_ms,omitempty"`
}

func (s *server) handleLeaseAcquire(w http.ResponseWriter, r *http.Request) {
	var req leaseReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Scope == "" {
		http.Error(w, "invalid scope", http.StatusBadRequest)
		return
	}
	ttl := 90 * time.Second
	if req.TtlMs > 0 {
		ttl = time.Duration(req.TtlMs) * time.Millisecond
	}
	lid, waitMs, done, err := s.tq.acquire(r.Context(), req.Scope, ttl)
	if err != nil {
		http.Error(w, err.Error(), http.StatusRequestTimeout)
		return
	}
	if r.URL.Query().Get("hold") == "1" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"lease_id": lid, "queue_wait_ms": waitMs})
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-done:
		case <-r.Context().Done():
			s.tq.release(req.Scope, lid)
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"lease_id": lid, "queue_wait_ms": waitMs})
}

func (s *server) handleLeaseRelease(w http.ResponseWriter, r *http.Request) {
	var req leaseReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Scope == "" {
		http.Error(w, "invalid scope", http.StatusBadRequest)
		return
	}
	s.tq.release(req.Scope, req.LeaseID)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *server) handleTxn(w http.ResponseWriter, r *http.Request) {
	var req txnReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	mgr := s.mgr
	faultSt := s.faultSt
	s.mu.RUnlock()

	var ops []txn.Op
	seen := map[string]bool{}
	addRef := func(ref store.DocRef) {
		k := ref.Key()
		if !seen[k] {
			seen[k] = true
			ops = append(ops, txn.Op{Ref: ref})
		}
	}
	writeMap := map[string]store.Doc{}
	writeSet := map[string]bool{}
	for _, wr := range req.Writes {
		rf := store.DocRef{Index: wr.Index, ID: wr.ID}
		writeMap[rf.Key()] = wr.Doc
		writeSet[rf.Key()] = true
	}
	for _, rf := range req.Reads {
		if exp, ok := req.Expect[rf.Key()]; ok && !exp.Exists && !writeSet[rf.Key()] {
			continue
		}
		addRef(rf)
	}
	for _, wr := range req.Writes {
		addRef(store.DocRef{Index: wr.Index, ID: wr.ID})
	}

	var armedKey string
	if req.AbortMidway && len(req.Writes) >= 2 {
		armedKey = store.DocRef{Index: req.Writes[1].Index, ID: req.Writes[1].ID}.Key()
	}
	defer func() {
		if armedKey != "" {
			faultSt.disarm(armedKey)
		}
	}()

	t0 := time.Now()
	err := mgr.Execute(r.Context(), txn.Txn{
		ID:  req.TxnID,
		Ops: ops,
		Compute: func(orig map[string]store.Doc) (map[string]store.Doc, error) {
			for k, exp := range req.Expect {
				cur := orig[k]
				exists := cur != nil
				if exists != exp.Exists {
					return nil, errStaleRecon
				}
				if exp.Exists && exp.Rev != nil {
					r, ok := docRev(cur)
					if !ok || r != *exp.Rev {
						return nil, errStaleRecon
					}
				}
				if exp.Exists && exp.Epoch != "" {
					ep, _ := cur["epoch"].(string)
					if ep != exp.Epoch {
						return nil, errStaleRecon
					}
				}
			}
			if req.AbortMidway && len(req.Writes) < 2 {
				return nil, errInjectedMidBatch
			}
			if armedKey != "" {
				faultSt.arm(armedKey)
			}
			out := make(map[string]store.Doc, len(orig))
			for k, d := range orig {
				if writeSet[k] {
					out[k] = writeMap[k]
				} else {
					out[k] = d
				}
			}
			for k, d := range writeMap {
				out[k] = d
			}
			return out, nil
		},
	})
	ms := float64(time.Since(t0).Microseconds()) / 1000.0

	s.trMu.Lock()
	ph := s.traces[req.TxnID]
	delete(s.traces, req.TxnID)
	s.trMu.Unlock()

	if err != nil {
		if errors.Is(err, errStaleRecon) {
			writeJSON(w, http.StatusConflict, txnResp{Committed: false, StaleRecon: true, Error: err.Error(), CommitMs: ms, PhasesMs: ph})
			return
		}
		writeJSON(w, http.StatusUnprocessableEntity, txnResp{Committed: false, Error: err.Error(), CommitMs: ms, PhasesMs: ph})
		return
	}
	writeJSON(w, http.StatusOK, txnResp{Committed: true, CommitMs: ms, PhasesMs: ph})
}

var directVerSeq atomic.Uint64

func nextDirectVer() uint64 {
	now := uint64(time.Now().UnixNano())
	for {
		old := directVerSeq.Load()
		next := now
		if next <= old {
			next = old + 1
		}
		if directVerSeq.CompareAndSwap(old, next) {
			return next
		}
	}
}

// chDirectInsert inserts one row directly into ClickHouse without adapter mutexes
// (the exact behavior of an unmodified client issuing INSERT / soft-delete rows).
func chDirectInsert(ctx context.Context, ch *store.CHStore, index, id string, doc store.Doc, deleted uint8) error {
	tbl, err := ch.Ident(index)
	if err != nil {
		return err
	}
	ver := nextDirectVer()
	bodyStr := ""
	if doc != nil {
		b, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		bodyStr = string(b)
	}
	row := map[string]any{
		"id":      id,
		"doc":     bodyStr,
		"version": ver,
		"deleted": deleted,
	}
	line, err := json.Marshal(row)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	_, err = ch.Exec(ctx, "INSERT INTO "+tbl+" FORMAT JSONEachRow", line)
	return err
}

func (s *server) handleRawSeq(w http.ResponseWriter, r *http.Request) {
	var req rawSeqReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	eng := s.eng
	s.mu.RUnlock()

	t0 := time.Now()
	applied := 0
	for i, op := range req.Ops {
		if req.FailAfterOp > 0 && i >= req.FailAfterOp {
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			writeJSON(w, http.StatusTeapot, rawSeqResp{Applied: applied, Aborted: true, Error: errInjectedMidBatch.Error(), WriteMs: ms})
			return
		}
		ref := store.DocRef{Index: op.Index, ID: op.ID}
		var err error
		if req.Mode == "unprotected" && eng.CH != nil {
			if op.Kind == "delete" {
				err = chDirectInsert(r.Context(), eng.CH, op.Index, op.ID, nil, 1)
			} else {
				err = chDirectInsert(r.Context(), eng.CH, op.Index, op.ID, op.Doc, 0)
			}
		} else {
			var wop store.WriteOp
			switch op.Kind {
			case "put":
				wop = store.WriteOp{Kind: store.OpPutDoc, Ref: ref, Doc: op.Doc}
			case "create":
				wop = store.WriteOp{Kind: store.OpPutDocIf, Ref: ref, Doc: op.Doc, Ver: store.Version{}}
			case "put_if":
				var v store.Version
				if op.Ver != nil {
					v = store.Version{SeqNo: op.Ver.SeqNo, PrimaryTerm: op.Ver.PrimaryTerm}
				}
				wop = store.WriteOp{Kind: store.OpPutDocIf, Ref: ref, Doc: op.Doc, Ver: v}
			case "delete":
				wop = store.WriteOp{Kind: store.OpPutDoc, Ref: ref, Doc: store.Doc{"pcdl_tombstone": true}}
				if eng.ES != nil {
					// Real stock Mem0/Letta on Elasticsearch physically deletes documents or overwrites;
					// use ESStore's conditional/unconditional delete via HTTP DELETE for stock unprotected.
					reqHTTP, _ := http.NewRequestWithContext(r.Context(), http.MethodDelete, eng.ES.ActiveURL()+"/"+op.Index+"/_doc/"+op.ID, nil)
					resp, herr := store.SharedClient.Do(reqHTTP)
					if herr != nil {
						err = herr
					} else {
						resp.Body.Close()
						if resp.StatusCode != 200 && resp.StatusCode != 404 {
							err = fmt.Errorf("es delete status %d", resp.StatusCode)
						}
					}
					goto checkErr
				}
			case "delete_if":
				var v store.Version
				if op.Ver != nil {
					v = store.Version{SeqNo: op.Ver.SeqNo, PrimaryTerm: op.Ver.PrimaryTerm}
				}
				wop = store.WriteOp{Kind: store.OpDeleteDocIf, Ref: ref, Ver: v}
			default:
				http.Error(w, "unknown op kind: "+op.Kind, http.StatusBadRequest)
				return
			}
			res, aerr := eng.B.Apply(r.Context(), []store.WriteOp{wop})
			if aerr != nil {
				err = aerr
			} else if len(res) > 0 && res[0].Err != nil {
				err = res[0].Err
			}
		}
	checkErr:
		if err != nil {
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			conflict := errors.Is(err, store.ErrVersionConflict)
			code := http.StatusInternalServerError
			if conflict {
				code = http.StatusConflict
			}
			writeJSON(w, code, rawSeqResp{Applied: applied, Conflict: conflict, Error: err.Error(), WriteMs: ms})
			return
		}
		applied++
	}
	ms := float64(time.Since(t0).Microseconds()) / 1000.0
	writeJSON(w, http.StatusOK, rawSeqResp{Applied: applied, WriteMs: ms})
}

// handleListDocs returns all live documents in an index matching an optional user_id.
// When mode=cg is specified, pending writes and cg_absent tombstones are resolved via cgCoord.
func (s *server) handleListDocs(w http.ResponseWriter, r *http.Request) {
	index := r.URL.Query().Get("index")
	userID := r.URL.Query().Get("user_id")
	mode := r.URL.Query().Get("mode")
	if index == "" {
		http.Error(w, "missing index", http.StatusBadRequest)
		return
	}
	s.mu.RLock()
	eng := s.eng
	cg := s.cg
	s.mu.RUnlock()

	type item struct {
		ID  string    `json:"id"`
		Doc store.Doc `json:"doc"`
		Ver verDTO    `json:"ver"`
	}
	var out []item
	ctx := r.Context()

	resolveCgItem := func(id string, raw store.Doc, ver verDTO) (store.Doc, verDTO, bool, error) {
		app, pend := cgSplitDoc(raw)
		if pend != nil {
			rf := store.DocRef{Index: index, ID: id}
			view, vers, err := cg.read(ctx, []store.DocRef{rf}, true)
			if err != nil {
				return nil, ver, false, err
			}
			app = view[rf.Key()]
			if len(vers) > 0 {
				ver = verDTO{SeqNo: vers[0].SeqNo, PrimaryTerm: vers[0].PrimaryTerm}
			}
		}
		if app == nil {
			return nil, ver, false, nil
		}
		if userID != "" {
			if u, _ := app["user_id"].(string); u != userID {
				return nil, ver, false, nil
			}
		}
		return app, ver, true, nil
	}

	if eng.ES != nil {
		// Refresh first so search sees every acknowledged write (just as Mem0's refresh/search expects).
		reqRef, _ := http.NewRequestWithContext(ctx, http.MethodPost, eng.ES.ActiveURL()+"/"+index+"/_refresh", nil)
		if resp, err := store.SharedClient.Do(reqRef); err == nil {
			resp.Body.Close()
		}
		var filter []any
		filter = append(filter, map[string]any{"bool": map[string]any{"must_not": map[string]any{"exists": map[string]any{"field": "pcdl_tombstone"}}}})
		if userID != "" && mode != "cg" {
			filter = append(filter, map[string]any{"term": map[string]any{"user_id": userID}})
		}
		q := map[string]any{
			"size":                2000,
			"seq_no_primary_term": true,
			"query":               map[string]any{"bool": map[string]any{"filter": filter}},
		}
		qb, _ := json.Marshal(q)
		reqS, _ := http.NewRequestWithContext(ctx, http.MethodPost, eng.ES.ActiveURL()+"/"+index+"/_search", bytes.NewReader(qb))
		reqS.Header.Set("Content-Type", "application/json")
		resp, err := store.SharedClient.Do(reqS)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer resp.Body.Close()
		var sr struct {
			Hits struct {
				Hits []struct {
					ID          string    `json:"_id"`
					SeqNo       int64     `json:"_seq_no"`
					PrimaryTerm int64     `json:"_primary_term"`
					Source      store.Doc `json:"_source"`
				} `json:"hits"`
			} `json:"hits"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		for _, h := range sr.Hits.Hits {
			vd := verDTO{SeqNo: h.SeqNo, PrimaryTerm: h.PrimaryTerm}
			if mode == "cg" {
				app, rvd, ok, rerr := resolveCgItem(h.ID, h.Source, vd)
				if rerr != nil {
					http.Error(w, rerr.Error(), http.StatusInternalServerError)
					return
				}
				if ok {
					out = append(out, item{ID: h.ID, Doc: app, Ver: rvd})
				}
			} else {
				out = append(out, item{ID: h.ID, Doc: h.Source, Ver: vd})
			}
		}
	} else if eng.CH != nil {
		tbl, err := eng.CH.Ident(index)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sql := "SELECT id, version, doc FROM " + tbl + " FINAL WHERE deleted = 0 FORMAT JSONEachRow"
		raw, err := eng.CH.Exec(ctx, sql, nil)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		for _, line := range bytes.Split(raw, []byte{'\n'}) {
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			var row struct {
				ID      string `json:"id"`
				Version uint64 `json:"version"`
				Doc     string `json:"doc"`
			}
			if err := json.Unmarshal(line, &row); err != nil {
				continue
			}
			var doc store.Doc
			if err := json.Unmarshal([]byte(row.Doc), &doc); err != nil || doc == nil {
				continue
			}
			if _, tomb := doc["pcdl_tombstone"]; tomb {
				continue
			}
			if userID != "" {
				if u, _ := doc["user_id"].(string); u != userID {
					continue
				}
			}
			out = append(out, item{ID: row.ID, Doc: doc, Ver: verDTO{SeqNo: int64(row.Version), PrimaryTerm: 1}})
		}
	} else if srch, ok := eng.St.(store.Searcher); ok {
		hits, err := srch.Search(ctx, store.Predicate{Index: index})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		for _, h := range hits {
			if _, tomb := h.Doc["pcdl_tombstone"]; tomb {
				continue
			}
			vd := verDTO{SeqNo: 1, PrimaryTerm: 1}
			if mode == "cg" {
				app, rvd, ok2, rerr := resolveCgItem(h.Ref.ID, h.Doc, vd)
				if rerr != nil {
					http.Error(w, rerr.Error(), http.StatusInternalServerError)
					return
				}
				if ok2 {
					out = append(out, item{ID: h.Ref.ID, Doc: app, Ver: rvd})
				}
			} else {
				if userID != "" {
					if u, _ := h.Doc["user_id"].(string); u != userID {
						continue
					}
				}
				out = append(out, item{ID: h.Ref.ID, Doc: h.Doc, Ver: vd})
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

func (s *server) handleMetaCount(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	st := s.eng.St
	s.mu.RUnlock()
	recs, err := st.ListMeta(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	active := 0
	for _, m := range recs {
		if m.State != store.StateAborted {
			active++
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"active_records": active, "total_records": len(recs)})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *server) mux() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "engine": s.eng.Name})
	})
	m.HandleFunc("/reset", s.handleReset)
	m.HandleFunc("/mget", s.handleMGet)
	m.HandleFunc("/cg_mget", s.handleCgMGet)
	m.HandleFunc("/read_txn", s.handleReadTxn)
	m.HandleFunc("/txn", s.handleTxn)
	m.HandleFunc("/cg_txn", s.handleCgTxn)
	m.HandleFunc("/turn_lease/acquire", s.handleLeaseAcquire)
	m.HandleFunc("/turn_lease/release", s.handleLeaseRelease)
	m.HandleFunc("/raw_seq", s.handleRawSeq)
	m.HandleFunc("/list", s.handleListDocs)
	m.HandleFunc("/meta_count", s.handleMetaCount)
	return m
}

func main() {
	addr := flag.String("addr", "127.0.0.1:18080", "listen address")
	engine := flag.String("engine", "es", "es or ch")
	esURL := flag.String("es", "http://es1:9200", "Elasticsearch endpoint")
	chURL := flag.String("ch", "http://ch1:8123", "ClickHouse endpoint")
	chCluster := flag.String("ch-cluster", "pcdl", "ClickHouse cluster name (empty for standalone)")
	flushers := flag.Int("flushers", 1, "max group-commit requests in flight")
	maxBatch := flag.Int("max-batch", 512, "max ops per group-commit request")
	wdTimeout := flag.Duration("wd-timeout", 20*time.Second, "watchdog stall timeout")
	wdPoll := flag.Duration("wd-poll", 5*time.Second, "watchdog poll interval")
	flag.Parse()

	chSet := map[string]string{
		"insert_quorum":          "2",
		"insert_quorum_parallel": "1",
		"insert_deduplicate":     "0",
	}
	if *chCluster == "" {
		chSet = nil
	}
	eng, err := benchfx.New(benchfx.Config{
		Engine:    *engine,
		ESURL:     *esURL,
		CHURL:     *chURL,
		CHCluster: *chCluster,
		CHSet:     chSet,
	})
	if err != nil {
		log.Fatalf("engine: %v", err)
	}
	srv, err := newServer(eng, *flushers, *maxBatch, *wdTimeout, *wdPoll)
	if err != nil {
		log.Fatalf("start manager: %v", err)
	}
	httpSrv := &http.Server{Addr: *addr, Handler: srv.mux()}
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		srv.shutdown()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(ctx); err != nil {
			_ = httpSrv.Close()
		}
	}()
	log.Printf("pcdld listening on %s (engine=%s)", *addr, *engine)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
