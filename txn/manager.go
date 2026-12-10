// Package txn implements the 2PCDL transaction manager.
//
// Protocol (one transaction, document set K):
//
//  1. acquire dwell locks on K (in memory, all or nothing);
//  2. read the before-images and versions of K in one request;
//  3. compute the after-images;
//  4. create the transaction record {PREPARED, before, after} (create-only);
//  5. write every target, conditional on its version from step 2;
//  6. commit point: every write is acknowledged; delete the record;
//  7. release the locks.
//
// A failure in step 5, or a cancellation before step 6, rolls back: record
// ROLLING-BACK, restore every before-image with a conditional write on a
// fresh version, delete the record, release. Every engine write of a step
// is acknowledged before the next step starts, so the record with both
// images is durable before any document is written.
package txn

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bigbases/2pcdl/lock"
	"github.com/bigbases/2pcdl/store"
)

// Op is one document operation of a transaction: a whole-document write
// (Doc non-nil) or a delete (Doc nil).
type Op struct {
	Ref store.DocRef
	Doc store.Doc
}

// Txn is a client transaction over a declared document set.
type Txn struct {
	ID  string
	Ops []Op
	// Compute, when non-nil, derives the after-images from the
	// before-images read under the locks (read-modify-write); Op.Doc is
	// then ignored and Ops only declare the target set.
	Compute func(orig map[string]store.Doc) (map[string]store.Doc, error)
}

// ErrNotReady is returned by Execute before Start has finished recovery.
var ErrNotReady = errors.New("txn: manager not started (recovery has not run)")

// ErrOutsidePartition is returned for a transaction whose documents are not
// all owned by this manager's partition.
var ErrOutsidePartition = errors.New("txn: document outside the manager's partition")

// Options configure a Manager.
type Options struct {
	// LockShards partitions the lock map (default lock.DefaultShards).
	LockShards int
	// GroupCommit merges the engine writes of concurrent transactions
	// into shared requests. Flushers is the number of requests that may
	// be in flight at once (default 1), MaxBatchOps the cap on writes per
	// request (default 512).
	GroupCommit bool
	Flushers    int
	MaxBatchOps int
	// Owns, when non-nil, reports whether a document belongs to this
	// manager's partition; Execute rejects transactions with any other
	// document.
	Owns func(store.DocRef) bool
	// RecoveryWorkers is the number of records Recover drives to an
	// outcome at once (default 16; 1 recovers one record at a time).
	RecoveryWorkers int
}

type applier interface {
	Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error)
}

// Manager coordinates transactions over a Store using dwell locks.
type Manager struct {
	store store.Store
	b     store.Batcher
	w     applier
	gc    *committer
	locks *lock.Manager
	owns  func(store.DocRef) bool
	rw    int // recovery workers
	now   func() time.Time
	ready atomic.Bool

	// live maps the ID of every transaction whose executor is still
	// running in this process to the cancel function of its context. The
	// watchdog never takes over a live transaction; it cancels it, and the
	// executor rolls itself back unless it has passed the commit point.
	liveMu sync.Mutex
	live   map[string]context.CancelFunc

	// Trace, when non-nil, receives the duration of every protocol phase
	// of Execute (latency breakdown; see Phase).
	Trace func(txnID string, p Phase, d time.Duration)
	// DeleteRetries counts record deletions that had to be retried.
	DeleteRetries atomic.Int64

	// OnOutcome, when non-nil, receives the final outcome of every
	// transaction this process finishes: by its executor, by the
	// watchdog, or by recovery.
	OnOutcome func(txnID string, committed bool)
}

// Phase names one timed segment of Execute.
type Phase string

const (
	PhaseLockAcquire  Phase = "lock_acquire"  // dwell locks, including waiting
	PhaseBeforeImage  Phase = "before_image"  // one batched read of the targets
	PhaseRecordCreate Phase = "record_create" // PREPARED record with both images
	PhaseDocWrite     Phase = "doc_write"     // fenced document writes
	PhaseRecordDelete Phase = "record_delete" // commit point reached; record removed
	PhaseRelease      Phase = "release"       // lock release
)

// Phases lists the phases of a committed transaction in order.
var Phases = []Phase{PhaseLockAcquire, PhaseBeforeImage, PhaseRecordCreate, PhaseDocWrite, PhaseRecordDelete, PhaseRelease}

// New returns a Manager over s with default options. Call Start before
// Execute.
func New(s store.Store) *Manager { return NewWith(s, Options{}) }

// NewWith returns a Manager over s. Call Start before Execute.
func NewWith(s store.Store, o Options) *Manager {
	if o.LockShards <= 0 {
		o.LockShards = lock.DefaultShards
	}
	m := &Manager{
		store: s,
		b:     store.AsBatcher(s),
		locks: lock.NewSharded(o.LockShards),
		owns:  o.Owns,
		rw:    o.RecoveryWorkers,
		now:   time.Now,
		live:  map[string]context.CancelFunc{},
	}
	m.w = m.b
	if o.GroupCommit {
		if o.Flushers <= 0 {
			o.Flushers = 1
		}
		if o.MaxBatchOps <= 0 {
			o.MaxBatchOps = 512
		}
		m.gc = newCommitter(m.b, o.Flushers, o.MaxBatchOps)
		m.w = m.gc
	}
	return m
}

// Start runs recovery and then lets Execute accept transactions. A
// restarted manager must call it before serving, so that no new
// transaction can lock a document an unfinished one still owns.
func (m *Manager) Start(ctx context.Context) error {
	if err := m.Recover(ctx); err != nil {
		return err
	}
	m.ready.Store(true)
	return nil
}

// BatchStats returns the engine requests and waves sent by group commit
// (zero without group commit).
func (m *Manager) BatchStats() (requests, waves int64) {
	if m.gc == nil {
		return 0, 0
	}
	return m.gc.Requests.Load(), m.gc.Waves.Load()
}

// cancelLive cancels the executor of txnID if it is running in this
// process and reports whether it was.
func (m *Manager) cancelLive(txnID string) bool {
	m.liveMu.Lock()
	defer m.liveMu.Unlock()
	cancel, ok := m.live[txnID]
	if ok {
		cancel()
	}
	return ok
}

func (m *Manager) trace(id string, p Phase, t0 time.Time) {
	if m.Trace != nil {
		m.Trace(id, p, time.Since(t0))
	}
}

func (m *Manager) outcome(id string, committed bool) {
	if m.OnOutcome != nil {
		m.OnOutcome(id, committed)
	}
}

// Locks exposes the lock manager (used by recovery and tests).
func (m *Manager) Locks() *lock.Manager { return m.locks }

// SetClock overrides the time source (tests).
func (m *Manager) SetClock(now func() time.Time) { m.now = now }

func targets(ops []Op) []store.DocRef {
	seen := map[string]bool{}
	var out []store.DocRef
	for _, op := range ops {
		if !seen[op.Ref.Key()] {
			seen[op.Ref.Key()] = true
			out = append(out, op.Ref)
		}
	}
	return out
}

func keysOf(refs []store.DocRef) []string {
	out := make([]string, len(refs))
	for i, r := range refs {
		out[i] = r.Key()
	}
	return out
}

// apply sends one wave and returns the per-op errors joined, or the error
// of the request as a whole.
func (m *Manager) apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error) {
	res, err := m.w.Apply(ctx, ops)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// putRecord replaces the record conditionally on its last known version.
func (m *Manager) putRecord(ctx context.Context, meta *store.TxnMeta, s store.TxnState) error {
	prev, prevAt := meta.State, meta.UpdatedAt
	meta.State = s
	meta.UpdatedAt = m.now()
	res, err := m.apply(ctx, []store.WriteOp{{Kind: store.OpPutMetaIf, Meta: meta, Ver: meta.Ver}})
	if err == nil {
		err = res[0].Err
	}
	if err != nil {
		meta.State, meta.UpdatedAt = prev, prevAt
		return fmt.Errorf("txn %s: record %s: %w", meta.TxnID, s, err)
	}
	meta.Ver = res[0].Ver
	return nil
}

// deleteRecord deletes the record and retries until the engine
// acknowledges it. Deleting a missing record succeeds, so a retry after an
// acknowledgment that was lost is harmless. It never gives up: while the
// record may exist, the locks must stay held.
func (m *Manager) deleteRecord(ctx context.Context, meta *store.TxnMeta) {
	ctx = context.WithoutCancel(ctx)
	wait := 10 * time.Millisecond
	for {
		res, err := m.apply(ctx, []store.WriteOp{{Kind: store.OpDeleteMeta, Meta: meta}})
		if err == nil {
			err = res[0].Err
		}
		if err == nil {
			return
		}
		m.DeleteRetries.Add(1)
		time.Sleep(wait)
		if wait < time.Second {
			wait *= 2
		}
	}
}

// abortRecord overwrites the record with an ABORTED tombstone and retries
// until the engine acknowledges it.
func (m *Manager) abortRecord(ctx context.Context, meta *store.TxnMeta) {
	ctx = context.WithoutCancel(ctx)
	tomb := store.TxnMeta{TxnID: meta.TxnID, State: store.StateAborted, Targets: meta.Targets,
		CreatedAt: meta.CreatedAt, UpdatedAt: m.now()}
	wait := 10 * time.Millisecond
	for {
		res, err := m.apply(ctx, []store.WriteOp{{Kind: store.OpPutMeta, Meta: &tomb}})
		if err == nil {
			err = res[0].Err
		}
		if err == nil {
			return
		}
		m.DeleteRetries.Add(1)
		time.Sleep(wait)
		if wait < time.Second {
			wait *= 2
		}
	}
}

// Execute runs one transaction. It returns nil once the transaction has
// committed. An error means the transaction rolled back, or that its
// outcome is left to the watchdog; OnOutcome reports the final outcome
// either way.
func (m *Manager) Execute(ctx context.Context, t Txn) error {
	if !m.ready.Load() {
		return ErrNotReady
	}
	if t.ID == "" {
		return errors.New("txn: empty transaction ID")
	}
	refs := targets(t.Ops)
	if m.owns != nil {
		for _, r := range refs {
			if !m.owns(r) {
				return fmt.Errorf("txn %s: %s: %w", t.ID, r.Key(), ErrOutsidePartition)
			}
		}
	}
	keys := keysOf(refs)

	ctx, cancel := context.WithCancel(ctx)
	m.liveMu.Lock()
	if _, dup := m.live[t.ID]; dup {
		m.liveMu.Unlock()
		cancel()
		return fmt.Errorf("txn %s: already running", t.ID)
	}
	m.live[t.ID] = cancel
	m.liveMu.Unlock()
	defer func() {
		m.liveMu.Lock()
		delete(m.live, t.ID)
		m.liveMu.Unlock()
		cancel()
	}()

	// 1. Dwell locks.
	t0 := time.Now()
	if err := m.locks.Acquire(ctx, t.ID, keys); err != nil {
		m.outcome(t.ID, false)
		return fmt.Errorf("txn %s: locks: %w", t.ID, err)
	}
	m.trace(t.ID, PhaseLockAcquire, t0)

	// 2. Before-images and versions, one request.
	t0 = time.Now()
	docs, vers, err := m.b.GetDocs(ctx, refs)
	if err != nil {
		m.locks.Release(t.ID, keys)
		m.outcome(t.ID, false)
		return fmt.Errorf("txn %s: read: %w", t.ID, err)
	}
	m.trace(t.ID, PhaseBeforeImage, t0)
	meta := store.TxnMeta{
		TxnID:       t.ID,
		Targets:     refs,
		State:       store.StatePrepared,
		OriginalDoc: map[string]store.Doc{},
		UpdatedDoc:  map[string]store.Doc{},
	}
	versions := map[string]store.Version{}
	for i, r := range refs {
		meta.OriginalDoc[r.Key()] = docs[i]
		versions[r.Key()] = vers[i]
	}

	// 3. After-images.
	if t.Compute != nil {
		in := make(map[string]store.Doc, len(meta.OriginalDoc))
		for k, d := range meta.OriginalDoc {
			in[k] = copyDoc(d)
		}
		upd, err := t.Compute(in)
		if err != nil {
			m.locks.Release(t.ID, keys)
			m.outcome(t.ID, false)
			return fmt.Errorf("txn %s: compute: %w", t.ID, err)
		}
		meta.UpdatedDoc = upd
	} else {
		for _, op := range t.Ops {
			meta.UpdatedDoc[op.Ref.Key()] = op.Doc
		}
	}

	// 4. PREPARED record with both images.
	t0 = time.Now()
	meta.CreatedAt = m.now()
	meta.UpdatedAt = meta.CreatedAt
	// The executor waits for the engine's answer to the create even if its
	// context ends, so that a cancellation never leaves a create in flight.
	res, err := m.apply(context.WithoutCancel(ctx), []store.WriteOp{{Kind: store.OpCreateMeta, Meta: &meta}})
	if err == nil {
		err = res[0].Err
	}
	m.trace(t.ID, PhaseRecordCreate, t0)
	if err != nil {
		// The record may exist although the create failed (a transport
		// error after the engine applied it), and the create may still be
		// in flight. No document has been written, so the transaction
		// aborts. The record is overwritten with an ABORTED tombstone
		// rather than deleted, so that a delayed create of it fails; the
		// locks are released only once the tombstone is acknowledged.
		m.abortRecord(ctx, &meta)
		m.locks.Release(t.ID, keys)
		m.outcome(t.ID, false)
		return fmt.Errorf("txn %s: create record: %w", t.ID, err)
	}
	meta.Ver = res[0].Ver

	// 5. Fenced document writes, one wave.
	t0 = time.Now()
	ops := make([]store.WriteOp, 0, len(refs))
	for _, r := range refs {
		if want := meta.UpdatedDoc[r.Key()]; want == nil {
			ops = append(ops, store.WriteOp{Kind: store.OpDeleteDocIf, Ref: r, Ver: versions[r.Key()]})
		} else {
			ops = append(ops, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: want, Ver: versions[r.Key()]})
		}
	}
	res, err = m.apply(ctx, ops)
	if err == nil {
		for i := range res {
			if res[i].Err != nil {
				err = fmt.Errorf("write %s: %w", refs[i].Key(), res[i].Err)
				break
			}
		}
	}
	if err != nil {
		return m.rollback(ctx, &meta, err)
	}
	m.trace(t.ID, PhaseDocWrite, t0)

	// 6. Commit point: every write is acknowledged. The outcome is commit
	// from here on; the record is deleted however long that takes.
	t0 = time.Now()
	m.deleteRecord(ctx, &meta)
	m.trace(t.ID, PhaseRecordDelete, t0)

	// 7. Release.
	t0 = time.Now()
	m.locks.Release(t.ID, keys)
	m.trace(t.ID, PhaseRelease, t0)
	m.outcome(t.ID, true)
	return nil
}

func copyDoc(d store.Doc) store.Doc {
	if d == nil {
		return nil
	}
	c := store.Doc{}
	for f, v := range d {
		c[f] = v
	}
	return c
}

// rollback records ROLLING-BACK, restores every before-image, deletes the
// record, and releases the locks. If ROLLING-BACK cannot be recorded, it
// stops with the locks held and leaves the record to the watchdog.
func (m *Manager) rollback(ctx context.Context, meta *store.TxnMeta, cause error) error {
	ctx = context.WithoutCancel(ctx)
	if meta.State != store.StateRollingBack {
		if err := m.putRecord(ctx, meta, store.StateRollingBack); err != nil {
			// An uncertain earlier write may have advanced the record:
			// read it and continue only if it is still ours to roll back.
			cur, gerr := m.store.GetMeta(ctx, meta.TxnID)
			switch {
			case gerr == nil && cur.State == store.StateRollingBack:
				*meta = cur
			case gerr == nil && cur.State == store.StatePrepared:
				*meta = cur
				if err := m.putRecord(ctx, meta, store.StateRollingBack); err != nil {
					return errors.Join(cause, err)
				}
			default:
				return errors.Join(cause, err, gerr)
			}
		}
	}
	if err := m.restoreOriginals(ctx, meta); err != nil {
		return errors.Join(cause, err)
	}
	m.deleteRecord(ctx, meta)
	m.locks.Release(meta.TxnID, keysOf(meta.Targets))
	m.outcome(meta.TxnID, false)
	if cause != nil {
		return fmt.Errorf("txn %s rolled back: %w", meta.TxnID, cause)
	}
	return nil
}

// restoreOriginals reapplies the before-images while the transaction holds
// every lock. Each restore is a conditional write on the version just read,
// issued even when the content already equals the before-image: the write
// advances the version, so a delayed write of this transaction, fenced on
// an older version, is rejected whenever it reaches the engine. A conflict
// means such a write landed between the read and the restore; read again
// and restore again.
func (m *Manager) restoreOriginals(ctx context.Context, meta *store.TxnMeta) error {
	todo := append([]store.DocRef(nil), meta.Targets...)
	for len(todo) > 0 {
		docs, vers, err := m.b.GetDocs(ctx, todo)
		if err != nil {
			return fmt.Errorf("restore: read: %w", err)
		}
		var ops []store.WriteOp
		var refs []store.DocRef
		for i, r := range todo {
			orig := meta.OriginalDoc[r.Key()]
			if orig == nil { // did not exist before: compensate by delete
				if docs[i] == nil {
					if vers[i].Exists() {
						continue // already a tombstone (Elasticsearch)
					}
					// Still absent: fence it, so a delayed create stays
					// invisible or fails (store.OpFence).
					ops = append(ops, store.WriteOp{Kind: store.OpFence, Ref: r})
					refs = append(refs, r)
					continue
				}
				ops = append(ops, store.WriteOp{Kind: store.OpDeleteDocIf, Ref: r, Ver: vers[i]})
			} else {
				ops = append(ops, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: orig, Ver: vers[i]})
			}
			refs = append(refs, r)
		}
		if len(ops) == 0 {
			return nil
		}
		res, err := m.apply(ctx, ops)
		if err != nil {
			return fmt.Errorf("restore: %w", err)
		}
		todo = todo[:0]
		for i := range res {
			switch {
			case res[i].Err == nil:
			case errors.Is(res[i].Err, store.ErrVersionConflict):
				todo = append(todo, refs[i])
			default:
				return fmt.Errorf("restore %s: %w", refs[i].Key(), res[i].Err)
			}
		}
	}
	return nil
}

// redo writes every after-image that is not in place yet, converging by
// content, so it can be repeated after any crash.
func (m *Manager) redo(ctx context.Context, meta *store.TxnMeta) error {
	for {
		docs, vers, err := m.b.GetDocs(ctx, meta.Targets)
		if err != nil {
			return fmt.Errorf("redo: read: %w", err)
		}
		var ops []store.WriteOp
		var refs []store.DocRef
		for i, r := range meta.Targets {
			want := meta.UpdatedDoc[r.Key()]
			if want == nil {
				if docs[i] == nil { // absent, or an Elasticsearch tombstone
					continue
				}
				ops = append(ops, store.WriteOp{Kind: store.OpDeleteDocIf, Ref: r, Ver: vers[i]})
			} else {
				if reflect.DeepEqual(normalize(docs[i]), normalize(want)) {
					continue
				}
				ops = append(ops, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: want, Ver: vers[i]})
			}
			refs = append(refs, r)
		}
		if len(ops) == 0 {
			return nil
		}
		res, err := m.apply(ctx, ops)
		if err != nil {
			return fmt.Errorf("redo: %w", err)
		}
		retry := false
		for i := range res {
			if res[i].Err != nil {
				if errors.Is(res[i].Err, store.ErrVersionConflict) {
					retry = true
					continue
				}
				return fmt.Errorf("redo %s: %w", refs[i].Key(), res[i].Err)
			}
		}
		if !retry {
			return nil
		}
	}
}

// normalize maps numbers to float64 so that a document read back from JSON
// compares equal to the image it was written from.
func normalize(d store.Doc) store.Doc {
	if d == nil {
		return nil
	}
	return store.Doc(normValue(map[string]any(d)).(map[string]any))
}

func normValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		o := make(map[string]any, len(x))
		for k, e := range x {
			o[k] = normValue(e)
		}
		return o
	case store.Doc:
		return normValue(map[string]any(x))
	case []any:
		o := make([]any, len(x))
		for i, e := range x {
			o[i] = normValue(e)
		}
		return o
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case float32:
		return float64(x)
	}
	return v
}

// Read executes a read-only transaction under dwell locks, so the returned
// snapshot is atomic with respect to concurrent transactions. No record is
// written: a read-only transaction has nothing to redo or roll back.
func (m *Manager) Read(ctx context.Context, txnID string, refs []store.DocRef) (map[string]store.Doc, error) {
	if !m.ready.Load() {
		return nil, ErrNotReady
	}
	keys := keysOf(refs)
	if err := m.locks.Acquire(ctx, txnID, keys); err != nil {
		return nil, err
	}
	defer m.locks.Release(txnID, keys)
	docs, _, err := m.b.GetDocs(ctx, refs)
	if err != nil {
		return nil, err
	}
	out := map[string]store.Doc{}
	for i, r := range refs {
		out[r.Key()] = docs[i]
	}
	return out, nil
}

// Result carries the outcome of an asynchronously submitted transaction.
type Result struct {
	TxnID string
	Err   error
}

// Submit runs Execute in its own goroutine and delivers the outcome on the
// returned channel.
func (m *Manager) Submit(ctx context.Context, t Txn) <-chan Result {
	out := make(chan Result, 1)
	go func() {
		out <- Result{TxnID: t.ID, Err: m.Execute(ctx, t)}
	}()
	return out
}
