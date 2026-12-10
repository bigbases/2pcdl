package txn

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bigbases/2pcdl/store"
)

// Recover drives every unfinished transaction found in the engine to an
// outcome. Finished transactions have their records deleted, so ListMeta
// returns exactly the unfinished set. Every action is idempotent, so a
// crash during recovery reduces to running it again:
//   - re-owning a lock by the same transaction is a no-op,
//   - redo converges by content,
//   - restore rewrites whole before-images,
//   - release is owner-validated, and deleting a missing record succeeds.
func (m *Manager) Recover(ctx context.Context) error {
	trxs, err := m.store.ListMeta(ctx)
	if err != nil {
		return fmt.Errorf("recover: list records: %w", err)
	}
	// Records whose targets are disjoint are recovered in parallel. The
	// records of transactions that held their locks are disjoint (dwell
	// locks); a record that shares a target with one already scheduled in
	// this round waits for the next round, so two records of one document
	// are never recovered at once.
	workers := m.rw
	if workers <= 0 {
		workers = 16
	}
	var (
		mu   sync.Mutex
		errs []error
	)
	rest := trxs
	for len(rest) > 0 {
		var round, later []store.TxnMeta
		taken := map[string]bool{}
		for _, meta := range rest {
			clash := false
			for _, r := range meta.Targets {
				if taken[r.Key()] {
					clash = true
					break
				}
			}
			if clash {
				later = append(later, meta)
				continue
			}
			for _, r := range meta.Targets {
				taken[r.Key()] = true
			}
			round = append(round, meta)
		}
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		for i := range round {
			meta := round[i]
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() { <-sem; wg.Done() }()
				if err := m.recoverOne(ctx, &meta); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		rest = later
	}
	return errors.Join(errs...)
}

func (m *Manager) recoverOne(ctx context.Context, meta *store.TxnMeta) error {
	keys := keysOf(meta.Targets)
	switch meta.State {
	case store.StatePrepared:
		// Both images are stored and some writes may have landed: redo
		// the after-images, then the outcome is commit.
		m.locks.Restore(meta.TxnID, keys)
		if err := m.redo(ctx, meta); err != nil {
			return fmt.Errorf("recover txn %s: %w", meta.TxnID, err)
		}
		m.deleteRecord(ctx, meta)
		m.locks.Release(meta.TxnID, keys)
		m.outcome(meta.TxnID, true)
		return nil
	case store.StateRollingBack:
		m.locks.Restore(meta.TxnID, keys)
		return m.rollback(ctx, meta, nil)
	case store.StateAborted:
		// A tombstone: nothing to do but remove it. Under A3 no request of
		// the predecessor is still in flight, so no delayed create can
		// arrive after it is gone.
		return m.store.DeleteMeta(ctx, meta.TxnID)
	default:
		return fmt.Errorf("recover txn %s: unknown state %q", meta.TxnID, meta.State)
	}
}

// Watchdog finds stalled transactions: those whose record has not changed
// for Timeout. A stalled transaction whose executor still runs in this
// process is cancelled, and the executor rolls back unless it has passed
// the commit point. One without a live executor is rolled back by the
// watchdog. The record changes only when it is created and when rollback
// starts, so Timeout is a threshold on the record's age since its last
// change, checked every Poll; it bounds neither completion nor lock
// release, and it must exceed the longest legitimate time from record
// creation to the end of a transaction.
type Watchdog struct {
	Manager *Manager
	Timeout time.Duration
	Poll    time.Duration

	// AbortedTTL is how long an ABORTED tombstone is kept before the
	// watchdog deletes it (default 10 x Timeout). It must exceed the
	// longest time a request can be delayed in flight.
	AbortedTTL time.Duration

	// CompactEvery, when > 0, periodically calls store.MetaCompactor.CompactMeta
	// with AbortedTTL to reclaim expired deletion rows in engines such as ClickHouse.
	CompactEvery time.Duration
	lastCompact  time.Time

	// Cancelled, TakenOver, and CompactedRows count the watchdog's actions.
	Cancelled, TakenOver, CompactedRows atomic.Int64
}

// Run scans until ctx is done.
func (w *Watchdog) Run(ctx context.Context) {
	ticker := time.NewTicker(w.Poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = w.Sweep(ctx)
		}
	}
}

// Sweep performs one scan.
func (w *Watchdog) Sweep(ctx context.Context) error {
	m := w.Manager
	trxs, err := m.store.ListMeta(ctx)
	if err != nil {
		return err
	}
	now := m.now()
	var errs []error
	ttl := w.AbortedTTL
	if ttl <= 0 {
		ttl = 10 * w.Timeout
	}
	if w.CompactEvery > 0 {
		if mc, ok := m.store.(store.MetaCompactor); ok && (w.lastCompact.IsZero() || now.Sub(w.lastCompact) >= w.CompactEvery) {
			w.lastCompact = now
			if n, cerr := mc.CompactMeta(ctx, ttl, 1); cerr == nil && n > 0 {
				w.CompactedRows.Add(n)
			} else if cerr != nil {
				errs = append(errs, cerr)
			}
		}
	}
	for _, meta := range trxs {
		meta := meta
		if meta.State == store.StateAborted {
			if now.Sub(meta.UpdatedAt) >= ttl {
				if err := m.store.DeleteMeta(ctx, meta.TxnID); err != nil {
					errs = append(errs, err)
				}
			}
			continue
		}
		if now.Sub(meta.UpdatedAt) < w.Timeout {
			continue
		}
		if m.cancelLive(meta.TxnID) {
			w.Cancelled.Add(1)
			continue
		}
		// No live executor. Claim the record first, whatever its state:
		// the conditional write fails if the record changed or vanished
		// since the scan, for example because its executor finished its
		// commit or its rollback in between. A ROLLING-BACK record is
		// claimed too: the listing may be older than the executor's
		// rollback, and without the claim the watchdog would restamp locks
		// that a later transaction now holds. A record that is still there
		// with no live executor belongs to an executor that stopped with
		// its locks held, so the locks are still this transaction's, and
		// stamping them steals nothing.
		if err := m.putRecord(ctx, &meta, store.StateRollingBack); err != nil {
			continue
		}
		w.TakenOver.Add(1)
		m.locks.Restore(meta.TxnID, keysOf(meta.Targets))
		if err := m.rollback(ctx, &meta, nil); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
