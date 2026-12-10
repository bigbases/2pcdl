package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"time"

	"github.com/bigbases/2pcdl/internal/workload"
	"github.com/bigbases/2pcdl/store"
)

// A client-coordinated transaction protocol in the style of Cherry Garcia
// (Dey et al.), on Elasticsearch alone. There is no transaction manager:
// every client runs its own transactions, using only per-document
// conditional writes.
//
//   - Each document may carry a pending write in a field "cgpend":
//     {tx, new, ts}: the transaction tx wants to replace the document's
//     application fields with new; ts is when the pending write was made.
//   - Each transaction has a status document in the index cg-status,
//     created once, create-only, as COMMITTED or ABORTED. Creating
//     COMMITTED is the commit point.
//
// A unit (one attempt):
//  1. read its documents; resolve every pending write found (below);
//  2. compute the after-images;
//  3. prepare: write every document with its current fields plus
//     cgpend{tx, new}, each conditional on the version read, in one bulk;
//     on any conflict, remove the pending writes that landed and retry;
//  4. commit: create the status COMMITTED;
//  5. roll forward: write every document's new fields without cgpend,
//     conditional on the version prepared, in one bulk.
//
// Resolving a pending write of transaction T: read T's status. COMMITTED:
// the document's value is the pending one, and the reader rolls it
// forward. ABORTED: the value is the current one, and the reader removes
// the pending write. No status: T is still running unless the pending
// write is older than the timeout, in which case the reader creates
// ABORTED for T (create-only; if COMMITTED was created first, T
// committed). A reader that meets a pending write of a running transaction
// gives up its attempt and retries.

const (
	cgStatusIndex = "cg-status"
	cgField       = "cgpend"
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

type cgClient struct {
	es      *store.ESStore
	timeout time.Duration
	// w sends every write (prepares, statuses, roll-forwards, cleanups):
	// the engine itself, or a group committer shared by all clients
	// (mode cggc), which merges the bulk writes of concurrent
	// transactions into shared requests exactly as 2PCDL's does.
	w interface {
		Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error)
	}
}

// status returns "COMMITTED", "ABORTED", or "" (no status yet).
func (c *cgClient) status(ctx context.Context, tx string) (string, error) {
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

// decide creates the status of tx if it has none and returns the status
// that holds afterwards.
func (c *cgClient) decide(ctx context.Context, tx, want string) (string, error) {
	res, err := c.w.Apply(ctx, []store.WriteOp{{Kind: store.OpPutDocIf,
		Ref: store.DocRef{Index: cgStatusIndex, ID: tx}, Doc: store.Doc{"state": want}}})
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

// read returns the application view and the current versions of refs,
// resolving every pending write it meets.
func (c *cgClient) read(ctx context.Context, refs []store.DocRef) (map[string]store.Doc, []store.Version, error) {
	for round := 0; round < 4; round++ {
		docs, vers, err := c.es.GetDocs(ctx, refs)
		if err != nil {
			return nil, nil, err
		}
		view := map[string]store.Doc{}
		var fix []store.WriteOp
		known := map[string]string{} // tx -> status, one lookup per transaction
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
				fix = append(fix, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: p.New, Ver: vers[i]})
			case "ABORTED":
				fix = append(fix, store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: app, Ver: vers[i]})
			default:
				return nil, nil, errCgBusy
			}
		}
		if len(fix) == 0 {
			return view, vers, nil
		}
		if _, err := c.w.Apply(ctx, fix); err != nil {
			return nil, nil, err
		}
		// Read again after the cleanups (conflicts mean someone else
		// cleaned up first).
	}
	return nil, nil, errCgBusy
}

// resolveView maps raw documents to their application view without
// writing, for the auditor and the final read: a pending write counts if
// its transaction committed.
func (c *cgClient) resolveView(ctx context.Context, refs []store.DocRef, docs []store.Doc) (map[string]store.Doc, error) {
	view := map[string]store.Doc{}
	cache := map[string]string{}
	for i, r := range refs {
		app, p := cgSplit(docs[i])
		view[r.Key()] = app
		if p == nil {
			continue
		}
		st, ok := cache[p.Tx]
		if !ok {
			var err error
			if st, err = c.status(ctx, p.Tx); err != nil {
				return nil, err
			}
			cache[p.Tx] = st
		}
		if st == "COMMITTED" {
			view[r.Key()] = p.New
		}
	}
	return view, nil
}

// unit runs one unit with up to maxRetry retries. crash stops the client
// after the prepare, before the commit. It reports whether the unit
// committed, and the before- and after-images of the committed attempt.
func (c *cgClient) unit(ctx context.Context, rng *rand.Rand, id string, u workload.Unit, maxRetry int, crash bool,
	retries *int64) (committed bool, before, after map[string]store.Doc, err error) {
	for attempt := 0; attempt <= maxRetry; attempt++ {
		if attempt > 0 {
			*retries++
			time.Sleep(time.Duration(1+rng.Intn(4)) * time.Millisecond)
		}
		tx := fmt.Sprintf("%s-a%d", id, attempt)
		view, vers, err := c.read(ctx, u.Refs)
		if errors.Is(err, errCgBusy) {
			continue
		}
		if err != nil {
			return false, nil, nil, err
		}
		nw, _ := u.Compute(view)
		prep := make([]store.WriteOp, len(u.Refs))
		for i, r := range u.Refs {
			prep[i] = store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: cgWith(view[r.Key()], tx, nw[r.Key()]), Ver: vers[i]}
		}
		res, err := c.w.Apply(ctx, prep)
		if err != nil {
			return false, nil, nil, err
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
			// Abort this attempt: mark it ABORTED first, so a reader
			// that meets a pending write of it resolves it, then remove
			// the pending writes that landed.
			if _, err := c.decide(ctx, tx, "ABORTED"); err != nil {
				return false, nil, nil, err
			}
			if len(undo) > 0 {
				_, _ = c.w.Apply(ctx, undo)
			}
			continue
		}
		if crash {
			return false, nil, nil, fmt.Errorf("client disconnected after prepare")
		}
		st, err := c.decide(ctx, tx, "COMMITTED")
		if err != nil {
			return false, nil, nil, err
		}
		if st != "COMMITTED" {
			// A reader timed this attempt out and aborted it first.
			continue
		}
		roll := make([]store.WriteOp, len(u.Refs))
		for i, r := range u.Refs {
			roll[i] = store.WriteOp{Kind: store.OpPutDocIf, Ref: r, Doc: nw[r.Key()], Ver: pver[i]}
		}
		_, _ = c.w.Apply(ctx, roll) // a conflict means a reader rolled it forward first
		return true, view, nw, nil
	}
	return false, nil, nil, nil // abandoned
}

// cgReset creates the status index.
func cgReset(es *store.ESStore) error {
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
