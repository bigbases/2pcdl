package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/bigbases/2pcdl/internal/benchfx"
	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

// recoveryScan measures recovery against the number of records a crashed
// manager left. It creates n PREPARED records, each over k documents of its
// own whose after-image increments rev (so every redo writes), as a
// manager that died after creating them would leave them; then it times a
// fresh manager's Start with the given number of recovery workers, and
// checks that every record is gone and every document carries its
// after-image.
func recoveryScan(ctx context.Context, eng *benchfx.Engine, refs []store.DocRef, k, n, workers int, gc bool) {
	if n*k > len(refs) {
		fatal("recscan: %d records of %d documents need more than %d documents", n, k, len(refs))
	}
	eng.UsePartition(0)
	snap, err := eng.Snapshot(ctx, refs[:n*k])
	if err != nil {
		fatal("recscan: read: %v", err)
	}
	now := time.Now()
	var ops []store.WriteOp
	want := map[string]float64{}
	for i := 0; i < n; i++ {
		meta := store.TxnMeta{TxnID: fmt.Sprintf("scan-%d", i), CreatedAt: now, UpdatedAt: now, State: store.StatePrepared,
			OriginalDoc: map[string]store.Doc{}, UpdatedDoc: map[string]store.Doc{}}
		for _, r := range refs[i*k : (i+1)*k] {
			before := snap[r.Key()]
			after := store.Doc{}
			for f, v := range before {
				after[f] = v
			}
			after["rev"] = num(before, "rev") + 1
			want[r.Key()] = num(after, "rev")
			meta.Targets = append(meta.Targets, r)
			meta.OriginalDoc[r.Key()] = before
			meta.UpdatedDoc[r.Key()] = after
		}
		ops = append(ops, store.WriteOp{Kind: store.OpCreateMeta, Meta: &meta})
	}
	for i := 0; i < len(ops); i += 200 {
		res, err := eng.B.Apply(ctx, ops[i:min(i+200, len(ops))])
		if err != nil {
			fatal("recscan: create: %v", err)
		}
		for _, r := range res {
			if r.Err != nil {
				fatal("recscan: create: %v", r.Err)
			}
		}
	}
	t0 := time.Now()
	recs, err := eng.St.ListMeta(ctx)
	if err != nil {
		fatal("recscan: list: %v", err)
	}
	listMs := float64(time.Since(t0).Microseconds()) / 1000
	m := txn.NewWith(eng.St, txn.Options{RecoveryWorkers: workers, GroupCommit: gc, Flushers: 1})
	t0 = time.Now()
	if err := m.Start(ctx); err != nil {
		fatal("recscan: recover: %v", err)
	}
	recMs := float64(time.Since(t0).Microseconds()) / 1000
	left, _ := eng.St.ListMeta(ctx)
	after, err := eng.Snapshot(ctx, refs[:n*k])
	if err != nil {
		fatal("recscan: read: %v", err)
	}
	bad := 0
	for key, rev := range want {
		if num(after[key], "rev") != rev {
			bad++
		}
	}
	out := map[string]any{"engine": eng.Name, "mode": "recscan", "records": n, "listed": len(recs), "k": k, "workers": workers, "group_commit": gc,
		"list_ms": listMs, "recover_ms": recMs, "records_left": len(left), "docs_wrong": bad, "ok": len(left) == 0 && bad == 0}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
