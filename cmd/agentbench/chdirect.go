package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/bigbases/2pcdl/store"
)

// chDirect writes documents to ClickHouse the way an application without
// the 2PCDL adapter would: one INSERT per table, each row versioned by the
// wall clock, with no version read and no key mutex. It serves the
// Unprotected baseline only (unconditional whole-document writes).
type chDirect struct {
	ch   *store.CHStore
	last atomic.Uint64
}

func (d *chDirect) version() uint64 {
	for {
		v := uint64(time.Now().UnixNano())
		l := d.last.Load()
		if v <= l {
			v = l + 1
		}
		if d.last.CompareAndSwap(l, v) {
			return v
		}
	}
}

func (d *chDirect) Apply(ctx context.Context, ops []store.WriteOp) ([]store.WriteResult, error) {
	res := make([]store.WriteResult, len(ops))
	byTable := map[string][]int{}
	for i, op := range ops {
		if op.Kind != store.OpPutDoc {
			return nil, fmt.Errorf("chDirect: only unconditional document writes")
		}
		byTable[op.Ref.Index] = append(byTable[op.Ref.Index], i)
	}
	tables := make([]string, 0, len(byTable))
	for t := range byTable {
		tables = append(tables, t)
	}
	sort.Strings(tables)
	for _, t := range tables {
		tbl, err := d.ch.Ident(t)
		if err != nil {
			return nil, err
		}
		var rows bytes.Buffer
		for _, i := range byTable[t] {
			body, _ := json.Marshal(ops[i].Doc)
			v := d.version()
			b, _ := json.Marshal(map[string]any{"id": ops[i].Ref.ID, "doc": string(body), "version": v, "deleted": 0})
			rows.Write(b)
			rows.WriteByte('\n')
			res[i].Ver = store.Version{SeqNo: int64(v), PrimaryTerm: 1}
		}
		if _, err := d.ch.Exec(ctx, "INSERT INTO "+tbl+" FORMAT JSONEachRow", rows.Bytes()); err != nil {
			for _, i := range byTable[t] {
				res[i] = store.WriteResult{Err: err}
			}
		}
	}
	return res, nil
}

func (d *chDirect) GetDocs(ctx context.Context, refs []store.DocRef) ([]store.Doc, []store.Version, error) {
	return d.ch.GetDocs(ctx, refs)
}
