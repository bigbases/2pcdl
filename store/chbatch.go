package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Apply runs every op with one version read and one INSERT per table. The
// key mutexes of all ops are held, in ascending stripe order, from the
// version read to the end of the inserts, so the read-compare-insert of a
// batch is serialized against every other live request on the same keys,
// exactly as for a single conditional write.
func (c *CHStore) Apply(ctx context.Context, ops []WriteOp) ([]WriteResult, error) {
	res := make([]WriteResult, len(ops))
	byTable := map[string][]int{}
	var stripes []int
	seen := map[int]bool{}
	for i, op := range ops {
		ref := c.opRef(op)
		byTable[ref.Index] = append(byTable[ref.Index], i)
		s := c.stripe(ref.Index, ref.ID)
		if !seen[s] {
			seen[s] = true
			stripes = append(stripes, s)
		}
	}
	sort.Ints(stripes)
	for _, s := range stripes {
		c.keyMu[s].Lock()
	}
	defer func() {
		for j := len(stripes) - 1; j >= 0; j-- {
			c.keyMu[stripes[j]].Unlock()
		}
	}()
	tables := make([]string, 0, len(byTable))
	for t := range byTable {
		tables = append(tables, t)
	}
	sort.Strings(tables)
	for _, table := range tables {
		idx := byTable[table]
		ids := make([]string, len(idx))
		for j, i := range idx {
			ids[j] = c.opRef(ops[i]).ID
		}
		cur, err := c.readRows(ctx, table, ids)
		if err != nil {
			return nil, err
		}
		var rows bytes.Buffer
		var inserted []int
		for _, i := range idx {
			op := ops[i]
			ref := c.opRef(op)
			row := cur[ref.ID]
			exists := row != nil && row.Deleted == 0
			var prev uint64
			if row != nil {
				prev = row.Version
			}
			var doc Doc
			deleted := uint8(0)
			switch op.Kind {
			case OpCreateMeta:
				if exists {
					res[i].Err = ErrVersionConflict
					continue
				}
				doc = toDoc(op.Meta)
			case OpPutMetaIf, OpPutDocIf:
				if op.Ver.Exists() != exists || (exists && int64(row.Version) != op.Ver.SeqNo) {
					res[i].Err = ErrVersionConflict
					continue
				}
				doc = op.Doc
				if op.Kind == OpPutMetaIf {
					doc = toDoc(op.Meta)
				}
			case OpPutMeta:
				doc = toDoc(op.Meta)
			case OpDeleteMeta:
				if !exists {
					continue // idempotent
				}
				deleted = 1
			case OpDeleteDocIf:
				if !exists || !op.Ver.Exists() || int64(row.Version) != op.Ver.SeqNo {
					res[i].Err = ErrVersionConflict
					continue
				}
				deleted = 1
			case OpPutDoc:
				doc = op.Doc
			case OpFence:
				if exists {
					continue // visible: an ordinary write fences it
				}
				deleted = 1
			default:
				return nil, fmt.Errorf("ch: unknown op kind %d", op.Kind)
			}
			body := []byte("null")
			if deleted == 0 {
				if body, err = json.Marshal(doc); err != nil {
					return nil, err
				}
			}
			next := c.nextVersion(prev)
			b, _ := json.Marshal(chRow{ID: ref.ID, Doc: string(body), Version: next, Deleted: deleted})
			if len(b) > chMaxRowBytes {
				res[i].Err = ErrRowTooLarge
				continue
			}
			rows.Write(b)
			rows.WriteByte('\n')
			res[i].Ver = Version{SeqNo: int64(next), PrimaryTerm: 1}
			inserted = append(inserted, i)
			// A later op on the same key in this batch sees this row.
			cur[ref.ID] = &chRow{ID: ref.ID, Version: next, Deleted: deleted}
		}
		if len(inserted) == 0 {
			continue
		}
		tbl, err := c.ensureDocTable(ctx, table)
		if err != nil {
			return nil, err
		}
		payload := rows.Bytes()
		insert := func(ictx context.Context) error {
			_, err := c.exec(ictx, "INSERT INTO "+tbl+" FORMAT JSONEachRow", nil, payload)
			return err
		}
		if c.InsertHook != nil {
			err = c.InsertHook(ctx, c.opRef(ops[inserted[0]]), insert)
		} else {
			err = insert(ctx)
		}
		if err != nil {
			// The INSERT failed as a whole: the outcome of its rows is
			// unknown to the caller.
			for _, i := range inserted {
				res[i] = WriteResult{Err: fmt.Errorf("ch: insert into %s: %w", table, err)}
			}
		}
	}
	return res, nil
}

func (c *CHStore) opRef(op WriteOp) DocRef {
	switch op.Kind {
	case OpCreateMeta, OpPutMetaIf, OpPutMeta, OpDeleteMeta:
		return c.metaRef(op.Meta.TxnID)
	}
	return op.Ref
}

func (c *CHStore) stripe(index, id string) int {
	h := uint32(2166136261)
	for _, b := range []byte(index + "/" + id) {
		h = (h ^ uint32(b)) * 16777619
	}
	return int(h % uint32(len(c.keyMu)))
}

// readRows returns the current (FINAL) rows of ids in one query.
func (c *CHStore) readRows(ctx context.Context, table string, ids []string) (map[string]*chRow, error) {
	tbl, err := c.ensureDocTable(ctx, table)
	if err != nil {
		return nil, err
	}
	lit := make([]string, len(ids))
	for i, id := range ids {
		lit[i] = "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(id) + "'"
	}
	data, err := c.exec(ctx,
		"SELECT id, doc, version, deleted FROM "+tbl+" FINAL WHERE id IN {ids:Array(String)} FORMAT JSONEachRow",
		map[string]string{"ids": "[" + strings.Join(lit, ",") + "]"}, nil)
	if err != nil {
		return nil, err
	}
	out := map[string]*chRow{}
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var r chRow
		if err := json.Unmarshal(line, &r); err != nil {
			return nil, err
		}
		out[r.ID] = &r
	}
	return out, sc.Err()
}

// GetDocs reads refs with one query per table.
func (c *CHStore) GetDocs(ctx context.Context, refs []DocRef) ([]Doc, []Version, error) {
	docs := make([]Doc, len(refs))
	vers := make([]Version, len(refs))
	byTable := map[string][]int{}
	for i, r := range refs {
		byTable[r.Index] = append(byTable[r.Index], i)
	}
	for table, idx := range byTable {
		ids := make([]string, len(idx))
		for j, i := range idx {
			ids[j] = refs[i].ID
		}
		rows, err := c.readRows(ctx, table, ids)
		if err != nil {
			return nil, nil, err
		}
		for _, i := range idx {
			r := rows[refs[i].ID]
			if r == nil || r.Deleted == 1 {
				continue
			}
			if err := json.Unmarshal([]byte(r.Doc), &docs[i]); err != nil {
				return nil, nil, err
			}
			vers[i] = Version{SeqNo: int64(r.Version), PrimaryTerm: 1}
		}
	}
	return docs, vers, nil
}

var _ Batcher = (*CHStore)(nil)
