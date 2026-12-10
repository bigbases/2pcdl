package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/lib/pq"
)

// PGMetaStore implements Category (a) ("External coordinator / external WAL"):
// all document reads and writes go to the target engine (Elasticsearch or
// ClickHouse), while transaction records (prepare, rollback state, delete,
// recovery listing) are stored in an external PostgreSQL database with
// synchronous WAL durability (fsync=on, synchronous_commit=on).
//
// In batched group-commit execution (Apply), all record operations in the
// merged batch commit in one PostgreSQL transaction concurrently with the
// target engine's batched document writes.
type PGMetaStore struct {
	DocSt      Store
	DocB       Batcher
	DB         *sql.DB
	Table      string
	PGRequests atomic.Int64
}

// NewPGMetaStore opens a PostgreSQL connection pool and ensures the metadata
// table exists.
func NewPGMetaStore(ctx context.Context, dsn, table string, docSt Store, docB Batcher) (*PGMetaStore, error) {
	if table == "" {
		table = "pcdl_meta_p0"
	}
	if !identRe.MatchString(table) {
		return nil, fmt.Errorf("pgmeta: invalid table identifier %q", table)
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(32)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	p := &PGMetaStore{DocSt: docSt, DocB: docB, DB: db, Table: table}
	if err := p.EnsureTable(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return p, nil
}

func (p *PGMetaStore) tbl() string { return `"` + p.Table + `"` }

func (p *PGMetaStore) EnsureTable(ctx context.Context) error {
	p.PGRequests.Add(1)
	_, err := p.DB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS `+p.tbl()+` (
		txn_id TEXT PRIMARY KEY,
		ver    BIGINT NOT NULL,
		state  TEXT NOT NULL,
		blob   TEXT NOT NULL
	)`)
	return err
}

func (p *PGMetaStore) ResetMeta(ctx context.Context) error {
	if err := p.EnsureTable(ctx); err != nil {
		return err
	}
	p.PGRequests.Add(1)
	_, err := p.DB.ExecContext(ctx, `TRUNCATE TABLE `+p.tbl())
	return err
}

func (p *PGMetaStore) Close() error { return p.DB.Close() }

// Document operations delegate directly to the target engine.
func (p *PGMetaStore) GetDoc(ctx context.Context, ref DocRef) (Doc, Version, error) {
	return p.DocSt.GetDoc(ctx, ref)
}
func (p *PGMetaStore) PutDoc(ctx context.Context, ref DocRef, doc Doc) (Version, error) {
	return p.DocSt.PutDoc(ctx, ref, doc)
}
func (p *PGMetaStore) PutDocIf(ctx context.Context, ref DocRef, doc Doc, v Version) (Version, error) {
	return p.DocSt.PutDocIf(ctx, ref, doc, v)
}
func (p *PGMetaStore) DeleteDoc(ctx context.Context, ref DocRef) error {
	return p.DocSt.DeleteDoc(ctx, ref)
}
func (p *PGMetaStore) DeleteDocIf(ctx context.Context, ref DocRef, v Version) error {
	return p.DocSt.DeleteDocIf(ctx, ref, v)
}
func (p *PGMetaStore) GetDocs(ctx context.Context, refs []DocRef) ([]Doc, []Version, error) {
	return p.DocB.GetDocs(ctx, refs)
}

// Metadata operations use PostgreSQL.
func (p *PGMetaStore) PutMeta(ctx context.Context, meta TxnMeta) error {
	b, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	p.PGRequests.Add(1)
	_, err = p.DB.ExecContext(ctx,
		`INSERT INTO `+p.tbl()+` (txn_id, ver, state, blob) VALUES ($1, 1, $2, $3)
		 ON CONFLICT (txn_id) DO UPDATE SET ver = `+p.tbl()+`.ver + 1, state = EXCLUDED.state, blob = EXCLUDED.blob`,
		meta.TxnID, string(meta.State), string(b))
	return err
}

func (p *PGMetaStore) PutMetaIf(ctx context.Context, meta TxnMeta, v Version) (Version, error) {
	b, err := json.Marshal(meta)
	if err != nil {
		return Version{}, err
	}
	p.PGRequests.Add(1)
	var newVer int64
	if !v.Exists() {
		err = p.DB.QueryRowContext(ctx,
			`INSERT INTO `+p.tbl()+` (txn_id, ver, state, blob) VALUES ($1, 1, $2, $3)
			 ON CONFLICT (txn_id) DO NOTHING RETURNING ver`,
			meta.TxnID, string(meta.State), string(b)).Scan(&newVer)
	} else {
		err = p.DB.QueryRowContext(ctx,
			`UPDATE `+p.tbl()+` SET ver = ver + 1, state = $2, blob = $3
			 WHERE txn_id = $1 AND ver = $4 RETURNING ver`,
			meta.TxnID, string(meta.State), string(b), v.SeqNo).Scan(&newVer)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return Version{}, ErrVersionConflict
	}
	if err != nil {
		return Version{}, err
	}
	return Version{SeqNo: newVer, PrimaryTerm: 1}, nil
}

func (p *PGMetaStore) GetMeta(ctx context.Context, txnID string) (TxnMeta, error) {
	p.PGRequests.Add(1)
	var ver int64
	var blob string
	err := p.DB.QueryRowContext(ctx, `SELECT ver, blob FROM `+p.tbl()+` WHERE txn_id = $1`, txnID).Scan(&ver, &blob)
	if errors.Is(err, sql.ErrNoRows) {
		return TxnMeta{}, ErrNotFound
	}
	if err != nil {
		return TxnMeta{}, err
	}
	var m TxnMeta
	if err := json.Unmarshal([]byte(blob), &m); err != nil {
		return TxnMeta{}, err
	}
	m.Ver = Version{SeqNo: ver, PrimaryTerm: 1}
	return m, nil
}

func (p *PGMetaStore) ListMeta(ctx context.Context) ([]TxnMeta, error) {
	p.PGRequests.Add(1)
	rows, err := p.DB.QueryContext(ctx, `SELECT ver, blob FROM `+p.tbl())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TxnMeta
	for rows.Next() {
		var ver int64
		var blob string
		if err := rows.Scan(&ver, &blob); err != nil {
			return nil, err
		}
		var m TxnMeta
		if err := json.Unmarshal([]byte(blob), &m); err != nil {
			return nil, err
		}
		m.Ver = Version{SeqNo: ver, PrimaryTerm: 1}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (p *PGMetaStore) DeleteMeta(ctx context.Context, txnID string) error {
	p.PGRequests.Add(1)
	_, err := p.DB.ExecContext(ctx, `DELETE FROM `+p.tbl()+` WHERE txn_id = $1`, txnID)
	return err
}

func (p *PGMetaStore) Apply(ctx context.Context, ops []WriteOp) ([]WriteResult, error) {
	res := make([]WriteResult, len(ops))
	var metaIdx, docIdx []int
	var docOps []WriteOp
	for i, op := range ops {
		switch op.Kind {
		case OpCreateMeta, OpPutMetaIf, OpPutMeta, OpDeleteMeta:
			metaIdx = append(metaIdx, i)
		default:
			docIdx = append(docIdx, i)
			docOps = append(docOps, op)
		}
	}

	var (
		wg               sync.WaitGroup
		metaErr, docErr  error
		docRes           []WriteResult
		metaLocalResults = make([]WriteResult, len(metaIdx))
	)
	if len(metaIdx) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.PGRequests.Add(1)
			tx, err := p.DB.BeginTx(ctx, nil)
			if err != nil {
				metaErr = err
				return
			}
			// Check whether all record operations in this wave touch distinct txn_ids
			// (always true in 2PCDL because a transaction's rounds are sequential).
			seen := make(map[string]bool, len(metaIdx))
			distinct := true
			for _, idx := range metaIdx {
				op := ops[idx]
				id := op.Meta.TxnID
				if id == "" {
					id = op.Ref.ID
				}
				if seen[id] {
					distinct = false
					break
				}
				seen[id] = true
			}
			if distinct {
				if err := p.applyMetaBatched(ctx, tx, ops, metaIdx, metaLocalResults); err != nil {
					_ = tx.Rollback()
					metaErr = err
					return
				}
			} else {
				if err := p.applyMetaSequential(ctx, tx, ops, metaIdx, metaLocalResults); err != nil {
					_ = tx.Rollback()
					metaErr = err
					return
				}
			}
			if err := tx.Commit(); err != nil {
				metaErr = err
				return
			}
		}()
	}
	if len(docIdx) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			docRes, docErr = p.DocB.Apply(ctx, docOps)
		}()
	}
	wg.Wait()
	if metaErr != nil {
		return nil, metaErr
	}
	if docErr != nil {
		return nil, docErr
	}
	for j, idx := range metaIdx {
		res[idx] = metaLocalResults[j]
	}
	for j, idx := range docIdx {
		res[idx] = docRes[j]
	}
	return res, nil
}

// applyMetaBatched executes all record operations of a group-commit wave using
// at most one multi-row UNNEST/ANY statement per operation kind inside tx,
// avoiding O(batch) network round trips when F=1.
func (p *PGMetaStore) applyMetaBatched(ctx context.Context, tx *sql.Tx, ops []WriteOp, metaIdx []int, out []WriteResult) error {
	var (
		cIDs, cStates, cBlobs []string
		cPos                  []int

		uIDs, uStates, uBlobs []string
		uVers                 []int64
		uPos                  []int

		pIDs, pStates, pBlobs []string
		pPos                  []int

		dIDs []string
	)
	for j, idx := range metaIdx {
		op := ops[idx]
		switch op.Kind {
		case OpCreateMeta, OpPutMetaIf:
			b, err := json.Marshal(op.Meta)
			if err != nil {
				return err
			}
			if op.Kind == OpCreateMeta || !op.Ver.Exists() {
				cIDs = append(cIDs, op.Meta.TxnID)
				cStates = append(cStates, string(op.Meta.State))
				cBlobs = append(cBlobs, string(b))
				cPos = append(cPos, j)
			} else {
				uIDs = append(uIDs, op.Meta.TxnID)
				uStates = append(uStates, string(op.Meta.State))
				uBlobs = append(uBlobs, string(b))
				uVers = append(uVers, op.Ver.SeqNo)
				uPos = append(uPos, j)
			}
		case OpPutMeta:
			b, err := json.Marshal(op.Meta)
			if err != nil {
				return err
			}
			pIDs = append(pIDs, op.Meta.TxnID)
			pStates = append(pStates, string(op.Meta.State))
			pBlobs = append(pBlobs, string(b))
			pPos = append(pPos, j)
		case OpDeleteMeta:
			id := op.Meta.TxnID
			if id == "" {
				id = op.Ref.ID
			}
			dIDs = append(dIDs, id)
		}
	}

	if len(cIDs) > 0 {
		posByID := make(map[string]int, len(cIDs))
		for k, id := range cIDs {
			posByID[id] = cPos[k]
			out[cPos[k]] = WriteResult{Err: ErrVersionConflict}
		}
		rows, err := tx.QueryContext(ctx,
			`INSERT INTO `+p.tbl()+` (txn_id, ver, state, blob)
			 SELECT u.id, 1, u.st, u.bl
			 FROM UNNEST($1::text[], $2::text[], $3::text[]) AS u(id, st, bl)
			 ON CONFLICT (txn_id) DO NOTHING
			 RETURNING txn_id, ver`,
			pq.Array(cIDs), pq.Array(cStates), pq.Array(cBlobs))
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			var ver int64
			if err := rows.Scan(&id, &ver); err != nil {
				rows.Close()
				return err
			}
			if pos, ok := posByID[id]; ok {
				out[pos] = WriteResult{Ver: Version{SeqNo: ver, PrimaryTerm: 1}}
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
	}

	if len(uIDs) > 0 {
		posByID := make(map[string]int, len(uIDs))
		for k, id := range uIDs {
			posByID[id] = uPos[k]
			out[uPos[k]] = WriteResult{Err: ErrVersionConflict}
		}
		rows, err := tx.QueryContext(ctx,
			`UPDATE `+p.tbl()+` AS t
			 SET ver = t.ver + 1, state = u.st, blob = u.bl
			 FROM UNNEST($1::text[], $2::text[], $3::text[], $4::bigint[]) AS u(id, st, bl, v)
			 WHERE t.txn_id = u.id AND t.ver = u.v
			 RETURNING t.txn_id, t.ver`,
			pq.Array(uIDs), pq.Array(uStates), pq.Array(uBlobs), pq.Array(uVers))
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			var ver int64
			if err := rows.Scan(&id, &ver); err != nil {
				rows.Close()
				return err
			}
			if pos, ok := posByID[id]; ok {
				out[pos] = WriteResult{Ver: Version{SeqNo: ver, PrimaryTerm: 1}}
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
	}

	if len(pIDs) > 0 {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO `+p.tbl()+` (txn_id, ver, state, blob)
			 SELECT u.id, 1, u.st, u.bl
			 FROM UNNEST($1::text[], $2::text[], $3::text[]) AS u(id, st, bl)
			 ON CONFLICT (txn_id) DO UPDATE
			 SET ver = `+p.tbl()+`.ver + 1, state = EXCLUDED.state, blob = EXCLUDED.blob`,
			pq.Array(pIDs), pq.Array(pStates), pq.Array(pBlobs)); err != nil {
			return err
		}
		for _, pos := range pPos {
			out[pos] = WriteResult{Ver: Version{SeqNo: 1, PrimaryTerm: 1}}
		}
	}

	if len(dIDs) > 0 {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM `+p.tbl()+` WHERE txn_id = ANY($1::text[])`,
			pq.Array(dIDs)); err != nil {
			return err
		}
	}
	return nil
}

func (p *PGMetaStore) applyMetaSequential(ctx context.Context, tx *sql.Tx, ops []WriteOp, metaIdx []int, out []WriteResult) error {
	for j, idx := range metaIdx {
		op := ops[idx]
		switch op.Kind {
		case OpCreateMeta, OpPutMetaIf:
			b, err := json.Marshal(op.Meta)
			if err != nil {
				return err
			}
			var newVer int64
			if op.Kind == OpCreateMeta || !op.Ver.Exists() {
				err = tx.QueryRowContext(ctx,
					`INSERT INTO `+p.tbl()+` (txn_id, ver, state, blob) VALUES ($1, 1, $2, $3)
					 ON CONFLICT (txn_id) DO NOTHING RETURNING ver`,
					op.Meta.TxnID, string(op.Meta.State), string(b)).Scan(&newVer)
			} else {
				err = tx.QueryRowContext(ctx,
					`UPDATE `+p.tbl()+` SET ver = ver + 1, state = $2, blob = $3
					 WHERE txn_id = $1 AND ver = $4 RETURNING ver`,
					op.Meta.TxnID, string(op.Meta.State), string(b), op.Ver.SeqNo).Scan(&newVer)
			}
			if errors.Is(err, sql.ErrNoRows) {
				out[j] = WriteResult{Err: ErrVersionConflict}
				continue
			}
			if err != nil {
				return err
			}
			out[j] = WriteResult{Ver: Version{SeqNo: newVer, PrimaryTerm: 1}}
		case OpPutMeta:
			b, err := json.Marshal(op.Meta)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO `+p.tbl()+` (txn_id, ver, state, blob) VALUES ($1, 1, $2, $3)
				 ON CONFLICT (txn_id) DO UPDATE SET ver = `+p.tbl()+`.ver + 1, state = EXCLUDED.state, blob = EXCLUDED.blob`,
				op.Meta.TxnID, string(op.Meta.State), string(b)); err != nil {
				return err
			}
			out[j] = WriteResult{Ver: Version{SeqNo: 1, PrimaryTerm: 1}}
		case OpDeleteMeta:
			id := op.Meta.TxnID
			if id == "" {
				id = op.Ref.ID
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM `+p.tbl()+` WHERE txn_id = $1`, id); err != nil {
				return err
			}
		}
	}
	return nil
}

var _ Store = (*PGMetaStore)(nil)
var _ Batcher = (*PGMetaStore)(nil)
