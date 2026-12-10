package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Apply sends every op in one _bulk request. Elasticsearch fsyncs the
// translog once per bulk request at the default durability (request), so
// one call costs one synchronous write per shard copy however many ops it
// carries. Conditional items use if_seq_no/if_primary_term and answer 409
// on a mismatch; create-only items use op_type create. Items that the
// engine rejected for back-pressure (429) are resent, up to three times.
func (e *ESStore) Apply(ctx context.Context, ops []WriteOp) ([]WriteResult, error) {
	res := make([]WriteResult, len(ops))
	pending := make([]int, 0, len(ops))
	for i := range ops {
		if e.PhysicalDeletes && ops[i].Kind == OpFence {
			continue
		}
		pending = append(pending, i)
	}
	backoff := []time.Duration{0, 50 * time.Millisecond, 200 * time.Millisecond, 800 * time.Millisecond}
	for _, wait := range backoff {
		if len(pending) == 0 {
			break
		}
		if wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		var buf bytes.Buffer
		for _, i := range pending {
			if err := e.bulkItem(&buf, ops[i]); err != nil {
				return nil, err
			}
		}
		items, err := e.bulk(ctx, buf.Bytes())
		if err != nil {
			return nil, err
		}
		if len(items) != len(pending) {
			return nil, fmt.Errorf("es: bulk: %d items for %d ops", len(items), len(pending))
		}
		var retry []int
		for j, i := range pending {
			it := items[j]
			switch {
			case it.Status == http.StatusTooManyRequests:
				e.Rejected.Add(1)
				retry = append(retry, i)
				res[i] = WriteResult{Err: fmt.Errorf("es: bulk item rejected (429)")}
			case it.Status == http.StatusConflict:
				res[i] = WriteResult{Err: ErrVersionConflict}
			case it.Status == http.StatusNotFound && ops[i].Kind == OpDeleteMeta:
				res[i] = WriteResult{} // idempotent delete
			case it.Status == http.StatusNotFound && ops[i].Kind == OpDeleteDocIf:
				res[i] = WriteResult{Err: ErrVersionConflict}
			case it.Status >= 200 && it.Status < 300:
				res[i] = WriteResult{Ver: Version{SeqNo: it.SeqNo, PrimaryTerm: it.PrimaryTerm}}
			default:
				res[i] = WriteResult{Err: fmt.Errorf("es: bulk item status %d: %s", it.Status, it.Error)}
			}
		}
		pending = retry
	}
	return res, nil
}

type bulkItem struct {
	Status      int             `json:"status"`
	SeqNo       int64           `json:"_seq_no"`
	PrimaryTerm int64           `json:"_primary_term"`
	Error       json.RawMessage `json:"error"`
}

func (e *ESStore) bulkItem(buf *bytes.Buffer, op WriteOp) error {
	type action map[string]any
	var act, src any
	cond := func(a action, v Version) action {
		a["if_seq_no"] = v.SeqNo
		a["if_primary_term"] = v.PrimaryTerm
		return a
	}
	switch op.Kind {
	case OpCreateMeta, OpPutMetaIf:
		blob, err := json.Marshal(op.Meta)
		if err != nil {
			return err
		}
		a := action{"_index": e.MetaIndex, "_id": op.Meta.TxnID}
		if op.Kind == OpCreateMeta || !op.Ver.Exists() {
			act = map[string]any{"create": a}
		} else {
			act = map[string]any{"index": cond(a, op.Ver)}
		}
		src = Doc{"blob": string(blob)}
	case OpPutMeta:
		blob, err := json.Marshal(op.Meta)
		if err != nil {
			return err
		}
		act = map[string]any{"index": action{"_index": e.MetaIndex, "_id": op.Meta.TxnID}}
		src = Doc{"blob": string(blob)}
	case OpDeleteMeta:
		act = map[string]any{"delete": action{"_index": e.MetaIndex, "_id": op.Meta.TxnID}}
	case OpPutDocIf:
		a := action{"_index": op.Ref.Index, "_id": op.Ref.ID}
		if op.Ver.Exists() {
			act = map[string]any{"index": cond(a, op.Ver)}
		} else {
			act = map[string]any{"create": a}
		}
		src = op.Doc
	case OpDeleteDocIf:
		if e.PhysicalDeletes {
			act = map[string]any{"delete": cond(action{"_index": op.Ref.Index, "_id": op.Ref.ID}, op.Ver)}
		} else {
			act = map[string]any{"index": cond(action{"_index": op.Ref.Index, "_id": op.Ref.ID}, op.Ver)}
			src = esTomb
		}
	case OpFence:
		act = map[string]any{"create": action{"_index": op.Ref.Index, "_id": op.Ref.ID}}
		src = esTomb
	case OpPutDoc:
		act = map[string]any{"index": action{"_index": op.Ref.Index, "_id": op.Ref.ID}}
		src = op.Doc
	default:
		return fmt.Errorf("es: unknown op kind %d", op.Kind)
	}
	b, err := json.Marshal(act)
	if err != nil {
		return err
	}
	buf.Write(b)
	buf.WriteByte('\n')
	if src != nil {
		b, err := json.Marshal(src)
		if err != nil {
			return err
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return nil
}

// bulk sends one NDJSON _bulk request and returns its items in order. It
// does not resend on transport errors: a resent bulk could apply a create
// or an unconditional write twice, so the caller treats the outcome as
// unknown.
func (e *ESStore) bulk(ctx context.Context, body []byte) ([]bulkItem, error) {
	curURL := e.ActiveURL()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, curURL+"/_bulk", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if e.Username != "" {
		req.SetBasicAuth(e.Username, e.Password)
	}
	resp, err := e.client().Do(req)
	if err != nil {
		if ctx.Err() == nil {
			e.FailoverFrom(curURL)
		}
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("es: bulk: status %d: %s", resp.StatusCode, data)
	}
	var r struct {
		Items []map[string]bulkItem `json:"items"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	out := make([]bulkItem, len(r.Items))
	for i, m := range r.Items {
		for _, it := range m { // exactly one key: the action name
			out[i] = it
		}
	}
	return out, nil
}

// GetDocs reads refs with one realtime _mget.
func (e *ESStore) GetDocs(ctx context.Context, refs []DocRef) ([]Doc, []Version, error) {
	type item struct {
		Index string `json:"_index"`
		ID    string `json:"_id"`
	}
	req := struct {
		Docs []item `json:"docs"`
	}{}
	for _, r := range refs {
		req.Docs = append(req.Docs, item{Index: r.Index, ID: r.ID})
	}
	code, body, err := e.do(ctx, http.MethodPost, "/_mget", req)
	if err != nil {
		return nil, nil, err
	}
	if code != http.StatusOK {
		return nil, nil, fmt.Errorf("es: mget: status %d: %s", code, body)
	}
	var r struct {
		Docs []struct {
			Found       bool            `json:"found"`
			Source      json.RawMessage `json:"_source"`
			SeqNo       int64           `json:"_seq_no"`
			PrimaryTerm int64           `json:"_primary_term"`
			Error       json.RawMessage `json:"error"`
		} `json:"docs"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, nil, err
	}
	if len(r.Docs) != len(refs) {
		return nil, nil, fmt.Errorf("es: mget: %d docs for %d refs", len(r.Docs), len(refs))
	}
	docs := make([]Doc, len(refs))
	vers := make([]Version, len(refs))
	for i, d := range r.Docs {
		if len(d.Error) > 0 {
			// A missing index is a missing document; anything else fails.
			var e struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal(d.Error, &e)
			if e.Type == "index_not_found_exception" {
				continue
			}
			return nil, nil, fmt.Errorf("es: mget %s: %s", refs[i].Key(), d.Error)
		}
		if !d.Found {
			continue
		}
		if err := json.Unmarshal(d.Source, &docs[i]); err != nil {
			return nil, nil, err
		}
		if isTomb(docs[i]) {
			docs[i] = nil
		}
		vers[i] = Version{SeqNo: d.SeqNo, PrimaryTerm: d.PrimaryTerm}
	}
	return docs, vers, nil
}

var _ Batcher = (*ESStore)(nil)
