package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/bigbases/2pcdl/internal/workload"
	"github.com/bigbases/2pcdl/store"
)

// chTxnUnit runs one unit as a ClickHouse experimental transaction in an
// HTTP session: BEGIN TRANSACTION, read the documents with FINAL, insert
// the after-images as new row versions, COMMIT. The server needs
// allow_experimental_transactions and Keeper; the tables must be
// non-replicated MergeTree tables. If crash is set, the client inserts the
// first document only and then disappears without COMMIT. It reports
// whether the unit committed.
func chTxnUnit(ctx context.Context, ch *store.CHStore, u workload.Unit, id string, dl *deltaLog, crash bool) (bool, error) {
	sid := "pcdl-" + id
	q := func(query string, body []byte) ([]byte, error) {
		v := url.Values{"session_id": {sid}, "session_timeout": {"10"}, "query": {query},
			"output_format_json_quote_64bit_integers": {"0"}}
		var rd io.Reader
		if body != nil {
			rd = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ch.ActiveURL()+"/?"+v.Encode(), rd)
		if err != nil {
			return nil, err
		}
		resp, err := store.SharedClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("ch txn: %s: %d: %s", strings.SplitN(query, " ", 3)[0], resp.StatusCode, firstLine(string(b)))
		}
		return b, nil
	}
	if _, err := q("BEGIN TRANSACTION", nil); err != nil {
		return false, err
	}
	abort := func(err error) (bool, error) {
		_, _ = q("ROLLBACK", nil)
		return false, err
	}
	byTable := map[string][]store.DocRef{}
	for _, r := range u.Refs {
		byTable[r.Index] = append(byTable[r.Index], r)
	}
	before := map[string]store.Doc{}
	vers := map[string]uint64{}
	for table, refs := range byTable {
		tbl, err := ch.Ident(table)
		if err != nil {
			return abort(err)
		}
		ids := make([]string, len(refs))
		for i, r := range refs {
			ids[i] = "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(r.ID) + "'"
		}
		out, err := q("SELECT id, doc, version, deleted FROM "+tbl+" FINAL WHERE id IN ("+strings.Join(ids, ",")+") FORMAT JSONEachRow", nil)
		if err != nil {
			return abort(err)
		}
		sc := bufio.NewScanner(bytes.NewReader(out))
		sc.Buffer(make([]byte, 1<<20), 1<<24)
		for sc.Scan() {
			var row struct {
				ID      string `json:"id"`
				Doc     string `json:"doc"`
				Version uint64 `json:"version"`
				Deleted uint8  `json:"deleted"`
			}
			if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
				return abort(err)
			}
			key := store.DocRef{Index: table, ID: row.ID}.Key()
			vers[key] = row.Version
			if row.Deleted == 0 {
				var d store.Doc
				if err := json.Unmarshal([]byte(row.Doc), &d); err != nil {
					return abort(err)
				}
				before[key] = d
			}
		}
	}
	after, err := u.Compute(before)
	if err != nil {
		return abort(err)
	}
	refs := u.Refs
	if crash {
		refs = refs[:1]
	}
	for table := range byTable {
		tbl, _ := ch.Ident(table)
		var rows bytes.Buffer
		for _, r := range refs {
			if r.Index != table {
				continue
			}
			body, _ := json.Marshal(after[r.Key()])
			b, _ := json.Marshal(map[string]any{"id": r.ID, "doc": string(body), "version": vers[r.Key()] + 1, "deleted": 0})
			rows.Write(b)
			rows.WriteByte('\n')
		}
		if rows.Len() == 0 {
			continue
		}
		if _, err := q("INSERT INTO "+tbl+" FORMAT JSONEachRow", rows.Bytes()); err != nil {
			return abort(err)
		}
	}
	if crash {
		return false, fmt.Errorf("client disconnected before COMMIT")
	}
	if _, err := q("COMMIT", nil); err != nil {
		return abort(err)
	}
	dl.note(id, u.Kind, before, after)
	dl.outcome(id, true, false)
	return true, nil
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 {
		return s[:i]
	}
	return s
}
