package store

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestESListMetaFailsClosed: a refresh or a search page that reports a
// failed shard or a timeout, and a lost scroll context, make ListMeta fail
// instead of returning a shorter listing (recovery must not run on it).
func TestESListMetaFailsClosed(t *testing.T) {
	okRefresh := `{"_shards":{"total":2,"successful":2,"failed":0}}`
	okPage := `{"_scroll_id":"s1","timed_out":false,"_shards":{"total":3,"successful":3,"failed":0},"hits":{"hits":[]}}`
	cases := []struct {
		name            string
		refresh, search string
		scroll          int // status of the scroll call; 0: not reached
	}{
		{"refresh shard failed", `{"_shards":{"total":2,"successful":1,"failed":1}}`, okPage, 0},
		{"search shard failed", okRefresh, `{"_scroll_id":"s1","timed_out":false,"_shards":{"total":3,"successful":2,"failed":1},"hits":{"hits":[]}}`, 0},
		{"search timed out", okRefresh, `{"_scroll_id":"s1","timed_out":true,"_shards":{"total":3,"successful":3,"failed":0},"hits":{"hits":[]}}`, 0},
		{"scroll context lost", okRefresh, "", http.StatusNotFound},
	}
	// Control: the same server with every response complete lists the record.
	cases = append(cases, struct {
		name            string
		refresh, search string
		scroll          int
	}{"control", okRefresh, "", http.StatusOK})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/_refresh"):
					_, _ = w.Write([]byte(c.refresh))
				case r.URL.Path == "/_search/scroll" && r.Method == http.MethodDelete:
					_, _ = w.Write([]byte(`{}`))
				case r.URL.Path == "/_search/scroll" && c.scroll == http.StatusOK:
					_, _ = w.Write([]byte(okPage))
				case r.URL.Path == "/_search/scroll":
					w.WriteHeader(c.scroll)
					_, _ = w.Write([]byte(`{"error":"search_context_missing_exception"}`))
				case strings.HasSuffix(r.URL.Path, "/_search"):
					if c.search == "" { // one full page, so the scroll is called
						var b strings.Builder
						b.WriteString(`{"_scroll_id":"s1","timed_out":false,"_shards":{"total":3,"successful":3,"failed":0},"hits":{"hits":[`)
						b.WriteString(`{"_source":{"blob":"{\"TxnID\":\"t1\",\"State\":\"PREPARED\"}"},"_seq_no":1,"_primary_term":1}`)
						b.WriteString(`]}}`)
						_, _ = w.Write([]byte(b.String()))
						return
					}
					_, _ = w.Write([]byte(c.search))
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer srv.Close()
			defer func(n int) { listPageSize = n }(listPageSize)
			listPageSize = 1
			e := NewESStore(srv.URL)
			list, err := e.ListMeta(context.Background())
			if c.name == "control" {
				if err != nil || len(list) != 1 {
					t.Fatalf("control: ListMeta = %d records, err=%v; want 1 record", len(list), err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ListMeta = %d records, nil error; want an error", len(list))
			}
		})
	}
}

// TestCHRowTooLarge: a row the adapter could not read back is rejected
// before its insert is sent (single-row path; the batched path applies the
// same check per row).
func TestCHRowTooLarge(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_, _ = w.Write([]byte(""))
	}))
	defer srv.Close()
	c := NewCHStore(srv.URL)
	big := strings.Repeat("x", chMaxRowBytes)
	if err := c.insertRow(context.Background(), "t", chRow{ID: "a", Doc: big, Version: 1}); err != ErrRowTooLarge {
		t.Fatalf("insertRow: err=%v, want ErrRowTooLarge", err)
	}
	if calls > 1 { // at most the table creation
		t.Fatalf("%d requests sent for a rejected row", calls)
	}
}

// TestCHReadsWithoutSlashEscaping: a record within chMaxRowBytes lists back
// even when it is mostly "/", which ClickHouse escapes as "\/" unless told
// not to; the fake server answers the way ClickHouse would for the settings
// it gets. With the escaping, the listed line would exceed the 16 MiB reader.
func TestCHReadsWithoutSlashEscaping(t *testing.T) {
	big := strings.Repeat("/", 9<<20)
	meta, _ := json.Marshal(TxnMeta{TxnID: "x", UpdatedDoc: map[string]Doc{"t/a": {"s": big}}})
	row, _ := json.Marshal(chRow{ID: "x", Doc: string(meta), Version: 1})
	if len(row) > chMaxRowBytes {
		t.Fatalf("test row of %d bytes exceeds the insert bound", len(row))
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Query().Get("query"), "SELECT") {
			return
		}
		out := row
		if r.URL.Query().Get("output_format_json_escape_forward_slashes") != "0" {
			out = bytes.ReplaceAll(row, []byte("/"), []byte(`\/`))
		}
		_, _ = w.Write(append(out, '\n'))
	}))
	defer srv.Close()
	got, err := NewCHStore(srv.URL).ListMeta(context.Background())
	if err != nil {
		t.Fatalf("ListMeta: %v", err)
	}
	if len(got) != 1 || len(got[0].UpdatedDoc["t/a"]["s"].(string)) != len(big) {
		t.Fatalf("ListMeta did not return the record intact")
	}
}

// TestESPhysicalDeletesBulk verifies that PhysicalDeletes=true (the E15
// control mode) skips OpFence and emits physical delete actions on OpDeleteDocIf,
// whereas the default mode writes document tombstones for both.
func TestESPhysicalDeletesBulk(t *testing.T) {
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		body := buf.String()
		bodies = append(bodies, body)
		n := 0
		for _, line := range strings.Split(strings.TrimSpace(body), "\n") {
			if strings.HasPrefix(line, `{"index":`) || strings.HasPrefix(line, `{"create":`) || strings.HasPrefix(line, `{"delete":`) {
				n++
			}
		}
		var items []string
		for i := 0; i < n; i++ {
			items = append(items, `{"index":{"status":200,"_seq_no":2,"_primary_term":1}}`)
		}
		_, _ = w.Write([]byte(`{"items":[` + strings.Join(items, ",") + `]}`))
	}))
	defer srv.Close()

	ops := []WriteOp{
		{Kind: OpDeleteDocIf, Ref: DocRef{Index: "idx", ID: "d1"}, Ver: Version{SeqNo: 1, PrimaryTerm: 1}},
		{Kind: OpFence, Ref: DocRef{Index: "idx", ID: "d2"}},
	}

	eDefault := NewESStore(srv.URL)
	if _, err := eDefault.Apply(context.Background(), ops); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(bodies[0], "pcdl_tombstone") || strings.Contains(bodies[0], `"delete"`) {
		t.Fatalf("default mode should write tombstones, got: %s", bodies[0])
	}

	ePhys := NewESStore(srv.URL)
	ePhys.PhysicalDeletes = true
	if _, err := ePhys.Apply(context.Background(), ops); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(bodies[1], "pcdl_tombstone") || !strings.Contains(bodies[1], `"delete"`) {
		t.Fatalf("PhysicalDeletes mode should emit physical delete without tombstones, got: %s", bodies[1])
	}
}
