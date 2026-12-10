package store

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"sort"
	"testing"
	"time"
)

// esForTest returns an ESStore with a fresh record index and the name of a
// fresh document index; both are deleted when the test ends. Skipped unless
// ES_URL is set (e.g. ES_URL=http://localhost:9200).
func esForTest(t *testing.T) (*ESStore, string) {
	t.Helper()
	esURL := os.Getenv("ES_URL")
	if esURL == "" {
		t.Skip("ES_URL not set; skipping live Elasticsearch integration test")
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	e := NewESStore(esURL)
	e.MetaIndex = "2pcdl-test-meta-" + suffix
	docs := "2pcdl-test-docs-" + suffix
	t.Cleanup(func() {
		for _, idx := range []string{e.MetaIndex, docs} {
			_, _, _ = e.do(context.Background(), http.MethodDelete, "/"+url.PathEscape(idx), nil)
		}
	})
	return e, docs
}

// TestESStoreIntegration runs the Store contract against a live cluster.
func TestESStoreIntegration(t *testing.T) {
	e, docs := esForTest(t)
	ctx := context.Background()
	ref := DocRef{Index: docs, ID: "d1"}

	// Document CRUD + conditional writes.
	v1, err := e.PutDoc(ctx, ref, Doc{"v": 1.0})
	if err != nil {
		t.Fatal(err)
	}
	doc, v, err := e.GetDoc(ctx, ref)
	if err != nil || doc["v"] != 1.0 || v != v1 {
		t.Fatalf("get: doc=%v v=%v err=%v (want v=%v)", doc, v, err, v1)
	}
	v2, err := e.PutDocIf(ctx, ref, Doc{"v": 2.0}, v1)
	if err != nil {
		t.Fatalf("conditional put on fresh version: %v", err)
	}
	if _, err := e.PutDocIf(ctx, ref, Doc{"v": 3.0}, v1); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale conditional put: want ErrVersionConflict, got %v", err)
	}
	if _, err := e.PutDocIf(ctx, ref, Doc{"v": 3.0}, Version{}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("create-only put on existing doc: want ErrVersionConflict, got %v", err)
	}
	if err := e.DeleteDocIf(ctx, ref, v1); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale conditional delete: want ErrVersionConflict, got %v", err)
	}
	if err := e.DeleteDocIf(ctx, ref, v2); err != nil {
		t.Fatalf("conditional delete on fresh version: %v", err)
	}
	if err := e.DeleteDoc(ctx, ref); err != nil { // idempotent
		t.Fatalf("delete of a missing doc must be a no-op: %v", err)
	}

	// Record round trip, with fenced transitions.
	meta := TxnMeta{TxnID: "it-1", State: StatePrepared, Targets: []DocRef{ref},
		OriginalDoc: map[string]Doc{ref.Key(): nil}, UpdatedDoc: map[string]Doc{ref.Key(): {"v": 9.0}}}
	mv, err := e.PutMetaIf(ctx, meta, Version{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.PutMetaIf(ctx, meta, Version{}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("second create of a record: want ErrVersionConflict, got %v", err)
	}
	got, err := e.GetMeta(ctx, "it-1")
	if err != nil || got.State != StatePrepared || got.Ver != mv || got.UpdatedDoc[ref.Key()]["v"] != 9.0 {
		t.Fatalf("meta round trip: %+v err=%v (want ver %v)", got, err, mv)
	}
	meta.State = StateRollingBack
	if _, err := e.PutMetaIf(ctx, meta, mv); err != nil {
		t.Fatalf("fenced transition: %v", err)
	}
	if _, err := e.PutMetaIf(ctx, meta, mv); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale transition: want ErrVersionConflict, got %v", err)
	}
	list, err := e.ListMeta(ctx)
	if err != nil || len(list) != 1 || list[0].State != StateRollingBack || !list[0].Ver.Exists() {
		t.Fatalf("list meta: %+v err=%v", list, err)
	}
	if err := e.DeleteMeta(ctx, "it-1"); err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteMeta(ctx, "it-1"); err != nil {
		t.Fatalf("delete of a missing record must be a no-op: %v", err)
	}
	if _, err := e.GetMeta(ctx, "it-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted meta still readable: %v", err)
	}
	if _, err := e.PutMetaIf(ctx, meta, mv); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("transition of a deleted record: want ErrVersionConflict, got %v", err)
	}

	// Search (predicate translation to range/term queries).
	sref1 := DocRef{Index: docs, ID: "s1"}
	sref2 := DocRef{Index: docs, ID: "s2"}
	if _, err := e.PutDoc(ctx, sref1, Doc{"amount": 10.0}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.PutDoc(ctx, sref2, Doc{"amount": 900.0}); err != nil {
		t.Fatal(err)
	}
	hits, err := e.Search(ctx, Predicate{Index: docs,
		Ranges: []FieldRange{Range("amount", 0.0, 100.0)}})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Ref.ID != "s1" {
		t.Fatalf("search: %+v, want only s1", hits)
	}
}

// TestESListMetaPagination: ListMeta returns every record, across several
// scroll pages.
func TestESListMetaPagination(t *testing.T) {
	e, _ := esForTest(t)
	ctx := context.Background()
	defer func(n int) { listPageSize = n }(listPageSize)
	listPageSize = 3
	if list, err := e.ListMeta(ctx); err != nil || len(list) != 0 {
		t.Fatalf("list of a missing index: %v err=%v", list, err)
	}
	const n = 10 // three full pages and a partial one
	want := make([]string, n)
	for i := 0; i < n; i++ {
		want[i] = fmt.Sprintf("p-%02d", i)
		if _, err := e.PutMetaIf(ctx, TxnMeta{TxnID: want[i], State: StatePrepared}, Version{}); err != nil {
			t.Fatal(err)
		}
	}
	list, err := e.ListMeta(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, m := range list {
		if !m.Ver.Exists() {
			t.Errorf("record %s listed without a version", m.TxnID)
		}
		ids = append(ids, m.TxnID)
	}
	sort.Strings(ids)
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Fatalf("ListMeta = %v, want %v", ids, want)
	}
	// An exact multiple of the page size ends on an empty page.
	listPageSize = 5
	if list, err := e.ListMeta(ctx); err != nil || len(list) != n {
		t.Fatalf("ListMeta with page size 5: %d records, err=%v; want %d", len(list), err, n)
	}
}

// TestESApplyConditions: the _bulk path honours if_seq_no conditions
// (409 -> ErrVersionConflict) and op_type create for existing ids, and
// reads back with _mget.
func TestESApplyConditions(t *testing.T) {
	e, docs := esForTest(t)
	ctx := context.Background()
	a, b, gone := DocRef{Index: docs, ID: "a"}, DocRef{Index: docs, ID: "b"}, DocRef{Index: docs, ID: "gone"}
	va, err := e.PutDoc(ctx, a, Doc{"v": 1.0})
	if err != nil {
		t.Fatal(err)
	}
	va2, err := e.PutDoc(ctx, a, Doc{"v": 2.0}) // va is now stale
	if err != nil {
		t.Fatal(err)
	}
	meta := &TxnMeta{TxnID: "ap-1", State: StatePrepared}
	if _, err := e.PutMetaIf(ctx, *meta, Version{}); err != nil {
		t.Fatal(err)
	}

	ops := []WriteOp{
		{Kind: OpPutDocIf, Ref: a, Doc: Doc{"v": 3.0}, Ver: va},  // stale seq_no
		{Kind: OpPutDocIf, Ref: b, Doc: Doc{"v": 1.0}},           // create, absent: ok
		{Kind: OpCreateMeta, Meta: meta},                         // record exists
		{Kind: OpDeleteDocIf, Ref: gone, Ver: va2},               // missing doc
		{Kind: OpDeleteMeta, Meta: &TxnMeta{TxnID: "never-was"}}, // idempotent
	}
	res, err := e.Apply(ctx, ops)
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(res[0].Err, ErrVersionConflict) {
		t.Errorf("stale if_seq_no: err = %v, want ErrVersionConflict", res[0].Err)
	}
	if res[1].Err != nil || !res[1].Ver.Exists() {
		t.Errorf("create of absent doc: %+v", res[1])
	}
	if !errors.Is(res[2].Err, ErrVersionConflict) {
		t.Errorf("create of existing record: err = %v, want ErrVersionConflict", res[2].Err)
	}
	if !errors.Is(res[3].Err, ErrVersionConflict) {
		t.Errorf("conditional delete of missing doc: err = %v, want ErrVersionConflict", res[3].Err)
	}
	if res[4].Err != nil {
		t.Errorf("delete of missing record: err = %v, want nil", res[4].Err)
	}

	// op_type create on the id that now exists.
	res, err = e.Apply(ctx, []WriteOp{{Kind: OpPutDocIf, Ref: b, Doc: Doc{"v": 9.0}}})
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(res[0].Err, ErrVersionConflict) {
		t.Errorf("create-only write of existing id: err = %v, want ErrVersionConflict", res[0].Err)
	}

	// Fresh conditions succeed and return the new versions GetDocs sees.
	res, err = e.Apply(ctx, []WriteOp{
		{Kind: OpPutDocIf, Ref: a, Doc: Doc{"v": 4.0}, Ver: va2},
		{Kind: OpPutMetaIf, Meta: &TxnMeta{TxnID: "ap-1", State: StateRollingBack}, Ver: mustMetaVer(t, e, "ap-1")},
	})
	if err != nil || res[0].Err != nil || res[1].Err != nil {
		t.Fatalf("fresh conditions: %+v err=%v", res, err)
	}
	gotDocs, vers, err := e.GetDocs(ctx, []DocRef{a, b, gone, {Index: "2pcdl-no-such-index", ID: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	if gotDocs[0]["v"] != 4.0 || vers[0] != res[0].Ver {
		t.Errorf("a = %v %v, want v=4 at %v", gotDocs[0], vers[0], res[0].Ver)
	}
	if gotDocs[1]["v"] != 1.0 {
		t.Errorf("b = %v, want v=1 (create-only write must not have replaced it)", gotDocs[1])
	}
	if gotDocs[2] != nil || vers[2].Exists() || gotDocs[3] != nil || vers[3].Exists() {
		t.Errorf("missing docs: %v %v %v %v", gotDocs[2], vers[2], gotDocs[3], vers[3])
	}
	if m, err := e.GetMeta(ctx, "ap-1"); err != nil || m.State != StateRollingBack {
		t.Errorf("record after fenced bulk transition: %+v err=%v", m, err)
	}
}

func mustMetaVer(t *testing.T, e *ESStore, id string) Version {
	t.Helper()
	m, err := e.GetMeta(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return m.Ver
}
