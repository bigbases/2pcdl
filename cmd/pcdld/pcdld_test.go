package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/bigbases/2pcdl/internal/benchfx"
	"github.com/bigbases/2pcdl/store"
)

func TestTxnRevalidationAndCommit(t *testing.T) {
	ms := store.NewMemStore()
	eng := &benchfx.Engine{Name: "mem", St: ms, B: store.AsBatcher(ms)}
	srv, err := newServer(eng, 2, 64, 5*time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.shutdown()
	ts := httptest.NewServer(srv.mux())
	defer ts.Close()

	post := func(path string, body any) (*http.Response, map[string]any) {
		b, _ := json.Marshal(body)
		r, err := http.Post(ts.URL+path, "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(r.Body).Decode(&out)
		return r, out
	}

	// 1. Create initial memory m1 (rev 1) and m2 (rev 1)
	r1, out1 := post("/txn", map[string]any{
		"txn_id": "t1",
		"expect": map[string]any{
			"mem/m1": map[string]any{"exists": false},
			"mem/m2": map[string]any{"exists": false},
		},
		"writes": []map[string]any{
			{"index": "mem", "id": "m1", "doc": map[string]any{"user_id": "u1", "memory": "Lives in Seoul", "rev": 1}},
			{"index": "mem", "id": "m2", "doc": map[string]any{"user_id": "u1", "memory": "Uses Python", "rev": 1}},
		},
	})
	if r1.StatusCode != 200 || out1["committed"] != true {
		t.Fatalf("t1 failed: %d %v", r1.StatusCode, out1)
	}

	// 2. Stale reconnaissance (expects rev 99 on m1) -> 409 stale_recon, no mutation
	r2, out2 := post("/txn", map[string]any{
		"txn_id": "t2-stale",
		"expect": map[string]any{
			"mem/m1": map[string]any{"exists": true, "rev": 99},
		},
		"writes": []map[string]any{
			{"index": "mem", "id": "m1", "doc": nil},
			{"index": "mem", "id": "m3", "doc": map[string]any{"user_id": "u1", "memory": "Moved to Austin", "rev": 1}},
		},
	})
	if r2.StatusCode != http.StatusConflict || out2["stale_recon"] != true {
		t.Fatalf("expected 409 stale_recon, got %d %v", r2.StatusCode, out2)
	}

	// 3. Valid reconnaissance (expects rev 1 on m1) -> deletes m1, writes m3 + history h1 atomically
	r3, out3 := post("/txn", map[string]any{
		"txn_id": "t3-ok",
		"expect": map[string]any{
			"mem/m1": map[string]any{"exists": true, "rev": 1},
		},
		"writes": []map[string]any{
			{"index": "mem", "id": "m1", "doc": nil},
			{"index": "mem", "id": "m3", "doc": map[string]any{"user_id": "u1", "memory": "Moved to Austin", "rev": 1}},
			{"index": "hist", "id": "h1", "doc": map[string]any{"user_id": "u1", "event": "REPLACE", "old": "m1", "new": "m3"}},
		},
	})
	if r3.StatusCode != 200 || out3["committed"] != true {
		t.Fatalf("t3 failed: %d %v", r3.StatusCode, out3)
	}

	// 4. Verify m1 is deleted and m2, m3 exist via /read_txn
	_, mg := post("/read_txn", map[string]any{
		"refs": []map[string]any{
			{"index": "mem", "id": "m1"},
			{"index": "mem", "id": "m2"},
			{"index": "mem", "id": "m3"},
		},
	})
	docs := mg["docs"].([]any)
	if docs[0] != nil || docs[1] == nil || docs[2] == nil {
		t.Fatalf("unexpected docs after consolidation: %v", docs)
	}

	// 5. Mid-batch fault (abort_midway): Writes[0] (updating m2) and Writes[2] (creating h2)
	// physically apply to the store while Writes[1] faults; 2PCDL must roll back both m2 and h2
	// and delete its transaction record.
	r4, out4 := post("/txn", map[string]any{
		"txn_id":       "t4-midfault",
		"abort_midway": true,
		"expect": map[string]any{
			"mem/m2": map[string]any{"exists": true, "rev": 1},
		},
		"writes": []map[string]any{
			{"index": "mem", "id": "m2", "doc": map[string]any{"user_id": "u1", "memory": "Uses Rust", "rev": 2}},
			{"index": "mem", "id": "m4", "doc": map[string]any{"user_id": "u1", "memory": "Uses Linux", "rev": 1}},
			{"index": "hist", "id": "h2", "doc": map[string]any{"user_id": "u1", "event": "MIDFAULT"}},
		},
	})
	if r4.StatusCode == 200 || out4["committed"] == true {
		t.Fatalf("expected t4-midfault to roll back, got %d %v", r4.StatusCode, out4)
	}

	_, mg2 := post("/read_txn", map[string]any{
		"refs": []map[string]any{
			{"index": "mem", "id": "m2"},
			{"index": "mem", "id": "m4"},
			{"index": "hist", "id": "h2"},
		},
	})
	docs2 := mg2["docs"].([]any)
	m2Doc := docs2[0].(map[string]any)
	if m2Doc["memory"] != "Uses Python" || int(m2Doc["rev"].(float64)) != 1 {
		t.Fatalf("m2 was not restored to before-image: %v", m2Doc)
	}
	if docs2[1] != nil || docs2[2] != nil {
		t.Fatalf("expected m4 and h2 to be absent after rollback, got %v", docs2)
	}

	rmeta, err := http.Get(ts.URL + "/meta_count")
	if err != nil {
		t.Fatal(err)
	}
	defer rmeta.Body.Close()
	var mc map[string]any
	_ = json.NewDecoder(rmeta.Body).Decode(&mc)
	if int(mc["active_records"].(float64)) != 0 {
		t.Fatalf("expected 0 active records after rollback, got %v", mc)
	}
}

func TestTurnQueueSerializesPerScopeWithZeroConflicts(t *testing.T) {
	ms := store.NewMemStore()
	eng := &benchfx.Engine{Name: "mem", St: ms, B: store.AsBatcher(ms)}
	srv, err := newServer(eng, 2, 64, 5*time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.shutdown()
	ts := httptest.NewServer(srv.mux())
	defer ts.Close()

	post := func(path string, body any) (*http.Response, map[string]any) {
		b, _ := json.Marshal(body)
		r, err := http.Post(ts.URL+path, "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(r.Body).Decode(&out)
		return r, out
	}

	// Seed 2 workspaces
	for _, ws := range []string{"w0", "w1"} {
		r, _ := post("/txn", map[string]any{
			"txn_id": "seed-" + ws,
			"writes": []map[string]any{
				{"index": "mem", "id": ws, "doc": map[string]any{"user_id": ws, "count": 0, "rev": 1, "epoch": "ep0"}},
			},
		})
		if r.StatusCode != 200 {
			t.Fatalf("seed %s failed", ws)
		}
	}

	// 6 concurrent workers x 4 turns across 2 scopes using /turn_lease => must have 0 stale_recon!
	var wg sync.WaitGroup
	var mu sync.Mutex
	conflicts := 0
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for turn := 0; turn < 4; turn++ {
				ws := fmt.Sprintf("w%d", (wid+turn)%2)
				_, lresp := post("/turn_lease/acquire", map[string]any{"scope": ws, "ttl_ms": 10000})
				lid := lresp["lease_id"].(string)
				func() {
					defer post("/turn_lease/release", map[string]any{"scope": ws, "lease_id": lid})
					_, mg := post("/read_txn", map[string]any{"refs": []map[string]any{{"index": "mem", "id": ws}}})
					doc := mg["docs"].([]any)[0].(map[string]any)
					rev := int(doc["rev"].(float64))
					cnt := int(doc["count"].(float64))
					ep := doc["epoch"].(string)
					time.Sleep(5 * time.Millisecond) // simulate reconnaissance / LLM work
					r, tr := post("/txn", map[string]any{
						"txn_id": fmt.Sprintf("q-%d-%d", wid, turn),
						"reads":  []map[string]any{{"index": "mem", "id": ws}},
						"expect": map[string]any{"mem/" + ws: map[string]any{"exists": true, "rev": rev, "epoch": ep}},
						"writes": []map[string]any{
							{"index": "mem", "id": ws, "doc": map[string]any{"user_id": ws, "count": cnt + 1, "rev": rev + 1, "epoch": fmt.Sprintf("ep-%d-%d", wid, turn)}},
						},
					})
					if r.StatusCode != 200 || tr["committed"] != true {
						mu.Lock()
						conflicts++
						mu.Unlock()
					}
				}()
			}
		}(w)
	}
	wg.Wait()
	if conflicts != 0 {
		t.Fatalf("expected 0 conflicts with turn queue, got %d", conflicts)
	}

	_, mg := post("/read_txn", map[string]any{"refs": []map[string]any{{"index": "mem", "id": "w0"}, {"index": "mem", "id": "w1"}}})
	docs := mg["docs"].([]any)
	total := int(docs[0].(map[string]any)["count"].(float64)) + int(docs[1].(map[string]any)["count"].(float64))
	if total != 24 {
		t.Fatalf("expected total count 24, got %d", total)
	}
}

func TestCgTxnCreateUpdateDeleteAndMidFault(t *testing.T) {
	ms := store.NewMemStore()
	eng := &benchfx.Engine{Name: "mem", St: ms, B: store.AsBatcher(ms)}
	srv, err := newServer(eng, 2, 64, 5*time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	srv.cg.timeout = 200 * time.Millisecond // fast timeout for unit test
	defer srv.shutdown()
	ts := httptest.NewServer(srv.mux())
	defer ts.Close()

	post := func(path string, body any) (*http.Response, map[string]any) {
		b, _ := json.Marshal(body)
		r, err := http.Post(ts.URL+path, "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(r.Body).Decode(&out)
		return r, out
	}

	// 1. Create two docs via cg_txn
	r1, out1 := post("/cg_txn", map[string]any{
		"txn_id": "cg-1",
		"expect": map[string]any{"mem/d1": map[string]any{"exists": false}, "mem/d2": map[string]any{"exists": false}},
		"writes": []map[string]any{
			{"index": "mem", "id": "d1", "doc": map[string]any{"user_id": "u1", "val": "A", "rev": 1, "epoch": "e1"}},
			{"index": "mem", "id": "d2", "doc": map[string]any{"user_id": "u1", "val": "B", "rev": 1, "epoch": "e2"}},
		},
	})
	if r1.StatusCode != 200 || out1["committed"] != true {
		t.Fatalf("cg-1 failed: %d %v", r1.StatusCode, out1)
	}

	// 2. Inject mid-fault (abort_midway): prepares d1 with val="LEAK" and disconnects before status create.
	r2, _ := post("/cg_txn", map[string]any{
		"txn_id":       "cg-2-fault",
		"abort_midway": true,
		"expect":       map[string]any{"mem/d1": map[string]any{"exists": true, "rev": 1, "epoch": "e1"}},
		"writes": []map[string]any{
			{"index": "mem", "id": "d1", "doc": map[string]any{"user_id": "u1", "val": "LEAK", "rev": 2, "epoch": "e-bad"}},
			{"index": "mem", "id": "d3", "doc": map[string]any{"user_id": "u1", "val": "LEAK3", "rev": 1, "epoch": "e-bad3"}},
		},
	})
	if r2.StatusCode == 200 {
		t.Fatalf("expected cg-2-fault to fail")
	}

	// 3. Subsequent cg_mget waits out 200ms lease, aborts cg-2-fault, and sees original d1="A", d3=nil!
	r3, mg := post("/cg_mget", map[string]any{
		"refs": []map[string]any{{"index": "mem", "id": "d1"}, {"index": "mem", "id": "d2"}, {"index": "mem", "id": "d3"}},
	})
	if r3.StatusCode != 200 {
		t.Fatalf("cg_mget failed: %d %v", r3.StatusCode, mg)
	}
	docs := mg["docs"].([]any)
	if docs[0].(map[string]any)["val"] != "A" || docs[2] != nil {
		t.Fatalf("expected d1=A and d3=nil after lease cleanup, got %v", docs)
	}

	// 4. Delete d2 and update d1 atomically via cg_txn, then verify /list?index=mem&user_id=u1&mode=cg
	r4, out4 := post("/cg_txn", map[string]any{
		"txn_id": "cg-4-del",
		"expect": map[string]any{"mem/d1": map[string]any{"exists": true, "rev": 1, "epoch": "e1"}},
		"writes": []map[string]any{
			{"index": "mem", "id": "d1", "doc": map[string]any{"user_id": "u1", "val": "A2", "rev": 2, "epoch": "e1b"}},
			{"index": "mem", "id": "d2", "doc": nil},
		},
	})
	if r4.StatusCode != 200 || out4["committed"] != true {
		t.Fatalf("cg-4-del failed: %d %v", r4.StatusCode, out4)
	}

	rl, err := http.Get(ts.URL + "/list?index=mem&user_id=u1&mode=cg")
	if err != nil {
		t.Fatal(err)
	}
	defer rl.Body.Close()
	var lout map[string]any
	_ = json.NewDecoder(rl.Body).Decode(&lout)
	items := lout["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["id"] != "d1" {
		t.Fatalf("expected only d1 in list after delete, got %v", items)
	}
}

func TestTurnQueueHeldLeaseReleasesOnClientDisconnect(t *testing.T) {
	ms := store.NewMemStore()
	eng := &benchfx.Engine{Name: "mem", St: ms, B: store.AsBatcher(ms)}
	srv, err := newServer(eng, 1, 64, 5*time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.shutdown()
	ts := httptest.NewServer(srv.mux())
	defer ts.Close()

	// Client 1 acquires a held lease (default 90 s TTL) and then disconnects abruptly.
	ctx1, cancel1 := context.WithCancel(context.Background())
	reqBody, _ := json.Marshal(map[string]any{"scope": "w-disc"})
	req1, _ := http.NewRequestWithContext(ctx1, http.MethodPost, ts.URL+"/turn_lease/acquire?hold=1", bytes.NewReader(reqBody))
	req1.Header.Set("Content-Type", "application/json")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(resp1.Body).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var out1 map[string]any
	if err := json.Unmarshal(line, &out1); err != nil || out1["lease_id"] == "" {
		t.Fatalf("invalid held lease response: %v %s", err, string(line))
	}

	// Simulate abrupt client disconnect without calling /turn_lease/release.
	cancel1()
	_ = resp1.Body.Close()

	// Client 2 must acquire the same scope immediately (well below the 90 s TTL).
	t0 := time.Now()
	req2Body, _ := json.Marshal(map[string]any{"scope": "w-disc"})
	resp2, err := http.Post(ts.URL+"/turn_lease/acquire", "application/json", bytes.NewReader(req2Body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if time.Since(t0) > 2*time.Second {
		t.Fatalf("expected immediate release on client disconnect, waited %v", time.Since(t0))
	}

	// Verify that srv.tq.reset() immediately wakes a queued waiter without stranding it.
	errCh := make(chan error, 1)
	go func() {
		_, _, _, aerr := srv.tq.acquire(context.Background(), "w-disc", 90*time.Second)
		errCh <- aerr
	}()
	time.Sleep(30 * time.Millisecond)
	srv.tq.reset()
	select {
	case aerr := <-errCh:
		if aerr == nil {
			t.Fatalf("expected error for queued waiter on reset, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("queued waiter was stranded across reset")
	}
}
