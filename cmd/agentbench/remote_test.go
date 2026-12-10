package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/bigbases/2pcdl/internal/workload"
	"github.com/bigbases/2pcdl/store"
)

func TestRemotePartitionManagersScaleOut(t *testing.T) {
	ctx := context.Background()
	const parts = 4
	w, err := workload.New("memory", workload.Params{
		Agents:    40,
		DocsPer:   10,
		K:         4,
		TextBytes: 128,
		PartIndex: true,
		Parts:     parts,
	})
	if err != nil {
		t.Fatal(err)
	}
	refs, docs := w.Docs()
	urls := make([]string, parts)
	for p := 0; p < parts; p++ {
		ms := store.NewMemStore()
		var myRefs []store.DocRef
		for i, r := range refs {
			if w.Partition(r, parts) == p {
				myRefs = append(myRefs, r)
				if _, err := ms.PutDoc(ctx, r, docs[i]); err != nil {
					t.Fatal(err)
				}
			}
		}
		snapFn := func(c context.Context, rs []store.DocRef) (map[string]store.Doc, error) {
			out := make(map[string]store.Doc, len(rs))
			for _, ref := range rs {
				d, _, err := ms.GetDoc(c, ref)
				if err != nil {
					return nil, err
				}
				out[ref.Key()] = d
			}
			return out, nil
		}
		h, stopFn, err := newPartitionManagerHandler(ctx, ms, snapFn, w, myRefs, p, parts,
			true, 1, 512, 16, 16, 5*time.Second, 1*time.Second, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(h)
		t.Cleanup(func() {
			srv.Close()
			stopFn()
		})
		urls[p] = srv.URL
	}

	oldStdout := os.Stdout
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = wPipe
	res := result{
		MeasureS: 1.0, Engine: "mem", Workload: "memory", Mode: "pcdl", GC: true, Flushers: 1,
		Parts: parts, Part: -1, Clients: 16, K: 4, Agents: 40, DocsPer: 10, Seed: 1, Audit: true,
	}
	runRemoteManagersClient(ctx, urls, w, refs, docs, res, 0, 0, 800*time.Millisecond, 200*time.Millisecond, 200)
	wPipe.Close()
	os.Stdout = oldStdout

	var buf bytes.Buffer
	_, _ = buf.ReadFrom(rPipe)
	var out map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &out); err != nil {
		t.Fatalf("unmarshal output %q: %v", buf.String(), err)
	}
	if int(out["final_violations"].(float64)) != 0 {
		t.Fatalf("final_violations = %v, detail = %v", out["final_violations"], out["final_detail"])
	}
	if int(out["doc_mismatches"].(float64)) != 0 {
		t.Fatalf("doc_mismatches = %v, detail = %v", out["doc_mismatches"], out["doc_detail"])
	}
	if int(out["records_left"].(float64)) != 0 {
		t.Fatalf("records_left = %v", out["records_left"])
	}
	if int(out["audit_violations"].(float64)) != 0 {
		t.Fatalf("audit_violations = %v", out["audit_violations"])
	}
	if out["committed"].(float64) < 50 {
		t.Fatalf("expected >50 committed consolidations across 4 remote managers, got %v", out["committed"])
	}
}
