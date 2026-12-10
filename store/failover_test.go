package store

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestCHStoreFailoverEnablesSequentialConsistencyWithoutResendingInserts(t *testing.T) {
	var seenSeqConsist atomic.Int32
	var s2Inserts atomic.Int32
	s2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("select_sequential_consistency") == "1" {
			seenSeqConsist.Add(1)
		}
		sqlQ := q.Get("query")
		if len(sqlQ) >= 6 && sqlQ[:6] == "INSERT" {
			s2Inserts.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer s2.Close()

	// Dead first endpoint (closed immediately) + live second endpoint.
	s1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	deadURL := s1.URL
	s1.Close()

	ch := NewCHStore(deadURL)
	ch.Cluster = "pcdl"
	ch.Endpoints = []string{deadURL, s2.URL}
	ch.created["docs"] = true

	// 1. An INSERT against dead s1 must NOT be resent automatically, but MUST advance ActiveURL to s2.
	err := ch.insertRow(context.Background(), "docs", chRow{ID: "k1", Doc: `{"x":1}`, Version: 1})
	if err == nil {
		t.Fatalf("expected insert against dead primary to return unknown-outcome transport error")
	}
	if s2Inserts.Load() != 0 {
		t.Fatalf("insert must never be resent automatically on transport error, got %d", s2Inserts.Load())
	}
	if ch.ActiveURL() != s2.URL || ch.Failovers.Load() != 1 {
		t.Fatalf("expected failover to s2, got active=%s failovers=%d", ch.ActiveURL(), ch.Failovers.Load())
	}

	// 2. Subsequent SELECTs must go to s2 with select_sequential_consistency=1.
	_, _, err = ch.GetDoc(context.Background(), DocRef{Index: "docs", ID: "k1"})
	if err != nil {
		t.Fatalf("GetDoc after failover failed: %v", err)
	}
	if seenSeqConsist.Load() == 0 {
		t.Fatalf("expected select_sequential_consistency=1 on SELECT after replica failover")
	}
}

func TestESStoreFailoverNeverResendsBulk(t *testing.T) {
	var s2Bulk atomic.Int32
	s2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_bulk" {
			s2Bulk.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"found":false}`))
	}))
	defer s2.Close()

	s1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	deadURL := s1.URL
	s1.Close()

	es := NewESStore(deadURL)
	es.Endpoints = []string{deadURL, s2.URL}

	// _bulk on dead node must fail without resending to s2, while advancing ActiveURL to s2.
	_, err := es.Apply(context.Background(), []WriteOp{{Kind: OpPutDoc, Ref: DocRef{Index: "ix", ID: "1"}, Doc: Doc{"a": 1}}})
	if err == nil {
		t.Fatalf("expected bulk against dead node to return transport error")
	}
	if s2Bulk.Load() != 0 {
		t.Fatalf("bulk must not be resent automatically, got %d", s2Bulk.Load())
	}
	if es.ActiveURL() != s2.URL {
		t.Fatalf("expected ActiveURL to switch to s2, got %s", es.ActiveURL())
	}

	// Subsequent GetDoc succeeds on s2.
	_, _, err = es.GetDoc(context.Background(), DocRef{Index: "ix", ID: "1"})
	if err != nil {
		t.Fatalf("GetDoc on s2 failed: %v", err)
	}
}
