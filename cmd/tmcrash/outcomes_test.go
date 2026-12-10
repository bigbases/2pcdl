package main

import (
	"path/filepath"
	"testing"

	"github.com/bigbases/2pcdl/store"
)

// The marker check must classify an unknown transaction by its markers and
// reject partial application, lost commits, and applied aborts.
func TestReconcileMarkers(t *testing.T) {
	a, b := store.DocRef{Index: "m", ID: "a"}, store.DocRef{Index: "m", ID: "b"}
	refs := []store.DocRef{a, b}
	initial := map[string]store.Doc{a.Key(): {"x": 10.0}, b.Key(): {"x": 10.0}}
	move := map[string]map[string]float64{a.Key(): {"x": -1}, b.Key(): {"x": 1}}
	doc := func(x float64, ids ...string) store.Doc {
		l := []any{}
		for _, id := range ids {
			l = append(l, id)
		}
		return store.Doc{"x": x, markerField: l}
	}
	write := func(t *testing.T, committed *bool) string {
		p := filepath.Join(t.TempDir(), "o.log")
		l, err := newOutcomeLog(p)
		if err != nil {
			t.Fatal(err)
		}
		l.intent("t1", refs, move)
		if committed != nil {
			l.outcome("t1", *committed)
		}
		return p
	}
	yes, no := true, false
	cases := []struct {
		name    string
		outcome *bool
		final   map[string]store.Doc
		ok      bool
		applied int
	}{
		{"unknown applied", nil, map[string]store.Doc{a.Key(): doc(9, "t1"), b.Key(): doc(11, "t1")}, true, 1},
		{"unknown not applied", nil, map[string]store.Doc{a.Key(): doc(10), b.Key(): doc(10)}, true, 0},
		{"partial", nil, map[string]store.Doc{a.Key(): doc(9, "t1"), b.Key(): doc(10)}, false, 0},
		{"lost commit", &yes, map[string]store.Doc{a.Key(): doc(10), b.Key(): doc(10)}, false, 0},
		{"abort applied", &no, map[string]store.Doc{a.Key(): doc(9, "t1"), b.Key(): doc(11, "t1")}, false, 0},
		{"value without marker", nil, map[string]store.Doc{a.Key(): doc(9), b.Key(): doc(11)}, false, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := reconcile(write(t, c.outcome), []string{"x"}, refs, initial, c.final, map[string]bool{})
			if r.ok != c.ok || (c.ok && r.unknownApplied != c.applied) {
				t.Fatalf("ok=%v applied=%d msg=%q, want ok=%v applied=%d", r.ok, r.unknownApplied, r.msg, c.ok, c.applied)
			}
		})
	}
}
