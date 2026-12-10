package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"

	"github.com/bigbases/2pcdl/store"
)

// outcomeLog records, per transaction, the change it intends (written
// before its record exists, so before any of its writes) and its outcome as
// reported by the manager. Each line is one write(2) to an O_APPEND file,
// so a line that was written survives the abrupt exit of the process.
type outcomeLog struct {
	mu sync.Mutex
	f  *os.File
}

type logLine struct {
	T  string                        `json:"t"` // "intent" or "outcome"
	ID string                        `json:"id"`
	D  map[string]map[string]float64 `json:"d,omitempty"`
	R  []string                      `json:"r,omitempty"` // the documents it writes
	C  bool                          `json:"c,omitempty"`
}

func newOutcomeLog(path string) (*outcomeLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &outcomeLog{f: f}, nil
}

func (l *outcomeLog) write(v logLine) {
	b, _ := json.Marshal(v)
	b = append(b, '\n')
	l.mu.Lock()
	_, _ = l.f.Write(b)
	l.mu.Unlock()
}

func (l *outcomeLog) intent(id string, refs []store.DocRef, d map[string]map[string]float64) {
	keys := make([]string, len(refs))
	for i, r := range refs {
		keys[i] = r.Key()
	}
	l.write(logLine{T: "intent", ID: id, R: keys, D: d})
}

// markerField holds, in every document, the IDs of the transactions whose
// writes it carries: each transaction appends its ID to the list it read.
// A document's list therefore names exactly the transactions applied to
// the value it holds, and a transaction applied entirely appears in all of
// its documents.
const markerField = "txns"

func markers(d store.Doc) []string {
	if d == nil {
		return nil
	}
	l, _ := d[markerField].([]any)
	out := make([]string, 0, len(l))
	for _, v := range l {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// withMarker returns after with id appended to every written document's
// marker list, starting from the list of its before-image.
func withMarker(id string, before, after map[string]store.Doc) map[string]store.Doc {
	out := make(map[string]store.Doc, len(after))
	for k, a := range after {
		if a == nil {
			out[k] = nil
			continue
		}
		d := store.Doc{}
		for f, v := range a {
			d[f] = v
		}
		l := []any{}
		for _, s := range markers(before[k]) {
			l = append(l, s)
		}
		d[markerField] = append(l, id)
		out[k] = d
	}
	return out
}

func (l *outcomeLog) outcome(id string, committed bool) {
	l.write(logLine{T: "outcome", ID: id, C: committed})
}

func num(d store.Doc, f string) float64 {
	if d == nil {
		return 0
	}
	if v, ok := d[f].(float64); ok {
		return v
	}
	return 0
}

// deltas returns the numeric change per document and field.
func deltas(fields []string, before, after map[string]store.Doc) map[string]map[string]float64 {
	out := map[string]map[string]float64{}
	for k, a := range after {
		for _, f := range fields {
			if d := num(a, f) - num(before[k], f); d != 0 {
				if out[k] == nil {
					out[k] = map[string]float64{}
				}
				out[k][f] = d
			}
		}
	}
	return out
}

type reconResult struct {
	acked, ackedAborts, recCommits, recAborts, unknown, unknownApplied int
	markerPartial, markerLostCommit, markerAbortSeen                   int
	ok                                                                 bool
	msg                                                                string
}

// reconcile checks the final documents against the outcome log, the
// outcomes of recovery, and the effect markers. Per transaction: its marker
// must be in all of its documents or in none (no partial application);
// every commit acknowledged before the crash or chosen by recovery must be
// in all; every abort in none; a transaction whose outcome the crash left
// unknown is classified as applied or not by its markers. Per document:
// its value must equal its initial value plus the changes of exactly the
// transactions whose markers it carries.
func reconcile(path string, fields []string, refs []store.DocRef, initial, final map[string]store.Doc, rec map[string]bool) reconResult {
	var r reconResult
	f, err := os.Open(path)
	if err != nil {
		r.msg = "no outcome log: " + err.Error()
		return r
	}
	defer f.Close()
	intent := map[string]map[string]map[string]float64{}
	targets := map[string][]string{}
	outcome := map[string]bool{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var l logLine
		if json.Unmarshal(sc.Bytes(), &l) != nil {
			continue // a torn last line
		}
		switch l.T {
		case "intent":
			intent[l.ID] = l.D
			targets[l.ID] = l.R
		case "outcome":
			outcome[l.ID] = l.C
		}
	}
	committed := map[string]bool{}
	for id, c := range outcome {
		if c {
			committed[id] = true
			r.acked++
		} else {
			r.ackedAborts++
		}
	}
	for id, c := range rec {
		if _, seen := outcome[id]; seen {
			continue
		}
		if c {
			committed[id] = true
			r.recCommits++
		} else {
			r.recAborts++
		}
	}
	var unknown []string
	for id := range intent {
		if _, ok := outcome[id]; ok {
			continue
		}
		if _, ok := rec[id]; ok {
			continue
		}
		unknown = append(unknown, id)
	}
	sort.Strings(unknown)
	r.unknown = len(unknown)
	// Effect markers: per transaction, in how many of its documents its
	// marker is.
	have := map[string]map[string]bool{} // doc -> marker set
	for _, ref := range refs {
		k := ref.Key()
		have[k] = map[string]bool{}
		for _, id := range markers(final[k]) {
			have[k][id] = true
		}
	}
	applied := func(id string) (all, none bool) {
		all, none = true, true
		for _, k := range targets[id] {
			if have[k][id] {
				none = false
			} else {
				all = false
			}
		}
		return
	}
	for id := range intent {
		all, none := applied(id)
		if !all && !none {
			r.markerPartial++
			continue
		}
		c, known := committed[id]
		_, decided := outcome[id]
		if _, ok := rec[id]; ok {
			decided = true
		}
		switch {
		case known && c && !all:
			r.markerLostCommit++
		case decided && !c && all:
			r.markerAbortSeen++
		case !decided && all:
			r.unknownApplied++
		}
	}
	// Every document's value must be its initial value plus the changes of
	// exactly the transactions whose marker it carries.
	diff := 0
	for _, ref := range refs {
		k := ref.Key()
		for _, fl := range fields {
			exp := num(initial[k], fl)
			for id := range have[k] {
				exp += intent[id][k][fl]
			}
			if math.Abs(num(final[k], fl)-exp) > 1e-6 {
				diff++
			}
		}
	}
	r.ok = diff == 0 && r.markerPartial == 0 && r.markerLostCommit == 0 && r.markerAbortSeen == 0
	if !r.ok {
		r.msg = fmt.Sprintf("%d document fields differ from their markers' changes; %d partial, %d lost commits, %d aborts applied",
			diff, r.markerPartial, r.markerLostCommit, r.markerAbortSeen)
	}
	return r
}
