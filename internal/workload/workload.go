// Package workload defines the workloads of the measurement harness. A
// workload owns its documents, generates units (one transaction each, over
// a pre-declared document set), assigns documents to partitions, and checks
// its invariants on a final snapshot.
package workload

import (
	"fmt"
	"math"
	"math/rand"
	"strings"

	"github.com/bigbases/2pcdl/store"
)

// Unit is one transaction of a workload.
type Unit struct {
	Kind string
	Refs []store.DocRef
	// Compute maps the before-images (keyed by DocRef.Key) to the
	// after-images. It must be deterministic given its input and must not
	// keep state, because a baseline may call it again after a retry.
	Compute func(before map[string]store.Doc) (map[string]store.Doc, error)
}

// Workload is one benchmark workload.
type Workload interface {
	Name() string
	// Docs returns every document with its initial content.
	Docs() ([]store.DocRef, []store.Doc)
	// Partition maps a document to one of n partitions.
	Partition(ref store.DocRef, n int) int
	// Next draws a unit whose documents all lie in partition part of n
	// (part < 0: any partition).
	Next(rng *rand.Rand, part, n int) Unit
	// AuditSet draws a document set over which an invariant holds by
	// itself (one agent, one warehouse, or every document), within
	// partition part of n.
	AuditSet(rng *rand.Rand, part, n int) []store.DocRef
	// Check returns the number of violated invariant instances in a
	// snapshot that holds at least the documents of the set it is given,
	// and a short description of the first violation.
	Check(docs map[string]store.Doc, refs []store.DocRef) (int, string)
	// Numeric lists the numeric fields that the per-document
	// reconciliation tracks.
	Numeric() []string
}

// New builds a workload from its name and parameters.
func New(name string, p Params) (Workload, error) {
	switch name {
	case "transfer":
		return &transfer{keys: p.Keys}, nil
	case "memory":
		return newMemory(p), nil
	case "tpcc":
		return newTPCC(p), nil
	}
	return nil, fmt.Errorf("unknown workload %q", name)
}

// Params configure the workloads.
type Params struct {
	Keys       int     // transfer: keyspace size
	Agents     int     // memory: number of agents
	DocsPer    int     // memory: memory documents per agent
	K          int     // memory: documents per consolidation (>= 2)
	Zipf       float64 // memory: skew over agents and documents (0: uniform)
	TextBytes  int     // memory: summary text size
	PartIndex  bool    // memory: place each partition's documents in agent-mem-p<part>
	Parts      int     // number of partitions when PartIndex is true
	Warehouses int     // tpcc
	Customers  int     // tpcc: customers per district
	Items      int     // tpcc: items (stock rows per warehouse)
}

func num(d store.Doc, f string) float64 {
	if d == nil {
		return 0
	}
	switch v := d[f].(type) {
	case float64:
		return v
	case int:
		return float64(v)
	case int64:
		return float64(v)
	}
	return 0
}

func hashPart(s string, n int) int {
	if n <= 1 {
		return 0
	}
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h = (h ^ uint32(s[i])) * 16777619
	}
	return int(h % uint32(n))
}

// ---- transfer ----

const xferIndex = "bench-xfer"

type transfer struct{ keys int }

func (w *transfer) Name() string      { return "transfer" }
func (w *transfer) Numeric() []string { return []string{"bal"} }

func (w *transfer) ref(i int) store.DocRef {
	return store.DocRef{Index: xferIndex, ID: fmt.Sprintf("k%d", i)}
}

func (w *transfer) Docs() ([]store.DocRef, []store.Doc) {
	refs := make([]store.DocRef, w.keys)
	docs := make([]store.Doc, w.keys)
	for i := range refs {
		refs[i] = w.ref(i)
		docs[i] = store.Doc{"bal": 1000.0}
	}
	return refs, docs
}

// Partition: the transfer workload has no natural partition key; it
// supports one partition only.
func (w *transfer) Partition(store.DocRef, int) int { return 0 }

func (w *transfer) Next(rng *rand.Rand, _, _ int) Unit {
	a, b := rng.Intn(w.keys), rng.Intn(w.keys)
	for b == a {
		b = rng.Intn(w.keys)
	}
	ra, rb := w.ref(a), w.ref(b)
	amt := float64(1 + rng.Intn(100))
	return Unit{Kind: "transfer", Refs: []store.DocRef{ra, rb},
		Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
			return map[string]store.Doc{
				ra.Key(): {"bal": num(o[ra.Key()], "bal") - amt},
				rb.Key(): {"bal": num(o[rb.Key()], "bal") + amt},
			}, nil
		}}
}

func (w *transfer) AuditSet(*rand.Rand, int, int) []store.DocRef {
	refs, _ := w.Docs()
	return refs
}

func (w *transfer) Check(docs map[string]store.Doc, refs []store.DocRef) (int, string) {
	sum := 0.0
	for _, r := range refs {
		sum += num(docs[r.Key()], "bal")
	}
	if want := 1000.0 * float64(len(refs)); sum != want {
		return 1, fmt.Sprintf("total %v, want %v", sum, want)
	}
	return 0, ""
}

// ---- agent memory ----

const memIndex = "agent-mem"

// memory models agents that keep their memory as documents and
// periodically consolidate k of them: every source document hands some of
// its facts to a target document, whose summary text is rewritten. The
// number of facts per agent is conserved.
type memory struct {
	p             Params
	agentZ, docZ  *zipf
	initialFacts  float64
	maxMovePerDoc int
}

func newMemory(p Params) *memory {
	if p.K < 2 {
		p.K = 2
	}
	if p.TextBytes <= 0 {
		p.TextBytes = 512
	}
	return &memory{p: p, agentZ: newZipf(p.Agents, p.Zipf), docZ: newZipf(p.DocsPer, p.Zipf),
		initialFacts: 100, maxMovePerDoc: 10}
}

func (w *memory) Name() string      { return "memory" }
func (w *memory) Numeric() []string { return []string{"facts", "rev"} }

func (w *memory) ref(a, d int) store.DocRef {
	ix := memIndex
	if w.p.PartIndex && w.p.Parts > 0 {
		ix = fmt.Sprintf("%s-p%d", memIndex, hashPart(fmt.Sprintf("a%d", a), w.p.Parts))
	}
	return store.DocRef{Index: ix, ID: fmt.Sprintf("a%d-m%d", a, d)}
}

// ConsolidateSpec is the wire-serializable specification of one memory
// consolidation unit, used when clients on a separate host submit units to
// remote partition manager hosts over HTTP.
type ConsolidateSpec struct {
	Refs  []store.DocRef `json:"refs"`
	Fracs []float64      `json:"fracs"`
	Text  string         `json:"text"`
}

// ApplyConsolidate deterministically computes the after-images of spec from o.
func ApplyConsolidate(o map[string]store.Doc, spec ConsolidateSpec) map[string]store.Doc {
	k := len(spec.Refs)
	target := spec.Refs[0]
	out := make(map[string]store.Doc, k)
	moved := 0.0
	for i := 1; i < k; i++ {
		src := o[spec.Refs[i].Key()]
		f := num(src, "facts")
		m := math.Floor(f * spec.Fracs[i])
		if m > f {
			m = f
		}
		moved += m
		out[spec.Refs[i].Key()] = store.Doc{"agent": src["agent"], "facts": f - m,
			"rev": num(src, "rev") + 1, "summary": src["summary"]}
	}
	t := o[target.Key()]
	out[target.Key()] = store.Doc{"agent": t["agent"], "facts": num(t, "facts") + moved,
		"rev": num(t, "rev") + 1, "summary": spec.Text}
	return out
}

// DrawConsolidate draws one memory consolidation specification in partition part of n.
func DrawConsolidate(w Workload, rng *rand.Rand, part, n int) (ConsolidateSpec, bool) {
	mw, ok := w.(*memory)
	if !ok {
		return ConsolidateSpec{}, false
	}
	return mw.drawSpec(rng, part, n), true
}

func (w *memory) drawSpec(rng *rand.Rand, part, n int) ConsolidateSpec {
	a := w.agent(rng, part, n)
	k := w.p.K
	if k > w.p.DocsPer {
		k = w.p.DocsPer
	}
	seen := map[int]bool{}
	var ds []int
	for len(ds) < k {
		d := w.docZ.draw(rng)
		if !seen[d] {
			seen[d] = true
			ds = append(ds, d)
		}
	}
	refs := make([]store.DocRef, k)
	for i, d := range ds {
		refs[i] = w.ref(a, d)
	}
	frac := make([]float64, k)
	for i := 1; i < k; i++ {
		frac[i] = float64(1+rng.Intn(w.maxMovePerDoc)) / 100
	}
	return ConsolidateSpec{Refs: refs, Fracs: frac, Text: randText(rng, w.p.TextBytes)}
}

func agentOf(id string) string { return id[:strings.IndexByte(id, '-')] }

func (w *memory) Docs() ([]store.DocRef, []store.Doc) {
	var refs []store.DocRef
	var docs []store.Doc
	text := strings.Repeat("x", w.p.TextBytes)
	for a := 0; a < w.p.Agents; a++ {
		for d := 0; d < w.p.DocsPer; d++ {
			refs = append(refs, w.ref(a, d))
			docs = append(docs, store.Doc{"agent": float64(a), "facts": w.initialFacts, "rev": 0.0, "summary": text})
		}
	}
	return refs, docs
}

func (w *memory) Partition(ref store.DocRef, n int) int { return hashPart(agentOf(ref.ID), n) }

func (w *memory) agent(rng *rand.Rand, part, n int) int {
	for {
		a := w.agentZ.draw(rng)
		if part < 0 || hashPart(fmt.Sprintf("a%d", a), n) == part {
			return a
		}
	}
}

func (w *memory) Next(rng *rand.Rand, part, n int) Unit {
	spec := w.drawSpec(rng, part, n)
	return Unit{Kind: "consolidate", Refs: spec.Refs,
		Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
			return ApplyConsolidate(o, spec), nil
		}}
}

func (w *memory) AuditSet(rng *rand.Rand, part, n int) []store.DocRef {
	a := w.agent(rng, part, n)
	refs := make([]store.DocRef, w.p.DocsPer)
	for d := range refs {
		refs[d] = w.ref(a, d)
	}
	return refs
}

func (w *memory) Check(docs map[string]store.Doc, refs []store.DocRef) (int, string) {
	per := map[string]float64{}
	cnt := map[string]int{}
	for _, r := range refs {
		ag := agentOf(r.ID)
		per[ag] += num(docs[r.Key()], "facts")
		cnt[ag]++
	}
	bad, first := 0, ""
	for ag, s := range per {
		if want := w.initialFacts * float64(cnt[ag]); s != want {
			bad++
			if first == "" {
				first = fmt.Sprintf("agent %s holds %v facts, want %v", ag, s, want)
			}
		}
	}
	return bad, first
}

func randText(rng *rand.Rand, n int) string {
	const alpha = "abcdefghijklmnopqrstuvwxyz "
	b := make([]byte, n)
	for i := range b {
		b[i] = alpha[rng.Intn(len(alpha))]
	}
	return string(b)
}

// zipf draws ranks in [0, n) with P(i) proportional to 1/(i+1)^s; s = 0 is
// uniform. Ranks are mapped through a fixed permutation so that hot items
// are spread over the keyspace and the partitions.
type zipf struct {
	cdf  []float64
	perm []int
}

func newZipf(n int, s float64) *zipf {
	if n < 1 {
		n = 1
	}
	z := &zipf{cdf: make([]float64, n), perm: rand.New(rand.NewSource(7)).Perm(n)}
	sum := 0.0
	for i := 0; i < n; i++ {
		sum += 1 / math.Pow(float64(i+1), s)
		z.cdf[i] = sum
	}
	for i := range z.cdf {
		z.cdf[i] /= sum
	}
	return z
}

func (z *zipf) draw(rng *rand.Rand) int {
	u := rng.Float64()
	lo, hi := 0, len(z.cdf)-1
	for lo < hi {
		mid := (lo + hi) / 2
		if z.cdf[mid] < u {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return z.perm[lo]
}
