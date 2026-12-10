package workload

import (
	"fmt"
	"math/rand"
	"strconv"
	"strings"

	"github.com/bigbases/2pcdl/store"
)

// tpcc is a TPC-C-derived workload: the Payment transaction (customer by
// identifier) and the stock and district part of New-Order, both on the
// home warehouse. Every document set is known before the transaction
// starts. It is not TPC-C: the order, order-line, new-order, and history
// rows are not written, customers are never selected by last name, and
// there are no remote warehouses.
//
// Invariants checked per warehouse:
//
//	C1 (TPC-C consistency condition 1): W_YTD = sum of D_YTD.
//	C2 (derived): sum of S_YTD over the warehouse's stock = sum of
//	   D_ORDERED (quantity ordered through the district) over its
//	   districts, and the number of order lines matches likewise.
type tpcc struct{ p Params }

const (
	tpccW = "tpcc-w"
	tpccD = "tpcc-d"
	tpccC = "tpcc-c"
	tpccS = "tpcc-s"
	nDist = 10
)

func newTPCC(p Params) *tpcc {
	if p.Customers <= 0 {
		p.Customers = 300
	}
	if p.Items <= 0 {
		p.Items = 1000
	}
	return &tpcc{p: p}
}

func (w *tpcc) Name() string { return "tpcc" }
func (w *tpcc) Numeric() []string {
	return []string{"ytd", "bal", "ytd_payment", "payment_cnt", "next_o_id", "ordered", "lines", "qty", "s_ytd", "order_cnt"}
}

func wRef(wh int) store.DocRef { return store.DocRef{Index: tpccW, ID: fmt.Sprintf("w%d", wh)} }
func dRef(wh, d int) store.DocRef {
	return store.DocRef{Index: tpccD, ID: fmt.Sprintf("w%d-d%d", wh, d)}
}
func cRef(wh, d, c int) store.DocRef {
	return store.DocRef{Index: tpccC, ID: fmt.Sprintf("w%d-d%d-c%d", wh, d, c)}
}
func sRef(wh, i int) store.DocRef {
	return store.DocRef{Index: tpccS, ID: fmt.Sprintf("w%d-i%d", wh, i)}
}

func whOf(id string) int {
	s := id[1:]
	if j := strings.IndexByte(s, '-'); j >= 0 {
		s = s[:j]
	}
	n, _ := strconv.Atoi(s)
	return n
}

func (w *tpcc) Docs() ([]store.DocRef, []store.Doc) {
	var refs []store.DocRef
	var docs []store.Doc
	for wh := 0; wh < w.p.Warehouses; wh++ {
		refs = append(refs, wRef(wh))
		docs = append(docs, store.Doc{"ytd": 300000.0})
		for d := 0; d < nDist; d++ {
			refs = append(refs, dRef(wh, d))
			docs = append(docs, store.Doc{"ytd": 30000.0, "next_o_id": 3001.0, "ordered": 0.0, "lines": 0.0})
			for c := 0; c < w.p.Customers; c++ {
				refs = append(refs, cRef(wh, d, c))
				docs = append(docs, store.Doc{"bal": -10.0, "ytd_payment": 10.0, "payment_cnt": 1.0})
			}
		}
		for i := 0; i < w.p.Items; i++ {
			refs = append(refs, sRef(wh, i))
			docs = append(docs, store.Doc{"qty": float64(10 + (i*7919)%91), "s_ytd": 0.0, "order_cnt": 0.0})
		}
	}
	return refs, docs
}

func (w *tpcc) Partition(ref store.DocRef, n int) int {
	return hashPart(fmt.Sprintf("w%d", whOf(ref.ID)), n)
}

func (w *tpcc) warehouse(rng *rand.Rand, part, n int) int {
	for {
		wh := rng.Intn(w.p.Warehouses)
		if part < 0 || hashPart(fmt.Sprintf("w%d", wh), n) == part {
			return wh
		}
	}
}

func (w *tpcc) Next(rng *rand.Rand, part, n int) Unit {
	wh := w.warehouse(rng, part, n)
	d := rng.Intn(nDist)
	if rng.Intn(2) == 0 {
		return w.payment(rng, wh, d)
	}
	return w.newOrder(rng, wh, d)
}

func (w *tpcc) payment(rng *rand.Rand, wh, d int) Unit {
	c := rng.Intn(w.p.Customers)
	h := float64(1 + rng.Intn(5000)) // whole units keep the float sums exact
	rw, rd, rc := wRef(wh), dRef(wh, d), cRef(wh, d, c)
	return Unit{Kind: "payment", Refs: []store.DocRef{rw, rd, rc},
		Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
			W, D, C := o[rw.Key()], o[rd.Key()], o[rc.Key()]
			nd := store.Doc{}
			for k, v := range D {
				nd[k] = v
			}
			nd["ytd"] = num(D, "ytd") + h
			return map[string]store.Doc{
				rw.Key(): {"ytd": num(W, "ytd") + h},
				rd.Key(): nd,
				rc.Key(): {"bal": num(C, "bal") - h, "ytd_payment": num(C, "ytd_payment") + h,
					"payment_cnt": num(C, "payment_cnt") + 1},
			}, nil
		}}
}

func (w *tpcc) newOrder(rng *rand.Rand, wh, d int) Unit {
	nl := 5 + rng.Intn(11)
	seen := map[int]bool{}
	items := make([]int, 0, nl)
	for len(items) < nl {
		i := rng.Intn(w.p.Items)
		if !seen[i] {
			seen[i] = true
			items = append(items, i)
		}
	}
	qty := make([]float64, nl)
	for i := range qty {
		qty[i] = float64(1 + rng.Intn(10))
	}
	rd := dRef(wh, d)
	refs := []store.DocRef{rd}
	for _, i := range items {
		refs = append(refs, sRef(wh, i))
	}
	return Unit{Kind: "neworder", Refs: refs,
		Compute: func(o map[string]store.Doc) (map[string]store.Doc, error) {
			D := o[rd.Key()]
			out := map[string]store.Doc{}
			total := 0.0
			for j, i := range items {
				r := sRef(wh, i)
				S := o[r.Key()]
				q := num(S, "qty")
				if q-qty[j] >= 10 {
					q -= qty[j]
				} else {
					q += 91 - qty[j]
				}
				total += qty[j]
				out[r.Key()] = store.Doc{"qty": q, "s_ytd": num(S, "s_ytd") + qty[j], "order_cnt": num(S, "order_cnt") + 1}
			}
			out[rd.Key()] = store.Doc{"ytd": num(D, "ytd"), "next_o_id": num(D, "next_o_id") + 1,
				"ordered": num(D, "ordered") + total, "lines": num(D, "lines") + float64(nl)}
			return out, nil
		}}
}

func (w *tpcc) AuditSet(rng *rand.Rand, part, n int) []store.DocRef {
	wh := w.warehouse(rng, part, n)
	refs := []store.DocRef{wRef(wh)}
	for d := 0; d < nDist; d++ {
		refs = append(refs, dRef(wh, d))
	}
	for i := 0; i < w.p.Items; i++ {
		refs = append(refs, sRef(wh, i))
	}
	return refs
}

func (w *tpcc) Check(docs map[string]store.Doc, refs []store.DocRef) (int, string) {
	type acc struct{ wytd, dytd, ordered, lines, sytd, cnt float64 }
	per := map[int]*acc{}
	get := func(wh int) *acc {
		if per[wh] == nil {
			per[wh] = &acc{}
		}
		return per[wh]
	}
	for _, r := range refs {
		d := docs[r.Key()]
		a := get(whOf(r.ID))
		switch r.Index {
		case tpccW:
			a.wytd += num(d, "ytd") - 300000
		case tpccD:
			a.dytd += num(d, "ytd") - 30000
			a.ordered += num(d, "ordered")
			a.lines += num(d, "lines")
		case tpccS:
			a.sytd += num(d, "s_ytd")
			a.cnt += num(d, "order_cnt")
		}
	}
	bad, first := 0, ""
	for wh, a := range per {
		if diff := a.wytd - a.dytd; diff > 1e-6 || diff < -1e-6 {
			bad++
			if first == "" {
				first = fmt.Sprintf("w%d: W_YTD - sum D_YTD = %v (C1)", wh, diff)
			}
		}
		if a.sytd != a.ordered || a.cnt != a.lines {
			bad++
			if first == "" {
				first = fmt.Sprintf("w%d: S_YTD %v vs ordered %v, order lines %v vs %v (C2)", wh, a.sytd, a.ordered, a.cnt, a.lines)
			}
		}
	}
	return bad, first
}
