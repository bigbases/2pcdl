package store

import (
	"context"
	"fmt"
)

// FieldRange is one conjunct of a predicate: a closed, open, or half-open
// interval over a field. Equality is expressed as [v, v] with both bounds
// inclusive. Nil bounds are unbounded. Values compare as numbers (any
// numeric type) or as strings; a document lacking the field does not match.
type FieldRange struct {
	Field   string `json:"field"`
	Min     any    `json:"min"`
	Max     any    `json:"max"`
	MinIncl bool   `json:"min_incl"`
	MaxIncl bool   `json:"max_incl"`
}

// Eq returns the equality range for value v.
func Eq(field string, v any) FieldRange {
	return FieldRange{Field: field, Min: v, Max: v, MinIncl: true, MaxIncl: true}
}

// Range returns the inclusive range [min, max].
func Range(field string, min, max any) FieldRange {
	return FieldRange{Field: field, Min: min, Max: max, MinIncl: true, MaxIncl: true}
}

// Predicate is a conjunction of field ranges over one index. An empty
// Ranges slice is the whole-index predicate: it matches every document of
// the index (the escalation fallback for queries outside the supported
// subset).
type Predicate struct {
	Index  string       `json:"index"`
	Ranges []FieldRange `json:"ranges"`
}

// Matches reports whether a document (living in the given index) satisfies
// the predicate.
func (p Predicate) Matches(index string, doc Doc) bool {
	if index != p.Index || doc == nil {
		return false
	}
	for _, r := range p.Ranges {
		v, ok := doc[r.Field]
		if !ok || !inRange(v, r) {
			return false
		}
	}
	return true
}

// Overlaps reports whether two predicates could match a common document: a
// conservative test used for reader/reader compatibility (not needed for
// exclusive semantics but kept for completeness).
func (p Predicate) Overlaps(q Predicate) bool {
	if p.Index != q.Index {
		return false
	}
	return true // conservative
}

func inRange(v any, r FieldRange) bool {
	if r.Min != nil {
		c, ok := compare(v, r.Min)
		if !ok || c < 0 || (c == 0 && !r.MinIncl) {
			return false
		}
	}
	if r.Max != nil {
		c, ok := compare(v, r.Max)
		if !ok || c > 0 || (c == 0 && !r.MaxIncl) {
			return false
		}
	}
	return true
}

// compare orders two scalar values, numerically when both are numeric,
// lexicographically when both are strings.
func compare(a, b any) (int, bool) {
	af, aok := toFloat(a)
	bf, bok := toFloat(b)
	if aok && bok {
		switch {
		case af < bf:
			return -1, true
		case af > bf:
			return 1, true
		default:
			return 0, true
		}
	}
	as, aok := a.(string)
	bs, bok := b.(string)
	if aok && bok {
		switch {
		case as < bs:
			return -1, true
		case as > bs:
			return 1, true
		default:
			return 0, true
		}
	}
	return 0, false
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint64:
		return float64(n), true
	case fmt.Stringer:
		return 0, false
	default:
		return 0, false
	}
}

// SearchHit is one search result: the document reference and its content.
type SearchHit struct {
	Ref DocRef
	Doc Doc
}

// Searcher is the optional query capability of a Store, required for
// serializable (phantom-preventing) transactions. All shipped stores
// implement it.
type Searcher interface {
	// Search returns every document of pred.Index currently matching
	// pred, in unspecified order.
	Search(ctx context.Context, pred Predicate) ([]SearchHit, error)
}
