package store

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
)

// Search implements the Searcher capability by translating the predicate
// algebra into an Elasticsearch bool query of range/term clauses. The
// whole-index predicate translates to match_all. An explicit _refresh of
// the index runs first, so the search observes every acknowledged write.
func (e *ESStore) Search(ctx context.Context, pred Predicate) ([]SearchHit, error) {
	if err := e.refreshIndex(ctx, pred.Index); err != nil {
		return nil, err
	}
	var must []any
	for _, r := range pred.Ranges {
		if r.Min != nil && r.Max != nil && r.MinIncl && r.MaxIncl &&
			fmt.Sprintf("%v", r.Min) == fmt.Sprintf("%v", r.Max) {
			must = append(must, map[string]any{"term": map[string]any{r.Field: r.Min}})
			continue
		}
		rng := map[string]any{}
		if r.Min != nil {
			if r.MinIncl {
				rng["gte"] = r.Min
			} else {
				rng["gt"] = r.Min
			}
		}
		if r.Max != nil {
			if r.MaxIncl {
				rng["lte"] = r.Max
			} else {
				rng["lt"] = r.Max
			}
		}
		must = append(must, map[string]any{"range": map[string]any{r.Field: rng}})
	}
	// Tombstones are excluded in the query, so they never take a hit slot.
	q := map[string]any{"must_not": []any{map[string]any{"term": map[string]any{esTombField: true}}}}
	if len(must) > 0 {
		q["must"] = must
	}
	query := map[string]any{"bool": q}
	body := map[string]any{"size": 10000, "query": query}

	path := "/" + url.PathEscape(pred.Index) + "/_search"
	code, data, err := e.do(ctx, http.MethodPost, path, body)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNotFound { // index not created yet: empty result
		return nil, nil
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("es: search %s: status %d: %s", pred.Index, code, data)
	}
	var r struct {
		Hits struct {
			Hits []struct {
				ID     string          `json:"_id"`
				Source json.RawMessage `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	out := make([]SearchHit, 0, len(r.Hits.Hits))
	for _, h := range r.Hits.Hits {
		var doc Doc
		if err := json.Unmarshal(h.Source, &doc); err != nil {
			return nil, err
		}
		out = append(out, SearchHit{Ref: DocRef{Index: pred.Index, ID: h.ID}, Doc: doc})
	}
	return out, nil
}
