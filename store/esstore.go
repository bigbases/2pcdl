package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// ESStore is the Elasticsearch/OpenSearch implementation of Store (the "API
// Wrapper" of the paper). It speaks the REST API directly with no external
// dependencies.
//
// Durability and ordering: Elasticsearch acknowledges a write after it is
// fsynced to the translog (index.translog.durability=request, the default)
// and applied on all in-sync copies, which satisfies the ack-before-return
// contract of the write-ordering invariant. Point reads (GetDoc) use the
// realtime GET API, which reads through the translog, so read-your-writes
// holds without forcing an index refresh on every write. Searches are the
// only refresh-dependent operation; Search and ListMeta therefore issue an
// explicit _refresh of the target index first, so they observe every
// acknowledged write. Conditional writes map to if_seq_no/if_primary_term
// (requirement R3).
type ESStore struct {
	// BaseURL is the cluster endpoint, e.g. "http://localhost:9200".
	BaseURL string
	// Endpoints optionally lists multiple node URLs for endpoint failover
	// (and round-robin coordinating-node load balancing when RoundRobin is true).
	Endpoints []string
	// RoundRobin distributes requests evenly across Endpoints.
	RoundRobin bool
	// MetaIndex holds the transaction records (default "2pcdl-meta").
	// Partitioned managers use one index each.
	MetaIndex string
	// Client defaults to SharedClient.
	Client *http.Client
	// Username/Password enable basic auth when non-empty.
	Username, Password string
	// PhysicalDeletes disables document tombstones for the E15 control
	// experiment (Section 6.5): deletes remove the document physically and
	// OpFence is skipped, exposing rolled-back delayed creates.
	PhysicalDeletes bool

	epMu      sync.RWMutex
	epIdx     int
	rr        atomic.Uint64
	Failovers atomic.Int64

	// Rejected counts bulk items the engine rejected with 429 (and that
	// Apply resent).
	Rejected atomic.Int64
}

// NewESStore returns an ESStore with default index names.
func NewESStore(baseURL string) *ESStore {
	return &ESStore{
		BaseURL:   baseURL,
		MetaIndex: "2pcdl-meta",
	}
}

func (e *ESStore) client() *http.Client {
	if e.Client != nil {
		return e.Client
	}
	return SharedClient
}

// ActiveURL returns the currently selected Elasticsearch node URL.
func (e *ESStore) ActiveURL() string {
	e.epMu.RLock()
	defer e.epMu.RUnlock()
	if len(e.Endpoints) > 0 {
		if e.RoundRobin && len(e.Endpoints) > 1 {
			return e.Endpoints[int(e.rr.Add(1)-1)%len(e.Endpoints)]
		}
		if e.epIdx < len(e.Endpoints) {
			return e.Endpoints[e.epIdx]
		}
	}
	return e.BaseURL
}

// FailoverFrom advances to the next Elasticsearch endpoint if curURL is still active.
func (e *ESStore) FailoverFrom(badURL string) bool {
	e.epMu.Lock()
	defer e.epMu.Unlock()
	if len(e.Endpoints) <= 1 {
		return false
	}
	if e.Endpoints[e.epIdx] != badURL {
		return true
	}
	e.epIdx = (e.epIdx + 1) % len(e.Endpoints)
	e.BaseURL = e.Endpoints[e.epIdx]
	e.Failovers.Add(1)
	return true
}

type esDocResponse struct {
	Found       bool            `json:"found"`
	Source      json.RawMessage `json:"_source"`
	SeqNo       int64           `json:"_seq_no"`
	PrimaryTerm int64           `json:"_primary_term"`
}

type esWriteResponse struct {
	SeqNo       int64  `json:"_seq_no"`
	PrimaryTerm int64  `json:"_primary_term"`
	Result      string `json:"result"`
}

// do issues one request, retrying transient failures (network errors, 429
// too-many-requests, 503) with bounded backoff. Every 2PCDL operation is
// safe to retry: plain writes are idempotent whole-document puts,
// conditional writes are version-guarded, and deletes tolerate repetition.
func (e *ESStore) do(ctx context.Context, method, path string, body any) (int, []byte, error) {
	var payload []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		payload = b
	}
	backoff := []time.Duration{0, 50 * time.Millisecond, 200 * time.Millisecond, 800 * time.Millisecond}
	var lastErr error
	for attempt, wait := range backoff {
		if wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return 0, nil, ctx.Err()
			}
		}
		var rd io.Reader
		if payload != nil {
			rd = bytes.NewReader(payload)
		}
		curURL := e.ActiveURL()
		req, err := http.NewRequestWithContext(ctx, method, curURL+path, rd)
		if err != nil {
			return 0, nil, err
		}
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if e.Username != "" {
			req.SetBasicAuth(e.Username, e.Password)
		}
		resp, err := e.client().Do(req)
		if err != nil {
			if ctx.Err() == nil {
				e.FailoverFrom(curURL)
			}
			lastErr = err
			continue // transient network failure
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			if method != http.MethodGet && method != http.MethodHead {
				return 0, nil, err
			}
			lastErr = err
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			lastErr = fmt.Errorf("es: status %d (attempt %d): %s", resp.StatusCode, attempt+1, data)
			continue
		}
		return resp.StatusCode, data, nil
	}
	return 0, nil, fmt.Errorf("es: retries exhausted: %w", lastErr)
}

func docPath(index, id string) string {
	return "/" + url.PathEscape(index) + "/_doc/" + url.PathEscape(id)
}

// esTombField marks a document tombstone. Elasticsearch keeps no version for
// an absent document, so a delayed create of a document that a rollback or a
// delete removed would succeed. 2PCDL therefore never removes a transactional
// document: a delete overwrites it with a tombstone, conditional on the
// version read, and a rollback that finds a created document still absent
// creates the tombstone (create-only). A delayed create then fails against
// it, and a delayed conditional write fails on the tombstone's newer version.
// Reads treat a tombstone as absent but return its version, so the next
// transaction that creates the document overwrites it conditionally. Like
// ClickHouse's deletion rows, tombstones are kept.
const esTombField = "pcdl_tombstone"

var esTomb = Doc{esTombField: true}

// isTomb reports whether a document source is a tombstone.
func isTomb(d Doc) bool {
	v, ok := d[esTombField].(bool)
	return ok && v
}

func (e *ESStore) GetDoc(ctx context.Context, ref DocRef) (Doc, Version, error) {
	code, body, err := e.do(ctx, http.MethodGet, docPath(ref.Index, ref.ID), nil)
	if err != nil {
		return nil, Version{}, err
	}
	if code == http.StatusNotFound {
		return nil, Version{}, nil
	}
	if code != http.StatusOK {
		return nil, Version{}, fmt.Errorf("es: get %s: status %d: %s", ref.Key(), code, body)
	}
	var r esDocResponse
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, Version{}, err
	}
	var doc Doc
	if err := json.Unmarshal(r.Source, &doc); err != nil {
		return nil, Version{}, err
	}
	if isTomb(doc) {
		doc = nil
	}
	return doc, Version{SeqNo: r.SeqNo, PrimaryTerm: r.PrimaryTerm}, nil
}

func (e *ESStore) putDoc(ctx context.Context, ref DocRef, doc Doc, cond *Version) (Version, error) {
	path := docPath(ref.Index, ref.ID)
	if cond != nil {
		if cond.Exists() {
			path += "?if_seq_no=" + strconv.FormatInt(cond.SeqNo, 10) +
				"&if_primary_term=" + strconv.FormatInt(cond.PrimaryTerm, 10)
		} else {
			// Create-only semantics for "must not exist".
			path = "/" + url.PathEscape(ref.Index) + "/_create/" + url.PathEscape(ref.ID)
		}
	}
	code, body, err := e.do(ctx, http.MethodPut, path, doc)
	if err != nil {
		return Version{}, err
	}
	if code == http.StatusConflict {
		return Version{}, ErrVersionConflict
	}
	if code != http.StatusOK && code != http.StatusCreated {
		return Version{}, fmt.Errorf("es: put %s: status %d: %s", ref.Key(), code, body)
	}
	var r esWriteResponse
	if err := json.Unmarshal(body, &r); err != nil {
		return Version{}, err
	}
	return Version{SeqNo: r.SeqNo, PrimaryTerm: r.PrimaryTerm}, nil
}

func (e *ESStore) PutDoc(ctx context.Context, ref DocRef, doc Doc) (Version, error) {
	return e.putDoc(ctx, ref, doc, nil)
}

func (e *ESStore) PutDocIf(ctx context.Context, ref DocRef, doc Doc, v Version) (Version, error) {
	return e.putDoc(ctx, ref, doc, &v)
}

// DeleteDocIf overwrites the document with a tombstone, conditionally on v
// (or physically deletes it when PhysicalDeletes is set for the E15 control).
func (e *ESStore) DeleteDocIf(ctx context.Context, ref DocRef, v Version) error {
	if !v.Exists() {
		return ErrVersionConflict
	}
	if e.PhysicalDeletes {
		path := docPath(ref.Index, ref.ID) + "?if_seq_no=" + strconv.FormatInt(v.SeqNo, 10) +
			"&if_primary_term=" + strconv.FormatInt(v.PrimaryTerm, 10)
		code, body, err := e.do(ctx, http.MethodDelete, path, nil)
		if err != nil {
			return err
		}
		if code == http.StatusConflict || code == http.StatusNotFound {
			return ErrVersionConflict
		}
		if code != http.StatusOK {
			return fmt.Errorf("es: delete %s: status %d: %s", ref.Key(), code, body)
		}
		return nil
	}
	_, err := e.putDoc(ctx, ref, esTomb, &v)
	return err
}

func (e *ESStore) DeleteDoc(ctx context.Context, ref DocRef) error {
	code, body, err := e.do(ctx, http.MethodDelete, docPath(ref.Index, ref.ID), nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK && code != http.StatusNotFound { // 404: idempotent no-op
		return fmt.Errorf("es: delete %s: status %d: %s", ref.Key(), code, body)
	}
	return nil
}

// Metadata records are stored as an opaque JSON blob in a single field
// rather than as a dynamically mapped object: the document images inside
// TxnMeta are keyed by document reference, and letting Elasticsearch map
// every distinct key as a new field would explode the metadata index's
// mapping past index.mapping.total_fields.limit under real keyspaces. The
// wrapper owns the serialization, exactly as it would on engines without
// dynamic mapping.
//
// ESMetaMapping is the record index mapping: the blob is kept in _source
// only. The layer reads records by id and lists them with match_all, so
// nothing searches the blob, and dynamic mapping would index it as
// analyzed text.
const ESMetaMapping = `{"dynamic":false,"properties":{"blob":{"type":"keyword","index":false,"doc_values":false}}}`

func (e *ESStore) PutMeta(ctx context.Context, meta TxnMeta) error {
	blob, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	_, err = e.putDoc(ctx, DocRef{Index: e.MetaIndex, ID: meta.TxnID}, Doc{"blob": string(blob)}, nil)
	return err
}

// PutMetaIf is the fenced form of PutMeta: if_seq_no/if_primary_term on
// the metadata document (or _create for a zero version).
func (e *ESStore) PutMetaIf(ctx context.Context, meta TxnMeta, v Version) (Version, error) {
	blob, err := json.Marshal(meta)
	if err != nil {
		return Version{}, err
	}
	return e.putDoc(ctx, DocRef{Index: e.MetaIndex, ID: meta.TxnID}, Doc{"blob": string(blob)}, &v)
}

func toDoc(v any) Doc {
	b, _ := json.Marshal(v)
	var d Doc
	_ = json.Unmarshal(b, &d)
	return d
}

func (e *ESStore) GetMeta(ctx context.Context, txnID string) (TxnMeta, error) {
	doc, ver, err := e.GetDoc(ctx, DocRef{Index: e.MetaIndex, ID: txnID})
	if err != nil {
		return TxnMeta{}, err
	}
	if !ver.Exists() && doc == nil {
		return TxnMeta{}, ErrNotFound
	}
	meta, err := metaFromBlobDoc(doc)
	meta.Ver = ver
	return meta, err
}

// metaFromBlobDoc decodes a {"blob": "<json>"} metadata document.
func metaFromBlobDoc(doc Doc) (TxnMeta, error) {
	blob, ok := doc["blob"].(string)
	if !ok {
		return TxnMeta{}, fmt.Errorf("es: metadata document has no blob field")
	}
	var meta TxnMeta
	if err := json.Unmarshal([]byte(blob), &meta); err != nil {
		return TxnMeta{}, err
	}
	return meta, nil
}

// metaFromDoc tolerates stores that return the meta object directly as a
// document rather than as an opaque blob field.
func metaFromDoc(doc Doc) (TxnMeta, error) {
	b, err := json.Marshal(doc)
	if err != nil {
		return TxnMeta{}, err
	}
	var meta TxnMeta
	if err := json.Unmarshal(b, &meta); err != nil {
		return TxnMeta{}, err
	}
	return meta, nil
}

// shardsResult is the "_shards" header of refresh and search responses.
type shardsResult struct {
	Shards struct {
		Failed int `json:"failed"`
	} `json:"_shards"`
	TimedOut bool `json:"timed_out"`
}

// refreshIndex makes every acknowledged write of the index visible to
// search. A 404 (index not created yet) is not an error; a refresh that
// failed on any shard is, because a search after it may miss writes.
func (e *ESStore) refreshIndex(ctx context.Context, index string) error {
	code, body, err := e.do(ctx, http.MethodPost, "/"+url.PathEscape(index)+"/_refresh", nil)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound {
		return nil
	}
	if code != http.StatusOK {
		return fmt.Errorf("es: refresh %s: status %d: %s", index, code, body)
	}
	var r shardsResult
	if err := json.Unmarshal(body, &r); err != nil {
		return err
	}
	if r.Shards.Failed > 0 {
		return fmt.Errorf("es: refresh %s: %d shards failed: %s", index, r.Shards.Failed, body)
	}
	return nil
}

// ListMeta pages through every record with the scroll API, 1,000 per page,
// after an explicit refresh, so it returns all acknowledged records however
// many there are. It fails closed: a refresh or a page that reports a
// failed shard or a timeout, or a lost scroll context, is an error, never a
// shorter listing, so recovery never runs on an incomplete set of records.
func (e *ESStore) ListMeta(ctx context.Context) ([]TxnMeta, error) {
	if err := e.refreshIndex(ctx, e.MetaIndex); err != nil {
		return nil, err
	}
	type page struct {
		ScrollID string `json:"_scroll_id"`
		Hits     struct {
			Hits []struct {
				Source      json.RawMessage `json:"_source"`
				SeqNo       int64           `json:"_seq_no"`
				PrimaryTerm int64           `json:"_primary_term"`
			} `json:"hits"`
		} `json:"hits"`
	}
	path := "/" + url.PathEscape(e.MetaIndex) + "/_search?scroll=1m"
	query := map[string]any{"size": listPageSize, "seq_no_primary_term": true, "sort": []string{"_doc"},
		"query": map[string]any{"match_all": map[string]any{}}}
	code, body, err := e.do(ctx, http.MethodPost, path, query)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNotFound { // index not yet created: no records
		return nil, nil
	}
	var out []TxnMeta
	var scrollID string
	defer func() {
		if scrollID != "" {
			_, _, _ = e.do(context.WithoutCancel(ctx), http.MethodDelete, "/_search/scroll", map[string]any{"scroll_id": scrollID})
		}
	}()
	for {
		if code != http.StatusOK {
			return nil, fmt.Errorf("es: list meta: status %d: %s", code, body)
		}
		var r page
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		var sh shardsResult
		if err := json.Unmarshal(body, &sh); err != nil {
			return nil, err
		}
		if sh.Shards.Failed > 0 || sh.TimedOut {
			return nil, fmt.Errorf("es: list meta: incomplete page (%d shards failed, timed out %v)", sh.Shards.Failed, sh.TimedOut)
		}
		scrollID = r.ScrollID
		for _, h := range r.Hits.Hits {
			var doc Doc
			if err := json.Unmarshal(h.Source, &doc); err != nil {
				return nil, err
			}
			meta, err := metaFromBlobDoc(doc)
			if err != nil {
				return nil, err
			}
			meta.Ver = Version{SeqNo: h.SeqNo, PrimaryTerm: h.PrimaryTerm}
			out = append(out, meta)
		}
		if len(r.Hits.Hits) < listPageSize {
			return out, nil
		}
		code, body, err = e.do(ctx, http.MethodPost, "/_search/scroll", map[string]any{"scroll": "1m", "scroll_id": scrollID})
		if err != nil {
			return nil, err
		}
	}
}

// listPageSize is the page size of ListMeta (a variable so tests can force
// several pages).
var listPageSize = 1000

func (e *ESStore) DeleteMeta(ctx context.Context, txnID string) error {
	return e.DeleteDoc(ctx, DocRef{Index: e.MetaIndex, ID: txnID})
}

var _ Store = (*ESStore)(nil)
