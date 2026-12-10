package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// CHStore is the ClickHouse implementation of Store: the second
// instantiation of the 2PCDL framework, validating the portability
// checklist on a columnar, sparse-index/MergeTree engine.
//
// Mapping of the engine requirements:
//
//   - R1 (single-item atomic writes): each document is one row; a
//     single-row INSERT into a MergeTree part is atomic.
//   - R2 (durable metadata): transaction metadata lives in a
//     ReplacingMergeTree table inside ClickHouse itself; writes return
//     after the server commits the part.
//   - R3 (delayed-write fencing, versioned mode): ClickHouse has no native
//     compare-and-swap, so CHStore implements versioned mode (Section 2.2 and
//     Section 5.2 of the paper) on a ReplacingMergeTree, which keeps the row
//     with the highest version. Two rules make versioned mode sound under the
//     single-manager-per-partition assumption:
//     (a) every read-verify-insert on a key runs under an in-process
//     per-key striped mutex, so concurrent live requests are serialized;
//     (b) every write is versioned max(v_read+1, t_now, v_last+1), a
//     hybrid logical clock, so a write created later always carries a
//     higher version than any write created earlier. ClickHouse cannot
//     reject a delayed write the way Elasticsearch answers 409; instead a
//     delayed write of a timed-out or crashed actor is shadowed by every
//     write issued after it, which gives the same outcome for the fence
//     (a stale write never becomes the visible version once a later write
//     exists). Rule (b) assumes the clock of a restarted transaction
//     manager does not run behind the clock of its predecessor.
//   - R4 (item addressability): rows are keyed by ORDER BY id.
//
// Deletes are tombstones (deleted=1 rows) so that they, too, are versioned
// and idempotent under replay.
type CHStore struct {
	// BaseURL is the ClickHouse HTTP endpoint, e.g. "http://localhost:8123".
	BaseURL string
	// Endpoints optionally lists multiple replica URLs (starting with BaseURL).
	// When the active replica fails with a transport error, CHStore switches to
	// the next replica and enables select_sequential_consistency=1 on SELECTs.
	Endpoints []string
	// Database for all 2PCDL tables and document tables (default "default").
	Database string
	// MetaTable holds the transaction records (default "2pcdl_meta").
	// Partitioned managers use one table each.
	MetaTable string
	Client    *http.Client
	Username  string
	Password  string

	// Cluster, when non-empty, names the ClickHouse cluster of a
	// replicated deployment: tables are ReplicatedReplacingMergeTree,
	// created and dropped ON CLUSTER. The store sends every query to
	// BaseURL, one replica, so its reads see its own acknowledged inserts.
	Cluster string
	// Settings are sent with every query, e.g. insert_quorum=2.
	Settings map[string]string

	epMu       sync.RWMutex
	epIdx      int
	seqConsist atomic.Bool
	Failovers  atomic.Int64

	created map[string]bool // document tables already ensured
	cmu     sync.Mutex

	// InsertHook, when non-nil (tests only), receives every verified
	// document insert as a closure and decides when to run it. Tests use it
	// to model an INSERT that passed its version check but is delayed in
	// the network past the caller's timeout.
	InsertHook func(ctx context.Context, ref DocRef, insert func(context.Context) error) error

	keyMu [64]sync.Mutex // per-key serialization of read-verify-insert
	clkMu sync.Mutex
	last  uint64 // last issued version (hybrid logical clock)
}

func (c *CHStore) lockKey(index, id string) func() {
	h := uint32(2166136261)
	for _, b := range []byte(index + "/" + id) {
		h = (h ^ uint32(b)) * 16777619
	}
	m := &c.keyMu[h%uint32(len(c.keyMu))]
	m.Lock()
	return m.Unlock
}

// nextVersion returns max(prev+1, now_ns, last+1).
func (c *CHStore) nextVersion(prev uint64) uint64 {
	c.clkMu.Lock()
	defer c.clkMu.Unlock()
	v := uint64(time.Now().UnixNano())
	if prev+1 > v {
		v = prev + 1
	}
	if c.last+1 > v {
		v = c.last + 1
	}
	c.last = v
	return v
}

// NewCHStore returns a CHStore with default names.
func NewCHStore(baseURL string) *CHStore {
	return &CHStore{
		BaseURL:   baseURL,
		Database:  "default",
		MetaTable: "2pcdl_meta",
		created:   map[string]bool{},
	}
}

var identRe = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

func (c *CHStore) ident(name string) (string, error) {
	if !identRe.MatchString(name) {
		return "", fmt.Errorf("ch: invalid identifier %q", name)
	}
	return "`" + c.Database + "`.`" + name + "`", nil
}

func (c *CHStore) client() *http.Client {
	if c.Client != nil {
		return c.Client
	}
	return SharedClient
}

// ActiveURL returns the currently selected ClickHouse replica URL.
func (c *CHStore) ActiveURL() string {
	c.epMu.RLock()
	defer c.epMu.RUnlock()
	if len(c.Endpoints) > 0 && c.epIdx < len(c.Endpoints) {
		return c.Endpoints[c.epIdx]
	}
	return c.BaseURL
}

func (c *CHStore) failoverFrom(badURL string) bool {
	c.epMu.Lock()
	defer c.epMu.Unlock()
	if len(c.Endpoints) <= 1 {
		return false
	}
	cur := c.Endpoints[c.epIdx]
	if cur != badURL {
		return true // another goroutine already failed over
	}
	c.epIdx = (c.epIdx + 1) % len(c.Endpoints)
	c.BaseURL = c.Endpoints[c.epIdx]
	c.seqConsist.Store(true)
	c.Failovers.Add(1)
	return true
}

// exec runs a query via the HTTP interface. params are bound as
// {name:Type} query parameters; body (may be nil) is streamed as the POST
// payload after the query (used for INSERT ... FORMAT JSONEachRow).
func (c *CHStore) exec(ctx context.Context, query string, params map[string]string, body []byte) ([]byte, error) {
	isSelect := body == nil && strings.HasPrefix(strings.TrimSpace(query), "SELECT")
	maxAttempts := 1
	if isSelect && len(c.Endpoints) > 1 {
		maxAttempts = len(c.Endpoints)
	}
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		q := url.Values{}
		if body == nil {
			q.Set("query", query)
		}
		// UInt64 must arrive as JSON numbers, not quoted strings.
		q.Set("output_format_json_quote_64bit_integers", "0")
		// ClickHouse escapes "/" as "\/" by default, which can double a row read
		// back; without it a row reads back no longer than encoding/json wrote
		// it, so chMaxRowBytes keeps every inserted row within the 16 MiB reader.
		q.Set("output_format_json_escape_forward_slashes", "0")
		for k, v := range c.Settings {
			q.Set(k, v)
		}
		if isSelect && c.seqConsist.Load() && c.Cluster != "" {
			q.Set("select_sequential_consistency", "1")
		}
		for k, v := range params {
			q.Set("param_"+k, v)
		}
		var payload io.Reader
		if body != nil {
			q.Set("query", query)
			payload = bytes.NewReader(body)
		}
		curURL := c.ActiveURL()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, curURL+"/?"+q.Encode(), payload)
		if err != nil {
			return nil, err
		}
		if c.Username != "" {
			req.SetBasicAuth(c.Username, c.Password)
		}
		resp, err := c.client().Do(req)
		if err != nil {
			if ctx.Err() == nil && c.failoverFrom(curURL) && isSelect {
				lastErr = err
				continue
			}
			return nil, err
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			if ctx.Err() == nil && c.failoverFrom(curURL) && isSelect {
				lastErr = err
				continue
			}
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("ch: %s: status %d: %s", firstLine(query), resp.StatusCode, data)
		}
		return data, nil
	}
	return nil, lastErr
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 {
		return s[:i]
	}
	return s
}

// TableDDL returns the CREATE TABLE statement for a document or record
// table: ReplacingMergeTree on one server, ReplicatedReplacingMergeTree
// created ON CLUSTER in a replicated deployment.
func (c *CHStore) TableDDL(tbl string) string {
	engine := "ReplacingMergeTree(version)"
	on := ""
	if c.Cluster != "" {
		engine = "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', version)"
		on = " ON CLUSTER `" + c.Cluster + "`"
	}
	return "CREATE TABLE IF NOT EXISTS " + tbl + on +
		" (id String, doc String, version UInt64, deleted UInt8) ENGINE = " + engine + " ORDER BY id"
}

// DropDDL returns the DROP TABLE statement matching TableDDL.
func (c *CHStore) DropDDL(tbl string) string {
	on := ""
	if c.Cluster != "" {
		on = " ON CLUSTER `" + c.Cluster + "`"
	}
	return "DROP TABLE IF EXISTS " + tbl + on + " SYNC"
}

// Exec runs one query (fixtures and harnesses).
func (c *CHStore) Exec(ctx context.Context, query string, body []byte) ([]byte, error) {
	return c.exec(ctx, query, nil, body)
}

// Ident quotes a table name of the store's database.
func (c *CHStore) Ident(name string) (string, error) { return c.ident(name) }

func (c *CHStore) ensureDocTable(ctx context.Context, index string) (string, error) {
	tbl, err := c.ident(index)
	if err != nil {
		return "", err
	}
	c.cmu.Lock()
	done := c.created[index]
	c.cmu.Unlock()
	if done {
		return tbl, nil
	}
	if _, err := c.exec(ctx, c.TableDDL(tbl), nil, nil); err != nil {
		return "", err
	}
	c.cmu.Lock()
	c.created[index] = true
	c.cmu.Unlock()
	return tbl, nil
}

type chRow struct {
	ID      string `json:"id"`
	Doc     string `json:"doc"`
	Version uint64 `json:"version"`
	Deleted uint8  `json:"deleted"`
}

// readRow fetches the current (FINAL) row for id, or nil.
func (c *CHStore) readRow(ctx context.Context, index, id string) (*chRow, error) {
	tbl, err := c.ensureDocTable(ctx, index)
	if err != nil {
		return nil, err
	}
	data, err := c.exec(ctx,
		"SELECT id, doc, version, deleted FROM "+tbl+" FINAL WHERE id = {id:String} FORMAT JSONEachRow",
		map[string]string{"id": id}, nil)
	if err != nil {
		return nil, err
	}
	line := bytes.TrimSpace(data)
	if len(line) == 0 {
		return nil, nil
	}
	var r chRow
	if err := json.Unmarshal(bytes.SplitN(line, []byte("\n"), 2)[0], &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// chMaxRowBytes bounds one inserted row, as encoding/json serializes it: the
// adapter reads rows back one line at a time with a 16 MiB buffer (ListMeta,
// readRow), so a larger row could be written but never listed again. With
// forward-slash escaping off (exec), ClickHouse's JSONEachRow line of a row
// is no longer than encoding/json's, which escapes more ("<", ">", "&",
// U+2028, U+2029), plus the formatting of its two numbers. Rejecting it before the insert
// makes an oversized record fail at its creation, before any document write.
const chMaxRowBytes = 15 << 20

// ErrRowTooLarge: a row exceeds chMaxRowBytes and was not inserted.
var ErrRowTooLarge = errors.New("ch: row larger than the adapter can read back")

func (c *CHStore) insertRow(ctx context.Context, index string, row chRow) error {
	tbl, err := c.ensureDocTable(ctx, index)
	if err != nil {
		return err
	}
	body, err := json.Marshal(row)
	if err != nil {
		return err
	}
	if len(body) > chMaxRowBytes {
		return ErrRowTooLarge
	}
	_, err = c.exec(ctx, "INSERT INTO "+tbl+" FORMAT JSONEachRow", nil, body)
	return err
}

func (c *CHStore) GetDoc(ctx context.Context, ref DocRef) (Doc, Version, error) {
	r, err := c.readRow(ctx, ref.Index, ref.ID)
	if err != nil || r == nil || r.Deleted == 1 {
		return nil, Version{}, err
	}
	var doc Doc
	if err := json.Unmarshal([]byte(r.Doc), &doc); err != nil {
		return nil, Version{}, err
	}
	return doc, Version{SeqNo: int64(r.Version), PrimaryTerm: 1}, nil
}

func (c *CHStore) put(ctx context.Context, ref DocRef, doc Doc, prevVersion uint64) (Version, error) {
	body, err := json.Marshal(doc)
	if err != nil {
		return Version{}, err
	}
	next := c.nextVersion(prevVersion)
	insert := func(ictx context.Context) error {
		return c.insertRow(ictx, ref.Index, chRow{ID: ref.ID, Doc: string(body), Version: next})
	}
	if c.InsertHook != nil {
		err = c.InsertHook(ctx, ref, insert)
	} else {
		err = insert(ctx)
	}
	if err != nil {
		return Version{}, err
	}
	return Version{SeqNo: int64(next), PrimaryTerm: 1}, nil
}

func (c *CHStore) PutDoc(ctx context.Context, ref DocRef, doc Doc) (Version, error) {
	defer c.lockKey(ref.Index, ref.ID)()
	cur, err := c.readRow(ctx, ref.Index, ref.ID)
	if err != nil {
		return Version{}, err
	}
	var prev uint64
	if cur != nil {
		prev = cur.Version
	}
	return c.put(ctx, ref, doc, prev)
}

func (c *CHStore) PutDocIf(ctx context.Context, ref DocRef, doc Doc, v Version) (Version, error) {
	defer c.lockKey(ref.Index, ref.ID)()
	cur, err := c.readRow(ctx, ref.Index, ref.ID)
	if err != nil {
		return Version{}, err
	}
	exists := cur != nil && cur.Deleted == 0
	if v.Exists() != exists {
		return Version{}, ErrVersionConflict
	}
	var prev uint64
	if cur != nil {
		prev = cur.Version
		if exists && int64(cur.Version) != v.SeqNo {
			return Version{}, ErrVersionConflict
		}
	}
	// The read-verify-insert pair is serialized by lockKey (type comment).
	return c.put(ctx, ref, doc, prev)
}

func (c *CHStore) DeleteDoc(ctx context.Context, ref DocRef) error {
	defer c.lockKey(ref.Index, ref.ID)()
	cur, err := c.readRow(ctx, ref.Index, ref.ID)
	if err != nil {
		return err
	}
	if cur == nil || cur.Deleted == 1 {
		return nil // idempotent
	}
	return c.insertRow(ctx, ref.Index, chRow{ID: ref.ID, Doc: "null", Version: c.nextVersion(cur.Version), Deleted: 1})
}

func (c *CHStore) DeleteDocIf(ctx context.Context, ref DocRef, v Version) error {
	defer c.lockKey(ref.Index, ref.ID)()
	cur, err := c.readRow(ctx, ref.Index, ref.ID)
	if err != nil {
		return err
	}
	if cur == nil || cur.Deleted == 1 || !v.Exists() || int64(cur.Version) != v.SeqNo {
		return ErrVersionConflict
	}
	return c.insertRow(ctx, ref.Index, chRow{ID: ref.ID, Doc: "null", Version: c.nextVersion(cur.Version), Deleted: 1})
}

// Metadata: stored as JSON rows in a ReplacingMergeTree keyed by txn_id.
func (c *CHStore) metaRef(txnID string) DocRef { return DocRef{Index: c.MetaTable, ID: txnID} }

func (c *CHStore) PutMeta(ctx context.Context, meta TxnMeta) error {
	_, err := c.PutDoc(ctx, c.metaRef(meta.TxnID), toDoc(meta))
	return err
}

func (c *CHStore) PutMetaIf(ctx context.Context, meta TxnMeta, v Version) (Version, error) {
	return c.PutDocIf(ctx, c.metaRef(meta.TxnID), toDoc(meta), v)
}

func (c *CHStore) GetMeta(ctx context.Context, txnID string) (TxnMeta, error) {
	doc, v, err := c.GetDoc(ctx, c.metaRef(txnID))
	if err != nil {
		return TxnMeta{}, err
	}
	if !v.Exists() {
		return TxnMeta{}, ErrNotFound
	}
	meta, err := metaFromDoc(doc)
	meta.Ver = v
	return meta, err
}

func (c *CHStore) ListMeta(ctx context.Context) ([]TxnMeta, error) {
	tbl, err := c.ensureDocTable(ctx, c.MetaTable)
	if err != nil {
		return nil, err
	}
	data, err := c.exec(ctx,
		"SELECT id, doc, version, deleted FROM "+tbl+" FINAL WHERE deleted = 0 FORMAT JSONEachRow",
		nil, nil)
	if err != nil {
		return nil, err
	}
	var out []TxnMeta
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var r chRow
		if err := json.Unmarshal(line, &r); err != nil {
			return nil, err
		}
		var doc Doc
		if err := json.Unmarshal([]byte(r.Doc), &doc); err != nil {
			return nil, err
		}
		meta, err := metaFromDoc(doc)
		if err != nil {
			return nil, err
		}
		meta.Ver = Version{SeqNo: int64(r.Version), PrimaryTerm: 1}
		out = append(out, meta)
	}
	return out, sc.Err()
}

func (c *CHStore) DeleteMeta(ctx context.Context, txnID string) error {
	return c.DeleteDoc(ctx, c.metaRef(txnID))
}

// CompactMeta garbage-collects transaction-record deletion rows (and any older
// superseded rows for those same txn_ids) whose final deletion timestamp is
// older than olderThan (bounded request delay T_ttl). Live PREPARED /
// ROLLING-BACK / ABORTED records and deletion rows within olderThan are
// preserved untouched.
func (c *CHStore) CompactMeta(ctx context.Context, olderThan time.Duration, syncMode int) (int64, error) {
	tbl, err := c.ensureDocTable(ctx, c.MetaTable)
	if err != nil {
		return 0, err
	}
	var cutoff uint64
	if olderThan <= 0 {
		cutoff = c.nextVersion(0)
	} else if cutTime := time.Now().Add(-olderThan).UnixNano(); cutTime > 0 {
		cutoff = uint64(cutTime)
	}
	// Snapshot live records AFTER choosing cutoff: any record created after
	// cutoff has version >= cutoff and is untouched anyway, while any older
	// still-live record appears in live and is excluded from deletion.
	live, err := c.ListMeta(ctx)
	if err != nil {
		return 0, err
	}
	cntBytes, err := c.exec(ctx,
		fmt.Sprintf("SELECT count() FROM %s FINAL WHERE deleted = 1 AND version < %d FORMAT TSV", tbl, cutoff),
		nil, nil)
	if err != nil {
		return 0, err
	}
	cnt, _ := strconv.ParseInt(strings.TrimSpace(string(cntBytes)), 10, 64)
	if cnt == 0 {
		return 0, nil
	}
	if syncMode < 0 || syncMode > 2 {
		syncMode = 1
	}
	where := fmt.Sprintf("version < %d", cutoff)
	if len(live) > 0 {
		quoted := make([]string, len(live))
		for i, m := range live {
			esc := strings.ReplaceAll(m.TxnID, `\`, `\\`)
			esc = strings.ReplaceAll(esc, `'`, `\'`)
			quoted[i] = "'" + esc + "'"
		}
		where += " AND id NOT IN (" + strings.Join(quoted, ",") + ")"
	}
	mut := fmt.Sprintf("ALTER TABLE %s DELETE WHERE %s SETTINGS mutations_sync = %d", tbl, where, syncMode)
	if _, err := c.exec(ctx, mut, nil, nil); err != nil {
		return 0, err
	}
	return cnt, nil
}

// Search implements the Searcher capability. Rows are fetched with FINAL
// (collapsed to the latest version, tombstones excluded) and the predicate
// is evaluated in the wrapper. A production adapter would push numeric
// ranges down as JSONExtract* WHERE clauses; the reference implementation
// prioritizes correctness and keeps filtering local.
func (c *CHStore) Search(ctx context.Context, pred Predicate) ([]SearchHit, error) {
	tbl, err := c.ensureDocTable(ctx, pred.Index)
	if err != nil {
		return nil, err
	}
	data, err := c.exec(ctx,
		"SELECT id, doc, version, deleted FROM "+tbl+" FINAL WHERE deleted = 0 FORMAT JSONEachRow",
		nil, nil)
	if err != nil {
		return nil, err
	}
	var out []SearchHit
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var r chRow
		if err := json.Unmarshal(line, &r); err != nil {
			return nil, err
		}
		var doc Doc
		if err := json.Unmarshal([]byte(r.Doc), &doc); err != nil {
			return nil, err
		}
		if pred.Matches(pred.Index, doc) {
			out = append(out, SearchHit{Ref: DocRef{Index: pred.Index, ID: r.ID}, Doc: doc})
		}
	}
	return out, sc.Err()
}

var _ Store = (*CHStore)(nil)
var _ Searcher = (*CHStore)(nil)

// ForgetTables clears the cache of tables known to exist (after a fixture
// dropped them).
func (c *CHStore) ForgetTables() {
	c.cmu.Lock()
	c.created = map[string]bool{}
	c.cmu.Unlock()
}
