// Package benchfx holds the engine fixtures of the measurement harness:
// creating a fresh keyspace for a workload, reading a snapshot, and naming
// the record index or table of a partition.
package benchfx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/bigbases/2pcdl/store"
)

// Engine is one engine under test.
type Engine struct {
	Name     string
	St       store.Store
	B        store.Batcher
	ES       *store.ESStore
	CH       *store.CHStore
	CHShards []*store.CHStore

	esDiag       bool
	esShards     int
	esMetaShards int
	esPinPerPart bool
}

// Config selects and configures the engine.
type Config struct {
	Engine       string // "es" or "ch"
	ESURL        string
	ESURLs       []string
	ESRoundRobin bool // distribute Elasticsearch requests across ESURLs
	ESShards     int  // primary shards per workload index (0 -> default 3)
	ESMetaShards int  // primary shards per record index (0 -> default 3)
	ESPinPerPart bool // route partition p indices (*-p<p>) to nodes es<3p+1..3p+3>
	CHURL        string
	CHURLs       []string
	CHURL2       string            // optional second ClickHouse shard primary HTTP URL (6-node shared cluster)
	CHURLs2      []string          // optional second ClickHouse shard failover URLs
	CHCluster    string            // non-empty: replicated ClickHouse cluster
	CHSet        map[string]string // settings sent with every ClickHouse query

	ESDiag bool // StorageStats also reads merge, indexing, and CPU counters
}

func rotateToFirst(urls []string, first string) []string {
	if len(urls) <= 1 || first == "" {
		return urls
	}
	for i, u := range urls {
		if u == first {
			if i == 0 {
				return urls
			}
			out := make([]string, 0, len(urls))
			out = append(out, urls[i:]...)
			out = append(out, urls[:i]...)
			return out
		}
	}
	return urls
}

// New returns the engine of c.
func New(c Config) (*Engine, error) {
	switch c.Engine {
	case "es":
		s := store.NewESStore(c.ESURL)
		if len(c.ESURLs) > 0 {
			s.Endpoints = rotateToFirst(c.ESURLs, c.ESURL)
		}
		s.RoundRobin = c.ESRoundRobin
		sh := c.ESShards
		if sh <= 0 {
			sh = 3
		}
		msh := c.ESMetaShards
		if msh <= 0 {
			msh = 3
		}
		return &Engine{Name: "es", St: s, B: s, ES: s, esDiag: c.ESDiag, esShards: sh, esMetaShards: msh, esPinPerPart: c.ESPinPerPart}, nil
	case "ch":
		s := store.NewCHStore(c.CHURL)
		if len(c.CHURLs) > 0 {
			s.Endpoints = rotateToFirst(c.CHURLs, c.CHURL)
		}
		s.Cluster = c.CHCluster
		s.Settings = c.CHSet
		if c.CHURL2 != "" {
			s2 := store.NewCHStore(c.CHURL2)
			if len(c.CHURLs2) > 0 {
				s2.Endpoints = rotateToFirst(c.CHURLs2, c.CHURL2)
			}
			s2.Cluster = c.CHCluster
			s2.Settings = c.CHSet
			shards := []*store.CHStore{s, s2}
			sh := store.NewShardedCHStore(shards)
			return &Engine{Name: "ch", St: sh, B: sh, CH: s, CHShards: shards}, nil
		}
		return &Engine{Name: "ch", St: s, B: s, CH: s, CHShards: []*store.CHStore{s}}, nil
	}
	return nil, fmt.Errorf("unknown engine %q", c.Engine)
}

// MetaName returns the record index or table name of partition part.
func MetaName(engine string, part int) string {
	if engine == "ch" {
		return fmt.Sprintf("2pcdl_meta_p%d", part)
	}
	return fmt.Sprintf("2pcdl-meta-p%d", part)
}

// UsePartition points the engine's record index or table at partition part.
func (e *Engine) UsePartition(part int) {
	if e.ES != nil {
		e.ES.MetaIndex = MetaName("es", part)
	}
	for _, s := range e.CHShards {
		s.MetaTable = MetaName("ch", part)
	}
	if e.CH != nil {
		e.CH.MetaTable = MetaName("ch", part)
	}
}

// httpDo sends one fixture request, retrying transport errors (the
// fixture's requests are idempotent: index deletes, creates, and loads).
func httpDo(method, u, ctype string, body []byte) (int, []byte, error) {
	var code int
	var b []byte
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * time.Second)
		}
		if code, b, err = httpOnce(method, u, ctype, body); err == nil {
			return code, b, nil
		}
	}
	return code, b, err
}

func httpOnce(method, u, ctype string, body []byte) (int, []byte, error) {
	var rd io.Reader
	if len(body) > 0 {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, u, rd)
	if err != nil {
		return 0, nil, err
	}
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	resp, err := store.SharedClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

// Reset drops every workload index or table and every record index or
// table, recreates the workload's indices (Elasticsearch: 3 primaries, 1
// replica; record indices likewise for parts partitions), and loads the
// workload's documents.
func (e *Engine) Reset(ctx context.Context, indices []string, parts int, refs []store.DocRef, docs []store.Doc) error {
	switch e.Name {
	case "es":
		base := e.ES.ActiveURL()
		// Record and partitioned indices of earlier runs, by name (no wildcard delete).
		seenDel := map[string]bool{}
		var all []string
		addDel := func(names ...string) {
			for _, x := range names {
				if x != "" && !seenDel[x] {
					seenDel[x] = true
					all = append(all, x)
				}
			}
		}
		addDel(indices...)
		for _, pat := range []string{"2pcdl-meta*", "agent-mem-p*"} {
			code, b, err := httpDo(http.MethodGet, base+"/_cat/indices/"+pat+"?h=index", "", nil)
			if err != nil {
				return err
			}
			if code == http.StatusOK {
				addDel(strings.Fields(string(b))...)
			}
		}
		for _, ix := range all {
			if _, _, err := httpDo(http.MethodDelete, base+"/"+ix, "", nil); err != nil {
				return err
			}
		}
		create := append([]string(nil), indices...)
		for p := 0; p < parts; p++ {
			create = append(create, MetaName("es", p))
		}
		dsh := e.esShards
		if dsh <= 0 {
			dsh = 3
		}
		msh := e.esMetaShards
		if msh <= 0 {
			msh = 3
		}
		for _, ix := range create {
			pin := ""
			if e.esPinPerPart {
				if idx := strings.LastIndex(ix, "-p"); idx >= 0 {
					var p int
					if _, err := fmt.Sscanf(ix[idx+2:], "%d", &p); err == nil && p >= 0 {
						pin = fmt.Sprintf(`,"index.routing.allocation.include._name":"es%d,es%d,es%d"`, 3*p+1, 3*p+2, 3*p+3)
					}
				}
			}
			var body []byte
			if isMeta(ix) {
				body = []byte(fmt.Sprintf(`{"settings":{"number_of_shards":%d,"number_of_replicas":1%s},"mappings":%s}`, msh, pin, store.ESMetaMapping))
			} else {
				body = []byte(fmt.Sprintf(`{"settings":{"number_of_shards":%d,"number_of_replicas":1%s}}`, dsh, pin))
			}
			if code, b, err := httpDo(http.MethodPut, base+"/"+ix, "application/json", body); err != nil || code != 200 {
				return fmt.Errorf("create %s: code %d err %v %s", ix, code, err, b)
			}
		}
	case "ch":
		shards := e.CHShards
		if len(shards) == 0 && e.CH != nil {
			shards = []*store.CHStore{e.CH}
		}
		for _, ch := range shards {
			data, err := ch.Exec(ctx, "SELECT name FROM system.tables WHERE database = currentDatabase() AND (name LIKE '2pcdl_meta%' OR name IN ('"+strings.Join(chNames(indices), "','")+"')) FORMAT TSV", nil)
			if err != nil {
				return err
			}
			for _, name := range strings.Fields(string(data)) {
				tbl, err := ch.Ident(name)
				if err != nil {
					return err
				}
				if _, err := ch.Exec(ctx, ch.DropDDL(tbl), nil); err != nil {
					return err
				}
			}
			for _, ix := range indices {
				tbl, err := ch.Ident(ix)
				if err != nil {
					return err
				}
				if _, err := ch.Exec(ctx, ch.TableDDL(tbl), nil); err != nil {
					return err
				}
			}
			ch.ForgetTables()
		}
	}
	const chunk = 2000
	for i := 0; i < len(refs); i += chunk {
		j := i + chunk
		if j > len(refs) {
			j = len(refs)
		}
		ops := make([]store.WriteOp, 0, j-i)
		for k := i; k < j; k++ {
			ops = append(ops, store.WriteOp{Kind: store.OpPutDoc, Ref: refs[k], Doc: docs[k]})
		}
		res, err := e.B.Apply(ctx, ops)
		if err != nil {
			return fmt.Errorf("load: %w", err)
		}
		for _, r := range res {
			if r.Err != nil {
				return fmt.Errorf("load: %w", r.Err)
			}
		}
	}
	if e.Name == "es" {
		base := e.ES.ActiveURL()
		if code, b, err := httpDo(http.MethodPost, base+"/_refresh", "", nil); err != nil || code != 200 {
			return fmt.Errorf("refresh: code %d err %v %s", code, err, b)
		}
		if code, b, err := httpDo(http.MethodGet, base+"/_cluster/health?wait_for_status=green&timeout=60s", "", nil); err != nil || code != 200 {
			return fmt.Errorf("health: code %d err %v %s", code, err, b)
		}
	}
	return nil
}

func chNames(ix []string) []string {
	out := make([]string, len(ix))
	for i, s := range ix {
		out[i] = strings.ReplaceAll(s, "'", "")
	}
	return out
}

// Indices returns the distinct indices of refs, sorted.
func Indices(refs []store.DocRef) []string {
	seen := map[string]bool{}
	var out []string
	for _, r := range refs {
		if !seen[r.Index] {
			seen[r.Index] = true
			out = append(out, r.Index)
		}
	}
	sort.Strings(out)
	return out
}

// Snapshot reads refs in chunks and returns them keyed by DocRef.Key.
func (e *Engine) Snapshot(ctx context.Context, refs []store.DocRef) (map[string]store.Doc, error) {
	out := make(map[string]store.Doc, len(refs))
	const chunk = 1000
	for i := 0; i < len(refs); i += chunk {
		j := i + chunk
		if j > len(refs) {
			j = len(refs)
		}
		docs, _, err := e.B.GetDocs(ctx, refs[i:j])
		if err != nil {
			return nil, err
		}
		for k, d := range docs {
			out[refs[i+k].Key()] = d
		}
	}
	return out, nil
}

// Records counts the records left in partition part's index or table.
func (e *Engine) Records(ctx context.Context, part int) (int, error) {
	e.UsePartition(part)
	recs, err := e.St.ListMeta(ctx)
	return len(recs), err
}

// JSON marshals v for logs.
func JSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// Storage is the physical size of the record and document indices or
// tables. Elasticsearch: every copy (primaries and replicas), documents
// including deleted ones not yet merged away. ClickHouse: the active parts
// of one replica (the one the harness talks to), rows including versions
// and tombstones not yet merged away.
type Storage struct {
	MetaBytes   int64 `json:"meta_bytes"`
	MetaDocs    int64 `json:"meta_docs"`
	MetaDeleted int64 `json:"meta_deleted,omitempty"`
	MetaParts   int64 `json:"meta_parts,omitempty"`
	DataBytes   int64 `json:"data_bytes"`
	DataDocs    int64 `json:"data_docs"`
	DataParts   int64 `json:"data_parts,omitempty"`

	// With Config.ESDiag: Elasticsearch counters over every shard copy
	// (cumulative ones since index creation), and the CPU of each node's
	// process in percent.
	Meta    *ESIndexDiag `json:"meta_diag,omitempty"`
	Data    *ESIndexDiag `json:"data_diag,omitempty"`
	NodeCPU []int        `json:"node_cpu,omitempty"`
}

// ESIndexDiag sums the _stats counters of a group of indices.
type ESIndexDiag struct {
	MergesCurrent    int64 `json:"merges_current"`
	MergeMs          int64 `json:"merge_ms"`
	MergeThrottledMs int64 `json:"merge_throttled_ms"`
	MergeBytes       int64 `json:"merge_bytes"`
	IndexMs          int64 `json:"index_ms"`
	IndexThrottleMs  int64 `json:"index_throttle_ms"`
	RefreshMs        int64 `json:"refresh_ms"`
	Refreshes        int64 `json:"refreshes"`
	Segments         int64 `json:"segments"`
}

func (e *Engine) esDiagStats(s *Storage) error {
	base := e.ES.ActiveURL()
	code, b, err := httpOnce(http.MethodGet, base+"/_stats/merge,indexing,refresh,segments?level=indices", "", nil)
	if err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("_stats: status %d", code)
	}
	var st struct {
		Indices map[string]struct {
			Total struct {
				Merges struct {
					Current                    int64 `json:"current"`
					TotalTimeInMillis          int64 `json:"total_time_in_millis"`
					TotalThrottledTimeInMillis int64 `json:"total_throttled_time_in_millis"`
					TotalSizeInBytes           int64 `json:"total_size_in_bytes"`
				} `json:"merges"`
				Indexing struct {
					IndexTimeInMillis    int64 `json:"index_time_in_millis"`
					ThrottleTimeInMillis int64 `json:"throttle_time_in_millis"`
				} `json:"indexing"`
				Refresh struct {
					Total             int64 `json:"total"`
					TotalTimeInMillis int64 `json:"total_time_in_millis"`
				} `json:"refresh"`
				Segments struct {
					Count int64 `json:"count"`
				} `json:"segments"`
			} `json:"total"`
		} `json:"indices"`
	}
	if err := json.Unmarshal(b, &st); err != nil {
		return err
	}
	s.Meta, s.Data = &ESIndexDiag{}, &ESIndexDiag{}
	for name, ix := range st.Indices {
		if strings.HasPrefix(name, ".") {
			continue
		}
		d := s.Data
		if isMeta(name) {
			d = s.Meta
		}
		t := ix.Total
		d.MergesCurrent += t.Merges.Current
		d.MergeMs += t.Merges.TotalTimeInMillis
		d.MergeThrottledMs += t.Merges.TotalThrottledTimeInMillis
		d.MergeBytes += t.Merges.TotalSizeInBytes
		d.IndexMs += t.Indexing.IndexTimeInMillis
		d.IndexThrottleMs += t.Indexing.ThrottleTimeInMillis
		d.RefreshMs += t.Refresh.TotalTimeInMillis
		d.Refreshes += t.Refresh.Total
		d.Segments += t.Segments.Count
	}
	code, b, err = httpOnce(http.MethodGet, base+"/_nodes/stats/process", "", nil)
	if err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("_nodes/stats: status %d", code)
	}
	var ns struct {
		Nodes map[string]struct {
			Name    string `json:"name"`
			Process struct {
				CPU struct {
					Percent int `json:"percent"`
				} `json:"cpu"`
			} `json:"process"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(b, &ns); err != nil {
		return err
	}
	names := make([]string, 0, len(ns.Nodes))
	byName := map[string]int{}
	for _, n := range ns.Nodes {
		names = append(names, n.Name)
		byName[n.Name] = n.Process.CPU.Percent
	}
	sort.Strings(names)
	for _, n := range names {
		s.NodeCPU = append(s.NodeCPU, byName[n])
	}
	return nil
}

func isMeta(name string) bool {
	return strings.HasPrefix(name, "2pcdl-meta") || strings.HasPrefix(name, "2pcdl_meta") || name == "cg-status"
}

// StorageStats measures the indices or tables of the engine.
func (e *Engine) StorageStats(ctx context.Context) (Storage, error) {
	var s Storage
	switch e.Name {
	case "es":
		code, b, err := httpOnce(http.MethodGet, e.ES.ActiveURL()+"/_cat/indices?format=json&bytes=b&h=index,store.size,docs.count,docs.deleted", "", nil)
		if err != nil {
			return s, err
		}
		if code != 200 {
			return s, fmt.Errorf("_cat/indices: status %d", code)
		}
		var rows []map[string]string
		if err := json.Unmarshal(b, &rows); err != nil {
			return s, err
		}
		for _, r := range rows {
			if strings.HasPrefix(r["index"], ".") {
				continue
			}
			var size, docs, del int64
			fmt.Sscan(r["store.size"], &size)
			fmt.Sscan(r["docs.count"], &docs)
			fmt.Sscan(r["docs.deleted"], &del)
			if isMeta(r["index"]) {
				s.MetaBytes += size
				s.MetaDocs += docs
				s.MetaDeleted += del
			} else {
				s.DataBytes += size
				s.DataDocs += docs + del
			}
		}
		if e.esDiag {
			if err := e.esDiagStats(&s); err != nil {
				return s, err
			}
		}
	case "ch":
		b, err := e.CH.Exec(ctx, "SELECT table, toInt64(sum(bytes_on_disk)) AS b, toInt64(sum(rows)) AS r, toInt64(count()) AS p "+
			"FROM system.parts WHERE active AND database = currentDatabase() GROUP BY table SETTINGS output_format_json_quote_64bit_integers = 0 FORMAT JSONEachRow", nil)
		if err != nil {
			return s, err
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		for dec.More() {
			var r struct {
				Table   string `json:"table"`
				B, R, P int64
			}
			if err := dec.Decode(&r); err != nil {
				return s, err
			}
			if isMeta(r.Table) {
				s.MetaBytes += r.B
				s.MetaDocs += r.R
				s.MetaParts += r.P
			} else {
				s.DataBytes += r.B
				s.DataDocs += r.R
				s.DataParts += r.P
			}
		}
	}
	return s, nil
}
