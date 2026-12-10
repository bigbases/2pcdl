// Command metascan measures what the deletion rows that ClickHouse keeps
// in the record table cost at startup, and, with -gc, how T_ttl-bounded
// garbage collection (CompactMeta) reclaims expired deletion rows while
// preserving live records and recent within-TTL deletion rows.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bigbases/2pcdl/internal/benchfx"
	"github.com/bigbases/2pcdl/store"
	"github.com/bigbases/2pcdl/txn"
)

type level struct {
	Exp           string    `json:"exp,omitempty"`
	Phase         string    `json:"phase,omitempty"`
	Engine        string    `json:"engine"`
	Rep           int       `json:"rep"`
	Rows          int64     `json:"deletion_rows"`
	ActiveRows    int64     `json:"active_rows"`
	Parts         int64     `json:"active_parts"`
	BytesOnDisk   int64     `json:"bytes_on_disk"`
	CompactMs     float64   `json:"compact_ms,omitempty"`
	CompactedRows int64     `json:"compacted_rows,omitempty"`
	ListMs        []float64 `json:"list_ms"`
	ListMedMs     float64   `json:"list_median_ms"`
	StartMs       float64   `json:"start_ms"`
	ReadRows      int64     `json:"read_rows"`
	ReadBytes     int64     `json:"read_bytes"`
	MemoryBytes   int64     `json:"memory_bytes"`
	Live          int       `json:"live_records"`
	RecentKept    int64     `json:"recent_kept,omitempty"`
}

func main() {
	chURL := flag.String("ch", "http://localhost:18123", "ClickHouse HTTP URL")
	chCluster := flag.String("chcluster", "", "ClickHouse cluster name (replicated tables)")
	levels := flag.String("levels", "0,100000,1000000,10000000", "accumulated deletion rows, ascending")
	reps := flag.Int("reps", 5, "timed listings per level")
	batch := flag.Int64("batch", 1000000, "deletion rows per INSERT")
	repN := flag.Int("rep", 1, "repetition number (recorded)")
	gcTest := flag.Bool("gc", false, "run 10M-row T_ttl garbage-collection benchmark (before GC, steady-state 200k window, and idle 0-row post-GC)")
	ttl := flag.Duration("ttl", 200*time.Second, "T_ttl retention window for -gc")
	recentN := flag.Int64("recent", 200000, "within-TTL deletion rows retained in steady state (1,000 txns/s * 200 s)")
	mergeWait := flag.Duration("mergewait", 15*time.Minute, "longest wait for merges to finish")
	flag.Parse()
	ctx := context.Background()

	chSet := map[string]string{"insert_deduplicate": "0"}
	if *chCluster != "" {
		chSet["insert_quorum"] = "2"
		chSet["insert_quorum_parallel"] = "1"
	}
	eng, err := benchfx.New(benchfx.Config{Engine: "ch", CHURL: *chURL, CHCluster: *chCluster, CHSet: chSet})
	if err != nil {
		fatal("%v", err)
	}
	ch := eng.CH
	const name = "metascan_meta"
	ch.MetaTable = name
	tbl, err := ch.Ident(name)
	if err != nil {
		fatal("%v", err)
	}
	if _, err := ch.Exec(ctx, ch.DropDDL(tbl), nil); err != nil {
		fatal("drop: %v", err)
	}
	if _, err := ch.Exec(ctx, ch.TableDDL(tbl), nil); err != nil {
		fatal("create: %v", err)
	}
	scalar := func(q string) int64 {
		b, err := ch.Exec(ctx, q+" FORMAT TSV", nil)
		if err != nil {
			fatal("%s: %v", q, err)
		}
		n, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		return n
	}
	where := "database = currentDatabase() AND table = '" + name + "'"
	waitMerges := func() {
		for end := time.Now().Add(*mergeWait); time.Now().Before(end); time.Sleep(2 * time.Second) {
			if scalar("SELECT count() FROM system.merges WHERE "+where) == 0 {
				break
			}
		}
	}
	measure := func(exp, phase string, logicalDelRows int64, runStart bool) level {
		lv := level{
			Exp:         exp,
			Phase:       phase,
			Engine:      "ch",
			Rep:         *repN,
			Rows:        logicalDelRows,
			ActiveRows:  scalar("SELECT sum(rows) FROM system.parts WHERE active AND " + where),
			Parts:       scalar("SELECT count() FROM system.parts WHERE active AND " + where),
			BytesOnDisk: scalar("SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND " + where),
		}
		for i := 0; i < *reps; i++ {
			t0 := time.Now()
			live, err := eng.St.ListMeta(ctx)
			if err != nil {
				fatal("list: %v", err)
			}
			lv.ListMs = append(lv.ListMs, float64(time.Since(t0).Microseconds())/1000)
			lv.Live = len(live)
		}
		s := append([]float64(nil), lv.ListMs...)
		sort.Float64s(s)
		lv.ListMedMs = s[len(s)/2]
		if runStart {
			m := txn.New(eng.St)
			t0 := time.Now()
			if err := m.Start(ctx); err != nil {
				fatal("start: %v", err)
			}
			lv.StartMs = float64(time.Since(t0).Microseconds()) / 1000
		}
		if _, err := ch.Exec(ctx, "SYSTEM FLUSH LOGS", nil); err != nil {
			fatal("flush logs: %v", err)
		}
		b, err := ch.Exec(ctx, "SELECT read_rows, read_bytes, memory_usage FROM system.query_log WHERE type = 'QueryFinish' AND query LIKE 'SELECT id, doc, version, deleted FROM %"+name+"% FINAL WHERE deleted = 0%' ORDER BY event_time_microseconds DESC LIMIT 1 FORMAT TSV", nil)
		if err != nil {
			fatal("query_log: %v", err)
		}
		if f := strings.Fields(string(b)); len(f) == 3 {
			lv.ReadRows, _ = strconv.ParseInt(f[0], 10, 64)
			lv.ReadBytes, _ = strconv.ParseInt(f[1], 10, 64)
			lv.MemoryBytes, _ = strconv.ParseInt(f[2], 10, 64)
		}
		return lv
	}

	if *gcTest {
		const totalRows int64 = 10_000_000
		oldRows := totalRows - *recentN
		oldBase := uint64(time.Now().Add(-2 * (*ttl)).UnixNano()) - uint64(oldRows)
		var have int64
		for have < oldRows {
			k := min(*batch, oldRows-have)
			q := fmt.Sprintf("INSERT INTO %s SELECT concat('t', toString(number + %d)), 'null', %d + number + %d + 20000, 1 FROM numbers(%d)", tbl, have, oldBase, have, k)
			if _, err := ch.Exec(ctx, q, nil); err != nil {
				fatal("insert old: %v", err)
			}
			have += k
		}
		recentBase := uint64(time.Now().Add(-10 * time.Second).UnixNano())
		if *recentN > 0 {
			qr := fmt.Sprintf("INSERT INTO %s SELECT concat('r', toString(number)), 'null', %d + number, 1 FROM numbers(%d)", tbl, recentBase, *recentN)
			if _, err := ch.Exec(ctx, qr, nil); err != nil {
				fatal("insert recent: %v", err)
			}
		}
		// Add 4 live ABORTED tombstones inside TTL to verify GC preserves live records.
		for i := 0; i < 4; i++ {
			meta := store.TxnMeta{
				TxnID:     fmt.Sprintf("live-aborted-%d", i),
				CreatedAt: time.Now(),
				UpdatedAt: time.Now(),
				State:     store.StateAborted,
			}
			if _, err := eng.St.PutMetaIf(ctx, meta, store.Version{}); err != nil {
				fatal("put live meta: %v", err)
			}
		}
		waitMerges()

		// Pause automatic background part merges (while keeping ALTER TABLE DELETE
		// mutations active) and insert 10,000 older deleted=0 rows for t0..t9999 in a
		// separate part so they remain genuinely unmerged (10,010,004 physical rows)
		// when CompactMeta executes!
		onCluster := ""
		if *chCluster != "" {
			onCluster = " ON CLUSTER `" + *chCluster + "`"
		}
		if _, err := ch.Exec(ctx, fmt.Sprintf("ALTER TABLE %s%s MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1", tbl, onCluster), nil); err != nil {
			fatal("pause merges: %v", err)
		}
		q0 := fmt.Sprintf("INSERT INTO %s SELECT concat('t', toString(number)), '{\"txn_id\":\"old\",\"state\":\"PREPARED\"}', %d + number, 0 FROM numbers(10000)", tbl, oldBase)
		if _, err := ch.Exec(ctx, q0, nil); err != nil {
			fatal("insert unmerged superseded: %v", err)
		}

		// 1. Before GC (10,000,000 deletion rows + 10,000 genuinely unmerged older deleted=0 rows + 4 live ABORTED records = 10,010,004 physical rows)
		b4 := measure("E16b", "before_gc", totalRows, false)
		if b4.Live != 4 || b4.ActiveRows != totalRows+10004 {
			fatal("expected 4 live records and %d physical rows before GC, got live=%d active_rows=%d", totalRows+10004, b4.Live, b4.ActiveRows)
		}
		b4Out, _ := json.Marshal(b4)
		fmt.Println(string(b4Out))

		// 2. Run CompactMeta(ttl, syncMode=2) -> reclaims 9.8M expired rows, keeps 200k recent + 4 live
		tc0 := time.Now()
		compacted, err := ch.CompactMeta(ctx, *ttl, 2)
		if err != nil {
			fatal("compact steady: %v", err)
		}
		cms := float64(time.Since(tc0).Microseconds()) / 1000.0
		waitMerges()

		afterSteady := measure("E16b", "after_gc_steady", *recentN, false)
		afterSteady.CompactMs = cms
		afterSteady.CompactedRows = compacted
		afterSteady.RecentKept = scalar("SELECT count() FROM " + tbl + " FINAL WHERE deleted = 1")
		if afterSteady.Live != 4 || afterSteady.RecentKept != *recentN {
			fatal("steady check failed: live=%d (want 4), recentKept=%d (want %d)", afterSteady.Live, afterSteady.RecentKept, *recentN)
		}
		stOut, _ := json.Marshal(afterSteady)
		fmt.Println(string(stOut))

		// 3. Remove the 4 ABORTED markers and compact with olderThan=0 (simulating idle > T_ttl)
		for i := 0; i < 4; i++ {
			_ = eng.St.DeleteMeta(ctx, fmt.Sprintf("live-aborted-%d", i))
		}
		time.Sleep(10 * time.Millisecond)
		tc1 := time.Now()
		comp2, err := ch.CompactMeta(ctx, 0, 2)
		if err != nil {
			fatal("compact idle: %v", err)
		}
		cms2 := float64(time.Since(tc1).Microseconds()) / 1000.0
		waitMerges()

		afterIdle := measure("E16b", "after_gc_idle", 0, true)
		afterIdle.CompactMs = cms2
		afterIdle.CompactedRows = comp2
		afterIdle.RecentKept = scalar("SELECT count() FROM " + tbl + " FINAL WHERE deleted = 1")
		if afterIdle.Live != 0 || afterIdle.RecentKept != 0 {
			fatal("idle check failed: live=%d, recentKept=%d", afterIdle.Live, afterIdle.RecentKept)
		}
		idOut, _ := json.Marshal(afterIdle)
		fmt.Println(string(idOut))

		_, _ = ch.Exec(ctx, ch.DropDDL(tbl), nil)
		return
	}

	var have int64
	for _, f := range strings.Split(*levels, ",") {
		want, err := strconv.ParseInt(strings.TrimSpace(f), 10, 64)
		if err != nil || want < have {
			fatal("bad level %q", f)
		}
		for have < want {
			k := min(*batch, want-have)
			q := fmt.Sprintf("INSERT INTO %s SELECT concat('t', toString(number + %d)), 'null', number + %d + 1, 1 FROM numbers(%d)", tbl, have, have, k)
			if _, err := ch.Exec(ctx, q, nil); err != nil {
				fatal("insert: %v", err)
			}
			have += k
		}
		waitMerges()
		lv := measure("E16", "uncompacted", have, true)
		out, _ := json.Marshal(lv)
		fmt.Println(string(out))
	}
	if _, err := ch.Exec(ctx, ch.DropDDL(tbl), nil); err != nil {
		fatal("drop: %v", err)
	}
}

func fatal(f string, a ...any) {
	fmt.Fprintf(os.Stderr, "metascan: "+f+"\n", a...)
	os.Exit(1)
}
