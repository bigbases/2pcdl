#!/usr/bin/env bash
# Run one configuration with K partitions, one manager process each, and
# print one JSON line per partition followed by one aggregate line.
#
# usage: run-parts.sh BIN K TOTAL_CLIENTS TOTAL_TXNS -- <agentbench args...>
# The engine is loaded once with K record indices or tables; every process
# then starts its warm-up at the same wall-clock time (-startat).
set -euo pipefail
bin=$1 k=$2 clients=$3 txns=$4; shift 4
[ "$1" = "--" ] && shift
args=("$@")
"$bin" "${args[@]}" -parts "$k" -load >/dev/null 2>&1
per_c=$(( clients / k )); [ "$per_c" -lt 1 ] && per_c=1
per_t=$(( txns / k ))
start=$(( $(date +%s) * 1000 + 3000 ))
tmp=$(mktemp -d)
pids=()
for ((p = 0; p < k; p++)); do
  "$bin" "${args[@]}" -parts "$k" -part "$p" -clients "$per_c" -txns "$per_t" -startat "$start" >"$tmp/p$p.json" 2>"$tmp/p$p.err" &
  pids+=($!)
done
rc=0
for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
if [ "$rc" -ne 0 ]; then cat "$tmp"/*.err >&2; exit 1; fi
cat "$tmp"/p*.json
python3 - "$tmp" <<'PY'
import json, sys, glob
rs = [json.loads(open(f, encoding="utf-8").read().strip().splitlines()[-1]) for f in sorted(glob.glob(sys.argv[1] + "/p*.json"))]
a = dict(rs[0])
a["part"] = -1
a["clients"] = sum(r["clients"] for r in rs)
a["units"] = sum(r["units"] for r in rs)
for key in ["committed", "aborted", "abandoned", "crashed", "errors", "retries", "audits", "audit_violations",
            "audit_skipped", "final_violations", "doc_mismatches", "records_left", "gc_requests", "gc_waves"]:
    a[key] = sum(r[key] for r in rs)
a["start_ns"] = min(r["start_ns"] for r in rs)
a["end_ns"] = max(r["end_ns"] for r in rs)
a["duration_s"] = (a["end_ns"] - a["start_ns"]) / 1e9
# Throughput: the sum of the partitions' throughputs, each over its own
# measured window (the windows overlap because all start at -startat).
a["tps"] = sum(r["tps"] for r in rs)
a["tps_window"] = a["committed"] / a["duration_s"]
a["p50_ms"] = max(r["p50_ms"] for r in rs)  # upper bound: worst partition
a["p95_ms"] = max(r["p95_ms"] for r in rs)
a["p99_ms"] = max(r["p99_ms"] for r in rs)
a.pop("phase_ms", None)
a["aggregate"] = True
print(json.dumps(a))
PY
rm -rf "$tmp"
