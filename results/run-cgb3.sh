#!/usr/bin/env bash
# C3 (B3-cg): 9-point crash fault injection on the client-coordinated
# (Cherry Garcia) protocol on 3-node Elasticsearch.
#   - 9 crash points x 10 repetitions (after = 10 + 7*rep, -failp 0.2, 8 clients)
#   - Phase "run" kills the client process abruptly with os.Exit(3)
#   - Phase "recover" checks pre-sweep logical invariant, waits out the 2 s
#     pending-write lease when undecided writes exist, runs reader-driven
#     resolution across all documents, reconciles every numeric field and
#     effect marker, verifies liveness, and counts remaining pending writes
#     on application documents plus retained status documents in cg-status.
set -uo pipefail
cd "$(dirname "$0")"
CRASH=${CRASHBIN:-$([ -x ./tmcrash ] && echo ./tmcrash || echo ../bin/tmcrash)}
ESURL=${ESURL:-http://es1:9200}
mkdir -p raw b3logs
OUT=${OUT:-raw/es-cg-b3.jsonl}
touch "$OUT"
n=0

POINTS=(
  read:done
  prepare:partial
  prepare:done
  status:committed
  rollfwd:partial
  rollfwd:done
  abort:status
  abort:partial
  abort:cleaned
)

for point in "${POINTS[@]}"; do
  for rep in 0 1 2 3 4 5 6 7 8 9; do
    after=$((10 + 7 * rep))
    seed=$((rep + 1))
    n=$((n + 1))
    grep -qF "\"point\": \"$point\", \"after\": $after," "$OUT" && continue
    echo "[$n] $(date +%T) B3-cg $point after=$after seed=$seed" >&2
    lg="b3logs/cg-${point/:/-}-$after.log"
    rc=0
    "$CRASH" -mode cg -engine es -es "$ESURL" -point "$point" -after "$after" \
      -failp 0.2 -clients 8 -seed "$seed" -log "$lg" >/dev/null 2>>errors-es-cg-b3.log || rc=$?
    if [ "$rc" -ne 3 ]; then
      echo "  crash point not reached (rc=$rc): $point after=$after" >&2
      continue
    fi
    "$CRASH" -mode cg -engine es -es "$ESURL" -phase recover -point "$point" -after "$after" \
      -seed "$seed" -log "$lg" 2>>errors-es-cg-b3.log \
      | python3 -c 'import json,os,sys; r=json.loads(sys.stdin.read().strip().splitlines()[-1]); r["exp"]="B3cg"; r["system"]="cg"; r["order"]=int(sys.argv[1]); r["vm"]=os.environ.get("VMID", ""); print(json.dumps(r))' "$n" >> "$OUT" \
      || echo "  FAILED recover: $point $after" >&2
  done
done

echo "done: $n B3-cg runs -> $OUT" >&2
touch "CGB3_DONE"
