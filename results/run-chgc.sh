#!/usr/bin/env bash
# E16b & E16live: ClickHouse record deletion-row garbage collection.
#   1) E16b (cmd/metascan -gc): 10,000,000 deletion rows + 10,000 unmerged
#      superseded rows + 4 live ABORTED markers on 3-replica ClickHouse,
#      measuring scan latency and storage before GC, after steady-state GC
#      (200,000 within-TTL rows retained), and after idle GC (0 rows), 3 reps.
#   2) E16live (cmd/agentbench): 32 concurrent clients on 3-replica ClickHouse
#      with background deletion-row compaction (-compactpoll 2s, -abortedttl 2s)
#      while 1% of write batches are delayed past the 1 s stall timeout, 3 seeds.
set -uo pipefail
cd "$(dirname "$0")"
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
SCAN=${SCANBIN:-$([ -x ./metascan ] && echo ./metascan || echo ../bin/metascan)}
CHURL=${CHURL:-http://ch1:8123}
mkdir -p raw
OUT=${OUT:-raw/ch-gc.jsonl}
touch "$OUT"
n=0

for rep in 1 2 3; do
  n=$((n + 1))
  key="E16b|pcdl|rep=$rep"
  if ! grep -qF "\"cell\": \"$key\"" "$OUT"; then
    probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
    echo "[$n] $(date +%T) E16b metascan -gc rep=$rep probe=${probe}ms" >&2
    if outp=$("$SCAN" -ch "$CHURL" -chcluster pcdl -gc -reps 5 -rep "$rep" 2>>errors-ch-gc.log); then
      printf '%s\n' "$outp" | python3 -c 'import json,os,sys
for l in sys.stdin:
    if not l.startswith("{"): continue
    r=json.loads(l); r.update(exp="E16b", system="pcdl", fsync_probe_ms=float(sys.argv[1]), order=int(sys.argv[2]), cell=sys.argv[3], vm=os.environ.get("VMID", ""))
    print(json.dumps(r))' "$probe" "$n" "$key" >> "$OUT"
    else
      echo "  FAILED E16b rep=$rep" >&2
    fi
  fi
done

EARGS=(-engine ch -ch "$CHURL" -chcluster pcdl -chquorum 2)
MEM=(-workload memory -agents 100 -docs 50 -k 4 -text 512)
for seed in 1 2 3; do
  n=$((n + 1))
  key="E16live|pcdl|seed=$seed"
  if grep -qF "\"cell\": \"$key\"" "$OUT"; then continue; fi
  probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
  echo "[$n] $(date +%T) E16live concurrent GC + delayed writes seed=$seed probe=${probe}ms" >&2
  if ! "$BIN" "${EARGS[@]}" "${MEM[@]}" -seed "$seed" -load 2>>errors-ch-gc.log; then
    echo "  FAILED load: $key" >&2; continue
  fi
  if line=$("$BIN" "${EARGS[@]}" "${MEM[@]}" -mode pcdl -gc=true -clients 32 -flushers 4 \
      -warmupdur 5s -duration 30s -timeout 1s -poll 500ms -abortedttl 2s -compactpoll 2s \
      -hang 0.01 -hangms 1500 -samplems 5000 -seed "$seed" 2>>errors-ch-gc.log | tail -1) && [[ "$line" == "{"* ]]; then
    python3 -c 'import json,os,sys; r=json.loads(sys.argv[4]); r.update(exp="E16live", system="pcdl", fsync_probe_ms=float(sys.argv[1]), order=int(sys.argv[2]), cell=sys.argv[3], vm=os.environ.get("VMID", "")); print(json.dumps(r))' \
      "$probe" "$n" "$key" "$line" >> "$OUT"
  else
    echo "  FAILED run: $key" >&2
  fi
done

echo "done: $n CH GC runs -> $OUT" >&2
touch "CHGC_DONE"
