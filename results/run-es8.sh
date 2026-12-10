#!/usr/bin/env bash
# B5: Elasticsearch 8.17.0 compatibility and performance verification on the
# 3-node separated cluster (2 vCPU, 3 GiB RAM, 1.5 GiB JVM heap per node):
#   - E1_es8: 2PCDL vs Grouped Unprotected at 1 and 32 clients (3 seeds)
#   - E6_es8: Delayed writes at F=1 (1% batches held 3 s, 1 s timeout, 200 ms poll, 3 seeds)
#   - B3_es8: 2PCDL 9-point abrupt crash recovery (9 points x 1 rep)
set -uo pipefail
cd "$(dirname "$0")"
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
CRASH=${CRASHBIN:-$([ -x ./tmcrash ] && echo ./tmcrash || echo ../bin/tmcrash)}
ESURL=${ESURL:-http://es1:9200}
mkdir -p raw b3logs
OUT=${OUT:-raw/es8.jsonl}
B3OUT=${B3OUT:-raw/es8-b3.jsonl}
touch "$OUT" "$B3OUT"

EARGS=(-engine es -es "$ESURL")
MEM=(-workload memory -agents 100 -docs 50 -k 4 -text 512)
COMMON=(-duration 30s -warmupdur 5s -timeout 20s -poll 5s -flushers 1)
n=0

sysargs() {
  case $1 in
    pcdl) echo "-mode pcdl -gc=true" ;;
    rawgc) echo "-mode rawgc -gc=true" ;;
  esac
}

rotate() {
  local s=$1; shift; local a=("$@") k=${#a[@]}
  for ((i = 0; i < k; i++)); do echo "${a[$(( (i + s) % k ))]}"; done
}

run_cell() {
  local exp=$1 sys=$2; shift 2
  n=$((n + 1))
  local key="$exp|$sys|$*"
  if grep -qF "\"cell\": \"$key\"" "$OUT"; then return 0; fi
  local probe; probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
  echo "[$n] $(date +%T) $exp $sys $* probe=${probe}ms" >&2
  if ! "$BIN" "${EARGS[@]}" "$@" -load 2>>errors-es8.log; then
    echo "  FAILED load: $key" >&2; return 0
  fi
  local line
  # shellcheck disable=SC2046
  if ! line=$("$BIN" "${EARGS[@]}" $(sysargs "$sys") "$@" 2>>errors-es8.log | tail -1) || [[ "$line" != "{"* ]]; then
    echo "  FAILED run: $key" >&2; return 0
  fi
  python3 -c 'import json,os,sys; r=json.loads(sys.argv[5]); r.update(exp=sys.argv[1], system=sys.argv[2], es_version="8.17.0", fsync_probe_ms=float(sys.argv[3]), order=int(sys.argv[4]), cell=sys.argv[6], vm=os.environ.get("VMID", "")); print(json.dumps(r))' \
    "$exp" "$sys" "$probe" "$n" "$line" "$key" >> "$OUT"
}

for seed in 1 2 3; do
  for c in 1 32; do
    for sys in $(rotate "$seed" pcdl rawgc); do
      run_cell E1_es8 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients "$c" -seed "$seed"
    done
  done
  run_cell E6_es8 pcdl "${MEM[@]}" -duration 30s -warmupdur 5s -flushers 1 -clients 16 -hang 0.01 -hangms 3000 -timeout 1s -poll 200ms -seed "$seed"
done

for point in lock:acquired read:done record:created doc:partial doc:written record:deleted rb:recorded rb:partial rb:restored; do
  after=17
  seed=1
  n=$((n + 1))
  grep -qF "\"point\": \"$point\", \"after\": $after," "$B3OUT" && continue
  echo "[$n] $(date +%T) B3_es8 $point after=$after" >&2
  lg="b3logs/es8-${point/:/-}-$after.log"
  rc=0
  "$CRASH" "${EARGS[@]}" -point "$point" -after "$after" -failp 0.2 -seed "$seed" -log "$lg" >/dev/null 2>>errors-es8.log || rc=$?
  if [ "$rc" -ne 3 ]; then echo "  crash point not reached (rc=$rc)" >&2; continue; fi
  "$CRASH" "${EARGS[@]}" -phase recover -point "$point" -after "$after" -seed "$seed" -log "$lg" 2>>errors-es8.log \
    | python3 -c 'import json,os,sys; r=json.loads(sys.stdin.read().strip().splitlines()[-1]); r["exp"]="B3_es8"; r["es_version"]="8.17.0"; r["order"]=int(sys.argv[1]); r["vm"]=os.environ.get("VMID", ""); print(json.dumps(r))' "$n" >> "$B3OUT" \
    || echo "  FAILED recover: $point" >&2
done

echo "done: $n ES 8.17.0 runs -> $OUT, $B3OUT" >&2
touch "ES8_DONE"
