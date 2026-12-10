#!/usr/bin/env bash
# E17: Category (a) External-coordinator WAL (PostgreSQL 16, fsync=on,
# synchronous_commit=on) vs 2PCDL storing records in the target engine.
#
#   ENGINE=es ./run-extpg.sh   -> raw/es-extpg.jsonl
#   ENGINE=ch ./run-extpg.sh   -> raw/ch-extpg.jsonl
#
# Sweeps 5 seeds in rotated system order:
#   - clients in {1, 16, 32}: pcdl vs extpg (both with group commit, F=1)
#   - clients = 32: pcdlnogc vs extpgnogc (both without group commit)
set -uo pipefail
cd "$(dirname "$0")"
ENGINE=${ENGINE:?set ENGINE=es or ENGINE=ch}
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
mkdir -p raw
OUT=${OUT:-raw/$ENGINE-extpg.jsonl}
touch "$OUT"

if [ "$ENGINE" = es ]; then
  PGDSN=${PGDSN:-"postgres://postgres:pcdl@pges:5432/pcdl?sslmode=disable"}
  EARGS=(-engine es -es "${ESURL:-http://es1:9200}")
else
  PGDSN=${PGDSN:-"postgres://postgres:pcdl@pgch:5432/pcdl?sslmode=disable"}
  EARGS=(-engine ch -ch "${CHURL:-http://ch1:8123}" -chcluster pcdl -chquorum 2)
fi

MEM=(-workload memory -agents 100 -docs 50 -k 4 -text 512)
DUR=${DUR:-30s}; WDUR=${WDUR:-5s}
COMMON=(-duration "$DUR" -warmupdur "$WDUR" -timeout 20s -poll 5s -flushers 1)
SEEDS=${SEEDS:-"1 2 3 4 5"}
n=0

sysargs() {
  case $1 in
    pcdl) echo "-mode pcdl -gc=true" ;;
    pcdlnogc) echo "-mode pcdl -gc=false" ;;
    extpg) echo "-mode extpg -gc=true -pg $PGDSN" ;;
    extpgnogc) echo "-mode extpgnogc -gc=false -pg $PGDSN" ;;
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
  if ! "$BIN" "${EARGS[@]}" "$@" -load 2>>"errors-$ENGINE-extpg.log"; then
    echo "  FAILED load: $key" >&2; return 0
  fi
  local line
  # shellcheck disable=SC2046
  if ! line=$("$BIN" "${EARGS[@]}" $(sysargs "$sys") "$@" 2>>"errors-$ENGINE-extpg.log" | tail -1) || [[ "$line" != "{"* ]]; then
    echo "  FAILED run: $key" >&2; return 0
  fi
  python3 -c 'import json,os,sys; r=json.loads(sys.argv[5]); r.update(exp=sys.argv[1], system=sys.argv[2], fsync_probe_ms=float(sys.argv[3]), order=int(sys.argv[4]), cell=sys.argv[6], vm=os.environ.get("VMID", "")); print(json.dumps(r))' \
    "$exp" "$sys" "$probe" "$n" "$line" "$key" >> "$OUT"
}

for seed in $SEEDS; do
  for c in 1 16; do
    for sys in $(rotate "$seed" pcdl extpg); do
      run_cell E17 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients "$c" -seed "$seed"
    done
  done
  for sys in $(rotate "$seed" pcdl extpg pcdlnogc extpgnogc); do
    run_cell E17 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients 32 -seed "$seed"
  done
done

echo "done: $n E17 runs -> $OUT" >&2
touch "EXTPG_DONE_$ENGINE"
