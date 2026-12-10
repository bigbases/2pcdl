#!/usr/bin/env bash
# Evaluation campaign for one engine. One harness invocation = one
# configuration = one JSON line in raw/<engine>.jsonl, tagged with its
# experiment, its position in the campaign, and the storage probe it
# started with.
#
#   ENGINE=es ./campaign.sh      Elasticsearch, three nodes
#   ENGINE=ch ./campaign.sh      ClickHouse, three replicas (quorum 2),
#                                plus E7 on non-replicated tables of ch1
#
# Experiments (memory workload unless noted: 100 agents x 50 documents,
# k = 4 documents per consolidation, 512-byte summaries, uniform access;
# 30 s of measurement after 5 s of warm-up; auditor every second):
#   E1  systems x clients {1, 4, 16, 32}, 5 seeds
#   E1c client disconnects (p = 0.05) at 16 clients, 5 seeds
#   E2  transaction size k {2, 4, 8, 16} x skew {0, 0.99}, 16 clients, 3 seeds
#   E3  partitioned managers {1, 2, 4}, 32 clients in total, 3 seeds
#   E4  TPC-C-derived, 8 warehouses, clients {1, 16, 32}, 3 seeds
#   E5  auditor off, 16 clients, 5 seeds (pairs with E1 at 16 clients)
#   E6  hung engine requests (p = 0.01, 3 s) with a 1 s watchdog timeout,
#       16 clients, 5 seeds
#   E7  (ClickHouse) native experimental transactions vs 2PCDL vs
#       Unprotected on non-replicated tables, clients {1, 4, 16}, 5 seeds
#   E6b delayed record creates: 1% of requests carrying a record create
#       fail at once and land 3 s later, 1 s watchdog timeout, 16 clients,
#       5 seeds
#   E8  group-commit write concurrency: 2PCDL with {1, 2, 4, 8, 32}
#       group-commit requests in flight, and without group commit (one
#       request per client), 32 clients, 3 seeds
#   E9  sustained load: 2PCDL, 32 clients, 20 minutes, sampled every 30 s
#       (throughput, records, physical size of records and documents)
#   E10 recovery time against the records a crashed manager left
#       {0, 32, 256, 1024} x recovery workers {1, 16, 64}, 3 repetitions
#   E11 (Elasticsearch) 2PCDL, client-coordinated, and client-coordinated
#       with the same group committer, clients {16, 32}, 5 seeds
#   E12 E11 with 10 seeds (third campaign)
#   E13 (Elasticsearch) sustained load, 20 minutes each: 2PCDL, grouped
#       client-coordinated, grouped Unprotected
#   E8b request merging at a fixed limit: 2PCDL with one request in flight,
#       merged and unmerged (one transaction step per request), and without
#       group commit, 32 clients, 3 seeds
#   E2t terminal latency under skew: k {8, 16}, skew 0.99, 16 clients,
#       2PCDL and both client-coordinated variants (Elasticsearch), 3 seeds
#   E4b TPC-C-derived at 32 clients with grouped Unprotected, 3 seeds
#   E15 delayed document creates (cmd/latecreate): 20% of requests carrying
#       a document create fail at once and land 3 s later, 8 clients x 50
#       transactions, 5 s watchdog timeout, 5 seeds; on Elasticsearch also
#       with the adapter before document tombstones (-notomb, control)
#   E16 (ClickHouse) startup against accumulated deletion rows in the
#       record table (cmd/metascan): {0, 1e5, 1e6, 1e7} rows, 3 repetitions
#   B3  manager-process crashes at 9 protocol points x 10 repetitions
#   REF a reference cell (2PCDL, 32 clients, seed 1) at the start (REF0,
#       after E7) and at the end (REF1, before E15) of the campaign: the
#       drift of the testbed over the campaign
# Order: the seed is the outer loop where a cell has several systems, and
# the systems of a cell run back to back in an order rotated by the seed.
# Separated-node campaign: ESURL or CHURL names the node the manager
# talks to, and WAITDISK="./wait-disk-nodes.sh" with NODES set probes the
# engine nodes' storage instead of the local disk.
set -uo pipefail
cd "$(dirname "$0")"
# Robustness: a failed run is logged and skipped, never fatal; the output
# files are appended to, never truncated; a cell whose key is already in
# the output is skipped, so the script can simply be restarted. PHASES
# selects experiments (default: all).
PHASES=${PHASES:-"E7 E1 E2 E3 E4 E8 E9 E10 B3"}
want() { [[ " $PHASES " == *" $1 "* ]]; }
ENGINE=${ENGINE:?set ENGINE=es or ENGINE=ch}
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
CRASH=${CRASHBIN:-$([ -x ./tmcrash ] && echo ./tmcrash || echo ../bin/tmcrash)}
mkdir -p raw
OUT=raw/$ENGINE.jsonl
B3OUT=${B3OUT:-raw/$ENGINE-b3.jsonl}
touch "$OUT" "$B3OUT"
if [ "$ENGINE" = es ]; then
  EARGS=(-engine es -es "${ESURL:-http://localhost:19401}")
  SYSTEMS=(pcdl pcdlnogc serial occ cg raw rawgc)
else
  EARGS=(-engine ch -ch "${CHURL:-http://localhost:18123}" -chcluster pcdl -chquorum 2)
  SYSTEMS=(pcdl pcdlnogc serial raw rawgc rawdirect rawdirectgc)
fi
MEM=(-workload memory -agents 100 -docs 50 -k 4 -text 512)
DUR=${DUR:-30s}; WDUR=${WDUR:-5s}
SEEDS5=${SEEDS5:-"1 2 3 4 5"}; SEEDS3=${SEEDS3:-"1 2 3"}; REPS=${REPS:-"0 1 2 3 4 5 6 7 8 9"}
COMMON=(-duration "$DUR" -warmupdur "$WDUR" -timeout 20s -poll 5s -flushers 1)
n=0

sysargs() { # system -> mode flags
  case $1 in
    pcdl) echo "-mode pcdl -gc=true" ;;
    pcdlnogc) echo "-mode pcdl -gc=false" ;;
    serial) echo "-mode serial -gc=false" ;;
    occ) echo "-mode occ" ;;
    raw) echo "-mode raw" ;;
    rawgc) echo "-mode rawgc" ;;
    chtxn) echo "-mode chtxn" ;;
    cg) echo "-mode cg -cgtimeout 2s" ;;
    cg500) echo "-mode cg -cgtimeout 500ms" ;;
    cggc) echo "-mode cggc -cgtimeout 2s" ;;
    pcdlf1u) echo "-mode pcdl -gc=true -maxbatch 1" ;;
    recscan) echo "-gc=true" ;;
    rawdirect) echo "-mode rawdirect" ;;
    rawdirectgc) echo "-mode rawdirectgc" ;;
    pcdlf*) echo "-mode pcdl -gc=true -flushers ${1#pcdlf}" ;;
  esac
}

# run EXP SYSTEM [extra args...]: load, run one configuration, append.
run() {
  local exp=$1 sys=$2; shift 2
  n=$((n + 1))
  local key="$exp|$sys|$*"
  if grep -qF "\"cell\": \"$key\"" "$OUT"; then return 0; fi
  local probe; probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
  echo "[$n] $(date +%T) $exp $sys $* probe=${probe}ms" >&2
  if ! "$BIN" "${EARGS[@]}" "$@" -load 2>>"errors-$ENGINE.log"; then
    echo "  FAILED load: $key" >&2; return 0
  fi
  local line
  # shellcheck disable=SC2046
  if ! line=$("$BIN" "${EARGS[@]}" $(sysargs "$sys") "$@" 2>>"errors-$ENGINE.log" | tail -1) || [[ "$line" != "{"* ]]; then
    echo "  FAILED run: $key" >&2; return 0
  fi
  python3 -c 'import json,os,sys; r=json.loads(sys.argv[5]); r.update(exp=sys.argv[1], system=sys.argv[2], fsync_probe_ms=float(sys.argv[3]), order=int(sys.argv[4]), cell=sys.argv[6], vm=os.environ.get("VMID", "")); print(json.dumps(r))' \
    "$exp" "$sys" "$probe" "$n" "$line" "$key" >> "$OUT"
}

rotate() { # seed, list... -> list rotated by seed
  local s=$1; shift; local a=("$@") k=${#a[@]}
  for ((i = 0; i < k; i++)); do echo "${a[$(( (i + s) % k ))]}"; done
}

# E7 (ClickHouse) first, before any replicated table exists: native
# experimental transactions vs 2PCDL vs Unprotected on non-replicated
# tables of ch1, where those transactions are available. The replicated
# phases drop these tables ON CLUSTER when they load.
if [ "$ENGINE" = ch ] && want E7; then
  SAVE=("${EARGS[@]}")
  EARGS=(-engine ch -ch "${CHURL:-http://localhost:18123}")
  for seed in $SEEDS5; do
    for c in 1 4 16; do
      for sys in $(rotate "$seed" chtxn pcdl raw); do
        run E7 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients "$c" -seed "$seed"
      done
    done
  done
  EARGS=("${SAVE[@]}")
fi

DIAG=(); [ "$ENGINE" = es ] && DIAG=(-esdiag) # Elasticsearch merge counters in the samples
want REF && run REF0 pcdl "${MEM[@]}" "${COMMON[@]}" -clients 32 -seed 1

# E1, E1c, E5, E6, E6b (each sub-experiment runs under PHASES=E1 or when named directly)
(want E1 || want E1c || want E5 || want E6 || want E6b) && for seed in $SEEDS5; do
  want E1 && for c in 1 4 16 32; do
    for sys in $(rotate "$seed" "${SYSTEMS[@]}"); do
      run E1 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients "$c" -seed "$seed"
    done
  done
  (want E1 || want E1c) && for sys in $(rotate "$seed" pcdl raw $([ "$ENGINE" = es ] && echo occ cg cg500)); do
    run E1c "$sys" "${MEM[@]}" "${COMMON[@]}" -clients 16 -crash 0.05 -seed "$seed"
  done
  (want E1 || want E5) && for sys in $(rotate "$seed" pcdl raw); do
    run E5 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients 16 -audit=false -seed "$seed"
  done
  (want E1 || want E6) && run E6 pcdl "${MEM[@]}" -duration "$DUR" -warmupdur "$WDUR" -flushers 4 -clients 16 -hang 0.01 -hangms 3000 -timeout 1s -poll 200ms -seed "$seed"
  (want E1 || want E6b) && run E6b pcdl "${MEM[@]}" -duration "$DUR" -warmupdur "$WDUR" -flushers 4 -clients 16 -hangcreate 0.01 -hangms 3000 -timeout 1s -poll 200ms -seed "$seed"
done

# E2
want E2 && for seed in $SEEDS3; do
  for k in 2 4 8 16; do
    for z in 0 0.99; do
      for sys in $(rotate "$seed" pcdl raw $([ "$ENGINE" = es ] && echo cg)); do
        run E2 "$sys" -workload memory -agents 100 -docs 50 -k "$k" -zipf "$z" -text 512 "${COMMON[@]}" -clients 16 -seed "$seed"
      done
    done
  done
done

# E3: partitioned managers (aggregate line tagged part = -1)
want E3 && for seed in $SEEDS3; do
  for parts in 1 2 4; do
    n=$((n + 1))
    key="E3|pcdl|parts=$parts|seed=$seed"
    grep -qF "\"cell\": \"$key\"" "$OUT" && continue
    probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
    echo "[$n] $(date +%T) E3 pcdl parts=$parts probe=${probe}ms" >&2
    ./run-parts.sh "$BIN" "$parts" 32 1000 -- "${EARGS[@]}" "${MEM[@]}" -mode pcdl -gc=true -duration "$DUR" -warmupdur "$WDUR" -timeout 20s -poll 5s -flushers 1 -seed "$seed" \
      | python3 -c 'import json,os,sys
for line in sys.stdin:
    if not line.strip().startswith("{"): continue
    r=json.loads(line); r.update(exp="E3", system="pcdl", fsync_probe_ms=float(sys.argv[1]), order=int(sys.argv[2]), vm=os.environ.get("VMID", ""))
    if r.get("aggregate"): r["cell"]=sys.argv[3]
    print(json.dumps(r))' "$probe" "$n" "$key" >> "$OUT" || echo "  FAILED run: $key" >&2
  done
done

# E4: TPC-C-derived
TP=(-workload tpcc -wh 8)
TPS=(pcdl serial raw); [ "$ENGINE" = es ] && TPS+=(occ cg)
want E4 && for seed in $SEEDS3; do
  for c in 1 16 32; do
    for sys in $(rotate "$seed" "${TPS[@]}"); do
      run E4 "$sys" "${TP[@]}" "${COMMON[@]}" -clients "$c" -seed "$seed"
    done
  done
done

# E8: group-commit write concurrency (system pcdlfN = N requests in flight)
want E8 && for seed in $SEEDS3; do
  for sys in $(rotate "$seed" pcdlf1 pcdlf2 pcdlf4 pcdlf8 pcdlf32 pcdlnogc); do
    run E8 "$sys" "${MEM[@]}" -duration "$DUR" -warmupdur "$WDUR" -timeout 20s -poll 5s -clients 32 -seed "$seed"
  done
done

# E9: sustained load
want E9 && run E9 pcdl "${MEM[@]}" -duration 20m -warmupdur "$WDUR" -timeout 20s -poll 5s -flushers 1 -clients 32 -samplems 30000 "${DIAG[@]}" -seed 1

# E10: recovery time against the records left
want E10 && for rep in 1 2 3; do
  for nrec in 0 32 256 1024; do
    for wk in 1 16 64; do
      run E10 recscan "${MEM[@]}" -recscan "$nrec" -recworkers "$wk" -seed "$rep"
    done
  done
done

# E11, E8b, E2t, E4b (second campaign)
want E11 && [ "$ENGINE" = es ] && for seed in $SEEDS5; do
  for c in 16 32; do
    for sys in $(rotate "$seed" pcdl cg cggc); do
      run E11 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients "$c" -seed "$seed"
    done
  done
done
# E12: E11 with 10 seeds on one machine, so that the 32-client intervals
# can separate the protocols.
want E12 && [ "$ENGINE" = es ] && for seed in 1 2 3 4 5 6 7 8 9 10; do
  for c in 16 32; do
    for sys in $(rotate "$seed" pcdl cg cggc); do
      run E12 "$sys" "${MEM[@]}" "${COMMON[@]}" -clients "$c" -seed "$seed"
    done
  done
done
# E13: sustained load for 2PCDL and the grouped baselines on one machine,
# seeds E13SEEDS (default 1 to 3), the systems in an order rotated by seed.
want E13 && [ "$ENGINE" = es ] && for seed in ${E13SEEDS:-1 2 3}; do
  for sys in $(rotate "$((seed - 1))" pcdl cggc rawgc); do
    run E13 "$sys" "${MEM[@]}" -duration 20m -warmupdur "$WDUR" -timeout 20s -poll 5s -flushers 1 -clients 32 -samplems 30000 "${DIAG[@]}" -seed "$seed"
  done
done
want E8b && for seed in $SEEDS3; do
  for sys in $(rotate "$seed" pcdl pcdlf1u pcdlnogc); do
    run E8b "$sys" "${MEM[@]}" "${COMMON[@]}" -clients 32 -seed "$seed"
  done
done
want E2t && [ "$ENGINE" = es ] && for seed in $SEEDS3; do
  for k in 8 16; do
    for sys in $(rotate "$seed" pcdl cg cggc); do
      run E2t "$sys" -workload memory -agents 100 -docs 50 -k "$k" -zipf 0.99 -text 512 "${COMMON[@]}" -clients 16 -seed "$seed"
    done
  done
done
E4S=(pcdl raw rawgc); [ "$ENGINE" = ch ] && E4S+=(rawdirect rawdirectgc)
want E4b && for seed in $SEEDS3; do
  for sys in $(rotate "$seed" "${E4S[@]}"); do
    run E4b "$sys" "${TP[@]}" "${COMMON[@]}" -clients 32 -seed "$seed"
  done
done

want REF && run REF1 pcdl "${MEM[@]}" "${COMMON[@]}" -clients 32 -seed 1

# runx EXP SYSTEM FILE CMD...: one run of a separate harness; every JSON
# line it prints is appended to FILE, tagged like run's lines.
runx() {
  local exp=$1 sys=$2 file=$3; shift 3
  n=$((n + 1))
  local key="$exp|$sys|$*"
  touch "$file"; if grep -qF "\"cell\": \"$key\"" "$file"; then return 0; fi
  local probe; probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
  echo "[$n] $(date +%T) $exp $sys $* probe=${probe}ms" >&2
  local outp
  if ! outp=$("$@" 2>>"errors-$ENGINE.log"); then echo "  FAILED run: $key" >&2; return 0; fi
  printf '%s\n' "$outp" | python3 -c 'import json,os,sys
for l in sys.stdin:
    if not l.startswith("{"): continue
    r=json.loads(l); r.update(exp=sys.argv[1], system=sys.argv[2], fsync_probe_ms=float(sys.argv[3]), order=int(sys.argv[4]), cell=sys.argv[5], vm=os.environ.get("VMID", "")); print(json.dumps(r))' \
    "$exp" "$sys" "$probe" "$n" "$key" >> "$file"
}

# E15: delayed document creates (2PCDL vs physical-delete control on ES)
LATE=${LATEBIN:-$([ -x ./latecreate ] && echo ./latecreate || echo ../bin/latecreate)}
want E15 && for seed in $SEEDS5; do
  runx E15 pcdl "raw/$ENGINE-late.jsonl" "$LATE" "${EARGS[@]}" -seed "$seed"
  [ "$ENGINE" = es ] && runx E15 notomb "raw/$ENGINE-late.jsonl" "$LATE" "${EARGS[@]}" -notomb -seed "$seed"
done

# E16: startup against accumulated ClickHouse deletion rows
want E16 && [ "$ENGINE" = ch ] && for rep in 1 2 3; do
  runx E16 pcdl raw/ch-scan.jsonl "${SCANBIN:-$([ -x ./metascan ] && echo ./metascan || echo ../bin/metascan)}" -ch "${CHURL:-http://localhost:18123}" -chcluster pcdl -levels 0,100000,1000000,10000000 -reps 5 -rep "$rep"
done

# B3: manager-process crashes
want B3 && for point in lock:acquired read:done record:created doc:partial doc:written record:deleted rb:recorded rb:partial rb:restored; do
  for rep in $REPS; do
    after=$((10 + 7 * rep))
    seed=$((rep + 1))
    n=$((n + 1))
    grep -qF "\"point\": \"$point\", \"after\": $after," "$B3OUT" && continue
    echo "[$n] $(date +%T) B3 $point after=$after" >&2
    mkdir -p b3logs
    lg="b3logs/$ENGINE-${point/:/-}-$after.log"
    rc=0; "$CRASH" "${EARGS[@]}" -point "$point" -after "$after" -failp 0.2 -seed "$seed" -log "$lg" >/dev/null 2>>"errors-$ENGINE.log" || rc=$?
    if [ "$rc" -ne 3 ]; then echo "  crash point not reached (rc=$rc)" >&2; continue; fi
    "$CRASH" "${EARGS[@]}" -phase recover -point "$point" -after "$after" -seed "$seed" -log "$lg" 2>>"errors-$ENGINE.log" \
      | python3 -c 'import json,os,sys; r=json.loads(sys.stdin.read().strip().splitlines()[-1]); r["order"]=int(sys.argv[1]); r["vm"]=os.environ.get("VMID", ""); print(json.dumps(r))' "$n" >> "$B3OUT" || echo "  FAILED recover: $point $after" >&2
  done
done
echo "done: $n runs -> $OUT, $B3OUT" >&2
touch "ALL_DONE_$ENGINE"
