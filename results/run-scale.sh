#!/usr/bin/env bash
# C1 (E18): Multi-host partition scale-out (P in {1, 2, 4, 8}), 5 seeds per cell.
#
# Architecture:
#   - 1 dedicated Client host (this machine) running closed-loop clients
#     (CLIENTS_PER_PART=32 -> 32, 64, 128, 256 clients; AGENTS_PER_PART=100 ->
#     100, 200, 400, 800 agents x 50 documents) and P dwell-locked auditors.
#   - P dedicated Manager hosts (mgr1..mgrP, one manager process per VM,
#     listening on :7700), completely separate from the Client host and from
#     all Engine hosts.
#   - Engine hosts scaled proportionally with P (3*P engine nodes = 3, 6, 12, 24 VMs):
#       * ENGINE=es: unified 24-node Elasticsearch cluster (es1..es24, 2 vCPU /
#         3 GiB / 1.5 GiB heap per node); partition p's agent-mem-p<p> and
#         2pcdl-meta-p<p> (3 primaries, 1 replica) are allocated to nodes
#         es<3p+1..3p+3> (-espinshards), and mgr<p+1> connects to es<3p+1..3p+3>.
#       * ENGINE=ch: P independent 3-replica ClickHouse quorum shards
#         (ch1..ch24, shard p = ch<3p+1..3p+3>, insert_quorum=2, 2 vCPU / 3 GiB
#         per replica); mgr<p+1> connects to shard p's primary replica ch<3p+1>.
#
# Usage on the Client host (with SSH access to mgr1..mgr8 and engine hosts in /etc/hosts):
#   ENGINE=es ./run-scale.sh   -> raw/es-scale.jsonl
#   ENGINE=ch ./run-scale.sh   -> raw/ch-scale.jsonl
set -uo pipefail
cd "$(dirname "$0")"
ENGINE=${ENGINE:?set ENGINE=es or ENGINE=ch}
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
REMOTE_BIN=${REMOTE_BIN:-~/2pcdl/bin/agentbench}
SSH_OPTS=(-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR)
mkdir -p raw
OUT=${OUT:-raw/$ENGINE-scale.jsonl}
touch "$OUT"

CLIENTS_PER_PART=${CLIENTS_PER_PART:-32}
AGENTS_PER_PART=${AGENTS_PER_PART:-100}
DOCS_PER_AGENT=${DOCS_PER_AGENT:-50}
DUR=${DUR:-30s}
WDUR=${WDUR:-5s}
SEEDS=${SEEDS:-"1 2 3 4 5"}
PLEVELS=(1 2 4 8)
n=0

rotate() {
  local s=$1; shift; local a=("$@") k=${#a[@]}
  for ((i = 0; i < k; i++)); do echo "${a[$(( (i + s) % k ))]}"; done
}

stop_managers() {
  local maxp=$1
  for ((p = 0; p < maxp; p++)); do
    local mhost="mgr$((p + 1))"
    ssh -n "${SSH_OPTS[@]}" "$mhost" "killall -q agentbench || true" >/dev/null 2>&1 &
  done
  wait
}

eng_host() {
  local idx=$1
  if [ "$idx" -le 12 ]; then echo "eng${idx}"; else echo "eng$((idx - 12))"; fi
}

eng_port() {
  local idx=$1
  if [ "$ENGINE" = es ]; then
    if [ "$idx" -le 12 ]; then echo "9200"; else echo "9210"; fi
  else
    if [ "$idx" -le 12 ]; then echo "8123"; else echo "8133"; fi
  fi
}

eng_datadir() {
  local idx=$1
  if [ "$idx" -le 12 ]; then echo "${REMOTE_DATA_DIR:-$HOME/2pcdl/deploy/data}"; else echo "/mnt/volb/data"; fi
}

wait_engine_disks() {
  local P=$1
  local maxn=$((3 * P))
  local waited=0
  local limit=${LIMIT:-3.0}
  local maxwait=${MAXWAIT:-900}
  while :; do
    local worst=0
    for ((idx = 1; idx <= maxn; idx++)); do
      local eh ep_dir q
      eh=$(eng_host "$idx")
      ep_dir=$(eng_datadir "$idx")
      q=$(ssh -n -o BatchMode=yes "${SSH_OPTS[@]}" "$eh" "python3 ${REMOTE_PROBE_BIN:-~/2pcdl/results/disk-probe.py} $ep_dir" 2>/dev/null || echo "99")
      worst=$(python3 -c "print(max(float('$worst'), float('${q:-99}')))")
    done
    python3 -c "import sys; sys.exit(0 if float('$worst') < $limit else 1)" && { printf '%.3f\n' "$worst"; return 0; }
    [ "$waited" -ge "$maxwait" ] && { printf '%.3f\n' "$worst"; return 0; }
    sleep 15
    waited=$((waited + 15))
  done
}

run_scale_cell() {
  local P=$1 seed=$2
  n=$((n + 1))
  local clients=$((CLIENTS_PER_PART * P))
  local agents=$((AGENTS_PER_PART * P))
  local key="E18|pcdl|engine=$ENGINE|parts=$P|clients=$clients|agents=$agents|seed=$seed"
  if grep -qF "\"cell\": \"$key\"" "$OUT"; then return 0; fi

  stop_managers 8
  local probe
  probe=$(wait_engine_disks "$P")
  echo "[$n] $(date +%T) E18 engine=$ENGINE P=$P clients=$clients agents=$agents seed=$seed max_probe=${probe}ms" >&2

  local WLOAD=(-workload memory -agents "$agents" -docs "$DOCS_PER_AGENT" -k 4 -text 512 -parts "$P" -partindex)

  # 1. Reset & load partitions
  if [ "$ENGINE" = es ]; then
    if ! "$BIN" -engine es -es "http://$(eng_host 1):$(eng_port 1)" -esshards 3 -esmetashards 3 -espinshards \
        "${WLOAD[@]}" -seed "$seed" -load 2>>"errors-$ENGINE-scale.log"; then
      echo "  FAILED ES load: $key" >&2; return 0
    fi
  else
    local load_ok=1
    for ((p = 0; p < P; p++)); do
      local r1=$((3 * p + 1))
      "$BIN" -engine ch -ch "http://$(eng_host "$r1"):$(eng_port "$r1")" -chcluster pcdl -chquorum 2 \
        "${WLOAD[@]}" -loadpart "$p" -seed "$seed" -load 2>>"errors-$ENGINE-scale.log" &
    done
    for job in $(jobs -p); do
      if ! wait "$job"; then load_ok=0; fi
    done
    if [ "$load_ok" -ne 1 ]; then
      echo "  FAILED CH load: $key" >&2; return 0
    fi
  fi

  # 2. Start P dedicated remote Manager servers on mgr1..mgrP
  local mgr_urls=""
  for ((p = 0; p < P; p++)); do
    local mhost="mgr$((p + 1))"
    local n1=$((3 * p + 1)) n2=$((3 * p + 2)) n3=$((3 * p + 3))
    local u1="http://$(eng_host "$n1"):$(eng_port "$n1")"
    local u2="http://$(eng_host "$n2"):$(eng_port "$n2")"
    local u3="http://$(eng_host "$n3"):$(eng_port "$n3")"
    local eargs
    if [ "$ENGINE" = es ]; then
      eargs="-engine es -es $u1 -esurls $u1,$u2,$u3 -esshards 3 -esmetashards 3 -espinshards"
    else
      eargs="-engine ch -ch $u1 -churls $u1,$u2,$u3 -chcluster pcdl -chquorum 2"
    fi
    ssh "${SSH_OPTS[@]}" "$mhost" "nohup $REMOTE_BIN $eargs -workload memory -agents $agents -docs $DOCS_PER_AGENT -k 4 -text 512 -parts $P -part $p -partindex -mode pcdl -gc=true -flushers 1 -timeout 20s -poll 5s -serve :7700 >/tmp/mgr-p${p}.log 2>&1 &"
    if [ -z "$mgr_urls" ]; then
      mgr_urls="http://${mhost}:7700"
    else
      mgr_urls="${mgr_urls},http://${mhost}:7700"
    fi
  done

  # Wait until every Manager server answers /health
  for ((p = 0; p < P; p++)); do
    local mhost="mgr$((p + 1))"
    local ready=0
    for _ in $(seq 1 60); do
      if curl -sf "http://${mhost}:7700/health" >/dev/null 2>&1; then
        ready=1; break
      fi
      sleep 0.25
    done
    if [ "$ready" -ne 1 ]; then
      echo "  FAILED manager health on $mhost: $key" >&2
      stop_managers "$P"
      return 0
    fi
  done

  # 3. Drive from dedicated Client host across all P Managers
  local line
  if ! line=$("$BIN" -engine "$ENGINE" -mgrs "$mgr_urls" "${WLOAD[@]}" -mode pcdl -gc=true \
      -flushers 1 -clients "$clients" -warmupdur "$WDUR" -duration "$DUR" \
      -timeout 20s -poll 5s -audit=true -seed "$seed" 2>>"errors-$ENGINE-scale.log" | tail -1) || [[ "$line" != "{"* ]]; then
    echo "  FAILED client run: $key" >&2
    stop_managers "$P"
    return 0
  fi

  stop_managers "$P"

  python3 -c 'import json,os,sys
r=json.loads(sys.argv[6])
r.update(exp="E18", system="pcdl", engine_nodes=int(sys.argv[1]), manager_hosts=int(sys.argv[2]),
         fsync_probe_ms=float(sys.argv[3]), order=int(sys.argv[4]), cell=sys.argv[5], vm=os.environ.get("VMID",""))
print(json.dumps(r))' "$((3 * P))" "$P" "$probe" "$n" "$key" "$line" >> "$OUT"
}

for seed in $SEEDS; do
  for P in $(rotate "$seed" "${PLEVELS[@]}"); do
    run_scale_cell "$P" "$seed"
  done
done

stop_managers 8
echo "done: $n E18 scale-out runs -> $OUT" >&2
touch "SCALE_DONE_$ENGINE"
