#!/usr/bin/env bash
# C4 (E19): Manager strong scaling over a FIXED shared engine cluster.
#
# Topology (100% 1-VM-per-node, zero shared hosts):
#   - 1 dedicated Client host (cl) driving 32*P closed-loop clients (32, 64,
#     128, 256 clients for P = 1, 2, 4, 8) and P dwell-locked auditors over a
#     FIXED 800-agent (40,000-document) dataset.
#   - P dedicated Manager hosts (mgr1..mgrP, one manager process per VM, F=1).
#   - One FIXED shared engine cluster of ENODES in {3, 6} dedicated VMs
#     (eng1..eng{ENODES}, each limited to 2.0 hardware threads and 3 GiB RAM,
#     1.5 GiB JVM heap on Elasticsearch):
#       * ENGINE=es, ENODES=3: 3-node ES cluster (3 primaries, 1 replica)
#       * ENGINE=es, ENODES=6: 6-node ES cluster (6 primaries, 1 replica)
#       * ENGINE=ch, ENODES=3: 1-shard x 3-replica CH quorum cluster (insert_quorum=2)
#       * ENGINE=ch, ENODES=6: 2-shard x 3-replica CH quorum cluster (insert_quorum=2)
#
# Telemetry recorded per run alongside throughput & p95 latency:
#   - Per-engine-node container CPU % of its 2.0-thread limit during measurement
#   - Active Manager process CPU % (of 8-thread host and of 1 thread)
#   - Pre-run idle 4 KiB O_DSYNC fsync latency AND mid-run under-load fsync latency
#   - Merged rounds/request (gc_waves / gc_requests) and engine HTTP requests/unit
#
# Usage on the Client host:
#   ENGINE=es ENODES=3 ./run-strong.sh   -> raw/es-strong3.jsonl
#   ENGINE=es ENODES=6 ./run-strong.sh   -> raw/es-strong6.jsonl
#   ENGINE=ch ENODES=3 ./run-strong.sh   -> raw/ch-strong3.jsonl
#   ENGINE=ch ENODES=6 ./run-strong.sh   -> raw/ch-strong6.jsonl
set -uo pipefail
cd "$(dirname "$0")"
ENGINE=${ENGINE:?set ENGINE=es or ENGINE=ch}
ENODES=${ENODES:-3}
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
REMOTE_BIN=${REMOTE_BIN:-~/2pcdl/bin/agentbench}
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR)
mkdir -p raw
OUT=${OUT:-raw/${ENGINE}-strong${ENODES}.jsonl}
touch "$OUT"

CLIENTS_PER_PART=${CLIENTS_PER_PART:-32}
AGENTS=${AGENTS:-800}
DOCS_PER_AGENT=${DOCS_PER_AGENT:-50}
DUR=${DUR:-30s}
WDUR=${WDUR:-5s}
SEEDS=${SEEDS:-"1 2 3 4 5"}
PLEVELS_STR=${PLEVELS_STR:-"1 2 4 8"}
read -r -a PLEVELS <<< "$PLEVELS_STR"
DISCARD_WARMUP=${DISCARD_WARMUP:-1}
WARMUP_CLUSTER_DUR=${WARMUP_CLUSTER_DUR:-60s}
n=0

rotate() {
  local s=$1; shift; local a=("$@") k=${#a[@]}
  for ((i = 0; i < k; i++)); do echo "${a[$(( (i + s) % k ))]}"; done
}

stop_managers() {
  local maxp=$1
  for ((p = 0; p < maxp; p++)); do
    ssh -n "${SSH_OPTS[@]}" "mgr$((p + 1))" "killall -q agentbench || true" >/dev/null 2>&1 &
  done
  wait
}

wait_engine_disks() {
  local nodes=""
  for ((idx = 1; idx <= ENODES; idx++)); do
    nodes="$nodes eng${idx}"
  done
  NODES="$nodes" ./wait-disk-nodes.sh
}

sample_telemetry() {
  # Runs in background during warmup (5 s) + measurement (30 s):
  #   t=7s:  snapshot0 of engine container cgroup CPU usec & manager proc ticks
  #   t=17s: live under-load 4 KiB O_DSYNC disk probe on eng1..eng{ENODES}
  #   t=30s: snapshot1 of engine container cgroup CPU usec & manager proc ticks
  local P=$1 out_json=$2
  sleep 7
  local tdir
  tdir=$(mktemp -d)

  for ((idx = 1; idx <= ENODES; idx++)); do
    ssh -n "${SSH_OPTS[@]}" "eng${idx}" 'python3 -c "
import subprocess, time
pid = subprocess.check_output([\"sudo\", \"docker\", \"inspect\", \"--format\", \"{{.State.Pid}}\", \"pcdl-eng\"]).decode().strip()
cg = [l.split(\":\", 2)[2].strip() for l in open(f\"/proc/{pid}/cgroup\") if l.startswith(\"0::\")][0]
u = [int(l.split()[1]) for l in open(f\"/sys/fs/cgroup{cg}/cpu.stat\") if l.startswith(\"usage_usec\")][0]
print(f\"{time.time():.6f} {u}\")
"' > "$tdir/ecpu0_${idx}" 2>/dev/null &
  done
  for ((p = 0; p < P; p++)); do
    ssh -n "${SSH_OPTS[@]}" "mgr$((p + 1))" 'python3 -c "
import glob, os, time
ticks = 0
for cp in glob.glob(\"/proc/[0-9]*/comm\"):
    try:
        if open(cp).read().strip() == \"agentbench\":
            pid = cp.split(\"/\")[2]
            st = open(\"/proc/\" + pid + \"/stat\").read().rsplit(\")\", 1)[1].split()
            ticks += int(st[11]) + int(st[12])
    except Exception:
        pass
hz = os.sysconf(\"SC_CLK_TCK\")
print(f\"{time.time():.6f} {ticks} {hz} {os.cpu_count()}\")
"' > "$tdir/mcpu0_${p}" 2>/dev/null &
  done
  python3 -c '
import time
lines = [l.strip() for l in open("/proc/stat") if l.startswith("cpu")]
net_rx = net_tx = 0
for l in open("/proc/net/dev"):
    if ":" not in l: continue
    iface, rest = l.split(":", 1)
    if iface.strip() == "lo": continue
    cols = rest.split()
    net_rx += int(cols[0]); net_tx += int(cols[8])
print(f"{time.time():.6f} {net_rx} {net_tx}")
for l in lines: print(l)
' > "$tdir/cl0" 2>/dev/null &
  wait

  sleep 10
  for ((idx = 1; idx <= ENODES; idx++)); do
    ssh -n "${SSH_OPTS[@]}" "eng${idx}" "python3 ${REMOTE_PROBE_BIN:-~/2pcdl/results/disk-probe.py} ${REMOTE_PROBE_DIR:-~/2pcdl/deploy/data}" > "$tdir/fsync_${idx}" 2>/dev/null &
  done
  wait

  sleep 12
  for ((idx = 1; idx <= ENODES; idx++)); do
    ssh -n "${SSH_OPTS[@]}" "eng${idx}" 'python3 -c "
import subprocess, time
pid = subprocess.check_output([\"sudo\", \"docker\", \"inspect\", \"--format\", \"{{.State.Pid}}\", \"pcdl-eng\"]).decode().strip()
cg = [l.split(\":\", 2)[2].strip() for l in open(f\"/proc/{pid}/cgroup\") if l.startswith(\"0::\")][0]
u = [int(l.split()[1]) for l in open(f\"/sys/fs/cgroup{cg}/cpu.stat\") if l.startswith(\"usage_usec\")][0]
print(f\"{time.time():.6f} {u}\")
"' > "$tdir/ecpu1_${idx}" 2>/dev/null &
  done
  for ((p = 0; p < P; p++)); do
    ssh -n "${SSH_OPTS[@]}" "mgr$((p + 1))" 'python3 -c "
import glob, os, time
ticks = 0
for cp in glob.glob(\"/proc/[0-9]*/comm\"):
    try:
        if open(cp).read().strip() == \"agentbench\":
            pid = cp.split(\"/\")[2]
            st = open(\"/proc/\" + pid + \"/stat\").read().rsplit(\")\", 1)[1].split()
            ticks += int(st[11]) + int(st[12])
    except Exception:
        pass
hz = os.sysconf(\"SC_CLK_TCK\")
print(f\"{time.time():.6f} {ticks} {hz} {os.cpu_count()}\")
"' > "$tdir/mcpu1_${p}" 2>/dev/null &
  done
  python3 -c '
import time
lines = [l.strip() for l in open("/proc/stat") if l.startswith("cpu")]
net_rx = net_tx = 0
for l in open("/proc/net/dev"):
    if ":" not in l: continue
    iface, rest = l.split(":", 1)
    if iface.strip() == "lo": continue
    cols = rest.split()
    net_rx += int(cols[0]); net_tx += int(cols[8])
print(f"{time.time():.6f} {net_rx} {net_tx}")
for l in lines: print(l)
' > "$tdir/cl1" 2>/dev/null &
  wait

  python3 - "$tdir" "$ENODES" "$P" > "$out_json" <<'PY'
import json, os, sys
tdir, enodes, P = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
ecpus, fsyncs, mcore, mhost = [], [], [], []
for idx in range(1, enodes + 1):
    try:
        t0, u0 = open(f"{tdir}/ecpu0_{idx}").read().split()
        t1, u1 = open(f"{tdir}/ecpu1_{idx}").read().split()
        dt = max(0.001, float(t1) - float(t0))
        # Percentage of the container's 2.0-hardware-thread limit
        pct = min(100.0, max(0.0, 100.0 * (int(u1) - int(u0)) / (dt * 1e6 * 2.0)))
        ecpus.append(round(pct, 2))
    except Exception:
        pass
    try:
        fsyncs.append(round(float(open(f"{tdir}/fsync_{idx}").read().strip()), 3))
    except Exception:
        pass
for p in range(P):
    try:
        t0, k0, hz, nc = open(f"{tdir}/mcpu0_{p}").read().split()
        t1, k1, _, _ = open(f"{tdir}/mcpu1_{p}").read().split()
        dt = max(0.001, float(t1) - float(t0))
        cores_used = (int(k1) - int(k0)) / float(hz) / dt
        mcore.append(round(100.0 * cores_used, 2))
        mhost.append(round(100.0 * cores_used / float(nc), 2))
    except Exception:
        pass

cl_mean = cl_max = cl_rx_mbps = cl_tx_mbps = 0.0
try:
    def parse_cl(path):
        ls = open(path).read().strip().splitlines()
        ts, rx, tx = ls[0].split()
        cpus = {}
        for l in ls[1:]:
            ps = l.split()
            vals = [int(x) for x in ps[1:]]
            idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
            cpus[ps[0]] = (sum(vals), idle)
        return float(ts), int(rx), int(tx), cpus
    ct0, rx0, tx0, cp0 = parse_cl(f"{tdir}/cl0")
    ct1, rx1, tx1, cp1 = parse_cl(f"{tdir}/cl1")
    cdt = max(0.001, ct1 - ct0)
    cl_rx_mbps = round((rx1 - rx0) * 8.0 / cdt / 1e6, 2)
    cl_tx_mbps = round((tx1 - tx0) * 8.0 / cdt / 1e6, 2)
    core_pcts = []
    for k in sorted(cp0):
        if k == "cpu":
            tot_d = cp1[k][0] - cp0[k][0]
            idl_d = cp1[k][1] - cp0[k][1]
            cl_mean = round(100.0 * (1.0 - idl_d / max(1, tot_d)), 2)
        elif k.startswith("cpu"):
            tot_d = cp1[k][0] - cp0[k][0]
            idl_d = cp1[k][1] - cp0[k][1]
            core_pcts.append(round(100.0 * (1.0 - idl_d / max(1, tot_d)), 2))
    cl_max = max(core_pcts) if core_pcts else cl_mean
except Exception:
    pass

out = {
    "engine_node_cpu_pct": ecpus,
    "engine_cpu_mean_pct": round(sum(ecpus) / len(ecpus), 2) if ecpus else 0.0,
    "engine_cpu_max_pct": round(max(ecpus), 2) if ecpus else 0.0,
    "fsync_load_node_ms": fsyncs,
    "fsync_load_mean_ms": round(sum(fsyncs) / len(fsyncs), 3) if fsyncs else 0.0,
    "fsync_load_max_ms": round(max(fsyncs), 3) if fsyncs else 0.0,
    "manager_core_mean_pct": round(sum(mcore) / len(mcore), 2) if mcore else 0.0,
    "manager_host_mean_pct": round(sum(mhost) / len(mhost), 2) if mhost else 0.0,
    "manager_host_max_pct": round(max(mhost), 2) if mhost else 0.0,
    "client_cpu_mean_pct": cl_mean,
    "client_cpu_max_core_pct": cl_max,
    "client_rx_mbps": cl_rx_mbps,
    "client_tx_mbps": cl_tx_mbps,
    "client_net_mbps": round(cl_rx_mbps + cl_tx_mbps, 2),
}
print(json.dumps(out))
PY
  rm -rf "$tdir"
}

run_strong_cell() {
  local P=$1 seed=$2
  n=$((n + 1))
  local clients=$((CLIENTS_PER_PART * P))
  local key="E19|pcdl|engine=$ENGINE|enodes=$ENODES|parts=$P|clients=$clients|agents=$AGENTS|seed=$seed"
  if grep -qF "\"cell\": \"$key\"" "$OUT"; then return 0; fi

  stop_managers 8
  local probe
  probe=$(wait_engine_disks)
  echo "[$n] $(date +%T) E19 engine=$ENGINE enodes=$ENODES P=$P clients=$clients agents=$AGENTS seed=$seed idle_probe=${probe}ms" >&2

  local WLOAD=(-workload memory -agents "$AGENTS" -docs "$DOCS_PER_AGENT" -k 4 -text 512 -parts "$P")

  # 1. Reset & load the fixed 40,000-document dataset on the shared engine cluster
  #    Shared document index agent-mem has ENODES primary shards (1 replica);
  #    each partition's private WAL index 2pcdl-meta-p<p> has 1 primary shard (1 replica)
  #    so partition WAL primaries distribute across the ENODES shared nodes as P grows.
  if [ "$ENGINE" = es ]; then
    if ! "$BIN" -engine es -es http://eng1:9200 -esshards "$ENODES" -esmetashards 1 \
        "${WLOAD[@]}" -seed "$seed" -load 2>>"errors-${ENGINE}-strong${ENODES}.log"; then
      echo "  FAILED ES load: $key" >&2; return 0
    fi
  else
    if [ "$ENODES" -eq 3 ]; then
      if ! "$BIN" -engine ch -ch http://eng1:8123 -chcluster pcdl -chquorum 2 \
          "${WLOAD[@]}" -seed "$seed" -load 2>>"errors-${ENGINE}-strong${ENODES}.log"; then
        echo "  FAILED CH3 load: $key" >&2; return 0
      fi
      for r in 1 2 3; do
        curl -sf -X POST "http://eng${r}:8123/" --data-binary "SYSTEM SYNC REPLICA \`agent-mem\`" >/dev/null || true
      done
    else
      # 6-node CH = 2 shards x 3 replicas (Shard 0: eng1..3, Shard 1: eng4..6),
      # striped evenly across both shards by ShardedCHStore for ALL P in {1,2,4,8}.
      if ! "$BIN" -engine ch \
          -ch http://eng1:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 \
          -ch2 http://eng4:8123 -churls2 http://eng4:8123,http://eng5:8123,http://eng6:8123 \
          -chcluster pcdl -chquorum 2 \
          "${WLOAD[@]}" -seed "$seed" -load 2>>"errors-${ENGINE}-strong${ENODES}.log"; then
        echo "  FAILED CH6 load: $key" >&2; return 0
      fi
      for r in 1 2 3 4 5 6; do
        curl -sf -X POST "http://eng${r}:8123/" --data-binary "SYSTEM SYNC REPLICA \`agent-mem\`" >/dev/null || true
      done
    fi
  fi

  # 2. Start P dedicated Manager hosts (mgr1..mgrP) against the shared engine cluster
  local mgr_urls=""
  local all_es_urls=""
  for ((idx = 1; idx <= ENODES; idx++)); do
    [ -n "$all_es_urls" ] && all_es_urls+=","
    all_es_urls+="http://eng${idx}:9200"
  done

  for ((p = 0; p < P; p++)); do
    local mhost="mgr$((p + 1))"
    local eargs
    if [ "$ENGINE" = es ]; then
      local primary="eng$(( (p % ENODES) + 1 ))"
      eargs="-engine es -es http://${primary}:9200 -esurls ${all_es_urls} -esrr -esshards $ENODES -esmetashards 1"
    else
      if [ "$ENODES" -eq 3 ]; then
        local ridx=$(( (p % 3) + 1 ))
        eargs="-engine ch -ch http://eng${ridx}:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 -chcluster pcdl -chquorum 2"
      else
        local r0=$(( (p % 3) + 1 ))
        local r1=$(( 3 + (p % 3) + 1 ))
        eargs="-engine ch -ch http://eng${r0}:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 -ch2 http://eng${r1}:8123 -churls2 http://eng4:8123,http://eng5:8123,http://eng6:8123 -chcluster pcdl -chquorum 2"
      fi
    fi
    ssh -n "${SSH_OPTS[@]}" "$mhost" "nohup $REMOTE_BIN $eargs -workload memory -agents $AGENTS -docs $DOCS_PER_AGENT -k 4 -text 512 -parts $P -part $p -mode pcdl -gc=true -flushers 1 -timeout 20s -poll 5s -serve :7700 >/tmp/mgr-p${p}.log 2>&1 &"
    [ -n "$mgr_urls" ] && mgr_urls+=","
    mgr_urls+="http://${mhost}:7700"
  done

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

  # 3. Launch background telemetry sampler + drive 32*P clients from dedicated Client host
  local tel_json="/tmp/tel-${ENGINE}-${ENODES}-p${P}-s${seed}.json"
  rm -f "$tel_json"
  sample_telemetry "$P" "$tel_json" &
  local tel_pid=$!

  local line
  if ! line=$("$BIN" -engine "$ENGINE" -mgrs "$mgr_urls" "${WLOAD[@]}" -mode pcdl -gc=true \
      -flushers 1 -clients "$clients" -warmupdur "$WDUR" -duration "$DUR" \
      -timeout 20s -poll 5s -audit=true -seed "$seed" 2>>"errors-${ENGINE}-strong${ENODES}.log" | tail -1) || [[ "$line" != "{"* ]]; then
    echo "  FAILED client run: $key" >&2
    wait "$tel_pid" 2>/dev/null || true
    stop_managers "$P"
    return 0
  fi

  wait "$tel_pid" 2>/dev/null || true
  stop_managers "$P"

  python3 -c 'import json,os,sys
r = json.loads(sys.argv[6])
tel = json.load(open(sys.argv[7])) if os.path.exists(sys.argv[7]) else {}
r.update(tel)
r.update(exp="E19", scaling="strong", system="pcdl", engine_nodes=int(sys.argv[1]),
         manager_hosts=int(sys.argv[2]), fsync_probe_ms=float(sys.argv[3]),
         order=int(sys.argv[4]), cell=sys.argv[5], vm=os.environ.get("VMID",""))
print(json.dumps(r))' "$ENODES" "$P" "$probe" "$n" "$key" "$line" "$tel_json" >> "$OUT"
  rm -f "$tel_json"
}

run_discard_warmup() {
  stop_managers 8
  local probe
  probe=$(wait_engine_disks)
  echo "[warmup] $(date +%T) discarding 1 x ${WARMUP_CLUSTER_DUR} P=1 cluster warmup (engine=$ENGINE enodes=$ENODES idle_probe=${probe}ms)" >&2
  local WLOAD=(-workload memory -agents "$AGENTS" -docs "$DOCS_PER_AGENT" -k 4 -text 512 -parts 1)
  local all_es_urls=""
  for ((idx = 1; idx <= ENODES; idx++)); do
    [ -n "$all_es_urls" ] && all_es_urls+=","
    all_es_urls+="http://eng${idx}:9200"
  done
  if [ "$ENGINE" = es ]; then
    "$BIN" -engine es -es http://eng1:9200 -esshards "$ENODES" -esmetashards 1 "${WLOAD[@]}" -seed 999 -load 2>>"errors-${ENGINE}-strong${ENODES}.log" || true
    ssh -n "${SSH_OPTS[@]}" mgr1 "nohup $REMOTE_BIN -engine es -es http://eng1:9200 -esurls ${all_es_urls} -esrr -esshards $ENODES -esmetashards 1 -workload memory -agents $AGENTS -docs $DOCS_PER_AGENT -k 4 -text 512 -parts 1 -part 0 -mode pcdl -gc=true -flushers 1 -timeout 20s -poll 5s -serve :7700 >/tmp/mgr-warmup.log 2>&1 &"
  else
    if [ "$ENODES" -eq 3 ]; then
      "$BIN" -engine ch -ch http://eng1:8123 -chcluster pcdl -chquorum 2 "${WLOAD[@]}" -seed 999 -load 2>>"errors-${ENGINE}-strong${ENODES}.log" || true
      for r in 1 2 3; do curl -sf -X POST "http://eng${r}:8123/" --data-binary "SYSTEM SYNC REPLICA \`agent-mem\`" >/dev/null || true; done
      ssh -n "${SSH_OPTS[@]}" mgr1 "nohup $REMOTE_BIN -engine ch -ch http://eng1:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 -chcluster pcdl -chquorum 2 -workload memory -agents $AGENTS -docs $DOCS_PER_AGENT -k 4 -text 512 -parts 1 -part 0 -mode pcdl -gc=true -flushers 1 -timeout 20s -poll 5s -serve :7700 >/tmp/mgr-warmup.log 2>&1 &"
    else
      "$BIN" -engine ch -ch http://eng1:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 -ch2 http://eng4:8123 -churls2 http://eng4:8123,http://eng5:8123,http://eng6:8123 -chcluster pcdl -chquorum 2 "${WLOAD[@]}" -seed 999 -load 2>>"errors-${ENGINE}-strong${ENODES}.log" || true
      for r in 1 2 3 4 5 6; do curl -sf -X POST "http://eng${r}:8123/" --data-binary "SYSTEM SYNC REPLICA \`agent-mem\`" >/dev/null || true; done
      ssh -n "${SSH_OPTS[@]}" mgr1 "nohup $REMOTE_BIN -engine ch -ch http://eng1:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 -ch2 http://eng4:8123 -churls2 http://eng4:8123,http://eng5:8123,http://eng6:8123 -chcluster pcdl -chquorum 2 -workload memory -agents $AGENTS -docs $DOCS_PER_AGENT -k 4 -text 512 -parts 1 -part 0 -mode pcdl -gc=true -flushers 1 -timeout 20s -poll 5s -serve :7700 >/tmp/mgr-warmup.log 2>&1 &"
    fi
  fi
  for _ in $(seq 1 60); do curl -sf "http://mgr1:7700/health" >/dev/null 2>&1 && break; sleep 0.25; done
  "$BIN" -engine "$ENGINE" -mgrs "http://mgr1:7700" "${WLOAD[@]}" -mode pcdl -gc=true -flushers 1 -clients "$CLIENTS_PER_PART" -warmupdur 5s -duration "$WARMUP_CLUSTER_DUR" -timeout 20s -poll 5s -audit=false -seed 999 >/dev/null 2>&1 || true
  stop_managers 8
}

if [ "$DISCARD_WARMUP" = "1" ]; then
  run_discard_warmup
fi

for seed in $SEEDS; do
  for P in $(rotate "$seed" "${PLEVELS[@]}"); do
    run_strong_cell "$P" "$seed"
  done
done

stop_managers 8
echo "done: $n E19 strong-scaling runs -> $OUT" >&2
touch "STRONG_DONE_${ENGINE}_${ENODES}"
