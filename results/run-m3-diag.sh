#!/usr/bin/env bash
# M3 + M2 diagnostic runner on 6-node shared engine clusters (P=1 and P=8, 1 run each):
#   - Elasticsearch (ENODES=6):
#       * _nodes/stats/thread_pool (write, get, search active/queue/completed/rejected)
#         sampled every 2 s across the 30 s window + cumulative delta
#       * _cat/shards + _stats/indexing,get,translog,merges?level=shards (per-shard
#         document counts and indexing request deltas across agent-mem and 2pcdl-meta-p*)
#   - ClickHouse (ENODES=6, 2 shards x 3 replicas):
#       * system.events deltas across all 6 replicas (InsertQuorum*, ZooKeeperTransactions,
#         ZooKeeperWaitMicroseconds, Merge, MergedRows, OSIOWaitMicroseconds, OSCPUWaitMicroseconds)
#       * system.parts active part counts + system.merges active merge counts sampled every 2 s
#       * system.query_log per-replica INSERT and SELECT FINAL query durations (mean, p50, p95 ms)
#   - Plus per-phase latency breakdown (PhaseMs: lock_acquire, before_image, record_create,
#     doc_write, record_delete, release) and Client VM CPU (mean/max core %) + network Mbps.
set -uo pipefail
cd "$(dirname "$0")"
ENGINE=${ENGINE:?set ENGINE=es or ENGINE=ch}
ENODES=${ENODES:-6}
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
REMOTE_BIN=${REMOTE_BIN:-~/2pcdl/bin/agentbench}
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR)
mkdir -p raw
OUT=${OUT:-raw/${ENGINE}-m3-diag${ENODES}.jsonl}
rm -f "$OUT"

CLIENTS_PER_PART=${CLIENTS_PER_PART:-32}
AGENTS=${AGENTS:-800}
DOCS_PER_AGENT=${DOCS_PER_AGENT:-50}
DUR=${DUR:-30s}
WDUR=${WDUR:-5s}

stop_managers() {
  for ((p = 0; p < 8; p++)); do
    ssh -n "${SSH_OPTS[@]}" "mgr$((p + 1))" "killall -q agentbench || true" >/dev/null 2>&1 &
  done
  wait
}

wait_engine_disks() {
  local nodes=""
  for ((idx = 1; idx <= ENODES; idx++)); do nodes="$nodes eng${idx}"; done
  NODES="$nodes" ./wait-disk-nodes.sh
}

sample_m3() {
  local P=$1 out_json=$2
  local tdir
  tdir=$(mktemp -d)
  sleep 6

  # Snapshot 0 (start of measured window): engine CPU, manager CPU, client CPU/net, engine internals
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
    except Exception: pass
hz = os.sysconf(\"SC_CLK_TCK\")
print(f\"{time.time():.6f} {ticks} {hz} {os.cpu_count()}\")
"' > "$tdir/mcpu0_${p}" 2>/dev/null &
  done
  python3 -c '
import time
lines = [l.strip() for l in open("/proc/stat") if l.startswith("cpu")]
rx = tx = 0
for l in open("/proc/net/dev"):
    if ":" not in l: continue
    iface, rest = l.split(":", 1)
    if iface.strip() == "lo": continue
    c = rest.split(); rx += int(c[0]); tx += int(c[8])
print(f"{time.time():.6f} {rx} {tx}")
for l in lines: print(l)
' > "$tdir/cl0" 2>/dev/null &

  if [ "$ENGINE" = es ]; then
    curl -sf "http://eng1:9200/_nodes/stats/thread_pool,fs" > "$tdir/es_tp0.json" 2>/dev/null || true
    curl -sf "http://eng1:9200/_stats/indexing,get,translog,merge?level=shards" > "$tdir/es_sh0.json" 2>/dev/null || true
  else
    for ((idx = 1; idx <= ENODES; idx++)); do
      curl -sf "http://eng${idx}:8123/?query=SELECT+event,value+FROM+system.events+FORMAT+JSONEachRow" > "$tdir/ch_ev0_${idx}.jsonl" 2>/dev/null &
    done
  fi
  wait

  # Poll 12 times every 2 s across the 30 s measurement window
  for ((s = 0; s < 12; s++)); do
    if [ "$ENGINE" = es ]; then
      curl -sf "http://eng1:9200/_nodes/stats/thread_pool" > "$tdir/es_poll_${s}.json" 2>/dev/null || true
    else
      for ((idx = 1; idx <= ENODES; idx++)); do
        curl -sf "http://eng${idx}:8123/?query=SELECT+table,count()+AS+parts,sum(rows)+AS+rows+FROM+system.parts+WHERE+database='default'+AND+active=1+GROUP+BY+table+FORMAT+JSONEachRow" > "$tdir/ch_parts_${s}_${idx}.jsonl" 2>/dev/null &
        curl -sf "http://eng${idx}:8123/?query=SELECT+count()+AS+merges+FROM+system.merges+WHERE+database='default'+FORMAT+JSONEachRow" > "$tdir/ch_merges_${s}_${idx}.jsonl" 2>/dev/null &
      done
      wait
    fi
    if [ "$s" -eq 5 ]; then
      for ((idx = 1; idx <= ENODES; idx++)); do
        ssh -n "${SSH_OPTS[@]}" "eng${idx}" "python3 ${REMOTE_PROBE_BIN:-~/2pcdl/results/disk-probe.py} ${REMOTE_PROBE_DIR:-~/2pcdl/deploy/data}" > "$tdir/fsync_${idx}" 2>/dev/null &
      done
      wait
    fi
    sleep 2
  done

  # Snapshot 1 (near end of 30 s window)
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
    except Exception: pass
hz = os.sysconf(\"SC_CLK_TCK\")
print(f\"{time.time():.6f} {ticks} {hz} {os.cpu_count()}\")
"' > "$tdir/mcpu1_${p}" 2>/dev/null &
  done
  python3 -c '
import time
lines = [l.strip() for l in open("/proc/stat") if l.startswith("cpu")]
rx = tx = 0
for l in open("/proc/net/dev"):
    if ":" not in l: continue
    iface, rest = l.split(":", 1)
    if iface.strip() == "lo": continue
    c = rest.split(); rx += int(c[0]); tx += int(c[8])
print(f"{time.time():.6f} {rx} {tx}")
for l in lines: print(l)
' > "$tdir/cl1" 2>/dev/null &

  if [ "$ENGINE" = es ]; then
    curl -sf "http://eng1:9200/_nodes/stats/thread_pool,fs" > "$tdir/es_tp1.json" 2>/dev/null || true
    curl -sf "http://eng1:9200/_stats/indexing,get,translog,merge?level=shards" > "$tdir/es_sh1.json" 2>/dev/null || true
    curl -sf "http://eng1:9200/_cat/shards?format=json&h=index,shard,prirep,state,docs,store,node" > "$tdir/es_cat_shards.json" 2>/dev/null || true
  else
    for ((idx = 1; idx <= ENODES; idx++)); do
      curl -sf "http://eng${idx}:8123/?query=SELECT+event,value+FROM+system.events+FORMAT+JSONEachRow" > "$tdir/ch_ev1_${idx}.jsonl" 2>/dev/null &
    done
  fi
  wait

  echo "$tdir" > "$out_json.tdir"
}

summarize_m3() {
  local P=$1 line_json=$2 tdir=$3
  if [ "$ENGINE" = ch ]; then
    for ((idx = 1; idx <= ENODES; idx++)); do
      curl -sf -X POST "http://eng${idx}:8123/" --data-binary "SYSTEM FLUSH LOGS" >/dev/null 2>&1 || true
      curl -sf "http://eng${idx}:8123/?query=SELECT+query_kind,query_duration_ms,query+FROM+system.query_log+WHERE+type='QueryFinish'+AND+event_time>=now()-40+AND+current_database='default'+FORMAT+JSONEachRow" > "$tdir/ch_qlog_${idx}.jsonl" 2>/dev/null || true
    done
  fi

  python3 - "$ENGINE" "$ENODES" "$P" "$tdir" "$line_json" <<'PY'
import glob, json, os, statistics, sys
engine, enodes, P, tdir, line_s = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], sys.argv[5]
r = json.loads(line_s)

ecpus, fsyncs, mcore, mhost = [], [], [], []
for idx in range(1, enodes + 1):
    try:
        t0, u0 = open(f"{tdir}/ecpu0_{idx}").read().split()
        t1, u1 = open(f"{tdir}/ecpu1_{idx}").read().split()
        dt = max(0.001, float(t1) - float(t0))
        ecpus.append(round(min(100.0, max(0.0, 100.0 * (int(u1) - int(u0)) / (dt * 1e6 * 2.0))), 2))
    except Exception: pass
    try:
        fsyncs.append(round(float(open(f"{tdir}/fsync_{idx}").read().strip()), 3))
    except Exception: pass
for p in range(P):
    try:
        t0, k0, hz, nc = open(f"{tdir}/mcpu0_{p}").read().split()
        t1, k1, _, _ = open(f"{tdir}/mcpu1_{p}").read().split()
        dt = max(0.001, float(t1) - float(t0))
        cu = (int(k1) - int(k0)) / float(hz) / dt
        mcore.append(round(100.0 * cu, 2))
        mhost.append(round(100.0 * cu / float(nc), 2))
    except Exception: pass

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

cl_mean = cl_max = cl_rx = cl_tx = 0.0
try:
    ct0, rx0, tx0, cp0 = parse_cl(f"{tdir}/cl0")
    ct1, rx1, tx1, cp1 = parse_cl(f"{tdir}/cl1")
    cdt = max(0.001, ct1 - ct0)
    cl_rx = round((rx1 - rx0) * 8.0 / cdt / 1e6, 2)
    cl_tx = round((tx1 - tx0) * 8.0 / cdt / 1e6, 2)
    core_pcts = []
    for k in sorted(cp0):
        tot_d = cp1[k][0] - cp0[k][0]
        idl_d = cp1[k][1] - cp0[k][1]
        pct = round(100.0 * (1.0 - idl_d / max(1, tot_d)), 2)
        if k == "cpu": cl_mean = pct
        elif k.startswith("cpu"): core_pcts.append(pct)
    cl_max = max(core_pcts) if core_pcts else cl_mean
except Exception: pass

r.update({
    "exp": "M3_diag",
    "engine_nodes": enodes,
    "manager_hosts": P,
    "engine_node_cpu_pct": ecpus,
    "engine_cpu_mean_pct": round(sum(ecpus)/len(ecpus), 2) if ecpus else 0.0,
    "engine_cpu_max_pct": round(max(ecpus), 2) if ecpus else 0.0,
    "manager_core_mean_pct": round(sum(mcore)/len(mcore), 2) if mcore else 0.0,
    "manager_host_mean_pct": round(sum(mhost)/len(mhost), 2) if mhost else 0.0,
    "fsync_load_mean_ms": round(sum(fsyncs)/len(fsyncs), 3) if fsyncs else 0.0,
    "client_cpu_mean_pct": cl_mean,
    "client_cpu_max_core_pct": cl_max,
    "client_rx_mbps": cl_rx,
    "client_tx_mbps": cl_tx,
    "client_net_mbps": round(cl_rx + cl_tx, 2),
})

if engine == "es":
    tp0 = json.load(open(f"{tdir}/es_tp0.json"))["nodes"]
    tp1 = json.load(open(f"{tdir}/es_tp1.json"))["nodes"]
    tp_delta = {}
    for pool in ["write", "get", "search"]:
        comp = rej = 0
        for nid, nd1 in tp1.items():
            nd0 = tp0.get(nid, {})
            p1 = nd1.get("thread_pool", {}).get(pool, {})
            p0 = nd0.get("thread_pool", {}).get(pool, {})
            comp += p1.get("completed", 0) - p0.get("completed", 0)
            rej += p1.get("rejected", 0) - p0.get("rejected", 0)
        act_samples, q_samples = [], []
        for pf in sorted(glob.glob(f"{tdir}/es_poll_*.json")):
            pnodes = json.load(open(pf))["nodes"]
            for nid, pnd in pnodes.items():
                pp = pnd.get("thread_pool", {}).get(pool, {})
                act_samples.append(pp.get("active", 0))
                q_samples.append(pp.get("queue", 0))
        tp_delta[pool] = {
            "completed": comp,
            "rejected": rej,
            "active_mean_per_node": round(sum(act_samples)/max(1, len(act_samples)), 2),
            "active_max_per_node": max(act_samples) if act_samples else 0,
            "queue_mean_per_node": round(sum(q_samples)/max(1, len(q_samples)), 2),
            "queue_max_per_node": max(q_samples) if q_samples else 0,
        }
    sh0 = json.load(open(f"{tdir}/es_sh0.json")).get("indices", {})
    sh1 = json.load(open(f"{tdir}/es_sh1.json")).get("indices", {})
    cat_sh = json.load(open(f"{tdir}/es_cat_shards.json"))
    shard_summary = []
    data_idx_ops = meta_idx_ops = data_idx_ms = meta_idx_ms = 0
    for ix, iv1 in sorted(sh1.items()):
        if ix.startswith("."): continue
        iv0 = sh0.get(ix, {})
        for sh_id, copies1 in sorted(iv1.get("shards", {}).items(), key=lambda x: int(x[0])):
            copies0 = iv0.get("shards", {}).get(sh_id, [])
            c0_by_p = {c.get("routing", {}).get("primary", False): c for c in copies0}
            for c1 in copies1:
                is_pri = c1.get("routing", {}).get("primary", False)
                c0 = c0_by_p.get(is_pri, {})
                it1 = c1.get("indexing", {}).get("index_total", 0)
                it0 = c0.get("indexing", {}).get("index_total", 0)
                im1 = c1.get("indexing", {}).get("index_time_in_millis", 0)
                im0 = c0.get("indexing", {}).get("index_time_in_millis", 0)
                ops = it1 - it0
                ims = im1 - im0
                if ix.startswith("2pcdl-meta"):
                    meta_idx_ops += ops; meta_idx_ms += ims
                else:
                    data_idx_ops += ops; data_idx_ms += ims
                shard_summary.append({
                    "index": ix, "shard": int(sh_id), "primary": is_pri,
                    "index_ops": ops, "index_ms": ims,
                })
    data_docs = [int(c["docs"] or 0) for c in cat_sh if c["index"] == "agent-mem" and c["prirep"] == "p"]
    meta_shards = len([c for c in cat_sh if c["index"].startswith("2pcdl-meta")])
    data_shards = len([c for c in cat_sh if c["index"] == "agent-mem"])
    r["es_m3"] = {
        "thread_pool": tp_delta,
        "data_primary_shard_docs": data_docs,
        "data_shard_copies": data_shards,
        "meta_shard_copies": meta_shards,
        "data_index_ops_total": data_idx_ops,
        "data_index_time_ms_total": data_idx_ms,
        "meta_index_ops_total": meta_idx_ops,
        "meta_index_time_ms_total": meta_idx_ms,
        "per_shard_ops": shard_summary,
    }
else:
    ev_totals = {}
    per_node_ev = {}
    for idx in range(1, enodes + 1):
        e0 = {json.loads(l)["event"]: int(json.loads(l)["value"]) for l in open(f"{tdir}/ch_ev0_{idx}.jsonl") if l.strip()}
        e1 = {json.loads(l)["event"]: int(json.loads(l)["value"]) for l in open(f"{tdir}/ch_ev1_{idx}.jsonl") if l.strip()}
        nd = {}
        for k, v1 in e1.items():
            dv = v1 - e0.get(k, 0)
            if dv > 0 and any(w in k for w in ["Quorum", "ZooKeeper", "Insert", "Select", "Merge", "Wait", "OS", "Replicated"]):
                nd[k] = dv
                ev_totals[k] = ev_totals.get(k, 0) + dv
        per_node_ev[f"eng{idx}"] = nd

    data_parts_samples, meta_parts_samples, merges_samples = [], [], []
    for s in range(12):
        for idx in range(1, enodes + 1):
            dp = mp = 0
            pf = f"{tdir}/ch_parts_{s}_{idx}.jsonl"
            if os.path.exists(pf):
                for l in open(pf):
                    if not l.strip(): continue
                    row = json.loads(l)
                    if row["table"] == "agent-mem": dp += int(row["parts"])
                    elif row["table"].startswith("2pcdl_meta"): mp += int(row["parts"])
            data_parts_samples.append(dp)
            meta_parts_samples.append(mp)
            mf = f"{tdir}/ch_merges_{s}_{idx}.jsonl"
            if os.path.exists(mf):
                for l in open(mf):
                    if l.strip(): merges_samples.append(int(json.loads(l)["merges"]))

    replica_qlog = {}
    all_ins_ms, all_sel_ms = [], []
    for idx in range(1, enodes + 1):
        ins_ms, sel_ms = [], []
        qf = f"{tdir}/ch_qlog_{idx}.jsonl"
        if os.path.exists(qf):
            for l in open(qf):
                if not l.strip(): continue
                row = json.loads(l)
                q = row.get("query", "")
                dms = float(row.get("query_duration_ms", 0))
                if q.startswith("INSERT INTO"):
                    ins_ms.append(dms); all_ins_ms.append(dms)
                elif q.startswith("SELECT") and "FINAL" in q:
                    sel_ms.append(dms); all_sel_ms.append(dms)
        ins_ms.sort(); sel_ms.sort()
        pct = lambda xs, q_: round(xs[int(q_ * (len(xs)-1))], 2) if xs else 0.0
        replica_qlog[f"eng{idx}"] = {
            "insert_count": len(ins_ms),
            "insert_mean_ms": round(sum(ins_ms)/len(ins_ms), 2) if ins_ms else 0.0,
            "insert_p50_ms": pct(ins_ms, 0.5),
            "insert_p95_ms": pct(ins_ms, 0.95),
            "select_final_count": len(sel_ms),
            "select_final_mean_ms": round(sum(sel_ms)/len(sel_ms), 2) if sel_ms else 0.0,
            "select_final_p95_ms": pct(sel_ms, 0.95),
        }
    all_ins_ms.sort(); all_sel_ms.sort()
    pct = lambda xs, q_: round(xs[int(q_ * (len(xs)-1))], 2) if xs else 0.0
    r["ch_m3"] = {
        "events_cluster_sum": ev_totals,
        "events_per_replica": per_node_ev,
        "active_parts_data_mean_per_replica": round(sum(data_parts_samples)/max(1, len(data_parts_samples)), 2),
        "active_parts_data_max_per_replica": max(data_parts_samples) if data_parts_samples else 0,
        "active_parts_meta_mean_per_replica": round(sum(meta_parts_samples)/max(1, len(meta_parts_samples)), 2),
        "active_parts_meta_max_per_replica": max(meta_parts_samples) if meta_parts_samples else 0,
        "active_merges_mean_per_replica": round(sum(merges_samples)/max(1, len(merges_samples)), 2),
        "active_merges_max_per_replica": max(merges_samples) if merges_samples else 0,
        "insert_all_mean_ms": round(sum(all_ins_ms)/len(all_ins_ms), 2) if all_ins_ms else 0.0,
        "insert_all_p95_ms": pct(all_ins_ms, 0.95),
        "select_final_all_mean_ms": round(sum(all_sel_ms)/len(all_sel_ms), 2) if all_sel_ms else 0.0,
        "select_final_all_p95_ms": pct(all_sel_ms, 0.95),
        "per_replica_query_latency": replica_qlog,
    }

print(json.dumps(r))
PY
  rm -rf "$tdir"
}

run_diag_cell() {
  local P=$1 seed=1
  local clients=$((CLIENTS_PER_PART * P))
  stop_managers
  local probe
  probe=$(wait_engine_disks)
  echo "[M3] $(date +%T) engine=$ENGINE enodes=$ENODES P=$P clients=$clients idle_probe=${probe}ms" >&2

  local WLOAD=(-workload memory -agents "$AGENTS" -docs "$DOCS_PER_AGENT" -k 4 -text 512 -parts "$P")
  if [ "$ENGINE" = es ]; then
    "$BIN" -engine es -es http://eng1:9200 -esshards "$ENODES" -esmetashards 1 "${WLOAD[@]}" -seed "$seed" -load
  else
    "$BIN" -engine ch -ch http://eng1:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 \
      -ch2 http://eng4:8123 -churls2 http://eng4:8123,http://eng5:8123,http://eng6:8123 \
      -chcluster pcdl -chquorum 2 "${WLOAD[@]}" -seed "$seed" -load
    for r in 1 2 3 4 5 6; do
      curl -sf -X POST "http://eng${r}:8123/" --data-binary "SYSTEM SYNC REPLICA \`agent-mem\`" >/dev/null || true
    done
  fi

  local mgr_urls="" all_es_urls=""
  for ((idx = 1; idx <= ENODES; idx++)); do
    [ -n "$all_es_urls" ] && all_es_urls+=","
    all_es_urls+="http://eng${idx}:9200"
  done

  for ((p = 0; p < P; p++)); do
    local mhost="mgr$((p + 1))" eargs
    if [ "$ENGINE" = es ]; then
      local primary="eng$(( (p % ENODES) + 1 ))"
      eargs="-engine es -es http://${primary}:9200 -esurls ${all_es_urls} -esrr -esshards $ENODES -esmetashards 1"
    else
      local r0=$(( (p % 3) + 1 )) r1=$(( 3 + (p % 3) + 1 ))
      eargs="-engine ch -ch http://eng${r0}:8123 -churls http://eng1:8123,http://eng2:8123,http://eng3:8123 -ch2 http://eng${r1}:8123 -churls2 http://eng4:8123,http://eng5:8123,http://eng6:8123 -chcluster pcdl -chquorum 2"
    fi
    ssh -n "${SSH_OPTS[@]}" "$mhost" "nohup $REMOTE_BIN $eargs -workload memory -agents $AGENTS -docs $DOCS_PER_AGENT -k 4 -text 512 -parts $P -part $p -mode pcdl -gc=true -flushers 1 -timeout 20s -poll 5s -serve :7700 >/tmp/mgr-m3-p${p}.log 2>&1 &"
    [ -n "$mgr_urls" ] && mgr_urls+=","
    mgr_urls+="http://${mhost}:7700"
  done

  for ((p = 0; p < P; p++)); do
    for _ in $(seq 1 60); do curl -sf "http://mgr$((p + 1)):7700/health" >/dev/null 2>&1 && break; sleep 0.25; done
  done

  local marker="/tmp/m3-${ENGINE}-p${P}"
  rm -f "$marker.tdir"
  sample_m3 "$P" "$marker" &
  local spid=$!

  local line
  line=$("$BIN" -engine "$ENGINE" -mgrs "$mgr_urls" "${WLOAD[@]}" -mode pcdl -gc=true \
    -flushers 1 -clients "$clients" -warmupdur "$WDUR" -duration "$DUR" \
    -timeout 20s -poll 5s -audit=true -seed "$seed" | tail -1)

  wait "$spid" 2>/dev/null || true
  stop_managers

  local tdir
  tdir=$(cat "$marker.tdir")
  rm -f "$marker.tdir"
  summarize_m3 "$P" "$line" "$tdir" >> "$OUT"
}

for P in 1 8; do
  run_diag_cell "$P"
done
stop_managers
echo "done: M3 diagnostics -> $OUT" >&2
touch "M3_DONE_${ENGINE}_${ENODES}"
