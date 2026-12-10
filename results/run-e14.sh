#!/usr/bin/env bash
# E14 (Section 6.5, Figure 10, Table S13): loss of an engine node that the
# manager is NOT connected to (Node 3) during a 5-minute 2PCDL run at 32 clients.
#
# Node 3 is powered off 60 s into the measurement window and powered back on
# at 180 s (2 minutes later). By default, POWER_OFF_CMD / POWER_ON_CMD stop and
# start the local Docker container (pcdl-es3 or pcdl-ch3); on a separated-VM
# cluster, override POWER_OFF_CMD and POWER_ON_CMD with your cloud VM hard
# power-off / power-on commands.
#
# Usage (from results/):
#   ROLE=es ./run-e14.sh
#   ROLE=ch ./run-e14.sh
set -uo pipefail
cd "$(dirname "$0")"
ROLE=${ROLE:?set ROLE=es or ROLE=ch}
SEEDS=${SEEDS:-"1 2 3"}
KILL_S=${KILL_S:-60}
BACK_S=${BACK_S:-180}
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
mkdir -p raw

if [ "$ROLE" = es ]; then
  ESURL=${ESURL:-http://localhost:19401}
  A=(-engine es -es "$ESURL")
  N3=es3
  POWER_OFF_CMD=${POWER_OFF_CMD:-"docker kill pcdl-es3 >/dev/null"}
  POWER_ON_CMD=${POWER_ON_CMD:-"docker start pcdl-es3 >/dev/null"}
  healthy() { curl -sf "$ESURL/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=50s" | grep -q '"status":"green"'; }
  broken() { echo 0; }
else
  CHURL=${CHURL:-http://localhost:18123}
  CH3URL=${CH3URL:-http://localhost:18125}
  A=(-engine ch -ch "$CHURL" -chcluster pcdl -chquorum 2)
  N3=ch3
  POWER_OFF_CMD=${POWER_OFF_CMD:-"docker kill pcdl-ch3 >/dev/null"}
  POWER_ON_CMD=${POWER_ON_CMD:-"docker start pcdl-ch3 >/dev/null"}
  healthy() {
    [ "$(curl -sf "$CHURL/?query=SELECT+countIf(is_readonly+OR+NOT+is_session_expired=0)+%2B+sum(queue_size)+FROM+clusterAllReplicas(pcdl,system.replicas)")" = "0" ]
  }
  broken() {
    curl -sf "$CH3URL/?query=SELECT+count()+FROM+system.detached_parts+WHERE+reason=%27broken-on-start%27" 2>/dev/null || echo 0
  }
fi

M=(-workload memory -agents 100 -docs 50 -k 4 -text 512 -duration 5m -warmupdur 5s -timeout 20s -poll 5s -flushers 1 -clients 32 -samplems 5000)

for seed in $SEEDS; do
  out="/tmp/e14-$ROLE-$seed.json"
  until healthy; do echo "waiting for a healthy 3-node $ROLE cluster..."; sleep 5; done
  probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
  "$BIN" "${A[@]}" "${M[@]}" -seed "$seed" -load >/dev/null 2>&1
  b0=$(broken)
  "$BIN" "${A[@]}" -mode pcdl -gc=true "${M[@]}" -seed "$seed" >"$out" 2>"/tmp/e14-$ROLE-$seed.err" &
  AB_PID=$!
  ROLE=$ROLE SEED=$seed ESURL="${ESURL:-}" CHURL="${CHURL:-}" ./e14-trace.sh >"raw/e14-trace-$ROLE-$seed.jsonl" 2>/dev/null &
  TR_PID=$!

  t0=$(date +%s)
  sleep $((5 + KILL_S))
  off_ns=$(python3 -c 'import time; print(time.time_ns())')
  eval "$POWER_OFF_CMD"
  echo "[$ROLE seed $seed] $N3 powered off at +$(( $(date +%s) - t0 ))s"

  now=$(( $(date +%s) - t0 ))
  [ "$now" -lt $((5 + BACK_S)) ] && sleep $((5 + BACK_S - now))
  on_ns=$(python3 -c 'import time; print(time.time_ns())')
  eval "$POWER_ON_CMD"
  up_ns=$(python3 -c 'import time; print(time.time_ns())')
  echo "[$ROLE seed $seed] $N3 powered back on at +$(( $(date +%s) - t0 ))s"

  wait "$AB_PID"
  wait "$TR_PID" 2>/dev/null || true
  until healthy; do sleep 5; done
  b1=$(broken)

  python3 - "$out" "$probe" "$off_ns" "$on_ns" "$up_ns" "$N3" "$seed" "$ROLE" "$((b1 - b0))" <<'PY' >> "raw/$ROLE.jsonl"
import json, sys
out, probe, off_ns, on_ns, up_ns, n3, seed, role, broken = sys.argv[1:10]
r = json.loads(open(out, encoding="utf-8").read().strip().splitlines()[-1])
r.update(
    exp="E14",
    system="pcdl",
    fsync_probe_ms=float(probe),
    node_off_ns=int(off_ns),
    node_on_ns=int(on_ns),
    node_up_ns=int(up_ns),
    failed_node=n3,
    cell=f"E14|pcdl|seed={seed}",
    trace=f"raw/e14-trace-{role}-{seed}.jsonl",
    broken_parts=int(broken),
)
print(json.dumps(r))
PY
done
