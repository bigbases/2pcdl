#!/usr/bin/env bash
# E14b (Section 6.5, Table S14): loss of Node 1 -- the endpoint to which the
# manager is actively connected -- during a 5-minute 2PCDL run at 32 clients
# with automatic endpoint failover (-esurls / -churls).
#
# Usage (from results/):
#   ROLE=es ./run-e14b.sh
#   ROLE=ch ./run-e14b.sh
set -uo pipefail
cd "$(dirname "$0")"
ROLE=${ROLE:?set ROLE=es or ROLE=ch}
SEEDS=${SEEDS:-"1 2 3"}
KILL_S=${KILL_S:-60}
BACK_S=${BACK_S:-180}
BIN=${BIN:-$([ -x ./agentbench ] && echo ./agentbench || echo ../bin/agentbench)}
mkdir -p raw

if [ "$ROLE" = es ]; then
  ESURLS=${ESURLS:-http://localhost:19401,http://localhost:19402,http://localhost:19403}
  ES1=${ESURLS%%,*}
  ES2=$(echo "$ESURLS" | cut -d, -f2)
  A=(-engine es -es "$ES1" -esurls "$ESURLS")
  N1=es1
  POWER_OFF_CMD=${POWER_OFF_CMD:-"docker kill pcdl-es1 >/dev/null"}
  POWER_ON_CMD=${POWER_ON_CMD:-"docker start pcdl-es1 >/dev/null"}
  healthy() { curl -sf "$ES2/_cluster/health?wait_for_status=green&wait_for_nodes=3&timeout=50s" | grep -q '"status":"green"'; }
  broken() { echo 0; }
else
  CHURLS=${CHURLS:-http://localhost:18123,http://localhost:18124,http://localhost:18125}
  CH1=${CHURLS%%,*}
  CH2=$(echo "$CHURLS" | cut -d, -f2)
  A=(-engine ch -ch "$CH1" -churls "$CHURLS" -chcluster pcdl -chquorum 2)
  N1=ch1
  POWER_OFF_CMD=${POWER_OFF_CMD:-"docker kill pcdl-ch1 >/dev/null"}
  POWER_ON_CMD=${POWER_ON_CMD:-"docker start pcdl-ch1 >/dev/null"}
  healthy() {
    [ "$(curl -sf "$CH2/?query=SELECT+countIf(is_readonly+OR+NOT+is_session_expired=0)+%2B+sum(queue_size)+FROM+clusterAllReplicas(pcdl,system.replicas)")" = "0" ]
  }
  broken() {
    curl -sf "$CH1/?query=SELECT+count()+FROM+system.detached_parts+WHERE+reason=%27broken-on-start%27" 2>/dev/null || echo 0
  }
fi

M=(-workload memory -agents 100 -docs 50 -k 4 -text 512 -duration 5m -warmupdur 5s -timeout 20s -poll 5s -flushers 1 -clients 32 -samplems 5000)

for seed in $SEEDS; do
  out="/tmp/e14b-$ROLE-$seed.json"
  until healthy; do echo "waiting for a healthy 3-node $ROLE cluster..."; sleep 5; done
  probe=$(${WAITDISK:-./wait-disk.sh "${PROBE_DIR:-../deploy/data}"})
  "$BIN" "${A[@]}" "${M[@]}" -seed "$seed" -load >/dev/null 2>&1
  b0=$(broken)
  "$BIN" "${A[@]}" -mode pcdl -gc=true "${M[@]}" -seed "$seed" >"$out" 2>"/tmp/e14b-$ROLE-$seed.err" &
  AB_PID=$!
  ROLE=$ROLE SEED=$seed ESURL="${ES2:-}" CHURL="${CH2:-}" ./e14-trace.sh >"raw/e14b-trace-$ROLE-$seed.jsonl" 2>/dev/null &
  TR_PID=$!

  t0=$(date +%s)
  sleep $((5 + KILL_S))
  off_ns=$(python3 -c 'import time; print(time.time_ns())')
  eval "$POWER_OFF_CMD"
  echo "[$ROLE seed $seed] $N1 (connected endpoint) powered off at +$(( $(date +%s) - t0 ))s"

  now=$(( $(date +%s) - t0 ))
  [ "$now" -lt $((5 + BACK_S)) ] && sleep $((5 + BACK_S - now))
  on_ns=$(python3 -c 'import time; print(time.time_ns())')
  eval "$POWER_ON_CMD"
  up_ns=$(python3 -c 'import time; print(time.time_ns())')
  echo "[$ROLE seed $seed] $N1 powered back on at +$(( $(date +%s) - t0 ))s"

  wait "$AB_PID"
  wait "$TR_PID" 2>/dev/null || true
  until healthy; do sleep 5; done
  b1=$(broken)

  python3 - "$out" "$probe" "$off_ns" "$on_ns" "$up_ns" "$N1" "$seed" "$ROLE" "$((b1 - b0))" <<'PY' >> "raw/$ROLE-failover.jsonl"
import json, sys
out, probe, off_ns, on_ns, up_ns, n1, seed, role, broken = sys.argv[1:10]
r = json.loads(open(out, encoding="utf-8").read().strip().splitlines()[-1])
r.update(
    exp="E14b",
    system="pcdl",
    fsync_probe_ms=float(probe),
    node_off_ns=int(off_ns),
    node_on_ns=int(on_ns),
    node_up_ns=int(up_ns),
    failed_node=n1,
    cell=f"E14b|pcdl|seed={seed}",
    trace=f"raw/e14b-trace-{role}-{seed}.jsonl",
    broken_parts=int(broken),
)
print(json.dumps(r))
PY
done
