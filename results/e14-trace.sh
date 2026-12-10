#!/usr/bin/env bash
# Records the engine's own recovery state every 5 s during an E14 or E14b run
# until the run's agentbench process exits.
#   ROLE=es|ch SEED=n ESURL=... CHURL=... ./e14-trace.sh > raw/e14-trace-<role>-<n>.jsonl
set -u
ROLE=${ROLE:?}
SEED=${SEED:?}
ESURL=${ESURL:-http://${ESHOST:-localhost}:19401}
CHURL=${CHURL:-http://${CHHOST:-localhost}:18123}
sleep 2
while pgrep -f "[a]gentbench.*-mode pcdl.*-seed $SEED" >/dev/null; do
  t=$(python3 -c 'import time; print(time.time_ns())')
  if [ "$ROLE" = es ]; then
    h=$(curl -s -m 3 "$ESURL/_cluster/health?filter_path=number_of_nodes,status,initializing_shards,relocating_shards,unassigned_shards,active_shards_percent_as_number")
    r=$(curl -s -m 3 "$ESURL/_cat/recovery?active_only=true&format=json&bytes=b&h=index,shard,stage,source_node,target_node,bytes_total,bytes_recovered" \
        | python3 -c 'import json,sys
try: a=json.load(sys.stdin)
except Exception: a=None
print(json.dumps(None if a is None else {"active": len(a), "bytes_left": sum(int(x["bytes_total"])-int(x["bytes_recovered"]) for x in a)}))')
    echo "{\"t_ns\":$t,\"health\":${h:-null},\"recovery\":$r}"
  else
    q=$(curl -s -m 3 "$CHURL/?query=SELECT+countIf(is_readonly),countIf(is_session_expired),sum(queue_size),sum(inserts_in_queue),sum(merges_in_queue),countIf(absolute_delay>0)+FROM+clusterAllReplicas(pcdl,system.replicas)+FORMAT+JSONCompactEachRow&skip_unavailable_shards=1" 2>/dev/null)
    echo "{\"t_ns\":$t,\"replicas\":${q:-null}}"
  fi
  sleep 5
done
