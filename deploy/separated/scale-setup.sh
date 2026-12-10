#!/usr/bin/env bash
# Multi-host engine cluster helper for Section 6.3 (Figure 8, Table S7):
#   - MODE=strong (default): deploys the shared 3-node or 6-node engine cluster
#     (pcdl-eng containers on eng1..eng{ENODES}, used by results/run-strong.sh
#     and results/run-m3-diag.sh).
#   - MODE=weak: deploys the 24 proportional weak-scaling engine containers
#     across 12 engine VMs (eng1..eng12, two isolated containers and two block
#     volumes per VM: ~/2pcdl/deploy/data on ports 9200/8123 for nodes 1..12,
#     and /mnt/volb/data on ports 9210/8133 for nodes 13..24, used by
#     results/run-scale.sh).
#
# Prerequisites:
#   - Passwordless SSH (and passwordless sudo for Docker) from the client VM to
#     eng1..eng12 and mgr1..mgr8, with hostnames mapped in /etc/hosts on all VMs.
#   - This repository cloned at ~/2pcdl and built (`go build -o bin/ ./cmd/...`)
#     on the client VM and on mgr1..mgr8 (plus `results/disk-probe.py` present on
#     eng1..eng12).
#
# Usage (from the client VM):
#   MODE=strong ENGINE=es ENODES=3 ./scale-setup.sh
#   MODE=strong ENGINE=es ENODES=6 ./scale-setup.sh
#   MODE=strong ENGINE=ch ENODES=3 ./scale-setup.sh
#   MODE=strong ENGINE=ch ENODES=6 ./scale-setup.sh
#   MODE=weak   ENGINE=es          ./scale-setup.sh
#   MODE=weak   ENGINE=ch          ./scale-setup.sh
set -euo pipefail
MODE=${MODE:-strong}
ENGINE=${ENGINE:?set ENGINE=es or ENGINE=ch}
ENODES=${ENODES:-3}
ES_IMAGE="docker.elastic.co/elasticsearch/elasticsearch:7.10.1@sha256:5d8f1962907ef60746a8cf61c8a7f2b8755510ee36bdee0f65417f90a38a0139"
CH_IMAGE="clickhouse/clickhouse-server:24.8@sha256:1ffa82edee000a42c09313bd9f1293d94c570aee74babc1b3ca9983a35fa597b"
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15)

if [ "$MODE" = strong ]; then
  if [ "$ENGINE" = es ]; then
    SEEDS=$(seq -f "eng%.0f:9300" -s "," 1 "$ENODES")
    MASTERS=$(seq -f "es%.0f" -s "," 1 "$ENODES")
    for i in $(seq 1 "$ENODES"); do
      ssh -n "${SSH_OPTS[@]}" "eng${i}" "set -euo pipefail
        sudo docker rm -f pcdl-eng pcdl-eng-a pcdl-eng-b >/dev/null 2>&1 || true
        sudo rm -rf ~/2pcdl/deploy/data/* && sudo mkdir -p ~/2pcdl/deploy/data/es
        sudo chown -R 1000:0 ~/2pcdl/deploy/data && sudo chmod -R 777 ~/2pcdl/deploy/data
        sudo sysctl -w vm.max_map_count=262144 >/dev/null
        sudo docker run -d --name pcdl-eng --network host --cpus=2.0 --memory=3g --memory-swap=3g \
          --ulimit memlock=-1:-1 --ulimit nofile=65536:65536 \
          -v \$HOME/2pcdl/deploy/data/es:/usr/share/elasticsearch/data \
          -e cluster.name=pcdl-strong \
          -e node.name=es${i} \
          -e network.host=eng${i} \
          -e discovery.seed_hosts=${SEEDS} \
          -e cluster.initial_master_nodes=${MASTERS} \
          -e bootstrap.memory_lock=true \
          -e 'ES_JAVA_OPTS=-Xms1536m -Xmx1536m' \
          -e xpack.security.enabled=false \
          -e xpack.ml.enabled=false \
          ${ES_IMAGE} >/dev/null" &
    done
    wait
    until curl -sf "http://eng1:9200/_cluster/health?wait_for_status=green&wait_for_nodes=${ENODES}&timeout=30s" | grep -q '"status":"green"'; do
      sleep 2
    done
    echo "ready: ${ENODES}-node shared Elasticsearch cluster"
  else
    SHARDS=$(( ENODES / 3 ))
    for ((s = 0; s < SHARDS; s++)); do
      base=$(( s * 3 ))
      h1="eng$((base + 1))"; h2="eng$((base + 2))"; h3="eng$((base + 3))"
      for r in 1 2 3; do
        idx=$((base + r))
        h="eng${idx}"
        cat <<XML | ssh "${SSH_OPTS[@]}" "$h" "cat > /tmp/ch-node.xml"
<clickhouse>
  <listen_host>0.0.0.0</listen_host>
  <interserver_http_host>${h}</interserver_http_host>
  <merge_tree><max_suspicious_broken_parts>1000000</max_suspicious_broken_parts></merge_tree>
  <macros>
    <shard>0$((s + 1))</shard>
    <replica>s${s}r${r}</replica>
  </macros>
  <remote_servers>
    <pcdl>
      <shard>
        <internal_replication>true</internal_replication>
        <replica><host>${h1}</host><port>9000</port></replica>
        <replica><host>${h2}</host><port>9000</port></replica>
        <replica><host>${h3}</host><port>9000</port></replica>
      </shard>
    </pcdl>
  </remote_servers>
  <keeper_server>
    <tcp_port>9181</tcp_port>
    <server_id>${r}</server_id>
    <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
    <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
    <raft_configuration>
      <server><id>1</id><hostname>${h1}</hostname><port>9234</port></server>
      <server><id>2</id><hostname>${h2}</hostname><port>9234</port></server>
      <server><id>3</id><hostname>${h3}</hostname><port>9234</port></server>
    </raft_configuration>
  </keeper_server>
  <zookeeper>
    <node><host>${h1}</host><port>9181</port></node>
    <node><host>${h2}</host><port>9181</port></node>
    <node><host>${h3}</host><port>9181</port></node>
  </zookeeper>
  <distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
</clickhouse>
XML
        ssh -n "${SSH_OPTS[@]}" "$h" "set -euo pipefail
          sudo docker rm -f pcdl-eng pcdl-eng-a pcdl-eng-b >/dev/null 2>&1 || true
          sudo rm -rf ~/2pcdl/deploy/data/* && sudo mkdir -p ~/2pcdl/deploy/data/ch
          sudo chmod -R 777 ~/2pcdl/deploy/data
          sudo docker run -d --name pcdl-eng --network host --cpus=2.0 --memory=3g --memory-swap=3g \
            --ulimit nofile=262144:262144 \
            -e CLICKHOUSE_SKIP_USER_SETUP=1 \
            -v \$HOME/2pcdl/deploy/data/ch:/var/lib/clickhouse \
            -v /tmp/ch-node.xml:/etc/clickhouse-server/config.d/cluster.xml:ro \
            ${CH_IMAGE} >/dev/null" &
      done
    done
    wait
    for i in $(seq 1 "$ENODES"); do
      until [ "$(curl -sf "http://eng${i}:8123/ping")" = "Ok." ]; do sleep 1; done
    done
    echo "ready: ${ENODES}-node (${SHARDS}x3-replica) shared ClickHouse cluster"
  fi
elif [ "$MODE" = weak ]; then
  if [ "$ENGINE" = es ]; then
    SEEDS_A=$(seq -f "eng%.0f:9300" -s "," 1 12)
    SEEDS_B=$(seq -f "eng%.0f:9310" -s "," 1 12)
    SEEDS="${SEEDS_A},${SEEDS_B}"
    MASTERS="es1,es2,es3"
    for h_idx in $(seq 1 12); do
      idx_b=$((h_idx + 12))
      ssh -n "${SSH_OPTS[@]}" "eng${h_idx}" "set -euo pipefail
        sudo docker rm -f pcdl-eng pcdl-eng-a pcdl-eng-b >/dev/null 2>&1 || true
        sudo rm -rf ~/2pcdl/deploy/data/* /mnt/volb/data/*
        sudo mkdir -p ~/2pcdl/deploy/data/es /mnt/volb/data/es
        sudo chown -R 1000:0 ~/2pcdl/deploy/data /mnt/volb/data
        sudo chmod -R 777 ~/2pcdl/deploy/data /mnt/volb/data
        sudo sysctl -w vm.max_map_count=262144 >/dev/null
        sudo docker run -d --name pcdl-eng-a --network host --cpus=2.0 --memory=3g --memory-swap=3g \
          --ulimit memlock=-1:-1 --ulimit nofile=65536:65536 \
          -v \$HOME/2pcdl/deploy/data/es:/usr/share/elasticsearch/data \
          -e cluster.name=pcdl-weak -e node.name=es${h_idx} -e network.host=eng${h_idx} \
          -e http.port=9200 -e transport.port=9300 \
          -e discovery.seed_hosts=${SEEDS} -e cluster.initial_master_nodes=${MASTERS} \
          -e bootstrap.memory_lock=true -e 'ES_JAVA_OPTS=-Xms1536m -Xmx1536m' \
          -e xpack.security.enabled=false -e xpack.ml.enabled=false \
          ${ES_IMAGE} >/dev/null
        sudo docker run -d --name pcdl-eng-b --network host --cpus=2.0 --memory=3g --memory-swap=3g \
          --ulimit memlock=-1:-1 --ulimit nofile=65536:65536 \
          -v /mnt/volb/data/es:/usr/share/elasticsearch/data \
          -e cluster.name=pcdl-weak -e node.name=es${idx_b} -e network.host=eng${h_idx} \
          -e http.port=9210 -e transport.port=9310 \
          -e discovery.seed_hosts=${SEEDS} -e cluster.initial_master_nodes=${MASTERS} \
          -e bootstrap.memory_lock=true -e 'ES_JAVA_OPTS=-Xms1536m -Xmx1536m' \
          -e xpack.security.enabled=false -e xpack.ml.enabled=false \
          ${ES_IMAGE} >/dev/null" &
    done
    wait
    until curl -sf "http://eng1:9200/_cluster/health?wait_for_status=green&wait_for_nodes=24&timeout=60s" | grep -q '"status":"green"'; do
      sleep 2
    done
    echo "ready: 24-container weak-scaling Elasticsearch cluster across eng1..eng12"
  else
    for h_idx in $(seq 1 12); do
      ssh -n "${SSH_OPTS[@]}" "eng${h_idx}" "sudo docker rm -f pcdl-eng pcdl-eng-a pcdl-eng-b >/dev/null 2>&1 || true" &
    done
    wait
    for ((p = 0; p < 8; p++)); do
      if [ "$p" -lt 4 ]; then
        slot="a"; http_p=8123; tcp_p=9000; isrv_p=9009; kpr_p=9181; raft_p=9234
        pdir="\$HOME/2pcdl/deploy/data"; ddir="\$HOME/2pcdl/deploy/data/ch"
      else
        slot="b"; http_p=8133; tcp_p=9010; isrv_p=9019; kpr_p=9191; raft_p=9244
        pdir="/mnt/volb/data"; ddir="/mnt/volb/data/ch"
      fi
      base=$(( (p % 4) * 3 ))
      h1="eng$((base + 1))"; h2="eng$((base + 2))"; h3="eng$((base + 3))"
      for r in 1 2 3; do
        h="eng$((base + r))"
        cat <<XML | ssh "${SSH_OPTS[@]}" "$h" "cat > /tmp/ch-weak-${slot}.xml"
<clickhouse>
  <listen_host>0.0.0.0</listen_host>
  <http_port>${http_p}</http_port>
  <tcp_port>${tcp_p}</tcp_port>
  <interserver_http_port>${isrv_p}</interserver_http_port>
  <interserver_http_host>${h}</interserver_http_host>
  <merge_tree><max_suspicious_broken_parts>1000000</max_suspicious_broken_parts></merge_tree>
  <macros>
    <shard>0$((p + 1))</shard>
    <replica>p${p}r${r}</replica>
  </macros>
  <remote_servers>
    <pcdl>
      <shard>
        <internal_replication>true</internal_replication>
        <replica><host>${h1}</host><port>${tcp_p}</port></replica>
        <replica><host>${h2}</host><port>${tcp_p}</port></replica>
        <replica><host>${h3}</host><port>${tcp_p}</port></replica>
      </shard>
    </pcdl>
  </remote_servers>
  <keeper_server>
    <tcp_port>${kpr_p}</tcp_port>
    <server_id>${r}</server_id>
    <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
    <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
    <raft_configuration>
      <server><id>1</id><hostname>${h1}</hostname><port>${raft_p}</port></server>
      <server><id>2</id><hostname>${h2}</hostname><port>${raft_p}</port></server>
      <server><id>3</id><hostname>${h3}</hostname><port>${raft_p}</port></server>
    </raft_configuration>
  </keeper_server>
  <zookeeper>
    <node><host>${h1}</host><port>${kpr_p}</port></node>
    <node><host>${h2}</host><port>${kpr_p}</port></node>
    <node><host>${h3}</host><port>${kpr_p}</port></node>
  </zookeeper>
  <distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
</clickhouse>
XML
        ssh -n "${SSH_OPTS[@]}" "$h" "set -euo pipefail
          sudo rm -rf ${ddir} && sudo mkdir -p ${ddir} && sudo chmod -R 777 ${pdir}
          sudo docker run -d --name pcdl-eng-${slot} --network host --cpus=2.0 --memory=3g --memory-swap=3g \
            --ulimit nofile=262144:262144 \
            -e CLICKHOUSE_SKIP_USER_SETUP=1 \
            -v ${ddir}:/var/lib/clickhouse \
            -v /tmp/ch-weak-${slot}.xml:/etc/clickhouse-server/config.d/cluster.xml:ro \
            ${CH_IMAGE} >/dev/null" &
      done
    done
    wait
    for h_idx in $(seq 1 12); do
      until [ "$(curl -sf "http://eng${h_idx}:8123/ping")" = "Ok." ]; do sleep 1; done
      until [ "$(curl -sf "http://eng${h_idx}:8133/ping")" = "Ok." ]; do sleep 1; done
    done
    echo "ready: 24-container (8x3-replica) weak-scaling ClickHouse shards across eng1..eng12"
  fi
else
  echo "unknown MODE=$MODE (expected strong or weak)" >&2
  exit 1
fi
