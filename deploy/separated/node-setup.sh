#!/usr/bin/env bash
# Prepares one engine node VM of the separated-node testbed (Section 6.1,
# Section S2) and starts its container. Run on each node from deploy/separated:
#
#   ROLE=es|ch IDX=1|2|3 IP1=<node1_ip> IP2=<node2_ip> IP3=<node3_ip> ./node-setup.sh
#
# Installs Docker, mounts root ext4 without online discard, disables fstrim.timer,
# runs one manual fstrim, raises vm.max_map_count for Elasticsearch, maps
# es1..es3 or ch1..ch3 in /etc/hosts, and starts the container with 2 hardware
# threads and 3 GiB memory (1.5 GiB JVM heap on Elasticsearch).
set -euo pipefail
cd "$(dirname "$0")"
: "${ROLE:?}" "${IDX:?}" "${IP1:?}" "${IP2:?}" "${IP3:?}"
SUBNET_CIDR=${SUBNET_CIDR:-10.0.0.0/8}
export IDX IP1 IP2 IP3 PIP=$(eval echo \$IP$IDX)

sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq docker.io docker-compose-v2 python3 iptables-persistent >/dev/null
sudo iptables -C INPUT -s "$SUBNET_CIDR" -j ACCEPT 2>/dev/null || sudo iptables -I INPUT 1 -s "$SUBNET_CIDR" -j ACCEPT
sudo netfilter-persistent save >/dev/null
sudo mount -o remount,nodiscard /
sudo systemctl stop fstrim.timer || true
sudo fstrim -v /
sudo sysctl -w vm.max_map_count=262144 >/dev/null

for i in 1 2 3; do
  grep -q " ${ROLE}$i\$" /etc/hosts || echo "$(eval echo \$IP$i) ${ROLE}$i" | sudo tee -a /etc/hosts >/dev/null
done

cd ..
sudo rm -rf data
mkdir -p "data/$ROLE$IDX"
cd separated

if [ "$ROLE" = es ]; then
  sudo chown -R 1000:0 ../data
  sudo chmod 777 ../data
  sudo -E docker compose -f es-node.yml -p pcdl-es up -d
else
  sudo chmod 777 ../data
  sed -e "s#<listen_host>0.0.0.0</listen_host>#<listen_host>0.0.0.0</listen_host>\n  <interserver_http_host>$PIP</interserver_http_host>#" \
      "../ch3/node$IDX.xml" > "ch-node$IDX.xml"
  sudo -E docker compose -f ch-node.yml -p pcdl-ch up -d
fi
echo "ready: $ROLE$IDX"
