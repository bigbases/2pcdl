#!/usr/bin/env bash
# Separated-node variant of wait-disk.sh: probes the data directory of every
# engine node over SSH (NODES="node1 node2 node3") and waits until the slowest
# median is below LIMIT ms (at most MAXWAIT seconds).
set -euo pipefail
LIMIT=${LIMIT:-3.0}
MAXWAIT=${MAXWAIT:-900}
: "${NODES:?set NODES}"
REMOTE_PROBE_DIR=${REMOTE_PROBE_DIR:-"~/2pcdl/deploy/data"}
REMOTE_PROBE_BIN=${REMOTE_PROBE_BIN:-"~/2pcdl/results/disk-probe.py"}
waited=0
while :; do
  p=0
  for h in $NODES; do
    target="${SSH_USER:+$SSH_USER@}$h"
    q=$(ssh -n -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 "$target" "python3 $REMOTE_PROBE_BIN $REMOTE_PROBE_DIR")
    p=$(python3 -c "print(max(float('$p'), float('${q:-99}')))")
  done
  python3 -c "import sys; sys.exit(0 if float('$p') < $LIMIT else 1)" && break
  [ "$waited" -ge "$MAXWAIT" ] && break
  sleep 15
  waited=$((waited + 15))
done
[ "$waited" -gt 0 ] && echo "  waited ${waited}s for storage (probe ${p} ms)" >&2
printf '%.3f\n' "$p"
