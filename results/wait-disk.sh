#!/usr/bin/env bash
# Before each run, measure median 4 KiB synchronous-write latency (O_DSYNC) in
# DIR and wait until it is below LIMIT ms (at most MAXWAIT seconds), then print
# the median in ms so the run records fsync_probe_ms.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
DIR=${1:-"$HERE/../deploy/data"}
LIMIT=${LIMIT:-3.0}
MAXWAIT=${MAXWAIT:-900}
mkdir -p "$DIR"
waited=0
while :; do
  p=$(python3 "$HERE/disk-probe.py" "$DIR")
  python3 -c "import sys; sys.exit(0 if float('$p') < $LIMIT else 1)" && break
  [ "$waited" -ge "$MAXWAIT" ] && break
  sleep 15
  waited=$((waited + 15))
done
[ "$waited" -gt 0 ] && echo "  waited ${waited}s for storage (probe ${p} ms)" >&2
echo "$p"
