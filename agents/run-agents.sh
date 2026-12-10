#!/usr/bin/env bash
# End-to-end AI agent memory benchmark (Section 6.6, Figure 11, Table S15):
# runs upstream Mem0 and the Letta-style Core-and-Archival loop against 3-node
# Elasticsearch or 3-replica ClickHouse through pcdld.
#
# Usage (provide OPENAI_API_KEY or OPENROUTER_API_KEY in the environment):
#   ENGINE=es ./run-agents.sh
#   ENGINE=ch ./run-agents.sh
set -euo pipefail
cd "$(dirname "$0")"
ENGINE=${ENGINE:?set ENGINE=es or ENGINE=ch}
if [ -z "${OPENAI_API_KEY:-}" ] && [ -z "${OPENROUTER_API_KEY:-}" ]; then
  echo "set OPENAI_API_KEY (or OPENROUTER_API_KEY) in the environment" >&2
  exit 1
fi

PCDLD_BIN=${PCDLD_BIN:-../bin/pcdld}
if [ ! -x "$PCDLD_BIN" ]; then
  (cd .. && mkdir -p bin && go build -o bin/pcdld ./cmd/pcdld)
fi

PORT=${PCDLD_PORT:-18080}
OUT=${OUT:-../results/raw/${ENGINE}-agents.jsonl}

if [ "$ENGINE" = es ]; then
  ESURL=${ESURL:-http://localhost:19401}
  "$PCDLD_BIN" -addr "127.0.0.1:$PORT" -engine es -es "$ESURL" >/tmp/pcdld-es.log 2>&1 &
else
  CHURL=${CHURL:-http://localhost:18123}
  CHCLUSTER=${CHCLUSTER:-pcdl}
  "$PCDLD_BIN" -addr "127.0.0.1:$PORT" -engine ch -ch "$CHURL" -ch-cluster "$CHCLUSTER" >/tmp/pcdld-ch.log 2>&1 &
fi
PCDLD_PID=$!
trap 'kill "$PCDLD_PID" >/dev/null 2>&1 || true' EXIT

for _ in $(seq 1 40); do
  curl -sf "http://127.0.0.1:$PORT/meta_count" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -sf "http://127.0.0.1:$PORT/meta_count" >/dev/null

EXTRA_ARGS=()
[ -n "${LLM_MODEL:-}" ] && EXTRA_ARGS+=(--model "$LLM_MODEL")
[ -n "${EMBED_MODEL:-}" ] && EXTRA_ARGS+=(--embed-model "$EMBED_MODEL")
[ -n "${OPENAI_BASE_URL:-}" ] && EXTRA_ARGS+=(--base-url "$OPENAI_BASE_URL")

python3 ./run_agents.py \
  --pcdld "http://127.0.0.1:$PORT" \
  --engine "$ENGINE" \
  --seeds "${SEEDS:-5}" \
  --out "$OUT" \
  ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
