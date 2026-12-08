#!/usr/bin/env bash
# Usage: loadtest/run.sh <scenario> <vendor_error_rate> [vendor_429_rate] [vendor: all|a|b|c]
# Resets state, sets vendor chaos at runtime, runs k6, waits for the pipeline
# to drain and writes results/<scenario>.json.
set -euo pipefail
cd "$(dirname "$0")/.."
SCENARIO=${1:-baseline}
ERR=${2:-0.02}
RL=${3:-0.01}
VENDOR=${4:-all}
DC="docker compose -f deploy/docker-compose.yml"

[ -f loadtest/data/manifest.json ] || $DC run --rm loadreport gen -batches "${BATCHES:-50}" -size "${SIZE:-1000}" -out /loadtest/data
$DC run --rm loadreport reset
$DC exec -T mockproviders wget -qO- --header 'Content-Type: application/json' \
  --post-data '{"vendor":"all","error_rate":0.02,"rate_limit_rate":0.01}' http://localhost:9000/admin/chaos >/dev/null
$DC exec -T mockproviders wget -qO- --header 'Content-Type: application/json' \
  --post-data "{\"vendor\":\"$VENDOR\",\"error_rate\":$ERR,\"rate_limit_rate\":$RL}" http://localhost:9000/admin/chaos >/dev/null
sleep 6
START=$(date +%s)
$DC run --rm -e RUN="$SCENARIO-$START" k6 run --quiet --summary-export "/results/k6-$SCENARIO.json" /loadtest/enrich.js
$DC run --rm loadreport report -scenario "$SCENARIO" -start "$START" \
  -manifest /loadtest/data/manifest.json -k6 "/results/k6-$SCENARIO.json" \
  -note "vendor=$VENDOR 5xx rate=$ERR, random 429 rate=$RL, worker skip-ack chaos=${CHAOS_SKIP_ACK:-0.01}" \
  -out "/results/$SCENARIO.json"
