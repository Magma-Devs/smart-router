#!/usr/bin/env bash
# Production-readiness scenarios for cross-pod sticky sessions.
#
#   docker/sticky-test/run-qa.sh
#
# Brings the stack up once and runs every scenario against it, including the ones that
# need the infrastructure disturbed (a replica restarted, the registry taken away and
# brought back). Exit 0 only if every scenario passes.
set -uo pipefail
cd "$(dirname "$0")"
COMPOSE=(docker compose -f docker-compose.falsegap.yml)
FAILED=0
# The claims made before the replica restart, read back by the check after it in another process.
STICKY_QA_STATE="$(mktemp)" || { echo "mktemp failed"; exit 2; }
export STICKY_QA_STATE
# The config with every provider renamed. It sits here because a Docker VM may share only the
# checkout with its containers, and not the system's temp directory.
SWAPPED_CONFIG="./.router-swapped.$$.yml"

run() { python3 qa_scenarios.py "$1" || FAILED=$((FAILED+1)); }

cleanup() {
  rm -f "$STICKY_QA_STATE" "$SWAPPED_CONFIG"
  if [[ "${KEEP:-0}" != "1" ]]; then
    "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "==> starting the stack (3 router replicas, 5 upstreams, 1 registry)"
"${COMPOSE[@]}" up -d --build --wait >/dev/null 2>&1 || { echo "stack failed to start"; exit 2; }

for attempt in $(seq 1 60); do
  curl -fsS -m 5 -H 'Content-Type: application/json' -H 'Connection: close' \
    -d '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}' \
    http://127.0.0.1:18081 >/dev/null 2>&1 && break
  [[ $attempt -eq 60 ]] && { echo "ingress never served a relay"; exit 2; }
  sleep 1
done
sleep 10   # settle: exclude startup verification traffic

echo
echo "=== NORMAL OPERATION ==="
run customer
run id-on-every-call
run concurrency
run select-provider

echo
echo "=== A REPLICA RESTARTS (rolling deploy, crash, eviction) ==="
run claims-before-restart
# Without the restart, restarted-pod would pass on claims every replica still holds, which
# tests no adoption at all. So a restart that fails fails the scenario.
if "${COMPOSE[@]}" restart router-a >/dev/null 2>&1; then
  sleep 12
  run restarted-pod
else
  echo "  [FAIL] Restarted replica adopts the existing claim"
  echo "         router-a did not restart, so there was nothing to adopt"
  FAILED=$((FAILED+1))
fi

echo
# outage SCENARIO UPSTREAM...: stop the upstreams' nodes, run the scenario, and bring them back.
outage() {
  local scenario="$1"; shift
  local nodes=("${@/#upstream-/node-}")
  "${COMPOSE[@]}" stop "${nodes[@]}" >/dev/null 2>&1
  STICKY_QA_GONE="$(IFS=,; echo "$*")" run "$scenario"
  "${COMPOSE[@]}" start "${nodes[@]}" >/dev/null 2>&1
  # Each replica learns that a node is back from its own next health poll, which backs off while the
  # node is down. Restarted replicas start from the same view, as the next check needs.
  "${COMPOSE[@]}" restart router-a router-b router-c >/dev/null 2>&1
  sleep 15
}

# The upstream most of the recorded sessions are claimed to, so the check always has some to move;
# upstream-primary-2 when any is on it, because it lists its node several times (plain, debug, trace).
most_claimed() {
  python3 -c 'import collections, json, os
claims = json.load(open(os.environ["STICKY_QA_STATE"]))
several = "upstream-primary-2"
print(several if several in claims.values() else collections.Counter(claims.values()).most_common(1)[0][0])'
}

echo "=== AN UPSTREAM GOES DOWN ==="
run claims-before-outage
outage sessions-move "$(most_claimed)"

echo
echo "=== AN UPSTREAM GOES DOWN WHILE ITS SESSIONS ARE QUIET, AND THEY READ LATEST ==="
run claims-before-outage
outage sessions-move-latest "$(most_claimed)"

echo
echo "=== EVERY PRIMARY GOES DOWN ==="
run claims-before-outage
outage backup-serves upstream-primary-0 upstream-primary-1 upstream-primary-2

echo
echo "=== EVERY PROVIDER IS REPLACED (blue/green node swap) ==="
run claims-before-outage
sed 's/name: upstream-/name: swapped-/' router-lagging-pool.yml > "$SWAPPED_CONFIG"
# The ingress resolves its replicas once, at start, and a recreated replica may have a new address.
if STICKY_ROUTER_CONFIG="$SWAPPED_CONFIG" "${COMPOSE[@]}" up -d --no-deps --force-recreate router-a router-b router-c >/dev/null 2>&1 &&
   "${COMPOSE[@]}" restart ingress >/dev/null 2>&1; then
  sleep 15
  STICKY_QA_GONE="upstream-primary-0,upstream-primary-1,upstream-primary-2" run sessions-move
else
  echo "  [FAIL] Sessions leave an upstream that went away"
  echo "         the replicas did not restart on the new config"
  FAILED=$((FAILED+1))
fi

echo
echo "=== THE REGISTRY GOES AWAY (cache-be down) ==="
"${COMPOSE[@]}" stop cache >/dev/null 2>&1
sleep 3
run cache-down

echo
echo "=== THE REGISTRY COMES BACK ==="
"${COMPOSE[@]}" start cache >/dev/null 2>&1
sleep 12
run cache-recovered

echo
if [[ $FAILED -eq 0 ]]; then
  echo "ALL SCENARIOS PASSED"
else
  echo "$FAILED SCENARIO(S) FAILED"
fi
exit $FAILED
