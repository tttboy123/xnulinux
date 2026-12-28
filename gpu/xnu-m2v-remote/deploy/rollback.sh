#!/usr/bin/env bash
# Two-tier instant rollback for xm2v-poold v8 canary sandboxes:
#   MODE=readback : Zero-restart live escape hatch (flips worker to XM2V_MODE_FORCE_READBACK)
#   MODE=drain    : Releases canary lease cleanly and runs delta cache GC
set -euo pipefail

POOL_URL="${POOL_URL:-http://127.0.0.1:19580}"
SANDBOX_ID="${SANDBOX_ID:-91}"
MODE="${MODE:-readback}"
AUTH_HEADER=()
if [ -n "${XM2V_POOL_TOKEN:-}" ]; then
  AUTH_HEADER=(-H "Authorization: Bearer ${XM2V_POOL_TOKEN}")
fi

case "${MODE}" in
  readback)
    echo "=== Instant zero-restart fallback: sandbox ${SANDBOX_ID} -> force_readback ==="
    curl -fsS "${AUTH_HEADER[@]}" -X POST "${POOL_URL}/v1/leases/${SANDBOX_ID}/mode" \
      -H "Content-Type: application/json" -d "{\"mode\":\"force_readback\"}"
    echo ""
    curl -fsS "${AUTH_HEADER[@]}" "${POOL_URL}/v1/leases/${SANDBOX_ID}/stats"
    echo ""
    echo "ROLLBACK_READBACK_OK"
    ;;
  drain)
    echo "=== Draining canary lease ${SANDBOX_ID} and running shader cache GC ==="
    DEL_CODE=$(curl -s -o /dev/null -w "%{http_code}" "${AUTH_HEADER[@]}" -X DELETE "${POOL_URL}/v1/leases/${SANDBOX_ID}")
    if [ "$DEL_CODE" != "204" ] && [ "$DEL_CODE" != "404" ]; then
      echo "ERROR: DELETE /v1/leases/${SANDBOX_ID} returned HTTP ${DEL_CODE}" >&2
      exit 1
    fi
    curl -fsS "${AUTH_HEADER[@]}" -X POST "${POOL_URL}/v1/cache/gc"
    echo ""
    echo "ROLLBACK_DRAIN_OK"
    ;;
  *)
    echo "usage: MODE=readback|drain SANDBOX_ID=91 POOL_URL=http://... $0" >&2
    exit 2
    ;;
esac
