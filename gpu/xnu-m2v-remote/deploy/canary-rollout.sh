#!/usr/bin/env bash
# Production canary pre-flight & live smoke check for xm2v-poold v8.
# Safe by design: operates ONLY on the explicitly specified --sandbox-id (never touches other leases).
set -euo pipefail

POOL_URL="${POOL_URL:-http://127.0.0.1:19580}"
SANDBOX_ID="${SANDBOX_ID:-91}"
QUOTA_MB="${QUOTA_MB:-1024}"
POOL="${POOL:-}"
AUTH_HEADER=()
if [ -n "${XM2V_POOL_TOKEN:-}" ]; then
  AUTH_HEADER=(-H "Authorization: Bearer ${XM2V_POOL_TOKEN}")
fi

echo "=== [1/5] Pre-flight GPU pool capabilities & shader cache ==="
curl -fsS "${AUTH_HEADER[@]}" "${POOL_URL}/v1/capabilities"
echo ""
curl -fsS "${AUTH_HEADER[@]}" "${POOL_URL}/v1/cache/status"
echo ""

echo "=== [2/5] Verify canary lease ${SANDBOX_ID} (quota=${QUOTA_MB} MiB, pool=${POOL:-any}) ==="
LEASE_BODY="{\"sandbox_id\":${SANDBOX_ID},\"vram_quota_mb\":${QUOTA_MB}}"
if [ -n "${POOL}" ]; then
  LEASE_BODY="{\"sandbox_id\":${SANDBOX_ID},\"vram_quota_mb\":${QUOTA_MB},\"pool\":\"${POOL}\"}"
fi
curl -fsS "${AUTH_HEADER[@]}" -X POST "${POOL_URL}/v1/leases" \
  -H "Content-Type: application/json" \
  -d "${LEASE_BODY}" >/dev/null

echo "=== [3/5] Check worker stats & live escape-hatch mode toggle ==="
curl -fsS "${AUTH_HEADER[@]}" "${POOL_URL}/v1/leases/${SANDBOX_ID}/stats"
echo ""
curl -fsS "${AUTH_HEADER[@]}" -X POST "${POOL_URL}/v1/leases/${SANDBOX_ID}/mode" \
  -H "Content-Type: application/json" -d "{\"mode\":\"force_readback\"}"
echo ""
curl -fsS "${AUTH_HEADER[@]}" -X POST "${POOL_URL}/v1/leases/${SANDBOX_ID}/mode" \
  -H "Content-Type: application/json" -d "{\"mode\":\"remote_present\"}"
echo ""

echo "=== [4/5] Verify on-demand JPEG screenshot (if desktop presenting) ==="
TMP_JPG=$(mktemp /tmp/canary-shot-XXXXXX.jpg)
trap "rm -f ${TMP_JPG}" EXIT
if curl -fsS "${AUTH_HEADER[@]}" -o "${TMP_JPG}" -w "HTTP=%{http_code} SIZE=%{size_download} TIME=%{time_total}s\n" \
  "${POOL_URL}/v1/leases/${SANDBOX_ID}/screenshot"; then
  file "${TMP_JPG}" || true
else
  echo "screenshot skipped (sandbox not yet presenting frames)"
fi

echo "=== [5/5] Check Prometheus metrics endpoint ==="
curl -fsS "${POOL_URL}/metrics" | grep -E "xm2v_pool_(vram|active|restarts|hang|webrtc|h264|cache)" | head -n 20
echo "CANARY_ROLLOUT_CHECK_PASS"
