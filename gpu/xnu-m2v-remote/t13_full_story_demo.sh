#!/bin/bash
# SPDX-License-Identifier: GPL-2.0-or-later
# Full End-to-End Story Demo: Layer 1 (Pool Split) + Plan 1 (Dual-Lane Lazy Attach & Cross-Card Guard)
# + Layer 2 (Desktop Card A Compute QoS: Dispatch Cap, 1s Sliding-Window Budget Throttling, Upgrade Hint).
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
ICD="${XM2V_TEST_ICD:-/usr/share/vulkan/icd.d/lvp_icd.x86_64.json}"
AIR="${XM2V_TEST_AIR:-/tmp/runtime_examples.metallib}"
LOADER="${XM2V_TEST_LOADER:-libvulkan.so.1}"
TMP="/var/tmp/t13-story-$$"
mkdir -p "$TMP/cache-a" "$TMP/poold-state"

PIDS=()
cleanup() {
    for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
    sleep 0.2
    for p in "${PIDS[@]:-}"; do kill -9 "$p" 2>/dev/null || true; done
    rm -rf "$TMP"
}
trap cleanup EXIT

cd "$DIR"
BRIDGE_LIB="${XM2V_BRIDGE_LIB_DIR:-$(cd "$DIR/../xnu-cpu-metal/src/xnu-m2v-bridge/target/release" 2>/dev/null && pwd || true)}"
export LD_LIBRARY_PATH="$DIR${BRIDGE_LIB:+:$BRIDGE_LIB}:${LD_LIBRARY_PATH:-}"
export XM2V_QUIC_LIB="$DIR/libxm2v_quic.so"
export XM2V_GPU_AUTO_LANE=0
export XM2V_AUTO_COMPUTE_FILE="$TMP/auto-compute.list"

echo "================================================================================"
echo " STAGE 0: Booting Card A (Desktop + Layer 2 Guard) & Card B Pool (Compute QUIC)"
echo "================================================================================"
# Card A: Desktop high-density GPU with Layer-2 guardrails:
#   --compute-budget-ms 40  (40ms/s sliding-window compute budget)
#   --max-compute-groups 512 (32,768 threads/dispatch cap)
./xm2v-server 127.0.0.1:26300 "$LOADER" "$ICD" "$TMP/cache-a" \
    --single --sandbox-id 88 --mgmt-sock "$TMP/card-a.mgmt" \
    --vram-quota-mb 256 --compute-budget-ms 15 --max-compute-groups 512 \
    > "$TMP/server-a.log" 2>&1 &
PIDS+=($!)

# Card B Pool: Dedicated Compute Pool (unlimited compute QoS, QUIC/mTLS, 0->N on demand)
./xm2v-poold --listen 127.0.0.1:26350 --bind-host 127.0.0.1 \
    --port-start 26400 --port-end 26450 \
    --worker-bin "$DIR/xm2v-server" --vulkan-loader "$LOADER" \
    --quic-lib "$DIR/libxm2v_quic.so" --icd "$ICD" \
    --state-dir "$TMP/poold-state" --transport quic \
    --gpus 1 --gpu-vram-mb 256 --pool compute \
    > "$TMP/poold.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do
    [ -S "$TMP/card-a.mgmt" ] && curl -sf http://127.0.0.1:26350/v1/capabilities >/dev/null 2>&1 && break
    sleep 0.1
done

./xm2v-relay 127.0.0.1 26300 --sandbox 88 \
    --chan "listen:$TMP/chan.sock" --ctrl "$TMP/relay.ctrl" \
    --compute-poold 127.0.0.1:26350 --compute-pool compute \
    --compute-vram-mb 128 --compute-sandbox 1000088 --compute-idle-sec 2 \
    > "$TMP/relay.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do [ -S "$TMP/chan.sock" ] && [ -S "$TMP/relay.ctrl" ] && break; sleep 0.1; done

./xm2v-guestd --chan "$TMP/chan.sock" \
    --sock "$TMP/guest.sock" --compute-sock "$TMP/guest.sock.compute" \
    > "$TMP/guestd.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do [ -S "$TMP/guest.sock" ] && [ -S "$TMP/guest.sock.compute" ] && break; sleep 0.1; done

echo ""
echo "================================================================================"
echo " STAGE 1: Normal Desktop Activity on Card A (Compute Pool Card B = 0 Leases)"
echo "================================================================================"
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --expect-remote-iosurface 1 --elements 4096 --rounds 3 --timing
echo "[Card B Pool Capabilities] $(curl -sf http://127.0.0.1:26350/v1/capabilities)"
echo "[Card A Stats]             $(./t12-dual-lane --ctrl "$TMP/card-a.mgmt" stats)"

echo ""
echo "================================================================================"
echo " STAGE 2: User Forgets gpu-run & Runs Heavy Compute on Card A -> Layer 2 Guards!"
echo "================================================================================"
echo "--- 2a. Oversized Single Dispatch (131,072 threads = 2,048 groups > 512 cap) ---"
if XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --elements 131072 --rounds 1 >"$TMP/stage2a.log" 2>&1; then
    echo "FAIL: oversized compute dispatch should have been rejected by Card A Layer 2!"
    exit 1
fi
cat "$TMP/stage2a.log"
STAT_2A="$(./t12-dual-lane --ctrl "$TMP/card-a.mgmt" stats)"
echo "[Card A Stats after 2a] $STAT_2A"
echo "$STAT_2A" | grep -q "compute_dispatch_rejects=1 " || { echo "FAIL: expected compute_dispatch_rejects=1"; exit 1; }
echo "$STAT_2A" | grep -q "compute_upgrade_hint=1" || { echo "FAIL: expected compute_upgrade_hint=1"; exit 1; }

echo ""
echo "--- 2b. Sustained Medium Compute Burst on Card A (32,768 elems x 80 rounds -> Budget Throttled!) ---"
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --elements 32768 --rounds 80 --timing
STAT_2B="$(./t12-dual-lane --ctrl "$TMP/card-a.mgmt" stats)"
echo "[Card A Stats after 2b] $STAT_2B"
THROTTLES="$(echo "$STAT_2B" | sed -n 's/.*compute_throttle_events=\([0-9]*\).*/\1/p')"
if [ "${THROTTLES:-0}" -lt 1 ]; then
    echo "FAIL: expected Layer-2 compute_throttle_events >= 1 on Card A, got $STAT_2B"
    exit 1
fi
echo ">>> Confirmed: Layer-2 throttled rogue compute on Card A ($THROTTLES throttle events, upgrade_hint=1)!"

echo ""
echo "================================================================================"
echo " STAGE 3: User Reruns Heavy Task with gpu-run -> Lazy Attach Card B (Full Speed)"
echo "================================================================================"
echo "--- Running CONCURRENT: Desktop (Card A, 12 rounds) + gpu-run Heavy Compute (Card B, 2,048 groups x 12 rounds) ---"
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --expect-remote-iosurface 1 --elements 4096 --rounds 12 --delay-ms 40 --timing \
    >"$TMP/stage3_desk.log" 2>&1 &
PID_D3=$!

XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./gpu-run ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 1 --expect-remote-iosurface 0 --check-cross-card-guard \
    --elements 131072 --rounds 12 --timing \
    >"$TMP/stage3_comp.log" 2>&1 &
PID_C3=$!

wait "$PID_D3" || { echo "FAIL: Stage 3 desktop failed"; cat "$TMP/stage3_desk.log"; exit 1; }
wait "$PID_C3" || { echo "FAIL: Stage 3 gpu-run compute failed"; cat "$TMP/stage3_comp.log"; exit 1; }

echo "[Desktop Card A Output]"
cat "$TMP/stage3_desk.log"
echo "[Compute Card B (gpu-run) Output]"
cat "$TMP/stage3_comp.log"

CARD_B_STATS="$(curl -sf http://127.0.0.1:26350/v1/leases/1000088/stats)"
echo "[Card B Worker Stats via poold] $CARD_B_STATS"
echo "[Relay Lane Stats (Active)]     $(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)"
echo "[Card B Pool Caps (Active)]     $(curl -sf http://127.0.0.1:26350/v1/capabilities)"
echo "$CARD_B_STATS" | grep -q '"compute_dispatches":12' || { echo "FAIL: expected 12 dispatches on Card B"; exit 1; }
echo "$CARD_B_STATS" | grep -q '"compute_throttle_events":0' || { echo "FAIL: Card B should have 0 throttles"; exit 1; }
echo "$CARD_B_STATS" | grep -q '"compute_dispatch_rejects":0' || { echo "FAIL: Card B should have 0 rejects"; exit 1; }

echo ""
echo "================================================================================"
echo " STAGE 4: Task Complete -> Idle Auto-Release Card B Back to 0 Cost (Card A Live)"
echo "================================================================================"
sleep 3.5
CAPS_FINAL="$(curl -sf http://127.0.0.1:26350/v1/capabilities)"
RELAY_FINAL="$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)"
echo "[Card B Pool Caps (Idle)]  $CAPS_FINAL"
echo "[Relay Lane Stats (Idle)]  $RELAY_FINAL"
echo "$CAPS_FINAL" | grep -q '"active_sandboxes":0' || { echo "FAIL: Card B did not auto-release to 0"; exit 1; }
echo "$RELAY_FINAL" | grep -q "desktop_connected=1 " || { echo "FAIL: Desktop Card A disconnected"; exit 1; }
echo "$RELAY_FINAL" | grep -q "compute_releases=1 " || { echo "FAIL: expected compute_releases=1"; exit 1; }

echo ""
echo "================================================================================"
echo "  FULL END-TO-END STORY PASSED 100% (LAYER 1 + PLAN 1 DUAL-LANE + LAYER 2)!"
echo "================================================================================"
