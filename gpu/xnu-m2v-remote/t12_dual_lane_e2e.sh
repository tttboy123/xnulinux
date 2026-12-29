#!/bin/bash
# SPDX-License-Identifier: GPL-2.0-or-later
# Plan 1 Dual-Lane Compute Split E2E Verification Suite:
#   1. Single guest channel -> Desktop Server A (Card A) + Lazy Compute Pool Server B (Card B)
#   2. Cross-card IOSurface capability mask & publish/import guard on Card B
#   3. Zero idle compute cost (0 leases at boot -> 1 on gpu-run -> 0 after idle release -> 1 on re-attach)
#   4. Honest reject (HTTP 429) when compute pool full: NEVER spills onto Desktop Card A
#   5. Fault isolation: SIGKILL Card B worker mid-flight while Desktop runs 15 rounds on Card A -> 0 errors
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
ICD="${XM2V_TEST_ICD:-/usr/share/vulkan/icd.d/lvp_icd.x86_64.json}"
AIR="${XM2V_TEST_AIR:-/tmp/runtime_examples.metallib}"
LOADER="${XM2V_TEST_LOADER:-libvulkan.so.1}"
TMP="/var/tmp/t12-dual-lane-$$"
mkdir -p "$TMP/cache-a" "$TMP/poold-state"

PIDS=()
cleanup() {
    for p in "${PIDS[@]:-}"; do
        kill "$p" 2>/dev/null || true
    done
    sleep 0.2
    for p in "${PIDS[@]:-}"; do
        kill -9 "$p" 2>/dev/null || true
    done
    rm -rf "$TMP"
}
trap cleanup EXIT

cd "$DIR"
BRIDGE_LIB="${XM2V_BRIDGE_LIB_DIR:-$(cd "$DIR/../xnu-cpu-metal/src/xnu-m2v-bridge/target/release" 2>/dev/null && pwd || true)}"
export LD_LIBRARY_PATH="$DIR${BRIDGE_LIB:+:$BRIDGE_LIB}:${LD_LIBRARY_PATH:-}"
export XM2V_QUIC_LIB="$DIR/libxm2v_quic.so"
export XM2V_GPU_AUTO_LANE=0
export XM2V_AUTO_COMPUTE_FILE="$TMP/auto-compute.list"

echo "=== [1/5] Starting Desktop Server A (Card A) & Compute Pool poold (Card B, QUIC/mTLS) ==="
./xm2v-server 127.0.0.1:26100 "$LOADER" "$ICD" "$TMP/cache-a" \
    --single --sandbox-id 77 --mgmt-sock "$TMP/card-a.mgmt" --vram-quota-mb 256 \
    > "$TMP/server-a.log" 2>&1 &
PIDS+=($!)

./xm2v-poold --listen 127.0.0.1:26150 --bind-host 127.0.0.1 \
    --port-start 26200 --port-end 26250 \
    --worker-bin "$DIR/xm2v-server" --vulkan-loader "$LOADER" \
    --quic-lib "$DIR/libxm2v_quic.so" --icd "$ICD" \
    --state-dir "$TMP/poold-state" --transport quic \
    --gpus 1 --gpu-vram-mb 128 --pool compute \
    > "$TMP/poold.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do
    if [ -S "$TMP/card-a.mgmt" ] && curl -sf http://127.0.0.1:26150/v1/capabilities >/dev/null 2>&1; then
        break
    fi
    sleep 0.1
done
[ -S "$TMP/card-a.mgmt" ] || { echo "FAIL: Server A mgmt sock missing"; cat "$TMP/server-a.log"; exit 1; }
curl -sf http://127.0.0.1:26150/v1/capabilities | grep -q '"pool":"compute"' || { echo "FAIL: poold missing compute pool tag"; exit 1; }

echo "=== [2/5] Starting single xm2v-relay (dual-lane) + single xm2v-guestd (desktop+compute socks) ==="
./xm2v-relay 127.0.0.1 26100 --sandbox 77 \
    --chan "listen:$TMP/chan.sock" --ctrl "$TMP/relay.ctrl" \
    --compute-poold 127.0.0.1:26150 --compute-pool compute \
    --compute-vram-mb 64 --compute-sandbox 1000077 --compute-idle-sec 2 -v \
    > "$TMP/relay.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do
    [ -S "$TMP/chan.sock" ] && [ -S "$TMP/relay.ctrl" ] && break
    sleep 0.1
done
[ -S "$TMP/chan.sock" ] || { echo "FAIL: relay chan sock missing"; cat "$TMP/relay.log"; exit 1; }

./xm2v-guestd --chan "$TMP/chan.sock" \
    --sock "$TMP/guest.sock" --compute-sock "$TMP/guest.sock.compute" -v \
    > "$TMP/guestd.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do
    [ -S "$TMP/guest.sock" ] && [ -S "$TMP/guest.sock.compute" ] && break
    sleep 0.1
done

# Verify 0 compute leases at boot (lazy attach = 0 idle cost!)
CAPS0="$(curl -sf http://127.0.0.1:26150/v1/capabilities)"
echo "Boot compute pool caps: $CAPS0"
echo "$CAPS0" | grep -q '"active_sandboxes":0' || { echo "FAIL: expected 0 compute leases at boot"; exit 1; }

echo "=== [3/5] Running CONCURRENT Desktop (Card A) + gpu-run Compute (Card B) + Cross-Card Guard ==="
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --expect-remote-iosurface 1 --rounds 3 \
    > "$TMP/desk1.log" 2>&1 &
PID_D=$!

XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./gpu-run ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 1 --expect-remote-iosurface 0 --check-cross-card-guard --rounds 3 \
    > "$TMP/comp1.log" 2>&1 &
PID_C=$!

wait "$PID_D" || { echo "FAIL: desktop client failed"; cat "$TMP/desk1.log"; exit 1; }
wait "$PID_C" || { echo "FAIL: compute client failed"; cat "$TMP/comp1.log"; exit 1; }
cat "$TMP/desk1.log"
cat "$TMP/comp1.log"

STAT_A="$(./t12-dual-lane --ctrl "$TMP/card-a.mgmt" stats)"
STAT_R="$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)"
CAPS1="$(curl -sf http://127.0.0.1:26150/v1/capabilities)"
echo "Card A stats: $STAT_A"
echo "Relay lane stats: $STAT_R"
echo "Compute pool caps (right after gpu-run): $CAPS1"
echo "$STAT_A" | grep -q "total_clients_opened=1 " || { echo "FAIL: Card A should have exactly 1 client"; exit 1; }
echo "$CAPS1" | grep -q '"active_sandboxes":1' || { echo "FAIL: Compute pool should have 1 active lease"; exit 1; }
echo "$STAT_R" | grep -q "compute_attaches=1 " || { echo "FAIL: expected compute_attaches=1"; exit 1; }

echo "=== [4/5] Verifying Idle Auto-Release (1 -> 0) + Honest 429 Reject (0 Spill to Card A) ==="
sleep 3.5
CAPS_IDLE="$(curl -sf http://127.0.0.1:26150/v1/capabilities)"
STAT_R_IDLE="$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)"
echo "Compute pool caps after idle: $CAPS_IDLE"
echo "Relay lane stats after idle: $STAT_R_IDLE"
echo "$CAPS_IDLE" | grep -q '"active_sandboxes":0' || { echo "FAIL: compute lease did not auto-release"; exit 1; }
echo "$STAT_R_IDLE" | grep -q "compute_connected=0 " || { echo "FAIL: compute lane still connected after idle"; exit 1; }
echo "$STAT_R_IDLE" | grep -q "compute_releases=1 " || { echo "FAIL: expected compute_releases=1"; exit 1; }

# Fill entire 128 MiB compute pool directly -> next gpu-run MUST honestly fail & NEVER spill to Card A!
curl -sf -X POST http://127.0.0.1:26150/v1/leases \
    -d '{"sandbox_id":999999,"vram_quota_mb":128,"pool":"compute"}' >/dev/null
if XM2V_GUEST_SOCK="$TMP/guest.sock" ./gpu-run ./t12-dual-lane "$LOADER" "$ICD" "$AIR" --expect-lane 1 --rounds 1 >"$TMP/reject.log" 2>&1; then
    echo "FAIL: gpu-run unexpectedly succeeded when compute pool was 100% full!"
    exit 1
fi
echo "Honest reject confirmed when compute pool full: $(tail -n 1 "$TMP/reject.log")"
STAT_A_AFTER_REJECT="$(./t12-dual-lane --ctrl "$TMP/card-a.mgmt" stats)"
echo "$STAT_A_AFTER_REJECT" | grep -q "total_clients_opened=1 " || { echo "FAIL: rejected compute spilled onto Card A! $STAT_A_AFTER_REJECT"; exit 1; }

# Release filler lease so compute pool has room again, then verify CTRL_PREPARE_COMPUTE re-attach!
curl -sf -X DELETE http://127.0.0.1:26150/v1/leases/999999 >/dev/null
PREP_OUT="$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" prepare-compute)"
echo "CTRL_PREPARE_COMPUTE re-attach: $PREP_OUT"

echo "=== [5/5] Fault Isolation: SIGKILL Card B Worker Mid-Flight While Desktop Runs 15 Rounds on Card A ==="
# Grab Card B worker PID from poold lease
LEASE_JSON="$(curl -sf http://127.0.0.1:26150/v1/leases/1000077)"
CARD_B_PID="$(python3 -c 'import json,sys; print(json.loads(sys.stdin.read())["pid"])' <<< "$LEASE_JSON")"
echo "Live Compute Card B worker PID: $CARD_B_PID"

XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --expect-remote-iosurface 1 --rounds 15 --delay-ms 100 \
    > "$TMP/desk_iso.log" 2>&1 &
PID_DESK_ISO=$!

XM2V_GUEST_SOCK="$TMP/guest.sock" \
    ./gpu-run ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
    --expect-lane 1 --expect-remote-iosurface 0 --rounds 1 --hold-sec 6 \
    > "$TMP/comp_iso.log" 2>&1 &
PID_COMP_ISO=$!

# Wait for compute client to enter hold window, then SIGKILL Card B worker!
for i in $(seq 1 40); do
    grep -q "HOLD_READY" "$TMP/comp_iso.log" 2>/dev/null && break
    sleep 0.1
done
grep -q "HOLD_READY" "$TMP/comp_iso.log" || { echo "FAIL: compute hold did not become ready"; cat "$TMP/comp_iso.log"; exit 1; }

echo ">>> Injecting SIGKILL on Compute Card B worker PID=$CARD_B_PID ..."
kill -9 "$CARD_B_PID"

# Compute client MUST fail cleanly (not hang); Desktop client MUST pass 15/15 with 0 errors!
if wait "$PID_COMP_ISO"; then
    echo "FAIL: compute client should have exited non-zero after Card B SIGKILL"
    exit 1
fi
echo "Compute client exited cleanly after Card B SIGKILL: $(tail -n 1 "$TMP/comp_iso.log")"

wait "$PID_DESK_ISO" || { echo "FAIL: Desktop client was impacted by Card B SIGKILL!"; cat "$TMP/desk_iso.log"; cat "$TMP/relay.log"; exit 1; }
cat "$TMP/desk_iso.log"

STAT_R_FINAL="$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)"
echo "Final relay lane stats: $STAT_R_FINAL"
echo "$STAT_R_FINAL" | grep -q "desktop_connected=1 " || { echo "FAIL: desktop lane dropped!"; exit 1; }
echo "$STAT_R_FINAL" | grep -q "compute_disconnects=1 " || { echo "FAIL: expected compute_disconnects=1"; exit 1; }

echo ""
echo "================================================================"
echo "  ALL 5 PLAN-1 DUAL-LANE E2E CHECKS PASSED 100% ON LIVE VULKAN!"
echo "================================================================"
