#!/bin/bash
# SPDX-License-Identifier: GPL-2.0-or-later
# 10 Concurrent Heavy Compute Tasks (Card B via gpu-run QUIC/mTLS) + 2 Concurrent Desktop Clients (Card A)
# Through ONE xm2v-guestd + ONE /dev/xnu-chan + ONE xm2v-relay!
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
ICD="${XM2V_TEST_ICD:-/usr/share/vulkan/icd.d/lvp_icd.x86_64.json}"
AIR="${XM2V_TEST_AIR:-/tmp/runtime_examples.metallib}"
LOADER="${XM2V_TEST_LOADER:-libvulkan.so.1}"
TMP="/var/tmp/t14-10tasks-$$"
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

# Boot Card A (Desktop + Layer 2 guardrails) & Card B Compute Pool (QUIC/mTLS)
./xm2v-server 127.0.0.1:26500 "$LOADER" "$ICD" "$TMP/cache-a" \
    --single --sandbox-id 99 --mgmt-sock "$TMP/card-a.mgmt" \
    --vram-quota-mb 256 --compute-budget-ms 15 --max-compute-groups 512 \
    > "$TMP/server-a.log" 2>&1 &
PIDS+=($!)

./xm2v-poold --listen 127.0.0.1:26550 --bind-host 127.0.0.1 \
    --port-start 26600 --port-end 26650 \
    --worker-bin "$DIR/xm2v-server" --vulkan-loader "$LOADER" \
    --quic-lib "$DIR/libxm2v_quic.so" --icd "$ICD" \
    --state-dir "$TMP/poold-state" --transport quic \
    --gpus 1 --gpu-vram-mb 512 --pool compute \
    > "$TMP/poold.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do
    [ -S "$TMP/card-a.mgmt" ] && curl -sf http://127.0.0.1:26550/v1/capabilities >/dev/null 2>&1 && break
    sleep 0.1
done

./xm2v-relay 127.0.0.1 26500 --sandbox 99 \
    --chan "listen:$TMP/chan.sock" --ctrl "$TMP/relay.ctrl" \
    --compute-poold 127.0.0.1:26550 --compute-pool compute \
    --compute-vram-mb 256 --compute-sandbox 1000099 --compute-idle-sec 2 \
    > "$TMP/relay.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do [ -S "$TMP/chan.sock" ] && [ -S "$TMP/relay.ctrl" ] && break; sleep 0.1; done

./xm2v-guestd --chan "$TMP/chan.sock" \
    --sock "$TMP/guest.sock" --compute-sock "$TMP/guest.sock.compute" \
    > "$TMP/guestd.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do [ -S "$TMP/guest.sock" ] && [ -S "$TMP/guest.sock.compute" ] && break; sleep 0.1; done

echo "=== Boot State: Compute Pool has 0 leases before 10-task burst ==="
curl -sf http://127.0.0.1:26550/v1/capabilities; echo ""

T_START_MS=$(python3 -c 'import time; print(int(time.monotonic()*1000))')

echo "=== Launching 2 Desktop Tasks (Card A) + 10 Heavy Compute Tasks (Card B via gpu-run) SIMULTANEOUSLY ==="
DESK_PIDS=()
for d in 1 2; do
    XM2V_GUEST_SOCK="$TMP/guest.sock" \
        ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
        --expect-lane 0 --expect-remote-iosurface 1 \
        --elements 4096 --rounds 15 --delay-ms 30 --timing \
        > "$TMP/desk_${d}.log" 2>&1 &
    DESK_PIDS+=($!)
done

COMP_PIDS=()
for i in $(seq 1 10); do
    XM2V_GUEST_SOCK="$TMP/guest.sock" \
        ./gpu-run ./t12-dual-lane "$LOADER" "$ICD" "$AIR" \
        --expect-lane 1 --expect-remote-iosurface 0 --check-cross-card-guard \
        --elements 131072 --rounds 10 --timing \
        > "$TMP/comp_${i}.log" 2>&1 &
    COMP_PIDS+=($!)
done

# Sample peak concurrency on Card B while tasks are running
PEAK_ACTIVE=0
for s in $(seq 1 30); do
    ST=$(curl -sf http://127.0.0.1:26550/v1/leases/1000099/stats 2>/dev/null || true)
    if [ -n "$ST" ]; then
        AC=$(python3 -c 'import json,sys; print(json.loads(sys.stdin.read()).get("active_clients",0))' <<< "$ST" 2>/dev/null || echo 0)
        if [ "$AC" -gt "$PEAK_ACTIVE" ]; then PEAK_ACTIVE="$AC"; fi
    fi
    # Check if all compute pids exited
    ALIVE=0
    for p in "${COMP_PIDS[@]}"; do kill -0 "$p" 2>/dev/null && ALIVE=$((ALIVE+1)); done
    [ "$ALIVE" -eq 0 ] && break
    sleep 0.05
done

COMP_PASS=0
COMP_FAIL=0
for i in $(seq 1 10); do
    if wait "${COMP_PIDS[$((i-1))]}"; then
        COMP_PASS=$((COMP_PASS+1))
        LINE=$(grep "timing" "$TMP/comp_${i}.log" || true)
        echo "  [Compute Task #$(printf '%02d' $i)] PASS | $LINE"
    else
        COMP_FAIL=$((COMP_FAIL+1))
        echo "  [Compute Task #$(printf '%02d' $i)] FAIL:"
        cat "$TMP/comp_${i}.log"
    fi
done

T_COMP_END_MS=$(python3 -c 'import time; print(int(time.monotonic()*1000))')
WALL_MS=$((T_COMP_END_MS - T_START_MS))

DESK_PASS=0
for d in 1 2; do
    if wait "${DESK_PIDS[$((d-1))]}"; then
        DESK_PASS=$((DESK_PASS+1))
        LINE=$(grep "timing" "$TMP/desk_${d}.log" || true)
        echo "  [Desktop Task #$(printf '%02d' $d)] PASS | $LINE"
    else
        echo "  [Desktop Task #$(printf '%02d' $d)] FAIL:"
        cat "$TMP/desk_${d}.log"
        exit 1
    fi
done

echo ""
echo "=== Immediate Post-Burst Telemetry ==="
echo "10 Compute Tasks Wall-Clock: ${WALL_MS} ms (PASS=${COMP_PASS}/10, FAIL=${COMP_FAIL}, Peak Concurrent Active=${PEAK_ACTIVE})"
STAT_A="$(./t12-dual-lane --ctrl "$TMP/card-a.mgmt" stats)"
STAT_B="$(curl -sf http://127.0.0.1:26550/v1/leases/1000099/stats)"
STAT_R="$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)"
echo "[Card A Desktop Stats] $STAT_A"
echo "[Card B Compute Stats] $STAT_B"
echo "[Relay Lane Stats]     $STAT_R"

[ "$COMP_PASS" -eq 10 ] || { echo "FAIL: only $COMP_PASS/10 compute tasks passed"; exit 1; }
[ "$PEAK_ACTIVE" -ge 2 ] || { echo "FAIL: compute tasks did not execute concurrently (PEAK_ACTIVE=$PEAK_ACTIVE < 2)"; exit 1; }
[ "$DESK_PASS" -eq 2 ] || { echo "FAIL: only $DESK_PASS/2 desktop tasks passed"; exit 1; }
echo "$STAT_A" | grep -q "total_clients_opened=2 " || { echo "FAIL: Card A expected 2 desktop clients"; exit 1; }
echo "$STAT_B" | grep -q '"total_clients_opened":10' || { echo "FAIL: Card B expected 10 compute clients"; exit 1; }
echo "$STAT_B" | grep -q '"compute_dispatches":100' || { echo "FAIL: Card B expected 100 dispatches"; exit 1; }
echo "$STAT_B" | grep -q '"live_objects":0' || { echo "FAIL: Card B leaked live objects"; exit 1; }
echo "$STAT_B" | grep -q '"vram_used_bytes":0' || { echo "FAIL: Card B leaked VRAM"; exit 1; }
echo "$STAT_R" | grep -q "compute_attaches=1 " || { echo "FAIL: thundering herd caused >1 lazy attach! $STAT_R"; exit 1; }

echo ""
echo "=== Waiting 3.5s for Idle Auto-Release back to 0 Cost ==="
sleep 3.5
CAPS_IDLE="$(curl -sf http://127.0.0.1:26550/v1/capabilities)"
STAT_R_IDLE="$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)"
echo "[Card B Pool Caps (Idle)] $CAPS_IDLE"
echo "[Relay Lane Stats (Idle)] $STAT_R_IDLE"
echo "$CAPS_IDLE" | grep -q '"active_sandboxes":0' || { echo "FAIL: compute pool did not return to 0"; exit 1; }
echo "$STAT_R_IDLE" | grep -q "desktop_connected=1 " || { echo "FAIL: desktop disconnected"; exit 1; }
echo "$STAT_R_IDLE" | grep -q "compute_releases=1 " || { echo "FAIL: compute_releases != 1"; exit 1; }

echo ""
echo "================================================================================"
echo "  10 CONCURRENT COMPUTE TASKS + 2 DESKTOP TASKS PASSED 100% (0 LEAKS, 1 ATTACH)!"
echo "================================================================================"
