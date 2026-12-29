#!/usr/bin/env bash
# End-to-End Verification of the Clean "1 + 4" Dual-Lane Routing Model:
#   Default: Everything stays on Desktop Card A (lane=0) — zero static allowlist guesswork,
#            zero unnecessary Card B wakeups for lightweight python/scripts.
#   Rule 1:  Explicit gpu-run / XM2V_GPU_LANE=compute -> immediate Compute Card B (lane=1).
#   Rule 4:  Behavior-triggered self-learning after hitting Card A Layer-2 guardrails
#            (oversized dispatch reject OR sustained budget throttle), with two safety fuses:
#            Fuse A: GUI compositors (WindowServer, etc.) are NEVER learned or auto-switched.
#            Fuse B: Universal interpreters (real python3) are keyed by (exe + entry script),
#                    so learning heavy_train.py NEVER affects light_gui.py, and `python3 -c`
#                    inline code never pollutes the global python3 binary.
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

TMP="/var/tmp/t15-auto-lane-$$"
mkdir -p "$TMP/cache-a" "$TMP/poold-state" "$TMP/bin" "$TMP/scripts"
PIDS=()

cleanup() {
    for p in "${PIDS[@]:-}"; do
        kill -TERM "$p" 2>/dev/null || true
    done
    sleep 0.3
    for p in "${PIDS[@]:-}"; do
        kill -KILL "$p" 2>/dev/null || true
    done
    rm -rf "$TMP"
}
trap cleanup EXIT

unset XM2V_GPU_LANE XM2V_GPU XM2V_GPU_AUTO_LANE XM2V_COMPUTE_SOCK XM2V_REMOTE XM2V_CHAN
LOADER="${XM2V_TEST_LOADER:-/usr/lib64/libvulkan.so.1}"
ICD="${XM2V_TEST_ICD:-/usr/share/vulkan/icd.d/lvp_icd.x86_64.json}"
AIR="${XM2V_TEST_AIR:-/tmp/runtime_examples.metallib}"
export XM2V_AUTO_COMPUTE_FILE="$TMP/auto-compute.list"
rm -f "$XM2V_AUTO_COMPUTE_FILE"

cp "$DIR/t12-dual-lane" "$TMP/bin/WindowServer"
cp "$DIR/t12-dual-lane" "$TMP/bin/unknown_solver"
cp "$DIR/t12-dual-lane" "$TMP/bin/burst_trainer"
cp "$DIR/t12-dual-lane" "$TMP/bin/innocent_light"
chmod +x "$TMP/bin/"*
ln -sf "$DIR/libxnu_m2v_remote.so" "$TMP/bin/libxnu_m2v_remote.so"

# Real Python ctypes workload driver (runs inside real /usr/bin/python3!)
cat > "$TMP/scripts/py_worker_lib.py" << 'PYEOF'
import ctypes, os, sys

def run_workload(lib_path, loader, icd, air_path, elems, expect_lane):
    lib = ctypes.CDLL(lib_path)
    lib.xm2v_device_open.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p]
    lib.xm2v_device_open.restype = ctypes.c_void_p
    lib.xm2v_remote_lane.argtypes = []
    lib.xm2v_remote_lane.restype = ctypes.c_uint32
    lib.xm2v_last_error.argtypes = []
    lib.xm2v_last_error.restype = ctypes.c_char_p
    lib.xm2v_library_new_with_data.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t]
    lib.xm2v_library_new_with_data.restype = ctypes.c_void_p
    lib.xm2v_library_new_function.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.xm2v_library_new_function.restype = ctypes.c_void_p
    lib.xm2v_compute_pipeline_new.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
    lib.xm2v_compute_pipeline_new.restype = ctypes.c_void_p
    lib.xm2v_queue_new.argtypes = [ctypes.c_void_p]
    lib.xm2v_queue_new.restype = ctypes.c_void_p
    lib.xm2v_buffer_new.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_void_p]
    lib.xm2v_buffer_new.restype = ctypes.c_void_p
    lib.xm2v_buffer_contents.argtypes = [ctypes.c_void_p]
    lib.xm2v_buffer_contents.restype = ctypes.c_void_p
    lib.xm2v_command_buffer_new.argtypes = [ctypes.c_void_p]
    lib.xm2v_command_buffer_new.restype = ctypes.c_void_p
    lib.xm2v_compute_encoder_new.argtypes = [ctypes.c_void_p]
    lib.xm2v_compute_encoder_new.restype = ctypes.c_void_p
    lib.xm2v_compute_encoder_set_pipeline.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
    lib.xm2v_compute_encoder_set_buffer.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint32]
    lib.xm2v_compute_encoder_dispatch_threads.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_uint64, ctypes.c_uint64]
    lib.xm2v_compute_encoder_end.argtypes = [ctypes.c_void_p]
    lib.xm2v_command_buffer_commit.argtypes = [ctypes.c_void_p]
    lib.xm2v_command_buffer_wait_until_completed.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
    lib.xm2v_command_buffer_wait_until_completed.restype = ctypes.c_bool
    lib.xm2v_command_buffer_status.argtypes = [ctypes.c_void_p]
    lib.xm2v_command_buffer_status.restype = ctypes.c_uint32

    dev = lib.xm2v_device_open(loader.encode(), icd.encode(), b"")
    if not dev:
        print(f"py: device_open failed: {lib.xm2v_last_error().decode()}", file=sys.stderr)
        sys.exit(1)
    lane = lib.xm2v_remote_lane()
    print(f"py({os.path.basename(sys.argv[0])}): connected lane={lane} elems={elems}", flush=True)
    if lane != expect_lane:
        print(f"FAIL: expected lane={expect_lane} got lane={lane}", file=sys.stderr)
        sys.exit(2)

    air = open(air_path, "rb").read()
    mlib = lib.xm2v_library_new_with_data(dev, air, len(air))
    fn = lib.xm2v_library_new_function(mlib, b"scale_and_offset")
    pso = lib.xm2v_compute_pipeline_new(dev, fn)
    q = lib.xm2v_queue_new(dev)

    nbytes = elems * 4
    bin_b = lib.xm2v_buffer_new(dev, nbytes, 0, None)
    bout_b = lib.xm2v_buffer_new(dev, nbytes, 0, None)
    bsc_b = lib.xm2v_buffer_new(dev, 8, 0, None)
    sc = (ctypes.c_float * 2).from_address(lib.xm2v_buffer_contents(bsc_b))
    sc[0] = 2.0
    sc[1] = 1.0
    pin = (ctypes.c_float * 4).from_address(lib.xm2v_buffer_contents(bin_b))
    pin[0] = 3.0

    cb = lib.xm2v_command_buffer_new(q)
    ce = lib.xm2v_compute_encoder_new(cb)
    lib.xm2v_compute_encoder_set_pipeline(ce, pso)
    lib.xm2v_compute_encoder_set_buffer(ce, bin_b, 0, 0)
    lib.xm2v_compute_encoder_set_buffer(ce, bout_b, 0, 1)
    lib.xm2v_compute_encoder_set_buffer(ce, bsc_b, 0, 2)
    lib.xm2v_compute_encoder_dispatch_threads(ce, elems, 1, 1, 64, 1, 1)
    lib.xm2v_compute_encoder_end(ce)
    lib.xm2v_command_buffer_commit(cb)
    ok = lib.xm2v_command_buffer_wait_until_completed(cb, 5000)
    st = lib.xm2v_command_buffer_status(cb)
    if not ok or st != 4:
        print(f"py({os.path.basename(sys.argv[0])}): wait failed status={st} err={lib.xm2v_last_error().decode()}", flush=True)
        sys.exit(3)
    pout = (ctypes.c_float * 4).from_address(lib.xm2v_buffer_contents(bout_b))
    assert abs(pout[0] - 6.0) < 1e-4, f"bad output {pout[0]}"
    print(f"py({os.path.basename(sys.argv[0])}): PASS lane={lane} out[0]={pout[0]}", flush=True)
PYEOF

cat > "$TMP/scripts/light_gui.py" << PYEOF
import sys
sys.path.insert(0, "$TMP/scripts")
from py_worker_lib import run_workload
run_workload("$DIR/libxnu_m2v_remote.so", "$LOADER", "$ICD", "$AIR", 4096, int(sys.argv[1]))
PYEOF

cat > "$TMP/scripts/heavy_train.py" << PYEOF
import sys
sys.path.insert(0, "$TMP/scripts")
from py_worker_lib import run_workload
elems = int(sys.argv[2]) if len(sys.argv) > 2 else 131072
run_workload("$DIR/libxnu_m2v_remote.so", "$LOADER", "$ICD", "$AIR", elems, int(sys.argv[1]))
PYEOF

# Desktop Card A: Layer 2 guardrails enabled (budget=15ms/s, max-groups=512)
./xm2v-server 127.0.0.1:26700 "$LOADER" "$ICD" "$TMP/cache-a" \
    --single --sandbox-id 150 --mgmt-sock "$TMP/card-a.mgmt" \
    --vram-quota-mb 256 --compute-budget-ms 15 --max-compute-groups 512 \
    > "$TMP/server-a.log" 2>&1 &
PIDS+=($!)

./xm2v-poold --listen 127.0.0.1:26750 --bind-host 127.0.0.1 \
    --port-start 26800 --port-end 26850 \
    --worker-bin "$DIR/xm2v-server" --vulkan-loader "$LOADER" \
    --quic-lib "$DIR/libxm2v_quic.so" --icd "$ICD" \
    --state-dir "$TMP/poold-state" --transport quic \
    --gpus 1 --gpu-vram-mb 256 --pool compute \
    > "$TMP/poold.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do
    [ -S "$TMP/card-a.mgmt" ] && curl -sf http://127.0.0.1:26750/v1/capabilities >/dev/null 2>&1 && break
    sleep 0.1
done

./xm2v-relay 127.0.0.1 26700 --sandbox 150 \
    --chan "listen:$TMP/chan.sock" --ctrl "$TMP/relay.ctrl" \
    --compute-poold 127.0.0.1:26750 --compute-pool compute \
    --compute-vram-mb 128 --compute-sandbox 1000150 --compute-idle-sec 10 \
    > "$TMP/relay.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do [ -S "$TMP/chan.sock" ] && [ -S "$TMP/relay.ctrl" ] && break; sleep 0.1; done

./xm2v-guestd --chan "$TMP/chan.sock" \
    --sock "$TMP/guest.sock" --compute-sock "$TMP/guest.sock.compute" \
    > "$TMP/guestd.log" 2>&1 &
PIDS+=($!)

for i in $(seq 1 40); do [ -S "$TMP/guest.sock" ] && [ -S "$TMP/guest.sock.compute" ] && break; sleep 0.1; done

echo "=== [1/6] Zero-Guesswork Default: 'python3 light_gui.py' (NO gpu-run) stays on Card A & 0 Card B wakeup ==="
XM2V_GUEST_SOCK="$TMP/guest.sock" python3 "$TMP/scripts/light_gui.py" 0
RELAY_ST=$(./t12-dual-lane --ctrl "$TMP/relay.ctrl" lane-stats)
echo "Relay stats after light python3: $RELAY_ST"
echo "$RELAY_ST" | grep -q "compute_attaches=0" || { echo "FAIL: light python3 unnecessarily woke up Card B!"; exit 1; }

echo ""
echo "=== [2/6] Rule 1 (Explicit gpu-run): 'gpu-run python3 heavy_train.py' -> direct Compute Card B (lane=1) ==="
XM2V_GUEST_SOCK="$TMP/guest.sock" "$DIR/gpu-run" python3 "$TMP/scripts/heavy_train.py" 1
[ ! -f "$XM2V_AUTO_COMPUTE_FILE" ] || { echo "FAIL: explicit gpu-run should not write auto-learn file!"; exit 1; }

echo ""
echo "=== [3/6] Rule 4 Fuse B (Script-Granularity Self-Learning on real python3) ==="
echo "--- 3a. python3 heavy_train.py Run 1 (NO gpu-run) -> Card A rejects -> learns exe::heavy_train.py ---"
if XM2V_GUEST_SOCK="$TMP/guest.sock" python3 "$TMP/scripts/heavy_train.py" 0 >"$TMP/py_heavy_r1.log" 2>&1; then
    echo "FAIL: heavy_train.py Run 1 should have been rejected on Card A!"
    exit 1
fi
cat "$TMP/py_heavy_r1.log"
grep -Fq "::$(realpath "$TMP/scripts/heavy_train.py")" "$XM2V_AUTO_COMPUTE_FILE" || { echo "FAIL: script-scoped key not learned!"; cat "$XM2V_AUTO_COMPUTE_FILE" 2>/dev/null || true; exit 1; }
echo "Learned table: $(cat "$XM2V_AUTO_COMPUTE_FILE")"

echo "--- 3b. python3 heavy_train.py Run 2 (NO gpu-run) -> auto-routes to Card B (lane=1) PASS! ---"
XM2V_GUEST_SOCK="$TMP/guest.sock" python3 "$TMP/scripts/heavy_train.py" 1

echo "--- 3c. python3 light_gui.py (SAME python3 binary, NO gpu-run) -> STILL stays on Card A (lane=0)! ---"
XM2V_GUEST_SOCK="$TMP/guest.sock" python3 "$TMP/scripts/light_gui.py" 0

echo "--- 3d. python3 -Ic inline heavy code -> hits Card A guardrail, does NOT pollute learn table ---"
BEFORE_LINES=$(wc -l < "$XM2V_AUTO_COMPUTE_FILE")
if XM2V_GUEST_SOCK="$TMP/guest.sock" python3 -Ic "import sys; sys.path.insert(0, '$TMP/scripts'); from py_worker_lib import run_workload; run_workload('$DIR/libxnu_m2v_remote.so', '$LOADER', '$ICD', '$AIR', 131072, 0)" >"$TMP/py_inline.log" 2>&1; then
    echo "FAIL: inline heavy code should have been rejected on Card A!"
    exit 1
fi
cat "$TMP/py_inline.log"
grep -Fq "desktop GPU compute dispatch limit exceeded" "$TMP/py_inline.log" || { echo "FAIL: python3 -Ic did not actually hit Card A guardrail!"; exit 1; }
AFTER_LINES=$(wc -l < "$XM2V_AUTO_COMPUTE_FILE")
[ "$BEFORE_LINES" = "$AFTER_LINES" ] || { echo "FAIL: python3 -Ic polluted auto-compute.list!"; cat "$XM2V_AUTO_COMPUTE_FILE"; exit 1; }

echo ""
echo "=== [4/6] Rule 4 Native Binary Self-Learning (Oversized Reject + Sustained Throttle) ==="
if XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/unknown_solver" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --elements 131072 --rounds 1 >"$TMP/solver_r1.log" 2>&1; then
    echo "FAIL: unknown_solver Run 1 should have been rejected on Card A!"
    exit 1
fi
cat "$TMP/solver_r1.log"
grep -Fq "$TMP/bin/unknown_solver" "$XM2V_AUTO_COMPUTE_FILE" || { echo "FAIL: unknown_solver was not learned!"; exit 1; }
echo "--- Rerunning unknown_solver (NO gpu-run) -> auto Card B PASS! ---"
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/unknown_solver" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 1 --expect-remote-iosurface 0 --elements 131072 --rounds 3 --timing

echo "--- burst_trainer Run 1 (NO gpu-run) -> Card A throttled -> learns -> Run 2 auto Card B! ---"
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/burst_trainer" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --elements 32768 --rounds 80 --timing
grep -Fq "$TMP/bin/burst_trainer" "$XM2V_AUTO_COMPUTE_FILE" || { echo "FAIL: burst_trainer was not learned after throttle!"; exit 1; }
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/burst_trainer" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 1 --expect-remote-iosurface 0 --elements 32768 --rounds 20 --timing

echo ""
echo "=== [5/6] Rule 4 Fuse A (GUI Compositor Protection): WindowServer NEVER learns and NEVER auto-switches ==="
WS_BEFORE=$(wc -l < "$XM2V_AUTO_COMPUTE_FILE")
if XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/WindowServer" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --elements 131072 --rounds 1 >"$TMP/ws_heavy.log" 2>&1; then
    echo "FAIL: WindowServer oversized dispatch should have hit Card A cap!"
    exit 1
fi
grep -Fq "desktop GPU compute dispatch limit exceeded" "$TMP/ws_heavy.log" || { echo "FAIL: WindowServer did not hit Card A guardrail!"; cat "$TMP/ws_heavy.log"; exit 1; }
WS_AFTER=$(wc -l < "$XM2V_AUTO_COMPUTE_FILE")
[ "$WS_BEFORE" = "$WS_AFTER" ] || { echo "FAIL: WindowServer was written to auto-compute.list!"; cat "$XM2V_AUTO_COMPUTE_FILE"; exit 1; }
echo "$TMP/bin/WindowServer" >> "$XM2V_AUTO_COMPUTE_FILE"
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/WindowServer" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --expect-remote-iosurface 1 --elements 4096 --rounds 2 --timing

echo ""
echo "=== [6/6] Explicit Override: XM2V_GPU_LANE=desktop forces learned binary & script back to Card A ==="
XM2V_GPU_LANE=desktop XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/burst_trainer" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --expect-remote-iosurface 1 --elements 4096 --rounds 2 --timing
XM2V_GPU_LANE=desktop XM2V_GUEST_SOCK="$TMP/guest.sock" \
    python3 "$TMP/scripts/heavy_train.py" 0 4096

echo ""
echo "=== [7/8] P1-1 Regression (Per-Client Attribution): innocent light client alongside heavy burst is NOT mis-learned ==="
rm -f "$XM2V_AUTO_COMPUTE_FILE"
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/burst_trainer" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --elements 32768 --rounds 80 --timing >"$TMP/p1_heavy.log" 2>&1 &
HEAVY_PID=$!
sleep 0.15
XM2V_GUEST_SOCK="$TMP/guest.sock" \
    "$TMP/bin/innocent_light" "$LOADER" "$ICD" "$AIR" \
    --expect-lane 0 --elements 1024 --rounds 3 --timing | tee "$TMP/p1_light.log"
LIGHT_MS=$(sed -n 's/.*elapsed_ms=\([0-9.]*\).*/\1/p' "$TMP/p1_light.log")
python3 -c "assert float('${LIGHT_MS:-0}') >= 45.0, f'innocent_light did not hit >=2 global throttle backoffs ({LIGHT_MS}ms)'"
wait "$HEAVY_PID"
grep -Fq "$TMP/bin/burst_trainer" "$XM2V_AUTO_COMPUTE_FILE" || { echo "FAIL: burst_trainer should be learned!"; exit 1; }
if grep -Fq "$TMP/bin/innocent_light" "$XM2V_AUTO_COMPUTE_FILE"; then
    echo "FAIL: innocent_light was falsely learned due to heavy neighbor congestion!"
    cat "$XM2V_AUTO_COMPUTE_FILE"
    exit 1
fi
echo "Confirmed: burst_trainer learned, innocent_light NOT falsely learned!"

echo ""
echo "=== [8/8] P1-2 Regression (Relative Script + chdir Guard): chdir before dlopen NEVER learns decoy script ==="
mkdir -p "$TMP/dir_a" "$TMP/dir_b"
cat > "$TMP/dir_a/train.py" << PYEOF
import os, sys
os.chdir("$TMP/dir_b")
sys.path.insert(0, "$TMP/scripts")
from py_worker_lib import run_workload
run_workload("$DIR/libxnu_m2v_remote.so", "$LOADER", "$ICD", "$AIR", 131072, 0)
PYEOF
echo "# decoy" > "$TMP/dir_b/train.py"
BEFORE_CHDIR=$(wc -l < "$XM2V_AUTO_COMPUTE_FILE")
if (cd "$TMP/dir_a" && PWD="$TMP/dir_a" XM2V_GUEST_SOCK="$TMP/guest.sock" python3 train.py) >"$TMP/p1_chdir.log" 2>&1; then
    echo "FAIL: dir_a/train.py should have been rejected on Card A!"
    exit 1
fi
cat "$TMP/p1_chdir.log"
grep -Fq "desktop GPU compute dispatch limit exceeded" "$TMP/p1_chdir.log" || { echo "FAIL: chdir test did not hit Card A guardrail!"; exit 1; }
AFTER_CHDIR=$(wc -l < "$XM2V_AUTO_COMPUTE_FILE")
[ "$BEFORE_CHDIR" = "$AFTER_CHDIR" ] || { echo "FAIL: chdir relative script polluted learn table with decoy!"; cat "$XM2V_AUTO_COMPUTE_FILE"; exit 1; }
echo "Confirmed: chdir relative script refused to mis-learn decoy dir_b/train.py!"

echo ""
echo "================================================================================"
echo "  ALL 8 CLEAN '1 + 4' ROUTING, SAFETY FUSE & P1 REGRESSION CHECKS PASSED 100%!"
echo "================================================================================"
