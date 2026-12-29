# xnu-m2v-remote: multi-tenant remote GPU pool for hosted macOS

The hosted macOS draws on a GPU that is not in its machine: an arm64 host without one, and an x86_64 GPU node beside it.
The cut stays at the 166-function C interface between `XnuCpuMetal` and `metal2vulkan` (`xnu_m2v.h`), extended with
protocol **v8 (`M2V8`)** for multi-tenant remote GPU pooling:

```
 hosted macOS (arm64 host)                                       GPU pool node (x86_64 + NVIDIA GPU)
 -------------------------------------------------------         ---------------------------------------------------
 App / WindowServer -> XnuCpuMetal -> libxnu_m2v.dylib           xm2v-poold (HTTP API + PKI CA + Prometheus /metrics)
      |  (1) /dev/xnu-hostcall (legacy) OR                             | spawns & auto-heals 1 worker / sandbox
      |  (2) xm2v-guestd <-> /dev/xnuchan1 (event-driven)              v
      v                                                          xm2v-server (1 process / sandbox, v8 mux + quota)
 Linux host: xm2v-relay --- QUIC + TLS 1.3 mTLS (CN=sandbox-N) ------> libxnu_m2v.so (metal2vulkan + RO Base Cache)
      - Stream 0: high-priority control plane                          |-> VRAM IOSurface registry + SharedEvent
      - Streams 4,8,...: per-client Metal streams                      |-> VK_KHR_external_memory_fd -> CUDA/NVENC
                                                                       |-> on-demand JPEG/PNG /screenshot (0 NVENC)
```

## Architecture & Key Capabilities

### Phase 1: Single-Sandbox Multiplexing, VRAM IOSurface Sharing, Zero-Copy NVENC & RO Shader Cache
- **Single-sandbox worker (`mux.h`, `server.c`, `relay.c`)**: Protocol v8 (`XM2V_MUX_MAGIC = 0x3856324d`, 16-byte
  `xm2v_mux_hdr`) multiplexes all Metal clients of a macOS sandbox (WindowServer, Finder, Dock, Safari, apps) over
  one worker process and one Vulkan device, with per-client object tables, deterministic reverse teardown on disconnect,
  and a worker thread pool with non-blocking deferred close.
- **In-VRAM `IOSurface` & cross-client `MTLSharedEvent` (`surface_reg.{h,c}`, `XnuCpuMetalPlugin.mm`)**: Producers
  publish remote `IOSurface` backing textures (`OP_SURFACE_PUBLISH`); consumers import them directly in remote VRAM
  (`OP_SURFACE_IMPORT`) without pixel readback or re-upload. `MTLSharedEvent` handles can be exported/imported across
  clients inside the same sandbox. Runtime kill-switch: `CTRL_SET_MODE` (`XM2V_MODE_FORCE_READBACK`).
- **Zero-copy Vulkan → CUDA → NVENC H.264 & on-demand `/screenshot` (`export_ring.rs`, `nvenc_sink.{h,c}`,
  `screenshot.{h,c}`)**: Display frames call `OP_SURFACE_PRESENT` (48 B). When no viewer is attached, NVENC stays off
  (`0` encode cost) and `CTRL_SCREENSHOT_REQ` produces on-demand JPEG/PNG directly from VRAM. When a viewer attaches
  (`CTRL_STREAM_START`), a 3-slot `VK_KHR_external_memory_fd` + `VK_KHR_external_semaphore_fd` ExportRing feeds
  CUDA/NVENC (BT.709 VUI) with zero pixel readback and automatic lease/heartbeat/grace teardown.
- **Shared Read-Only Base `ShaderCache` (`0009-shader-cache-shared-ro-base.patch`)**: Set
  `XNU_CPU_METAL_CACHE_BASE_DIR=/path/to/base` and `XNU_CPU_METAL_CACHE_NO_EVICT=1` so all sandboxes read a shared
  pre-warmed base cache while writing misses to their own per-sandbox overlay without cross-process lock contention.

### Phase 2: Event-Driven `/dev/xnu-chan*` & QUIC/mTLS Multi-Stream Transport
- **Zero idle polling (`xm2v_guestd.c`, `relay.c --chan`)**: Replaces `/dev/xnu-hostcall` busy polling (~5,000 calls/s
  idle) with blocking `select(2)`/`poll(2)` over `/dev/xnuchan1` ↔ `/dev/xnu-chan1` (guest clients connect via
  `XM2V_GUEST_SOCK` or `XM2V_CHAN`).
- **RFC 9000 QUIC + TLS 1.3 mTLS (`quic/`, `xm2v_quic.h`, `quic_dl.h`)**: `libxm2v_quic.so` (`quic-go`) isolates
  Stream 0 Control from per-client bidirectional Metal streams (eliminating TCP head-of-line blocking) and enforces
  strict tenant identity (`CN=sandbox-<id>`).

### Phase 3: Multi-Tenant VRAM Quota, GPU Hang Circuit Breaker & Pool Control Plane
- **Per-sandbox VRAM hard quota (`quota.{h,c}`)**: Accounts buffers, textures, ExportRing slots, and shared surface
  references (no double-counting); rejects over-quota allocations with `"VRAM quota exceeded"`, supports live online
  resize (`CTRL_SET_QUOTA`), and returns to `0 B` on abrupt client disconnect.
- **GPU Hang circuit breaker (`server.c`)**: Bounded fence-wait watchdog exits cleanly with deterministic exit code
  `86` (`XM2V_EXIT_GPU_HANG`) when consecutive hangs hit `--hang-threshold`, triggering isolated single-sandbox respawn
  without impacting sibling sandboxes on the same GPU.
- **Out-of-band management socket & `xm2v-poold` (`pool/`)**: Workers expose `--mgmt-sock PATH` for concurrent control
  plane RPCs while rendering is active. `xm2v-poold` provides least-loaded multi-GPU scheduling, ephemeral ECDSA P-256
  PKI (with VPC IP SANs), transactional `/v1/leases/<id>/quota` resize, sole-owner process-group auto-heal supervision,
  and Prometheus `/metrics`.

## Build

On the Linux GPU node:

    # 1. Build metal2vulkan C bridge (with RO base shader cache + Vulkan export ring)
    cargo build --release --manifest-path ../xnu-cpu-metal/src/xnu-m2v-bridge/Cargo.toml

    # 2. Build remote pool components (add -DHAVE_NVENCODEAPI_H -I/path/to/ffnvcodec for real NVENC)
    ./build.sh quic
    ./build.sh poold
    ./build.sh server
    ./build.sh relay
    ./build.sh tests

On macOS (Apple Silicon) to update `XnuCpuMetal.bundle` and build `xm2v-guestd`:

    ./into-bundle.sh path/to/XnuCpuMetal.bundle
    clang -O2 -arch arm64 -arch arm64e -I. xm2v_guestd.c -o xm2v-guestd

## Quick Start (Multi-Tenant Pool Mode)

On the GPU node (`10.0.0.2`):

    ./xm2v-poold \
      --listen 0.0.0.0:19580 \
      --bind-host 10.0.0.2 \
      --port-start 19550 --port-end 19650 \
      --transport quic --gpus 1 --gpu-vram-mb 22000 \
      --worker-bin ./xm2v-server \
      --vulkan-loader /usr/lib/x86_64-linux-gnu/libvulkan.so.1 \
      --icd /etc/vulkan/icd.d/nvidia_icd.json \
      --quic-lib ./libxm2v_quic.so \
      --base-cache /var/lib/xm2v/base-cache \
      --state-dir /var/lib/xm2v/state

Acquire a sandbox lease (returns endpoint + short-lived `CN=sandbox-99` mTLS certs):

    curl -s -X POST http://10.0.0.2:19580/v1/leases \
      -H 'Content-Type: application/json' \
      -d '{"sandbox_id":99,"vram_quota_mb":2048}'

On the ARM64 macOS host (or inside Firecracker guest Linux):

    XM2V_QUIC_LIB=/lib/libxm2v_quic.so ./xm2v-relay 10.0.0.2 19550 \
      --sandbox 99 --transport quic \
      --ca /etc/xm2v/ca.crt --cert /etc/xm2v/client.crt --key /etc/xm2v/client.key \
      --sni xm2v-pool-worker

## Control Plane Endpoints (`xm2v-poold`)

- `GET  /v1/capabilities` — GPU inventory, transport mode, restart & hang recovery counters
- `POST /v1/leases` — acquire or fetch a sandbox lease (`{"sandbox_id": N, "vram_quota_mb": M}`)
- `GET  /v1/leases/{id}` / `DELETE /v1/leases/{id}` — inspect or release lease (clean process-group teardown)
- `GET  /v1/leases/{id}/stats` — live 192-byte worker telemetry (clients, VRAM, IOSurface hits, NVENC, shader cache)
- `POST /v1/leases/{id}/quota` — transactional online VRAM quota resize (`{"vram_quota_mb": M}`)
- `GET  /metrics` — Prometheus exposition format

## Measured Benchmarks (Real Hardware)

### 1. Real ARM64 macOS Desktop Head-to-Head (128C ARM64 Bare-Metal ↔ Same-AZ NVIDIA A10 24 GB)
Running the identical macOS desktop image (WindowServer, Finder, Dock, Safari, Calculator, System Settings, TextEdit;
24 active Metal clients):

| Metric | Upstream per-process TCP (`vm-1`) | Remote GPU Pool v8 (`vm-99`) | Delta |
| --- | --- | --- | --- |
| GPU worker processes / desktop | 23 processes | **1 process** | **-95.7% (23x)** |
| `nvidia-smi` VRAM / desktop | 4,292 MiB (6,412 MiB peak) | **674 MiB** (126.6 MiB live objects) | **-84.3% (6.4x)** |
| `IOSurface` VRAM zero-copy hits | 0 (readback + re-upload) | **29 hits** (0 pixel readback) | Zero readback |
| On-demand `/screenshot` (NVENC off) | Full-frame readback + SW encode | **1280×800 JPEG in 7.8 ms** (116 KB) | 0 idle encode |
| Live desktop zero-copy NVENC | CPU SW encode | **`backend=2`, `external_ok=1`**, 28/30 frames | Direct VRAM→NVENC |
| Live online quota resize | Unsupported | **2048 → 1024 MiB** across 24 active apps | 0 interruption |

### 2. Real NVIDIA A10 Stress & Density Benchmarks (`t4`–`t11`, ASan/UBSan + Go `-race`)
- **Zero-copy NVENC E2E (`t8-nvenc-e2e`)**: `58.6 enc fps` @ 1280×800, `wire_rx = 0 B`, H.264 High `yuv420p`
  `PSNR = 43.36 dB` (BT.709 VUI), VRAM returns to `0 MiB` on `CTRL_STREAM_STOP`.
- **16-worker mixed stress**: 8× NVENC 1280×800@60fps (**461.8 agg fps**) + 4× 64-client compute mux + 4× present/cache
  simultaneously (**16/16 PASS**); 32× idle workers occupy **4,979 MiB** (**155.6 MiB/sandbox**).
- **QUIC/mTLS HOL elimination (`t9-quic-hol`)**: Under `194 MiB` bulk stream saturation, Stream 0 Control stays at
  **`p50 = 0.75 ms`, `p99 = 1.70 ms`**.
- **Event-driven `/dev/xnu-chan` (`t10-chan-e2e`)**: `0` channel reads, `0` writes, `0` loop wakeups over a 1.4 s idle
  window (down from ~5,000 hostcalls/s).
- **Multi-tenant isolation (`t11-quota-hang`, `pool_test.go -race`)**: Over-quota rejection, abrupt-close `0 B` leak,
  exit-`86` hang circuit breaker with isolated single-sandbox respawn (preserving resized quota while sibling sandbox
  PID stays unchanged).

## Tests

- `./build.sh server-asan && ./build.sh tests`: builds `t4-mux` (64-client mux), `t5-surface` (VRAM IOSurface +
  SharedEvent), `t6-present-cache` (viewer lease/screenshot/RO cache), `t7-client-direct`, `t8-nvenc-e2e`,
  `t9-quic-hol`, `t10-chan-e2e`, `t11-quota-hang`.
- `(cd quic && go test -v -race -count=10 ./...)`: mTLS rejection, Stream 0 isolation, chunked multi-stream reassembly.
- `(cd pool && XM2V_TEST_WORKER_BIN=... XM2V_TEST_ICD=... go test -v -race ./...)`: multi-GPU scheduling, live QUIC
  render + concurrent `/stats` + transactional `/quota` + exit-`86` auto-heal + Prometheus `/metrics`.

## Dual-Lane Desktop/Compute Split, Layer-2 QoS & `1 + 4` Routing

To isolate heavy compute workloads from high-density 60fps desktop sandboxes without splitting CPU hosts:

- **Lane 0 (Desktop, Card A)**: Default lane for `WindowServer`, GUI apps, and lightweight scripts (`remote_iosurface=1`). Protected by Layer-2 same-card guardrails (`--compute-budget-ms`, `--max-compute-groups`, `ready_hi`/`ready_lo` worker queues, per-client 1s compute attribution).
- **Lane 1 (Compute, Card B)**: Lazy-attached dedicated physical compute GPU over QUIC/mTLS (`--compute-poold`, `--compute-pool compute`, `--compute-idle-sec`). Cross-card `IOSurface` zero-copy is disabled (`remote_iosurface=0`) so windowed apps fall back cleanly to shared-memory sync without black screens, while pure compute buffers stay 100% in Card B VRAM.
- **`1 + 4` Zero-Guesswork Routing**:
  1. **Default**: All unprefixed commands stay on Desktop Card A (0 unnecessary Card B wakeups).
  2. **Rule 1 (`gpu-run <cmd>` / `XM2V_GPU_LANE=compute`)**: Explicit primary path; fails honestly if the compute lane is unavailable (never silently falls back to Card A).
  3. **Rule 4 (Guardrail Self-Learning)**: Only when a workload hits Card A's Layer-2 dispatch cap or exceeds 100% of its own per-client 1s compute budget twice within 2s does the client persist its identity (with GUI compositor deny-list and script-scoped interpreter keys, fail-closed on inline `-c` or `chdir`).

### Dual-Physical NVIDIA A10 Benchmark (Card A host ↔ Card B host over VPC QUIC/mTLS)
- **Zero-wakeup default**: Unprefixed lightweight `python3` stays on Card A (`1.90 ms/round`); Card B stays `0 procs / 0 MiB / 0 attaches`.
- **10× 1M-element concurrent burst + 2 desktop clients**: `10/10 PASS` (300 dispatches = 314.5M elements, 20,118 mux frames, `Peak Concurrent Active=10`, `1` lazy attach, `0` live-object leaks); Card B `nvidia-smi` traced **`0 MiB → 607 MiB (11% GPU) → 0 MiB / 0 procs`** on idle auto-release.
- **`1 + 4` auto-upgrade**: 250-round heavy compute dropped from **`8,071.5 ms` (`32.29 ms/round`, Card A throttled)** to **`401.2 ms` (`1.60 ms/round`, Card B unthrottled — 20.1× faster)** with zero false learning on concurrent light clients or `WindowServer`.
- **Additional dual-lane tests**: `./t12_dual_lane_e2e.sh`, `./t13_full_story_demo.sh`, `./t14_10tasks_concurrent.sh`, `./t15_auto_lane_e2e.sh` (verified on both normal and `xm2v-server-asan` ASan/UBSan builds).
