// SPDX-License-Identifier: GPL-2.0-or-later
// Phase 1 v8 multiplexing frame & sandbox control-plane protocol.
// Shared between xm2v-relay, xm2v-worker (server), client.c (direct mode), and test harnesses.
#ifndef XM2V_MUX_H
#define XM2V_MUX_H

#include <stdint.h>

#define XM2V_MUX_MAGIC 0x3856324du /* "M2V8" */

/* Negotiated capability bitmask (xr_hello.caps & OP_xm2v_device_open reply) */
#define XM2V_CAP_MUX                  (1ull << 0)
#define XM2V_CAP_REMOTE_IOSURFACE     (1ull << 1)
#define XM2V_CAP_REMOTE_PRESENT       (1ull << 2)
#define XM2V_CAP_SHARED_EVENT_XPROC   (1ull << 3)
#define XM2V_CAP_ON_DEMAND_SCREENSHOT (1ull << 4)
#define XM2V_CAP_NVENC_ZERO_COPY      (1ull << 5)

#define XM2V_HELLO_FLAG_DIRECT_SINGLE (1u << 0)

/* Bidirectional connection prelude (48 bytes) */
struct xr_hello {
    uint32_t magic;       /* XM2V_MUX_MAGIC */
    uint32_t version;     /* XR_VERSION (8) */
    uint64_t caps;        /* requested / acknowledged capability bits */
    uint64_t sandbox_id;  /* unique sandbox identifier (0 for direct unit tests) */
    uint32_t max_clients; /* max concurrent client_ids (default 1024) */
    uint32_t flags;       /* XM2V_HELLO_FLAG_* */
    uint64_t reserved[2];
};

enum xm2v_mux_type {
    MUX_DATA  = 1, /* stream slice of xr_hdr / xr_ans bytes for client_id */
    MUX_OPEN  = 2, /* new macOS process client_id (len = 0) */
    MUX_CLOSE = 3, /* macOS process client_id closed; release its objects (len = 0) */
    MUX_CTRL  = 4, /* client_id == 0: sandbox-level control request / response */
};

/* 16-byte multiplexing frame header */
struct xm2v_mux_hdr {
    uint32_t client_id;  /* 0 = control plane; 1..MAX_CLIENTS-1 = Metal clients */
    uint32_t type_flags; /* low 8 bits = enum xm2v_mux_type */
    uint64_t len;        /* payload bytes following this header */
};

#define XM2V_MUX_TYPE(tf) ((tf) & 0xffu)

/* Control-plane opcodes (carried inside MUX_CTRL frames, client_id == 0) */
enum xm2v_ctrl_op {
    CTRL_STREAM_START     = 1,
    CTRL_STREAM_HEARTBEAT = 2,
    CTRL_STREAM_STOP      = 3,
    CTRL_STREAM_IDR       = 4,
    CTRL_SCREENSHOT_REQ   = 5,
    CTRL_SET_MODE         = 6,
    CTRL_STATS_REQ        = 7,
    CTRL_SET_QUOTA        = 8,
    CTRL_INJECT_HANG      = 9,
};

#define XM2V_EXIT_GPU_HANG 86 /* Deterministic exit code when GPU Hang circuit breaker trips */

struct xm2v_ctrl_hdr {
    uint32_t op;
    uint32_t pad;
    uint64_t req_id;
    uint64_t len;
};

struct xm2v_ctrl_ans {
    uint64_t req_id;
    int32_t  status; /* 0 = OK, negative errno on error */
    uint32_t flags;
    uint64_t len;
};

enum xm2v_stream_sink_mode {
    XM2V_SINK_AUTO    = 0, /* NVENC+CUDA if available, else MOCK_RING */
    XM2V_SINK_MOCK    = 1, /* Vulkan Export Ring + CPU CRC verification (Tier 1) */
    XM2V_SINK_UNIX_FD = 2, /* H.264 Annex-B frames over Unix socket endpoint */
    XM2V_SINK_UDP_RTP = 3, /* H.264 frames over UDP endpoint */
};

enum xm2v_stream_state {
    XM2V_STREAM_IDLE      = 0,
    XM2V_STREAM_STREAMING = 1,
    XM2V_STREAM_GRACE     = 2,
};

enum xm2v_stream_backend {
    XM2V_BACKEND_NONE      = 0,
    XM2V_BACKEND_MOCK_RING = 1,
    XM2V_BACKEND_NVENC     = 2,
};

struct xm2v_ctrl_stream_start {
    uint32_t codec;        /* 1 = H.264 */
    uint32_t fps;          /* target fps (default 60) */
    uint32_t kbps;         /* target bitrate in kbps (default 8000) */
    uint32_t max_w;        /* 0 = match presented texture width */
    uint32_t max_h;        /* 0 = match presented texture height */
    uint32_t lease_ttl_ms; /* viewer lease TTL (default 15000 ms) */
    uint32_t sink_mode;    /* enum xm2v_stream_sink_mode */
    uint32_t flags;
    char     endpoint[128];
};

struct xm2v_ctrl_stream_start_ans {
    uint64_t session_id;
    uint32_t actual_w;
    uint32_t actual_h;
    uint32_t backend;     /* enum xm2v_stream_backend */
    uint32_t external_ok; /* 1 if VK_KHR_external_memory_fd active */
};

struct xm2v_ctrl_stream_hb {
    uint64_t session_id;
    uint32_t lease_ttl_ms;
    uint32_t pad;
};

struct xm2v_ctrl_stream_hb_ans {
    uint32_t stream_state;
    uint32_t nvenc_active;
    uint64_t encoded_frames;
};

struct xm2v_ctrl_stream_stop {
    uint64_t session_id;
    uint32_t grace_ms; /* 0 = immediate stop; >0 = grace period ms */
    uint32_t reason;
};

enum xm2v_screenshot_fmt {
    XM2V_IMG_JPEG = 1,
    XM2V_IMG_PNG  = 2,
};

struct xm2v_ctrl_screenshot_req {
    uint32_t format;  /* enum xm2v_screenshot_fmt */
    uint32_t quality; /* JPEG quality 1..100 (default 85) */
    uint32_t max_w;   /* 0 = original width */
    uint32_t max_h;   /* 0 = original height */
};

struct xm2v_ctrl_screenshot_ans {
    uint32_t width;
    uint32_t height;
    uint32_t format;
    uint32_t pad;
    uint64_t img_bytes; /* compressed JPEG/PNG bytes immediately follow */
};

#define XM2V_MODE_FORCE_READBACK        (1ull << 0)
#define XM2V_MODE_ZERO_READBACK_SURFACE (1ull << 1)

struct xm2v_ctrl_set_mode {
    uint64_t flags;
};

struct xm2v_ctrl_set_quota {
    uint64_t vram_quota_bytes; /* 0 = unlimited */
};

struct xm2v_ctrl_inject_hang {
    uint32_t count;
    uint32_t pad;
};

struct xm2v_ctrl_stats {
    uint64_t sandbox_id;
    uint32_t active_clients;
    uint32_t total_clients_opened;
    uint64_t live_objects;
    uint64_t surface_reg_entries;
    uint64_t surface_import_hits;
    uint64_t surface_import_misses;
    uint64_t presented_frames;
    uint64_t encoded_frames;
    uint64_t screenshots_served;
    uint32_t stream_state;
    uint32_t nvenc_active;
    uint32_t export_ring_allocated;
    uint32_t mode_flags;
    uint64_t shader_hits;
    uint64_t shader_misses;
    uint64_t shader_writes;
    uint64_t shader_evictions;
    uint64_t shader_driver_loads;
    uint64_t last_frame_crc;
    uint64_t shared_events_active;
    /* Phase 3: per-sandbox VRAM quota & GPU Hang circuit breaker telemetry */
    uint64_t vram_used_bytes;
    uint64_t vram_quota_bytes;
    uint64_t vram_peak_bytes;
    uint64_t vram_quota_rejects;
    uint64_t hang_trips;
    uint32_t circuit_tripped;
    uint32_t pad_p3;
};

#endif /* XM2V_MUX_H */
