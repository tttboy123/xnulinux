// SPDX-License-Identifier: GPL-2.0-or-later
// xm2v-server / xm2v-worker (v8): single-sandbox merged Metal->Vulkan worker process.
// One worker process per macOS sandbox (1 shared Xm2vDevice / VkDevice), multiplexing up to 1024
// macOS Metal clients (by client_id) with per-client typed handle isolation, ordered reverse-dep
// teardown on MUX_CLOSE, VRAM IOSurface registry, cross-client SharedEvents, lazy NVENC/ExportRing
// with viewer lease/heartbeat, and on-demand JPEG/PNG /screenshot.
//
// usage: xm2v-server [ADDRESS:]PORT LOADER ICD_JSON [CACHE_DIR] [--single]
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "xnu_m2v.h"
#include "xnu_m2v_server.h"
#include "proto.h"
#include "surface_reg.h"
#include "quota.h"
#include "nvenc_sink.h"
#include "screenshot.h"
#include "quic_dl.h"

#define MAX_CLIENTS 1024
enum { SV_MAX_ID = 1 << 24 };

struct sbuf {
    Xm2vBuffer *buf;
    uint8_t *mem;
    uint64_t len, opts, *hash;
    uint64_t vram_bytes;
    int refs;
    bool released;
};
struct sarg { uint64_t buf_id, base; };

struct sv_msg {
    bool is_close;
    struct xr_hdr hdr;
    uint8_t *payload;
    struct sv_msg *next;
};

struct sv_client {
    uint32_t client_id;
    uint64_t instance_id;
    bool closing;

    /* Per-client isolated handle table (only touched by this client's serial worker slot) */
    void **obj;
    uint8_t *obj_kind;
    uint8_t *obj_flags; /* per-object CB flags: CB_FLAG_COMPUTE | CB_FLAG_REJECTED | CB_FLAG_TIMED */
    uint64_t *obj_aux;  /* for ComputeEncoder: owning cb_id; for CommandBuffer: submit_ns */
    struct sbuf **sbufs;
    struct sarg *sargs;
    size_t nobj;
    char last_err[512];

    /* Per-client buffers for OP_GET_BYTES_CHANGED (thread-safe, no process globals) */
    uint8_t *gb_px, *gb_out;
    uint64_t gb_cap;

    /* Per-client stream reassembly (only touched by net_rx main loop) */
    struct xr_hdr cur_hdr;
    bool have_hdr;
    uint8_t hdr_buf[sizeof(struct xr_hdr)];
    size_t hdr_have;
    uint8_t *reasm_buf;
    size_t reasm_cap, reasm_have;

    /* Per-client locks for buffer readback & inflight wait_threads */
    pthread_mutex_t buf_mu;
    pthread_mutex_t wait_mu;
    int inflight_waits;
    bool destroy_on_last_wait;

    /* Layer 2: per-client workload priority & compute QoS tracking */
    _Atomic bool is_desktop_hi;   /* promoted atomically on present/surface/render ops */
    pthread_mutex_t qos_mu;
    uint64_t comp_bucket_us[10];  /* per-client 1s sliding window (10 x 100ms buckets) */
    uint64_t comp_bucket_tick[10];
    uint32_t self_throttle_hits;  /* throttle hits attributed strictly to THIS client's own budget overrun */
    uint64_t last_self_thr_tick;  /* 100ms tick of last self-attributed throttle (expires after 2s) */

    /* Per-client FIFO queue for worker thread pool (guarded by pool_mu) */
    struct sv_msg *q_head, *q_tail;
    bool in_pool;
    struct sv_client *ready_next;
};

struct sv_parse {
    uint8_t *end;
    bool bad;
};

static int net_fd = -1;
static int g_tcp_ls = -1;
static bool net_closed = false;
static bool g_use_quic = false;
static struct xm2v_quic_api g_qapi;
static xm2v_qconn_t g_qconn = 0;
static const char *loader, *icd, *cache = "/tmp/m2v-cache";
static Xm2vDevice *g_dev = NULL;
static uint64_t g_sandbox_id = 0;
static uint64_t g_worker_caps = XM2V_CAP_MUX | XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT |
                                XM2V_CAP_SHARED_EVENT_XPROC | XM2V_CAP_ON_DEMAND_SCREENSHOT | XM2V_CAP_NVENC_ZERO_COPY;
static _Atomic uint64_t g_mode_flags = XM2V_MODE_ZERO_READBACK_SURFACE;
static _Atomic uint64_t g_live_objects = 0;
static _Atomic uint64_t g_presented_frames = 0;
static _Atomic uint64_t g_screenshots_served = 0;
static _Atomic uint32_t g_active_clients = 0;
static _Atomic uint32_t g_total_clients_opened = 0;
static _Atomic uint64_t g_next_client_instance = 0;
static _Atomic unsigned long st_msgs = 0, st_bytes = 0, st_answers = 0, st_fail = 0;
static bool stats_on = false;

/* Phase 3: GPU Hang / Fence timeout circuit breaker & out-of-band management Unix socket */
static uint64_t g_hang_timeout_ms = 5000;
static uint32_t g_hang_threshold = 3;
static bool g_enable_test_hooks = false;
static const char *g_mgmt_sock_path = NULL;
static int g_mgmt_ls = -1;
static pthread_t g_mgmt_th;
static bool g_mgmt_started = false;
static _Atomic uint64_t g_hang_trips = 0;
static _Atomic uint32_t g_hang_consecutive = 0;
static _Atomic bool g_circuit_tripped = false;

static void *hard_exit_watchdog(void *unused) {
    (void)unused;
    usleep(500000); /* 500ms grace for orderly cleanup, then guaranteed exit 86 even if driver wedged */
    _exit(XM2V_EXIT_GPU_HANG);
    return NULL;
}

static void record_gpu_hang_event(const char *reason) {
    uint64_t trips = atomic_fetch_add(&g_hang_trips, 1) + 1;
    uint32_t consec = atomic_fetch_add(&g_hang_consecutive, 1) + 1;
    fprintf(stderr, "[%d] GPU hang event #%llu (consecutive=%u/%u): %s\n",
            getpid(), (unsigned long long)trips, consec, g_hang_threshold, reason ? reason : "timeout");
    if (g_hang_threshold > 0 && consec >= g_hang_threshold) {
        if (!atomic_exchange(&g_circuit_tripped, true)) {
            fprintf(stderr, "[%d] [CIRCUIT-BREAKER] sandbox %llu tripped after %u GPU hangs; exiting %d for isolated respawn\n",
                    getpid(), (unsigned long long)g_sandbox_id, consec, XM2V_EXIT_GPU_HANG);
            pthread_t wt;
            if (pthread_create(&wt, NULL, hard_exit_watchdog, NULL) == 0) pthread_detach(wt);
            if (g_use_quic && g_qconn) g_qapi.close(g_qconn);
            if (net_fd >= 0) shutdown(net_fd, SHUT_RDWR);
            if (g_tcp_ls >= 0) shutdown(g_tcp_ls, SHUT_RDWR);
        }
    }
}

static pthread_mutex_t tx_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t pool_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  pool_cv = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t destroy_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  destroy_cv = PTHREAD_COND_INITIALIZER;
static int g_pending_destroys = 0;
#define CB_FLAG_COMPUTE  (1u << 0)
#define CB_FLAG_REJECTED (1u << 1)
#define CB_FLAG_TIMED    (1u << 2)

static struct sv_client *ready_hi_head = NULL, *ready_hi_tail = NULL;
static struct sv_client *ready_lo_head = NULL, *ready_lo_tail = NULL;
static int g_worker_nthreads = 4;
static _Atomic int g_compute_throttlers = 0;
static bool pool_shutdown = false;

static struct sv_client *clients[MAX_CLIENTS];

static bool zero_readback_surface_enabled(void) {
    uint64_t mf = atomic_load(&g_mode_flags);
    return !(mf & XM2V_MODE_FORCE_READBACK) && (mf & XM2V_MODE_ZERO_READBACK_SURFACE);
}

static uint64_t effective_worker_caps(void) {
    uint64_t caps = g_worker_caps;
    uint64_t mf = atomic_load(&g_mode_flags);
    if (mf & XM2V_MODE_FORCE_READBACK) {
        caps &= ~(XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT);
    } else if (!(mf & XM2V_MODE_ZERO_READBACK_SURFACE)) {
        caps &= ~XM2V_CAP_REMOTE_IOSURFACE;
    }
    return caps;
}

/* ---- Wire I/O helpers ---- */

static bool rd_all(int fd, void *buf, size_t n) {
    uint8_t *p = buf;
    while (n) {
        ssize_t r = recv(fd, p, n, 0);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return false;
        p += r; n -= (size_t)r;
        atomic_fetch_add(&st_bytes, (unsigned long)r);
    }
    return true;
}

static bool send_raw_locked(const void *buf, size_t left) {
    const uint8_t *p = buf;
    while (left) {
        ssize_t w = send(net_fd, p, left, MSG_NOSIGNAL);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) { net_closed = true; return false; }
        p += w; left -= (size_t)w;
    }
    return true;
}

#define SV_MUX_DATA_CHUNK (4u << 20) /* keep every MUX_DATA frame <= 4 MiB (safe for 8K readbacks) */

static bool sv_send_mux(uint32_t client_id, uint32_t mtype, const void *a, size_t an, const void *b, size_t bn, const void *c, size_t cn) {
    if (g_use_quic) {
        if (!g_qconn) return false;
        /* Per-stream mutex inside libxm2v_quic: Stream 0 Control never waits behind bulk client streams! */
        return g_qapi.send_frame(g_qconn, client_id, mtype, a, an, b, bn, c, cn) == 0;
    }

    size_t total = an + bn + cn;
    pthread_mutex_lock(&tx_mu);
    if (net_closed || net_fd < 0) { pthread_mutex_unlock(&tx_mu); return false; }

    if (mtype != MUX_DATA || total <= SV_MUX_DATA_CHUNK) {
        struct xm2v_mux_hdr mh = { .client_id = client_id, .type_flags = mtype, .len = (uint64_t)total };
        bool ok = send_raw_locked(&mh, sizeof mh) &&
                  (!an || send_raw_locked(a, an)) &&
                  (!bn || send_raw_locked(b, bn)) &&
                  (!cn || send_raw_locked(c, cn));
        pthread_mutex_unlock(&tx_mu);
        return ok;
    }

    /* Chunk large MUX_DATA payloads while holding tx_mu so one xr_ans is never interleaved. */
    const uint8_t *segs[3] = { a, b, c };
    size_t lens[3] = { an, bn, cn };
    int si = 0;
    size_t soff = 0;
    size_t rem = total;
    bool ok = true;
    while (rem > 0 && ok) {
        size_t chunk = rem > SV_MUX_DATA_CHUNK ? SV_MUX_DATA_CHUNK : rem;
        struct xm2v_mux_hdr mh = { .client_id = client_id, .type_flags = mtype, .len = (uint64_t)chunk };
        if (!send_raw_locked(&mh, sizeof mh)) { ok = false; break; }
        size_t cleft = chunk;
        while (cleft > 0 && si < 3) {
            size_t avail = lens[si] - soff;
            if (avail == 0) { si++; soff = 0; continue; }
            size_t take = avail < cleft ? avail : cleft;
            if (!send_raw_locked(segs[si] + soff, take)) { ok = false; break; }
            soff += take;
            cleft -= take;
        }
        rem -= chunk;
    }
    pthread_mutex_unlock(&tx_mu);
    return ok;
}

static void answer2(struct sv_client *cl, uint64_t req, const void *a, uint64_t an, const void *b, uint64_t bn) {
    struct xr_ans h = { req, an + bn };
    sv_send_mux(cl->client_id, MUX_DATA, &h, sizeof h, a, (size_t)an, b, (size_t)bn);
    atomic_fetch_add(&st_answers, 1);
}
static void sv_answer(struct sv_client *cl, uint64_t req, const void *p, uint64_t n) { answer2(cl, req, p, n, NULL, 0); }
static void sv_answer_u64(struct sv_client *cl, uint64_t req, uint64_t v) { sv_answer(cl, req, &v, 8); }

/* ---- Reentrant message parser ---- */

static uint8_t sv_zero[4096];
static uint64_t sv_left(struct sv_parse *P, uint8_t *m) { return (uint64_t)(P->end - m); }
static void *sv_blob(struct sv_parse *P, uint8_t **m, uint64_t n) {
    uint64_t padded = (n + 7) & ~7ull;
    if (n > sv_left(P, *m)) { P->bad = true; return n <= sizeof sv_zero ? sv_zero : NULL; }
    void *p = *m; *m += padded <= sv_left(P, *m) ? padded : n; return p;
}
static uint64_t sv_u64(struct sv_parse *P, uint8_t **m) {
    uint64_t v = 0;
    if (sv_left(P, *m) < 8) { P->bad = true; return 0; }
    memcpy(&v, *m, 8); *m += 8; return v;
}
static double sv_f64(struct sv_parse *P, uint8_t **m) {
    double v = 0;
    if (sv_left(P, *m) < 8) { P->bad = true; return 0; }
    memcpy(&v, *m, 8); *m += 8; return v;
}
static const char *sv_str(struct sv_parse *P, uint8_t **m) {
    uint64_t n = sv_u64(P, m);
    if (n == ~0ull || P->bad) return NULL;
    if (!n || n > sv_left(P, *m) || (*m)[n - 1]) { P->bad = true; return ""; }
    return sv_blob(P, m, n);
}
static uint64_t sv_count(struct sv_parse *P, uint8_t **m, uint64_t each) {
    uint64_t n = sv_u64(P, m);
    if (n > sv_left(P, *m) / each) { P->bad = true; return 0; }
    return n;
}

/* ---- Per-client object table (with typed tracking & texture refcounting) ---- */

static void *sv_obj(struct sv_client *cl, uint64_t id) {
    return (id < cl->nobj) ? cl->obj[id] : NULL;
}
static struct sv_tex_ref *sv_tex_ref_get(struct sv_client *cl, uint64_t id) {
    return (id < cl->nobj && cl->obj_kind[id] == K_Xm2vTexture) ? (struct sv_tex_ref *)cl->obj[id] : NULL;
}
static Xm2vTexture *sv_tex(struct sv_client *cl, uint64_t id) {
    struct sv_tex_ref *r = sv_tex_ref_get(cl, id);
    return r ? r->tex : NULL;
}

static bool sv_grow(struct sv_client *cl, uint64_t id) {
    if (id >= SV_MAX_ID) return false;
    if (id < cl->nobj) return true;
    size_t n = cl->nobj ? cl->nobj : 512;
    while (n <= id) n *= 2;
    /* Allocate all 6 arrays transactionally so partial OOM never leaves dangling pointers */
    void **no = calloc(n, sizeof *no);
    uint8_t *nk = calloc(n, sizeof *nk);
    uint8_t *nf = calloc(n, sizeof *nf);
    uint64_t *nx = calloc(n, sizeof *nx);
    struct sbuf **nb = calloc(n, sizeof *nb);
    struct sarg *na = calloc(n, sizeof *na);
    if (!no || !nk || !nf || !nx || !nb || !na) {
        free(no); free(nk); free(nf); free(nx); free(nb); free(na);
        return false;
    }
    if (cl->nobj) {
        memcpy(no, cl->obj, cl->nobj * sizeof *no);
        memcpy(nk, cl->obj_kind, cl->nobj * sizeof *nk);
        memcpy(nf, cl->obj_flags, cl->nobj * sizeof *nf);
        memcpy(nx, cl->obj_aux, cl->nobj * sizeof *nx);
        memcpy(nb, cl->sbufs, cl->nobj * sizeof *nb);
        memcpy(na, cl->sargs, cl->nobj * sizeof *na);
    }
    free(cl->obj); free(cl->obj_kind); free(cl->obj_flags); free(cl->obj_aux); free(cl->sbufs); free(cl->sargs);
    cl->obj = no; cl->obj_kind = nk; cl->obj_flags = nf; cl->obj_aux = nx; cl->sbufs = nb; cl->sargs = na; cl->nobj = n;
    return true;
}

static void sv_set(struct sv_client *cl, uint64_t id, void *p, uint8_t kind) {
    if (!sv_grow(cl, id)) return;
    bool had = (cl->obj[id] != NULL && cl->obj_kind[id] != K_Xm2vDevice);
    bool has = (p != NULL && kind != K_Xm2vDevice);
    if (had && !has) atomic_fetch_sub(&g_live_objects, 1);
    else if (!had && has) atomic_fetch_add(&g_live_objects, 1);
    cl->obj[id] = p;
    cl->obj_kind[id] = p ? kind : K_NONE;
    cl->obj_flags[id] = 0;
    cl->obj_aux[id] = 0;
}

static void sv_set_tex_ref(struct sv_client *cl, uint64_t id, struct sv_tex_ref *r) {
    sv_set(cl, id, r, r ? K_Xm2vTexture : K_NONE);
}

static void sv_set_tex_accounted(struct sv_client *cl, uint64_t id, Xm2vTexture *t, uint64_t vram_bytes) {
    if (!t) {
        if (vram_bytes) vram_quota_free(vram_bytes);
        sv_set(cl, id, NULL, K_NONE);
        return;
    }
    if (!sv_grow(cl, id)) {
        xm2v_texture_release(t);
        if (vram_bytes) vram_quota_free(vram_bytes);
        return;
    }
    struct sv_tex_ref *r = sv_tex_ref_new(t, 0, 0, 0);
    if (!r) {
        xm2v_texture_release(t);
        if (vram_bytes) vram_quota_free(vram_bytes);
        sv_set(cl, id, NULL, K_NONE);
        return;
    }
    r->vram_bytes = vram_bytes;
    sv_set_tex_ref(cl, id, r);
}

static void sv_set_tex(struct sv_client *cl, uint64_t id, Xm2vTexture *t) {
    sv_set_tex_accounted(cl, id, t, 0);
}

static void sv_clear(struct sv_client *cl, uint64_t id) {
    if (id < cl->nobj) sv_set(cl, id, NULL, K_NONE);
}

static void sv_record_err(struct sv_client *cl, const char *e) {
    if (e && e[0]) snprintf(cl->last_err, sizeof cl->last_err, "%s", e);
}
static void sv_fail(struct sv_client *cl, uint32_t op) {
    const char *e = xm2v_last_error();
    sv_record_err(cl, e);
    if (atomic_fetch_add(&st_fail, 1) < 200)
        fprintf(stderr, "[%d c=%u] %s failed: %s\n", getpid(), cl->client_id, op < OP_COUNT ? op_names[op] : "?", e ? e : "?");
}
static void sv_short(struct sv_client *cl, uint32_t op) {
    sv_record_err(cl, "short message");
    if (atomic_fetch_add(&st_fail, 1) < 200)
        fprintf(stderr, "[%d c=%u] %s: short message\n", getpid(), cl->client_id, op < OP_COUNT ? op_names[op] : "?");
}
static void sv_null(struct sv_client *cl, uint32_t op, int arg) {
    sv_record_err(cl, "invalid object handle");
    if (atomic_fetch_add(&st_fail, 1) < 200)
        fprintf(stderr, "[%d c=%u] %s: argument %d is not an object\n", getpid(), cl->client_id, op < OP_COUNT ? op_names[op] : "?", arg);
}

/* ---- Buffers & async waits ---- */

static uint64_t pages(uint64_t len) { return (len + XR_PAGE - 1) / XR_PAGE; }
static uint64_t page_len(const struct sbuf *b, uint64_t p) { uint64_t o = p * XR_PAGE; return b->len - o < XR_PAGE ? b->len - o : XR_PAGE; }

static void sbuf_unref(struct sbuf *b) { /* called under cl->buf_mu */
    if (--b->refs > 0) return;
    if (b->released) {
        if (b->vram_bytes) vram_quota_free(b->vram_bytes);
        xm2v_buffer_release(b->buf);
        free(b->hash);
        free(b);
    }
}

static void changed_pages(uint64_t id, struct sbuf *b, uint8_t **out, size_t *n, size_t *cap) {
    if (!b->mem) return;
    for (uint64_t i = 0, np = pages(b->len); i < np; i++) {
        uint64_t l = page_len(b, i), hsh = xr_hash(b->mem + i * XR_PAGE, l);
        if (hsh == b->hash[i]) continue;
        b->hash[i] = hsh;
        size_t need = 24 + (size_t)((l + 7) & ~7ull);
        if (*n + need > *cap) { *cap = (*cap + need) * 2; *out = realloc(*out, *cap); }
        uint64_t rec[3] = { id, i * XR_PAGE, l };
        memcpy(*out + *n, rec, 24); memcpy(*out + *n + 24, b->mem + i * XR_PAGE, (size_t)l); memset(*out + *n + 24 + l, 0, (size_t)(-l & 7));
        *n += need;
    }
}

static void answer_status(struct sv_client *cl, uint64_t req, Xm2vCommandBuffer *cb, uint64_t *ids, struct sbuf **bufs, uint64_t nb, bool waited, bool upgrade_hint) {
    uint32_t raw_st = xm2v_command_buffer_status(cb);
    uint64_t head[2 + 32] = { (uint64_t)raw_st, 0 };
    if (raw_st >= 4 && upgrade_hint && !atomic_load(&cl->is_desktop_hi)) {
        head[0] |= XM2V_CB_HINT_UPGRADE_COMPUTE;
    }
    if (raw_st == 5) { char *e = (char *)(head + 2); size_t l = xm2v_command_buffer_error(cb, e, 250); head[1] = l < 249 ? l : 249; }
    uint8_t *out = NULL; size_t n = 0, cap = 0;
    pthread_mutex_lock(&cl->buf_mu);
    for (uint64_t i = 0; i < nb; i++) {
        /* Only read back changed pages after confirmed completion (status >= 4), never on hang timeout */
        if (!bufs[i]->released && raw_st >= 4) changed_pages(ids[i], bufs[i], &out, &n, &cap);
        sbuf_unref(bufs[i]);
    }
    pthread_mutex_unlock(&cl->buf_mu);
    answer2(cl, req, head, 16 + ((head[1] + 7) & ~7ull), out, n);
    free(out);
}

static uint64_t sv_qos_now_tick100ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 10ull + (uint64_t)(ts.tv_nsec / 100000000ll);
}

static void sv_client_record_compute_us(struct sv_client *cl, uint64_t elapsed_us) {
    if (!elapsed_us) elapsed_us = 1;
    uint64_t now = sv_qos_now_tick100ms();
    int idx = (int)(now % 10u);
    pthread_mutex_lock(&cl->qos_mu);
    if (cl->comp_bucket_tick[idx] != now) {
        cl->comp_bucket_tick[idx] = now;
        cl->comp_bucket_us[idx] = 0;
    }
    cl->comp_bucket_us[idx] += elapsed_us;
    pthread_mutex_unlock(&cl->qos_mu);
}

static uint64_t sv_client_compute_window_us(struct sv_client *cl) {
    uint64_t now = sv_qos_now_tick100ms();
    uint64_t sum = 0;
    pthread_mutex_lock(&cl->qos_mu);
    for (int i = 0; i < 10; i++) {
        if (cl->comp_bucket_tick[i] <= now && (now - cl->comp_bucket_tick[i]) < 10ull) {
            sum += cl->comp_bucket_us[i];
        }
    }
    pthread_mutex_unlock(&cl->qos_mu);
    return sum;
}

struct wait_job {
    struct sv_client *cl;
    uint64_t req, timeout, nb, *ids;
    struct sbuf **bufs;
    Xm2vCommandBuffer *cb;
    const Xm2vSharedEvent *ev;
    uint64_t value;
    bool is_compute;
    bool upgrade_hint;
    uint64_t submit_ns;
};

static void sv_client_destroy_final(struct sv_client *cl);

static void *wait_thread(void *p) {
    struct wait_job *j = p;
    struct sv_client *cl = j->cl;
    if (j->cb) {
        /* Bounded fence polling: never hang indefinitely when client passes timeout == 0 */
        uint64_t slice = g_hang_timeout_ms ? g_hang_timeout_ms : 5000;
        uint64_t rem = j->timeout;
        bool unlimited = (j->timeout == 0);
        struct timespec ts_w0;
        clock_gettime(CLOCK_MONOTONIC, &ts_w0);
        uint64_t w0_ns = (uint64_t)ts_w0.tv_sec * 1000000000ull + (uint64_t)ts_w0.tv_nsec;
        uint32_t st = 0;
        for (;;) {
            uint64_t step = (!unlimited && rem < slice) ? rem : slice;
            xm2v_command_buffer_wait_until_completed(j->cb, step);
            st = xm2v_command_buffer_status(j->cb);
            if (st >= 4) break;
            if (step >= slice) {
                record_gpu_hang_event("command buffer fence wait exceeded hang_timeout_ms");
                if (atomic_load(&g_circuit_tripped)) break;
            }
            if (!unlimited) {
                if (rem <= step) break;
                rem -= step;
            }
        }
        if (st == 4) atomic_store(&g_hang_consecutive, 0);
        if (st >= 4 && j->is_compute && j->submit_ns > 0) {
            struct timespec ts_now;
            clock_gettime(CLOCK_MONOTONIC, &ts_now);
            uint64_t now_ns = (uint64_t)ts_now.tv_sec * 1000000000ull + (uint64_t)ts_now.tv_nsec;
            uint64_t since_sub_us = (now_ns > j->submit_ns) ? ((now_ns - j->submit_ns) / 1000ull) : 1ull;
            uint64_t wait_us = (now_ns > w0_ns) ? ((now_ns - w0_ns) / 1000ull) : 1ull;
            uint64_t cap_us = wait_us + 2000ull;
            uint64_t dur_us = since_sub_us < cap_us ? since_sub_us : cap_us;
            compute_qos_record_exec(dur_us);
            sv_client_record_compute_us(cl, dur_us);
        }
        answer_status(cl, j->req, j->cb, j->ids, j->bufs, j->nb, st >= 4, j->upgrade_hint);
    } else {
        sv_answer_u64(cl, j->req, xm2v_shared_event_wait_until(j->ev, j->value, j->timeout));
    }
    free(j->ids); free(j->bufs); free(j);

    bool do_destroy = false;
    pthread_mutex_lock(&cl->wait_mu);
    if (--cl->inflight_waits == 0 && cl->destroy_on_last_wait) {
        do_destroy = true;
    }
    pthread_mutex_unlock(&cl->wait_mu);

    if (do_destroy) {
        sv_client_destroy_final(cl);
        pthread_mutex_lock(&destroy_mu);
        if (--g_pending_destroys == 0) pthread_cond_broadcast(&destroy_cv);
        pthread_mutex_unlock(&destroy_mu);
    }
    return NULL;
}

static void start_wait(struct sv_client *cl, struct wait_job *j) {
    j->cl = cl;
    pthread_mutex_lock(&cl->wait_mu);
    cl->inflight_waits++;
    pthread_mutex_unlock(&cl->wait_mu);

    pthread_t t; pthread_attr_t a;
    pthread_attr_init(&a); pthread_attr_setstacksize(&a, 256 << 10); pthread_attr_setdetachstate(&a, PTHREAD_CREATE_DETACHED);
    if (pthread_create(&t, &a, wait_thread, j)) wait_thread(j);
    pthread_attr_destroy(&a);
}

struct notify_ctx { uint32_t client_id; uint64_t token; };
static void notified(void *ctx, uint64_t value) {
    struct notify_ctx *nc = ctx;
    uint64_t d[2] = { nc->token, value };
    struct xr_ans h = { XR_CALLBACK, sizeof d };
    sv_send_mux(nc->client_id, MUX_DATA, &h, sizeof h, d, sizeof d, NULL, 0);
    free(nc);
}

static Xm2vFunction **fn_list(struct sv_client *cl, struct sv_parse *P, uint8_t **m, uint32_t *n) {
    *n = (uint32_t)sv_count(P, m, 8);
    Xm2vFunction **f = calloc((size_t)*n + 1, sizeof *f);
    for (uint32_t i = 0; i < *n; i++) f[i] = sv_obj(cl, sv_u64(P, m));
    return f;
}

/* ---- Strict reverse-dependency per-client teardown (0 handle/VRAM leak) ---- */

static void sv_client_destroy_final(struct sv_client *cl) {
    if (!cl) return;

    /* Pass 1: unended encoders */
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        switch (cl->obj_kind[i]) {
        case K_Xm2vComputeEncoder: xm2v_compute_encoder_end(cl->obj[i]); sv_clear(cl, i); break;
        case K_Xm2vRenderEncoder:  xm2v_render_encoder_end(cl->obj[i]);  sv_clear(cl, i); break;
        case K_Xm2vBlitEncoder:    xm2v_blit_encoder_end(cl->obj[i]);    sv_clear(cl, i); break;
        default: break;
        }
    }
    /* Pass 2: command buffers & queues */
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        if (cl->obj_kind[i] == K_Xm2vCommandBuffer) { xm2v_command_buffer_release(cl->obj[i]); sv_clear(cl, i); }
    }
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        if (cl->obj_kind[i] == K_Xm2vQueue) { xm2v_queue_release(cl->obj[i]); sv_clear(cl, i); }
    }
    /* Pass 3: argument encoders, pipelines, functions, libraries */
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        switch (cl->obj_kind[i]) {
        case K_Xm2vArgumentEncoder: xm2v_argument_encoder_release(cl->obj[i]); sv_clear(cl, i); break;
        case K_Xm2vRenderPipeline:  xm2v_render_pipeline_release(cl->obj[i]);  sv_clear(cl, i); break;
        case K_Xm2vComputePipeline: xm2v_compute_pipeline_release(cl->obj[i]); sv_clear(cl, i); break;
        default: break;
        }
    }
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        if (cl->obj_kind[i] == K_Xm2vFunction) { xm2v_function_release(cl->obj[i]); sv_clear(cl, i); }
    }
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        if (cl->obj_kind[i] == K_Xm2vLibrary) { xm2v_library_release(cl->obj[i]); sv_clear(cl, i); }
    }
    /* Pass 4: textures (refcounted) & buffers */
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        if (cl->obj_kind[i] == K_Xm2vTexture) {
            struct sv_tex_ref *r = cl->obj[i];
            sv_clear(cl, i);
            sv_tex_ref_release(r);
        }
    }
    pthread_mutex_lock(&cl->buf_mu);
    for (size_t i = 0; i < cl->nobj; i++) {
        if (cl->sbufs[i]) {
            struct sbuf *s = cl->sbufs[i];
            cl->sbufs[i] = NULL;
            sv_clear(cl, i);
            s->released = true;
            sbuf_unref(s);
        }
    }
    pthread_mutex_unlock(&cl->buf_mu);
    /* Pass 5: samplers, depth-stencils, events, shared events, fences (NEVER release shared g_dev) */
    for (size_t i = 0; i < cl->nobj; i++) {
        if (!cl->obj[i]) continue;
        switch (cl->obj_kind[i]) {
        case K_Xm2vSampler:           xm2v_sampler_release(cl->obj[i]); break;
        case K_Xm2vDepthStencil:      xm2v_depth_stencil_release(cl->obj[i]); break;
        case K_Xm2vEvent:             xm2v_event_release(cl->obj[i]); break;
        case K_Xm2vSharedEvent:       xm2v_shared_event_release(cl->obj[i]); break;
        case K_Xm2vSharedEventHandle: xm2v_shared_event_handle_release(cl->obj[i]); break;
        case K_Xm2vFence:             xm2v_fence_release(cl->obj[i]); break;
        case K_Xm2vDevice:            break; /* shared g_dev belongs to the sandbox worker */
        default:                      break;
        }
        sv_clear(cl, i);
    }

    free(cl->obj); free(cl->obj_kind); free(cl->obj_flags); free(cl->obj_aux); free(cl->sbufs); free(cl->sargs);
    free(cl->gb_px); free(cl->gb_out); free(cl->reasm_buf);
    pthread_mutex_destroy(&cl->buf_mu);
    pthread_mutex_destroy(&cl->wait_mu);
    pthread_mutex_destroy(&cl->qos_mu);
    free(cl);
    atomic_fetch_sub(&g_active_clients, 1);
}

/* Non-blocking teardown trigger for worker_pool_thread: if wait_threads are in flight,
 * defer destruction to the last wait_thread so pool threads are never starved. */
static void sv_client_begin_destroy(struct sv_client *cl) {
    if (!cl) return;
    pthread_mutex_lock(&cl->wait_mu);
    if (cl->inflight_waits > 0) {
        pthread_mutex_lock(&destroy_mu);
        g_pending_destroys++;
        pthread_mutex_unlock(&destroy_mu);
        cl->destroy_on_last_wait = true;
        pthread_mutex_unlock(&cl->wait_mu);
        return;
    }
    pthread_mutex_unlock(&cl->wait_mu);
    sv_client_destroy_final(cl);
}

/* ---- Dispatch one Metal message for one client ---- */

static void dispatch_msg(struct sv_client *cl, const struct xr_hdr *hp, uint8_t *msg) {
    struct xr_hdr h = *hp;
    uint8_t *m = msg, *end = msg + h.len;
    struct sv_parse P = { .end = end, .bad = false };
    atomic_fetch_add(&st_msgs, 1);

    switch (h.op) {
    case OP_xm2v_device_open: {
        uint64_t nid = sv_u64(&P, &m), ver = sv_u64(&P, &m);
        bool ok = (ver == XR_VERSION && !P.bad && g_dev != NULL);
        sv_set(cl, nid, ok ? g_dev : NULL, K_Xm2vDevice);
        uint64_t ans[2] = { ok ? 1ull : 0ull, ok ? effective_worker_caps() : 0ull };
        sv_answer(cl, h.req, ans, sizeof ans);
        break;
    }
    case OP_xm2v_last_error: {
        const char *e = cl->last_err[0] ? cl->last_err : xm2v_last_error();
        sv_answer(cl, h.req, e, e ? strlen(e) : 0);
        break;
    }
    case OP_xm2v_device_name: case OP_xm2v_library_function_name_at: case OP_xm2v_library_extern_function_name_at: {
        void *o = sv_obj(cl, sv_u64(&P, &m)); uint64_t i = sv_u64(&P, &m); char s[1024]; size_t l = 0;
        if (o) l = h.op == OP_xm2v_device_name ? xm2v_device_name(o, s, sizeof s) :
                   h.op == OP_xm2v_library_function_name_at ? xm2v_library_function_name_at(o, (size_t)i, s, sizeof s) :
                   xm2v_library_extern_function_name_at(o, (size_t)i, s, sizeof s);
        sv_answer(cl, h.req, s, l < sizeof s ? l : sizeof s - 1);
        break;
    }
    case OP_xm2v_device_max_threads_per_threadgroup: {
        uint64_t r[4] = { 0 }; void *o = sv_obj(cl, sv_u64(&P, &m));
        r[0] = o && xm2v_device_max_threads_per_threadgroup(o, r + 1);
        sv_answer(cl, h.req, r, sizeof r);
        break;
    }
    case OP_xm2v_pixel_format_is_ycbcr: sv_answer_u64(cl, h.req, xm2v_pixel_format_is_ycbcr(sv_u64(&P, &m))); break;
    case OP_xm2v_buffer_gpu_address: { void *o = sv_obj(cl, sv_u64(&P, &m)); sv_answer_u64(cl, h.req, o ? xm2v_buffer_gpu_address(o) : 0); break; }
    case OP_xm2v_texture_gpu_resource_id: { Xm2vTexture *t = sv_tex(cl, sv_u64(&P, &m)); sv_answer_u64(cl, h.req, t ? xm2v_texture_gpu_resource_id(t) : 0); break; }
    case OP_xm2v_sampler_gpu_resource_id: { void *o = sv_obj(cl, sv_u64(&P, &m)); sv_answer_u64(cl, h.req, o ? xm2v_sampler_gpu_resource_id(o) : 0); break; }

    case OP_xm2v_buffer_new: {
        uint64_t nid = sv_u64(&P, &m), dev = sv_u64(&P, &m), len = sv_u64(&P, &m), opts = sv_u64(&P, &m), aligned = sv_u64(&P, &m), has = sv_u64(&P, &m);
        void *d = sv_obj(cl, dev);
        if (has && sv_left(&P, m) < len) P.bad = true;
        if (!d || P.bad || nid >= SV_MAX_ID || !sv_grow(cl, nid)) { sv_clear(cl, nid); sv_fail(cl, h.op); break; }
        if (!vram_quota_try_alloc(len)) {
            sv_record_err(cl, "VRAM quota exceeded");
            sv_clear(cl, nid);
            break;
        }
        Xm2vBuffer *b = aligned ? xm2v_buffer_new_page_aligned(d, len, opts, has ? m : NULL) :
                                  xm2v_buffer_new(d, len, opts, has ? m : NULL);
        if (!b) { vram_quota_free(len); sv_clear(cl, nid); sv_fail(cl, h.op); break; }
        struct sbuf *s = calloc(1, sizeof *s);
        uint8_t *mem = ((opts >> 4) & 15) == 2 ? NULL : xm2v_buffer_contents(b);
        uint64_t *hash = (s && mem) ? malloc((size_t)pages(len) * 8) : NULL;
        if (!s || (mem && !hash)) {
            free(hash); free(s);
            xm2v_buffer_release(b);
            vram_quota_free(len);
            sv_clear(cl, nid);
            sv_record_err(cl, "out of host memory for buffer metadata");
            break;
        }
        s->buf = b; s->len = len; s->opts = opts; s->vram_bytes = len; s->refs = 1;
        s->mem = mem; s->hash = hash;
        if (s->mem) {
            if (!has) memset(s->mem, 0, (size_t)len);
            for (uint64_t i = 0, np = pages(len); i < np; i++) s->hash[i] = xr_hash(s->mem + i * XR_PAGE, page_len(s, i));
        }
        sv_set(cl, nid, b, K_Xm2vBuffer);
        cl->sbufs[nid] = s;
        break;
    }
    case OP_xm2v_buffer_release: {
        uint64_t id = sv_u64(&P, &m);
        struct sbuf *s = id < cl->nobj ? cl->sbufs[id] : NULL;
        if (!s) break;
        pthread_mutex_lock(&cl->buf_mu); s->released = true; sbuf_unref(s); pthread_mutex_unlock(&cl->buf_mu);
        cl->sbufs[id] = NULL; sv_clear(cl, id);
        break;
    }
    case OP_xm2v_texture_release: {
        uint64_t id = sv_u64(&P, &m);
        struct sv_tex_ref *r = sv_tex_ref_get(cl, id);
        if (!r) break;
        sv_clear(cl, id);
        sv_tex_ref_release(r);
        break;
    }
    case OP_BUFFER_WRITE: {
        uint64_t id = sv_u64(&P, &m), off = sv_u64(&P, &m), len = sv_u64(&P, &m);
        struct sbuf *s = id < cl->nobj ? cl->sbufs[id] : NULL;
        if (P.bad || !s || !s->mem || off > s->len || len > s->len - off || sv_left(&P, m) < len) { sv_null(cl, h.op, 0); break; }
        pthread_mutex_lock(&cl->buf_mu);
        memcpy(s->mem + off, m, (size_t)len);
        for (uint64_t p = off / XR_PAGE; p * XR_PAGE < off + len; p++) s->hash[p] = xr_hash(s->mem + p * XR_PAGE, page_len(s, p));
        pthread_mutex_unlock(&cl->buf_mu);
        if (((s->opts >> 4) & 15) == 1) xm2v_buffer_did_modify_range(s->buf, off, len);
        break;
    }

    case OP_xm2v_texture_replace_region: {
        uint64_t *a = sv_blob(&P, &m, 104); Xm2vTexture *t = P.bad ? NULL : sv_tex(cl, a[0]); struct xr_lay L = { 0 };
        if (!t || !xr_layout(&L, a[9], a[10], a[5], a[6], a[11], a[12]) || sv_left(&P, m) < L.packed) { sv_null(cl, h.op, 0); break; }
        uint8_t *mem = L.mem == L.packed && xr_lay_dense(&L) ? m : calloc(1, (size_t)L.mem + 8);
        if (!mem) { sv_null(cl, h.op, 0); break; }
        if (mem != m) xr_lay_unpack(&L, mem, m);
        if (!xm2v_texture_replace_region(t, a[1], a[2], a[3], a[4], a[5], a[6], a[7], a[8], mem, a[9], a[10])) sv_fail(cl, h.op);
        if (mem != m) free(mem);
        break;
    }
    case OP_xm2v_texture_get_bytes: {
        uint64_t *a = sv_blob(&P, &m, 104); Xm2vTexture *t = P.bad ? NULL : sv_tex(cl, a[0]); uint64_t ok = 0; struct xr_lay L = { 0 };
        uint8_t *px = t && xr_layout(&L, a[1], a[2], a[7], a[8], a[11], a[12]) ? malloc((size_t)L.mem + 8) : NULL;
        if (px) ok = xm2v_texture_get_bytes(t, px, a[1], a[2], a[3], a[4], a[5], a[6], a[7], a[8], a[9], a[10]);
        if (!ok) sv_fail(cl, h.op);
        else if (L.rowlen) xr_lay_pack(&L, px, px);
        answer2(cl, h.req, &ok, 8, px, ok ? L.packed : 0); free(px);
        break;
    }
    case OP_GET_BYTES_CHANGED: {
        uint64_t *a = sv_blob(&P, &m, 104); Xm2vTexture *t = P.bad ? NULL : sv_tex(cl, a[0]); uint64_t ok = 0; struct xr_lay L = { 0 };
        if (!t || !xr_layout(&L, a[1], a[2], a[7], a[8], a[11], a[12]) || !L.packed || sv_left(&P, m) < (L.packed + XR_PAGE - 1) / XR_PAGE * 8) {
            sv_null(cl, h.op, 0); sv_answer(cl, h.req, &ok, 8); break;
        }
        uint64_t n = L.packed, np = (n + XR_PAGE - 1) / XR_PAGE;
        if (L.mem > cl->gb_cap) {
            free(cl->gb_px); free(cl->gb_out); cl->gb_cap = L.mem;
            cl->gb_px = malloc((size_t)cl->gb_cap + 8);
            cl->gb_out = malloc((size_t)(cl->gb_cap + (cl->gb_cap / XR_PAGE + 1) * 24 + 64));
        }
        if (cl->gb_px && cl->gb_out) ok = xm2v_texture_get_bytes(t, cl->gb_px, a[1], a[2], a[3], a[4], a[5], a[6], a[7], a[8], a[9], a[10]);
        if (!ok) { sv_fail(cl, h.op); sv_answer(cl, h.req, &ok, 8); break; }
        if (L.rowlen) xr_lay_pack(&L, cl->gb_px, cl->gb_px);
        uint64_t on = 0, run = ~0ull; const uint64_t *have = (const uint64_t *)m;
        for (uint64_t i = 0; i <= np; i++) {
            uint64_t l = i < np ? (n - i * XR_PAGE < XR_PAGE ? n - i * XR_PAGE : XR_PAGE) : 0;
            if (i < np && xr_hash(cl->gb_px + i * XR_PAGE, l) != have[i]) { if (run == ~0ull) run = i; continue; }
            if (run == ~0ull) continue;
            uint64_t rec[2] = { run * XR_PAGE, (i < np ? i * XR_PAGE : n) - run * XR_PAGE };
            memcpy(cl->gb_out + on, rec, 16); memcpy(cl->gb_out + on + 16, cl->gb_px + rec[0], (size_t)rec[1]);
            memset(cl->gb_out + on + 16 + rec[1], 0, (size_t)(-rec[1] & 7));
            on += 16 + ((rec[1] + 7) & ~7ull); run = ~0ull;
        }
        answer2(cl, h.req, &ok, 8, cl->gb_out, on);
        break;
    }

    /* ---- Phase 1: Remote VRAM IOSurface Sharing, Present, Cross-Client SharedEvents ---- */
    case OP_SURFACE_PUBLISH: {
        atomic_store(&cl->is_desktop_hi, true);
        uint64_t sid = sv_u64(&P, &m), plane = sv_u64(&P, &m), tid = sv_u64(&P, &m), gen = sv_u64(&P, &m);
        uint64_t w = sv_u64(&P, &m), hh = sv_u64(&P, &m), fmt = sv_u64(&P, &m);
        struct sv_tex_ref *r = sv_tex_ref_get(cl, tid);
        bool ok = false;
        if (!P.bad && r && zero_readback_surface_enabled()) {
            if (w && !r->width) r->width = (uint32_t)w;
            if (hh && !r->height) r->height = (uint32_t)hh;
            if (fmt && !r->pixel_format) r->pixel_format = fmt;
            ok = sreg_publish((uint32_t)sid, (uint32_t)plane, gen, r, cl->instance_id);
        }
        if (h.req) sv_answer_u64(cl, h.req, ok ? 1 : 0);
        break;
    }
    case OP_SURFACE_IMPORT: {
        uint64_t nid = sv_u64(&P, &m);
        (void)sv_u64(&P, &m); /* dev_id */
        uint64_t sid = sv_u64(&P, &m), plane = sv_u64(&P, &m), expected_gen = sv_u64(&P, &m);
        Xm2vTextureDesc *desc = sv_blob(&P, &m, sizeof *desc);
        struct sv_tex_ref *r = (!P.bad && desc && zero_readback_surface_enabled())
            ? sreg_import((uint32_t)sid, (uint32_t)plane, expected_gen, desc) : NULL;
        sv_set_tex_ref(cl, nid, r);
        sv_answer_u64(cl, h.req, r != NULL);
        break;
    }
    case OP_SURFACE_UNPUBLISH: {
        uint64_t sid = sv_u64(&P, &m), plane = sv_u64(&P, &m), gen = sv_u64(&P, &m);
        if (!P.bad) sreg_unpublish((uint32_t)sid, (uint32_t)plane, gen);
        break;
    }
    case OP_SURFACE_PRESENT: {
        atomic_store(&cl->is_desktop_hi, true);
        uint64_t tid = sv_u64(&P, &m), sid = sv_u64(&P, &m), w = sv_u64(&P, &m), hh = sv_u64(&P, &m);
        (void)sv_u64(&P, &m); /* fmt */
        uint64_t seq = sv_u64(&P, &m), pts = sv_u64(&P, &m);
        (void)sv_u64(&P, &m); /* flags */
        struct sv_tex_ref *r = sv_tex_ref_get(cl, tid);
        if (!P.bad && r) {
            sreg_set_presented(r, (uint32_t)sid, seq);
            atomic_fetch_add(&g_presented_frames, 1);
            nvenc_sink_on_present(g_dev, r->tex, (uint32_t)(w ? w : r->width), (uint32_t)(hh ? hh : r->height), seq, pts);
        }
        break;
    }
    case OP_SHARED_EVENT_EXPORT: {
        Xm2vSharedEvent *ev = sv_obj(cl, sv_u64(&P, &m));
        uint64_t gid = (!P.bad && ev) ? sevreg_export(ev, cl->instance_id) : 0;
        sv_answer_u64(cl, h.req, gid);
        break;
    }
    case OP_SHARED_EVENT_IMPORT: {
        uint64_t nid = sv_u64(&P, &m);
        Xm2vDevice *d = sv_obj(cl, sv_u64(&P, &m));
        uint64_t gid = sv_u64(&P, &m);
        Xm2vSharedEvent *ev = (!P.bad && d && gid) ? sevreg_import(d, gid) : NULL;
        sv_set(cl, nid, ev, K_Xm2vSharedEvent);
        sv_answer_u64(cl, h.req, ev != NULL);
        break;
    }
    case OP_SHARED_EVENT_UNEXPORT: {
        uint64_t gid = sv_u64(&P, &m);
        if (!P.bad && gid) sevreg_unexport(gid);
        break;
    }

    case OP_xm2v_library_new_with_data: {
        uint64_t nid = sv_u64(&P, &m); void *d = sv_obj(cl, sv_u64(&P, &m));
        void *l = d && !P.bad ? xm2v_library_new_with_data(d, m, (size_t)sv_left(&P, m)) : NULL;
        sv_set(cl, nid, l, K_Xm2vLibrary); if (!l) sv_fail(cl, h.op);
        sv_answer_u64(cl, h.req, l != NULL);
        break;
    }
    case OP_xm2v_library_new_function_with_descriptor: {
        uint64_t nid = sv_u64(&P, &m); void *lib = sv_obj(cl, sv_u64(&P, &m));
        uint64_t variant = sv_u64(&P, &m), options = sv_u64(&P, &m), count = sv_count(&P, &m, 32);
        const char *name = sv_str(&P, &m), *special = sv_str(&P, &m);
        Xm2vConstant *c = calloc((size_t)count + 1, sizeof *c);
        for (uint64_t i = 0; i < count; i++) {
            c[i].data_type = sv_u64(&P, &m); c[i].index = (uint32_t)sv_u64(&P, &m);
            c[i].name = sv_str(&P, &m); c[i].length = (size_t)sv_u64(&P, &m);
            c[i].bytes = sv_blob(&P, &m, c[i].length); if (!c[i].bytes) P.bad = true;
        }
        void *f = !lib || P.bad ? NULL : variant == 0 ? xm2v_library_new_function_specialized(lib, name, c, (uint32_t)count) :
                  variant == 1 ? xm2v_library_new_function_specialized_zero_rest(lib, name, c, (uint32_t)count) :
                                 xm2v_library_new_function_with_descriptor(lib, name, special, c, (uint32_t)count, options);
        free(c); sv_set(cl, nid, f, K_Xm2vFunction); if (!f) sv_fail(cl, h.op);
        sv_answer_u64(cl, h.req, f != NULL);
        break;
    }
    case OP_xm2v_compute_pipeline_new_with_linked: {
        uint64_t nid = sv_u64(&P, &m); void *d = sv_obj(cl, sv_u64(&P, &m)), *fn = sv_obj(cl, sv_u64(&P, &m)); uint32_t nl, np;
        Xm2vFunction **l = fn_list(cl, &P, &m, &nl), **p = fn_list(cl, &P, &m, &np);
        void *o = d && fn && !P.bad ? xm2v_compute_pipeline_new_with_linked(d, fn, l, nl, p, np) : NULL;
        free(l); free(p); sv_set(cl, nid, o, K_Xm2vComputePipeline); if (!o) sv_fail(cl, h.op);
        sv_answer_u64(cl, h.req, o != NULL);
        break;
    }
    case OP_xm2v_render_pipeline_new: {
        uint64_t nid = sv_u64(&P, &m); void *d = sv_obj(cl, sv_u64(&P, &m));
        Xm2vRenderPipelineDesc *pd = sv_blob(&P, &m, sizeof *pd);
        if (P.bad) { sv_short(cl, h.op); sv_clear(cl, nid); sv_answer_u64(cl, h.req, 0); break; }
        pd->vertex_function = sv_obj(cl, sv_u64(&P, &m)); pd->fragment_function = sv_obj(cl, sv_u64(&P, &m));
        Xm2vFunction **l0 = fn_list(cl, &P, &m, &pd->vertex_linked_function_count);
        Xm2vFunction **l1 = fn_list(cl, &P, &m, &pd->vertex_private_linked_function_count);
        Xm2vFunction **l2 = fn_list(cl, &P, &m, &pd->fragment_linked_function_count);
        Xm2vFunction **l3 = fn_list(cl, &P, &m, &pd->fragment_private_linked_function_count);
        pd->vertex_linked_functions = l0; pd->vertex_private_linked_functions = l1;
        pd->fragment_linked_functions = l2; pd->fragment_private_linked_functions = l3;
        pd->vertex_attribute_count = (uint32_t)sv_count(&P, &m, sizeof(Xm2vVertexAttribute));
        pd->vertex_attributes = pd->vertex_attribute_count ? sv_blob(&P, &m, pd->vertex_attribute_count * sizeof(Xm2vVertexAttribute)) : NULL;
        pd->vertex_layout_count = (uint32_t)sv_count(&P, &m, sizeof(Xm2vVertexLayout));
        pd->vertex_layouts = pd->vertex_layout_count ? sv_blob(&P, &m, pd->vertex_layout_count * sizeof(Xm2vVertexLayout)) : NULL;
        if (pd->color_attachment_count > 8) P.bad = true;
        void *o = d && !P.bad ? xm2v_render_pipeline_new(d, pd) : NULL;
        free(l0); free(l1); free(l2); free(l3); sv_set(cl, nid, o, K_Xm2vRenderPipeline); if (!o) sv_fail(cl, h.op);
        sv_answer_u64(cl, h.req, o != NULL);
        break;
    }

    case OP_xm2v_argument_encoder_set_argument_buffer: case OP_xm2v_argument_encoder_set_argument_buffer_array_element:
    case OP_xm2v_argument_encoder_set_buffer: case OP_xm2v_argument_encoder_set_texture: case OP_xm2v_argument_encoder_set_sampler:
    case OP_xm2v_argument_encoder_set_compute_pipeline: case OP_xm2v_argument_encoder_set_render_pipeline: {
        uint64_t eid = sv_u64(&P, &m), a = sv_u64(&P, &m), b = sv_u64(&P, &m), c = sv_u64(&P, &m), ok = 0;
        void *e = sv_obj(cl, eid);
        void *o = (h.op == OP_xm2v_argument_encoder_set_texture) ? (void *)sv_tex(cl, a) : sv_obj(cl, a);
        uint8_t *out = NULL; size_t n = 0;
        if (e && (o || !a) && !P.bad) {
            uint64_t el = xm2v_argument_encoder_encoded_length(e);
            if (h.op == OP_xm2v_argument_encoder_set_argument_buffer && o) { cl->sargs[eid].buf_id = a; cl->sargs[eid].base = b; }
            if (h.op == OP_xm2v_argument_encoder_set_argument_buffer_array_element && o) { cl->sargs[eid].buf_id = a; cl->sargs[eid].base = b + c * el; }
            struct sbuf *s = cl->sargs[eid].buf_id < cl->nobj ? cl->sbufs[cl->sargs[eid].buf_id] : NULL;
            uint64_t base = cl->sargs[eid].base;
            bool span = s && s->mem && base + el <= s->len;
            uint8_t *before = span ? malloc((size_t)el + 1) : NULL;
            if (before) memcpy(before, s->mem + base, (size_t)el);
            switch (h.op) {
            case OP_xm2v_argument_encoder_set_argument_buffer: ok = xm2v_argument_encoder_set_argument_buffer(e, o, b); break;
            case OP_xm2v_argument_encoder_set_argument_buffer_array_element: ok = xm2v_argument_encoder_set_argument_buffer_array_element(e, o, b, c); break;
            case OP_xm2v_argument_encoder_set_buffer: ok = xm2v_argument_encoder_set_buffer(e, o, b, (uint32_t)c); break;
            case OP_xm2v_argument_encoder_set_texture: ok = xm2v_argument_encoder_set_texture(e, o, (uint32_t)b); break;
            case OP_xm2v_argument_encoder_set_sampler: ok = xm2v_argument_encoder_set_sampler(e, o, (uint32_t)b); break;
            case OP_xm2v_argument_encoder_set_compute_pipeline: ok = xm2v_argument_encoder_set_compute_pipeline(e, o, (uint32_t)b); break;
            default: ok = xm2v_argument_encoder_set_render_pipeline(e, o, (uint32_t)b); break;
            }
            if (before) {
                out = malloc((size_t)el * 4 + 64);
                for (uint64_t i = 0; i < el; ) {
                    if (before[i] == s->mem[base + i]) { i++; continue; }
                    uint64_t j = i; while (j < el && (before[j] != s->mem[base + j] || (j + 8 < el && memcmp(before + j, s->mem + base + j, 8)))) j++;
                    uint64_t rec[3] = { cl->sargs[eid].buf_id, base + i, j - i };
                    memcpy(out + n, rec, 24); memcpy(out + n + 24, s->mem + base + i, (size_t)(j - i)); memset(out + n + 24 + (j - i), 0, (size_t)(-(j - i) & 7));
                    n += 24 + (size_t)((j - i + 7) & ~7ull); i = j;
                }
                free(before);
            }
        }
        if (!ok) sv_fail(cl, h.op);
        answer2(cl, h.req, &ok, 8, out, n); free(out);
        break;
    }
    case OP_xm2v_argument_encoder_constant_data: {
        uint64_t eid = sv_u64(&P, &m), index = sv_u64(&P, &m), r = 0; void *e = sv_obj(cl, eid);
        struct sbuf *s = e && cl->sargs[eid].buf_id < cl->nobj ? cl->sbufs[cl->sargs[eid].buf_id] : NULL;
        uint8_t *p = s && s->mem && !P.bad ? xm2v_argument_encoder_constant_data(e, (uint32_t)index) : NULL;
        if (p && p >= s->mem && p < s->mem + s->len) r = (uint64_t)(p - s->mem) + 1;
        sv_answer_u64(cl, h.req, r);
        break;
    }

    case OP_xm2v_command_buffer_new: { uint64_t nid = sv_u64(&P, &m); void *q = sv_obj(cl, sv_u64(&P, &m)); void *o = q && !P.bad ? xm2v_command_buffer_new(q) : NULL; sv_set(cl, nid, o, K_Xm2vCommandBuffer); if (!o) sv_fail(cl, h.op); break; }
    case OP_xm2v_command_buffer_release: { uint64_t id = sv_u64(&P, &m); void *o = sv_obj(cl, id); if (o) xm2v_command_buffer_release(o); sv_clear(cl, id); break; }
    case OP_xm2v_compute_encoder_new: {
        uint64_t nid = sv_u64(&P, &m), cbid = sv_u64(&P, &m);
        Xm2vCommandBuffer *cb = sv_obj(cl, cbid);
        Xm2vComputeEncoder *o = cb && !P.bad ? xm2v_compute_encoder_new(cb) : NULL;
        sv_set(cl, nid, o, K_Xm2vComputeEncoder);
        if (o && nid < cl->nobj) cl->obj_aux[nid] = cbid;
        if (!o) sv_fail(cl, h.op);
        break;
    }
    case OP_xm2v_compute_encoder_dispatch_threadgroups: {
        uint64_t i0 = sv_u64(&P, &m); Xm2vComputeEncoder *a0 = sv_obj(cl, i0); if (!a0) { sv_null(cl, h.op, 0); break; }
        uint64_t gx = sv_u64(&P, &m), gy = sv_u64(&P, &m), gz = sv_u64(&P, &m);
        uint64_t tx = sv_u64(&P, &m), ty = sv_u64(&P, &m), tz = sv_u64(&P, &m);
        if (P.bad) { sv_short(cl, h.op); break; }
        uint64_t cbid = i0 < cl->nobj ? cl->obj_aux[i0] : 0;
        uint64_t tmp_g = 0, total_g = 0;
        bool ovf = __builtin_mul_overflow(gx, gy, &tmp_g) || __builtin_mul_overflow(tmp_g, gz, &total_g);
        if (ovf || !compute_qos_check_dispatch(ovf ? UINT64_MAX : total_g)) {
            if (cbid < cl->nobj && cl->obj_kind[cbid] == K_Xm2vCommandBuffer)
                cl->obj_flags[cbid] |= CB_FLAG_REJECTED | CB_FLAG_COMPUTE;
            snprintf(cl->last_err, sizeof cl->last_err,
                     "desktop GPU compute dispatch limit exceeded (groups=%llu); rerun with gpu-run for dedicated compute GPU",
                     (unsigned long long)(ovf ? UINT64_MAX : total_g));
            atomic_fetch_add(&st_fail, 1);
            break;
        }
        if (cbid < cl->nobj && cl->obj_kind[cbid] == K_Xm2vCommandBuffer)
            cl->obj_flags[cbid] |= CB_FLAG_COMPUTE;
        if (!xm2v_compute_encoder_dispatch_threadgroups(a0, gx, gy, gz, tx, ty, tz)) sv_fail(cl, h.op);
        break;
    }
    case OP_xm2v_compute_encoder_dispatch_threads: {
        uint64_t i0 = sv_u64(&P, &m); Xm2vComputeEncoder *a0 = sv_obj(cl, i0); if (!a0) { sv_null(cl, h.op, 0); break; }
        uint64_t gx = sv_u64(&P, &m), gy = sv_u64(&P, &m), gz = sv_u64(&P, &m);
        uint64_t tx = sv_u64(&P, &m), ty = sv_u64(&P, &m), tz = sv_u64(&P, &m);
        if (P.bad) { sv_short(cl, h.op); break; }
        uint64_t cbid = i0 < cl->nobj ? cl->obj_aux[i0] : 0;
        /* Overflow-safe ceiling division: ceil(g / t) = g ? 1 + (g - 1) / t : 0 */
        uint64_t ng_x = tx ? (gx ? 1ull + (gx - 1ull) / tx : 0ull) : gx;
        uint64_t ng_y = ty ? (gy ? 1ull + (gy - 1ull) / ty : 0ull) : gy;
        uint64_t ng_z = tz ? (gz ? 1ull + (gz - 1ull) / tz : 0ull) : gz;
        uint64_t tmp_g = 0, total_g = 0;
        bool ovf = __builtin_mul_overflow(ng_x, ng_y, &tmp_g) || __builtin_mul_overflow(tmp_g, ng_z, &total_g);
        if (ovf || !compute_qos_check_dispatch(ovf ? UINT64_MAX : total_g)) {
            if (cbid < cl->nobj && cl->obj_kind[cbid] == K_Xm2vCommandBuffer)
                cl->obj_flags[cbid] |= CB_FLAG_REJECTED | CB_FLAG_COMPUTE;
            snprintf(cl->last_err, sizeof cl->last_err,
                     "desktop GPU compute dispatch limit exceeded (groups=%llu); rerun with gpu-run for dedicated compute GPU",
                     (unsigned long long)(ovf ? UINT64_MAX : total_g));
            atomic_fetch_add(&st_fail, 1);
            break;
        }
        if (cbid < cl->nobj && cl->obj_kind[cbid] == K_Xm2vCommandBuffer)
            cl->obj_flags[cbid] |= CB_FLAG_COMPUTE;
        if (!xm2v_compute_encoder_dispatch_threads(a0, gx, gy, gz, tx, ty, tz)) sv_fail(cl, h.op);
        break;
    }
    case OP_xm2v_compute_encoder_dispatch_threadgroups_indirect: {
        uint64_t i0 = sv_u64(&P, &m); Xm2vComputeEncoder *a0 = sv_obj(cl, i0); if (!a0) { sv_null(cl, h.op, 0); break; }
        uint64_t i1 = sv_u64(&P, &m); Xm2vBuffer *a1 = sv_obj(cl, i1); if (!a1) { sv_null(cl, h.op, 1); break; }
        uint64_t off = sv_u64(&P, &m), tx = sv_u64(&P, &m), ty = sv_u64(&P, &m), tz = sv_u64(&P, &m);
        if (P.bad) { sv_short(cl, h.op); break; }
        uint64_t cbid = i0 < cl->nobj ? cl->obj_aux[i0] : 0;
        uint64_t total_g = 1;
        bool ovf = false;
        struct sbuf *sb = i1 < cl->nobj ? cl->sbufs[i1] : NULL;
        if (sb && sb->mem && off <= sb->len && sb->len - off >= 12) {
            uint32_t dims[3];
            memcpy(dims, sb->mem + off, sizeof dims);
            uint64_t tmp_g = 0;
            ovf = __builtin_mul_overflow((uint64_t)dims[0], (uint64_t)dims[1], &tmp_g) ||
                  __builtin_mul_overflow(tmp_g, (uint64_t)dims[2], &total_g);
        }
        if (ovf || !compute_qos_check_dispatch(ovf ? UINT64_MAX : total_g)) {
            if (cbid < cl->nobj && cl->obj_kind[cbid] == K_Xm2vCommandBuffer)
                cl->obj_flags[cbid] |= CB_FLAG_REJECTED | CB_FLAG_COMPUTE;
            snprintf(cl->last_err, sizeof cl->last_err,
                     "desktop GPU indirect compute dispatch limit exceeded (groups=%llu); rerun with gpu-run for dedicated compute GPU",
                     (unsigned long long)(ovf ? UINT64_MAX : total_g));
            atomic_fetch_add(&st_fail, 1);
            break;
        }
        if (cbid < cl->nobj && cl->obj_kind[cbid] == K_Xm2vCommandBuffer)
            cl->obj_flags[cbid] |= CB_FLAG_COMPUTE;
        if (!xm2v_compute_encoder_dispatch_threadgroups_indirect(a0, a1, off, tx, ty, tz)) sv_fail(cl, h.op);
        break;
    }
    case OP_xm2v_command_buffer_commit: {
        uint64_t cbid = sv_u64(&P, &m);
        void *o = sv_obj(cl, cbid);
        if (!o) { sv_null(cl, h.op, 0); break; }
        uint8_t flags = cbid < cl->nobj ? cl->obj_flags[cbid] : 0;
        if (flags & CB_FLAG_REJECTED) {
            /* Keep CB_FLAG_REJECTED sticky until command_buffer_release so both
             * status() and wait_until_completed() reliably observe error + upgrade hint. */
            break;
        }
        if (flags & CB_FLAG_COMPUTE) {
            uint32_t backoff_ms = compute_qos_before_submit();
            if (backoff_ms > 0) {
                /* Attribute throttle to this client ONLY if THIS client alone exceeded the
                 * configured 1s compute budget (100% independent of other clients' load), and
                 * expire stale hit counts after a 2s quiet gap. */
                uint64_t budget_us = compute_qos_budget_us();
                uint64_t self_us = sv_client_compute_window_us(cl);
                if (budget_us > 0 && self_us >= budget_us) {
                    uint64_t now_t = sv_qos_now_tick100ms();
                    if (cl->last_self_thr_tick && now_t > cl->last_self_thr_tick + 20ull) {
                        cl->self_throttle_hits = 0;
                    }
                    cl->last_self_thr_tick = now_t;
                    cl->self_throttle_hits++;
                }
                /* Never block all worker threads sleeping on compute backoff: reserve at least
                 * one thread to keep servicing ready_hi desktop clients. */
                int max_sleepers = g_worker_nthreads > 1 ? g_worker_nthreads - 1 : 1;
                int prev = atomic_fetch_add(&g_compute_throttlers, 1);
                if (prev < max_sleepers) {
                    usleep((useconds_t)backoff_ms * 1000u);
                } else {
                    usleep(1000u);
                }
                atomic_fetch_sub(&g_compute_throttlers, 1);
            }
            struct timespec ts_sub;
            clock_gettime(CLOCK_MONOTONIC, &ts_sub);
            if (cbid < cl->nobj)
                cl->obj_aux[cbid] = (uint64_t)ts_sub.tv_sec * 1000000000ull + (uint64_t)ts_sub.tv_nsec;
        }
        if (!xm2v_command_buffer_commit(o)) sv_fail(cl, h.op);
        break;
    }
    case OP_xm2v_command_buffer_status: {
        uint64_t cbid = sv_u64(&P, &m);
        void *o = sv_obj(cl, cbid); uint64_t n = sv_count(&P, &m, 8), nb = 0;
        if (!o || P.bad) { uint64_t r[2] = { 5, 0 }; sv_answer(cl, h.req, r, 16); break; }
        uint8_t flags = cbid < cl->nobj ? cl->obj_flags[cbid] : 0;
        if (flags & CB_FLAG_REJECTED) {
            uint64_t st_val = 5ull | (!atomic_load(&cl->is_desktop_hi) ? XM2V_CB_HINT_UPGRADE_COMPUTE : 0ull);
            uint64_t r[2] = { st_val, 0 };
            sv_answer(cl, h.req, r, 16);
            break;
        }
        uint64_t *ids = malloc(((size_t)n + 1) * 8); struct sbuf **bufs = malloc(((size_t)n + 1) * sizeof *bufs);
        pthread_mutex_lock(&cl->buf_mu);
        for (uint64_t i = 0; i < n; i++) { uint64_t id = sv_u64(&P, &m); struct sbuf *b = id < cl->nobj ? cl->sbufs[id] : NULL; if (b && b->mem) { b->refs++; ids[nb] = id; bufs[nb++] = b; } }
        pthread_mutex_unlock(&cl->buf_mu);
        bool is_comp = (flags & CB_FLAG_COMPUTE) != 0;
        if (is_comp && !(flags & CB_FLAG_TIMED) && xm2v_command_buffer_status(o) >= 4) {
            cl->obj_flags[cbid] |= CB_FLAG_TIMED;
            uint64_t sub_ns = cl->obj_aux[cbid];
            if (sub_ns > 0) {
                struct timespec ts_now;
                clock_gettime(CLOCK_MONOTONIC, &ts_now);
                uint64_t now_ns = (uint64_t)ts_now.tv_sec * 1000000000ull + (uint64_t)ts_now.tv_nsec;
                uint64_t elapsed_us = (now_ns > sub_ns) ? ((now_ns - sub_ns) / 1000ull) : 1ull;
                if (elapsed_us > 2000ull) elapsed_us = 2000ull; /* align idle polling cap with wait_thread 2ms margin */
                compute_qos_record_exec(elapsed_us);
                sv_client_record_compute_us(cl, elapsed_us);
            }
        }
        bool hint = is_comp && !atomic_load(&cl->is_desktop_hi) && cl->self_throttle_hits >= 2;
        answer_status(cl, h.req, o, ids, bufs, nb, false, hint);
        free(ids); free(bufs);
        break;
    }
    case OP_xm2v_command_buffer_wait_until_completed: {
        uint64_t cbid = sv_u64(&P, &m);
        uint8_t flags = cbid < cl->nobj ? cl->obj_flags[cbid] : 0;
        if (flags & CB_FLAG_REJECTED) {
            uint64_t st_val = 5ull | (!atomic_load(&cl->is_desktop_hi) ? XM2V_CB_HINT_UPGRADE_COMPUTE : 0ull);
            uint64_t r[2] = { st_val, 0 };
            sv_answer(cl, h.req, r, 16);
            break;
        }
        struct wait_job *j = calloc(1, sizeof *j);
        j->req = h.req; j->cb = sv_obj(cl, cbid); j->timeout = sv_u64(&P, &m); uint64_t n = sv_count(&P, &m, 8);
        if (!j->cb || P.bad) { uint64_t r[2] = { 5, 0 }; sv_answer(cl, h.req, r, 16); free(j); break; }
        j->ids = malloc(((size_t)n + 1) * 8); j->bufs = malloc(((size_t)n + 1) * sizeof *j->bufs);
        pthread_mutex_lock(&cl->buf_mu);
        for (uint64_t i = 0; i < n; i++) { uint64_t id = sv_u64(&P, &m); struct sbuf *s = id < cl->nobj ? cl->sbufs[id] : NULL; if (s && s->mem) { s->refs++; j->ids[j->nb] = id; j->bufs[j->nb++] = s; } }
        pthread_mutex_unlock(&cl->buf_mu);
        bool is_comp = (flags & CB_FLAG_COMPUTE) != 0;
        j->is_compute = is_comp && !(flags & CB_FLAG_TIMED);
        j->upgrade_hint = is_comp && !atomic_load(&cl->is_desktop_hi) && cl->self_throttle_hits >= 2;
        j->submit_ns = (cbid < cl->nobj) ? cl->obj_aux[cbid] : 0;
        if (j->is_compute && cbid < cl->nobj) cl->obj_flags[cbid] |= CB_FLAG_TIMED;
        start_wait(cl, j);
        break;
    }
    case OP_xm2v_shared_event_wait_until: {
        struct wait_job *j = calloc(1, sizeof *j);
        j->req = h.req; j->ev = sv_obj(cl, sv_u64(&P, &m)); j->value = sv_u64(&P, &m); j->timeout = sv_u64(&P, &m);
        if (!j->ev || P.bad) { sv_answer_u64(cl, h.req, 0); free(j); break; }
        start_wait(cl, j);
        break;
    }
    case OP_xm2v_shared_event_notify: {
        void *ev = sv_obj(cl, sv_u64(&P, &m)); uint64_t value = sv_u64(&P, &m), token = sv_u64(&P, &m);
        struct notify_ctx *nc = malloc(sizeof *nc);
        if (!nc) break;
        nc->client_id = cl->client_id; nc->token = token;
        if (!ev || P.bad || !xm2v_shared_event_notify(ev, value, notified, nc)) { free(nc); sv_fail(cl, h.op); }
        break;
    }

    case OP_xm2v_render_encoder_new: {
        atomic_store(&cl->is_desktop_hi, true);
        uint64_t nid = sv_u64(&P, &m); void *cb = sv_obj(cl, sv_u64(&P, &m));
        Xm2vRenderPassDesc *d = sv_blob(&P, &m, sizeof *d);
        if (P.bad) { sv_short(cl, h.op); sv_clear(cl, nid); break; }
        for (int i = 0; i < 10; i++) {
            Xm2vRenderPassAttachment *a = i < 8 ? &d->color_attachments[i].at : i == 8 ? &d->depth : &d->stencil;
            a->texture = sv_tex(cl, sv_u64(&P, &m));
            a->resolve_texture = sv_tex(cl, sv_u64(&P, &m));
        }
        d->visibility_result_buffer = sv_obj(cl, sv_u64(&P, &m));
        void *o = cb && !P.bad && d->color_attachment_count <= 8 ? xm2v_render_encoder_new(cb, d) : NULL;
        sv_set(cl, nid, o, K_Xm2vRenderEncoder); if (!o) sv_fail(cl, h.op);
        break;
    }
    case OP_xm2v_render_encoder_set_viewports: case OP_xm2v_render_encoder_set_scissor_rects: {
        void *e = sv_obj(cl, sv_u64(&P, &m));
        uint64_t n = sv_count(&P, &m, h.op == OP_xm2v_render_encoder_set_viewports ? sizeof(Xm2vViewport) : sizeof(Xm2vScissorRect));
        if (P.bad || !e) { sv_null(cl, h.op, 0); break; }
        if (!(h.op == OP_xm2v_render_encoder_set_viewports ? xm2v_render_encoder_set_viewports(e, (void *)m, n)
                                                           : xm2v_render_encoder_set_scissor_rects(e, (void *)m, n))) sv_fail(cl, h.op);
        break;
    }
    case OP_xm2v_compute_encoder_set_bytes: case OP_xm2v_render_encoder_set_vertex_bytes: case OP_xm2v_render_encoder_set_fragment_bytes: {
        void *e = sv_obj(cl, sv_u64(&P, &m)); uint64_t index = sv_u64(&P, &m), len = sv_u64(&P, &m);
        if (P.bad || !e || sv_left(&P, m) < len) { sv_null(cl, h.op, 0); break; }
        bool ok = h.op == OP_xm2v_compute_encoder_set_bytes ? xm2v_compute_encoder_set_bytes(e, m, (size_t)len, (uint32_t)index) :
                  h.op == OP_xm2v_render_encoder_set_vertex_bytes ? xm2v_render_encoder_set_vertex_bytes(e, m, (size_t)len, (uint32_t)index) :
                                                                    xm2v_render_encoder_set_fragment_bytes(e, m, (size_t)len, (uint32_t)index);
        if (!ok) sv_fail(cl, h.op);
        break;
    }

#include "gen_server.inc"
    default:
        fprintf(stderr, "[%d c=%u] unknown op %u\n", getpid(), cl->client_id, h.op);
        if (h.req) sv_answer_u64(cl, h.req, 0);
    }
}

/* ---- Control-plane handler (client_id == 0 MUX_CTRL or dedicated --mgmt-sock) ---- */

static bool write_all_fd(int fd, const void *buf, size_t n) {
    const uint8_t *p = buf;
    while (n) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) return false;
        p += w; n -= (size_t)w;
    }
    return true;
}

static void reply_ctrl(int mgmt_fd, const struct xm2v_ctrl_ans *ans, const void *a, size_t an, const void *b, size_t bn) {
    if (mgmt_fd >= 0) {
        write_all_fd(mgmt_fd, ans, sizeof *ans);
        if (an) write_all_fd(mgmt_fd, a, an);
        if (bn) write_all_fd(mgmt_fd, b, bn);
    } else {
        sv_send_mux(0, MUX_CTRL, ans, sizeof *ans, a, an, b, bn);
    }
}

static void handle_ctrl_ex(int mgmt_fd, const uint8_t *buf, size_t len) {
    if (len < sizeof(struct xm2v_ctrl_hdr)) return;
    struct xm2v_ctrl_hdr ch;
    memcpy(&ch, buf, sizeof ch);
    const uint8_t *body = buf + sizeof ch;
    size_t blen = len - sizeof ch;
    if (ch.len > blen) return;

    struct xm2v_ctrl_ans ans = { .req_id = ch.req_id, .status = 0, .flags = 0, .len = 0 };

    switch (ch.op) {
    case CTRL_STREAM_START: {
        if (ch.len < sizeof(struct xm2v_ctrl_stream_start)) { ans.status = -EINVAL; break; }
        if (!g_dev) { ans.status = -EAGAIN; break; }
        struct xm2v_ctrl_stream_start req; memcpy(&req, body, sizeof req);
        struct xm2v_ctrl_stream_start_ans sa; memset(&sa, 0, sizeof sa);
        uint64_t pseq = 0;
        struct sv_tex_ref *pt = sreg_get_presented(NULL, &pseq);
        uint32_t dw = pt ? pt->width : 1280, dh = pt ? pt->height : 800;
        ans.status = nvenc_sink_start(g_dev, &req, dw, dh, &sa);
        if (ans.status == 0) {
            ans.len = sizeof sa;
            reply_ctrl(mgmt_fd, &ans, &sa, sizeof sa, NULL, 0);
            /* Immediately push cached desktop frame as IDR so static/idle desktops show frame 1 in <15ms */
            if (pt) {
                nvenc_sink_on_present(g_dev, pt->tex, dw, dh, pseq, 0);
                sv_tex_ref_release(pt);
            }
            return;
        }
        if (pt) sv_tex_ref_release(pt);
        break;
    }
    case CTRL_STREAM_HEARTBEAT: {
        if (ch.len < sizeof(struct xm2v_ctrl_stream_hb)) { ans.status = -EINVAL; break; }
        struct xm2v_ctrl_stream_hb req; memcpy(&req, body, sizeof req);
        struct xm2v_ctrl_stream_hb_ans ha; memset(&ha, 0, sizeof ha);
        ans.status = nvenc_sink_heartbeat(&req, &ha);
        if (ans.status == 0) {
            ans.len = sizeof ha;
            reply_ctrl(mgmt_fd, &ans, &ha, sizeof ha, NULL, 0);
            return;
        }
        break;
    }
    case CTRL_STREAM_STOP: {
        if (ch.len < sizeof(struct xm2v_ctrl_stream_stop)) { ans.status = -EINVAL; break; }
        struct xm2v_ctrl_stream_stop req; memcpy(&req, body, sizeof req);
        ans.status = nvenc_sink_stop(&req);
        break;
    }
    case CTRL_STREAM_IDR: {
        ans.status = nvenc_sink_force_idr();
        if (ans.status == 0 && g_dev) {
            uint64_t pseq = 0;
            struct sv_tex_ref *pt = sreg_get_presented(NULL, &pseq);
            if (pt) {
                nvenc_sink_on_present(g_dev, pt->tex, pt->width, pt->height, pseq, 0);
                sv_tex_ref_release(pt);
            }
        }
        break;
    }
    case CTRL_SCREENSHOT_REQ: {
        if (ch.len < sizeof(struct xm2v_ctrl_screenshot_req)) { ans.status = -EINVAL; break; }
        if (!g_dev) { ans.status = -ENODATA; break; }
        struct xm2v_ctrl_screenshot_req req; memcpy(&req, body, sizeof req);
        struct sv_tex_ref *pt = sreg_get_presented(NULL, NULL);
        if (!pt) { ans.status = -ENODATA; break; }
        uint8_t *img = NULL; size_t img_len = 0; uint32_t w = 0, h = 0;
        bool ok = xm2v_screenshot_encode(g_dev, pt->tex, req.format ? req.format : XM2V_IMG_JPEG,
                                         req.quality, req.max_w, req.max_h, &img, &img_len, &w, &h);
        sv_tex_ref_release(pt);
        if (!ok || !img) { free(img); ans.status = -EIO; break; }
        atomic_fetch_add(&g_screenshots_served, 1);
        struct xm2v_ctrl_screenshot_ans sa = { .width = w, .height = h, .format = req.format ? req.format : XM2V_IMG_JPEG, .pad = 0, .img_bytes = img_len };
        ans.len = sizeof sa + img_len;
        reply_ctrl(mgmt_fd, &ans, &sa, sizeof sa, img, img_len);
        free(img);
        return;
    }
    case CTRL_SET_MODE: {
        if (ch.len < sizeof(struct xm2v_ctrl_set_mode)) { ans.status = -EINVAL; break; }
        struct xm2v_ctrl_set_mode req; memcpy(&req, body, sizeof req);
        atomic_store(&g_mode_flags, req.flags);
        ans.flags = (uint32_t)req.flags;
        break;
    }
    case CTRL_SET_QUOTA: {
        if (ch.len < sizeof(struct xm2v_ctrl_set_quota)) { ans.status = -EINVAL; break; }
        struct xm2v_ctrl_set_quota req; memcpy(&req, body, sizeof req);
        vram_quota_set_limit(req.vram_quota_bytes);
        break;
    }
    case CTRL_INJECT_HANG: {
        if (!g_enable_test_hooks) { ans.status = -EPERM; break; }
        uint32_t cnt = 1;
        if (ch.len >= sizeof(struct xm2v_ctrl_inject_hang)) {
            struct xm2v_ctrl_inject_hang req; memcpy(&req, body, sizeof req);
            if (req.count > 0 && req.count <= 16) cnt = req.count;
        }
        reply_ctrl(mgmt_fd, &ans, NULL, 0, NULL, 0);
        if (mgmt_fd < 0) usleep(15000);
        for (uint32_t i = 0; i < cnt; i++) record_gpu_hang_event("injected test hang");
        return;
    }
    case CTRL_STATS_REQ: {
        struct xm2v_ctrl_stats st; memset(&st, 0, sizeof st);
        st.sandbox_id = g_sandbox_id;
        st.active_clients = atomic_load(&g_active_clients);
        st.total_clients_opened = atomic_load(&g_total_clients_opened);
        st.live_objects = atomic_load(&g_live_objects);
        st.presented_frames = atomic_load(&g_presented_frames);
        st.screenshots_served = atomic_load(&g_screenshots_served);
        st.mode_flags = (uint32_t)atomic_load(&g_mode_flags);
        sreg_get_stats(&st.surface_reg_entries, &st.surface_import_hits, &st.surface_import_misses, &st.shared_events_active);
        nvenc_sink_get_stats(&st.stream_state, &st.nvenc_active, &st.export_ring_allocated, &st.encoded_frames, &st.last_frame_crc);
        Xm2vShaderCacheStats sc; memset(&sc, 0, sizeof sc);
        if (g_dev && xm2v_device_shader_cache_stats(g_dev, &sc)) {
            st.shader_hits = sc.hits;
            st.shader_misses = sc.misses;
            st.shader_writes = sc.writes;
            st.shader_evictions = sc.evictions;
            st.shader_driver_loads = sc.driver_loads;
        }
        vram_quota_get_stats(&st.vram_used_bytes, &st.vram_quota_bytes, &st.vram_peak_bytes, &st.vram_quota_rejects);
        st.hang_trips = atomic_load(&g_hang_trips);
        st.circuit_tripped = atomic_load(&g_circuit_tripped) ? 1u : 0u;
        compute_qos_get_stats(&st.compute_dispatches, &st.compute_time_us_total,
                              &st.compute_time_us_window, &st.compute_throttle_events,
                              &st.compute_dispatch_rejects, &st.compute_upgrade_hint);
        ans.len = sizeof st;
        reply_ctrl(mgmt_fd, &ans, &st, sizeof st, NULL, 0);
        return;
    }
    default:
        ans.status = -ENOSYS;
    }
    reply_ctrl(mgmt_fd, &ans, NULL, 0, NULL, 0);
}

static void handle_ctrl(const uint8_t *buf, size_t len) {
    handle_ctrl_ex(-1, buf, len);
}

static void *mgmt_sock_thread(void *unused) {
    (void)unused;
    for (;;) {
        int cfd = accept(g_mgmt_ls, NULL, NULL);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            return NULL;
        }
        struct xm2v_ctrl_hdr ch;
        if (!rd_all(cfd, &ch, sizeof ch) || ch.len > (16u << 20)) { close(cfd); continue; }
        uint8_t *buf = malloc(sizeof ch + (size_t)ch.len);
        if (!buf) { close(cfd); continue; }
        memcpy(buf, &ch, sizeof ch);
        if (ch.len && !rd_all(cfd, buf + sizeof ch, (size_t)ch.len)) { free(buf); close(cfd); continue; }
        handle_ctrl_ex(cfd, buf, sizeof ch + (size_t)ch.len);
        free(buf);
        close(cfd);
    }
}

static bool start_mgmt_sock(void) {
    if (!g_mgmt_sock_path || !g_mgmt_sock_path[0]) return true;
    unlink(g_mgmt_sock_path);
    int ls = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (ls < 0) return false;
    struct sockaddr_un un;
    memset(&un, 0, sizeof un);
    un.sun_family = AF_UNIX;
    snprintf(un.sun_path, sizeof un.sun_path, "%.*s", (int)(sizeof un.sun_path - 1), g_mgmt_sock_path);
    if (bind(ls, (struct sockaddr *)&un, sizeof un) < 0 || listen(ls, 32) < 0) {
        perror("mgmt_sock bind");
        close(ls);
        return false;
    }
    g_mgmt_ls = ls;
    if (pthread_create(&g_mgmt_th, NULL, mgmt_sock_thread, NULL) == 0) {
        g_mgmt_started = true;
        pthread_detach(g_mgmt_th);
        return true;
    }
    close(ls); g_mgmt_ls = -1;
    return false;
}

static void stop_mgmt_sock(void) {
    if (g_mgmt_ls >= 0) {
        shutdown(g_mgmt_ls, SHUT_RDWR);
        close(g_mgmt_ls);
        g_mgmt_ls = -1;
    }
    if (g_mgmt_sock_path && g_mgmt_sock_path[0]) unlink(g_mgmt_sock_path);
}

/* ---- Per-client FIFO ordered worker pool ---- */

static void enqueue_ready_locked(struct sv_client *cl) {
    cl->ready_next = NULL;
    if (atomic_load(&cl->is_desktop_hi)) {
        if (ready_hi_tail) ready_hi_tail->ready_next = cl; else ready_hi_head = cl;
        ready_hi_tail = cl;
    } else {
        if (ready_lo_tail) ready_lo_tail->ready_next = cl; else ready_lo_head = cl;
        ready_lo_tail = cl;
    }
}

static void enqueue_client_msg(struct sv_client *cl, struct sv_msg *msg) {
    pthread_mutex_lock(&pool_mu);
    msg->next = NULL;
    if (cl->q_tail) cl->q_tail->next = msg; else cl->q_head = msg;
    cl->q_tail = msg;
    if (!cl->in_pool) {
        cl->in_pool = true;
        enqueue_ready_locked(cl);
        pthread_cond_signal(&pool_cv);
    }
    pthread_mutex_unlock(&pool_mu);
}

static void *worker_pool_thread(void *unused) {
    (void)unused;
    for (;;) {
        pthread_mutex_lock(&pool_mu);
        while (!ready_hi_head && !ready_lo_head && !pool_shutdown) pthread_cond_wait(&pool_cv, &pool_mu);
        if (!ready_hi_head && !ready_lo_head && pool_shutdown) {
            pthread_mutex_unlock(&pool_mu);
            return NULL;
        }
        struct sv_client *cl;
        if (ready_hi_head) {
            cl = ready_hi_head;
            ready_hi_head = cl->ready_next;
            if (!ready_hi_head) ready_hi_tail = NULL;
        } else {
            cl = ready_lo_head;
            ready_lo_head = cl->ready_next;
            if (!ready_lo_head) ready_lo_tail = NULL;
        }
        cl->ready_next = NULL;

        for (;;) {
            struct sv_msg *m = cl->q_head;
            if (!m) {
                cl->in_pool = false;
                break;
            }
            cl->q_head = m->next;
            if (!cl->q_head) cl->q_tail = NULL;
            pthread_mutex_unlock(&pool_mu);

            if (m->is_close) {
                free(m);
                /* Drain any residual messages if any (none should follow CLOSE) */
                pthread_mutex_lock(&pool_mu);
                struct sv_msg *rem = cl->q_head;
                cl->q_head = cl->q_tail = NULL;
                cl->in_pool = false;
                pthread_mutex_unlock(&pool_mu);
                while (rem) {
                    struct sv_msg *nx = rem->next;
                    free(rem->payload);
                    free(rem);
                    rem = nx;
                }
                sv_client_begin_destroy(cl);
                pthread_mutex_lock(&pool_mu);
                break;
            }
            dispatch_msg(cl, &m->hdr, m->payload);
            free(m->payload);
            free(m);
            pthread_mutex_lock(&pool_mu);
            /* Yield low-priority compute client between messages if a desktop client is waiting */
            if (!atomic_load(&cl->is_desktop_hi) && ready_hi_head && cl->q_head) {
                enqueue_ready_locked(cl);
                break;
            }
        }
        pthread_mutex_unlock(&pool_mu);
    }
}

/* ---- Stream reassembly per client ---- */

static bool feed_client_bytes(struct sv_client *cl, const uint8_t *p, size_t n) {
    while (n) {
        if (!cl->have_hdr) {
            size_t need = sizeof(struct xr_hdr) - cl->hdr_have;
            size_t k = n < need ? n : need;
            memcpy(cl->hdr_buf + cl->hdr_have, p, k);
            cl->hdr_have += k; p += k; n -= k;
            if (cl->hdr_have < sizeof(struct xr_hdr)) continue;
            memcpy(&cl->cur_hdr, cl->hdr_buf, sizeof(struct xr_hdr));
            cl->hdr_have = 0;
            if (cl->cur_hdr.len > XR_MAX_MSG) {
                fprintf(stderr, "[%d c=%u] oversize msg %llu\n", getpid(), cl->client_id, (unsigned long long)cl->cur_hdr.len);
                return false;
            }
            cl->have_hdr = true;
            cl->reasm_have = 0;
            if (cl->cur_hdr.len > 0) {
                cl->reasm_buf = malloc((size_t)cl->cur_hdr.len + 16);
                if (!cl->reasm_buf) return false;
            } else {
                cl->reasm_buf = calloc(1, 16);
            }
        }
        if (cl->cur_hdr.len > cl->reasm_have) {
            size_t need = (size_t)cl->cur_hdr.len - cl->reasm_have;
            size_t k = n < need ? n : need;
            memcpy(cl->reasm_buf + cl->reasm_have, p, k);
            cl->reasm_have += k; p += k; n -= k;
            if (cl->reasm_have < cl->cur_hdr.len) continue;
        }
        memset(cl->reasm_buf + cl->cur_hdr.len, 0, 8);
        struct sv_msg *msg = calloc(1, sizeof *msg);
        msg->hdr = cl->cur_hdr;
        msg->payload = cl->reasm_buf;
        cl->reasm_buf = NULL;
        cl->have_hdr = false;
        cl->reasm_have = 0;
        enqueue_client_msg(cl, msg);
    }
    return true;
}

static struct sv_client *client_open(uint32_t cid) {
    if (!cid || cid >= MAX_CLIENTS) return NULL;
    if (clients[cid]) return clients[cid];
    struct sv_client *cl = calloc(1, sizeof *cl);
    if (!cl) return NULL;
    cl->client_id = cid;
    cl->instance_id = atomic_fetch_add(&g_next_client_instance, 1) + 1;
    pthread_mutex_init(&cl->buf_mu, NULL);
    pthread_mutex_init(&cl->wait_mu, NULL);
    pthread_mutex_init(&cl->qos_mu, NULL);
    clients[cid] = cl;
    atomic_fetch_add(&g_active_clients, 1);
    atomic_fetch_add(&g_total_clients_opened, 1);
    return cl;
}

static void client_close_async(uint32_t cid) {
    if (!cid || cid >= MAX_CLIENTS || !clients[cid]) return;
    struct sv_client *cl = clients[cid];
    clients[cid] = NULL;
    free(cl->reasm_buf); cl->reasm_buf = NULL;
    struct sv_msg *m = calloc(1, sizeof *m);
    m->is_close = true;
    enqueue_client_msg(cl, m);
}

static void serve_sandbox(const struct xr_hello *pre_hello) {
    struct xr_hello req;
    if (pre_hello) {
        req = *pre_hello;
    } else {
        if (!rd_all(net_fd, &req, sizeof req)) return;
    }
    if (req.magic != XM2V_MUX_MAGIC || req.version != XR_VERSION) {
        fprintf(stderr, "[%d] bad hello magic=0x%x version=%u (want M2V8 v%u)\n", getpid(), req.magic, req.version, XR_VERSION);
        return;
    }
    g_sandbox_id = req.sandbox_id;

    g_dev = xm2v_device_open(loader, icd, cache);
    if (!g_dev) {
        fprintf(stderr, "[%d] sandbox %llu device_open failed: %s\n", getpid(), (unsigned long long)g_sandbox_id, xm2v_last_error());
        return;
    }

    sreg_init();
    nvenc_sink_init();

    struct xr_hello ack = {
        .magic = XM2V_MUX_MAGIC,
        .version = XR_VERSION,
        .caps = req.caps & g_worker_caps,
        .sandbox_id = g_sandbox_id,
        .max_clients = MAX_CLIENTS,
        .flags = req.flags,
    };
    if (g_use_quic) {
        if (g_qapi.server_start(g_qconn, &ack, sizeof ack) != 0) goto cleanup;
    } else {
        pthread_mutex_lock(&tx_mu);
        const uint8_t *ap = (const uint8_t *)&ack; size_t al = sizeof ack;
        while (al) {
            ssize_t w = send(net_fd, ap, al, MSG_NOSIGNAL);
            if (w < 0 && errno == EINTR) continue;
            if (w <= 0) { net_closed = true; break; }
            ap += w; al -= (size_t)w;
        }
        pthread_mutex_unlock(&tx_mu);
        if (net_closed) goto cleanup;
    }

    int nthreads = 4;
    const char *env_t = getenv("XM2V_WORKER_THREADS");
    if (env_t && atoi(env_t) >= 1 && atoi(env_t) <= 32) nthreads = atoi(env_t);
    g_worker_nthreads = nthreads;
    pthread_t *pool = calloc((size_t)nthreads, sizeof *pool);
    pool_shutdown = false;
    for (int i = 0; i < nthreads; i++) pthread_create(&pool[i], NULL, worker_pool_thread, NULL);

    size_t fcap = 1 << 20;
    uint8_t *fbuf = malloc(fcap);
    for (;;) {
        uint32_t cid = 0, mtype = 0;
        size_t flen = 0;
        if (g_use_quic) {
            int rc = g_qapi.recv_frame(g_qconn, &cid, &mtype, fbuf, fcap, &flen);
            if (rc == -EMSGSIZE && flen <= XR_MAX_MSG) {
                uint8_t *nb = realloc(fbuf, flen);
                if (!nb) break;
                fbuf = nb; fcap = flen;
                rc = g_qapi.recv_frame(g_qconn, &cid, &mtype, fbuf, fcap, &flen);
            }
            if (rc != 0) break;
            atomic_fetch_add(&st_bytes, (unsigned long)(sizeof(struct xm2v_mux_hdr) + flen));
        } else {
            struct xm2v_mux_hdr mh;
            if (!rd_all(net_fd, &mh, sizeof mh)) break;
            if (mh.len > XR_MAX_MSG) {
                fprintf(stderr, "[%d] oversize mux frame %llu\n", getpid(), (unsigned long long)mh.len);
                break;
            }
            if (mh.len > fcap) {
                size_t nc = (size_t)mh.len;
                uint8_t *nb = realloc(fbuf, nc);
                if (!nb) break;
                fbuf = nb; fcap = nc;
            }
            if (mh.len && !rd_all(net_fd, fbuf, (size_t)mh.len)) break;
            cid = mh.client_id;
            mtype = XM2V_MUX_TYPE(mh.type_flags);
            flen = (size_t)mh.len;
        }

        if (mtype == MUX_CTRL && cid == 0) {
            handle_ctrl(fbuf, flen);
        } else if (mtype == MUX_OPEN) {
            client_open(cid);
        } else if (mtype == MUX_CLOSE) {
            client_close_async(cid);
        } else if (mtype == MUX_DATA && cid > 0 && cid < MAX_CLIENTS) {
            struct sv_client *cl = clients[cid];
            if (!cl) cl = client_open(cid);
            if (cl && flen) {
                if (!feed_client_bytes(cl, fbuf, flen)) {
                    client_close_async(cid);
                }
            }
        }
    }
    free(fbuf);

    /* Graceful drain & teardown for all active clients (0-leak shutdown) */
    for (uint32_t cid = 1; cid < MAX_CLIENTS; cid++) {
        if (clients[cid]) client_close_async(cid);
    }
    pthread_mutex_lock(&pool_mu);
    pool_shutdown = true;
    pthread_cond_broadcast(&pool_cv);
    pthread_mutex_unlock(&pool_mu);
    for (int i = 0; i < nthreads; i++) pthread_join(pool[i], NULL);
    free(pool);

    /* Wait for any detached wait_threads finishing deferred client teardown before releasing g_dev */
    pthread_mutex_lock(&destroy_mu);
    while (g_pending_destroys > 0) pthread_cond_wait(&destroy_cv, &destroy_mu);
    pthread_mutex_unlock(&destroy_mu);

cleanup:
    nvenc_sink_shutdown();
    sreg_destroy();
    if (g_dev) { xm2v_device_release(g_dev); g_dev = NULL; }
    if (stats_on) {
        fprintf(stderr, "[%d] sandbox %llu exit: %lu msgs, %lu bytes, %lu answers, live_objects=%llu\n",
                getpid(), (unsigned long long)g_sandbox_id, atomic_load(&st_msgs), atomic_load(&st_bytes),
                atomic_load(&st_answers), (unsigned long long)atomic_load(&g_live_objects));
    }
}

static bool tenant_cn_matches(const char *peer_cn, uint64_t sandbox_id) {
    if (!peer_cn || !peer_cn[0]) return false;
    char want[64];
    snprintf(want, sizeof want, "sandbox-%llu", (unsigned long long)sandbox_id);
    return strcmp(peer_cn, want) == 0;
}

int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s [ADDRESS:]PORT LOADER ICD_JSON [CACHE_DIR] [--single] [--transport tcp|quic --ca CA --cert CERT --key KEY] [--allow-any-cn]\n", argv[0]);
        return 2;
    }
    char addr[64] = "127.0.0.1"; const char *port = argv[1], *colon = strrchr(argv[1], ':');
    if (colon) { snprintf(addr, sizeof addr, "%.*s", (int)(colon - argv[1]), argv[1]); port = colon + 1; }
    loader = argv[2]; icd = argv[3];
    bool single = false, allow_any_cn = false;
    uint64_t vram_quota_mb = 0;
    uint64_t compute_budget_ms = 0;
    uint64_t max_compute_groups = 0;
    const char *tls_ca = NULL, *tls_cert = NULL, *tls_key = NULL;
    for (int i = 4; i < argc; i++) {
        if (strcmp(argv[i], "--single") == 0) single = true;
        else if (strcmp(argv[i], "--allow-any-cn") == 0) allow_any_cn = true;
        else if (strcmp(argv[i], "--enable-test-hooks") == 0) g_enable_test_hooks = true;
        else if (strcmp(argv[i], "--vram-quota-mb") == 0 && i + 1 < argc) vram_quota_mb = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--compute-budget-ms") == 0 && i + 1 < argc) compute_budget_ms = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--max-compute-groups") == 0 && i + 1 < argc) max_compute_groups = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--hang-timeout-ms") == 0 && i + 1 < argc) g_hang_timeout_ms = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--hang-threshold") == 0 && i + 1 < argc) g_hang_threshold = (uint32_t)strtoul(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--mgmt-sock") == 0 && i + 1 < argc) g_mgmt_sock_path = argv[++i];
        else if (strcmp(argv[i], "--sandbox-id") == 0 && i + 1 < argc) g_sandbox_id = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--transport") == 0 && i + 1 < argc) g_use_quic = (strcmp(argv[++i], "quic") == 0);
        else if (strcmp(argv[i], "--ca") == 0 && i + 1 < argc) tls_ca = argv[++i];
        else if (strcmp(argv[i], "--cert") == 0 && i + 1 < argc) tls_cert = argv[++i];
        else if (strcmp(argv[i], "--key") == 0 && i + 1 < argc) tls_key = argv[++i];
        else cache = argv[i];
    }
    vram_quota_init(vram_quota_mb << 20);
    compute_qos_init(compute_budget_ms, max_compute_groups);
    stats_on = getenv("XM2V_STATS") != NULL;
    signal(SIGPIPE, SIG_IGN);
    signal(SIGCHLD, SIG_IGN);

    if (g_use_quic) {
        if (!tls_ca || !tls_cert || !tls_key) {
            fprintf(stderr, "xm2v-server: --transport quic requires --ca, --cert, and --key\n");
            return 2;
        }
        if (!xm2v_quic_load(&g_qapi, getenv("XM2V_QUIC_LIB"))) return 1;
        char bind_addr[96], errbuf[256] = { 0 };
        snprintf(bind_addr, sizeof bind_addr, "%s:%s", addr, port);
        xm2v_qlistener_t qln = g_qapi.listen(bind_addr, tls_ca, tls_cert, tls_key, errbuf, sizeof errbuf);
        if (!qln) {
            fprintf(stderr, "xm2v-server: QUIC listen %s failed: %s\n", bind_addr, errbuf);
            return 1;
        }
        if (!start_mgmt_sock()) { g_qapi.listener_close(qln); return 1; }
        fprintf(stderr, "xm2v-server (v8 QUIC/mTLS single-sandbox worker): %s, %s\n", bind_addr, icd);
        for (;;) {
            struct xr_hello req;
            memset(&req, 0, sizeof req);
            char peer_cn[128] = { 0 };
            xm2v_qconn_t qc = g_qapi.accept(qln, &req, sizeof req, peer_cn, sizeof peer_cn, errbuf, sizeof errbuf);
            if (!qc) {
                if (atomic_load(&g_circuit_tripped)) break;
                fprintf(stderr, "xm2v-server: QUIC accept warning (retrying): %s\n", errbuf);
                if (strstr(errbuf, "closed") || strstr(errbuf, "invalid listener")) break;
                continue;
            }
            if (req.magic != XM2V_MUX_MAGIC || req.version != XR_VERSION) {
                fprintf(stderr, "[%d] QUIC bad hello from CN=%s\n", getpid(), peer_cn);
                g_qapi.close(qc);
                continue;
            }
            if (!allow_any_cn && !tenant_cn_matches(peer_cn, req.sandbox_id)) {
                fprintf(stderr, "[%d] QUIC REJECT tenant mismatch: cert CN='%s' != sandbox-%llu\n",
                        getpid(), peer_cn, (unsigned long long)req.sandbox_id);
                g_qapi.close(qc);
                continue;
            }
            g_qconn = qc;
            serve_sandbox(&req);
            g_qapi.close(g_qconn);
            g_qconn = 0;
            if (atomic_load(&g_circuit_tripped)) {
                stop_mgmt_sock();
                g_qapi.listener_close(qln);
                return XM2V_EXIT_GPU_HANG;
            }
            if (single) break;
        }
        stop_mgmt_sock();
        g_qapi.listener_close(qln);
        return atomic_load(&g_circuit_tripped) ? XM2V_EXIT_GPU_HANG : 0;
    }

    int ls = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in sa = { .sin_family = AF_INET, .sin_port = htons((uint16_t)atoi(port)) };
    if (inet_pton(AF_INET, addr, &sa.sin_addr) != 1) { fprintf(stderr, "%s is not an IPv4 address\n", addr); return 2; }
    if (bind(ls, (void *)&sa, sizeof sa) || listen(ls, 64)) { perror("bind"); return 1; }
    g_tcp_ls = ls;
    if (single && !start_mgmt_sock()) { close(ls); g_tcp_ls = -1; return 1; }
    fprintf(stderr, "xm2v-server (v8 single-sandbox worker): %s:%s, %s\n", addr, port, icd);

    for (;;) {
        int cfd = accept(ls, NULL, NULL);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            if (atomic_load(&g_circuit_tripped)) { stop_mgmt_sock(); close(ls); g_tcp_ls = -1; return XM2V_EXIT_GPU_HANG; }
            perror("accept");
            return 1;
        }
        if (single) {
            net_fd = cfd;
            net_closed = false;
            setsockopt(net_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
            int sz = 4 << 20; setsockopt(net_fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof sz); setsockopt(net_fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof sz);
            serve_sandbox(NULL);
            close(net_fd);
            net_fd = -1;
            if (atomic_load(&g_circuit_tripped)) { stop_mgmt_sock(); close(ls); return XM2V_EXIT_GPU_HANG; }
            if (!g_mgmt_sock_path) { close(ls); return 0; }
            continue;
        }
        pid_t p = fork();
        if (p) { close(cfd); continue; }
        close(ls);
        net_fd = cfd;
        setsockopt(net_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        int sz = 4 << 20; setsockopt(net_fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof sz); setsockopt(net_fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof sz);
        serve_sandbox(NULL);
        close(net_fd);
        return atomic_load(&g_circuit_tripped) ? XM2V_EXIT_GPU_HANG : 0;
    }
}
