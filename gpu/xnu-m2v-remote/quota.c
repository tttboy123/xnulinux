// SPDX-License-Identifier: GPL-2.0-or-later
#include <pthread.h>
#include <limits.h>
#include <string.h>
#include <time.h>
#include "quota.h"

static pthread_mutex_t g_qmu = PTHREAD_MUTEX_INITIALIZER;
static uint64_t g_vram_quota = 0; /* 0 = unlimited */
static uint64_t g_vram_used = 0;
static uint64_t g_vram_peak = 0;
static uint64_t g_vram_rejects = 0;

void vram_quota_init(uint64_t quota_bytes) {
    pthread_mutex_lock(&g_qmu);
    g_vram_quota = quota_bytes;
    g_vram_used = 0;
    g_vram_peak = 0;
    g_vram_rejects = 0;
    pthread_mutex_unlock(&g_qmu);
}

void vram_quota_set_limit(uint64_t quota_bytes) {
    pthread_mutex_lock(&g_qmu);
    g_vram_quota = quota_bytes;
    pthread_mutex_unlock(&g_qmu);
}

bool vram_quota_try_alloc(uint64_t bytes) {
    if (!bytes) return true;
    pthread_mutex_lock(&g_qmu);
    if (bytes == UINT64_MAX || bytes > UINT64_MAX - g_vram_used) {
        g_vram_rejects++;
        pthread_mutex_unlock(&g_qmu);
        return false;
    }
    uint64_t next = g_vram_used + bytes;
    if (g_vram_quota > 0 && next > g_vram_quota) {
        g_vram_rejects++;
        pthread_mutex_unlock(&g_qmu);
        return false;
    }
    g_vram_used = next;
    if (next > g_vram_peak) g_vram_peak = next;
    pthread_mutex_unlock(&g_qmu);
    return true;
}

void vram_quota_free(uint64_t bytes) {
    if (!bytes) return;
    pthread_mutex_lock(&g_qmu);
    g_vram_used = (bytes >= g_vram_used) ? 0 : (g_vram_used - bytes);
    pthread_mutex_unlock(&g_qmu);
}

/* Complete Metal pixel format block/byte table matching client.c xr_fmt_block. */
static void fmt_block_info(uint64_t fmt, uint32_t *bw, uint32_t *bh, uint32_t *bpb) {
    *bw = 1; *bh = 1; *bpb = 4;
    switch (fmt) {
    case 1: case 10: case 11: case 12: case 13: case 14: case 253:
        *bpb = 1; return;
    case 20: case 22: case 23: case 24: case 25: case 30: case 31: case 32: case 33: case 34:
    case 40: case 41: case 42: case 43: case 250:
        *bpb = 2; return;
    case 53: case 54: case 55: case 60: case 62: case 63: case 64: case 65:
    case 70: case 71: case 72: case 73: case 74: case 80: case 81:
    case 90: case 91: case 92: case 93: case 94: case 252: case 255: case 260:
        *bpb = 4; return;
    case 95: case 96: case 97: case 98: case 99:
        *bpb = 6; return;
    case 103: case 104: case 105: case 110: case 112: case 113: case 114: case 115:
    case 261: case 552: case 553:
        *bpb = 8; return;
    case 120: case 121: case 122:
        *bpb = 12; return;
    case 123: case 124: case 125:
        *bpb = 16; return;
    case 130: case 131: case 140: case 141: case 170: case 172: case 180: case 181: case 182: case 183:
        *bw = 4; *bh = 4; *bpb = 8; return;
    case 132: case 133: case 134: case 135: case 142: case 143: case 150: case 151: case 152: case 153:
    case 174: case 176: case 178: case 179: case 186: case 204: case 222:
        *bw = 4; *bh = 4; *bpb = 16; return;
    case 187: case 205: case 223: *bw = 5; *bh = 4; *bpb = 16; return;
    case 188: case 206: case 224: *bw = 5; *bh = 5; *bpb = 16; return;
    case 189: case 207: case 225: *bw = 6; *bh = 5; *bpb = 16; return;
    case 190: case 208: case 226: *bw = 6; *bh = 6; *bpb = 16; return;
    case 192: case 210: case 228: *bw = 8; *bh = 5; *bpb = 16; return;
    case 193: case 211: case 229: *bw = 8; *bh = 6; *bpb = 16; return;
    case 194: case 212: case 230: *bw = 8; *bh = 8; *bpb = 16; return;
    case 195: case 213: case 231: *bw = 10; *bh = 5; *bpb = 16; return;
    case 196: case 214: case 232: *bw = 10; *bh = 6; *bpb = 16; return;
    case 197: case 215: case 233: *bw = 10; *bh = 8; *bpb = 16; return;
    case 198: case 216: case 234: *bw = 10; *bh = 10; *bpb = 16; return;
    case 199: case 217: case 235: *bw = 12; *bh = 10; *bpb = 16; return;
    case 200: case 218: case 236: *bw = 12; *bh = 12; *bpb = 16; return;
    case 240: case 241: *bw = 2; *bh = 1; *bpb = 4; return;
    default:
        *bpb = 4; return;
    }
}

static bool mul_u64(uint64_t a, uint64_t b, uint64_t *out) {
    return !__builtin_mul_overflow(a, b, out);
}

uint64_t vram_estimate_texture_bytes(const Xm2vTextureDesc *d) {
    if (!d) return 0;
    uint32_t bw = 1, bh = 1, bpb = 4;
    fmt_block_info(d->pixel_format, &bw, &bh, &bpb);
    uint64_t w = d->width ? d->width : 1;
    uint64_t h = d->height ? d->height : 1;
    uint64_t depth = d->depth ? d->depth : 1;
    uint64_t layers = d->array_length ? d->array_length : 1;
    if (d->texture_type == 5 /* Cube */ || d->texture_type == 6 /* CubeArray */) {
        if (!mul_u64(layers, 6, &layers)) return UINT64_MAX;
    }
    uint64_t samples = d->sample_count ? d->sample_count : 1;
    uint64_t mips = d->mipmap_level_count ? d->mipmap_level_count : 1;
    if (mips > 32) return UINT64_MAX;

    uint64_t total = 0;
    for (uint64_t m = 0; m < mips; m++) {
        uint64_t mw = (w >> m) ? (w >> m) : 1;
        uint64_t mh = (h >> m) ? (h >> m) : 1;
        uint64_t md = (depth >> m) ? (depth >> m) : 1;
        if (mw > UINT64_MAX - bw || mh > UINT64_MAX - bh) return UINT64_MAX;
        uint64_t bx = (mw + bw - 1) / bw;
        uint64_t by = (mh + bh - 1) / bh;
        uint64_t lvl = 0;
        if (!mul_u64(bx, by, &lvl) ||
            !mul_u64(lvl, (uint64_t)bpb, &lvl) ||
            !mul_u64(lvl, md, &lvl) ||
            !mul_u64(lvl, layers, &lvl) ||
            !mul_u64(lvl, samples, &lvl)) {
            return UINT64_MAX;
        }
        if (__builtin_add_overflow(total, lvl, &total)) return UINT64_MAX;
    }
    return total;
}

void vram_quota_get_stats(uint64_t *used, uint64_t *quota, uint64_t *peak, uint64_t *rejects) {
    pthread_mutex_lock(&g_qmu);
    if (used)    *used    = g_vram_used;
    if (quota)   *quota   = g_vram_quota;
    if (peak)    *peak    = g_vram_peak;
    if (rejects) *rejects = g_vram_rejects;
    pthread_mutex_unlock(&g_qmu);
}

/* ---- Layer 2: Same-card Compute QoS Guardrail ---- */

#define QOS_BUCKETS 10 /* 10 x 100ms = 1.0s sliding window */

static pthread_mutex_t g_cmu = PTHREAD_MUTEX_INITIALIZER;
static uint64_t g_compute_budget_us = 0;       /* 0 = unlimited (Compute Pool Card B) */
static uint64_t g_max_dispatch_groups = 0;     /* 0 = unlimited */
static uint64_t g_comp_dispatches = 0;
static uint64_t g_comp_time_us_total = 0;
static uint64_t g_comp_throttle_events = 0;
static uint64_t g_comp_dispatch_rejects = 0;
static uint32_t g_comp_upgrade_hint = 0;
static uint64_t g_bucket_us[QOS_BUCKETS];
static uint64_t g_bucket_tick[QOS_BUCKETS];

static uint64_t qos_now_tick100ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 10ull + (uint64_t)(ts.tv_nsec / 100000000L);
}

static uint64_t qos_window_us_locked(uint64_t now_tick) {
    uint64_t sum = 0;
    for (int i = 0; i < QOS_BUCKETS; i++) {
        if (g_bucket_tick[i] > 0 && now_tick >= g_bucket_tick[i] && (now_tick - g_bucket_tick[i]) < QOS_BUCKETS) {
            sum += g_bucket_us[i];
        }
    }
    return sum;
}

void compute_qos_init(uint64_t budget_ms_per_sec, uint64_t max_dispatch_groups) {
    pthread_mutex_lock(&g_cmu);
    g_compute_budget_us = budget_ms_per_sec * 1000ull;
    g_max_dispatch_groups = max_dispatch_groups;
    g_comp_dispatches = 0;
    g_comp_time_us_total = 0;
    g_comp_throttle_events = 0;
    g_comp_dispatch_rejects = 0;
    g_comp_upgrade_hint = 0;
    memset(g_bucket_us, 0, sizeof g_bucket_us);
    memset(g_bucket_tick, 0, sizeof g_bucket_tick);
    pthread_mutex_unlock(&g_cmu);
}

bool compute_qos_check_dispatch(uint64_t total_groups) {
    pthread_mutex_lock(&g_cmu);
    if (g_max_dispatch_groups > 0 && total_groups > g_max_dispatch_groups) {
        g_comp_dispatch_rejects++;
        g_comp_upgrade_hint = 1;
        pthread_mutex_unlock(&g_cmu);
        return false;
    }
    g_comp_dispatches++;
    pthread_mutex_unlock(&g_cmu);
    return true;
}

uint64_t compute_qos_budget_us(void) {
    pthread_mutex_lock(&g_cmu);
    uint64_t b = g_compute_budget_us;
    pthread_mutex_unlock(&g_cmu);
    return b;
}

uint32_t compute_qos_before_submit(void) {
    pthread_mutex_lock(&g_cmu);
    if (g_compute_budget_us == 0) {
        pthread_mutex_unlock(&g_cmu);
        return 0;
    }
    uint64_t now = qos_now_tick100ms();
    uint64_t used = qos_window_us_locked(now);
    uint32_t backoff_ms = 0;
    if (used >= g_compute_budget_us) {
        uint64_t over_ms = (used - g_compute_budget_us) / 1000ull;
        backoff_ms = (uint32_t)(25ull + over_ms / 2ull);
        if (backoff_ms > 120u) backoff_ms = 120u;
        g_comp_throttle_events++;
        if (g_comp_throttle_events >= 2) g_comp_upgrade_hint = 1;
    }
    pthread_mutex_unlock(&g_cmu);
    return backoff_ms;
}

void compute_qos_record_exec(uint64_t elapsed_us) {
    if (!elapsed_us) elapsed_us = 1;
    pthread_mutex_lock(&g_cmu);
    uint64_t now = qos_now_tick100ms();
    int idx = (int)(now % QOS_BUCKETS);
    if (g_bucket_tick[idx] != now) {
        g_bucket_tick[idx] = now;
        g_bucket_us[idx] = 0;
    }
    g_bucket_us[idx] += elapsed_us;
    g_comp_time_us_total += elapsed_us;
    pthread_mutex_unlock(&g_cmu);
}

void compute_qos_get_stats(uint64_t *dispatches, uint64_t *time_us_total,
                           uint64_t *time_us_window, uint64_t *throttle_events,
                           uint64_t *dispatch_rejects, uint32_t *upgrade_hint) {
    pthread_mutex_lock(&g_cmu);
    uint64_t now = qos_now_tick100ms();
    if (dispatches)       *dispatches       = g_comp_dispatches;
    if (time_us_total)    *time_us_total    = g_comp_time_us_total;
    if (time_us_window)   *time_us_window   = qos_window_us_locked(now);
    if (throttle_events)  *throttle_events  = g_comp_throttle_events;
    if (dispatch_rejects) *dispatch_rejects = g_comp_dispatch_rejects;
    if (upgrade_hint)     *upgrade_hint     = g_comp_upgrade_hint;
    pthread_mutex_unlock(&g_cmu);
}
