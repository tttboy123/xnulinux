// SPDX-License-Identifier: GPL-2.0-or-later
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include "surface_reg.h"
#include "quota.h"
#include "xnu_m2v_server.h"

static pthread_mutex_t tref_mu = PTHREAD_MUTEX_INITIALIZER;

struct sv_tex_ref *sv_tex_ref_new(Xm2vTexture *tex, uint32_t w, uint32_t h, uint64_t fmt) {
    if (!tex) return NULL;
    struct sv_tex_ref *r = calloc(1, sizeof *r);
    if (!r) return NULL;
    r->tex = tex;
    r->width = w;
    r->height = h;
    r->pixel_format = fmt;
    r->refs = 1;
    if (!w || !h || !fmt) {
        uint32_t tw = 0, th = 0; uint64_t tf = 0;
        if (xm2v_texture_dims(tex, &tw, &th, &tf)) {
            if (!r->width) r->width = tw;
            if (!r->height) r->height = th;
            if (!r->pixel_format) r->pixel_format = tf;
        }
    }
    return r;
}

void sv_tex_ref_retain(struct sv_tex_ref *r) {
    if (!r) return;
    pthread_mutex_lock(&tref_mu);
    r->refs++;
    pthread_mutex_unlock(&tref_mu);
}

void sv_tex_ref_release(struct sv_tex_ref *r) {
    if (!r) return;
    bool drop = false;
    pthread_mutex_lock(&tref_mu);
    if (--r->refs <= 0) drop = true;
    pthread_mutex_unlock(&tref_mu);
    if (drop) {
        if (r->vram_bytes) vram_quota_free(r->vram_bytes);
        if (r->tex) xm2v_texture_release(r->tex);
        free(r);
    }
}

/* ---- Bounded LRU SurfaceRegistry (2048 slots: holds full macOS desktop without premature eviction) ---- */
#define SREG_CAP 2048

struct sreg_slot {
    bool in_use;
    uint32_t surface_id;
    uint32_t plane;
    uint64_t owner_instance;
    uint64_t gpu_gen;
    uint64_t lru_tick;
    struct sv_tex_ref *tref;
};

#define SEVREG_CAP 1024
struct sev_slot {
    bool in_use;
    uint64_t id;
    uint64_t owner_instance;
    uint64_t lru_tick;
    Xm2vSharedEventHandle *handle;
};

static pthread_mutex_t reg_mu = PTHREAD_MUTEX_INITIALIZER;
static struct sreg_slot sreg[SREG_CAP];
static uint64_t sreg_clock = 1;
static uint64_t sreg_hits = 0, sreg_misses = 0;

static struct sv_tex_ref *pres_tex = NULL;
static uint32_t pres_sid = 0;
static uint64_t pres_seq = 0;

static struct sev_slot sevreg[SEVREG_CAP];
static uint64_t sev_next_id = 1;
static uint64_t sev_clock = 1;

void sreg_init(void) {
    pthread_mutex_lock(&reg_mu);
    memset(sreg, 0, sizeof sreg);
    memset(sevreg, 0, sizeof sevreg);
    pres_tex = NULL;
    pres_sid = 0;
    pres_seq = 0;
    sreg_clock = 1;
    sreg_hits = 0;
    sreg_misses = 0;
    sev_next_id = 1;
    sev_clock = 1;
    pthread_mutex_unlock(&reg_mu);
}

void sreg_destroy(void) {
    struct sv_tex_ref **to_free = calloc(SREG_CAP + 1, sizeof *to_free);
    size_t nf = 0;
    Xm2vSharedEventHandle **ev_free = calloc(SEVREG_CAP, sizeof *ev_free);
    size_t nev = 0;

    pthread_mutex_lock(&reg_mu);
    for (int i = 0; i < SREG_CAP; i++) {
        if (sreg[i].in_use) {
            if (sreg[i].tref && to_free) to_free[nf++] = sreg[i].tref;
            sreg[i].in_use = false;
            sreg[i].tref = NULL;
        }
    }
    if (pres_tex && to_free) { to_free[nf++] = pres_tex; pres_tex = NULL; }
    for (int i = 0; i < SEVREG_CAP; i++) {
        if (sevreg[i].in_use) {
            if (sevreg[i].handle && ev_free) ev_free[nev++] = sevreg[i].handle;
            sevreg[i].in_use = false;
            sevreg[i].handle = NULL;
        }
    }
    pthread_mutex_unlock(&reg_mu);

    for (size_t i = 0; i < nf; i++) sv_tex_ref_release(to_free[i]);
    for (size_t i = 0; i < nev; i++) xm2v_shared_event_handle_release(ev_free[i]);
    free(to_free);
    free(ev_free);
}

bool sreg_publish(uint32_t surface_id, uint32_t plane, uint64_t gpu_gen,
                  struct sv_tex_ref *tref, uint64_t owner_instance) {
    if (!surface_id || !tref) return false;
    struct sv_tex_ref *evicted = NULL;

    pthread_mutex_lock(&reg_mu);
    int target = -1, empty = -1, lru = 0;
    for (int i = 0; i < SREG_CAP; i++) {
        if (sreg[i].in_use) {
            if (sreg[i].surface_id == surface_id && sreg[i].plane == plane) { target = i; break; }
            if (!sreg[lru].in_use || sreg[i].lru_tick < sreg[lru].lru_tick) lru = i;
        } else if (empty < 0) {
            empty = i;
        }
    }
    if (target < 0) target = (empty >= 0) ? empty : lru;
    if (sreg[target].in_use && sreg[target].tref) evicted = sreg[target].tref;

    sv_tex_ref_retain(tref);
    sreg[target].in_use = true;
    sreg[target].surface_id = surface_id;
    sreg[target].plane = plane;
    sreg[target].owner_instance = owner_instance;
    sreg[target].gpu_gen = gpu_gen;
    sreg[target].lru_tick = sreg_clock++;
    sreg[target].tref = tref;
    pthread_mutex_unlock(&reg_mu);

    if (evicted) sv_tex_ref_release(evicted);
    return true;
}

struct sv_tex_ref *sreg_import(uint32_t surface_id, uint32_t plane, uint64_t expected_gen,
                               const Xm2vTextureDesc *desc) {
    if (!surface_id || !desc) {
        pthread_mutex_lock(&reg_mu);
        sreg_misses++;
        pthread_mutex_unlock(&reg_mu);
        return NULL;
    }

    struct sv_tex_ref *base = NULL;
    pthread_mutex_lock(&reg_mu);
    for (int i = 0; i < SREG_CAP; i++) {
        if (sreg[i].in_use && sreg[i].surface_id == surface_id && sreg[i].plane == plane) {
            if (expected_gen == 0 || sreg[i].gpu_gen == expected_gen) {
                sreg[i].lru_tick = sreg_clock++;
                base = sreg[i].tref;
                sv_tex_ref_retain(base);
            }
            break;
        }
    }
    if (!base) {
        sreg_misses++;
        pthread_mutex_unlock(&reg_mu);
        return NULL;
    }
    pthread_mutex_unlock(&reg_mu);

    if ((desc->width && base->width && desc->width != base->width) ||
        (desc->height && base->height && desc->height != base->height)) {
        sv_tex_ref_release(base);
        pthread_mutex_lock(&reg_mu);
        sreg_misses++;
        pthread_mutex_unlock(&reg_mu);
        return NULL;
    }

    bool same_fmt = (!desc->pixel_format || desc->pixel_format == base->pixel_format);
    bool default_swizzle = (!desc->swizzle || desc->swizzle == XM2V_SWIZZLE_DEFAULT);
    if (same_fmt && default_swizzle) {
        pthread_mutex_lock(&reg_mu);
        sreg_hits++;
        pthread_mutex_unlock(&reg_mu);
        return base;
    }

    uint64_t pf = desc->pixel_format ? desc->pixel_format : base->pixel_format;
    uint64_t tt = desc->texture_type ? desc->texture_type : 2;
    Xm2vTexture *view = default_swizzle
        ? xm2v_texture_new_view(base->tex, pf, tt, 0, 1, 0, 1)
        : xm2v_texture_new_view_with_swizzle(base->tex, pf, tt, 0, 1, 0, 1, desc->swizzle);
    sv_tex_ref_release(base);
    if (!view) {
        pthread_mutex_lock(&reg_mu);
        sreg_misses++;
        pthread_mutex_unlock(&reg_mu);
        return NULL;
    }

    struct sv_tex_ref *vr = sv_tex_ref_new(view, (uint32_t)desc->width, (uint32_t)desc->height, pf);
    if (!vr) {
        xm2v_texture_release(view);
        pthread_mutex_lock(&reg_mu);
        sreg_misses++;
        pthread_mutex_unlock(&reg_mu);
        return NULL;
    }
    pthread_mutex_lock(&reg_mu);
    sreg_hits++;
    pthread_mutex_unlock(&reg_mu);
    return vr;
}

void sreg_unpublish(uint32_t surface_id, uint32_t plane, uint64_t gpu_gen) {
    struct sv_tex_ref *gone = NULL;
    pthread_mutex_lock(&reg_mu);
    for (int i = 0; i < SREG_CAP; i++) {
        if (sreg[i].in_use && sreg[i].surface_id == surface_id && sreg[i].plane == plane) {
            if (gpu_gen == 0 || sreg[i].gpu_gen == gpu_gen) {
                gone = sreg[i].tref;
                sreg[i].in_use = false;
                sreg[i].tref = NULL;
            }
            break;
        }
    }
    pthread_mutex_unlock(&reg_mu);
    if (gone) sv_tex_ref_release(gone);
}

void sreg_set_presented(struct sv_tex_ref *tref, uint32_t sid, uint64_t frame_seq) {
    struct sv_tex_ref *old = NULL;
    pthread_mutex_lock(&reg_mu);
    old = pres_tex;
    pres_tex = tref;
    if (pres_tex) sv_tex_ref_retain(pres_tex);
    pres_sid = sid;
    pres_seq = frame_seq;
    pthread_mutex_unlock(&reg_mu);
    if (old) sv_tex_ref_release(old);
}

struct sv_tex_ref *sreg_get_presented(uint32_t *out_sid, uint64_t *out_seq) {
    struct sv_tex_ref *r = NULL;
    pthread_mutex_lock(&reg_mu);
    if (pres_tex) {
        r = pres_tex;
        sv_tex_ref_retain(r);
        if (out_sid) *out_sid = pres_sid;
        if (out_seq) *out_seq = pres_seq;
    }
    pthread_mutex_unlock(&reg_mu);
    return r;
}

/* ---- Cross-Client SharedEvent Registry (bounded LRU, survives publisher exit / XPC handle copies) ---- */

uint64_t sevreg_export(const Xm2vSharedEvent *ev, uint64_t owner_instance) {
    if (!ev) return 0;
    Xm2vSharedEventHandle *h = xm2v_shared_event_new_handle(ev);
    if (!h) return 0;

    Xm2vSharedEventHandle *evicted = NULL;
    uint64_t id = 0;
    pthread_mutex_lock(&reg_mu);
    int target = -1, lru = 0;
    for (int i = 0; i < SEVREG_CAP; i++) {
        if (!sevreg[i].in_use) { target = i; break; }
        if (sevreg[i].lru_tick < sevreg[lru].lru_tick) lru = i;
    }
    if (target < 0) { target = lru; evicted = sevreg[target].handle; }
    id = sev_next_id++;
    sevreg[target].in_use = true;
    sevreg[target].id = id;
    sevreg[target].owner_instance = owner_instance;
    sevreg[target].lru_tick = sev_clock++;
    sevreg[target].handle = h;
    pthread_mutex_unlock(&reg_mu);

    if (evicted) xm2v_shared_event_handle_release(evicted);
    return id;
}

Xm2vSharedEvent *sevreg_import(Xm2vDevice *dev, uint64_t global_ev_id) {
    if (!dev || !global_ev_id) return NULL;
    Xm2vSharedEvent *out = NULL;
    pthread_mutex_lock(&reg_mu);
    for (int i = 0; i < SEVREG_CAP; i++) {
        if (sevreg[i].in_use && sevreg[i].id == global_ev_id && sevreg[i].handle) {
            sevreg[i].lru_tick = sev_clock++;
            out = xm2v_shared_event_new_with_handle(dev, sevreg[i].handle);
            break;
        }
    }
    pthread_mutex_unlock(&reg_mu);
    return out;
}

bool sevreg_unexport(uint64_t global_ev_id) {
    Xm2vSharedEventHandle *gone = NULL;
    pthread_mutex_lock(&reg_mu);
    for (int i = 0; i < SEVREG_CAP; i++) {
        if (sevreg[i].in_use && sevreg[i].id == global_ev_id) {
            gone = sevreg[i].handle;
            sevreg[i].in_use = false;
            sevreg[i].handle = NULL;
            break;
        }
    }
    pthread_mutex_unlock(&reg_mu);
    if (gone) { xm2v_shared_event_handle_release(gone); return true; }
    return false;
}

void sreg_get_stats(uint64_t *entries, uint64_t *hits, uint64_t *misses, uint64_t *shared_events) {
    uint64_t ne = 0, nse = 0;
    pthread_mutex_lock(&reg_mu);
    for (int i = 0; i < SREG_CAP; i++) if (sreg[i].in_use) ne++;
    for (int i = 0; i < SEVREG_CAP; i++) if (sevreg[i].in_use) nse++;
    if (entries) *entries = ne;
    if (hits) *hits = sreg_hits;
    if (misses) *misses = sreg_misses;
    if (shared_events) *shared_events = nse;
    pthread_mutex_unlock(&reg_mu);
}
