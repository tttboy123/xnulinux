// SPDX-License-Identifier: GPL-2.0-or-later
// Sandbox-wide VRAM IOSurface registry, refcounted texture wrapper, and cross-client SharedEvent table.
#ifndef XM2V_SURFACE_REG_H
#define XM2V_SURFACE_REG_H

#include <stdbool.h>
#include <stdint.h>
#include "xnu_m2v.h"

struct sv_tex_ref {
    Xm2vTexture *tex;
    uint32_t     width;
    uint32_t     height;
    uint64_t     pixel_format;
    uint64_t     vram_bytes; /* charged once on owning allocation; 0 for aliased views/imports */
    int          refs;
};

struct sv_tex_ref *sv_tex_ref_new(Xm2vTexture *tex, uint32_t w, uint32_t h, uint64_t fmt);
void sv_tex_ref_retain(struct sv_tex_ref *r);
void sv_tex_ref_release(struct sv_tex_ref *r);

void sreg_init(void);
void sreg_destroy(void);

/* Publish a client's texture under (surface_id, plane, gpu_gen) in sandbox VRAM.
 * owner_instance is a strictly monotonic per-client instance ID (never reused across client_id recycling). */
bool sreg_publish(uint32_t surface_id, uint32_t plane, uint64_t gpu_gen,
                  struct sv_tex_ref *tref, uint64_t owner_instance);

/* Import a published surface into another client (zero-copy ref or compatible Vulkan view). */
struct sv_tex_ref *sreg_import(uint32_t surface_id, uint32_t plane, uint64_t expected_gen,
                               const Xm2vTextureDesc *desc);

/* Remove a published surface entry (only if gpu_gen == 0 or matches). */
void sreg_unpublish(uint32_t surface_id, uint32_t plane, uint64_t gpu_gen);

/* Track latest presented display texture (retained) for on-demand /screenshot & NVENC */
void sreg_set_presented(struct sv_tex_ref *tref, uint32_t sid, uint64_t frame_seq);
struct sv_tex_ref *sreg_get_presented(uint32_t *out_sid, uint64_t *out_seq);

/* Cross-client SharedEvent registry (bounded LRU, monotonic owner_instance) */
uint64_t sevreg_export(const Xm2vSharedEvent *ev, uint64_t owner_instance);
Xm2vSharedEvent *sevreg_import(Xm2vDevice *dev, uint64_t global_ev_id);
bool sevreg_unexport(uint64_t global_ev_id);

/* Telemetry counters */
void sreg_get_stats(uint64_t *entries, uint64_t *hits, uint64_t *misses, uint64_t *shared_events);

#endif /* XM2V_SURFACE_REG_H */
