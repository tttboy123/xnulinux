// SPDX-License-Identifier: GPL-2.0-or-later
// Optional Phase 1 remote extension C APIs for XnuCpuMetalPlugin and remote tests.
// Additive on top of the 166 standard xnu_m2v.h functions; local mode returns 0/false.
#ifndef XM2V_REMOTE_EXT_H
#define XM2V_REMOTE_EXT_H

#include <stdbool.h>
#include <stdint.h>
#include "xnu_m2v.h"
#include "mux.h"

#ifdef __cplusplus
extern "C" {
#endif

uint64_t xm2v_remote_caps(void);
uint32_t xm2v_remote_lane(void);

bool xm2v_remote_surface_publish(Xm2vTexture *tex, uint32_t surface_id, uint32_t plane,
                                 uint64_t gpu_gen, uint32_t width, uint32_t height,
                                 uint64_t pixel_format);

Xm2vTexture *xm2v_remote_surface_import(Xm2vDevice *dev, uint32_t surface_id, uint32_t plane,
                                        uint64_t expected_gen, const Xm2vTextureDesc *desc);

bool xm2v_remote_surface_unpublish(uint32_t surface_id, uint32_t plane, uint64_t gpu_gen);

bool xm2v_remote_present_texture(Xm2vTexture *tex, uint32_t surface_id, uint32_t width,
                                 uint32_t height, uint64_t pixel_format,
                                 uint64_t frame_seq, uint64_t pts_ns, uint64_t flags);

uint64_t xm2v_remote_shared_event_export(const Xm2vSharedEvent *ev);
Xm2vSharedEvent *xm2v_remote_shared_event_import(Xm2vDevice *dev, uint64_t global_ev_id);
bool xm2v_remote_shared_event_unexport(uint64_t global_ev_id);

#ifdef __cplusplus
}
#endif

#endif /* XM2V_REMOTE_EXT_H */
