// SPDX-License-Identifier: GPL-2.0-or-later
// Lazy-allocated Vulkan Export Ring + NVENC zero-copy encoder + Viewer Lease/Heartbeat state machine.
#ifndef XM2V_NVENC_SINK_H
#define XM2V_NVENC_SINK_H

#include <stdbool.h>
#include <stdint.h>
#include "mux.h"
#include "xnu_m2v.h"

void nvenc_sink_init(void);
void nvenc_sink_shutdown(void);

int nvenc_sink_start(Xm2vDevice *dev, const struct xm2v_ctrl_stream_start *req,
                     uint32_t default_w, uint32_t default_h,
                     struct xm2v_ctrl_stream_start_ans *ans);
int nvenc_sink_heartbeat(const struct xm2v_ctrl_stream_hb *req,
                         struct xm2v_ctrl_stream_hb_ans *ans);
int nvenc_sink_stop(const struct xm2v_ctrl_stream_stop *req);
int nvenc_sink_force_idr(void);

/* Called on every OP_SURFACE_PRESENT. No-op (zero overhead) when stream_state == IDLE. */
void nvenc_sink_on_present(Xm2vDevice *dev, const Xm2vTexture *tex,
                           uint32_t w, uint32_t h, uint64_t frame_seq, uint64_t pts_ns);

void nvenc_sink_get_stats(uint32_t *stream_state, uint32_t *nvenc_active,
                          uint32_t *export_ring_allocated, uint64_t *encoded_frames,
                          uint64_t *last_frame_crc);

#endif /* XM2V_NVENC_SINK_H */
