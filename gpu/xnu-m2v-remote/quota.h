// SPDX-License-Identifier: GPL-2.0-or-later
// Lock-free atomic per-sandbox VRAM hard quota accounting & Metal texture byte estimator.
#ifndef XM2V_QUOTA_H
#define XM2V_QUOTA_H

#include <stdbool.h>
#include <stdint.h>
#include "xnu_m2v.h"

void vram_quota_init(uint64_t quota_bytes);
void vram_quota_set_limit(uint64_t quota_bytes);

/* Atomically reserve `bytes` if used + bytes <= quota (or quota == 0 unlimited).
 * Returns false and increments rejects counter if over limit. */
bool vram_quota_try_alloc(uint64_t bytes);

/* Return `bytes` back to the sandbox budget. */
void vram_quota_free(uint64_t bytes);

/* Estimate GPU memory footprint of an Xm2vTextureDesc (handles block-compressed, mipmaps, array, MSAA). */
uint64_t vram_estimate_texture_bytes(const Xm2vTextureDesc *d);

void vram_quota_get_stats(uint64_t *used, uint64_t *quota, uint64_t *peak, uint64_t *rejects);

/* Layer 2: Same-card compute QoS guardrail (dispatch group cap + 1s sliding GPU-time budget) */
void compute_qos_init(uint64_t budget_ms_per_sec, uint64_t max_dispatch_groups);
bool compute_qos_check_dispatch(uint64_t total_groups);
uint64_t compute_qos_budget_us(void);
uint32_t compute_qos_before_submit(void);
void compute_qos_record_exec(uint64_t elapsed_us);
void compute_qos_get_stats(uint64_t *dispatches, uint64_t *time_us_total,
                           uint64_t *time_us_window, uint64_t *throttle_events,
                           uint64_t *dispatch_rejects, uint32_t *upgrade_hint);

#endif /* XM2V_QUOTA_H */
