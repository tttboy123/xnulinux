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

#endif /* XM2V_QUOTA_H */
