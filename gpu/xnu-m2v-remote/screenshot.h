// SPDX-License-Identifier: GPL-2.0-or-later
// On-demand JPEG / PNG screenshot encoder directly from GPU VRAM (without starting NVENC).
#ifndef XM2V_SCREENSHOT_H
#define XM2V_SCREENSHOT_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include "xnu_m2v.h"

/* Snapshots `tex` to BGRA8 and encodes JPEG (format=1) or PNG (format=2) into a malloc'd buffer.
 * Caller frees *out_buf. */
bool xm2v_screenshot_encode(Xm2vDevice *dev, const Xm2vTexture *tex,
                            uint32_t format, uint32_t quality, uint32_t max_w, uint32_t max_h,
                            uint8_t **out_buf, size_t *out_len,
                            uint32_t *out_w, uint32_t *out_h);

#endif /* XM2V_SCREENSHOT_H */
