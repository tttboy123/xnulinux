// SPDX-License-Identifier: GPL-2.0-or-later
// Server-side Linux Vulkan interop & telemetry ABI exported by libxnu_m2v.so.
// Kept separate from xnu_m2v.h so the 166 macOS Metal plugin C ABI functions stay unchanged.
#ifndef XNU_M2V_SERVER_H
#define XNU_M2V_SERVER_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include "xnu_m2v.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct Xm2vExportRing Xm2vExportRing;

typedef struct Xm2vExportSlotInfo {
    int32_t  mem_fd;       /* opaque_fd for cuImportExternalMemory, or -1 if unavailable */
    int32_t  sem_ready_fd; /* opaque_fd signaled when Vulkan blit finishes, or -1 */
    int32_t  sem_done_fd;  /* opaque_fd waited by next blit after NVENC reads, or -1 */
    uint32_t external_ok;  /* 1 if VK_KHR_external_memory_fd + semaphore_fd exported */
    uint64_t mem_size;     /* allocation size in bytes */
    uint64_t mem_offset;   /* byte offset in VkDeviceMemory (0 for dedicated alloc) */
    uint32_t width;
    uint32_t height;
    uint32_t vk_format;    /* VK_FORMAT_B8G8R8A8_UNORM = 44 */
    uint32_t row_pitch;    /* bytes per row for linear/staging reads (width * 4) */
} Xm2vExportSlotInfo;

typedef struct Xm2vShaderCacheStats {
    uint64_t hits;
    uint64_t misses;
    uint64_t function_hits;
    uint64_t function_misses;
    uint64_t render_pipeline_hits;
    uint64_t render_pipeline_misses;
    uint64_t writes;
    uint64_t evictions;
    uint64_t driver_loads;
} Xm2vShaderCacheStats;

Xm2vExportRing *xm2v_export_ring_new(Xm2vDevice *dev, uint32_t width, uint32_t height, uint32_t slots);
bool xm2v_export_ring_slot_info(const Xm2vExportRing *ring, uint32_t slot, Xm2vExportSlotInfo *out);
bool xm2v_export_ring_blit(Xm2vExportRing *ring, uint32_t slot, const Xm2vTexture *src,
                           bool signal_external_sem, bool wait_cpu_fence);
bool xm2v_export_ring_read_slot(Xm2vExportRing *ring, uint32_t slot, void *dst_bgra, size_t dst_bytes);
void xm2v_export_ring_release(Xm2vExportRing *ring);

bool xm2v_texture_dims(const Xm2vTexture *tex, uint32_t *out_w, uint32_t *out_h, uint64_t *out_fmt);
bool xm2v_texture_snapshot_bgra(Xm2vDevice *dev, const Xm2vTexture *src,
                                void *dst_bgra, uint32_t *out_w, uint32_t *out_h, size_t max_bytes);
bool xm2v_device_shader_cache_stats(const Xm2vDevice *dev, Xm2vShaderCacheStats *out);

#ifdef __cplusplus
}
#endif

#endif /* XNU_M2V_SERVER_H */
