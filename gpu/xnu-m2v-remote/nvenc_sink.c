// SPDX-License-Identifier: GPL-2.0-or-later
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#include "nvenc_sink.h"
#include "quota.h"
#include "proto.h"
#include "xnu_m2v_server.h"

#ifdef HAVE_NVENCODEAPI_H
#include <nvEncodeAPI.h>
#endif

#define RING_SLOTS 2

/* Official 64-bit CUDA Driver API ABI definitions (checked via _Static_assert below) */
typedef int CUresult;
typedef int CUdevice;
typedef void *CUcontext;
typedef void *CUstream;
typedef void *CUexternalMemory;
typedef void *CUexternalSemaphore;
typedef void *CUmipmappedArray;
typedef void *CUarray;

typedef struct {
    int type; /* 1 = CU_EXTERNAL_MEMORY_HANDLE_TYPE_OPAQUE_FD */
    union {
        int fd;
        struct { void *handle; const void *name; } win32;
        const void *nvSciBufObject;
    } handle;
    unsigned long long size;
    unsigned int flags;
    unsigned int reserved[16];
} CUDA_EXTERNAL_MEMORY_HANDLE_DESC;

typedef struct {
    int type; /* 1 = CU_EXTERNAL_SEMAPHORE_HANDLE_TYPE_OPAQUE_FD */
    union {
        int fd;
        struct { void *handle; const void *name; } win32;
        const void *nvSciSyncObj;
    } handle;
    unsigned int flags;
    unsigned int reserved[16];
} CUDA_EXTERNAL_SEMAPHORE_HANDLE_DESC;

typedef struct {
    size_t Width;
    size_t Height;
    size_t Depth;
    int Format; /* 1 = CU_AD_FORMAT_UNSIGNED_INT8 */
    unsigned int NumChannels;
    unsigned int Flags;
} CUDA_ARRAY3D_DESCRIPTOR;

typedef struct {
    unsigned long long offset;
    CUDA_ARRAY3D_DESCRIPTOR arrayDesc;
    unsigned int numLevels;
    unsigned int reserved[16];
} CUDA_EXTERNAL_MEMORY_MIPMAPPED_ARRAY_DESC;

#if defined(__LP64__)
_Static_assert(sizeof(CUDA_ARRAY3D_DESCRIPTOR) == 40, "CUDA_ARRAY3D_DESCRIPTOR 64-bit ABI");
_Static_assert(offsetof(CUDA_EXTERNAL_MEMORY_MIPMAPPED_ARRAY_DESC, numLevels) == 48, "CUDA numLevels offset");
_Static_assert(sizeof(CUDA_EXTERNAL_MEMORY_MIPMAPPED_ARRAY_DESC) == 120, "CUDA mipmapped desc 64-bit ABI");
#endif

typedef struct {
    struct {
        struct { unsigned long long value; } fence;
        union { void *fence; unsigned long long reserved; } nvSciSync;
        struct { unsigned long long key; } keyedMutex;
        unsigned int reserved[12];
    } params;
    unsigned int flags;
    unsigned int reserved[16];
} CUDA_EXTERNAL_SEMAPHORE_SIGNAL_PARAMS;

typedef struct {
    struct {
        struct { unsigned long long value; } fence;
        union { void *fence; unsigned long long reserved; } nvSciSync;
        struct { unsigned long long key; unsigned int timeoutMs; } keyedMutex;
        unsigned int reserved[10];
    } params;
    unsigned int flags;
    unsigned int reserved[16];
} CUDA_EXTERNAL_SEMAPHORE_WAIT_PARAMS;

struct cuda_api {
    void *lib;
    CUresult (*cuInit)(unsigned int);
    CUresult (*cuDeviceGet)(CUdevice *, int);
    CUresult (*cuCtxCreate_v2)(CUcontext *, unsigned int, CUdevice);
    CUresult (*cuCtxDestroy_v2)(CUcontext);
    CUresult (*cuCtxPushCurrent_v2)(CUcontext);
    CUresult (*cuCtxPopCurrent_v2)(CUcontext *);
    CUresult (*cuStreamCreate)(CUstream *, unsigned int);
    CUresult (*cuStreamSynchronize)(CUstream);
    CUresult (*cuStreamDestroy_v2)(CUstream);
    CUresult (*cuImportExternalMemory)(CUexternalMemory *, const CUDA_EXTERNAL_MEMORY_HANDLE_DESC *);
    CUresult (*cuDestroyExternalMemory)(CUexternalMemory);
    CUresult (*cuExternalMemoryGetMappedMipmappedArray)(CUmipmappedArray *, CUexternalMemory, const CUDA_EXTERNAL_MEMORY_MIPMAPPED_ARRAY_DESC *);
    CUresult (*cuMipmappedArrayGetLevel)(CUarray *, CUmipmappedArray, unsigned int);
    CUresult (*cuMipmappedArrayDestroy)(CUmipmappedArray);
    CUresult (*cuImportExternalSemaphore)(CUexternalSemaphore *, const CUDA_EXTERNAL_SEMAPHORE_HANDLE_DESC *);
    CUresult (*cuDestroyExternalSemaphore)(CUexternalSemaphore);
    CUresult (*cuWaitExternalSemaphoresAsync)(const CUexternalSemaphore *, const CUDA_EXTERNAL_SEMAPHORE_WAIT_PARAMS *, unsigned int, CUstream);
    CUresult (*cuSignalExternalSemaphoresAsync)(const CUexternalSemaphore *, const CUDA_EXTERNAL_SEMAPHORE_SIGNAL_PARAMS *, unsigned int, CUstream);
};

struct cuda_slot {
    CUexternalMemory ext_mem;
    CUmipmappedArray mip_arr;
    CUarray arr;
    CUexternalSemaphore sem_ready;
    CUexternalSemaphore sem_done;
#ifdef HAVE_NVENCODEAPI_H
    NV_ENC_REGISTERED_PTR nv_reg;
    NV_ENC_OUTPUT_PTR nv_bs;
#endif
};

struct sink_state {
    pthread_mutex_t mu;
    pthread_t reaper;
    bool running;
    bool reaper_started;

    uint32_t state;   /* enum xm2v_stream_state */
    uint32_t backend; /* enum xm2v_stream_backend */
    uint32_t external_ok;
    uint64_t session_id;
    uint64_t next_session_id;

    uint32_t fps;
    uint32_t kbps;
    uint32_t max_w;   /* requested upper bound (0 = unrestricted) */
    uint32_t max_h;
    uint32_t width;   /* actual ExportRing width */
    uint32_t height;  /* actual ExportRing height */
    uint32_t sink_mode;
    char     endpoint[128];

    uint64_t lease_deadline_ms;
    uint64_t grace_deadline_ms;
    uint64_t last_encode_ms;
    bool     force_idr;

    Xm2vExportRing *ring;
    uint64_t ring_vram_bytes;
    Xm2vExportSlotInfo slot_info[RING_SLOTS];
    uint32_t slot_cursor;
    uint8_t *mock_buf;
    size_t   mock_buf_sz;
    int      ipc_fd;
    bool     ipc_is_dgram;

    struct cuda_api cuda;
    CUcontext cu_ctx;
    CUstream  cu_stream;
    struct cuda_slot cu_slots[RING_SLOTS];
    void *nvenc_lib;
#ifdef HAVE_NVENCODEAPI_H
    NV_ENCODE_API_FUNCTION_LIST nvenc_fn;
    void *nvenc_enc;
#endif

    uint64_t encoded_frames;
    uint64_t last_frame_crc;
};

static struct sink_state g_sink = { .mu = PTHREAD_MUTEX_INITIALIZER, .ipc_fd = -1 };

static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull;
}

static void clamp_dims(uint32_t src_w, uint32_t src_h, uint32_t max_w, uint32_t max_h,
                       uint32_t *out_w, uint32_t *out_h) {
    uint32_t w = src_w ? src_w : 1280;
    uint32_t h = src_h ? src_h : 800;
    if ((max_w && w > max_w) || (max_h && h > max_h)) {
        double sx = max_w ? (double)max_w / w : 1.0;
        double sy = max_h ? (double)max_h / h : 1.0;
        double s = sx < sy ? sx : sy;
        w = (uint32_t)(w * s);
        h = (uint32_t)(h * s);
    }
    /* Even dimensions for H.264 4:2:0 compatibility */
    w &= ~1u; if (w < 2) w = 2;
    h &= ~1u; if (h < 2) h = 2;
    *out_w = w;
    *out_h = h;
}

static void open_output_sink_locked(void) {
    if (g_sink.ipc_fd >= 0) {
        close(g_sink.ipc_fd);
        g_sink.ipc_fd = -1;
        g_sink.ipc_is_dgram = false;
    }
    if (!g_sink.endpoint[0]) return;

    if (strncmp(g_sink.endpoint, "file:", 5) == 0) {
        int fd = open(g_sink.endpoint + 5, O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0644);
        if (fd >= 0) {
            g_sink.ipc_fd = fd;
            g_sink.ipc_is_dgram = false;
        }
        return;
    }

    if (g_sink.sink_mode == XM2V_SINK_UNIX_FD) {
        int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0) return;
        struct sockaddr_un un;
        memset(&un, 0, sizeof un);
        un.sun_family = AF_UNIX;
        snprintf(un.sun_path, sizeof un.sun_path, "%.*s", (int)(sizeof un.sun_path - 1), g_sink.endpoint);
        if (connect(fd, (struct sockaddr *)&un, sizeof un) == 0) {
            g_sink.ipc_fd = fd;
            g_sink.ipc_is_dgram = false;
        } else {
            close(fd);
        }
    } else if (g_sink.sink_mode == XM2V_SINK_UDP_RTP) {
        char host[96] = { 0 };
        const char *colon = strrchr(g_sink.endpoint, ':');
        if (!colon) return;
        snprintf(host, sizeof host, "%.*s", (int)(colon - g_sink.endpoint), g_sink.endpoint);
        int port = atoi(colon + 1);
        if (port <= 0 || port > 65535) return;
        int fd = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (fd < 0) return;
        struct sockaddr_in sa;
        memset(&sa, 0, sizeof sa);
        sa.sin_family = AF_INET;
        sa.sin_port = htons((uint16_t)port);
        if (inet_pton(AF_INET, host, &sa.sin_addr) == 1 &&
            connect(fd, (struct sockaddr *)&sa, sizeof sa) == 0) {
            g_sink.ipc_fd = fd;
            g_sink.ipc_is_dgram = true;
        } else {
            close(fd);
        }
    }
}

static void write_bitstream_locked(const uint8_t *data, size_t len) {
    if (g_sink.ipc_fd < 0 || !data || !len) return;
    if (g_sink.ipc_is_dgram) {
        size_t off = 0;
        while (off < len) {
            size_t chunk = len - off;
            if (chunk > 1400) chunk = 1400;
            ssize_t w = send(g_sink.ipc_fd, data + off, chunk, MSG_NOSIGNAL);
            if (w <= 0) break;
            off += (size_t)w;
        }
        return;
    }
    size_t off = 0;
    while (off < len) {
        ssize_t w = write(g_sink.ipc_fd, data + off, len - off);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) {
            close(g_sink.ipc_fd);
            g_sink.ipc_fd = -1;
            break;
        }
        off += (size_t)w;
    }
}

static bool load_cuda_api(struct cuda_api *c) {
    if (c->lib) return true;
    void *lib = dlopen("libcuda.so.1", RTLD_LAZY | RTLD_LOCAL);
    if (!lib) return false;
#define LOAD(fn) if (!(*(void **)(&c->fn) = dlsym(lib, #fn))) { dlclose(lib); memset(c, 0, sizeof *c); return false; }
    LOAD(cuInit); LOAD(cuDeviceGet); LOAD(cuCtxCreate_v2); LOAD(cuCtxDestroy_v2);
    LOAD(cuCtxPushCurrent_v2); LOAD(cuCtxPopCurrent_v2);
    LOAD(cuStreamCreate); LOAD(cuStreamSynchronize); LOAD(cuStreamDestroy_v2);
    LOAD(cuImportExternalMemory); LOAD(cuDestroyExternalMemory);
    LOAD(cuExternalMemoryGetMappedMipmappedArray); LOAD(cuMipmappedArrayGetLevel);
    LOAD(cuMipmappedArrayDestroy);
    LOAD(cuImportExternalSemaphore); LOAD(cuDestroyExternalSemaphore);
    LOAD(cuWaitExternalSemaphoresAsync); LOAD(cuSignalExternalSemaphoresAsync);
#undef LOAD
    c->lib = lib;
    return true;
}

static void destroy_cuda_locked(void) {
    if (!g_sink.cu_ctx) return;
    CUcontext prev = NULL;
    g_sink.cuda.cuCtxPushCurrent_v2(g_sink.cu_ctx);
    /* Synchronize stream BEFORE destroying NVENC / external semaphores / memory */
    if (g_sink.cu_stream) {
        g_sink.cuda.cuStreamSynchronize(g_sink.cu_stream);
    }
#ifdef HAVE_NVENCODEAPI_H
    if (g_sink.nvenc_enc) {
        for (int i = 0; i < RING_SLOTS; i++) {
            if (g_sink.cu_slots[i].nv_reg && g_sink.nvenc_fn.nvEncUnregisterResource) {
                g_sink.nvenc_fn.nvEncUnregisterResource(g_sink.nvenc_enc, g_sink.cu_slots[i].nv_reg);
                g_sink.cu_slots[i].nv_reg = NULL;
            }
            if (g_sink.cu_slots[i].nv_bs && g_sink.nvenc_fn.nvEncDestroyBitstreamBuffer) {
                g_sink.nvenc_fn.nvEncDestroyBitstreamBuffer(g_sink.nvenc_enc, g_sink.cu_slots[i].nv_bs);
                g_sink.cu_slots[i].nv_bs = NULL;
            }
        }
        if (g_sink.nvenc_fn.nvEncDestroyEncoder) {
            g_sink.nvenc_fn.nvEncDestroyEncoder(g_sink.nvenc_enc);
        }
        g_sink.nvenc_enc = NULL;
    }
#endif
    for (int i = 0; i < RING_SLOTS; i++) {
        if (g_sink.cu_slots[i].sem_ready) g_sink.cuda.cuDestroyExternalSemaphore(g_sink.cu_slots[i].sem_ready);
        if (g_sink.cu_slots[i].sem_done) g_sink.cuda.cuDestroyExternalSemaphore(g_sink.cu_slots[i].sem_done);
        if (g_sink.cu_slots[i].mip_arr) g_sink.cuda.cuMipmappedArrayDestroy(g_sink.cu_slots[i].mip_arr);
        if (g_sink.cu_slots[i].ext_mem) g_sink.cuda.cuDestroyExternalMemory(g_sink.cu_slots[i].ext_mem);
        memset(&g_sink.cu_slots[i], 0, sizeof g_sink.cu_slots[i]);
    }
    if (g_sink.cu_stream) { g_sink.cuda.cuStreamDestroy_v2(g_sink.cu_stream); g_sink.cu_stream = NULL; }
    g_sink.cuda.cuCtxPopCurrent_v2(&prev);
    g_sink.cuda.cuCtxDestroy_v2(g_sink.cu_ctx);
    g_sink.cu_ctx = NULL;
}

static void release_ring_locked(void) {
    destroy_cuda_locked();
    for (int i = 0; i < RING_SLOTS; i++) {
        if (g_sink.slot_info[i].mem_fd >= 0) { close(g_sink.slot_info[i].mem_fd); g_sink.slot_info[i].mem_fd = -1; }
        if (g_sink.slot_info[i].sem_ready_fd >= 0) { close(g_sink.slot_info[i].sem_ready_fd); g_sink.slot_info[i].sem_ready_fd = -1; }
        if (g_sink.slot_info[i].sem_done_fd >= 0) { close(g_sink.slot_info[i].sem_done_fd); g_sink.slot_info[i].sem_done_fd = -1; }
    }
    if (g_sink.ring) {
        xm2v_export_ring_release(g_sink.ring);
        g_sink.ring = NULL;
    }
    if (g_sink.ring_vram_bytes) {
        vram_quota_free(g_sink.ring_vram_bytes);
        g_sink.ring_vram_bytes = 0;
    }
    free(g_sink.mock_buf);
    g_sink.mock_buf = NULL;
    g_sink.mock_buf_sz = 0;
    if (g_sink.ipc_fd >= 0) { close(g_sink.ipc_fd); g_sink.ipc_fd = -1; g_sink.ipc_is_dgram = false; }
    g_sink.backend = XM2V_BACKEND_NONE;
    g_sink.external_ok = 0;
    g_sink.state = XM2V_STREAM_IDLE;
    g_sink.session_id = 0;
    g_sink.lease_deadline_ms = 0;
    g_sink.grace_deadline_ms = 0;
}

/* Only enters XM2V_BACKEND_NVENC when compiled with HAVE_NVENCODEAPI_H AND real NVENC session opens.
 * Never reports fake NVENC encodes without an active hardware encoder session. */
static bool try_init_cuda_nvenc_locked(void) {
#ifndef HAVE_NVENCODEAPI_H
    (void)load_cuda_api;
    (void)write_bitstream_locked;
    return false;
#else
    if (!g_sink.external_ok) {
        fprintf(stderr, "xm2v-nvenc: Vulkan external_memory/semaphore_fd unavailable\n");
        return false;
    }
    if (!load_cuda_api(&g_sink.cuda)) {
        fprintf(stderr, "xm2v-nvenc: failed to dlopen libcuda.so.1\n");
        return false;
    }
    if (!g_sink.nvenc_lib) g_sink.nvenc_lib = dlopen("libnvidia-encode.so.1", RTLD_LAZY | RTLD_LOCAL);
    if (!g_sink.nvenc_lib) {
        fprintf(stderr, "xm2v-nvenc: failed to dlopen libnvidia-encode.so.1\n");
        return false;
    }

    typedef NVENCSTATUS (NVENCAPI *PFN_NvEncodeAPICreateInstance)(NV_ENCODE_API_FUNCTION_LIST *);
    PFN_NvEncodeAPICreateInstance pfnCreate =
        (PFN_NvEncodeAPICreateInstance)dlsym(g_sink.nvenc_lib, "NvEncodeAPICreateInstance");
    if (!pfnCreate) {
        fprintf(stderr, "xm2v-nvenc: NvEncodeAPICreateInstance symbol not found\n");
        return false;
    }

    memset(&g_sink.nvenc_fn, 0, sizeof g_sink.nvenc_fn);
    g_sink.nvenc_fn.version = NV_ENCODE_API_FUNCTION_LIST_VER;
    NVENCSTATUS nvst = pfnCreate(&g_sink.nvenc_fn);
    if (nvst != NV_ENC_SUCCESS) {
        fprintf(stderr, "xm2v-nvenc: NvEncodeAPICreateInstance failed (status=%d)\n", (int)nvst);
        return false;
    }

    CUresult cr = g_sink.cuda.cuInit(0);
    if (cr != 0) { fprintf(stderr, "xm2v-nvenc: cuInit=%d\n", cr); return false; }
    CUdevice dev = 0;
    cr = g_sink.cuda.cuDeviceGet(&dev, 0);
    if (cr != 0) { fprintf(stderr, "xm2v-nvenc: cuDeviceGet=%d\n", cr); return false; }
    cr = g_sink.cuda.cuCtxCreate_v2(&g_sink.cu_ctx, 0, dev);
    if (cr != 0) { fprintf(stderr, "xm2v-nvenc: cuCtxCreate=%d\n", cr); return false; }

    CUcontext prev = NULL;
    g_sink.cuda.cuCtxPushCurrent_v2(g_sink.cu_ctx);
    cr = g_sink.cuda.cuStreamCreate(&g_sink.cu_stream, 1 /* CU_STREAM_NON_BLOCKING */);
    if (cr != 0) {
        fprintf(stderr, "xm2v-nvenc: cuStreamCreate=%d\n", cr);
        g_sink.cuda.cuCtxPopCurrent_v2(&prev);
        destroy_cuda_locked();
        return false;
    }

    /* 1. Import Vulkan external memory & external semaphores into CUDA */
    for (int i = 0; i < RING_SLOTS; i++) {
        CUDA_EXTERNAL_MEMORY_HANDLE_DESC mdesc;
        memset(&mdesc, 0, sizeof mdesc);
        mdesc.type = 1; /* CU_EXTERNAL_MEMORY_HANDLE_TYPE_OPAQUE_FD */
        mdesc.handle.fd = g_sink.slot_info[i].mem_fd;
        mdesc.size = g_sink.slot_info[i].mem_size;
        cr = g_sink.cuda.cuImportExternalMemory(&g_sink.cu_slots[i].ext_mem, &mdesc);
        if (cr != 0) {
            fprintf(stderr, "xm2v-nvenc: cuImportExternalMemory[%d]=%d\n", i, cr);
            g_sink.cuda.cuCtxPopCurrent_v2(&prev);
            destroy_cuda_locked();
            return false;
        }
        g_sink.slot_info[i].mem_fd = -1; /* ownership transferred to CUDA on success */

        CUDA_EXTERNAL_MEMORY_MIPMAPPED_ARRAY_DESC adesc;
        memset(&adesc, 0, sizeof adesc);
        adesc.offset = g_sink.slot_info[i].mem_offset;
        adesc.arrayDesc.Width = g_sink.width;
        adesc.arrayDesc.Height = g_sink.height;
        adesc.arrayDesc.Depth = 0;
        adesc.arrayDesc.Format = 1; /* CU_AD_FORMAT_UNSIGNED_INT8 */
        adesc.arrayDesc.NumChannels = 4;
        adesc.numLevels = 1;
        cr = g_sink.cuda.cuExternalMemoryGetMappedMipmappedArray(&g_sink.cu_slots[i].mip_arr, g_sink.cu_slots[i].ext_mem, &adesc);
        if (cr != 0 || (cr = g_sink.cuda.cuMipmappedArrayGetLevel(&g_sink.cu_slots[i].arr, g_sink.cu_slots[i].mip_arr, 0)) != 0) {
            fprintf(stderr, "xm2v-nvenc: cuExternalMemoryGetMappedMipmappedArray/GetLevel[%d]=%d\n", i, cr);
            g_sink.cuda.cuCtxPopCurrent_v2(&prev);
            destroy_cuda_locked();
            return false;
        }

        CUDA_EXTERNAL_SEMAPHORE_HANDLE_DESC sdesc;
        memset(&sdesc, 0, sizeof sdesc);
        sdesc.type = 1; /* CU_EXTERNAL_SEMAPHORE_HANDLE_TYPE_OPAQUE_FD */
        sdesc.handle.fd = g_sink.slot_info[i].sem_ready_fd;
        cr = g_sink.cuda.cuImportExternalSemaphore(&g_sink.cu_slots[i].sem_ready, &sdesc);
        if (cr != 0) {
            fprintf(stderr, "xm2v-nvenc: cuImportExternalSemaphore(ready)[%d]=%d\n", i, cr);
            g_sink.cuda.cuCtxPopCurrent_v2(&prev);
            destroy_cuda_locked();
            return false;
        }
        g_sink.slot_info[i].sem_ready_fd = -1;

        sdesc.handle.fd = g_sink.slot_info[i].sem_done_fd;
        cr = g_sink.cuda.cuImportExternalSemaphore(&g_sink.cu_slots[i].sem_done, &sdesc);
        if (cr != 0) {
            fprintf(stderr, "xm2v-nvenc: cuImportExternalSemaphore(done)[%d]=%d\n", i, cr);
            g_sink.cuda.cuCtxPopCurrent_v2(&prev);
            destroy_cuda_locked();
            return false;
        }
        g_sink.slot_info[i].sem_done_fd = -1;
    }

    /* 2. Open hardware NVENC session bound to this CUDA context */
    NV_ENC_OPEN_ENCODE_SESSION_EX_PARAMS openParams;
    memset(&openParams, 0, sizeof openParams);
    openParams.version = NV_ENC_OPEN_ENCODE_SESSION_EX_PARAMS_VER;
    openParams.deviceType = NV_ENC_DEVICE_TYPE_CUDA;
    openParams.device = g_sink.cu_ctx;
    openParams.apiVersion = NVENCAPI_VERSION;
    nvst = g_sink.nvenc_fn.nvEncOpenEncodeSessionEx(&openParams, &g_sink.nvenc_enc);
    if (nvst != NV_ENC_SUCCESS || !g_sink.nvenc_enc) {
        fprintf(stderr, "xm2v-nvenc: nvEncOpenEncodeSessionEx failed (%d)\n", (int)nvst);
        g_sink.cuda.cuCtxPopCurrent_v2(&prev);
        destroy_cuda_locked();
        return false;
    }

    uint32_t fps = g_sink.fps ? g_sink.fps : 60;
    uint32_t kbps = g_sink.kbps ? g_sink.kbps : 8000;

    NV_ENC_PRESET_CONFIG presetCfg;
    memset(&presetCfg, 0, sizeof presetCfg);
    presetCfg.version = NV_ENC_PRESET_CONFIG_VER;
    presetCfg.presetCfg.version = NV_ENC_CONFIG_VER;
    nvst = g_sink.nvenc_fn.nvEncGetEncodePresetConfigEx(
        g_sink.nvenc_enc, NV_ENC_CODEC_H264_GUID, NV_ENC_PRESET_P1_GUID,
        NV_ENC_TUNING_INFO_ULTRA_LOW_LATENCY, &presetCfg);
    if (nvst != NV_ENC_SUCCESS) {
        fprintf(stderr, "xm2v-nvenc: nvEncGetEncodePresetConfigEx failed (%d)\n", (int)nvst);
        g_sink.cuda.cuCtxPopCurrent_v2(&prev);
        destroy_cuda_locked();
        return false;
    }

    NV_ENC_CONFIG encCfg = presetCfg.presetCfg;
    encCfg.version = NV_ENC_CONFIG_VER;
    encCfg.gopLength = fps * 2;
    encCfg.frameIntervalP = 1; /* IPPP... zero B-frame reorder latency */
    encCfg.rcParams.rateControlMode = NV_ENC_PARAMS_RC_CBR;
    encCfg.rcParams.averageBitRate = kbps * 1000u;
    encCfg.rcParams.maxBitRate = kbps * 1000u;
    encCfg.rcParams.vbvBufferSize = (kbps * 1000u) / fps * 2;
    encCfg.rcParams.vbvInitialDelay = encCfg.rcParams.vbvBufferSize;
    encCfg.encodeCodecConfig.h264Config.idrPeriod = fps * 2;
    encCfg.encodeCodecConfig.h264Config.repeatSPSPPS = 1;
    encCfg.encodeCodecConfig.h264Config.chromaFormatIDC = 1;
    /* Emit BT.709 VUI metadata so NVENC ARGB->YUV CSC matches WebRTC/ffmpeg decoder color matrix */
    encCfg.encodeCodecConfig.h264Config.h264VUIParameters.videoSignalTypePresentFlag = 1;
    encCfg.encodeCodecConfig.h264Config.h264VUIParameters.videoFormat = 5; /* Unspecified */
    encCfg.encodeCodecConfig.h264Config.h264VUIParameters.videoFullRangeFlag = 0;
    encCfg.encodeCodecConfig.h264Config.h264VUIParameters.colourDescriptionPresentFlag = 1;
    encCfg.encodeCodecConfig.h264Config.h264VUIParameters.colourPrimaries = 1;          /* BT.709 */
    encCfg.encodeCodecConfig.h264Config.h264VUIParameters.transferCharacteristics = 1;  /* BT.709 */
    encCfg.encodeCodecConfig.h264Config.h264VUIParameters.colourMatrix = 1;             /* BT.709 */

    NV_ENC_INITIALIZE_PARAMS initParams;
    memset(&initParams, 0, sizeof initParams);
    initParams.version = NV_ENC_INITIALIZE_PARAMS_VER;
    initParams.encodeGUID = NV_ENC_CODEC_H264_GUID;
    initParams.presetGUID = NV_ENC_PRESET_P1_GUID;
    initParams.encodeWidth = g_sink.width;
    initParams.encodeHeight = g_sink.height;
    initParams.darWidth = g_sink.width;
    initParams.darHeight = g_sink.height;
    initParams.frameRateNum = fps;
    initParams.frameRateDen = 1;
    initParams.enablePTD = 1;
    initParams.tuningInfo = NV_ENC_TUNING_INFO_ULTRA_LOW_LATENCY;
    initParams.encodeConfig = &encCfg;
    initParams.maxEncodeWidth = g_sink.width;
    initParams.maxEncodeHeight = g_sink.height;

    nvst = g_sink.nvenc_fn.nvEncInitializeEncoder(g_sink.nvenc_enc, &initParams);
    if (nvst != NV_ENC_SUCCESS) {
        fprintf(stderr, "xm2v-nvenc: nvEncInitializeEncoder(%ux%u @%ufps) failed (%d)\n",
                g_sink.width, g_sink.height, fps, (int)nvst);
        g_sink.cuda.cuCtxPopCurrent_v2(&prev);
        destroy_cuda_locked();
        return false;
    }

    /* Bind NVENC I/O to our CUDA stream so cuWaitExternalSemaphoresAsync orders Vulkan->NVENC on GPU! */
    if (g_sink.nvenc_fn.nvEncSetIOCudaStreams) {
        nvst = g_sink.nvenc_fn.nvEncSetIOCudaStreams(g_sink.nvenc_enc, &g_sink.cu_stream, &g_sink.cu_stream);
        if (nvst != NV_ENC_SUCCESS) {
            fprintf(stderr, "xm2v-nvenc: nvEncSetIOCudaStreams failed (%d)\n", (int)nvst);
            g_sink.cuda.cuCtxPopCurrent_v2(&prev);
            destroy_cuda_locked();
            return false;
        }
    }

    /* 3. Register each Vulkan->CUDA CUarray (BGRA8 == NV_ENC_BUFFER_FORMAT_ARGB on LE) & create bitstream buffers */
    for (int i = 0; i < RING_SLOTS; i++) {
        NV_ENC_REGISTER_RESOURCE reg;
        memset(&reg, 0, sizeof reg);
        reg.version = NV_ENC_REGISTER_RESOURCE_VER;
        reg.resourceType = NV_ENC_INPUT_RESOURCE_TYPE_CUDAARRAY;
        reg.width = g_sink.width;
        reg.height = g_sink.height;
        reg.pitch = 0;
        reg.subResourceIndex = 0;
        reg.resourceToRegister = g_sink.cu_slots[i].arr;
        reg.bufferFormat = NV_ENC_BUFFER_FORMAT_ARGB;
        reg.bufferUsage = NV_ENC_INPUT_IMAGE;
        nvst = g_sink.nvenc_fn.nvEncRegisterResource(g_sink.nvenc_enc, &reg);
        if (nvst != NV_ENC_SUCCESS) {
            fprintf(stderr, "xm2v-nvenc: nvEncRegisterResource[%d] failed (%d)\n", i, (int)nvst);
            g_sink.cuda.cuCtxPopCurrent_v2(&prev);
            destroy_cuda_locked();
            return false;
        }
        g_sink.cu_slots[i].nv_reg = reg.registeredResource;

        NV_ENC_CREATE_BITSTREAM_BUFFER bs;
        memset(&bs, 0, sizeof bs);
        bs.version = NV_ENC_CREATE_BITSTREAM_BUFFER_VER;
        nvst = g_sink.nvenc_fn.nvEncCreateBitstreamBuffer(g_sink.nvenc_enc, &bs);
        if (nvst != NV_ENC_SUCCESS) {
            fprintf(stderr, "xm2v-nvenc: nvEncCreateBitstreamBuffer[%d] failed (%d)\n", i, (int)nvst);
            g_sink.cuda.cuCtxPopCurrent_v2(&prev);
            destroy_cuda_locked();
            return false;
        }
        g_sink.cu_slots[i].nv_bs = bs.bitstreamBuffer;
    }

    g_sink.cuda.cuCtxPopCurrent_v2(&prev);
    open_output_sink_locked();
    fprintf(stderr, "xm2v-nvenc: zero-copy Vulkan->CUDA->NVENC H.264 active (%ux%u @%ufps %ukbps)\n",
            g_sink.width, g_sink.height, fps, kbps);
    return true;
#endif
}

static bool alloc_ring_locked(Xm2vDevice *dev, uint32_t w, uint32_t h, uint32_t sink_mode) {
    /* Tear down previous ring cleanly; if new allocation fails, caller resets session state to IDLE */
    destroy_cuda_locked();
    for (int i = 0; i < RING_SLOTS; i++) {
        if (g_sink.slot_info[i].mem_fd >= 0) { close(g_sink.slot_info[i].mem_fd); g_sink.slot_info[i].mem_fd = -1; }
        if (g_sink.slot_info[i].sem_ready_fd >= 0) { close(g_sink.slot_info[i].sem_ready_fd); g_sink.slot_info[i].sem_ready_fd = -1; }
        if (g_sink.slot_info[i].sem_done_fd >= 0) { close(g_sink.slot_info[i].sem_done_fd); g_sink.slot_info[i].sem_done_fd = -1; }
    }
    if (g_sink.ring) {
        xm2v_export_ring_release(g_sink.ring);
        g_sink.ring = NULL;
    }
    if (g_sink.ring_vram_bytes) {
        vram_quota_free(g_sink.ring_vram_bytes);
        g_sink.ring_vram_bytes = 0;
    }

    uint64_t ring_bytes = (uint64_t)w * (uint64_t)h * 4ull * RING_SLOTS;
    if (!vram_quota_try_alloc(ring_bytes)) return false;
    Xm2vExportRing *ring = xm2v_export_ring_new(dev, w, h, RING_SLOTS);
    if (!ring) {
        vram_quota_free(ring_bytes);
        return false;
    }

    uint32_t all_ext = 1;
    for (int i = 0; i < RING_SLOTS; i++) {
        memset(&g_sink.slot_info[i], 0, sizeof g_sink.slot_info[i]);
        g_sink.slot_info[i].mem_fd = -1;
        g_sink.slot_info[i].sem_ready_fd = -1;
        g_sink.slot_info[i].sem_done_fd = -1;
        if (!xm2v_export_ring_slot_info(ring, (uint32_t)i, &g_sink.slot_info[i])) {
            for (int j = 0; j < i; j++) {
                if (g_sink.slot_info[j].mem_fd >= 0) { close(g_sink.slot_info[j].mem_fd); g_sink.slot_info[j].mem_fd = -1; }
                if (g_sink.slot_info[j].sem_ready_fd >= 0) { close(g_sink.slot_info[j].sem_ready_fd); g_sink.slot_info[j].sem_ready_fd = -1; }
                if (g_sink.slot_info[j].sem_done_fd >= 0) { close(g_sink.slot_info[j].sem_done_fd); g_sink.slot_info[j].sem_done_fd = -1; }
            }
            xm2v_export_ring_release(ring);
            vram_quota_free(ring_bytes);
            return false;
        }
        if (!g_sink.slot_info[i].external_ok) all_ext = 0;
    }

    uint64_t actual_bytes = 0;
    for (int i = 0; i < RING_SLOTS; i++) actual_bytes += g_sink.slot_info[i].mem_size;
    if (actual_bytes > ring_bytes) {
        if (!vram_quota_try_alloc(actual_bytes - ring_bytes)) {
            for (int j = 0; j < RING_SLOTS; j++) {
                if (g_sink.slot_info[j].mem_fd >= 0) { close(g_sink.slot_info[j].mem_fd); g_sink.slot_info[j].mem_fd = -1; }
                if (g_sink.slot_info[j].sem_ready_fd >= 0) { close(g_sink.slot_info[j].sem_ready_fd); g_sink.slot_info[j].sem_ready_fd = -1; }
                if (g_sink.slot_info[j].sem_done_fd >= 0) { close(g_sink.slot_info[j].sem_done_fd); g_sink.slot_info[j].sem_done_fd = -1; }
            }
            xm2v_export_ring_release(ring);
            vram_quota_free(ring_bytes);
            return false;
        }
        ring_bytes = actual_bytes;
    }

    g_sink.ring = ring;
    g_sink.ring_vram_bytes = ring_bytes;
    g_sink.width = w;
    g_sink.height = h;
    g_sink.external_ok = all_ext;
    g_sink.slot_cursor = 0;

    if (sink_mode != XM2V_SINK_MOCK && try_init_cuda_nvenc_locked()) {
        g_sink.backend = XM2V_BACKEND_NVENC;
    } else {
        g_sink.backend = XM2V_BACKEND_MOCK_RING;
        size_t need = (size_t)w * h * 4;
        free(g_sink.mock_buf);
        g_sink.mock_buf = malloc(need);
        g_sink.mock_buf_sz = g_sink.mock_buf ? need : 0;
    }
    return true;
}

static void *lease_reaper_thread(void *unused) {
    (void)unused;
    for (;;) {
        usleep(50000);
        pthread_mutex_lock(&g_sink.mu);
        if (!g_sink.running) {
            pthread_mutex_unlock(&g_sink.mu);
            return NULL;
        }
        uint64_t t = now_ms();
        if (g_sink.state == XM2V_STREAM_STREAMING && g_sink.lease_deadline_ms && t >= g_sink.lease_deadline_ms) {
            fprintf(stderr, "xm2v-worker: viewer lease expired (session %llu); releasing export ring\n",
                    (unsigned long long)g_sink.session_id);
            release_ring_locked();
        } else if (g_sink.state == XM2V_STREAM_GRACE && g_sink.grace_deadline_ms && t >= g_sink.grace_deadline_ms) {
            fprintf(stderr, "xm2v-worker: viewer grace window ended (session %llu); releasing export ring\n",
                    (unsigned long long)g_sink.session_id);
            release_ring_locked();
        }
        pthread_mutex_unlock(&g_sink.mu);
    }
}

void nvenc_sink_init(void) {
    pthread_mutex_lock(&g_sink.mu);
    if (!g_sink.reaper_started) {
        for (int i = 0; i < RING_SLOTS; i++) {
            g_sink.slot_info[i].mem_fd = -1;
            g_sink.slot_info[i].sem_ready_fd = -1;
            g_sink.slot_info[i].sem_done_fd = -1;
        }
        g_sink.running = true;
        g_sink.next_session_id = 1;
        if (pthread_create(&g_sink.reaper, NULL, lease_reaper_thread, NULL) == 0)
            g_sink.reaper_started = true;
    }
    pthread_mutex_unlock(&g_sink.mu);
}

void nvenc_sink_shutdown(void) {
    pthread_t th = 0;
    bool join = false;
    pthread_mutex_lock(&g_sink.mu);
    g_sink.running = false;
    release_ring_locked();
    if (g_sink.reaper_started) {
        th = g_sink.reaper;
        g_sink.reaper_started = false;
        join = true;
    }
    pthread_mutex_unlock(&g_sink.mu);
    if (join) pthread_join(th, NULL);
}

int nvenc_sink_start(Xm2vDevice *dev, const struct xm2v_ctrl_stream_start *req,
                     uint32_t default_w, uint32_t default_h,
                     struct xm2v_ctrl_stream_start_ans *ans) {
    if (!dev || !req || !ans) return -EINVAL;
    uint32_t w = 0, h = 0;
    clamp_dims(default_w ? default_w : req->max_w, default_h ? default_h : req->max_h,
               req->max_w, req->max_h, &w, &h);
    uint32_t fps = req->fps ? req->fps : 60;
    uint32_t ttl = req->lease_ttl_ms ? req->lease_ttl_ms : 15000;

    pthread_mutex_lock(&g_sink.mu);
    bool same_ep = (strncmp(g_sink.endpoint, req->endpoint, sizeof g_sink.endpoint - 1) == 0);
    bool reuse = (g_sink.state == XM2V_STREAM_STREAMING || g_sink.state == XM2V_STREAM_GRACE) &&
                 g_sink.ring && g_sink.width == w && g_sink.height == h &&
                 g_sink.sink_mode == req->sink_mode && same_ep;

    /* Populate target parameters BEFORE alloc_ring_locked so try_init_cuda_nvenc_locked uses them */
    g_sink.fps = fps;
    g_sink.kbps = req->kbps ? req->kbps : 8000;
    g_sink.max_w = req->max_w;
    g_sink.max_h = req->max_h;
    g_sink.sink_mode = req->sink_mode;
    snprintf(g_sink.endpoint, sizeof g_sink.endpoint, "%.*s", (int)(sizeof g_sink.endpoint - 1), req->endpoint);

    if (!reuse) {
        if (!alloc_ring_locked(dev, w, h, req->sink_mode)) {
            release_ring_locked(); /* Never leave STREAMING/GRACE without a valid ring */
            pthread_mutex_unlock(&g_sink.mu);
            return -EIO;
        }
        g_sink.session_id = g_sink.next_session_id++;
    } else if (g_sink.ipc_fd < 0 && g_sink.endpoint[0]) {
        open_output_sink_locked();
    }
    g_sink.state = XM2V_STREAM_STREAMING;
    g_sink.lease_deadline_ms = now_ms() + ttl;
    g_sink.grace_deadline_ms = 0;
    g_sink.force_idr = true;

    ans->session_id = g_sink.session_id;
    ans->actual_w = g_sink.width;
    ans->actual_h = g_sink.height;
    ans->backend = g_sink.backend;
    ans->external_ok = g_sink.external_ok;
    pthread_mutex_unlock(&g_sink.mu);
    return 0;
}

int nvenc_sink_heartbeat(const struct xm2v_ctrl_stream_hb *req,
                         struct xm2v_ctrl_stream_hb_ans *ans) {
    if (!req || !ans) return -EINVAL;
    pthread_mutex_lock(&g_sink.mu);
    if (g_sink.state == XM2V_STREAM_IDLE || !g_sink.ring ||
        (req->session_id && req->session_id != g_sink.session_id)) {
        pthread_mutex_unlock(&g_sink.mu);
        return -ENOENT;
    }
    uint32_t ttl = req->lease_ttl_ms ? req->lease_ttl_ms : 15000;
    g_sink.state = XM2V_STREAM_STREAMING;
    g_sink.lease_deadline_ms = now_ms() + ttl;
    g_sink.grace_deadline_ms = 0;
    ans->stream_state = g_sink.state;
    ans->nvenc_active = (g_sink.backend == XM2V_BACKEND_NVENC && g_sink.ring != NULL);
    ans->encoded_frames = g_sink.encoded_frames;
    pthread_mutex_unlock(&g_sink.mu);
    return 0;
}

int nvenc_sink_stop(const struct xm2v_ctrl_stream_stop *req) {
    if (!req) return -EINVAL;
    pthread_mutex_lock(&g_sink.mu);
    if (g_sink.state == XM2V_STREAM_IDLE || (req->session_id && req->session_id != g_sink.session_id)) {
        pthread_mutex_unlock(&g_sink.mu);
        return 0;
    }
    if (req->grace_ms == 0) {
        release_ring_locked();
    } else {
        g_sink.state = XM2V_STREAM_GRACE;
        g_sink.grace_deadline_ms = now_ms() + req->grace_ms;
    }
    pthread_mutex_unlock(&g_sink.mu);
    return 0;
}

int nvenc_sink_force_idr(void) {
    pthread_mutex_lock(&g_sink.mu);
    g_sink.force_idr = true;
    pthread_mutex_unlock(&g_sink.mu);
    return 0;
}

void nvenc_sink_on_present(Xm2vDevice *dev, const Xm2vTexture *tex,
                           uint32_t w, uint32_t h, uint64_t frame_seq, uint64_t pts_ns) {
    if (!dev || !tex) return;

    pthread_mutex_lock(&g_sink.mu);
    if (g_sink.state == XM2V_STREAM_IDLE || !g_sink.ring) {
        pthread_mutex_unlock(&g_sink.mu);
        return;
    }
    uint64_t t = now_ms();
    uint64_t min_gap = g_sink.fps ? (1000ull / g_sink.fps) : 16ull;
    if (!g_sink.force_idr && g_sink.last_encode_ms && (t - g_sink.last_encode_ms) < min_gap) {
        pthread_mutex_unlock(&g_sink.mu);
        return;
    }

    if (w && h) {
        uint32_t target_w = 0, target_h = 0;
        clamp_dims(w, h, g_sink.max_w, g_sink.max_h, &target_w, &target_h);
        if (target_w != g_sink.width || target_h != g_sink.height) {
            if (!alloc_ring_locked(dev, target_w, target_h, g_sink.sink_mode)) {
                release_ring_locked(); /* Reset to IDLE on rebuild OOM/failure */
                pthread_mutex_unlock(&g_sink.mu);
                return;
            }
            g_sink.force_idr = true;
        }
    }

    uint32_t slot = g_sink.slot_cursor++ % RING_SLOTS;
#ifdef HAVE_NVENCODEAPI_H
    bool use_nvenc = (g_sink.backend == XM2V_BACKEND_NVENC && g_sink.cu_ctx != NULL && g_sink.nvenc_enc != NULL);
#else
    bool use_nvenc = false;
#endif
    if (!xm2v_export_ring_blit(g_sink.ring, slot, tex, use_nvenc, !use_nvenc)) {
        pthread_mutex_unlock(&g_sink.mu);
        return;
    }

#ifdef HAVE_NVENCODEAPI_H
    if (use_nvenc) {
        CUcontext prev = NULL;
        g_sink.cuda.cuCtxPushCurrent_v2(g_sink.cu_ctx);

        /* 1. GPU-side wait for Vulkan blit completion (zero CPU stall, zero pixel copy) */
        CUDA_EXTERNAL_SEMAPHORE_WAIT_PARAMS wp;
        memset(&wp, 0, sizeof wp);
        g_sink.cuda.cuWaitExternalSemaphoresAsync(&g_sink.cu_slots[slot].sem_ready, &wp, 1, g_sink.cu_stream);

        NV_ENC_MAP_INPUT_RESOURCE map;
        memset(&map, 0, sizeof map);
        map.version = NV_ENC_MAP_INPUT_RESOURCE_VER;
        map.registeredResource = g_sink.cu_slots[slot].nv_reg;
        NVENCSTATUS nvst = g_sink.nvenc_fn.nvEncMapInputResource(g_sink.nvenc_enc, &map);
        if (nvst == NV_ENC_SUCCESS) {
            NV_ENC_PIC_PARAMS pic;
            memset(&pic, 0, sizeof pic);
            pic.version = NV_ENC_PIC_PARAMS_VER;
            pic.inputWidth = g_sink.width;
            pic.inputHeight = g_sink.height;
            pic.inputPitch = g_sink.width * 4;
            pic.inputBuffer = map.mappedResource;
            pic.outputBitstream = g_sink.cu_slots[slot].nv_bs;
            pic.bufferFmt = map.mappedBufferFmt;
            pic.pictureStruct = NV_ENC_PIC_STRUCT_FRAME;
            pic.inputTimeStamp = pts_ns;
            pic.frameIdx = (uint32_t)frame_seq;
            if (g_sink.force_idr) {
                pic.encodePicFlags = NV_ENC_PIC_FLAG_FORCEIDR | NV_ENC_PIC_FLAG_OUTPUT_SPSPPS;
            }
            nvst = g_sink.nvenc_fn.nvEncEncodePicture(g_sink.nvenc_enc, &pic);
            if (nvst == NV_ENC_SUCCESS) {
                NV_ENC_LOCK_BITSTREAM lock;
                memset(&lock, 0, sizeof lock);
                lock.version = NV_ENC_LOCK_BITSTREAM_VER;
                lock.outputBitstream = g_sink.cu_slots[slot].nv_bs;
                if (g_sink.nvenc_fn.nvEncLockBitstream(g_sink.nvenc_enc, &lock) == NV_ENC_SUCCESS) {
                    if (lock.bitstreamBufferPtr && lock.bitstreamSizeInBytes > 0) {
                        g_sink.last_frame_crc = xr_hash(lock.bitstreamBufferPtr, lock.bitstreamSizeInBytes);
                        write_bitstream_locked((const uint8_t *)lock.bitstreamBufferPtr, lock.bitstreamSizeInBytes);
                        g_sink.encoded_frames++;
                        g_sink.last_encode_ms = t;
                        g_sink.force_idr = false;
                    }
                    g_sink.nvenc_fn.nvEncUnlockBitstream(g_sink.nvenc_enc, g_sink.cu_slots[slot].nv_bs);
                }
            } else {
                fprintf(stderr, "xm2v-nvenc: nvEncEncodePicture failed (%d)\n", (int)nvst);
            }
            g_sink.nvenc_fn.nvEncUnmapInputResource(g_sink.nvenc_enc, map.mappedResource);
        } else {
            fprintf(stderr, "xm2v-nvenc: nvEncMapInputResource failed (%d)\n", (int)nvst);
        }

        /* 2. Signal sem_done on cu_stream so Vulkan can safely reuse this ExportRing slot */
        CUDA_EXTERNAL_SEMAPHORE_SIGNAL_PARAMS sp;
        memset(&sp, 0, sizeof sp);
        g_sink.cuda.cuSignalExternalSemaphoresAsync(&g_sink.cu_slots[slot].sem_done, &sp, 1, g_sink.cu_stream);
        g_sink.cuda.cuCtxPopCurrent_v2(&prev);
        pthread_mutex_unlock(&g_sink.mu);
        return;
    }
#else
    (void)frame_seq; (void)pts_ns;
#endif

    /* Mock ring verification: read blitted BGRA8 from Vulkan export slot and compute frame CRC */
    if (g_sink.mock_buf && g_sink.mock_buf_sz >= (size_t)g_sink.width * g_sink.height * 4) {
        if (xm2v_export_ring_read_slot(g_sink.ring, slot, g_sink.mock_buf, g_sink.mock_buf_sz)) {
            g_sink.last_frame_crc = xr_hash(g_sink.mock_buf, (uint64_t)g_sink.width * g_sink.height * 4);
            g_sink.encoded_frames++;
        }
    }
    g_sink.last_encode_ms = t;
    g_sink.force_idr = false;
    pthread_mutex_unlock(&g_sink.mu);
}

void nvenc_sink_get_stats(uint32_t *stream_state, uint32_t *nvenc_active,
                          uint32_t *export_ring_allocated, uint64_t *encoded_frames,
                          uint64_t *last_frame_crc) {
    pthread_mutex_lock(&g_sink.mu);
    if (stream_state) *stream_state = g_sink.state;
    /* nvenc_active is true ONLY when a real hardware NVENC session is running */
    if (nvenc_active) *nvenc_active = (g_sink.state != XM2V_STREAM_IDLE && g_sink.backend == XM2V_BACKEND_NVENC && g_sink.ring != NULL);
    if (export_ring_allocated) *export_ring_allocated = (g_sink.ring != NULL);
    if (encoded_frames) *encoded_frames = g_sink.encoded_frames;
    if (last_frame_crc) *last_frame_crc = g_sink.last_frame_crc;
    pthread_mutex_unlock(&g_sink.mu);
}
