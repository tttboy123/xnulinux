// SPDX-License-Identifier: GPL-2.0-or-later
// P3-AC-1 & P3-AC-2: Per-sandbox VRAM hard quota enforcement, zero double-counting on shared
// IOSurfaces, zero-leak teardown, dynamic CTRL_SET_QUOTA, and GPU Hang circuit breaker (exit 86).
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "test_mux_helper.h"

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s HOST PORT [--trip-hang]\n", argv[0]);
        return 2;
    }
    bool trip_hang = (argc > 3 && strcmp(argv[3], "--trip-hang") == 0);
    struct t_conn c;
    if (!t_connect(&c, argv[1], atoi(argv[2]), 42)) {
        fprintf(stderr, "t11_quota_hang: connect failed\n");
        return 1;
    }
    int fail = 0;

    if (trip_hang) {
        /* P3-AC-2: Inject 2 synthetic hangs against --hang-threshold 2 worker -> expect exit code 86 */
        struct xm2v_ctrl_inject_hang ih = { .count = 2 };
        (void)t_ctrl(&c, CTRL_INJECT_HANG, &ih, sizeof ih, NULL, NULL);
        usleep(100000);
        t_close(&c);
        printf("t11_quota_hang: injected 2 hangs (circuit breaker trigger sent)\n");
        return 0;
    }

    /* P3-AC-1: Expect worker started with --vram-quota-mb 8 (8 MiB = 8388608 B) */
    uint32_t C1 = 1, C2 = 2;
    t_mux_ctrl_open_close(&c, C1, MUX_OPEN);
    t_mux_ctrl_open_close(&c, C2, MUX_OPEN);
    uint64_t dev_req[2] = { 1, XR_VERSION };
    if (!t_call_u64(&c, C1, OP_xm2v_device_open, dev_req, sizeof dev_req) ||
        !t_call_u64(&c, C2, OP_xm2v_device_open, dev_req, sizeof dev_req)) {
        fprintf(stderr, "FAIL: device_open\n");
        return 1;
    }

    struct xm2v_ctrl_stats st = { 0 };
    if (!t_get_stats(&c, &st) || st.vram_quota_bytes != (8ull << 20) || st.vram_used_bytes != 0) {
        fprintf(stderr, "FAIL: expected initial quota=8MiB used=0, got quota=%llu used=%llu\n",
                (unsigned long long)st.vram_quota_bytes, (unsigned long long)st.vram_used_bytes);
        fail++;
    }

    /* 1. Allocate 4 MiB buffer (id=2) + 2 MiB BGRA8 texture (id=3, 1024x512x4) -> used == 6 MiB */
    uint64_t b4m[6] = { 2, 1, 4ull << 20, 0, 0, 0 };
    t_send_op_async(&c, C1, OP_xm2v_buffer_new, b4m, sizeof b4m);

    Xm2vTextureDesc td2m = { 2, 80, 1024, 512, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
    uint8_t tmsg[16 + sizeof td2m];
    uint64_t th3[2] = { 3, 1 };
    memcpy(tmsg, th3, 16); memcpy(tmsg + 16, &td2m, sizeof td2m);
    t_send_op_async(&c, C1, OP_xm2v_texture_new, tmsg, sizeof tmsg);

    /* Publish tex 3 and import into C2 -> MUST NOT double-count VRAM! */
    uint64_t pub[7] = { 7001, 0, 3, 1, 1024, 512, 80 };
    if (!t_call_u64(&c, C1, OP_SURFACE_PUBLISH, pub, sizeof pub)) {
        fprintf(stderr, "FAIL: publish failed\n"); fail++;
    }
    uint8_t imsg[40 + sizeof td2m];
    uint64_t ihdr[5] = { 3, 1, 7001, 0, 1 };
    memcpy(imsg, ihdr, 40); memcpy(imsg + 40, &td2m, sizeof td2m);
    if (!t_call_u64(&c, C2, OP_SURFACE_IMPORT, imsg, sizeof imsg)) {
        fprintf(stderr, "FAIL: import failed\n"); fail++;
    }

    t_get_stats(&c, &st);
    printf("t11: after 4MiB buf + 2MiB shared tex: used=%llu B peak=%llu B rejects=%llu\n",
           (unsigned long long)st.vram_used_bytes, (unsigned long long)st.vram_peak_bytes,
           (unsigned long long)st.vram_quota_rejects);
    if (st.vram_used_bytes != (6ull << 20)) {
        fprintf(stderr, "FAIL: expected 6 MiB used (no double-count), got %llu\n",
                (unsigned long long)st.vram_used_bytes);
        fail++;
    }

    /* 2. Attempt 4 MiB texture (1024x1024x4) -> MUST be gracefully rejected (6+4=10 > 8 MiB)! */
    Xm2vTextureDesc td4m = { 2, 80, 1024, 1024, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
    uint64_t th4[2] = { 4, 1 };
    memcpy(tmsg, th4, 16); memcpy(tmsg + 16, &td4m, sizeof td4m);
    t_send_op_async(&c, C1, OP_xm2v_texture_new, tmsg, sizeof tmsg);
    /* Sync via OP_xm2v_last_error to confirm error string & that worker is still alive! */
    uint64_t elen = 0;
    uint8_t *ebuf = t_call_op(&c, C1, OP_xm2v_last_error, NULL, 0, &elen);
    char errstr[256] = { 0 };
    if (ebuf && elen) {
        size_t n = elen < sizeof errstr - 1 ? (size_t)elen : sizeof errstr - 1;
        memcpy(errstr, ebuf, n);
    }
    free(ebuf);
    t_get_stats(&c, &st);
    printf("t11: over-quota 4MiB tex rejected: last_err='%s' rejects=%llu used=%llu B\n",
           errstr, (unsigned long long)st.vram_quota_rejects, (unsigned long long)st.vram_used_bytes);
    if (st.vram_quota_rejects < 1 || !strstr(errstr, "VRAM quota") || st.vram_used_bytes != (6ull << 20)) {
        fprintf(stderr, "FAIL: expected VRAM quota rejection without corrupting used bytes\n");
        fail++;
    }

    /* 3. Dynamic CTRL_SET_QUOTA -> 16 MiB -> now 4 MiB texture succeeds (used == 10 MiB)! */
    struct xm2v_ctrl_set_quota sq = { .vram_quota_bytes = 16ull << 20 };
    if (t_ctrl(&c, CTRL_SET_QUOTA, &sq, sizeof sq, NULL, NULL) != 0) {
        fprintf(stderr, "FAIL: CTRL_SET_QUOTA failed\n"); fail++;
    }
    uint64_t th5[2] = { 5, 1 };
    memcpy(tmsg, th5, 16); memcpy(tmsg + 16, &td4m, sizeof td4m);
    t_send_op_async(&c, C1, OP_xm2v_texture_new, tmsg, sizeof tmsg);
    uint64_t rid_req[1] = { 5 };
    (void)t_call_u64(&c, C1, OP_xm2v_texture_gpu_resource_id, rid_req, sizeof rid_req);
    t_get_stats(&c, &st);
    printf("t11: after CTRL_SET_QUOTA(16MiB) + 4MiB tex: used=%llu B quota=%llu B\n",
           (unsigned long long)st.vram_used_bytes, (unsigned long long)st.vram_quota_bytes);
    if (st.vram_used_bytes != (10ull << 20) || st.vram_quota_bytes != (16ull << 20)) {
        fprintf(stderr, "FAIL: expected 10 MiB used / 16 MiB quota\n"); fail++;
    }

    /* 4. Unpublish surface 7001 and abruptly close C1 & C2 -> VRAM used MUST return to 0 B! */
    uint64_t unpub[3] = { 7001, 0, 1 };
    t_send_op_async(&c, C1, OP_SURFACE_UNPUBLISH, unpub, sizeof unpub);
    t_mux_ctrl_open_close(&c, C1, MUX_CLOSE);
    t_mux_ctrl_open_close(&c, C2, MUX_CLOSE);
    for (int i = 0; i < 40; i++) {
        usleep(25000);
        if (t_get_stats(&c, &st) && st.active_clients == 0 && st.vram_used_bytes == 0) break;
    }
    printf("t11: after abrupt close: active=%u live_objects=%llu vram_used=%llu B peak=%llu B\n",
           st.active_clients, (unsigned long long)st.live_objects,
           (unsigned long long)st.vram_used_bytes, (unsigned long long)st.vram_peak_bytes);
    if (st.active_clients != 0 || st.live_objects != 0 || st.vram_used_bytes != 0) {
        fprintf(stderr, "FAIL: VRAM or handle leak after client close!\n");
        fail++;
    }

    t_close(&c);
    printf(fail ? "t11_quota_hang: FAILED (%d)\n" : "t11_quota_hang: PASS (P3-AC-1)\n", fail);
    return fail != 0;
}
