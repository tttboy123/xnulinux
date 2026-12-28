// SPDX-License-Identifier: GPL-2.0-or-later
// AC-2: Cross-client VRAM IOSurface zero-copy sharing, seed-mismatch fallback, refcount safety
// across producer disconnect, and cross-client MTLSharedEvent synchronization.
#include "test_mux_helper.h"

static struct t_conn g_conn;

struct ev_wait_args {
    uint32_t cid;
    uint64_t ev_id;
    uint64_t target_val;
    uint64_t result;
};

static void *ev_waiter_thread(void *p) {
    struct ev_wait_args *a = p;
    uint64_t req[3] = { a->ev_id, a->target_val, 3000 };
    a->result = t_call_u64(&g_conn, a->cid, OP_xm2v_shared_event_wait_until, req, sizeof req);
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 3) { fprintf(stderr, "usage: %s HOST PORT\n", argv[0]); return 2; }
    if (!t_connect(&g_conn, argv[1], atoi(argv[2]), 101)) {
        fprintf(stderr, "t5_surface: connect failed\n"); return 1;
    }

    int fail = 0;
    uint32_t APP = 10, WS = 20;
    t_mux_ctrl_open_close(&g_conn, APP, MUX_OPEN);
    t_mux_ctrl_open_close(&g_conn, WS, MUX_OPEN);
    uint64_t dev_req[2] = { 1, XR_VERSION };
    if (!t_call_u64(&g_conn, APP, OP_xm2v_device_open, dev_req, sizeof dev_req) ||
        !t_call_u64(&g_conn, WS,  OP_xm2v_device_open, dev_req, sizeof dev_req)) {
        fprintf(stderr, "t5_surface: device_open failed\n"); return 1;
    }

    /* 1. App creates 128x128 BGRA8 texture (id=2), uploads gradient, publishes to sid=5001 gen=77 */
    enum { W = 128, H = 128 };
    Xm2vTextureDesc td = { 2, 80 /* BGRA8Unorm */, W, H, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
    uint8_t tmsg[16 + sizeof td];
    uint64_t thdr[2] = { 2, 1 }; memcpy(tmsg, thdr, 16); memcpy(tmsg + 16, &td, sizeof td);
    t_send_op_async(&g_conn, APP, OP_xm2v_texture_new, tmsg, sizeof tmsg);

    uint8_t *px = malloc(W * H * 4);
    for (int y = 0; y < H; y++) for (int x = 0; x < W; x++) {
        size_t o = (size_t)(y * W + x) * 4;
        px[o + 0] = (uint8_t)(x * 2);
        px[o + 1] = (uint8_t)(y * 2);
        px[o + 2] = (uint8_t)((x + y) & 255);
        px[o + 3] = 255;
    }
    size_t rsz = 13 * 8 + W * H * 4;
    uint8_t *rmsg = malloc(rsz);
    uint64_t ra[13] = { 2, 0, 0, 0, W, H, 1, 0, 0, W * 4, 0, W * 4, H };
    memcpy(rmsg, ra, 104); memcpy(rmsg + 104, px, W * H * 4);
    t_send_op_async(&g_conn, APP, OP_xm2v_texture_replace_region, rmsg, rsz);
    free(rmsg);

    uint64_t rx_before = g_conn.total_rx_data_bytes;
    uint64_t pub[7] = { 5001, 0, 2, 77, W, H, 80 };
    if (!t_call_u64(&g_conn, APP, OP_SURFACE_PUBLISH, pub, sizeof pub)) { fprintf(stderr, "FAIL: OP_SURFACE_PUBLISH failed\n"); fail++; }

    /* 2. WindowServer imports sid=5001 gen=77 into its own tex id=3 (0 bytes readback from App!) */
    uint8_t imsg[40 + sizeof td];
    uint64_t ihdr[5] = { 3, 1, 5001, 0, 77 };
    memcpy(imsg, ihdr, 40); memcpy(imsg + 40, &td, sizeof td);
    uint64_t imp_ok = t_call_u64(&g_conn, WS, OP_SURFACE_IMPORT, imsg, sizeof imsg);
    uint64_t rx_delta = g_conn.total_rx_data_bytes - rx_before;
    if (!imp_ok) { fprintf(stderr, "FAIL: OP_SURFACE_IMPORT exact match missed\n"); fail++; }
    if (rx_delta > 64) { fprintf(stderr, "FAIL: unexpected readback bytes=%llu during publish/import\n", (unsigned long long)rx_delta); fail++; }
    printf("t5_surface: App->WS VRAM import hit=%llu (wire rx=%llu B, 0 pixel readback)\n", (unsigned long long)imp_ok, (unsigned long long)rx_delta);

    /* 3. Format view reinterpretation import: BGRA8Unorm -> BGRA8Unorm_sRGB (81) into WS tex id=4 */
    Xm2vTextureDesc td_srgb = td; td_srgb.pixel_format = 81;
    uint64_t ihdr_v[5] = { 4, 1, 5001, 0, 77 };
    memcpy(imsg, ihdr_v, 40); memcpy(imsg + 40, &td_srgb, sizeof td_srgb);
    uint64_t imp_view_ok = t_call_u64(&g_conn, WS, OP_SURFACE_IMPORT, imsg, sizeof imsg);
    if (!imp_view_ok) { fprintf(stderr, "FAIL: OP_SURFACE_IMPORT sRGB view failed\n"); fail++; }

    /* 4. Seed mismatch fallback: expected_gen=999 must MISS (return 0) */
    uint64_t ihdr_miss[5] = { 5, 1, 5001, 0, 999 };
    memcpy(imsg, ihdr_miss, 40); memcpy(imsg + 40, &td, sizeof td);
    uint64_t imp_miss = t_call_u64(&g_conn, WS, OP_SURFACE_IMPORT, imsg, sizeof imsg);
    if (imp_miss != 0) { fprintf(stderr, "FAIL: seed mismatch should return 0, got %llu\n", (unsigned long long)imp_miss); fail++; }

    /* 5. Abruptly close producer APP (MUX_CLOSE) while WS still holds imported tex id=3 -> verify WS reads exact pixels! */
    t_mux_ctrl_open_close(&g_conn, APP, MUX_CLOSE);
    usleep(50000);

    uint64_t ga[13] = { 3, W * 4, 0, 0, 0, 0, W, H, 1, 0, 0, W * 4, H };
    uint64_t glen = 0;
    uint8_t *gans = t_call_op(&g_conn, WS, OP_xm2v_texture_get_bytes, ga, sizeof ga, &glen);
    if (!gans || glen != 8 + W * H * 4 || gans[0] == 0) {
        fprintf(stderr, "FAIL: WS read imported texture after App close failed (glen=%llu)\n", (unsigned long long)glen);
        fail++;
    } else if (memcmp(gans + 8, px, W * H * 4) != 0) {
        fprintf(stderr, "FAIL: WS imported texture pixels mismatch!\n");
        fail++;
    } else {
        printf("t5_surface: pixel-exact VRAM match verified even after producer client closed!\n");
    }
    free(gans);
    free(px);

    /* 6. Cross-client MTLSharedEvent export (APP2=11) -> import & wait (WS=20) -> signal (APP2=11) */
    uint32_t APP2 = 11;
    t_mux_ctrl_open_close(&g_conn, APP2, MUX_OPEN);
    t_call_u64(&g_conn, APP2, OP_xm2v_device_open, dev_req, sizeof dev_req);
    uint64_t ev_new[2] = { 10, 1 };
    t_send_op_async(&g_conn, APP2, OP_xm2v_shared_event_new, ev_new, sizeof ev_new);
    uint64_t ev_exp[1] = { 10 };
    uint64_t gid = t_call_u64(&g_conn, APP2, OP_SHARED_EVENT_EXPORT, ev_exp, sizeof ev_exp);
    if (!gid) { fprintf(stderr, "FAIL: OP_SHARED_EVENT_EXPORT returned 0\n"); fail++; }

    uint64_t ev_imp[3] = { 20, 1, gid };
    if (!t_call_u64(&g_conn, WS, OP_SHARED_EVENT_IMPORT, ev_imp, sizeof ev_imp)) {
        fprintf(stderr, "FAIL: OP_SHARED_EVENT_IMPORT failed\n"); fail++;
    }

    struct ev_wait_args wa = { .cid = WS, .ev_id = 20, .target_val = 42, .result = 0 };
    pthread_t wth; pthread_create(&wth, NULL, ev_waiter_thread, &wa);
    usleep(50000);
    uint64_t ev_sig[2] = { 10, 42 };
    t_send_op_async(&g_conn, APP2, OP_xm2v_shared_event_set_signaled_value, ev_sig, sizeof ev_sig);
    pthread_join(wth, NULL);
    if (!wa.result) { fprintf(stderr, "FAIL: cross-client SharedEvent wait_until did not wake\n"); fail++; }
    else printf("t5_surface: cross-client SharedEvent (gid=%llu) signaled & woken cleanly!\n", (unsigned long long)gid);

    /* 7. Regression for Codex #14: CTRL_SET_MODE(XM2V_MODE_FORCE_READBACK) disables remote surface import */
    struct xm2v_ctrl_set_mode m_force = { .flags = XM2V_MODE_FORCE_READBACK };
    if (t_ctrl(&g_conn, CTRL_SET_MODE, &m_force, sizeof m_force, NULL, NULL) != 0) {
        fprintf(stderr, "FAIL: CTRL_SET_MODE(FORCE_READBACK) failed\n"); fail++;
    }
    uint64_t ihdr_fb[5] = { 6, 1, 5001, 0, 77 };
    memcpy(imsg, ihdr_fb, 40); memcpy(imsg + 40, &td, sizeof td);
    if (t_call_u64(&g_conn, WS, OP_SURFACE_IMPORT, imsg, sizeof imsg) != 0) {
        fprintf(stderr, "FAIL: OP_SURFACE_IMPORT should return 0 under FORCE_READBACK\n"); fail++;
    }
    struct xm2v_ctrl_set_mode m_zero = { .flags = XM2V_MODE_ZERO_READBACK_SURFACE };
    if (t_ctrl(&g_conn, CTRL_SET_MODE, &m_zero, sizeof m_zero, NULL, NULL) != 0) {
        fprintf(stderr, "FAIL: CTRL_SET_MODE(ZERO_READBACK) failed\n"); fail++;
    }
    /* Re-enabled: surface 5001 is STILL alive even after producer APP exited (#4/#8)! */
    if (!t_call_u64(&g_conn, WS, OP_SURFACE_IMPORT, imsg, sizeof imsg)) {
        fprintf(stderr, "FAIL: OP_SURFACE_IMPORT should succeed after restoring ZERO_READBACK (and producer exit)\n"); fail++;
    } else {
        printf("t5_surface: CTRL_SET_MODE fallback & post-producer-exit VRAM persistence verified!\n");
    }

    struct xm2v_ctrl_stats st = { 0 };
    if (!t_get_stats(&g_conn, &st)) { fprintf(stderr, "FAIL: CTRL_STATS_REQ failed\n"); fail++; }
    else {
        printf("t5_surface: stats surface_hits=%llu surface_misses=%llu shared_events=%llu\n",
               (unsigned long long)st.surface_import_hits, (unsigned long long)st.surface_import_misses,
               (unsigned long long)st.shared_events_active);
        if (st.surface_import_hits < 3 || st.surface_import_misses < 1) {
            fprintf(stderr, "FAIL: unexpected hit/miss stats\n"); fail++;
        }
    }

    t_mux_ctrl_open_close(&g_conn, APP2, MUX_CLOSE);
    t_mux_ctrl_open_close(&g_conn, WS, MUX_CLOSE);
    t_close(&g_conn);
    printf(fail ? "t5_surface: FAILED (%d)\n" : "t5_surface: PASS (AC-2)\n", fail);
    return fail != 0;
}
