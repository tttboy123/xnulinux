// SPDX-License-Identifier: GPL-2.0-or-later
// AC-1: Single-sandbox merged xm2v-worker stress & zero-leak test.
// 1. 64 concurrent client_ids over ONE mux connection execute real Metal compute shaders (scale_and_offset) on shared VkDevice.
// 2. 200 abrupt MUX_OPEN -> allocate buffers/textures/queues/encoders -> MUX_CLOSE cycles (without client release).
// 3. Verify active_clients == 0 and live_objects == 0 via CTRL_STATS_REQ.
#include <stdatomic.h>
#include "test_mux_helper.h"

static uint8_t *g_air;
static size_t g_air_len;
static struct t_conn g_conn;
static _Atomic int g_errs = 0;

static void *client_compute_worker(void *arg) {
    uint32_t cid = (uint32_t)(uintptr_t)arg;
    if (!t_mux_ctrl_open_close(&g_conn, cid, MUX_OPEN)) { atomic_fetch_add(&g_errs, 1); return NULL; }

    /* 1. device_open -> id 1 */
    uint64_t dev_req[2] = { 1, XR_VERSION };
    if (!t_call_u64(&g_conn, cid, OP_xm2v_device_open, dev_req, sizeof dev_req)) {
        fprintf(stderr, "c=%u device_open failed\n", cid); atomic_fetch_add(&g_errs, 1); goto out;
    }

    /* 2. library_new_with_data -> id 2 */
    size_t lmsg_sz = 16 + g_air_len;
    uint8_t *lmsg = malloc(lmsg_sz);
    uint64_t lhdr[2] = { 2, 1 };
    memcpy(lmsg, lhdr, 16); memcpy(lmsg + 16, g_air, g_air_len);
    uint64_t lok = t_call_u64(&g_conn, cid, OP_xm2v_library_new_with_data, lmsg, lmsg_sz);
    free(lmsg);
    if (!lok) { fprintf(stderr, "c=%u library failed\n", cid); atomic_fetch_add(&g_errs, 1); goto out; }

    /* 3. library_new_function("scale_and_offset") -> id 3 */
    uint8_t fbuf[128]; uint8_t *p = fbuf;
    uint64_t fhdr[2] = { 3, 2 }; memcpy(p, fhdr, 16); p += 16;
    p = t_pack_str(p, "scale_and_offset");
    if (!t_call_u64(&g_conn, cid, OP_xm2v_library_new_function, fbuf, (size_t)(p - fbuf))) {
        fprintf(stderr, "c=%u function failed\n", cid); atomic_fetch_add(&g_errs, 1); goto out;
    }

    /* 4. compute_pipeline_new -> id 4, queue_new -> id 5 */
    uint64_t cp_req[3] = { 4, 1, 3 };
    if (!t_call_u64(&g_conn, cid, OP_xm2v_compute_pipeline_new, cp_req, sizeof cp_req)) {
        fprintf(stderr, "c=%u pso failed\n", cid); atomic_fetch_add(&g_errs, 1); goto out;
    }
    uint64_t q_req[2] = { 5, 1 };
    t_send_op_async(&g_conn, cid, OP_xm2v_queue_new, q_req, sizeof q_req);

    /* 5. buffers: in=6, out=7, scale=8 (N=256 floats) */
    enum { N = 256 };
    float in_data[N], scale = (float)(cid % 7 + 2);
    for (int i = 0; i < N; i++) in_data[i] = (float)(i + cid);

    uint8_t bmsg[6 * 8 + N * 4];
    uint64_t bh_in[6] = { 6, 1, N * 4, 0, 0, 1 };
    memcpy(bmsg, bh_in, 48); memcpy(bmsg + 48, in_data, sizeof in_data);
    t_send_op_async(&g_conn, cid, OP_xm2v_buffer_new, bmsg, 48 + sizeof in_data);

    uint64_t bh_out[6] = { 7, 1, N * 4, 0, 0, 0 };
    t_send_op_async(&g_conn, cid, OP_xm2v_buffer_new, bh_out, sizeof bh_out);

    uint64_t bh_sc[6] = { 8, 1, 4, 0, 0, 1 };
    memcpy(bmsg, bh_sc, 48); memcpy(bmsg + 48, &scale, 4);
    t_send_op_async(&g_conn, cid, OP_xm2v_buffer_new, bmsg, 48 + 4);

    /* 6. command buffer 9 + compute encoder 10 + dispatch + commit + wait */
    uint64_t cb_req[2] = { 9, 5 }; t_send_op_async(&g_conn, cid, OP_xm2v_command_buffer_new, cb_req, sizeof cb_req);
    uint64_t ce_req[2] = { 10, 9 }; t_send_op_async(&g_conn, cid, OP_xm2v_compute_encoder_new, ce_req, sizeof ce_req);
    uint64_t sp_req[2] = { 10, 4 }; t_send_op_async(&g_conn, cid, OP_xm2v_compute_encoder_set_pipeline, sp_req, sizeof sp_req);
    uint64_t sb0[4] = { 10, 6, 0, 0 }; t_send_op_async(&g_conn, cid, OP_xm2v_compute_encoder_set_buffer, sb0, sizeof sb0);
    uint64_t sb1[4] = { 10, 7, 0, 1 }; t_send_op_async(&g_conn, cid, OP_xm2v_compute_encoder_set_buffer, sb1, sizeof sb1);
    uint64_t sb2[4] = { 10, 8, 0, 2 }; t_send_op_async(&g_conn, cid, OP_xm2v_compute_encoder_set_buffer, sb2, sizeof sb2);
    uint64_t disp[7] = { 10, N, 1, 1, 64, 1, 1 }; t_send_op_async(&g_conn, cid, OP_xm2v_compute_encoder_dispatch_threads, disp, sizeof disp);
    uint64_t end_req[1] = { 10 }; t_send_op_async(&g_conn, cid, OP_xm2v_compute_encoder_end, end_req, sizeof end_req);
    uint64_t com_req[1] = { 9 }; t_send_op_async(&g_conn, cid, OP_xm2v_command_buffer_commit, com_req, sizeof com_req);

    uint64_t wait_req[4] = { 9, 10000, 1, 7 }; /* wait + readback buffer 7 */
    uint64_t alen = 0;
    uint8_t *ans = t_call_op(&g_conn, cid, OP_xm2v_command_buffer_wait_until_completed, wait_req, sizeof wait_req, &alen);
    if (!ans || alen < 16) {
        fprintf(stderr, "c=%u wait failed (alen=%llu)\n", cid, (unsigned long long)alen);
        atomic_fetch_add(&g_errs, 1);
    } else {
        uint64_t st = 0, el = 0; memcpy(&st, ans, 8); memcpy(&el, ans + 8, 8);
        size_t off = 16 + (size_t)((el + 7) & ~7ull);
        if (st != 4 || alen < off + 24 + N * 4) {
            fprintf(stderr, "c=%u bad status=%llu alen=%llu\n", cid, (unsigned long long)st, (unsigned long long)alen);
            atomic_fetch_add(&g_errs, 1);
        } else {
            float got[N];
            memcpy(got, ans + off + 24, sizeof got);
            int bad = 0;
            for (int i = 0; i < N; i++) {
                float want = in_data[i] * scale + (float)i;
                if (got[i] != want) bad++;
            }
            if (bad) {
                fprintf(stderr, "c=%u compute mismatch: %d/%d wrong (got[1]=%g)\n", cid, bad, N, got[1]);
                atomic_fetch_add(&g_errs, 1);
            }
        }
    }
    free(ans);

out:
    /* Deliberately close WITHOUT explicitly releasing buffers/pipelines/queues to test server teardown! */
    t_mux_ctrl_open_close(&g_conn, cid, MUX_CLOSE);
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 4) { fprintf(stderr, "usage: %s HOST PORT AIR_FILE\n", argv[0]); return 2; }
    FILE *f = fopen(argv[3], "rb");
    if (!f) { perror(argv[3]); return 1; }
    fseek(f, 0, SEEK_END); g_air_len = (size_t)ftell(f); rewind(f);
    g_air = malloc(g_air_len);
    if (fread(g_air, 1, g_air_len, f) != g_air_len) { fclose(f); return 1; }
    fclose(f);

    if (!t_connect(&g_conn, argv[1], atoi(argv[2]), 42)) {
        fprintf(stderr, "t4_mux: connect failed\n"); return 1;
    }
    printf("t4_mux: connected v8 sandbox=42 caps=0x%llx\n", (unsigned long long)g_conn.caps);

    /* Phase A: 64 concurrent Metal clients on ONE sandbox worker */
    enum { NCLIENTS = 64 };
    pthread_t th[NCLIENTS];
    double t0 = t_now_ms();
    for (int i = 0; i < NCLIENTS; i++) pthread_create(&th[i], NULL, client_compute_worker, (void *)(uintptr_t)(i + 1));
    for (int i = 0; i < NCLIENTS; i++) pthread_join(th[i], NULL);
    printf("t4_mux: %d concurrent compute clients done in %.1f ms (errs=%d)\n", NCLIENTS, t_now_ms() - t0, atomic_load(&g_errs));

    /* Phase B: 200 rapid abrupt open/allocate/close churn cycles */
    for (int r = 0; r < 200; r++) {
        uint32_t cid = (uint32_t)(100 + (r % 64));
        t_mux_ctrl_open_close(&g_conn, cid, MUX_OPEN);
        uint64_t dev_req[2] = { 1, XR_VERSION };
        t_call_u64(&g_conn, cid, OP_xm2v_device_open, dev_req, sizeof dev_req);
        uint64_t b1[6] = { 2, 1, 65536, 0, 0, 0 };
        t_send_op_async(&g_conn, cid, OP_xm2v_buffer_new, b1, sizeof b1);
        Xm2vTextureDesc td = { 2, 80, 64, 64, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
        uint8_t tmsg[16 + sizeof td];
        uint64_t thdr[2] = { 3, 1 }; memcpy(tmsg, thdr, 16); memcpy(tmsg + 16, &td, sizeof td);
        t_send_op_async(&g_conn, cid, OP_xm2v_texture_new, tmsg, sizeof tmsg);
        uint64_t q1[2] = { 4, 1 }; t_send_op_async(&g_conn, cid, OP_xm2v_queue_new, q1, sizeof q1);
        uint64_t cb1[2] = { 5, 4 }; t_send_op_async(&g_conn, cid, OP_xm2v_command_buffer_new, cb1, sizeof cb1);
        uint64_t be1[2] = { 6, 5 }; t_send_op_async(&g_conn, cid, OP_xm2v_blit_encoder_new, be1, sizeof be1);
        /* Abrupt close with active unended encoder + texture + buffer + queue! */
        t_mux_ctrl_open_close(&g_conn, cid, MUX_CLOSE);
    }

    /* Phase C (Regression for Codex #5): 6 closing clients with long-running shared_event_wait_until
     * MUST NOT starve the 4-thread worker pool or block a 7th client from running & signaling them! */
    uint32_t SIG = 200;
    t_mux_ctrl_open_close(&g_conn, SIG, MUX_OPEN);
    uint64_t dev_req_c[2] = { 1, XR_VERSION };
    if (!t_call_u64(&g_conn, SIG, OP_xm2v_device_open, dev_req_c, sizeof dev_req_c)) {
        fprintf(stderr, "FAIL: Phase C signaller device_open\n"); atomic_fetch_add(&g_errs, 1);
    }
    uint64_t ev_new_c[2] = { 2, 1 };
    t_send_op_async(&g_conn, SIG, OP_xm2v_shared_event_new, ev_new_c, sizeof ev_new_c);
    uint64_t ev_exp_c[1] = { 2 };
    uint64_t gid_c = t_call_u64(&g_conn, SIG, OP_SHARED_EVENT_EXPORT, ev_exp_c, sizeof ev_exp_c);
    if (!gid_c) { fprintf(stderr, "FAIL: Phase C export failed\n"); atomic_fetch_add(&g_errs, 1); }

    for (uint32_t wcid = 201; wcid <= 206; wcid++) {
        t_mux_ctrl_open_close(&g_conn, wcid, MUX_OPEN);
        t_call_u64(&g_conn, wcid, OP_xm2v_device_open, dev_req_c, sizeof dev_req_c);
        uint64_t ev_imp_c[3] = { 2, 1, gid_c };
        t_call_u64(&g_conn, wcid, OP_SHARED_EVENT_IMPORT, ev_imp_c, sizeof ev_imp_c);
        /* Queue a 5-second wait, then immediately close the client! */
        uint64_t wreq[3] = { 2, 99, 5000 };
        t_send_op_async(&g_conn, wcid, OP_xm2v_shared_event_wait_until, wreq, sizeof wreq);
        t_mux_ctrl_open_close(&g_conn, wcid, MUX_CLOSE);
    }
    usleep(50000);
    /* If worker pool threads were deadlocked inside sv_client_destroy, this call would hang 5s! */
    double tc0 = t_now_ms();
    uint64_t sig_req_c[2] = { 2, 99 };
    t_send_op_async(&g_conn, SIG, OP_xm2v_shared_event_set_signaled_value, sig_req_c, sizeof sig_req_c);
    /* Also verify a fresh client can open & answer immediately (< 500ms) */
    uint32_t PROBE = 207;
    t_mux_ctrl_open_close(&g_conn, PROBE, MUX_OPEN);
    uint64_t pok = t_call_u64(&g_conn, PROBE, OP_xm2v_device_open, dev_req_c, sizeof dev_req_c);
    double tc_ms = t_now_ms() - tc0;
    t_mux_ctrl_open_close(&g_conn, PROBE, MUX_CLOSE);
    t_mux_ctrl_open_close(&g_conn, SIG, MUX_CLOSE);
    if (!pok || tc_ms > 500.0) {
        fprintf(stderr, "FAIL: Phase C worker pool starved by closing waiters (pok=%llu, %.1f ms)\n",
                (unsigned long long)pok, tc_ms);
        atomic_fetch_add(&g_errs, 1);
    } else {
        printf("t4_mux: non-blocking close under 6 inflight waits verified (%.1f ms)\n", tc_ms);
    }

    /* Wait briefly for async close teardown on worker pool, then assert live_objects == 0 */
    struct xm2v_ctrl_stats st = { 0 };
    for (int i = 0; i < 60; i++) {
        usleep(25000);
        if (t_get_stats(&g_conn, &st) && st.active_clients == 0 && st.live_objects == 0) break;
    }
    printf("t4_mux: stats active_clients=%u total_opened=%u live_objects=%llu\n",
           st.active_clients, st.total_clients_opened, (unsigned long long)st.live_objects);

    int fail = atomic_load(&g_errs);
    if (st.active_clients != 0) { fprintf(stderr, "FAIL: active_clients=%u != 0\n", st.active_clients); fail++; }
    if (st.live_objects != 0)   { fprintf(stderr, "FAIL: live_objects=%llu != 0 (HANDLE LEAK!)\n", (unsigned long long)st.live_objects); fail++; }
    if (st.total_clients_opened < 272) { fprintf(stderr, "FAIL: total_opened=%u < 272\n", st.total_clients_opened); fail++; }

    t_close(&g_conn);
    free(g_air);
    printf(fail ? "t4_mux: FAILED (%d)\n" : "t4_mux: PASS (AC-1)\n", fail);
    return fail != 0;
}
