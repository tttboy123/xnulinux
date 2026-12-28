// SPDX-License-Identifier: GPL-2.0-or-later
// P2-AC-2: QUIC multi-stream zero Head-of-Line (HoL) blocking verification.
// Client 1 continuously blasts 2 MiB texture uploads/readbacks on its dedicated QUIC stream while:
//   - Stream 0 (Control Plane) fires 50x CTRL_STATS_REQ and measures P99 latency (< 5 ms target).
//   - Client 2 (Interactive Stream) fires 50x synchronous RPCs concurrently.
// Verifies strict per-stream ordering, zero data corruption, and Stream 0 latency isolation.
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include "test_mux_helper.h"

static struct t_conn g_conn;
static _Atomic int g_stop_bulk = 0;
static _Atomic int g_bulk_rounds = 0;
static _Atomic int g_errs = 0;

static void *bulk_flood_thread(void *arg) {
    (void)arg;
    uint32_t CID = 1;
    enum { W = 1024, H = 512 }; /* 2 MiB BGRA8 per upload */
    Xm2vTextureDesc td = { 2, 80, W, H, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
    uint8_t tmsg[16 + sizeof td];
    uint64_t thdr[2] = { 2, 1 };
    memcpy(tmsg, thdr, 16); memcpy(tmsg + 16, &td, sizeof td);
    t_send_op_async(&g_conn, CID, OP_xm2v_texture_new, tmsg, sizeof tmsg);

    size_t pxsz = (size_t)W * H * 4;
    uint8_t *rmsg = malloc(104 + pxsz);
    uint64_t ra[13] = { 2, 0, 0, 0, W, H, 1, 0, 0, W * 4, 0, W * 4, H };
    memcpy(rmsg, ra, 104);
    uint8_t *want = malloc(pxsz);
    int last_seq = 0;
    while (!atomic_load(&g_stop_bulk)) {
        last_seq++;
        uint8_t seed = (uint8_t)((last_seq * 37) & 0xff);
        for (size_t k = 0; k < pxsz; k++) rmsg[104 + k] = (uint8_t)((seed + (k & 0xff)) & 0xff);
        if (!t_send_op_async(&g_conn, CID, OP_xm2v_texture_replace_region, rmsg, 104 + pxsz)) {
            atomic_fetch_add(&g_errs, 1);
            break;
        }
        atomic_fetch_add(&g_bulk_rounds, 1);
        usleep(2000);
    }
    /* Sync verify ordering + complete 2 MiB byte-exact integrity against the EXACT last round! */
    uint8_t seed = (uint8_t)((last_seq * 37) & 0xff);
    for (size_t k = 0; k < pxsz; k++) want[k] = (uint8_t)((seed + (k & 0xff)) & 0xff);
    uint64_t ga[13] = { 2, W * 4, 0, 0, 0, 0, W, H, 1, 0, 0, W * 4, H };
    uint64_t glen = 0;
    uint8_t *gans = t_call_op(&g_conn, CID, OP_xm2v_texture_get_bytes, ga, sizeof ga, &glen);
    if (!gans || glen != 8 + pxsz || gans[0] == 0 || memcmp(gans + 8, want, pxsz) != 0) {
        fprintf(stderr, "FAIL: Client 1 bulk stream 2 MiB full-buffer readback mismatch (glen=%llu, last_seq=%d)\n",
                (unsigned long long)glen, last_seq);
        atomic_fetch_add(&g_errs, 1);
    }
    free(gans);
    free(want);
    free(rmsg);
    return NULL;
}

static int cmp_dbl(const void *a, const void *b) {
    double da = *(const double *)a, db = *(const double *)b;
    return (da > db) - (da < db);
}

int main(int argc, char **argv) {
    if (argc < 3) { fprintf(stderr, "usage: %s HOST PORT\n", argv[0]); return 2; }
    if (!t_connect(&g_conn, argv[1], atoi(argv[2]), 42)) {
        fprintf(stderr, "t9_quic_hol: connect failed\n");
        return 1;
    }
    if (!g_conn.use_quic) {
        fprintf(stderr, "FAIL: t9_quic_hol requires QUIC transport (set XM2V_TEST_QUIC_CA/CERT/KEY)\n");
        t_close(&g_conn);
        return 1;
    }

    t_mux_ctrl_open_close(&g_conn, 1, MUX_OPEN);
    t_mux_ctrl_open_close(&g_conn, 2, MUX_OPEN);
    uint64_t dev_req[2] = { 1, XR_VERSION };
    if (!t_call_u64(&g_conn, 1, OP_xm2v_device_open, dev_req, sizeof dev_req) ||
        !t_call_u64(&g_conn, 2, OP_xm2v_device_open, dev_req, sizeof dev_req)) {
        fprintf(stderr, "t9_quic_hol: device_open failed\n");
        return 1;
    }

    pthread_t bth;
    pthread_create(&bth, NULL, bulk_flood_thread, NULL);
    usleep(30000); /* Let Client 1 saturate bulk uploads */

    enum { NPROBES = 50 };
    double ctrl_lat[NPROBES], c2_lat[NPROBES];
    for (int i = 0; i < NPROBES; i++) {
        double t0 = t_now_ms();
        struct xm2v_ctrl_stats st = { 0 };
        if (!t_get_stats(&g_conn, &st)) atomic_fetch_add(&g_errs, 1);
        ctrl_lat[i] = t_now_ms() - t0;

        double t1 = t_now_ms();
        uint64_t dn_req[2] = { 1, 0 };
        uint64_t dlen = 0;
        uint8_t *dans = t_call_op(&g_conn, 2, OP_xm2v_device_name, dn_req, sizeof dn_req, &dlen);
        c2_lat[i] = t_now_ms() - t1;
        if (!dans || dlen == 0) {
            fprintf(stderr, "FAIL: Stream 2 device_name probe %d failed (dlen=%llu)\n", i, (unsigned long long)dlen);
            atomic_fetch_add(&g_errs, 1);
        }
        free(dans);
        usleep(3000);
    }

    atomic_store(&g_stop_bulk, 1);
    pthread_join(bth, NULL);

    qsort(ctrl_lat, NPROBES, sizeof(double), cmp_dbl);
    qsort(c2_lat, NPROBES, sizeof(double), cmp_dbl);
    double ctrl_p50 = ctrl_lat[NPROBES / 2], ctrl_p99 = ctrl_lat[NPROBES - 1];
    double c2_p50 = c2_lat[NPROBES / 2], c2_p99 = c2_lat[NPROBES - 1];
    int rounds = atomic_load(&g_bulk_rounds);

    printf("t9_quic_hol: bulk_uploads=%d (%d MiB) | Stream0 CTRL p50=%.2f ms p99=%.2f ms | Stream2 RPC p50=%.2f ms p99=%.2f ms\n",
           rounds, rounds * 2, ctrl_p50, ctrl_p99, c2_p50, c2_p99);

    int fail = atomic_load(&g_errs);
    if (rounds < 5) { fprintf(stderr, "FAIL: too few bulk rounds (%d)\n", rounds); fail++; }
    if (ctrl_p99 >= 5.0) { fprintf(stderr, "FAIL: Stream 0 CTRL p99=%.2f ms >= 5.0 ms target (HoL blocked!)\n", ctrl_p99); fail++; }
    if (c2_p99 >= 10.0) { fprintf(stderr, "FAIL: Stream 2 RPC p99=%.2f ms >= 10.0 ms (HoL blocked!)\n", c2_p99); fail++; }

    t_mux_ctrl_open_close(&g_conn, 1, MUX_CLOSE);
    t_mux_ctrl_open_close(&g_conn, 2, MUX_CLOSE);
    t_close(&g_conn);
    printf(fail ? "t9_quic_hol: FAILED (%d)\n" : "t9_quic_hol: PASS (P2-AC-2)\n", fail);
    return fail != 0;
}
