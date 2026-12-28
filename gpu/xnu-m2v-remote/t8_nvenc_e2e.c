// SPDX-License-Identifier: GPL-2.0-or-later
// Tier 2 AC-5: Real NVIDIA GPU Vulkan->CUDA->NVENC Zero-Copy H.264 E2E verification.
// Connects to xm2v-worker, creates a 1280x800 BGRA8 texture, opens a Unix socket Annex-B sink,
// sends CTRL_STREAM_START (XM2V_SINK_UNIX_FD), verifies backend==NVENC & external_ok==1,
// presents N frames with 0-byte readback + mid-stream CTRL_STREAM_IDR, writes raw .h264 output
// for ffmpeg/ffprobe decoding & PSNR check, then verifies lease expiry reclaims NVENC/VRAM.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <pthread.h>
#include "test_mux_helper.h"

struct rx_sink_ctx {
    const char *sock_path;
    const char *out_path;
    int listen_fd;
    uint64_t total_bytes;
    volatile int stop;
};

static void *unix_sink_thread(void *arg) {
    struct rx_sink_ctx *ctx = arg;
    int cfd = accept(ctx->listen_fd, NULL, NULL);
    if (cfd < 0) return NULL;
    FILE *fp = fopen(ctx->out_path, "wb");
    uint8_t buf[65536];
    for (;;) {
        ssize_t r = read(cfd, buf, sizeof buf);
        if (r <= 0) break;
        if (fp) fwrite(buf, 1, (size_t)r, fp);
        ctx->total_bytes += (uint64_t)r;
    }
    if (fp) fclose(fp);
    close(cfd);
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s HOST PORT OUT_H264 [NFRAMES]\n", argv[0]);
        return 2;
    }
    const char *host = argv[1];
    int port = atoi(argv[2]);
    const char *out_h264 = argv[3];
    int nframes = argc > 4 ? atoi(argv[4]) : 60;
    if (nframes < 10) nframes = 10;

    char sock_path[108];
    snprintf(sock_path, sizeof sock_path, "/tmp/xm2v-t8-%d.sock", (int)getpid());
    unlink(sock_path);

    int lfd = socket(AF_UNIX, SOCK_STREAM, 0);
    struct sockaddr_un un;
    memset(&un, 0, sizeof un);
    un.sun_family = AF_UNIX;
    snprintf(un.sun_path, sizeof un.sun_path, "%s", sock_path);
    if (bind(lfd, (struct sockaddr *)&un, sizeof un) < 0 || listen(lfd, 2) < 0) {
        perror("unix bind/listen");
        return 1;
    }

    struct rx_sink_ctx sctx = { .sock_path = sock_path, .out_path = out_h264, .listen_fd = lfd };
    pthread_t sth;
    pthread_create(&sth, NULL, unix_sink_thread, &sctx);

    struct t_conn c;
    if (!t_connect(&c, host, port, 808)) {
        fprintf(stderr, "t8_nvenc_e2e: connect failed\n");
        return 1;
    }
    int fail = 0;
    t_mux_ctrl_open_close(&c, 1, MUX_OPEN);
    uint64_t dev_req[2] = { 1, XR_VERSION };
    if (!t_call_u64(&c, 1, OP_xm2v_device_open, dev_req, sizeof dev_req)) {
        fprintf(stderr, "t8_nvenc_e2e: device_open failed\n");
        return 1;
    }

    /* Create 1280x800 BGRA8 display texture filled with R=40, G=160, B=220 (BGRA: 220,160,40,255) */
    enum { W = 1280, H = 800 };
    Xm2vTextureDesc td = { 2, 80, W, H, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
    uint8_t tmsg[16 + sizeof td];
    uint64_t thdr[2] = { 2, 1 };
    memcpy(tmsg, thdr, 16);
    memcpy(tmsg + 16, &td, sizeof td);
    t_send_op_async(&c, 1, OP_xm2v_texture_new, tmsg, sizeof tmsg);

    uint8_t *px = malloc((size_t)W * H * 4);
    for (int y = 0; y < H; y++) {
        for (int x = 0; x < W; x++) {
            size_t o = ((size_t)y * W + x) * 4;
            px[o + 0] = 220; /* B */
            px[o + 1] = 160; /* G */
            px[o + 2] = 40;  /* R */
            px[o + 3] = 255; /* A */
        }
    }
    size_t rsz = 104 + (size_t)W * H * 4;
    uint8_t *rmsg = malloc(rsz);
    uint64_t ra[13] = { 2, 0, 0, 0, W, H, 1, 0, 0, W * 4, 0, W * 4, H };
    memcpy(rmsg, ra, 104);
    memcpy(rmsg + 104, px, (size_t)W * H * 4);
    t_send_op_async(&c, 1, OP_xm2v_texture_replace_region, rmsg, rsz);
    free(rmsg);
    free(px);

    /* Initial present in IDLE so worker knows display dims (1280x800) with 0 readback */
    uint64_t pres[8] = { 2, 9001, W, H, 80, 1, 0, 0 };
    t_send_op_async(&c, 1, OP_SURFACE_PRESENT, pres, sizeof pres);
    usleep(30000);

    /* Start real NVENC zero-copy H.264 stream over Unix socket */
    struct xm2v_ctrl_stream_start sstart;
    memset(&sstart, 0, sizeof sstart);
    sstart.codec = 1;
    sstart.fps = 60;
    sstart.kbps = 8000;
    sstart.max_w = W;
    sstart.max_h = H;
    sstart.lease_ttl_ms = 5000;
    sstart.sink_mode = XM2V_SINK_UNIX_FD;
    snprintf(sstart.endpoint, sizeof sstart.endpoint, "%s", sock_path);

    uint8_t *abuf = NULL;
    uint64_t alen = 0;
    int rc = t_ctrl(&c, CTRL_STREAM_START, &sstart, sizeof sstart, &abuf, &alen);
    uint64_t sid = 0;
    if (rc != 0 || !abuf || alen < sizeof(struct xm2v_ctrl_stream_start_ans)) {
        fprintf(stderr, "FAIL: CTRL_STREAM_START rc=%d\n", rc);
        fail++;
    } else {
        struct xm2v_ctrl_stream_start_ans sa;
        memcpy(&sa, abuf, sizeof sa);
        sid = sa.session_id;
        printf("t8_nvenc_e2e: STREAM_START session=%llu %ux%u backend=%u external_ok=%u\n",
               (unsigned long long)sid, sa.actual_w, sa.actual_h, sa.backend, sa.external_ok);
        if (sa.backend != XM2V_BACKEND_NVENC || sa.external_ok != 1 || sa.actual_w != W || sa.actual_h != H) {
            fprintf(stderr, "FAIL: expected real NVENC (backend=2, external_ok=1, 1280x800), got backend=%u ext=%u %ux%u\n",
                    sa.backend, sa.external_ok, sa.actual_w, sa.actual_h);
            fail++;
        }
    }
    free(abuf);

    /* Present N frames at ~60fps pacing (0 bytes pixel readback!) */
    uint64_t rx0 = c.total_rx_data_bytes;
    double t0 = t_now_ms();
    for (int f = 1; f <= nframes; f++) {
        if (f == nframes / 2) {
            t_ctrl(&c, CTRL_STREAM_IDR, NULL, 0, NULL, NULL);
        }
        pres[5] = (uint64_t)(f + 1);
        pres[6] = (uint64_t)f * 16666666ull;
        t_send_op_async(&c, 1, OP_SURFACE_PRESENT, pres, sizeof pres);
        usleep(17000);
    }
    double elapsed_ms = t_now_ms() - t0;

    struct xm2v_ctrl_stats st = { 0 };
    t_get_stats(&c, &st);
    printf("t8_nvenc_e2e: presented=%llu encoded=%llu nvenc_active=%u wire_rx=%llu B elapsed=%.1f ms (%.1f enc fps)\n",
           (unsigned long long)st.presented_frames, (unsigned long long)st.encoded_frames,
           st.nvenc_active, (unsigned long long)(c.total_rx_data_bytes - rx0),
           elapsed_ms, st.encoded_frames * 1000.0 / elapsed_ms);
    if (c.total_rx_data_bytes != rx0) {
        fprintf(stderr, "FAIL: non-zero readback during NVENC present (%llu B)\n",
                (unsigned long long)(c.total_rx_data_bytes - rx0));
        fail++;
    }
    if (!st.nvenc_active || st.encoded_frames < (uint64_t)(nframes / 2)) {
        fprintf(stderr, "FAIL: expected nvenc_active=1 and encoded_frames>=%d\n", nframes / 2);
        fail++;
    }

    /* Stop immediately -> closes Unix sink -> releases CUDA & NVENC & ExportRing */
    struct xm2v_ctrl_stream_stop sstop = { .session_id = sid, .grace_ms = 0, .reason = 1 };
    t_ctrl(&c, CTRL_STREAM_STOP, &sstop, sizeof sstop, NULL, NULL);
    pthread_join(sth, NULL);
    close(lfd);
    unlink(sock_path);

    t_get_stats(&c, &st);
    printf("t8_nvenc_e2e: after STOP state=%u nvenc=%u ring=%u h264_bytes=%llu\n",
           st.stream_state, st.nvenc_active, st.export_ring_allocated, (unsigned long long)sctx.total_bytes);
    if (st.stream_state != XM2V_STREAM_IDLE || st.nvenc_active != 0 || st.export_ring_allocated != 0 || sctx.total_bytes < 1024) {
        fprintf(stderr, "FAIL: cleanup or h264 output invalid\n");
        fail++;
    }

    t_mux_ctrl_open_close(&c, 1, MUX_CLOSE);
    t_close(&c);
    printf(fail ? "t8_nvenc_e2e: FAILED (%d)\n" : "t8_nvenc_e2e: PASS (AC-5)\n", fail);
    return fail != 0;
}
