// SPDX-License-Identifier: GPL-2.0-or-later
// AC-3 & AC-4: Presentation zero-readback, on-demand JPEG/PNG /screenshot (NVENC=0),
// viewer lease/heartbeat/grace-period state machine, and shared RO base ShaderCache verification.
#include <stdio.h>
#include <jpeglib.h>
#include <png.h>
#include <math.h>
#include "test_mux_helper.h"

static bool decode_jpeg_check(const uint8_t *buf, size_t len, uint32_t want_w, uint32_t want_h,
                              uint8_t want_r, uint8_t want_g, uint8_t want_b, double *out_psnr) {
    struct jpeg_decompress_struct cinfo;
    struct jpeg_error_mgr jerr;
    cinfo.err = jpeg_std_error(&jerr);
    jpeg_create_decompress(&cinfo);
    jpeg_mem_src(&cinfo, buf, (unsigned long)len);
    if (jpeg_read_header(&cinfo, TRUE) != JPEG_HEADER_OK) { jpeg_destroy_decompress(&cinfo); return false; }
    jpeg_start_decompress(&cinfo);
    if (cinfo.output_width != want_w || cinfo.output_height != want_h || cinfo.output_components != 3) {
        jpeg_destroy_decompress(&cinfo); return false;
    }
    uint8_t *row = malloc(want_w * 3);
    double sse = 0.0;
    while (cinfo.output_scanline < cinfo.output_height) {
        JSAMPROW rp[1] = { row };
        jpeg_read_scanlines(&cinfo, rp, 1);
        for (uint32_t x = 0; x < want_w; x++) {
            double dr = (double)row[x * 3 + 0] - want_r;
            double dg = (double)row[x * 3 + 1] - want_g;
            double db = (double)row[x * 3 + 2] - want_b;
            sse += dr * dr + dg * dg + db * db;
        }
    }
    free(row);
    jpeg_finish_decompress(&cinfo);
    jpeg_destroy_decompress(&cinfo);
    double mse = sse / ((double)want_w * want_h * 3.0);
    *out_psnr = mse < 1e-9 ? 99.0 : 10.0 * log10(255.0 * 255.0 / mse);
    return *out_psnr > 35.0;
}

struct png_rd { const uint8_t *p; size_t off, len; };
static void png_read_cb(png_structp png, png_bytep dst, png_size_t n) {
    struct png_rd *r = png_get_io_ptr(png);
    if (r->off + n > r->len) png_error(png, "eof");
    memcpy(dst, r->p + r->off, n); r->off += n;
}

static bool decode_png_check(const uint8_t *buf, size_t len, uint32_t want_w, uint32_t want_h,
                             uint8_t want_r, uint8_t want_g, uint8_t want_b) {
    if (len < 8 || png_sig_cmp(buf, 0, 8) != 0) return false;
    png_structp png = png_create_read_struct(PNG_LIBPNG_VER_STRING, NULL, NULL, NULL);
    png_infop info = png_create_info_struct(png);
    if (!png || !info) return false;
    struct png_rd rd = { buf, 0, len };
    if (setjmp(png_jmpbuf(png))) { png_destroy_read_struct(&png, &info, NULL); return false; }
    png_set_read_fn(png, &rd, png_read_cb);
    png_read_info(png, info);
    uint32_t w = png_get_image_width(png, info), h = png_get_image_height(png, info);
    if (w != want_w || h != want_h) { png_destroy_read_struct(&png, &info, NULL); return false; }
    uint8_t *row = malloc(png_get_rowbytes(png, info));
    bool ok = true;
    for (uint32_t y = 0; y < h; y++) {
        png_read_row(png, row, NULL);
        if (y == h / 2) {
            uint8_t *px = row + (w / 2) * 4;
            if (abs((int)px[0] - want_r) > 2 || abs((int)px[1] - want_g) > 2 || abs((int)px[2] - want_b) > 2) ok = false;
        }
    }
    free(row);
    png_destroy_read_struct(&png, &info, NULL);
    return ok;
}

/* Compile all shaders in AIR on one connection and return compile elapsed ms + cache stats */
static bool compile_shaders_probe(const char *host, int port, const uint8_t *air, size_t air_len,
                                  double *out_ms, struct xm2v_ctrl_stats *out_st) {
    struct t_conn c;
    if (!t_connect(&c, host, port, 777)) return false;
    t_mux_ctrl_open_close(&c, 1, MUX_OPEN);
    uint64_t dev_req[2] = { 1, XR_VERSION };
    if (!t_call_u64(&c, 1, OP_xm2v_device_open, dev_req, sizeof dev_req)) { t_close(&c); return false; }

    double t0 = t_now_ms();
    uint8_t *lmsg = malloc(16 + air_len);
    uint64_t lhdr[2] = { 2, 1 }; memcpy(lmsg, lhdr, 16); memcpy(lmsg + 16, air, air_len);
    bool ok = t_call_u64(&c, 1, OP_xm2v_library_new_with_data, lmsg, 16 + air_len) != 0;
    free(lmsg);
    const char *fns[5] = { "scale_and_offset", "colored_vertex", "colored_fragment", "sampled_fragment", "invert_texels" };
    for (int i = 0; i < 5 && ok; i++) {
        uint8_t fb[128]; uint8_t *p = fb;
        uint64_t fh[2] = { (uint64_t)(10 + i), 2 }; memcpy(p, fh, 16); p += 16;
        p = t_pack_str(p, fns[i]);
        ok = t_call_u64(&c, 1, OP_xm2v_library_new_function, fb, (size_t)(p - fb)) != 0;
    }
    /* Compute pipelines + render pipeline */
    if (ok) {
        uint64_t cp1[3] = { 20, 1, 10 }; ok = t_call_u64(&c, 1, OP_xm2v_compute_pipeline_new, cp1, sizeof cp1) != 0;
    }
    if (ok) {
        uint64_t cp2[3] = { 21, 1, 14 }; ok = t_call_u64(&c, 1, OP_xm2v_compute_pipeline_new, cp2, sizeof cp2) != 0;
    }
    if (ok) {
        Xm2vRenderPipelineDesc pd; memset(&pd, 0, sizeof pd);
        pd.color_attachment_count = 1; pd.color_attachments[0].pixel_format = 80;
        pd.color_attachments[0].write_mask = 15; pd.sample_count = 1; pd.rasterization_enabled = true;
        uint8_t rbuf[sizeof pd + 128]; uint8_t *p = rbuf;
        uint64_t rh[2] = { 22, 1 }; memcpy(p, rh, 16); p += 16;
        size_t pdsz = (sizeof pd + 7) & ~7ul;
        memcpy(p, &pd, sizeof pd); if (pdsz > sizeof pd) memset(p + sizeof pd, 0, pdsz - sizeof pd); p += pdsz;
        uint64_t tail[8] = { 11, 12, 0, 0, 0, 0, 0, 0 }; /* vs=11, fs=12, 4 linked counts=0, na=0, nl=0 */
        memcpy(p, tail, sizeof tail); p += sizeof tail;
        ok = t_call_u64(&c, 1, OP_xm2v_render_pipeline_new, rbuf, (size_t)(p - rbuf)) != 0;
    }
    *out_ms = t_now_ms() - t0;
    if (ok) ok = t_get_stats(&c, out_st);
    t_mux_ctrl_open_close(&c, 1, MUX_CLOSE);
    t_close(&c);
    return ok;
}

int main(int argc, char **argv) {
    if (argc < 4) { fprintf(stderr, "usage: %s HOST PORT AIR_FILE [--cache-probe]\n", argv[0]); return 2; }
    FILE *f = fopen(argv[3], "rb");
    if (!f) { perror(argv[3]); return 1; }
    fseek(f, 0, SEEK_END); size_t air_len = (size_t)ftell(f); rewind(f);
    uint8_t *air = malloc(air_len);
    if (fread(air, 1, air_len, f) != air_len) { fclose(f); return 1; }
    fclose(f);

    if (argc > 4 && strcmp(argv[4], "--cache-probe") == 0) {
        double ms = 0; struct xm2v_ctrl_stats st = { 0 };
        if (!compile_shaders_probe(argv[1], atoi(argv[2]), air, air_len, &ms, &st)) {
            fprintf(stderr, "cache-probe failed\n"); free(air); return 1;
        }
        printf("cache-probe: %.2f ms, hits=%llu misses=%llu writes=%llu evictions=%llu driver_loads=%llu\n",
               ms, (unsigned long long)st.shader_hits, (unsigned long long)st.shader_misses,
               (unsigned long long)st.shader_writes, (unsigned long long)st.shader_evictions,
               (unsigned long long)st.shader_driver_loads);
        free(air);
        return 0;
    }

    int fail = 0;
    struct t_conn c;
    if (!t_connect(&c, argv[1], atoi(argv[2]), 202)) { fprintf(stderr, "connect failed\n"); return 1; }
    t_mux_ctrl_open_close(&c, 1, MUX_OPEN);
    uint64_t dev_req[2] = { 1, XR_VERSION };
    if (!t_call_u64(&c, 1, OP_xm2v_device_open, dev_req, sizeof dev_req)) { fprintf(stderr, "device_open failed\n"); return 1; }

    /* Create 256x160 BGRA8 display texture filled with R=200, G=120, B=60 (BGRA: 60,120,200,255) */
    enum { W = 256, H = 160 };
    Xm2vTextureDesc td = { 2, 80, W, H, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
    uint8_t tmsg[16 + sizeof td];
    uint64_t thdr[2] = { 2, 1 }; memcpy(tmsg, thdr, 16); memcpy(tmsg + 16, &td, sizeof td);
    t_send_op_async(&c, 1, OP_xm2v_texture_new, tmsg, sizeof tmsg);

    uint8_t *px = malloc(W * H * 4);
    for (int i = 0; i < W * H; i++) { px[i * 4 + 0] = 60; px[i * 4 + 1] = 120; px[i * 4 + 2] = 200; px[i * 4 + 3] = 255; }
    uint8_t *rmsg = malloc(104 + W * H * 4);
    uint64_t ra[13] = { 2, 0, 0, 0, W, H, 1, 0, 0, W * 4, 0, W * 4, H };
    memcpy(rmsg, ra, 104); memcpy(rmsg + 104, px, W * H * 4);
    t_send_op_async(&c, 1, OP_xm2v_texture_replace_region, rmsg, 104 + W * H * 4);
    free(rmsg); free(px);

    /* 1. Present frame in IDLE mode (0 readback, NVENC=0) */
    uint64_t rx0 = c.total_rx_data_bytes;
    uint64_t pres[8] = { 2, 9001, W, H, 80, 1, 1000000, 0 };
    t_send_op_async(&c, 1, OP_SURFACE_PRESENT, pres, sizeof pres);
    struct xm2v_ctrl_stats st = { 0 };
    for (int i = 0; i < 100; i++) {
        usleep(20000);
        if (t_get_stats(&c, &st) && st.presented_frames >= 1) break;
    }
    if (c.total_rx_data_bytes != rx0) { fprintf(stderr, "FAIL: OP_SURFACE_PRESENT caused readback!\n"); fail++; }
    if (st.stream_state != XM2V_STREAM_IDLE || st.nvenc_active != 0 || st.export_ring_allocated != 0 || st.presented_frames < 1) {
        fprintf(stderr, "FAIL: IDLE state invalid (state=%u nvenc=%u ring=%u pres=%llu)\n",
                st.stream_state, st.nvenc_active, st.export_ring_allocated, (unsigned long long)st.presented_frames);
        fail++;
    }

    /* 2. On-demand JPEG /screenshot (without starting NVENC!) */
    struct xm2v_ctrl_screenshot_req sreq = { .format = XM2V_IMG_JPEG, .quality = 90, .max_w = 0, .max_h = 0 };
    uint8_t *sbuf = NULL; uint64_t slen = 0;
    double ts0 = t_now_ms();
    int rc = t_ctrl(&c, CTRL_SCREENSHOT_REQ, &sreq, sizeof sreq, &sbuf, &slen);
    double ss_ms = t_now_ms() - ts0;
    if (rc != 0 || !sbuf || slen <= sizeof(struct xm2v_ctrl_screenshot_ans)) {
        fprintf(stderr, "FAIL: JPEG screenshot failed rc=%d slen=%llu\n", rc, (unsigned long long)slen); fail++;
    } else {
        struct xm2v_ctrl_screenshot_ans sans; memcpy(&sans, sbuf, sizeof sans);
        double psnr = 0;
        if (!decode_jpeg_check(sbuf + sizeof sans, (size_t)sans.img_bytes, W, H, 200, 120, 60, &psnr)) {
            fprintf(stderr, "FAIL: JPEG decode/PSNR check failed (psnr=%.2f)\n", psnr); fail++;
        } else {
            printf("t6_present: JPEG /screenshot %ux%u %llu B in %.2f ms (PSNR=%.1f dB, NVENC=0)\n",
                   sans.width, sans.height, (unsigned long long)sans.img_bytes, ss_ms, psnr);
        }
    }
    free(sbuf);

    /* 3. On-demand downscaled PNG /screenshot */
    struct xm2v_ctrl_screenshot_req preq = { .format = XM2V_IMG_PNG, .quality = 0, .max_w = 128, .max_h = 80 };
    sbuf = NULL; slen = 0;
    rc = t_ctrl(&c, CTRL_SCREENSHOT_REQ, &preq, sizeof preq, &sbuf, &slen);
    if (rc != 0 || !sbuf || slen <= sizeof(struct xm2v_ctrl_screenshot_ans)) {
        fprintf(stderr, "FAIL: PNG screenshot failed rc=%d\n", rc); fail++;
    } else {
        struct xm2v_ctrl_screenshot_ans sans; memcpy(&sans, sbuf, sizeof sans);
        if (!decode_png_check(sbuf + sizeof sans, (size_t)sans.img_bytes, 128, 80, 200, 120, 60)) {
            fprintf(stderr, "FAIL: PNG decode/pixel check failed\n"); fail++;
        } else {
            printf("t6_present: PNG /screenshot %ux%u %llu B OK\n", sans.width, sans.height, (unsigned long long)sans.img_bytes);
        }
    }
    free(sbuf);

    t_get_stats(&c, &st);
    if (st.nvenc_active != 0 || st.export_ring_allocated != 0 || st.screenshots_served != 2) {
        fprintf(stderr, "FAIL: screenshot leaked stream state (nvenc=%u ring=%u served=%llu)\n",
                st.nvenc_active, st.export_ring_allocated, (unsigned long long)st.screenshots_served);
        fail++;
    }

    /* 4. Viewer START (max 192x120 < 256x160 to verify max_w/max_h clamping, Codex #15)
     *    -> PRESENT (Vulkan ExportRing blit + CRC, nvenc_active==0 on mock ring, Codex #1)
     *    -> STOP(grace) -> HEARTBEAT revive -> LEASE EXPIRE */
    struct xm2v_ctrl_stream_start sstart; memset(&sstart, 0, sizeof sstart);
    sstart.codec = 1; sstart.fps = 60; sstart.kbps = 8000;
    sstart.max_w = 192; sstart.max_h = 120; sstart.lease_ttl_ms = 500; sstart.sink_mode = XM2V_SINK_MOCK;
    uint8_t *abuf = NULL; uint64_t alen = 0;
    rc = t_ctrl(&c, CTRL_STREAM_START, &sstart, sizeof sstart, &abuf, &alen);
    uint64_t sid = 0;
    if (rc != 0 || !abuf || alen < sizeof(struct xm2v_ctrl_stream_start_ans)) {
        fprintf(stderr, "FAIL: CTRL_STREAM_START rc=%d\n", rc); fail++;
    } else {
        struct xm2v_ctrl_stream_start_ans sa; memcpy(&sa, abuf, sizeof sa);
        sid = sa.session_id;
        if (sa.actual_w != 192 || sa.actual_h != 120 || sa.backend != XM2V_BACKEND_MOCK_RING) {
            fprintf(stderr, "FAIL: expected clamped 192x120 MOCK_RING, got %ux%u backend=%u\n",
                    sa.actual_w, sa.actual_h, sa.backend);
            fail++;
        }
        printf("t6_present: STREAM_START session=%llu %ux%u backend=%u external_ok=%u\n",
               (unsigned long long)sid, sa.actual_w, sa.actual_h, sa.backend, sa.external_ok);
    }
    free(abuf);

    for (int fno = 2; fno <= 8; fno++) {
        pres[5] = (uint64_t)fno;
        t_send_op_async(&c, 1, OP_SURFACE_PRESENT, pres, sizeof pres);
        usleep(20000);
    }
    t_get_stats(&c, &st);
    if (st.stream_state != XM2V_STREAM_STREAMING || !st.export_ring_allocated ||
        st.nvenc_active != 0 || st.encoded_frames < 2 || st.last_frame_crc == 0) {
        fprintf(stderr, "FAIL: streaming blit/CRC failed (state=%u ring=%u nvenc=%u enc=%llu crc=0x%llx)\n",
                st.stream_state, st.export_ring_allocated, st.nvenc_active,
                (unsigned long long)st.encoded_frames, (unsigned long long)st.last_frame_crc);
        fail++;
    } else {
        printf("t6_present: Vulkan ExportRing blitted %llu frames (nvenc_active=%u, crc=0x%llx)\n",
               (unsigned long long)st.encoded_frames, st.nvenc_active, (unsigned long long)st.last_frame_crc);
    }

    /* Enter GRACE period (350ms), verify still allocated, then revive via HEARTBEAT */
    struct xm2v_ctrl_stream_stop sstop = { .session_id = sid, .grace_ms = 350, .reason = 1 };
    t_ctrl(&c, CTRL_STREAM_STOP, &sstop, sizeof sstop, NULL, NULL);
    t_get_stats(&c, &st);
    if (st.stream_state != XM2V_STREAM_GRACE || !st.export_ring_allocated) {
        fprintf(stderr, "FAIL: expected GRACE state, got %u\n", st.stream_state); fail++;
    }
    usleep(100000);
    struct xm2v_ctrl_stream_hb hb = { .session_id = sid, .lease_ttl_ms = 350 };
    rc = t_ctrl(&c, CTRL_STREAM_HEARTBEAT, &hb, sizeof hb, NULL, NULL);
    t_get_stats(&c, &st);
    if (rc != 0 || st.stream_state != XM2V_STREAM_STREAMING) {
        fprintf(stderr, "FAIL: HEARTBEAT revive failed (rc=%d state=%u)\n", rc, st.stream_state); fail++;
    }

    /* Now stop heartbeating and let lease reaper auto-reclaim NVENC & ExportRing! */
    usleep(550000);
    t_get_stats(&c, &st);
    if (st.stream_state != XM2V_STREAM_IDLE || st.nvenc_active != 0 || st.export_ring_allocated != 0) {
        fprintf(stderr, "FAIL: lease expiry did not reclaim ring (state=%u nvenc=%u ring=%u)\n",
                st.stream_state, st.nvenc_active, st.export_ring_allocated);
        fail++;
    } else {
        printf("t6_present: lease expiry auto-reclaimed ExportRing cleanly (state=IDLE, ring=0)!\n");
    }

    t_mux_ctrl_open_close(&c, 1, MUX_CLOSE);
    t_close(&c);
    free(air);
    printf(fail ? "t6_present: FAILED (%d)\n" : "t6_present: PASS (AC-3)\n", fail);
    return fail != 0;
}
