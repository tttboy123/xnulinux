// SPDX-License-Identifier: GPL-2.0-or-later
// Plan 1 Dual-Lane E2E Test Client & Control Query Helper (t12-dual-lane).
// Exercises real Metal compute over XM2V_GUEST_SOCK / XM2V_COMPUTE_SOCK, verifies
// xm2v_remote_lane(), cross-card IOSurface capability masking & publish refusal on Card B,
// multi-round sustained execution for Card B kill fault-isolation testing, and relay/server ctrl queries.
#include <errno.h>
#include <math.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#include "xnu_m2v.h"
#include "xm2v_remote_ext.h"
#include "mux.h"

static bool rd_all(int fd, void *buf, size_t n) {
    uint8_t *p = (uint8_t *)buf;
    while (n) {
        ssize_t r = recv(fd, p, n, 0);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return false;
        p += r; n -= (size_t)r;
    }
    return true;
}

static bool wr_all(int fd, const void *buf, size_t n) {
    const uint8_t *p = (const uint8_t *)buf;
    while (n) {
        ssize_t w = send(fd, p, n, MSG_NOSIGNAL);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) return false;
        p += w; n -= (size_t)w;
    }
    return true;
}

static int run_ctrl_query(const char *sock_path, const char *op_name) {
    uint32_t op = 0;
    if (strcmp(op_name, "prepare-compute") == 0) op = CTRL_PREPARE_COMPUTE;
    else if (strcmp(op_name, "release-compute") == 0) op = CTRL_RELEASE_COMPUTE;
    else if (strcmp(op_name, "lane-stats") == 0) op = CTRL_LANE_STATS;
    else if (strcmp(op_name, "stats") == 0) op = CTRL_STATS_REQ;
    else { fprintf(stderr, "unknown ctrl op: %s\n", op_name); return 2; }

    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return 1; }
    struct sockaddr_un sa;
    memset(&sa, 0, sizeof sa);
    sa.sun_family = AF_UNIX;
    snprintf(sa.sun_path, sizeof sa.sun_path, "%.*s", (int)(sizeof sa.sun_path - 1), sock_path);
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) < 0) { perror(sock_path); close(fd); return 1; }

    struct xm2v_ctrl_hdr ch = { .op = op, .pad = 0, .req_id = 1, .len = 0 };
    if (!wr_all(fd, &ch, sizeof ch)) { close(fd); return 1; }
    struct xm2v_ctrl_ans ans;
    if (!rd_all(fd, &ans, sizeof ans)) { close(fd); return 1; }
    uint8_t *body = ans.len ? malloc((size_t)ans.len) : NULL;
    if (ans.len && (!body || !rd_all(fd, body, (size_t)ans.len))) { free(body); close(fd); return 1; }
    close(fd);

    if (op == CTRL_LANE_STATS && ans.status == 0 && ans.len >= sizeof(struct xm2v_ctrl_lane_stats)) {
        struct xm2v_ctrl_lane_stats st;
        memcpy(&st, body, sizeof st);
        printf("desktop_connected=%u compute_connected=%u compute_active_clients=%u "
               "compute_lease_active=%u compute_attaches=%llu compute_releases=%llu "
               "compute_disconnects=%llu desktop_frames=%llu compute_frames=%llu\n",
               st.desktop_connected, st.compute_connected, st.compute_active_clients,
               st.compute_lease_active,
               (unsigned long long)st.compute_attaches,
               (unsigned long long)st.compute_releases,
               (unsigned long long)st.compute_disconnects,
               (unsigned long long)st.desktop_frames,
               (unsigned long long)st.compute_frames);
    } else if (op == CTRL_STATS_REQ && ans.status == 0 && ans.len >= 192) {
        struct xm2v_ctrl_stats st;
        memset(&st, 0, sizeof st);
        size_t cp = ans.len < sizeof st ? (size_t)ans.len : sizeof st;
        memcpy(&st, body, cp);
        printf("sandbox_id=%llu active_clients=%u total_clients_opened=%u live_objects=%llu "
               "compute_dispatches=%llu compute_time_us_total=%llu compute_time_us_window=%llu "
               "compute_throttle_events=%llu compute_dispatch_rejects=%llu compute_upgrade_hint=%u\n",
               (unsigned long long)st.sandbox_id, st.active_clients,
               st.total_clients_opened, (unsigned long long)st.live_objects,
               (unsigned long long)st.compute_dispatches,
               (unsigned long long)st.compute_time_us_total,
               (unsigned long long)st.compute_time_us_window,
               (unsigned long long)st.compute_throttle_events,
               (unsigned long long)st.compute_dispatch_rejects,
               st.compute_upgrade_hint);
    } else {
        printf("status=%d len=%llu\n", ans.status, (unsigned long long)ans.len);
    }
    free(body);
    return ans.status == 0 ? 0 : 1;
}

int main(int argc, char **argv) {
    if (argc >= 4 && strcmp(argv[1], "--ctrl") == 0) {
        return run_ctrl_query(argv[2], argv[3]);
    }
    if (argc < 4) {
        fprintf(stderr, "usage: %s LOADER ICD AIR_FILE [--expect-lane 0|1] "
                        "[--expect-remote-iosurface 0|1] [--check-cross-card-guard] "
                        "[--rounds N] [--delay-ms M] [--hold-sec S]\n", argv[0]);
        return 2;
    }

    int expect_lane = -1;
    int expect_rios = -1;
    bool check_guard = false;
    int rounds = 1;
    int delay_ms = 0;
    int hold_sec = 0;
    uint32_t elems = 4096;
    bool print_timing = false;

    for (int i = 4; i < argc; i++) {
        if (strcmp(argv[i], "--expect-lane") == 0 && i + 1 < argc) expect_lane = atoi(argv[++i]);
        else if (strcmp(argv[i], "--expect-remote-iosurface") == 0 && i + 1 < argc) expect_rios = atoi(argv[++i]);
        else if (strcmp(argv[i], "--check-cross-card-guard") == 0) check_guard = true;
        else if (strcmp(argv[i], "--rounds") == 0 && i + 1 < argc) rounds = atoi(argv[++i]);
        else if (strcmp(argv[i], "--delay-ms") == 0 && i + 1 < argc) delay_ms = atoi(argv[++i]);
        else if (strcmp(argv[i], "--hold-sec") == 0 && i + 1 < argc) hold_sec = atoi(argv[++i]);
        else if (strcmp(argv[i], "--elements") == 0 && i + 1 < argc) elems = (uint32_t)strtoul(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--timing") == 0) print_timing = true;
    }

    FILE *f = fopen(argv[3], "rb");
    if (!f) { perror(argv[3]); return 1; }
    fseek(f, 0, SEEK_END); size_t alen = (size_t)ftell(f); rewind(f);
    uint8_t *air = malloc(alen);
    if (!air || fread(air, 1, alen, f) != alen) { fclose(f); free(air); return 1; }
    fclose(f);

    Xm2vDevice *dev = xm2v_device_open(argv[1], argv[2], "/tmp/t12-cache");
    if (!dev) {
        fprintf(stderr, "t12: device_open failed: %s\n", xm2v_last_error());
        free(air);
        return 1;
    }
    uint32_t lane = xm2v_remote_lane();
    uint64_t caps = xm2v_remote_caps();
    int has_rios = (caps & XM2V_CAP_REMOTE_IOSURFACE) ? 1 : 0;
    printf("t12: connected lane=%u caps=0x%llx remote_iosurface=%d\n",
           lane, (unsigned long long)caps, has_rios);
    fflush(stdout);

    if (expect_lane >= 0 && (int)lane != expect_lane) {
        fprintf(stderr, "t12: FAIL expected lane=%d got %u\n", expect_lane, lane);
        free(air);
        return 1;
    }
    if (expect_rios >= 0 && has_rios != expect_rios) {
        fprintf(stderr, "t12: FAIL expected remote_iosurface=%d got %d\n", expect_rios, has_rios);
        free(air);
        return 1;
    }

    if (check_guard) {
        Xm2vTextureDesc td;
        memset(&td, 0, sizeof td);
        td.texture_type = 2; /* 2D */
        td.pixel_format = 80; /* BGRA8Unorm */
        td.width = 64; td.height = 64; td.depth = 1;
        td.mipmap_level_count = 1; td.sample_count = 1; td.array_length = 1;
        td.usage = 3;
        Xm2vTexture *tex = xm2v_texture_new(dev, &td);
        if (!tex) { fprintf(stderr, "t12: texture_new failed\n"); free(air); return 1; }
        bool pub = xm2v_remote_surface_publish(tex, 0x1234, 0, 1, 64, 64, 80);
        if (pub) {
            fprintf(stderr, "t12: FAIL compute lane allowed cross-card surface_publish!\n");
            xm2v_texture_release(tex);
            free(air);
            return 1;
        }
        Xm2vTexture *imp = xm2v_remote_surface_import(dev, 0x1234, 0, 1, &td);
        if (imp) {
            fprintf(stderr, "t12: FAIL compute lane allowed cross-card surface_import!\n");
            xm2v_texture_release(imp);
            xm2v_texture_release(tex);
            free(air);
            return 1;
        }
        xm2v_texture_release(tex);
        printf("t12: cross-card IOSurface guard verified (publish=blocked, import=blocked)\n");
        fflush(stdout);
    }

    Xm2vLibrary *lib = xm2v_library_new_with_data(dev, air, alen);
    free(air);
    Xm2vFunction *fn = lib ? xm2v_library_new_function(lib, "scale_and_offset") : NULL;
    Xm2vComputePipeline *pso = fn ? xm2v_compute_pipeline_new(dev, fn) : NULL;
    Xm2vQueue *q = xm2v_queue_new(dev);
    if (!lib || !fn || !pso || !q) { fprintf(stderr, "t12: pipeline setup failed\n"); return 1; }

    uint32_t N = elems;
    Xm2vBuffer *bin = xm2v_buffer_new(dev, (size_t)N * 4, 0, NULL);
    Xm2vBuffer *bout = xm2v_buffer_new(dev, (size_t)N * 4, 0, NULL);
    float sc = 3.0f;
    Xm2vBuffer *bsc = xm2v_buffer_new(dev, 4, 0, &sc);
    if (!bin || !bout || !bsc) { fprintf(stderr, "t12: buffer_new failed\n"); return 1; }

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    for (int r = 0; r < rounds; r++) {
        float *in_p = xm2v_buffer_contents(bin);
        for (uint32_t i = 0; i < N; i++) in_p[i] = (float)((i % 1024u) + (uint32_t)r);

        Xm2vCommandBuffer *cb = xm2v_command_buffer_new(q);
        Xm2vComputeEncoder *ce = xm2v_compute_encoder_new(cb);
        xm2v_compute_encoder_set_pipeline(ce, pso);
        xm2v_compute_encoder_set_buffer(ce, bin, 0, 0);
        xm2v_compute_encoder_set_buffer(ce, bout, 0, 1);
        xm2v_compute_encoder_set_buffer(ce, bsc, 0, 2);
        xm2v_compute_encoder_dispatch_threads(ce, N, 1, 1, 64, 1, 1);
        xm2v_compute_encoder_end(ce);
        xm2v_command_buffer_commit(cb);
        if (!xm2v_command_buffer_wait_until_completed(cb, 5000)) {
            fprintf(stderr, "t12: round %d wait failed (err=%s)\n", r, xm2v_last_error());
            return 1;
        }
        float *out_p = xm2v_buffer_contents(bout);
        int bad = 0;
        for (uint32_t i = 0; i < N; i++) {
            float want = (float)((i % 1024u) + (uint32_t)r) * 3.0f + (float)i;
            if (!isfinite(out_p[i]) || fabsf(out_p[i] - want) > 1e-2f) bad++;
        }
        xm2v_command_buffer_release(cb);
        if (bad) { fprintf(stderr, "t12: round %d mismatch %d/%u (err=%s)\n", r, bad, N, xm2v_last_error()); return 1; }
        if (delay_ms > 0 && r + 1 < rounds) usleep((useconds_t)(delay_ms * 1000));
    }
    clock_gettime(CLOCK_MONOTONIC, &t1);
    double elapsed_ms = (double)(t1.tv_sec - t0.tv_sec) * 1000.0 + (double)(t1.tv_nsec - t0.tv_nsec) / 1e6;
    if (print_timing) {
        printf("t12: timing lane=%u elems=%u groups=%u rounds=%d elapsed_ms=%.1f avg_ms=%.2f\n",
               lane, N, (N + 63u) / 64u, rounds, elapsed_ms, elapsed_ms / (rounds ? rounds : 1));
    }

    if (hold_sec > 0) {
        printf("HOLD_READY\n");
        fflush(stdout);
        for (int s = 0; s < hold_sec; s++) {
            sleep(1);
            /* Probe liveness via a lightweight dispatch each second so Card B kill surfaces immediately */
            Xm2vCommandBuffer *cb = xm2v_command_buffer_new(q);
            Xm2vComputeEncoder *ce = xm2v_compute_encoder_new(cb);
            xm2v_compute_encoder_set_pipeline(ce, pso);
            xm2v_compute_encoder_set_buffer(ce, bin, 0, 0);
            xm2v_compute_encoder_set_buffer(ce, bout, 0, 1);
            xm2v_compute_encoder_set_buffer(ce, bsc, 0, 2);
            xm2v_compute_encoder_dispatch_threads(ce, 64, 1, 1, 64, 1, 1);
            xm2v_compute_encoder_end(ce);
            xm2v_command_buffer_commit(cb);
            if (!xm2v_command_buffer_wait_until_completed(cb, 2000)) {
                fprintf(stderr, "t12: hold probe detected disconnect at sec=%d\n", s);
                return 1;
            }
            xm2v_command_buffer_release(cb);
        }
    }

    xm2v_buffer_release(bin); xm2v_buffer_release(bout); xm2v_buffer_release(bsc);
    xm2v_queue_release(q); xm2v_compute_pipeline_release(pso);
    xm2v_function_release(fn); xm2v_library_release(lib);
    printf("t12: PASS (lane=%u rounds=%d)\n", lane, rounds);
    return 0;
}
