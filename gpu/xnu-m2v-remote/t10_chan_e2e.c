// SPDX-License-Identifier: GPL-2.0-or-later
// P2-AC-3: Event-driven byte-channel E2E Metal client test (uses XM2V_GUEST_SOCK -> xm2v-guestd
// -> simulated /dev/xnu-chan1 -> xm2v-relay --chan --transport quic -> xm2v-server --transport quic).
// Runs real Metal compute + dirty-page diff, then optionally sleeps idle (--idle-sec N) while holding
// the connection open so the harness can verify 0 idle channel syscalls on both guestd and relay!
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "xnu_m2v.h"
#include "xm2v_remote_ext.h"

int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s LOADER ICD AIR_FILE [--idle-sec N]\n", argv[0]);
        return 2;
    }
    int idle_sec = 0;
    for (int i = 4; i < argc; i++) {
        if (strcmp(argv[i], "--idle-sec") == 0 && i + 1 < argc) idle_sec = atoi(argv[++i]);
    }
    FILE *f = fopen(argv[3], "rb");
    if (!f) { perror(argv[3]); return 1; }
    fseek(f, 0, SEEK_END); size_t alen = (size_t)ftell(f); rewind(f);
    uint8_t *air = malloc(alen);
    if (fread(air, 1, alen, f) != alen) { fclose(f); return 1; }
    fclose(f);

    Xm2vDevice *dev = xm2v_device_open(argv[1], argv[2], "/tmp/t10-cache");
    if (!dev) { fprintf(stderr, "t10: device_open failed: %s\n", xm2v_last_error()); return 1; }
    char dname[256] = { 0 };
    xm2v_device_name(dev, dname, sizeof dname);
    printf("t10_chan_e2e: connected dev='%s' caps=0x%llx\n", dname, (unsigned long long)xm2v_remote_caps());

    Xm2vLibrary *lib = xm2v_library_new_with_data(dev, air, alen);
    free(air);
    Xm2vFunction *fn = lib ? xm2v_library_new_function(lib, "scale_and_offset") : NULL;
    Xm2vComputePipeline *pso = fn ? xm2v_compute_pipeline_new(dev, fn) : NULL;
    Xm2vQueue *q = xm2v_queue_new(dev);
    if (!lib || !fn || !pso || !q) { fprintf(stderr, "t10: pipeline setup failed\n"); return 1; }

    enum { N = 4096 };
    Xm2vBuffer *bin = xm2v_buffer_new(dev, N * 4, 0, NULL);
    Xm2vBuffer *bout = xm2v_buffer_new(dev, N * 4, 0, NULL);
    float sc = 5.0f;
    Xm2vBuffer *bsc = xm2v_buffer_new(dev, 4, 0, &sc);
    float *in_p = xm2v_buffer_contents(bin);
    for (int i = 0; i < N; i++) in_p[i] = (float)(i * 2);

    Xm2vCommandBuffer *cb = xm2v_command_buffer_new(q);
    Xm2vComputeEncoder *ce = xm2v_compute_encoder_new(cb);
    xm2v_compute_encoder_set_pipeline(ce, pso);
    xm2v_compute_encoder_set_buffer(ce, bin, 0, 0);
    xm2v_compute_encoder_set_buffer(ce, bout, 0, 1);
    xm2v_compute_encoder_set_buffer(ce, bsc, 0, 2);
    xm2v_compute_encoder_dispatch_threads(ce, N, 1, 1, 64, 1, 1);
    xm2v_compute_encoder_end(ce);
    xm2v_command_buffer_commit(cb);
    if (!xm2v_command_buffer_wait_until_completed(cb, 10000)) {
        fprintf(stderr, "t10: wait failed\n"); return 1;
    }

    float *out_p = xm2v_buffer_contents(bout);
    int bad = 0;
    for (int i = 0; i < N; i++) {
        float want = (float)(i * 2) * 5.0f + (float)i;
        if (!isfinite(out_p[i]) || fabsf(out_p[i] - want) > 1e-4f) bad++;
    }
    if (bad) { fprintf(stderr, "t10: compute mismatch %d/%d\n", bad, N); return 1; }
    printf("t10_chan_e2e: compute verified (%d floats exact)\n", N);
    fflush(stdout);

    if (idle_sec > 0) {
        /* Signal parent via stdout marker that we are entering the idle window */
        printf("IDLE_START\n");
        fflush(stdout);
        sleep((unsigned)idle_sec);
        printf("IDLE_END\n");
        fflush(stdout);
    }

    xm2v_command_buffer_release(cb);
    xm2v_buffer_release(bin); xm2v_buffer_release(bout); xm2v_buffer_release(bsc);
    xm2v_queue_release(q); xm2v_compute_pipeline_release(pso);
    xm2v_function_release(fn); xm2v_library_release(lib);
    printf("t10_chan_e2e: PASS (P2-AC-3)\n");
    return 0;
}
