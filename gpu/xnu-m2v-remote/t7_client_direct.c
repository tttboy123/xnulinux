// SPDX-License-Identifier: GPL-2.0-or-later
// End-to-end test of libxnu_m2v_remote.so (client.c) in direct v8 mux mode against xm2v-server + lavapipe.
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "xnu_m2v.h"
#include "xm2v_remote_ext.h"

#define CK(x) do { if (!(x)) { fprintf(stderr, "FAIL: %s (%s)\n", #x, xm2v_last_error()); return 1; } } while (0)

int main(int argc, char **argv) {
    if (argc < 4) { fprintf(stderr, "usage: %s LOADER ICD AIR_FILE\n", argv[0]); return 2; }
    Xm2vDevice *dev = xm2v_device_open(argv[1], argv[2], "/tmp/m2v-cache"); CK(dev);
    uint64_t caps = xm2v_remote_caps();
    printf("t7_client_direct: caps=0x%llx\n", (unsigned long long)caps);
    CK((caps & XM2V_CAP_MUX) != 0);
    CK((caps & XM2V_CAP_REMOTE_IOSURFACE) != 0);
    CK((caps & XM2V_CAP_REMOTE_PRESENT) != 0);
    CK((caps & XM2V_CAP_SHARED_EVENT_XPROC) != 0);

    FILE *f = fopen(argv[3], "rb"); CK(f);
    fseek(f, 0, SEEK_END); size_t ln = (size_t)ftell(f); rewind(f);
    uint8_t *lb = malloc(ln); CK(fread(lb, 1, ln, f) == ln); fclose(f);

    Xm2vLibrary *lib = xm2v_library_new_with_data(dev, lb, ln); free(lb); CK(lib);
    Xm2vFunction *fn = xm2v_library_new_function(lib, "scale_and_offset"); CK(fn);
    Xm2vComputePipeline *pso = xm2v_compute_pipeline_new(dev, fn); CK(pso);
    Xm2vQueue *q = xm2v_queue_new(dev); CK(q);

    enum { N = 4096 };
    Xm2vBuffer *bin = xm2v_buffer_new(dev, N * 4, 0, NULL); CK(bin);
    Xm2vBuffer *bout = xm2v_buffer_new(dev, N * 4, 0, NULL); CK(bout);
    float sc = 3.0f;
    Xm2vBuffer *bsc = xm2v_buffer_new(dev, 4, 0, &sc); CK(bsc);
    float *pi = xm2v_buffer_contents(bin), *po = xm2v_buffer_contents(bout);
    for (int i = 0; i < N; i++) pi[i] = (float)i * 0.5f;

    /* Run 2 rounds (round 2 modifies 1 page to exercise 4KB dirty-page diff) */
    for (int r = 0; r < 2; r++) {
        if (r == 1) pi[2048] = 99.0f;
        Xm2vCommandBuffer *cb = xm2v_command_buffer_new(q); CK(cb);
        Xm2vComputeEncoder *e = xm2v_compute_encoder_new(cb); CK(e);
        CK(xm2v_compute_encoder_set_pipeline(e, pso));
        CK(xm2v_compute_encoder_set_buffer(e, bin, 0, 0));
        CK(xm2v_compute_encoder_set_buffer(e, bout, 0, 1));
        CK(xm2v_compute_encoder_set_buffer(e, bsc, 0, 2));
        CK(xm2v_compute_encoder_dispatch_threads(e, N, 1, 1, 64, 1, 1));
        CK(xm2v_compute_encoder_end(e));
        CK(xm2v_command_buffer_commit(cb));
        CK(xm2v_command_buffer_wait_until_completed(cb, 10000));
        for (int i = 0; i < N; i++) {
            float want = ((r == 1 && i == 2048) ? 99.0f : (float)i * 0.5f) * sc + (float)i;
            if (fabsf(po[i] - want) > 1e-4f) {
                fprintf(stderr, "FAIL round %d idx %d: got %g want %g\n", r, i, po[i], want);
                return 1;
            }
        }
        xm2v_command_buffer_release(cb);
    }

    /* Exercise client.c remote extension calls (publish, import, present, shared_event export/import) */
    Xm2vTextureDesc td = { 2, 80, 64, 64, 1, 1, 1, 1, 0, 5, XM2V_SWIZZLE_DEFAULT };
    Xm2vTexture *t1 = xm2v_texture_new(dev, &td); CK(t1);
    CK(xm2v_remote_surface_publish(t1, 8888, 0, 1, 64, 64, 80));
    Xm2vTexture *t2 = xm2v_remote_surface_import(dev, 8888, 0, 1, &td); CK(t2);
    CK(xm2v_remote_present_texture(t2, 8888, 64, 64, 80, 1, 12345, 0));
    CK(xm2v_remote_surface_unpublish(8888, 0, 1));
    xm2v_texture_release(t2);
    xm2v_texture_release(t1);

    Xm2vSharedEvent *ev1 = xm2v_shared_event_new(dev); CK(ev1);
    uint64_t gid = xm2v_remote_shared_event_export(ev1); CK(gid != 0);
    Xm2vSharedEvent *ev2 = xm2v_remote_shared_event_import(dev, gid); CK(ev2);
    xm2v_shared_event_set_signaled_value(ev1, 123);
    CK(xm2v_shared_event_wait_until(ev2, 123, 2000));
    CK(xm2v_remote_shared_event_unexport(gid));
    xm2v_shared_event_release(ev2);
    xm2v_shared_event_release(ev1);

    xm2v_buffer_release(bin); xm2v_buffer_release(bout); xm2v_buffer_release(bsc);
    xm2v_queue_release(q); xm2v_compute_pipeline_release(pso);
    xm2v_function_release(fn); xm2v_library_release(lib);
    printf("t7_client_direct: PASS (client.c v8 direct mux + extensions verified!)\n");
    return 0;
}
