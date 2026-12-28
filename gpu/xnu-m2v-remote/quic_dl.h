// SPDX-License-Identifier: GPL-2.0-or-later
// Lazy dlopen wrapper for libxm2v_quic.so so TCP mode stays zero-dep and fork-safe.
#ifndef XM2V_QUIC_DL_H
#define XM2V_QUIC_DL_H

#include <dlfcn.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include "xm2v_quic.h"

struct xm2v_quic_api {
    void *lib;
    xm2v_qlistener_t (*listen)(const char *, const char *, const char *, const char *, char *, size_t);
    void (*listener_close)(xm2v_qlistener_t);
    xm2v_qconn_t (*accept)(xm2v_qlistener_t, void *, size_t, char *, size_t, char *, size_t);
    int (*server_start)(xm2v_qconn_t, const void *, size_t);
    xm2v_qconn_t (*dial)(const char *, const char *, const char *, const char *, const char *, const void *, void *, size_t, char *, size_t);
    int (*open_client_stream)(xm2v_qconn_t, uint32_t);
    int (*close_client_stream)(xm2v_qconn_t, uint32_t);
    int (*send_frame)(xm2v_qconn_t, uint32_t, uint32_t, const void *, size_t, const void *, size_t, const void *, size_t);
    int (*recv_frame)(xm2v_qconn_t, uint32_t *, uint32_t *, void *, size_t, size_t *);
    void (*close)(xm2v_qconn_t);
};

static bool xm2v_quic_load(struct xm2v_quic_api *api, const char *path_hint) {
    if (api->lib) return true;
    const char *cands[4] = {
        path_hint,
        "./libxm2v_quic.so",
        "./quic/libxm2v_quic.so",
        "libxm2v_quic.so",
    };
    void *lib = NULL;
    for (int i = 0; i < 4 && !lib; i++) {
        if (cands[i] && cands[i][0]) lib = dlopen(cands[i], RTLD_NOW | RTLD_LOCAL);
    }
    if (!lib) {
        fprintf(stderr, "xm2v-quic: failed to dlopen libxm2v_quic.so: %s\n", dlerror());
        return false;
    }
#define QLOAD(field, sym) do { \
    *(void **)(&api->field) = dlsym(lib, #sym); \
    if (!api->field) { fprintf(stderr, "xm2v-quic: missing symbol %s\n", #sym); dlclose(lib); memset(api, 0, sizeof *api); return false; } \
} while (0)
    QLOAD(listen, xm2v_quic_listen);
    QLOAD(listener_close, xm2v_quic_listener_close);
    QLOAD(accept, xm2v_quic_accept);
    QLOAD(server_start, xm2v_quic_server_start);
    QLOAD(dial, xm2v_quic_dial);
    QLOAD(open_client_stream, xm2v_quic_open_client_stream);
    QLOAD(close_client_stream, xm2v_quic_close_client_stream);
    QLOAD(send_frame, xm2v_quic_send_frame);
    QLOAD(recv_frame, xm2v_quic_recv_frame);
    QLOAD(close, xm2v_quic_close);
#undef QLOAD
    api->lib = lib;
    return true;
}

#endif /* XM2V_QUIC_DL_H */
