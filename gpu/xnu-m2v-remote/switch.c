// SPDX-License-Identifier: GPL-2.0-or-later
// libxnu_m2v.dylib that is either: the real library (libxnu_m2v_local.dylib beside it: metal2vulkan in this process, on
// the Vulkan driver the plugin names) or the remote one (client.c, built in with XR_SWITCH). Which, is the host's choice
// for the whole hosted system: the boot-arg xm2v-remote=1 (scripts/xnulinux-boot.sh with GPU=remote). A process's own
// $XM2V_REMOTE (host:port) chooses the remote one too.
#include <dlfcn.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/sysctl.h>
#include "xnu_m2v.h"
#include "xm2v_remote_ext.h"
#include "gen_switch.inc"

static int xs_mode = -1;	// 0 local, 1 remote, 2 neither (every function fails)
static void xs_decide(void) {
    char args[1024] = ""; size_t n = sizeof args - 1;
    int remote = getenv("XM2V_REMOTE") != 0;
    if (!remote && sysctlbyname("kern.bootargs", args, &n, 0, 0) == 0) {
        const char *p = strstr(args, "xm2v-remote=");
        remote = p && (p == args || p[-1] == ' ') && p[12] != '0';
    }
    if (!remote) {	// the real one's functions, by name
        Dl_info me; char path[1024] = "libxnu_m2v_local.dylib";
        if (dladdr((void *)xs_decide, &me) && me.dli_fname) {
            const char *slash = strrchr(me.dli_fname, '/');
            if (slash) snprintf(path, sizeof path, "%.*s/libxnu_m2v_local.dylib", (int)(slash - me.dli_fname), me.dli_fname);
        }
        void *lib = dlopen(path, RTLD_NOW | RTLD_LOCAL);
        const char *why = lib ? 0 : dlerror();
        void **slot = (void **)&xs_local;
        for (size_t i = 0; lib && i < sizeof xs_names / sizeof *xs_names; i++) if (!(slot[i] = dlsym(lib, xs_names[i]))) { why = xs_names[i]; lib = 0; }
        if (!lib) {
            snprintf(xs_none_error, sizeof xs_none_error, "libxnu_m2v: no local renderer (%s: %s) and the remote one is not chosen", path, why ? why : "?");
            fprintf(stderr, "%s\n", xs_none_error);
            remote = 2;
        }
    }
    xs_mode = remote;
}
static int xs_remote(void) {
    static pthread_once_t once = PTHREAD_ONCE_INIT;
    pthread_once(&once, xs_decide);
    return xs_mode;
}

/* Remote-only Phase 1 extension forwarders (safe 0/false stubs in local mode) */
uint64_t xr_xm2v_remote_caps(void);
uint32_t xr_xm2v_remote_lane(void);
bool xr_xm2v_remote_surface_publish(Xm2vTexture *tex, uint32_t surface_id, uint32_t plane, uint64_t gpu_gen, uint32_t width, uint32_t height, uint64_t pixel_format);
Xm2vTexture *xr_xm2v_remote_surface_import(Xm2vDevice *dev, uint32_t surface_id, uint32_t plane, uint64_t expected_gen, const Xm2vTextureDesc *desc);
bool xr_xm2v_remote_surface_unpublish(uint32_t surface_id, uint32_t plane, uint64_t gpu_gen);
bool xr_xm2v_remote_present_texture(Xm2vTexture *tex, uint32_t surface_id, uint32_t width, uint32_t height, uint64_t pixel_format, uint64_t frame_seq, uint64_t pts_ns, uint64_t flags);
uint64_t xr_xm2v_remote_shared_event_export(const Xm2vSharedEvent *ev);
Xm2vSharedEvent *xr_xm2v_remote_shared_event_import(Xm2vDevice *dev, uint64_t global_ev_id);
bool xr_xm2v_remote_shared_event_unexport(uint64_t global_ev_id);

uint64_t xm2v_remote_caps(void) { return xs_remote() == 1 ? xr_xm2v_remote_caps() : 0; }
uint32_t xm2v_remote_lane(void) { return xs_remote() == 1 ? xr_xm2v_remote_lane() : XM2V_LANE_DESKTOP; }
bool xm2v_remote_surface_publish(Xm2vTexture *tex, uint32_t sid, uint32_t plane, uint64_t gen, uint32_t w, uint32_t h, uint64_t fmt) {
    return xs_remote() == 1 ? xr_xm2v_remote_surface_publish(tex, sid, plane, gen, w, h, fmt) : false;
}
Xm2vTexture *xm2v_remote_surface_import(Xm2vDevice *dev, uint32_t sid, uint32_t plane, uint64_t gen, const Xm2vTextureDesc *desc) {
    return xs_remote() == 1 ? xr_xm2v_remote_surface_import(dev, sid, plane, gen, desc) : NULL;
}
bool xm2v_remote_surface_unpublish(uint32_t sid, uint32_t plane, uint64_t gen) {
    return xs_remote() == 1 ? xr_xm2v_remote_surface_unpublish(sid, plane, gen) : false;
}
bool xm2v_remote_present_texture(Xm2vTexture *tex, uint32_t sid, uint32_t w, uint32_t h, uint64_t fmt, uint64_t seq, uint64_t pts, uint64_t flags) {
    return xs_remote() == 1 ? xr_xm2v_remote_present_texture(tex, sid, w, h, fmt, seq, pts, flags) : false;
}
uint64_t xm2v_remote_shared_event_export(const Xm2vSharedEvent *ev) {
    return xs_remote() == 1 ? xr_xm2v_remote_shared_event_export(ev) : 0;
}
Xm2vSharedEvent *xm2v_remote_shared_event_import(Xm2vDevice *dev, uint64_t global_ev_id) {
    return xs_remote() == 1 ? xr_xm2v_remote_shared_event_import(dev, global_ev_id) : NULL;
}
bool xm2v_remote_shared_event_unexport(uint64_t global_ev_id) {
    return xs_remote() == 1 ? xr_xm2v_remote_shared_event_unexport(global_ev_id) : false;
}
