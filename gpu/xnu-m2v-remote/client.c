// SPDX-License-Identifier: GPL-2.0-or-later
// libxnu_m2v with the renderer on another machine (v8): every function of xnu_m2v.h + Phase 1 remote extensions
// sent as messages to xm2v-worker (proto.h / mux.h).
// Direct TCP mode (XM2V_REMOTE=host:port) wraps client_id=1 in xm2v_mux_hdr; macOS XnuDrm bridge mode sends raw
// xr_hdr/xr_ans to xm2v-relay which multiplexes all macOS processes onto one sandbox worker connection.
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#ifdef __APPLE__
#include <crt_externs.h>
#include <mach-o/dyld.h>
#endif
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>
#ifdef XR_SWITCH
#include "gen_rename.h"
#define xm2v_remote_caps xr_xm2v_remote_caps
#define xm2v_remote_lane xr_xm2v_remote_lane
#define xm2v_remote_surface_publish xr_xm2v_remote_surface_publish
#define xm2v_remote_surface_import xr_xm2v_remote_surface_import
#define xm2v_remote_surface_unpublish xr_xm2v_remote_surface_unpublish
#define xm2v_remote_present_texture xr_xm2v_remote_present_texture
#define xm2v_remote_shared_event_export xr_xm2v_remote_shared_event_export
#define xm2v_remote_shared_event_import xr_xm2v_remote_shared_event_import
#define xm2v_remote_shared_event_unexport xr_xm2v_remote_shared_event_unexport
#endif
#include "xnu_m2v.h"
#include "xm2v_remote_ext.h"
#include "proto.h"
#ifdef __APPLE__
#include <IOKit/IOKitLib.h>
#include "xnudrm_proto.h"
static io_connect_t xr_conn;
static uint8_t *xr_kout, *xr_kin; static size_t xr_kpos, xr_klen;
enum { XR_KCHUNK = 4 << 20 };
static long xr_kcall(uint8_t *buf, uint64_t nr, uint64_t arg1, const void *p, size_t n) {
    struct xnudrm_hdr *h = (void *)buf;
    *h = (struct xnudrm_hdr){ .magic = XNUDRM_MAGIC, .op = XNUDRM_IOCTL, .arg0 = nr, .arg1 = arg1 };
    if (n) memcpy(h + 1, p, n);
    uint64_t in[4] = { (uintptr_t)buf, sizeof *h + n, (uintptr_t)buf, sizeof *h + XNUDRM_MAX_MSG }, out = 0; uint32_t nout = 1;
    if (IOConnectCallScalarMethod(xr_conn, 0, in, 4, &out, &nout) != KERN_SUCCESS || h->status) return -1;
    return (long)h->payload_len;
}
#endif

struct xh {
    uint64_t id;
    uint32_t kind;
    struct xh *parent;
    struct xh *buf;
    uint64_t serial;
    uint64_t fmt;
    uint8_t *mem; uint64_t len; uint64_t *hash; uint64_t opts; bool mapped;
    struct xh *last_cb; uint32_t last_idx;
    uint64_t cached[2]; bool have[2];
    struct xh **ref; uint8_t *refw; uint32_t nref, capref;
    bool committed, final, asked; uint32_t status; char *err;
};

static pthread_mutex_t xr_mu = PTHREAD_MUTEX_INITIALIZER;
static int xr_fd = -1;
static bool xr_direct_mux = false; /* true when speaking xm2v_mux_hdr directly over TCP or /dev/xnuchan */
static bool xr_is_char_fd = false; /* true when xr_fd is a char device (/dev/xnuchan1) using read/write */
static uint64_t xr_server_caps = 0;
static bool xr_dead;
static uint8_t *xr_out; static size_t xr_outn; enum { XR_OUT = 1 << 20, XR_ROOM = 1 << 16 };
static uint8_t *xr_msg;
static uint64_t xr_next_serial = 1, xr_next_id = 1, *xr_free_ids; static size_t xr_nfree, xr_capfree;
static struct xh **xr_tab; static size_t xr_ntab;
static uint64_t xr_next_req = 1, xr_cur_req;
static pthread_cond_t xr_pending = PTHREAD_COND_INITIALIZER;
unsigned long xm2v_remote_answers, xm2v_remote_bytes_out, xm2v_remote_bytes_in, xm2v_remote_buffer_bytes, xm2v_remote_hashed;

struct waiter { uint64_t req; uint8_t *data; uint64_t len; bool done; pthread_cond_t cv; struct waiter *next; uint64_t status_of, status_serial; };
static pthread_mutex_t rp_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t rp_has_work = PTHREAD_COND_INITIALIZER;
static struct waiter *rp_waiters;
static int xr_nwait;
struct notify { uint64_t token; Xm2vSharedEventNotifyFn fn; void *ctx; uint64_t value; struct notify *next; };
static struct notify *rp_notifies; static uint64_t rp_next_token = 1;

static void xr_die(const char *what) {
    if (!xr_dead) fprintf(stderr, "xm2v remote: %s: %s; the renderer is gone\n", what, strerror(errno));
    xr_dead = true;
    pthread_mutex_lock(&rp_mu);
    for (struct waiter *w = rp_waiters; w; w = w->next) { w->done = true; pthread_cond_signal(&w->cv); }
    pthread_cond_broadcast(&rp_has_work);
    pthread_mutex_unlock(&rp_mu);
}

static bool xr_send_raw(const void *p, size_t n) {
    while (n && !xr_dead) {
        ssize_t r;
        if (xr_is_char_fd) {
            r = write(xr_fd, p, n);
        } else {
#ifdef MSG_NOSIGNAL
            r = send(xr_fd, p, n, MSG_NOSIGNAL);
#else
            r = send(xr_fd, p, n, 0);
#endif
        }
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) { xr_die("send"); return false; }
        p = (const char *)p + r; n -= (size_t)r; xm2v_remote_bytes_out += (unsigned long)r;
    }
    return !xr_dead;
}

static void xr_write(const void *p, size_t n) {
    if (!n || xr_dead) return;
#ifdef __APPLE__
    while (xr_conn && n && !xr_dead) {
        size_t k = n < XR_KCHUNK ? n : XR_KCHUNK;
        if (xr_kcall(xr_kout, 1, 0, p, k) < 0) { errno = EPIPE; xr_die("send through the bridge"); return; }
        p = (const char *)p + k; n -= k; xm2v_remote_bytes_out += k;
    }
    if (xr_conn) return;
#endif
    if (xr_direct_mux) {
        const uint8_t *bp = p;
        size_t rem = n;
        while (rem > 0 && !xr_dead) {
            size_t chunk = rem > (4u << 20) ? (4u << 20) : rem;
            struct xm2v_mux_hdr mh = { .client_id = 1, .type_flags = MUX_DATA, .len = chunk };
            if (!xr_send_raw(&mh, sizeof mh) || !xr_send_raw(bp, chunk)) return;
            bp += chunk;
            rem -= chunk;
        }
        return;
    }
    xr_send_raw(p, n);
}

static void xr_flush(void) { if (xr_outn) { xr_write(xr_out, xr_outn); xr_outn = 0; } }
static void xr_lock(void) { pthread_mutex_lock(&xr_mu); }
static void xr_unlock(void) { pthread_mutex_unlock(&xr_mu); }
#define XID(p) ((p) ? ((const struct xh *)(p))->id : 0)

static struct xh *xr_new(uint32_t kind, struct xh *first) {
    struct xh *h = calloc(1, sizeof *h);
    h->kind = kind; h->serial = xr_next_serial++;
    if (xr_nfree) h->id = xr_free_ids[--xr_nfree]; else h->id = xr_next_id++;
    if (h->id >= xr_ntab) { size_t n = xr_ntab ? xr_ntab * 2 : 4096; xr_tab = realloc(xr_tab, n * sizeof *xr_tab); memset(xr_tab + xr_ntab, 0, (n - xr_ntab) * sizeof *xr_tab); xr_ntab = n; }
    xr_tab[h->id] = h;
    if (kind == K_Xm2vComputeEncoder || kind == K_Xm2vRenderEncoder || kind == K_Xm2vBlitEncoder) h->parent = first;
    return h;
}
static void xr_free(struct xh *h) {
    if (!h) return;
    if (xr_nfree == xr_capfree) { xr_capfree = xr_capfree ? xr_capfree * 2 : 1024; xr_free_ids = realloc(xr_free_ids, xr_capfree * sizeof *xr_free_ids); }
    xr_free_ids[xr_nfree++] = h->id;
    xr_tab[h->id] = 0;
    if (h->mem) { if (h->mapped) munmap(h->mem, (h->len + 16383) & ~16383ull); else free(h->mem); }
    free(h->hash); free(h->ref); free(h->refw); free(h->err);
    h->id = 0; h->kind = 0;
    free(h);
}
static void xr_retain(struct xh *h) { (void)h; }

static uint8_t *xr_begin(uint32_t op, uint64_t req) {
    if (xr_outn + XR_ROOM > XR_OUT) xr_flush();
    if (!xr_outn) pthread_cond_signal(&xr_pending);
    xr_msg = xr_out + xr_outn;
    struct xr_hdr h = { op, 0, 0, req };
    memcpy(xr_msg, &h, sizeof h);
    return xr_msg + sizeof h;
}
static uint8_t *xr_u64(uint8_t *m, uint64_t v) { memcpy(m, &v, 8); return m + 8; }
static uint8_t *xr_f64(uint8_t *m, double v) { memcpy(m, &v, 8); return m + 8; }
static uint8_t *xr_bytes(uint8_t *m, const void *p, size_t n) {
    if (m + n + 8 > xr_out + XR_OUT) { fprintf(stderr, "xm2v remote: a message too long\n"); abort(); }
    memcpy(m, p, n); memset(m + n, 0, -n & 7); return m + ((n + 7) & ~7ul);
}
static uint8_t *xr_str(uint8_t *m, const char *s) {
    if (!s) return xr_u64(m, ~0ull);
    size_t n = strlen(s) + 1; m = xr_u64(m, n); return xr_bytes(m, s, n);
}
static void xr_end_raw(uint8_t *m, const void *raw, uint64_t n) {
    uint64_t len = (uint64_t)(m - xr_msg) - sizeof(struct xr_hdr) + n;
    memcpy(xr_msg + 8, &len, 8);
    xr_outn = (size_t)(m - xr_out);
    if (!n) return;
    if (n <= 4096 && xr_outn + n <= XR_OUT) { memcpy(xr_out + xr_outn, raw, n); xr_outn += (size_t)n; return; }
    xr_flush(); xr_write(raw, (size_t)n);
}
static void xr_end(uint8_t *m) { xr_end_raw(m, 0, 0); }
static uint64_t xr_req(void) {
    struct waiter *w = calloc(1, sizeof *w);
    pthread_cond_init(&w->cv, 0);
    pthread_mutex_lock(&rp_mu);
    w->req = xr_cur_req = xr_next_req++;
    w->next = rp_waiters; rp_waiters = w; xr_nwait++;
    pthread_cond_signal(&rp_has_work);
    pthread_mutex_unlock(&rp_mu);
    return w->req;
}
static uint8_t *xr_wait(uint64_t req, uint64_t *len) {
    xr_flush(); xr_unlock();
    pthread_mutex_lock(&rp_mu);
    struct waiter **pw = &rp_waiters, *w;
    while ((w = *pw) && w->req != req) pw = &w->next;
    while (!w->done && !xr_dead) pthread_cond_wait(&w->cv, &rp_mu);
    for (pw = &rp_waiters; *pw != w; pw = &(*pw)->next) ;
    *pw = w->next; xr_nwait--;
    pthread_mutex_unlock(&rp_mu);
    uint8_t *d = w->data; if (len) *len = d ? w->len : 0;
    pthread_cond_destroy(&w->cv); free(w);
    xm2v_remote_answers++;
    return d;
}
static uint64_t xr_wait_u64(uint64_t req) {
    uint64_t len, v = 0; uint8_t *d = xr_wait(req, &len);
    if (d && len >= 8) memcpy(&v, d, 8);
    free(d); return v;
}

static void xr_took_status_id(uint64_t id, uint64_t serial, uint8_t *d, uint64_t len);
static void *xr_notify_thread(void *p) { struct notify *n = p; n->fn(n->ctx, n->value); free(n); return 0; }

static bool xr_recv_raw(void *p, size_t n) {
    while (n) {
        ssize_t r = xr_is_char_fd ? read(xr_fd, p, n) : recv(xr_fd, p, n, 0);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return false;
        p = (char *)p + r; n -= (size_t)r; xm2v_remote_bytes_in += (unsigned long)r;
    }
    return true;
}

/* Direct TCP mux demux buffer (used only when xr_direct_mux == true) */
static uint8_t *dmux_buf; static size_t dmux_pos, dmux_len, dmux_cap;
static bool xr_read(void *p, size_t n) {
#ifdef __APPLE__
    unsigned idle = 0;
    while (xr_conn && n) {
        if (xr_kpos < xr_klen) { size_t k = xr_klen - xr_kpos < n ? xr_klen - xr_kpos : n; memcpy(p, xr_kin + sizeof(struct xnudrm_hdr) + xr_kpos, k); xr_kpos += k; p = (char *)p + k; n -= k; xm2v_remote_bytes_in += k; idle = 0; continue; }
        long r = xr_kcall(xr_kin, 2, XNUDRM_MAX_MSG - 4096, 0, 0);
        if (r < 0) return false;
        xr_kpos = 0; xr_klen = (size_t)r;
        if (!r) {
            pthread_mutex_lock(&rp_mu);
            bool have_work = (rp_waiters != NULL || rp_notifies != NULL);
            if (!have_work && !xr_dead) {
                idle = 0;
                pthread_cond_wait(&rp_has_work, &rp_mu);
                pthread_mutex_unlock(&rp_mu);
                continue;
            }
            pthread_mutex_unlock(&rp_mu);
            if (xr_dead) return false;
            usleep(idle++ < 50 ? 30 : 200);
        }
    }
    if (xr_conn) return true;
#endif
    if (xr_direct_mux) {
        while (n) {
            if (dmux_pos < dmux_len) {
                size_t k = dmux_len - dmux_pos < n ? dmux_len - dmux_pos : n;
                memcpy(p, dmux_buf + dmux_pos, k);
                dmux_pos += k; p = (char *)p + k; n -= k;
                continue;
            }
            struct xm2v_mux_hdr mh;
            if (!xr_recv_raw(&mh, sizeof mh)) return false;
            if (mh.len > dmux_cap) {
                size_t nc = (size_t)mh.len + 64;
                uint8_t *nb = realloc(dmux_buf, nc);
                if (!nb) return false;
                dmux_buf = nb; dmux_cap = nc;
            }
            if (mh.len && !xr_recv_raw(dmux_buf, (size_t)mh.len)) return false;
            if (XM2V_MUX_TYPE(mh.type_flags) == MUX_DATA && mh.client_id == 1) {
                dmux_pos = 0; dmux_len = (size_t)mh.len;
            } else if (XM2V_MUX_TYPE(mh.type_flags) == MUX_CLOSE && mh.client_id == 1) {
                return false;
            }
        }
        return true;
    }
    return xr_recv_raw(p, n);
}

static void *xr_reader(void *unused) {
    (void)unused;
    for (;;) {
        struct xr_ans a;
        if (!xr_read(&a, sizeof a)) break;
        uint8_t *d = malloc(a.len + 8);
        if (!xr_read(d, (size_t)a.len)) { free(d); break; }
        pthread_mutex_lock(&rp_mu);
        if (a.req == XR_CALLBACK) {
            uint64_t token, value; memcpy(&token, d, 8); memcpy(&value, d + 8, 8); free(d);
            struct notify **pn = &rp_notifies, *n;
            while ((n = *pn) && n->token != token) pn = &n->next;
            if (n) { *pn = n->next; n->value = value; pthread_t t; pthread_create(&t, 0, xr_notify_thread, n); pthread_detach(t); }
        } else {
            struct waiter **pw = &rp_waiters, *w;
            while ((w = *pw) && w->req != a.req) pw = &w->next;
            if (w && w->status_of) {
                uint64_t id = w->status_of, serial = w->status_serial; *pw = w->next; pthread_cond_destroy(&w->cv); free(w);
                pthread_mutex_unlock(&rp_mu);
                xr_took_status_id(id, serial, d, a.len); free(d);
                continue;
            }
            if (w) { w->data = d; w->len = a.len; w->done = true; pthread_cond_signal(&w->cv); } else free(d);
        }
        pthread_mutex_unlock(&rp_mu);
    }
    xr_die("recv");
    return 0;
}
static void *xr_flusher(void *unused) {
    (void)unused;
    for (;;) {
        xr_lock();
        while (!xr_outn && !xr_dead) pthread_cond_wait(&xr_pending, &xr_mu);
        xr_unlock();
        if (xr_dead) return 0;
        usleep(1000);
        xr_lock(); xr_flush(); xr_unlock();
    }
}

/* ---- buffers ---- */

static uint64_t xr_pages(uint64_t len) { return (len + XR_PAGE - 1) / XR_PAGE; }
static uint64_t xr_page_len(const struct xh *b, uint64_t page) { uint64_t o = page * XR_PAGE; return b->len - o < XR_PAGE ? b->len - o : XR_PAGE; }
static void xr_hash_all(struct xh *b) { for (uint64_t i = 0, n = xr_pages(b->len); i < n; i++) b->hash[i] = xr_hash(b->mem + i * XR_PAGE, xr_page_len(b, i)); }
static bool xr_cpu_visible(const struct xh *b) { return ((b->opts >> 4) & 15) != 2; }
static void xr_sync_buffer(struct xh *b) {
    if (!b->mem || !xr_cpu_visible(b)) return;
    uint64_t n = xr_pages(b->len), run = ~0ull;
    xm2v_remote_hashed += (unsigned long)b->len;
    for (uint64_t i = 0; i <= n; i++) {
        bool dirty = false;
        if (i < n) { uint64_t h = xr_hash(b->mem + i * XR_PAGE, xr_page_len(b, i)); if (h != b->hash[i]) { b->hash[i] = h; dirty = true; } }
        if (dirty) { if (run == ~0ull) run = i; continue; }
        if (run == ~0ull) continue;
        uint64_t off = run * XR_PAGE, len = (i < n ? i * XR_PAGE : b->len) - off;
        uint8_t *m = xr_begin(OP_BUFFER_WRITE, 0);
        m = xr_u64(m, b->id); m = xr_u64(m, off); m = xr_u64(m, len);
        xr_end_raw(m, b->mem + off, len);
        xm2v_remote_buffer_bytes += (unsigned long)len;
        run = ~0ull;
    }
}
static void xr_ref_buffer(struct xh *owner, struct xh *b, bool write) {
    struct xh *cb = owner && owner->kind == K_Xm2vCommandBuffer ? owner : owner ? owner->parent : 0;
    if (!cb || !b || !b->mem) return;
    if (b->last_cb == cb && b->last_idx < cb->nref && cb->ref[b->last_idx] == b) { cb->refw[b->last_idx] |= write; return; }
    for (uint32_t i = 0; i < cb->nref; i++) if (cb->ref[i] == b) { cb->refw[i] |= write; b->last_cb = cb; b->last_idx = i; return; }
    if (cb->nref == cb->capref) { cb->capref = cb->capref ? cb->capref * 2 : 16; cb->ref = realloc(cb->ref, cb->capref * sizeof *cb->ref); cb->refw = realloc(cb->refw, cb->capref); }
    b->last_cb = cb; b->last_idx = cb->nref; cb->ref[cb->nref] = b; cb->refw[cb->nref++] = write;
}
static void xr_ref_texture(struct xh *owner, struct xh *t, bool write) { if (t && t->buf) xr_ref_buffer(owner, t->buf, write); }
static void xr_take_ranges(const uint8_t *d, const uint8_t *end, struct xh *only) {
    while (d + 24 <= end) {
        uint64_t id, off, len; memcpy(&id, d, 8); memcpy(&off, d + 8, 8); memcpy(&len, d + 16, 8); d += 24;
        struct xh *b = only ? only : id < xr_ntab ? xr_tab[id] : 0;
        if (len > (uint64_t)(end - d)) break;
        if (b && b->kind == K_Xm2vBuffer && b->mem && off <= b->len && len <= b->len - off) {
            memcpy(b->mem + off, d, (size_t)len);
            if (!only) for (uint64_t p = off / XR_PAGE; p * XR_PAGE < off + len; p++) b->hash[p] = xr_hash(b->mem + p * XR_PAGE, xr_page_len(b, p));
        }
        d += (len + 7) & ~7ull;
    }
}

static Xm2vBuffer *xr_buffer_new(Xm2vDevice *dev, uint64_t length, uint64_t opts, const void *bytes, uint64_t aligned) {
    if (!length) return 0;
    xr_lock();
    struct xh *b = xr_new(K_Xm2vBuffer, 0);
    b->len = length; b->opts = opts;
    if (length >= 16384) { b->mem = mmap(0, (size_t)((length + 16383) & ~16383ull), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0); b->mapped = true; if (b->mem == MAP_FAILED) b->mem = 0; }
    else b->mem = calloc(1, (size_t)((length + 63) & ~63ull));
    if (!b->mem) { xr_free(b); xr_unlock(); return 0; }
    b->hash = malloc((size_t)xr_pages(length) * 8);
    uint8_t *m = xr_begin(OP_xm2v_buffer_new, 0);
    m = xr_u64(m, b->id); m = xr_u64(m, XID(dev)); m = xr_u64(m, length); m = xr_u64(m, opts); m = xr_u64(m, aligned); m = xr_u64(m, bytes != 0);
    if (bytes) {
        memcpy(b->mem, bytes, (size_t)length); xr_hash_all(b);
        xr_end_raw(m, b->mem, length); xm2v_remote_buffer_bytes += (unsigned long)length;
    } else {
        uint64_t z = 0, zl = 0;
        static uint8_t zero[XR_PAGE];
        for (uint64_t i = 0, n = xr_pages(length); i < n; i++) { uint64_t l = xr_page_len(b, i); if (l != zl) { z = xr_hash(zero, l); zl = l; } b->hash[i] = z; }
        xr_end(m);
    }
    xr_unlock();
    return (Xm2vBuffer *)b;
}
Xm2vBuffer *xm2v_buffer_new(Xm2vDevice *dev, uint64_t length, uint64_t opts, const void *bytes) { return xr_buffer_new(dev, length, opts, bytes, 0); }
Xm2vBuffer *xm2v_buffer_new_page_aligned(Xm2vDevice *dev, uint64_t length, uint64_t opts, const void *bytes) { return xr_buffer_new(dev, length, opts, bytes, 1); }
Xm2vBuffer *xm2v_buffer_new_no_copy(Xm2vDevice *dev, void *ptr, uint64_t length, uint64_t opts) { (void)dev; (void)ptr; (void)length; (void)opts; return 0; }
Xm2vBuffer *xm2v_buffer_new_no_copy_dealloc(Xm2vDevice *dev, void *ptr, uint64_t length, uint64_t opts, Xm2vDeallocatorFn fn, void *ctx) {
    (void)dev; (void)ptr; (void)length; (void)opts; (void)fn; (void)ctx; return 0;
}
void xm2v_buffer_release(Xm2vBuffer *buf) {
    if (!buf) return;
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_buffer_release, 0); m = xr_u64(m, XID(buf)); xr_end(m);
    xr_free((struct xh *)buf);
    xr_unlock();
}
void xm2v_texture_release(Xm2vTexture *tex) {
    if (!tex) return;
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_texture_release, 0); m = xr_u64(m, XID(tex)); xr_end(m);
    xr_free((struct xh *)tex);
    xr_unlock();
}
void *xm2v_buffer_contents(const Xm2vBuffer *buf) { return buf ? ((const struct xh *)buf)->mem : 0; }
uint64_t xm2v_buffer_length(const Xm2vBuffer *buf) { return buf ? ((const struct xh *)buf)->len : 0; }
void xm2v_buffer_did_modify_range(const Xm2vBuffer *buf, uint64_t location, uint64_t length) { (void)buf; (void)location; (void)length; }
static uint64_t xr_cached_u64(struct xh *h, int which, uint32_t op) {
    if (!h) return 0;
    xr_lock();
    if (h->have[which]) { uint64_t v = h->cached[which]; xr_unlock(); return v; }
    uint8_t *m = xr_begin(op, xr_req()); uint64_t req = xr_cur_req; m = xr_u64(m, h->id); xr_end(m);
    uint64_t v = xr_wait_u64(req);
    xr_lock(); if (xr_tab[XID(h)] == h) { h->cached[which] = v; h->have[which] = true; } xr_unlock();
    return v;
}
uint64_t xm2v_buffer_gpu_address(const Xm2vBuffer *buf) { return xr_cached_u64((struct xh *)buf, 0, OP_xm2v_buffer_gpu_address); }
uint64_t xm2v_texture_gpu_resource_id(const Xm2vTexture *tex) { return xr_cached_u64((struct xh *)tex, 1, OP_xm2v_texture_gpu_resource_id); }
uint64_t xm2v_sampler_gpu_resource_id(const Xm2vSampler *s) { return xr_cached_u64((struct xh *)s, 1, OP_xm2v_sampler_gpu_resource_id); }

/* ---- device ---- */

static char xr_err[1024];
const char *xm2v_last_error(void) {
    if (xr_fd < 0 || xr_dead) return xr_err[0] ? xr_err : "no renderer";
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_last_error, xr_req()); uint64_t req = xr_cur_req; xr_end(m);
    uint64_t len; uint8_t *d = xr_wait(req, &len);
    if (len >= sizeof xr_err) len = sizeof xr_err - 1;
    if (d) memcpy(xr_err, d, (size_t)len);
    xr_err[d ? len : 0] = 0; free(d);
    return xr_err;
}
static void xr_start_threads(void) {
    xr_out = malloc(XR_OUT);
    pthread_t t; pthread_create(&t, 0, xr_reader, 0); pthread_detach(t); pthread_create(&t, 0, xr_flusher, 0); pthread_detach(t);
}
static int xr_try_unix_sock(const char *path) {
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_un un;
    memset(&un, 0, sizeof un);
    un.sun_family = AF_UNIX;
    snprintf(un.sun_path, sizeof un.sun_path, "%.*s", (int)(sizeof un.sun_path - 1), path);
    if (connect(fd, (struct sockaddr *)&un, sizeof un) != 0) {
        int saved = errno;
        close(fd);
        errno = saved;
        return -1;
    }
#ifdef SO_NOSIGPIPE
    int one = 1; setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    int sz = 1 << 20;
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof sz);
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof sz);
    return fd;
}

static uint32_t xr_lane = XM2V_LANE_DESKTOP;
static bool xr_lane_explicit = false;
static _Atomic bool xr_upgrade_recorded = false;
static char xr_exe_path[512] = "";
static char xr_proc_name[128] = "";
static char xr_learn_key[1024] = "";
static bool xr_has_learn_key = false;
static bool xr_identity_initialized = false;

static const char *xr_auto_compute_file(void) {
    const char *p = getenv("XM2V_AUTO_COMPUTE_FILE");
    return (p && p[0]) ? p : "/tmp/xm2v-auto-compute.list";
}

static bool xr_get_self_exe(char *out, size_t outsz) {
    if (!out || outsz < 2) return false;
    out[0] = 0;
#ifdef __APPLE__
    char raw[PATH_MAX];
    uint32_t sz = (uint32_t)sizeof raw;
    if (_NSGetExecutablePath(raw, &sz) == 0 && raw[0]) {
        char canon[PATH_MAX];
        const char *p = realpath(raw, canon) ? canon : raw;
        int k = snprintf(out, outsz, "%s", p);
        if (k > 0 && (size_t)k < outsz) return true;
        out[0] = 0;
    }
    return false;
#else
    ssize_t n = readlink("/proc/self/exe", out, outsz - 1);
    /* Reject exact-fill buffer to prevent silent path truncation */
    if (n > 0 && (size_t)n < outsz - 1) {
        out[n] = 0;
        return true;
    }
    out[0] = 0;
    return false;
#endif
}

static void xr_get_proc_name(const char *exe, char *out, size_t outsz) {
    out[0] = 0;
#ifndef __APPLE__
    FILE *f = fopen("/proc/self/comm", "r");
    if (f) {
        if (fgets(out, (int)outsz, f)) {
            out[strcspn(out, "\r\n")] = 0;
        }
        fclose(f);
        if (out[0]) return;
    }
#endif
    if (exe && exe[0]) {
        const char *sl = strrchr(exe, '/');
        snprintf(out, outsz, "%.*s", (int)(outsz - 1), sl ? sl + 1 : exe);
    }
}

/* Safety fuse A: GUI compositors & dual-mode desktop apps that MUST NEVER be auto-learned */
static bool xr_is_gui_protected(const char *name) {
    if (!name || !name[0]) return false;
    static const char *const deny[] = {
        "WindowServer", "Dock", "Finder", "Safari", "SystemUIServer",
        "ControlCenter", "loginwindow", "Google Chrome", "Chromium",
        "WebKit", "com.apple.WebKit.WebContent", "com.apple.WebKit.GPU",
        "Electron", "Terminal", "iTerm2", "Xorg", "Xwayland", "blender", NULL
    };
    for (int i = 0; deny[i]; i++) {
        if (strcasecmp(name, deny[i]) == 0) return true;
    }
    return false;
}

/* Safety fuse B: Universal interpreters (case-insensitive to match macOS Framework "Python")
 * must be keyed by (exe + canonical entry script/module), never by bare interpreter path. */
static bool xr_is_python_name(const char *name) {
    return name && (strcasecmp(name, "python") == 0 || strcasecmp(name, "python3") == 0 ||
                    strncasecmp(name, "python3.", 8) == 0);
}

static bool xr_is_shell_name(const char *name) {
    return name && (strcasecmp(name, "bash") == 0 || strcasecmp(name, "sh") == 0 || strcasecmp(name, "zsh") == 0);
}

static bool xr_is_node_name(const char *name) {
    return name && (strcasecmp(name, "node") == 0 || strcasecmp(name, "nodejs") == 0);
}

static bool xr_is_deno_bun_name(const char *name) {
    return name && (strcasecmp(name, "deno") == 0 || strcasecmp(name, "bun") == 0);
}

static bool xr_is_interpreter(const char *name) {
    if (!name || !name[0]) return false;
    return xr_is_python_name(name) || xr_is_node_name(name) || xr_is_deno_bun_name(name) ||
           xr_is_shell_name(name) || strcasecmp(name, "ruby") == 0 || strcasecmp(name, "perl") == 0;
}

static bool xr_clean_key_str(const char *s) {
    return s && s[0] && !strchr(s, '\n') && !strchr(s, '\r');
}

/* Detect if process called chdir() before this library loaded by comparing shell PWD vs getcwd().
 * When PWD is set and points to a different directory inode than cwd, relative argv script paths
 * cannot be safely resolved against cwd without risking mis-attributing a decoy file. */
/* Fail-closed verification that current working directory matches shell PWD.
 * If PWD is absent, relative, or cannot be stat'd, refuse to resolve relative script paths
 * so post-chdir dlopen can never mis-learn a decoy script in the new directory. */
static bool xr_cwd_matches_shell_pwd(void) {
    const char *pwd = getenv("PWD");
    if (!pwd || pwd[0] != '/') return false;
    struct stat st_pwd, st_cwd;
    if (stat(pwd, &st_pwd) != 0 || stat(".", &st_cwd) != 0) return false;
    return st_pwd.st_dev == st_cwd.st_dev && st_pwd.st_ino == st_cwd.st_ino;
}

static bool xr_is_unix_sock(const char *path) {
    if (!path || !path[0]) return false;
    struct stat st;
    return stat(path, &st) == 0 && S_ISSOCK(st.st_mode);
}

/* Only accept a real existing regular file resolved via realpath(); reject relative script paths
 * if chdir() already mutated cwd before startup identity capture. */
static bool xr_resolve_existing_script(const char *arg, char *out, size_t outsz) {
    if (!xr_clean_key_str(arg)) return false;
    if (arg[0] != '/' && !xr_cwd_matches_shell_pwd()) return false;
    char canon[PATH_MAX];
    if (!realpath(arg, canon) || !xr_clean_key_str(canon)) return false;
    struct stat st;
    if (stat(canon, &st) != 0 || !S_ISREG(st.st_mode)) return false;
    int n = snprintf(out, outsz, "%s", canon);
    return n > 0 && (size_t)n < outsz;
}

static bool xr_extract_interpreter_target(const char *pname, const char *exe_base, char *out, size_t outsz) {
    int argc = 0;
    char **argv = NULL;
#ifdef __APPLE__
    int *pargc = _NSGetArgc();
    char ***pargv = _NSGetArgv();
    if (!pargc || !pargv || !*pargv || *pargc <= 1) return false;
    argc = *pargc;
    argv = *pargv;
#else
    char *argv_local[64];
    char buf[4096];
    FILE *f = fopen("/proc/self/cmdline", "rb");
    if (!f) return false;
    size_t n = fread(buf, 1, sizeof buf, f);
    fclose(f);
    /* Reject truncated cmdline (buffer filled completely) */
    if (n == 0 || n >= sizeof buf) return false;
    buf[n] = 0;
    size_t pos = 0;
    while (pos < n && argc < 64) {
        argv_local[argc++] = buf + pos;
        pos += strlen(buf + pos) + 1;
    }
    if (pos < n) return false; /* more than 64 argv entries: refuse to guess */
    argv = argv_local;
    if (argc <= 1) return false;
#endif
    bool is_py = xr_is_python_name(pname) || xr_is_python_name(exe_base);
    bool is_sh = xr_is_shell_name(pname) || xr_is_shell_name(exe_base);
    bool is_node = xr_is_node_name(pname) || xr_is_node_name(exe_base);
    bool is_deno_bun = xr_is_deno_bun_name(pname) || xr_is_deno_bun_name(exe_base);

    bool end_opts = false;
    bool subcmd_seen = false;
    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        if (!a || !a[0]) continue;
        if (strcmp(a, "-") == 0) return false; /* stdin script has no stable identity, even after -- */
        if (!end_opts && strcmp(a, "--") == 0) { end_opts = true; continue; }
        if (!end_opts && a[0] == '-') {
            if (is_py) {
                if (a[1] == '-') {
                    if (strcmp(a, "--check-hash-based-pycs") == 0) i++;
                    continue;
                }
                /* Parse Python bundled short flags like -Ic '...' or -Im pkg.train */
                for (const char *c = a + 1; *c; c++) {
                    if (*c == 'c') return false;
                    if (*c == 'm') {
                        const char *mod = c[1] ? (c + 1) : ((i + 1 < argc) ? argv[++i] : NULL);
                        char cwd[PATH_MAX];
                        if (!xr_cwd_matches_shell_pwd()) return false;
                        if (!xr_clean_key_str(mod) || !getcwd(cwd, sizeof cwd) || !xr_clean_key_str(cwd)) return false;
                        const char *venv = getenv("VIRTUAL_ENV");
                        if (!venv || !venv[0]) venv = getenv("CONDA_PREFIX");
                        const char *a0 = (argc > 0 && xr_clean_key_str(argv[0])) ? argv[0] : "";
                        int k;
                        if (venv && xr_clean_key_str(venv)) {
                            k = snprintf(out, outsz, "venv=%s::argv0=%s::cwd=%s::-m:%s", venv, a0, cwd, mod);
                        } else if (strchr(a0, '/') != NULL) {
                            k = snprintf(out, outsz, "argv0=%s::cwd=%s::-m:%s", a0, cwd, mod);
                        } else {
                            /* Bare `python3 -m mod` without VIRTUAL_ENV/CONDA_PREFIX or explicit path
                             * cannot reliably distinguish PATH-selected virtualenvs; fail closed. */
                            return false;
                        }
                        return k > 0 && (size_t)k < outsz;
                    }
                    if (*c == 'W' || *c == 'X') {
                        if (!c[1]) i++;
                        break;
                    }
                }
                continue;
            }
            if (is_sh) {
                if (a[1] != '-') {
                    for (const char *c = a + 1; *c; c++) {
                        if (*c == 'c') return false; /* bash -lc / sh -c inline command */
                        if (*c == 'o') { if (!c[1]) i++; break; }
                    }
                } else if (strcmp(a, "--command") == 0) {
                    return false;
                }
                continue;
            }
            if (is_node) {
                if (strcmp(a, "-e") == 0 || strcmp(a, "--eval") == 0 ||
                    strcmp(a, "-p") == 0 || strcmp(a, "--print") == 0) {
                    return false;
                }
                if (strcmp(a, "-r") == 0 || strcmp(a, "--require") == 0 ||
                    strcmp(a, "--import") == 0 || strcmp(a, "--loader") == 0 ||
                    strcmp(a, "--experimental-loader") == 0 || strcmp(a, "-C") == 0 ||
                    strcmp(a, "--conditions") == 0 || strcmp(a, "--env-file") == 0) {
                    i++;
                }
                continue;
            }
            if (is_deno_bun) {
                if (strcmp(a, "-e") == 0 || strcmp(a, "--eval") == 0 || strcmp(a, "-p") == 0) return false;
                if (strcmp(a, "--config") == 0 || strcmp(a, "-c") == 0 ||
                    strcmp(a, "--import-map") == 0 || strcmp(a, "--preload") == 0 ||
                    strcmp(a, "-r") == 0) {
                    i++;
                }
                continue;
            }
            /* ruby / perl */
            if (strcmp(a, "-e") == 0 || strcmp(a, "-E") == 0) return false;
            if (strcmp(a, "-I") == 0 || strcmp(a, "-r") == 0) i++;
            continue;
        }
        /* For deno/bun, skip leading 'run' subcommand before the script path */
        if (is_deno_bun && !subcmd_seen) {
            subcmd_seen = true;
            if (strcmp(a, "run") == 0) continue;
            if (strcmp(a, "eval") == 0 || strcmp(a, "repl") == 0) return false;
        }
        return xr_resolve_existing_script(a, out, outsz);
    }
    return false;
}

static bool xr_build_learn_key(const char *exe, const char *pname, char *out, size_t outsz) {
    out[0] = 0;
    const char *exe_base = (exe && exe[0]) ? (strrchr(exe, '/') ? strrchr(exe, '/') + 1 : exe) : "";
    if (xr_is_gui_protected(pname) || xr_is_gui_protected(exe_base)) return false;

    const char *base_id = (exe && exe[0]) ? exe : pname;
    if (!xr_clean_key_str(base_id)) return false;

    if (xr_is_interpreter(pname) || xr_is_interpreter(exe_base)) {
        char script[512];
        if (!xr_extract_interpreter_target(pname, exe_base, script, sizeof script)) {
            return false; /* inline -c / REPL / unresolvable target: do not lock global interpreter */
        }
        int n = snprintf(out, outsz, "%s::%s", base_id, script);
        return n > 0 && (size_t)n < outsz;
    }

    int n = snprintf(out, outsz, "%s", base_id);
    return n > 0 && (size_t)n < outsz;
}

static __attribute__((constructor)) void xr_capture_startup_identity(void) {
    if (xr_identity_initialized) return;
    xr_identity_initialized = true;
    xr_get_self_exe(xr_exe_path, sizeof xr_exe_path);
    xr_get_proc_name(xr_exe_path, xr_proc_name, sizeof xr_proc_name);
    xr_has_learn_key = xr_build_learn_key(xr_exe_path, xr_proc_name, xr_learn_key, sizeof xr_learn_key);
}

/* Rule 4: Behavior-triggered self-learning registry (populated ONLY after hitting Card A guardrails) */
static bool xr_in_auto_compute_list(const char *key) {
    if (!key || !key[0]) return false;
    FILE *f = fopen(xr_auto_compute_file(), "r");
    if (!f) return false;
    char line[1152];
    bool found = false;
    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\r\n")] = 0;
        if (line[0] && strcmp(line, key) == 0) { found = true; break; }
    }
    fclose(f);
    return found;
}

static void xr_auto_remember_compute_exe(void) {
    if (atomic_load(&xr_upgrade_recorded)) return;
    const char *auto_env = getenv("XM2V_GPU_AUTO_LANE");
    if (auto_env && auto_env[0] == '0') return;

    if (!xr_has_learn_key || !xr_learn_key[0]) {
        fprintf(stderr, "xm2v: heavy compute detected without stable script/binary identity; rerun with 'gpu-run' for dedicated Compute Card B\n");
        atomic_store(&xr_upgrade_recorded, true);
        return;
    }

    const char *path = xr_auto_compute_file();
    int fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0666);
    if (fd < 0) return;
    bool persisted = false;
    if (flock(fd, LOCK_EX) == 0) {
        int dup_fd = dup(fd);
        FILE *fp = dup_fd >= 0 ? fdopen(dup_fd, "r+") : NULL;
        if (!fp && dup_fd >= 0) close(dup_fd);
        if (fp) {
            char line[1152];
            bool exists = false;
            while (fgets(line, sizeof line, fp)) {
                line[strcspn(line, "\r\n")] = 0;
                if (strcmp(line, xr_learn_key) == 0) { exists = true; break; }
            }
            if (exists) {
                persisted = true;
            } else {
                if (fseek(fp, 0, SEEK_END) == 0 &&
                    fprintf(fp, "%s\n", xr_learn_key) > 0 &&
                    fflush(fp) == 0) {
                    persisted = true;
                    fprintf(stderr, "xm2v: learned heavy-compute workload '%s' -> next run will auto-route to Compute Card B (lane=1)\n", xr_learn_key);
                }
            }
            fclose(fp);
        }
        flock(fd, LOCK_UN);
    }
    close(fd);
    if (persisted) atomic_store(&xr_upgrade_recorded, true);
}

static bool xr_connect(void) {
    char addr[256] = "";
    const char *e = getenv("XM2V_REMOTE");
    const char *gsock = getenv("XM2V_GUEST_SOCK");
    const char *csock = getenv("XM2V_COMPUTE_SOCK");
    const char *gchan = getenv("XM2V_CHAN");
    const char *force_hc = getenv("XM2V_FORCE_HOSTCALL");
    bool allow_guestd = !(force_hc && force_hc[0] && strcmp(force_hc, "0") != 0);

    /* Ensure startup workload identity is captured (normally captured earlier in constructor before main/chdir) */
    if (!xr_identity_initialized) xr_capture_startup_identity();

    /* Unified compute socket discovery (exact same priority order as gpu-run):
     *   1. XM2V_COMPUTE_SOCK
     *   2. ${XM2V_GUEST_SOCK}.compute (when present & unix socket)
     *   3. /tmp/xm2v-compute.sock or /var/run/xm2v-compute.sock (when present & unix socket) */
    char derived_csock[256] = "";
    const char *avail_csock = NULL;
    if (csock && csock[0]) {
        avail_csock = csock;
    } else {
        if (gsock && gsock[0]) {
            snprintf(derived_csock, sizeof derived_csock, "%s.compute", gsock);
            if (xr_is_unix_sock(derived_csock)) {
                avail_csock = derived_csock;
            }
        }
        if (!avail_csock && xr_is_unix_sock("/tmp/xm2v-compute.sock")) {
            avail_csock = "/tmp/xm2v-compute.sock";
        }
        if (!avail_csock && xr_is_unix_sock("/var/run/xm2v-compute.sock")) {
            avail_csock = "/var/run/xm2v-compute.sock";
        }
        if (!avail_csock && derived_csock[0]) {
            avail_csock = derived_csock;
        }
    }

    /* Clean 1 + 4 routing model (zero process-name guesswork):
     *   Rule 1: Explicit override via gpu-run / XM2V_GPU_LANE / XM2V_GPU (desktop|0 vs compute|1)
     *   Rule 4: Behavior-triggered self-learning memory (only workloads that previously hit Card A guardrails)
     *   Default: Desktop Card A (lane=0) with Layer-2 guardrails */
    const char *lane_env = getenv("XM2V_GPU_LANE");
    if (!lane_env || !lane_env[0]) lane_env = getenv("XM2V_GPU");
    xr_lane = XM2V_LANE_DESKTOP;
    xr_lane_explicit = false;

    if (lane_env && lane_env[0]) {
        xr_lane_explicit = true;
        if (strcmp(lane_env, "compute") == 0 || strcmp(lane_env, "COMPUTE") == 0 || strcmp(lane_env, "1") == 0) {
            xr_lane = XM2V_LANE_COMPUTE;
        } else {
            xr_lane = XM2V_LANE_DESKTOP;
        }
    } else {
        const char *auto_env = getenv("XM2V_GPU_AUTO_LANE");
        bool auto_on = (!auto_env || auto_env[0] != '0');
        bool csock_ready = xr_is_unix_sock(avail_csock);
        if (auto_on && csock_ready && xr_has_learn_key && xr_in_auto_compute_list(xr_learn_key)) {
            xr_lane = XM2V_LANE_COMPUTE;
            fprintf(stderr, "xm2v: auto-lane=compute (reason=auto-learned, key=%s)\n", xr_learn_key);
        }
    }

    /* Priority 1 (Phase 2/Dual-Lane zero-polling guest daemon): Unix socket to xm2v-guestd.
     * Explicit compute lane NEVER silently falls back to desktop on failure.
     * Desktop lane auto-probes standard launchd daemon sockets when XM2V_GUEST_SOCK is unset. */
    if (!e && allow_guestd) {
        if (xr_lane == XM2V_LANE_COMPUTE) {
            if (avail_csock && avail_csock[0]) {
                int fd = xr_try_unix_sock(avail_csock);
                if (fd >= 0) {
                    xr_fd = fd;
                    xr_direct_mux = false;
                    xr_is_char_fd = false;
                    xr_start_threads();
                    return true;
                }
                if (xr_lane_explicit) {
                    snprintf(xr_err, sizeof xr_err, "XM2V_COMPUTE_SOCK %s: %s", avail_csock, strerror(errno));
                    return false;
                }
                fprintf(stderr, "xm2v: auto-lane compute socket %s unavailable (%s); falling back to desktop lane\n",
                        avail_csock, strerror(errno));
                xr_lane = XM2V_LANE_DESKTOP;
            } else if (xr_lane_explicit) {
                snprintf(xr_err, sizeof xr_err, "XM2V_COMPUTE_SOCK not found (compute lane explicitly requested)");
                return false;
            } else {
                xr_lane = XM2V_LANE_DESKTOP;
            }
        }
        if (xr_lane == XM2V_LANE_DESKTOP) {
            if (gsock && gsock[0]) {
                int fd = xr_try_unix_sock(gsock);
                if (fd >= 0) {
                    xr_fd = fd;
                    xr_direct_mux = false;
                    xr_is_char_fd = false;
                    xr_start_threads();
                    return true;
                }
                snprintf(xr_err, sizeof xr_err, "XM2V_GUEST_SOCK %s: %s", gsock, strerror(errno));
                return false;
            }
            if (!(gchan && gchan[0])) {
                static const char *const default_socks[] = { "/var/run/xm2v-guest.sock", "/tmp/xm2v-guest.sock" };
                for (size_t i = 0; i < sizeof(default_socks) / sizeof(default_socks[0]); i++) {
                    int fd = xr_try_unix_sock(default_socks[i]);
                    if (fd >= 0) {
                        xr_fd = fd;
                        xr_direct_mux = false;
                        xr_is_char_fd = false;
                        xr_start_threads();
                        return true;
                    }
                }
            }
        }
    }

    /* Priority 2 (Phase 2 single-process direct byte channel): /dev/xnuchan1 */
    if (!e && gchan && gchan[0]) {
        int fd = open(gchan, O_RDWR);
        if (fd < 0) { snprintf(xr_err, sizeof xr_err, "XM2V_CHAN %s: %s", gchan, strerror(errno)); return false; }
#ifdef F_SETNOSIGPIPE
        fcntl(fd, F_SETNOSIGPIPE, 1);
#endif
        xr_fd = fd;
        xr_direct_mux = true;
        xr_is_char_fd = true;
        struct xm2v_mux_hdr om = { .client_id = 1, .type_flags = XM2V_MUX_MAKE_TF(MUX_OPEN, xr_lane), .len = 0 };
        if (!xr_send_raw(&om, sizeof om)) { close(fd); xr_fd = -1; return false; }
        xr_start_threads();
        return true;
    }

#ifdef __APPLE__
    if (!e) {
        if (xr_lane == XM2V_LANE_COMPUTE) {
            snprintf(xr_err, sizeof xr_err, "compute lane requires XM2V_COMPUTE_SOCK or XM2V_GUEST_SOCK (legacy hostcall is desktop-only)");
            return false;
        }
        io_service_t sv = IOServiceGetMatchingService(kIOMainPortDefault, IOServiceMatching("XnuCpuMetalAccelerator"));
        if (!sv) sv = IOServiceGetMatchingService(kIOMainPortDefault, IOServiceMatching("XnuDrm"));
        kern_return_t kr = sv ? IOServiceOpen(sv, mach_task_self(), XNUDRM_CONNECT_TYPE, &xr_conn) : KERN_FAILURE;
        if (sv) IOObjectRelease(sv);
        if (kr != KERN_SUCCESS) { xr_conn = 0; snprintf(xr_err, sizeof xr_err, "no way to the renderer: the bridge's user client did not open (%#x)", kr); return false; }
        xr_kout = malloc(sizeof(struct xnudrm_hdr) + XNUDRM_MAX_MSG); xr_kin = malloc(sizeof(struct xnudrm_hdr) + XNUDRM_MAX_MSG);
        xr_fd = 0;
        xr_direct_mux = false;
        xr_start_threads();
        return true;
    }
#endif
    if (e) snprintf(addr, sizeof addr, "%s", e);
    else { FILE *f = fopen("/etc/xnu-m2v-remote", "r"); if (f) { if (!fgets(addr, sizeof addr, f)) addr[0] = 0; fclose(f); } addr[strcspn(addr, "\r\n ")] = 0; }
    char *c = strrchr(addr, ':');
    if (!c) { snprintf(xr_err, sizeof xr_err, "no renderer address (XM2V_REMOTE or /etc/xnu-m2v-remote: host:port)"); return false; }
    *c = 0;
    struct addrinfo hints = { .ai_socktype = SOCK_STREAM }, *ai = 0;
    if (getaddrinfo(addr, c + 1, &hints, &ai) || !ai) { snprintf(xr_err, sizeof xr_err, "renderer address %s: not found", addr); return false; }
    int fd = socket(ai->ai_family, SOCK_STREAM, 0);
    if (fd < 0 || connect(fd, ai->ai_addr, ai->ai_addrlen)) { snprintf(xr_err, sizeof xr_err, "renderer %s:%s: %s", addr, c + 1, strerror(errno)); if (fd >= 0) close(fd); freeaddrinfo(ai); return false; }
    freeaddrinfo(ai);
    int one = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    int sz = 4 << 20; setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof sz); setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof sz);
    xr_fd = fd;
    xr_direct_mux = true;

    /* v8 direct single-client handshake + MUX_OPEN(1) */
    struct xr_hello hello = {
        .magic = XM2V_MUX_MAGIC, .version = XR_VERSION,
        .caps = XM2V_CAP_MUX | XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT |
                XM2V_CAP_SHARED_EVENT_XPROC | XM2V_CAP_ON_DEMAND_SCREENSHOT,
        .sandbox_id = 0, .max_clients = 16, .flags = XM2V_HELLO_FLAG_DIRECT_SINGLE,
    };
    if (!xr_send_raw(&hello, sizeof hello)) { close(fd); xr_fd = -1; return false; }
    struct xr_hello ack;
    if (!xr_recv_raw(&ack, sizeof ack) || ack.magic != XM2V_MUX_MAGIC || ack.version != XR_VERSION) {
        snprintf(xr_err, sizeof xr_err, "renderer protocol version mismatch");
        close(fd); xr_fd = -1; return false;
    }
    xr_server_caps = ack.caps;
    struct xm2v_mux_hdr om = { .client_id = 1, .type_flags = MUX_OPEN, .len = 0 };
    if (!xr_send_raw(&om, sizeof om)) { close(fd); xr_fd = -1; return false; }

    xr_start_threads();
    return true;
}

Xm2vDevice *xm2v_device_open_direct(const char *loader, void *pfn, const char *icd, const char *cache) {
    (void)loader; (void)pfn; (void)icd; (void)cache;
    xr_lock();
    if (xr_fd >= 0 || !xr_connect()) { if (xr_fd >= 0) snprintf(xr_err, sizeof xr_err, "one device a process"); xr_unlock(); return 0; }
    struct xh *d = xr_new(K_Xm2vDevice, 0);
    uint8_t *m = xr_begin(OP_xm2v_device_open, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, d->id); m = xr_u64(m, XR_VERSION); xr_end(m);
    uint64_t len = 0; uint8_t *ans = xr_wait(req, &len);
    uint64_t ok = 0;
    if (ans && len >= 8) memcpy(&ok, ans, 8);
    if (ans && len >= 16) memcpy(&xr_server_caps, ans + 8, 8);
    free(ans);
    if (!ok) { snprintf(xr_err, sizeof xr_err, "the renderer could not open its device"); return 0; }
    /* Plan 1 cross-card guard: compute lane (Card B) must never publish/import VRAM handles
     * with desktop WindowServer (Card A). Pure compute buffers stay 100% in Card B VRAM;
     * any accidental windowed IOSurface cleanly falls back to CPU shared-memory syncToIOSurface. */
    if (xr_lane == XM2V_LANE_COMPUTE) {
        xr_server_caps &= ~(XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT | XM2V_CAP_SHARED_EVENT_XPROC);
    }
    return (Xm2vDevice *)d;
}
Xm2vDevice *xm2v_device_open(const char *loader, const char *icd, const char *cache) { return xm2v_device_open_direct(loader, 0, icd, cache); }
void xm2v_device_release(Xm2vDevice *dev) { (void)dev; }

static size_t xr_string(uint8_t *d, uint64_t len, char *out, size_t size) {
    if (!d) return 0;
    if (out && size) { size_t n = len < size - 1 ? (size_t)len : size - 1; memcpy(out, d, n); out[n] = 0; }
    free(d); return (size_t)len;
}
static size_t xr_ask_string(uint32_t op, uint64_t a, uint64_t b, char *out, size_t size) {
    xr_lock();
    uint8_t *m = xr_begin(op, xr_req()); uint64_t req = xr_cur_req; m = xr_u64(m, a); m = xr_u64(m, b); xr_end(m);
    uint64_t len; uint8_t *d = xr_wait(req, &len);
    return xr_string(d, len, out, size);
}
size_t xm2v_device_name(const Xm2vDevice *dev, char *out, size_t size) { return xr_ask_string(OP_xm2v_device_name, XID(dev), 0, out, size); }
size_t xm2v_library_function_name_at(const Xm2vLibrary *lib, size_t i, char *out, size_t size) { return xr_ask_string(OP_xm2v_library_function_name_at, XID(lib), i, out, size); }
size_t xm2v_library_extern_function_name_at(const Xm2vLibrary *lib, size_t i, char *out, size_t size) { return xr_ask_string(OP_xm2v_library_extern_function_name_at, XID(lib), i, out, size); }
bool xm2v_device_max_threads_per_threadgroup(const Xm2vDevice *dev, uint64_t out[3]) {
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_device_max_threads_per_threadgroup, xr_req()); uint64_t req = xr_cur_req; m = xr_u64(m, XID(dev)); xr_end(m);
    uint64_t len; uint8_t *d = xr_wait(req, &len); bool ok = d && len >= 32 && d[0];
    if (ok) memcpy(out, d + 8, 24);
    free(d); return ok;
}
bool xm2v_pixel_format_is_ycbcr(uint64_t pf) {
    static uint8_t known[1024];
    if (pf < 1024 && known[pf]) return known[pf] == 2;
    if (xr_fd < 0) return false;
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_pixel_format_is_ycbcr, xr_req()); uint64_t req = xr_cur_req; m = xr_u64(m, pf); xr_end(m);
    bool r = xr_wait_u64(req) != 0;
    if (pf < 1024 && !xr_dead) known[pf] = r ? 2 : 1;
    return r;
}

/* ---- textures ---- */

static bool xr_fmt_block(uint64_t fmt, unsigned *bw, unsigned *bh, unsigned *bytes) {
    switch (fmt) {
    case 1: case 10: case 11: case 12: case 13: case 14: case 253: *bw = 1; *bh = 1; *bytes = 1; return true;
    case 20: case 22: case 23: case 24: case 25: case 30: case 31: case 32: case 33: case 34: case 40: case 41:
    case 42: case 43: case 250: *bw = 1; *bh = 1; *bytes = 2; return true;
    case 45: case 46: case 47: case 48: *bw = 1; *bh = 1; *bytes = 3; return true;
    case 53: case 54: case 55: case 60: case 62: case 63: case 64: case 65: case 70: case 71: case 72: case 73:
    case 74: case 80: case 81: case 90: case 91: case 92: case 93: case 94: case 252: case 554: case 555:
        *bw = 1; *bh = 1; *bytes = 4; return true;
    case 95: case 96: case 97: case 98: case 99: *bw = 1; *bh = 1; *bytes = 6; return true;
    case 103: case 104: case 105: case 110: case 112: case 113: case 114: case 115: case 552: case 553:
        *bw = 1; *bh = 1; *bytes = 8; return true;
    case 120: case 121: case 122: *bw = 1; *bh = 1; *bytes = 12; return true;
    case 123: case 124: case 125: *bw = 1; *bh = 1; *bytes = 16; return true;
    case 130: case 131: case 140: case 141: case 170: case 172: case 180: case 181: case 182: case 183:
        *bw = 4; *bh = 4; *bytes = 8; return true;
    case 132: case 133: case 134: case 135: case 142: case 143: case 150: case 151: case 152: case 153: case 174:
    case 176: case 178: case 179: case 186: case 204: case 222: *bw = 4; *bh = 4; *bytes = 16; return true;
    case 187: case 205: case 223: *bw = 5; *bh = 4; *bytes = 16; return true;
    case 188: case 206: case 224: *bw = 5; *bh = 5; *bytes = 16; return true;
    case 189: case 207: case 225: *bw = 6; *bh = 5; *bytes = 16; return true;
    case 190: case 208: case 226: *bw = 6; *bh = 6; *bytes = 16; return true;
    case 192: case 210: case 228: *bw = 8; *bh = 5; *bytes = 16; return true;
    case 193: case 211: case 229: *bw = 8; *bh = 6; *bytes = 16; return true;
    case 194: case 212: case 230: *bw = 8; *bh = 8; *bytes = 16; return true;
    case 195: case 213: case 231: *bw = 10; *bh = 5; *bytes = 16; return true;
    case 196: case 214: case 232: *bw = 10; *bh = 6; *bytes = 16; return true;
    case 197: case 215: case 233: *bw = 10; *bh = 8; *bytes = 16; return true;
    case 198: case 216: case 234: *bw = 10; *bh = 10; *bytes = 16; return true;
    case 199: case 217: case 235: *bw = 12; *bh = 10; *bytes = 16; return true;
    case 200: case 218: case 236: *bw = 12; *bh = 12; *bytes = 16; return true;
    case 240: case 241: *bw = 2; *bh = 1; *bytes = 4; return true;
    }
    return false;
}
static bool xr_tex_layout(const Xm2vTexture *tex, struct xr_lay *L, uint64_t bpr, uint64_t bpi, uint64_t w, uint64_t h, uint64_t d) {
    unsigned bw, bh, bytes;
    if (w && w <= (1u << 20) && h <= (1u << 20) && xr_fmt_block(((const struct xh *)tex)->fmt, &bw, &bh, &bytes) &&
        xr_layout(L, bpr, bpi, h, d, (w + bw - 1) / bw * bytes, ((h ? h : 1) + bh - 1) / bh)) return true;
    return xr_layout(L, bpr, bpi, h, d, 0, 0);
}
bool xm2v_texture_replace_region(const Xm2vTexture *tex, uint64_t x, uint64_t y, uint64_t z, uint64_t w, uint64_t h, uint64_t d,
                                 uint64_t mip, uint64_t slice, const void *bytes, uint64_t bpr, uint64_t bpi) {
    struct xr_lay L;
    if (!tex || !bytes || !xr_tex_layout(tex, &L, bpr, bpi, w, h, d)) return false;
    uint8_t *packed = 0;
    if (!xr_lay_dense(&L)) { packed = malloc((size_t)L.packed + 8); if (!packed) return false; xr_lay_pack(&L, packed, bytes); }
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_texture_replace_region, 0);
    uint64_t a[13] = { XID(tex), x, y, z, w, h, d, mip, slice, bpr, bpi, L.rowlen, L.rows };
    m = xr_bytes(m, a, sizeof a);
    xr_end_raw(m, packed ? packed : bytes, L.packed);
    xr_unlock();
    free(packed);
    return true;
}
bool xm2v_texture_get_bytes(const Xm2vTexture *tex, void *out, uint64_t bpr, uint64_t bpi, uint64_t x, uint64_t y, uint64_t z,
                            uint64_t w, uint64_t h, uint64_t d, uint64_t mip, uint64_t slice) {
    struct xr_lay L;
    if (!tex || !out || !xr_tex_layout(tex, &L, bpr, bpi, w, h, d)) return false;
    bool dense = xr_lay_dense(&L);
    uint64_t n = L.packed, a[13] = { XID(tex), bpr, bpi, x, y, z, w, h, d, mip, slice, L.rowlen, L.rows };
    static unsigned calls; static bool whole;
    if (!(calls++ & 63)) whole = access("/var/tmp/xm2v-read-whole", F_OK) == 0;
    if (whole || n < 16 * XR_PAGE) {
        xr_lock();
        uint8_t *m = xr_begin(OP_xm2v_texture_get_bytes, xr_req()); uint64_t req = xr_cur_req;
        m = xr_bytes(m, a, sizeof a); xr_end(m);
        uint64_t len; uint8_t *p = xr_wait(req, &len);
        bool ok = p && len == 8 + n && p[0];
        if (ok) { if (dense) memcpy(out, p + 8, (size_t)n); else xr_lay_unpack(&L, out, p + 8); }
        free(p); return ok;
    }
    uint8_t *packed = dense ? out : malloc((size_t)n + 8);
    uint64_t pages = (n + XR_PAGE - 1) / XR_PAGE, *have = malloc((size_t)pages * 8);
    if (!packed || !have) { if (!dense) free(packed); free(have); return false; }
    if (!dense) xr_lay_pack(&L, packed, out);
    for (uint64_t i = 0; i < pages; i++) have[i] = xr_hash(packed + i * XR_PAGE, n - i * XR_PAGE < XR_PAGE ? n - i * XR_PAGE : XR_PAGE);
    if (!dense) free(packed);
    xr_lock();
    uint8_t *m = xr_begin(OP_GET_BYTES_CHANGED, xr_req()); uint64_t req = xr_cur_req;
    m = xr_bytes(m, a, sizeof a); xr_end_raw(m, have, pages * 8);
    free(have);
    uint64_t len; uint8_t *p = xr_wait(req, &len);
    bool ok = p && len >= 8 && p[0];
    for (uint8_t *q = p + 8, *end = p + len; ok && q + 16 <= end; ) {
        uint64_t off, l; memcpy(&off, q, 8); memcpy(&l, q + 8, 8); q += 16;
        if (off > n || l > n - off || l > (uint64_t)(end - q)) { ok = false; break; }
        if (dense) memcpy((uint8_t *)out + off, q, (size_t)l); else xr_lay_put(&L, out, off, q, l);
        q += (l + 7) & ~7ull;
    }
    free(p); return ok;
}

/* ---- Phase 1 Remote Extensions (xm2v_remote_ext.h) ---- */

uint64_t xm2v_remote_caps(void) { return xr_server_caps; }
uint32_t xm2v_remote_lane(void) { return xr_lane; }

bool xm2v_remote_surface_publish(Xm2vTexture *tex, uint32_t surface_id, uint32_t plane,
                                 uint64_t gpu_gen, uint32_t width, uint32_t height,
                                 uint64_t pixel_format) {
    if (xr_lane == XM2V_LANE_COMPUTE) return false;
    if (!tex || !surface_id || xr_fd < 0 || xr_dead) return false;
    xr_lock();
    uint8_t *m = xr_begin(OP_SURFACE_PUBLISH, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, surface_id); m = xr_u64(m, plane); m = xr_u64(m, XID(tex));
    m = xr_u64(m, gpu_gen); m = xr_u64(m, width); m = xr_u64(m, height); m = xr_u64(m, pixel_format);
    xr_end(m);
    return xr_wait_u64(req) != 0;
}

Xm2vTexture *xm2v_remote_surface_import(Xm2vDevice *dev, uint32_t surface_id, uint32_t plane,
                                        uint64_t expected_gen, const Xm2vTextureDesc *desc) {
    if (xr_lane == XM2V_LANE_COMPUTE) return NULL;
    if (!dev || !surface_id || !desc || xr_fd < 0 || xr_dead) return NULL;
    xr_lock();
    struct xh *nh = xr_new(K_Xm2vTexture, 0);
    nh->fmt = desc->pixel_format;
    uint8_t *m = xr_begin(OP_SURFACE_IMPORT, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, nh->id); m = xr_u64(m, XID(dev)); m = xr_u64(m, surface_id);
    m = xr_u64(m, plane); m = xr_u64(m, expected_gen);
    m = xr_bytes(m, desc, sizeof *desc);
    xr_end(m);
    if (!xr_wait_u64(req)) { xr_lock(); xr_free(nh); xr_unlock(); return NULL; }
    return (Xm2vTexture *)nh;
}

bool xm2v_remote_surface_unpublish(uint32_t surface_id, uint32_t plane, uint64_t gpu_gen) {
    if (!surface_id || xr_fd < 0 || xr_dead) return false;
    xr_lock();
    uint8_t *m = xr_begin(OP_SURFACE_UNPUBLISH, 0);
    m = xr_u64(m, surface_id); m = xr_u64(m, plane); m = xr_u64(m, gpu_gen);
    xr_end(m);
    xr_unlock();
    return true;
}

bool xm2v_remote_present_texture(Xm2vTexture *tex, uint32_t surface_id, uint32_t width,
                                 uint32_t height, uint64_t pixel_format,
                                 uint64_t frame_seq, uint64_t pts_ns, uint64_t flags) {
    if (xr_lane == XM2V_LANE_COMPUTE) return false;
    if (!tex || xr_fd < 0 || xr_dead) return false;
    xr_lock();
    uint8_t *m = xr_begin(OP_SURFACE_PRESENT, 0);
    m = xr_u64(m, XID(tex)); m = xr_u64(m, surface_id);
    m = xr_u64(m, width); m = xr_u64(m, height); m = xr_u64(m, pixel_format);
    m = xr_u64(m, frame_seq); m = xr_u64(m, pts_ns); m = xr_u64(m, flags);
    xr_end(m);
    xr_flush();
    xr_unlock();
    return true;
}

uint64_t xm2v_remote_shared_event_export(const Xm2vSharedEvent *ev) {
    if (!ev || xr_fd < 0 || xr_dead) return 0;
    xr_lock();
    uint8_t *m = xr_begin(OP_SHARED_EVENT_EXPORT, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, XID(ev)); xr_end(m);
    return xr_wait_u64(req);
}

Xm2vSharedEvent *xm2v_remote_shared_event_import(Xm2vDevice *dev, uint64_t global_ev_id) {
    if (!dev || !global_ev_id || xr_fd < 0 || xr_dead) return NULL;
    xr_lock();
    struct xh *nh = xr_new(K_Xm2vSharedEvent, 0);
    uint8_t *m = xr_begin(OP_SHARED_EVENT_IMPORT, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, nh->id); m = xr_u64(m, XID(dev)); m = xr_u64(m, global_ev_id);
    xr_end(m);
    if (!xr_wait_u64(req)) { xr_lock(); xr_free(nh); xr_unlock(); return NULL; }
    return (Xm2vSharedEvent *)nh;
}

bool xm2v_remote_shared_event_unexport(uint64_t global_ev_id) {
    if (!global_ev_id || xr_fd < 0 || xr_dead) return false;
    xr_lock();
    uint8_t *m = xr_begin(OP_SHARED_EVENT_UNEXPORT, 0);
    m = xr_u64(m, global_ev_id); xr_end(m);
    xr_unlock();
    return true;
}

/* ---- libraries, functions, pipelines ---- */

static Xm2vLibrary *xr_sync_new(struct xh *nh, uint64_t req) {
    if (xr_wait_u64(req)) return (Xm2vLibrary *)nh;
    xr_lock(); xr_free(nh); xr_unlock(); return 0;
}
Xm2vLibrary *xm2v_library_new_with_data(Xm2vDevice *dev, const void *bytes, size_t len) {
    xr_lock();
    struct xh *nh = xr_new(K_Xm2vLibrary, 0);
    uint8_t *m = xr_begin(OP_xm2v_library_new_with_data, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, nh->id); m = xr_u64(m, XID(dev)); xr_end_raw(m, bytes, len);
    return xr_sync_new(nh, req);
}
static Xm2vFunction *xr_function_special(uint64_t variant, Xm2vLibrary *lib, const char *name, const char *special,
                                         const Xm2vConstant *c, uint32_t count, uint64_t options) {
    xr_lock();
    struct xh *nh = xr_new(K_Xm2vFunction, 0);
    xr_flush();
    uint8_t *m = xr_begin(OP_xm2v_library_new_function_with_descriptor, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, nh->id); m = xr_u64(m, XID(lib)); m = xr_u64(m, variant); m = xr_u64(m, options); m = xr_u64(m, count);
    m = xr_str(m, name); m = xr_str(m, special);
    for (uint32_t i = 0; i < count; i++) {
        m = xr_u64(m, c[i].data_type); m = xr_u64(m, c[i].index); m = xr_str(m, c[i].name);
        m = xr_u64(m, c[i].length); m = xr_bytes(m, c[i].bytes, c[i].length);
    }
    xr_end(m);
    return (Xm2vFunction *)xr_sync_new(nh, req);
}
Xm2vFunction *xm2v_library_new_function_specialized(Xm2vLibrary *lib, const char *name, const Xm2vConstant *c, uint32_t n) { return xr_function_special(0, lib, name, 0, c, n, 0); }
Xm2vFunction *xm2v_library_new_function_specialized_zero_rest(Xm2vLibrary *lib, const char *name, const Xm2vConstant *c, uint32_t n) { return xr_function_special(1, lib, name, 0, c, n, 0); }
Xm2vFunction *xm2v_library_new_function_with_descriptor(Xm2vLibrary *lib, const char *name, const char *special, const Xm2vConstant *c, uint32_t n, uint64_t options) {
    return xr_function_special(2, lib, name, special, c, n, options);
}
static uint8_t *xr_ids(uint8_t *m, Xm2vFunction *const *f, uint32_t n) { m = xr_u64(m, f ? n : 0); for (uint32_t i = 0; f && i < n; i++) m = xr_u64(m, XID(f[i])); return m; }
Xm2vComputePipeline *xm2v_compute_pipeline_new_with_linked(Xm2vDevice *dev, Xm2vFunction *fn, Xm2vFunction *const *linked, uint32_t nl,
                                                           Xm2vFunction *const *priv, uint32_t np) {
    xr_lock();
    struct xh *nh = xr_new(K_Xm2vComputePipeline, 0);
    xr_flush();
    uint8_t *m = xr_begin(OP_xm2v_compute_pipeline_new_with_linked, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, nh->id); m = xr_u64(m, XID(dev)); m = xr_u64(m, XID(fn)); m = xr_ids(m, linked, nl); m = xr_ids(m, priv, np); xr_end(m);
    return (Xm2vComputePipeline *)xr_sync_new(nh, req);
}
Xm2vRenderPipeline *xm2v_render_pipeline_new(Xm2vDevice *dev, const Xm2vRenderPipelineDesc *d) {
    xr_lock();
    struct xh *nh = xr_new(K_Xm2vRenderPipeline, 0);
    xr_flush();
    uint8_t *m = xr_begin(OP_xm2v_render_pipeline_new, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, nh->id); m = xr_u64(m, XID(dev)); m = xr_bytes(m, d, sizeof *d);
    m = xr_u64(m, XID(d->vertex_function)); m = xr_u64(m, XID(d->fragment_function));
    m = xr_ids(m, d->vertex_linked_functions, d->vertex_linked_function_count);
    m = xr_ids(m, d->vertex_private_linked_functions, d->vertex_private_linked_function_count);
    m = xr_ids(m, d->fragment_linked_functions, d->fragment_linked_function_count);
    m = xr_ids(m, d->fragment_private_linked_functions, d->fragment_private_linked_function_count);
    uint32_t na = d->vertex_attributes ? d->vertex_attribute_count : 0, nl = d->vertex_layouts ? d->vertex_layout_count : 0;
    m = xr_u64(m, na); if (na) m = xr_bytes(m, d->vertex_attributes, na * sizeof *d->vertex_attributes);
    m = xr_u64(m, nl); if (nl) m = xr_bytes(m, d->vertex_layouts, nl * sizeof *d->vertex_layouts);
    xr_end(m);
    return (Xm2vRenderPipeline *)xr_sync_new(nh, req);
}

/* ---- argument encoders ---- */

static bool xr_arg_set(uint32_t op, const Xm2vArgumentEncoder *enc, uint64_t a, uint64_t b, uint64_t c) {
    struct xh *e = (struct xh *)enc;
    if (!e) return false;
    xr_lock();
    uint8_t *m = xr_begin(op, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, e->id); m = xr_u64(m, a); m = xr_u64(m, b); m = xr_u64(m, c); xr_end(m);
    uint64_t len; uint8_t *d = xr_wait(req, &len);
    bool ok = d && len >= 8 && d[0];
    xr_lock();
    if (ok && xr_tab[XID(e)] == e && e->buf) xr_take_ranges(d + 8, d + len, e->buf);
    xr_unlock();
    free(d); return ok;
}
bool xm2v_argument_encoder_set_argument_buffer(Xm2vArgumentEncoder *enc, Xm2vBuffer *buf, uint64_t offset) {
    if (!enc) return false;
    xr_lock(); ((struct xh *)enc)->buf = (struct xh *)buf; xr_unlock();
    return xr_arg_set(OP_xm2v_argument_encoder_set_argument_buffer, enc, XID(buf), offset, 0);
}
bool xm2v_argument_encoder_set_argument_buffer_array_element(Xm2vArgumentEncoder *enc, Xm2vBuffer *buf, uint64_t start, uint64_t element) {
    if (!enc) return false;
    xr_lock(); ((struct xh *)enc)->buf = (struct xh *)buf; xr_unlock();
    return xr_arg_set(OP_xm2v_argument_encoder_set_argument_buffer_array_element, enc, XID(buf), start, element);
}
bool xm2v_argument_encoder_set_buffer(const Xm2vArgumentEncoder *enc, Xm2vBuffer *buf, uint64_t offset, uint32_t index) { return xr_arg_set(OP_xm2v_argument_encoder_set_buffer, enc, XID(buf), offset, index); }
bool xm2v_argument_encoder_set_texture(const Xm2vArgumentEncoder *enc, Xm2vTexture *t, uint32_t index) { return xr_arg_set(OP_xm2v_argument_encoder_set_texture, enc, XID(t), index, 0); }
bool xm2v_argument_encoder_set_sampler(const Xm2vArgumentEncoder *enc, Xm2vSampler *s, uint32_t index) { return xr_arg_set(OP_xm2v_argument_encoder_set_sampler, enc, XID(s), index, 0); }
bool xm2v_argument_encoder_set_compute_pipeline(const Xm2vArgumentEncoder *enc, Xm2vComputePipeline *p, uint32_t index) { return xr_arg_set(OP_xm2v_argument_encoder_set_compute_pipeline, enc, XID(p), index, 0); }
bool xm2v_argument_encoder_set_render_pipeline(const Xm2vArgumentEncoder *enc, Xm2vRenderPipeline *p, uint32_t index) { return xr_arg_set(OP_xm2v_argument_encoder_set_render_pipeline, enc, XID(p), index, 0); }
void *xm2v_argument_encoder_constant_data(const Xm2vArgumentEncoder *enc, uint32_t index) {
    struct xh *e = (struct xh *)enc;
    if (!e || !e->buf) return 0;
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_argument_encoder_constant_data, xr_req()); uint64_t req = xr_cur_req; m = xr_u64(m, e->id); m = xr_u64(m, index); xr_end(m);
    uint64_t off = xr_wait_u64(req) - 1;
    return off < e->buf->len ? e->buf->mem + off : 0;
}

/* ---- command buffers ---- */

Xm2vCommandBuffer *xm2v_command_buffer_new(Xm2vQueue *q) {
    xr_lock();
    struct xh *cb = xr_new(K_Xm2vCommandBuffer, 0);
    uint8_t *m = xr_begin(OP_xm2v_command_buffer_new, 0); m = xr_u64(m, cb->id); m = xr_u64(m, XID(q)); xr_end(m);
    xr_unlock();
    return (Xm2vCommandBuffer *)cb;
}
void xm2v_command_buffer_release(Xm2vCommandBuffer *cb) {
    if (!cb) return;
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_command_buffer_release, 0); m = xr_u64(m, XID(cb)); xr_end(m);
    xr_free((struct xh *)cb);
    xr_unlock();
}
bool xm2v_command_buffer_commit(Xm2vCommandBuffer *c) {
    struct xh *cb = (struct xh *)c;
    if (!cb) return false;
    xr_lock();
    for (uint32_t i = 0; i < cb->nref; i++) if (cb->ref[i]->kind == K_Xm2vBuffer) xr_sync_buffer(cb->ref[i]);
    uint8_t *m = xr_begin(OP_xm2v_command_buffer_commit, 0); m = xr_u64(m, cb->id); xr_end(m);
    cb->committed = true;
    xr_flush();
    xr_unlock();
    return true;
}
static void xr_took_status_id(uint64_t id, uint64_t serial, uint8_t *d, uint64_t len) {
    if (!d || len < 16) return;
    uint64_t raw_status, el; memcpy(&raw_status, d, 8); memcpy(&el, d + 8, 8);
    uint32_t st = (uint32_t)raw_status;
    bool upgrade_hint = (raw_status & XM2V_CB_HINT_UPGRADE_COMPUTE) != 0;
    xr_lock();
    struct xh *cb = id < xr_ntab ? xr_tab[id] : 0;
    if (cb && cb->kind == K_Xm2vCommandBuffer && cb->serial == serial && el <= len - 16) {
        cb->asked = false;
        if (!cb->final) {
            cb->status = st;
            if (st >= 4) cb->final = true;
            if (el) { free(cb->err); cb->err = malloc((size_t)el + 1); memcpy(cb->err, d + 16, (size_t)el); cb->err[el] = 0; }
        }
        xr_take_ranges(d + 16 + ((el + 7) & ~7ull), d + len, 0);
    }
    xr_unlock();
    if (upgrade_hint && xr_lane == XM2V_LANE_DESKTOP && !xr_lane_explicit) {
        xr_auto_remember_compute_exe();
    }
}
static void xr_lost(struct xh *cb) {
    if (!xr_dead || cb->final || !cb->committed) return;
    cb->final = true; cb->status = 5;
    if (!cb->err) cb->err = strdup("the renderer is gone");
}
static uint8_t *xr_written(uint8_t *m, const struct xh *cb) {
    uint8_t *count = m; uint64_t n = 0; m += 8;
    for (uint32_t i = 0; i < cb->nref && n < 4096; i++)
        if (cb->refw[i] && cb->ref[i]->kind == K_Xm2vBuffer && xr_cpu_visible(cb->ref[i])) { m = xr_u64(m, cb->ref[i]->id); n++; }
    xr_u64(count, n);
    return m;
}
bool xm2v_command_buffer_wait_until_completed(Xm2vCommandBuffer *c, uint64_t timeout_ms) {
    struct xh *cb = (struct xh *)c;
    if (!cb) return false;
    xr_lock();
    xr_lost(cb);
    if (cb->final || !cb->committed) { bool ok = cb->status == 4; xr_unlock(); return ok; }
    xr_flush();
    uint8_t *m = xr_begin(OP_xm2v_command_buffer_wait_until_completed, xr_req()); uint64_t req = xr_cur_req, id = cb->id, serial = cb->serial;
    m = xr_u64(m, cb->id); m = xr_u64(m, timeout_ms);
    xr_end(xr_written(m, cb));
    uint64_t len; uint8_t *d = xr_wait(req, &len);
    xr_took_status_id(id, serial, d, len);
    free(d);
    xr_lock(); xr_lost(cb); bool ok = cb->status == 4; xr_unlock();
    return ok;
}
uint32_t xm2v_command_buffer_status(const Xm2vCommandBuffer *c) {
    struct xh *cb = (struct xh *)c;
    if (!cb) return 5;
    xr_lock();
    xr_lost(cb);
    uint32_t st = cb->committed && cb->status < 2 ? 2 : cb->status;
    if (!cb->final && cb->committed && !cb->asked) {
        cb->asked = true;
        uint8_t *m = xr_begin(OP_xm2v_command_buffer_status, xr_req());
        pthread_mutex_lock(&rp_mu);
        for (struct waiter *w = rp_waiters; w; w = w->next) if (w->req == xr_cur_req) { w->status_of = cb->id; w->status_serial = cb->serial; xr_nwait--; }
        pthread_mutex_unlock(&rp_mu);
        m = xr_u64(m, cb->id); xr_end(xr_written(m, cb));
    }
    xr_unlock();
    return st;
}
static void xr_status_now(struct xh *cb) {
    xr_lock();
    xr_lost(cb);
    if (cb->final || !cb->committed) { xr_unlock(); return; }
    uint8_t *m = xr_begin(OP_xm2v_command_buffer_status, xr_req()); uint64_t req = xr_cur_req, id = cb->id, serial = cb->serial;
    m = xr_u64(m, cb->id); xr_end(xr_written(m, cb));
    uint64_t len; uint8_t *d = xr_wait(req, &len);
    xr_took_status_id(id, serial, d, len);
    free(d);
    xr_lock(); xr_lost(cb); xr_unlock();
}
size_t xm2v_command_buffer_error(const Xm2vCommandBuffer *c, char *out, size_t size) {
    struct xh *cb = (struct xh *)c;
    if (!cb) return 0;
    if (!cb->final) xr_status_now(cb);
    xr_lock();
    size_t n = cb->err ? strlen(cb->err) : 0;
    if (out && size) { size_t k = n < size - 1 ? n : size - 1; if (k) memcpy(out, cb->err, k); out[k] = 0; }
    xr_unlock();
    return n;
}

/* ---- encoders ---- */

static uint8_t *xr_attachment(uint8_t *m, Xm2vCommandBuffer *cb, const Xm2vRenderPassAttachment *a) {
    m = xr_u64(m, XID(a->texture)); m = xr_u64(m, XID(a->resolve_texture));
    xr_ref_texture((struct xh *)cb, (struct xh *)a->texture, true); xr_ref_texture((struct xh *)cb, (struct xh *)a->resolve_texture, true);
    return m;
}
Xm2vRenderEncoder *xm2v_render_encoder_new(Xm2vCommandBuffer *cb, const Xm2vRenderPassDesc *d) {
    static const Xm2vRenderPassAttachment none;
    xr_lock();
    struct xh *nh = xr_new(K_Xm2vRenderEncoder, (struct xh *)cb);
    uint8_t *m = xr_begin(OP_xm2v_render_encoder_new, 0);
    m = xr_u64(m, nh->id); m = xr_u64(m, XID(cb)); m = xr_bytes(m, d, sizeof *d);
    for (int i = 0; i < 8; i++) m = xr_attachment(m, cb, (uint32_t)i < d->color_attachment_count ? &d->color_attachments[i].at : &none);
    m = xr_attachment(m, cb, &d->depth); m = xr_attachment(m, cb, &d->stencil);
    m = xr_u64(m, XID(d->visibility_result_buffer));
    if (d->visibility_result_buffer) xr_ref_buffer((struct xh *)cb, (struct xh *)d->visibility_result_buffer, 1);
    xr_end(m);
    xr_unlock();
    return (Xm2vRenderEncoder *)nh;
}
static bool xr_set_array(uint32_t op, void *enc, const void *items, uint64_t count, size_t each) {
    if (!enc || !items) return false;
    xr_lock();
    uint8_t *m = xr_begin(op, 0); m = xr_u64(m, XID(enc)); m = xr_u64(m, count); xr_end_raw(m, items, count * each);
    xr_unlock();
    return true;
}
bool xm2v_render_encoder_set_viewports(Xm2vRenderEncoder *e, const Xm2vViewport *v, uint64_t n) { return xr_set_array(OP_xm2v_render_encoder_set_viewports, e, v, n, sizeof *v); }
bool xm2v_render_encoder_set_scissor_rects(Xm2vRenderEncoder *e, const Xm2vScissorRect *r, uint64_t n) { return xr_set_array(OP_xm2v_render_encoder_set_scissor_rects, e, r, n, sizeof *r); }
static bool xr_set_bytes(uint32_t op, void *enc, const void *bytes, size_t len, uint32_t index) {
    if (!enc || !bytes) return false;
    xr_lock();
    uint8_t *m = xr_begin(op, 0); m = xr_u64(m, XID(enc)); m = xr_u64(m, index); m = xr_u64(m, len); xr_end_raw(m, bytes, len);
    xr_unlock();
    return true;
}
bool xm2v_compute_encoder_set_bytes(Xm2vComputeEncoder *e, const void *b, size_t n, uint32_t i) { return xr_set_bytes(OP_xm2v_compute_encoder_set_bytes, e, b, n, i); }
bool xm2v_render_encoder_set_vertex_bytes(Xm2vRenderEncoder *e, const void *b, size_t n, uint32_t i) { return xr_set_bytes(OP_xm2v_render_encoder_set_vertex_bytes, e, b, n, i); }
bool xm2v_render_encoder_set_fragment_bytes(Xm2vRenderEncoder *e, const void *b, size_t n, uint32_t i) { return xr_set_bytes(OP_xm2v_render_encoder_set_fragment_bytes, e, b, n, i); }

/* ---- shared events ---- */

bool xm2v_shared_event_wait_until(const Xm2vSharedEvent *ev, uint64_t value, uint64_t timeout_ms) {
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_shared_event_wait_until, xr_req()); uint64_t req = xr_cur_req;
    m = xr_u64(m, XID(ev)); m = xr_u64(m, value); m = xr_u64(m, timeout_ms); xr_end(m);
    return xr_wait_u64(req) != 0;
}
bool xm2v_shared_event_notify(const Xm2vSharedEvent *ev, uint64_t value, Xm2vSharedEventNotifyFn fn, void *ctx) {
    if (!ev || !fn) return false;
    struct notify *n = calloc(1, sizeof *n);
    n->fn = fn; n->ctx = ctx;
    pthread_mutex_lock(&rp_mu); n->token = rp_next_token++; n->next = rp_notifies; rp_notifies = n; uint64_t token = n->token; pthread_cond_signal(&rp_has_work); pthread_mutex_unlock(&rp_mu);
    xr_lock();
    uint8_t *m = xr_begin(OP_xm2v_shared_event_notify, 0); m = xr_u64(m, XID(ev)); m = xr_u64(m, value); m = xr_u64(m, token); xr_end(m);
    xr_flush();
    xr_unlock();
    return true;
}

#include "gen_client.inc"
