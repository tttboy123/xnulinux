// SPDX-License-Identifier: GPL-2.0-or-later
// xm2v-relay (v8 Dual-Lane Plan 1 — Hardened): runs on the ARM64 Linux host (one instance per macOS sandbox).
// Guest-side transport:
//   - Event-driven byte channel (--chan /dev/xnu-chan1 or listen:/tmp/chan.sock) using poll(2):
//     0 syscalls/sec when idle.
//   - Legacy /dev/xnu-hostcall fallback when --chan is not specified.
// Remote GPU-pool dual-lane transport:
//   - Desktop lane (lane=0, always connected): HOST PORT (TCP or QUIC/mTLS) -> Card A (Pool A).
//   - Compute lane (lane=1, fully async TX queue + lazy attach + idle auto-release):
//       * Static:  --compute-host H --compute-port P [--compute-transport tcp|quic ...]
//       * Dynamic: --compute-poold HOST:PORT [--compute-pool compute] [--compute-vram-mb 4096]
//                  [--compute-sandbox ID] [--compute-token TOK] [--compute-idle-sec 30]
//     Desktop run_chan_loop() NEVER blocks on compute socket I/O or lease acquisition.
//     A stall, crash, or disconnect on Compute Card B ONLY closes lane=1 clients and never
//     disrupts desktop clients on Card A.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#include "xnudrm_proto.h"
#include "mux.h"
#include "quic_dl.h"

#define MAX_CLIENTS         1024
#define CLIENT_RX_INIT      (256u << 10)
#define CLIENT_RX_MAX       (256u << 20)
#define COMP_TX_QUEUE_MAX   (64u << 20)
#define MAX_CHAN_FRAME      (64u << 20)
#define CHAN_TX_MAX         (128u << 20)

struct rx_buf {
    uint8_t *data;
    size_t head, tail, cap;
    bool open;
    bool eof;
};

struct ctrl_waiter {
    uint64_t req_id;
    struct xm2v_ctrl_ans ans;
    uint8_t *payload;
    bool done;
    pthread_cond_t cv;
    struct ctrl_waiter *next;
};

struct comp_tx_item {
    uint32_t cid;
    uint32_t mtype;
    size_t len;
    struct comp_tx_item *next;
    uint8_t data[];
};

struct upstream_conn {
    pthread_mutex_t tx_mu;
    uint8_t lane_id;
    bool use_quic;
    xm2v_qconn_t qconn;
    int net_fd;
    _Atomic bool connected;
    _Atomic bool dead;
    uint64_t negotiated_caps;
    _Atomic uint64_t frames_tx;
};

static pthread_mutex_t rx_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t ctrl_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t chan_tx_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t quic_load_mu = PTHREAD_MUTEX_INITIALIZER;

/* Compute lane lifecycle, async TX queue & per-client routing lock (order: comp_mu -> compute_up.tx_mu) */
static pthread_mutex_t comp_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t comp_cv = PTHREAD_COND_INITIALIZER;

static struct rx_buf clients[MAX_CLIENTS];
static struct ctrl_waiter *ctrl_waiters;
static uint64_t ctrl_next_req = 1;

static struct xm2v_quic_api qapi;
static bool qapi_loaded = false;

static struct upstream_conn desktop_up = {
    .tx_mu = PTHREAD_MUTEX_INITIALIZER,
    .lane_id = XM2V_LANE_DESKTOP,
    .net_fd = -1,
};
static struct upstream_conn compute_up = {
    .tx_mu = PTHREAD_MUTEX_INITIALIZER,
    .lane_id = XM2V_LANE_COMPUTE,
    .net_fd = -1,
};

/* Desktop CLI configuration */
static const char *host, *port, *ctrl_sock_path, *chan_path;
static const char *tls_ca, *tls_cert, *tls_key, *tls_sni;
static bool desktop_use_quic = false;
static uint64_t sandbox_id = 1;
static int verbose;
static bool dual_hostcall = false;
#define CHAN_CID_SPLIT 512

/* Compute CLI configuration */
static const char *comp_static_host, *comp_static_port;
static const char *comp_tls_ca, *comp_tls_cert, *comp_tls_key, *comp_tls_sni;
static bool comp_static_quic = false;
static const char *comp_poold_addr;
static const char *comp_pool_tag = "compute";
static const char *comp_token;
static uint64_t comp_vram_mb = 4096;
static uint64_t comp_sandbox_id = 0;
static int comp_idle_sec = 30;
static bool comp_enabled = false;

/* Compute runtime state (guarded by comp_mu) */
static bool comp_connecting = false;
static bool comp_want_attach = false;
static bool comp_want_release = false;
static bool comp_lease_held = false;
static int comp_last_err = 0;
static int comp_release_err = 0;
static uint64_t comp_epoch = 0;
static uint32_t comp_active_clients = 0;
static time_t comp_idle_since = 0;
static uint64_t comp_attaches = 0;
static uint64_t comp_releases = 0;
static uint64_t comp_disconnects = 0;
static char comp_tmp_ca[256], comp_tmp_cert[256], comp_tmp_key[256];

/* Async compute TX FIFO queue (guarded by comp_mu) */
static struct comp_tx_item *comp_tx_head = NULL, *comp_tx_tail = NULL;
static size_t comp_tx_bytes = 0;

/* Per-client lane routing table (guarded by comp_mu) */
static uint8_t client_lane[MAX_CLIENTS];
static bool client_active[MAX_CLIENTS];

/* Event-driven byte-channel state (--chan, guarded by chan_tx_mu) */
static struct rx_buf chan_tx;
static bool chan_tx_closed = false;
static int chan_wake[2] = { -1, -1 };
static volatile sig_atomic_t g_stop = 0;
static volatile sig_atomic_t g_dump_stats = 0;
static _Atomic unsigned long g_chan_reads = 0, g_chan_writes = 0, g_loop_wakeups = 0;

static time_t monotonic_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec;
}

static void wake_chan_loop(void) {
    if (chan_wake[1] >= 0) {
        uint8_t b = 1;
        ssize_t ignored = write(chan_wake[1], &b, 1);
        (void)ignored;
    }
}

static void signal_stop_all(void) {
    g_stop = 1;
    wake_chan_loop();
    pthread_mutex_lock(&comp_mu);
    pthread_cond_broadcast(&comp_cv);
    pthread_mutex_unlock(&comp_mu);
}

static void on_sig(int s) {
    if (s == SIGUSR1) g_dump_stats = 1;
    else {
        g_stop = 1;
        wake_chan_loop();
    }
}

static bool ensure_quic_loaded(void) {
    pthread_mutex_lock(&quic_load_mu);
    if (!qapi_loaded) {
        qapi_loaded = xm2v_quic_load(&qapi, getenv("XM2V_QUIC_LIB"));
    }
    bool ok = qapi_loaded;
    pthread_mutex_unlock(&quic_load_mu);
    return ok;
}

static bool write_all_iov(int fd, struct iovec *iov, int n) {
    for (int i = 0; i < n; i++) {
        const uint8_t *p = iov[i].iov_base;
        size_t left = iov[i].iov_len;
        while (left) {
            ssize_t w = send(fd, p, left, MSG_NOSIGNAL);
            if (w < 0 && errno == EINTR) continue;
            if (w <= 0) return false;
            p += w; left -= (size_t)w;
        }
    }
    return true;
}

static bool read_all(int fd, void *buf, size_t n) {
    uint8_t *p = buf;
    while (n) {
        ssize_t r = recv(fd, p, n, 0);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return false;
        p += r; n -= (size_t)r;
    }
    return true;
}

static bool buf_append_locked(struct rx_buf *b, const uint8_t *p, size_t n, size_t max_cap) {
    if (!n) return true;
    size_t used = b->tail - b->head;
    if (used + n > max_cap) return false;
    if (b->head > 0 && b->tail + n > b->cap) {
        memmove(b->data, b->data + b->head, used);
        b->head = 0;
        b->tail = used;
    }
    if (b->tail + n > b->cap) {
        size_t nc = b->cap ? b->cap * 2 : CLIENT_RX_INIT;
        while (nc < b->tail + n) nc *= 2;
        if (nc > max_cap) nc = max_cap;
        uint8_t *nd = realloc(b->data, nc);
        if (!nd) return false;
        b->data = nd;
        b->cap = nc;
    }
    memcpy(b->data + b->tail, p, n);
    b->tail += n;
    return true;
}

/* Pack lane_id into downstream header so guestd rejects stale frames from the opposite lane */
static void enqueue_chan_tx(uint32_t cid, uint32_t mtype, uint8_t lane_id, const uint8_t *p, size_t n) {
    struct xm2v_mux_hdr mh = {
        .client_id = cid,
        .type_flags = XM2V_MUX_MAKE_TF(mtype, lane_id),
        .len = n
    };
    pthread_mutex_lock(&chan_tx_mu);
    if (chan_tx_closed) {
        pthread_mutex_unlock(&chan_tx_mu);
        return;
    }
    bool ok = buf_append_locked(&chan_tx, (const uint8_t *)&mh, sizeof mh, CHAN_TX_MAX) &&
              (!n || buf_append_locked(&chan_tx, p, n, CHAN_TX_MAX));
    pthread_mutex_unlock(&chan_tx_mu);
    if (ok) wake_chan_loop();
}

static void comp_tx_clear_locked(void) {
    struct comp_tx_item *it = comp_tx_head;
    while (it) {
        struct comp_tx_item *nx = it->next;
        free(it);
        it = nx;
    }
    comp_tx_head = comp_tx_tail = NULL;
    comp_tx_bytes = 0;
}

static bool comp_tx_push_locked(uint32_t cid, uint32_t mtype, const uint8_t *body, size_t len) {
    if (comp_tx_bytes + len > COMP_TX_QUEUE_MAX) return false;
    struct comp_tx_item *it = malloc(sizeof *it + len);
    if (!it) return false;
    it->cid = cid;
    it->mtype = mtype;
    it->len = len;
    it->next = NULL;
    if (len && body) memcpy(it->data, body, len);
    if (comp_tx_tail) comp_tx_tail->next = it;
    else comp_tx_head = it;
    comp_tx_tail = it;
    comp_tx_bytes += len;
    return true;
}

static struct comp_tx_item *comp_tx_pop_locked(void) {
    struct comp_tx_item *it = comp_tx_head;
    if (!it) return NULL;
    comp_tx_head = it->next;
    if (!comp_tx_head) comp_tx_tail = NULL;
    comp_tx_bytes -= it->len;
    it->next = NULL;
    return it;
}

static bool send_mux_frame_lane(struct upstream_conn *up, uint32_t client_id, uint32_t type,
                                const void *p1, size_t n1, const void *p2, size_t n2) {
    pthread_mutex_lock(&up->tx_mu);
    if (!atomic_load(&up->connected) || atomic_load(&up->dead)) {
        pthread_mutex_unlock(&up->tx_mu);
        return false;
    }
    bool ok = false;
    if (up->use_quic) {
        if (up->qconn) {
            int rc = 0;
            if (type == MUX_OPEN && client_id > 0) {
                rc = qapi.open_client_stream(up->qconn, client_id);
            } else if (type == MUX_CLOSE && client_id > 0) {
                rc = qapi.close_client_stream(up->qconn, client_id);
            } else {
                rc = qapi.send_frame(up->qconn, client_id, type, p1, n1, p2, n2, NULL, 0);
            }
            ok = (rc == 0);
        }
    } else if (up->net_fd >= 0) {
        struct xm2v_mux_hdr mh = { .client_id = client_id, .type_flags = type, .len = (uint64_t)(n1 + n2) };
        struct iovec iov[3] = {
            { &mh, sizeof mh },
            { (void *)p1, n1 },
            { (void *)p2, n2 }
        };
        ok = write_all_iov(up->net_fd, iov, 3);
    }
    if (ok) atomic_fetch_add(&up->frames_tx, 1);
    else atomic_store(&up->dead, true);
    pthread_mutex_unlock(&up->tx_mu);
    return ok;
}

static int connect_upstream_worker(struct upstream_conn *up, const char *h, const char *p,
                                   uint64_t sid, bool use_q, const char *ca, const char *cert,
                                   const char *key, const char *sni, int handshake_timeout_sec) {
    struct xr_hello req = {
        .magic = XM2V_MUX_MAGIC,
        .version = 8,
        .caps = XM2V_CAP_MUX | XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT |
                XM2V_CAP_SHARED_EVENT_XPROC | XM2V_CAP_ON_DEMAND_SCREENSHOT |
                XM2V_CAP_NVENC_ZERO_COPY | XM2V_CAP_DUAL_LANE,
        .sandbox_id = sid,
        .max_clients = MAX_CLIENTS,
        .flags = 0,
    };
    struct xr_hello ack;
    memset(&ack, 0, sizeof ack);

    if (use_q) {
        if (!ca || !cert || !key) {
            fprintf(stderr, "xm2v-relay: --transport quic requires --ca, --cert, and --key\n");
            return -EINVAL;
        }
        if (!ensure_quic_loaded()) return -ELIBACC;
        char addrport[256], errbuf[256] = { 0 };
        snprintf(addrport, sizeof addrport, "%s:%s", h, p);
        xm2v_qconn_t qc = qapi.dial(addrport, sni ? sni : h, ca, cert, key,
                                    &req, &ack, sizeof req, errbuf, sizeof errbuf);
        if (!qc) {
            fprintf(stderr, "xm2v-relay: QUIC dial %s (lane=%u) failed: %s\n", addrport, up->lane_id, errbuf);
            return -ECONNREFUSED;
        }
        if (ack.magic != XM2V_MUX_MAGIC || ack.version != 8) {
            qapi.close(qc);
            return -EPROTO;
        }
        pthread_mutex_lock(&up->tx_mu);
        up->use_quic = true;
        up->qconn = qc;
        up->net_fd = -1;
        up->negotiated_caps = ack.caps;
        atomic_store(&up->dead, false);
        atomic_store(&up->connected, true);
        pthread_mutex_unlock(&up->tx_mu);
        return 0;
    }

    struct addrinfo hints = { .ai_socktype = SOCK_STREAM }, *ai = NULL;
    if (getaddrinfo(h, p, &hints, &ai) || !ai) return -EHOSTUNREACH;
    int fd = socket(ai->ai_family, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) { int e = errno; freeaddrinfo(ai); return -e; }
    if (handshake_timeout_sec > 0) {
        struct timeval tv = { .tv_sec = handshake_timeout_sec, .tv_usec = 0 };
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    }
    if (connect(fd, ai->ai_addr, ai->ai_addrlen)) {
        int e = errno; close(fd); freeaddrinfo(ai); return -e;
    }
    freeaddrinfo(ai);
    int one = 1, sz = 8 << 20;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof sz);
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof sz);

    struct iovec iov = { &req, sizeof req };
    if (!write_all_iov(fd, &iov, 1) || !read_all(fd, &ack, sizeof ack) ||
        ack.magic != XM2V_MUX_MAGIC || ack.version != 8) {
        close(fd);
        return -EPROTO;
    }
    if (handshake_timeout_sec > 0) {
        /* Clear handshake timeout for steady-state idle connections; keep bounded send timeout on compute */
        struct timeval tv_zero = { .tv_sec = 0, .tv_usec = 0 };
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv_zero, sizeof tv_zero);
        if (up->lane_id == XM2V_LANE_COMPUTE) {
            struct timeval tv_snd = { .tv_sec = 10, .tv_usec = 0 };
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv_snd, sizeof tv_snd);
        } else {
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv_zero, sizeof tv_zero);
        }
    }
    pthread_mutex_lock(&up->tx_mu);
    up->use_quic = false;
    up->qconn = 0;
    up->net_fd = fd;
    up->negotiated_caps = ack.caps;
    atomic_store(&up->dead, false);
    atomic_store(&up->connected, true);
    pthread_mutex_unlock(&up->tx_mu);
    return 0;
}

static void close_upstream_conn(struct upstream_conn *up) {
    pthread_mutex_lock(&up->tx_mu);
    bool was_quic = up->use_quic;
    xm2v_qconn_t qc = up->qconn;
    int fd = up->net_fd;
    up->qconn = 0;
    up->net_fd = -1;
    atomic_store(&up->connected, false);
    atomic_store(&up->dead, true);
    pthread_mutex_unlock(&up->tx_mu);

    if (was_quic && qc) qapi.close(qc);
    if (fd >= 0) {
        shutdown(fd, SHUT_RDWR);
        close(fd);
    }
}

/* ---- Minimal POSIX HTTP/1.1 client for xm2v-poold lazy compute leases ---- */

static bool parse_host_port(const char *spec, char *ohost, size_t hsz, char *oport, size_t psz) {
    const char *s = spec;
    if (strncmp(s, "http://", 7) == 0) s += 7;
    const char *slash = strchr(s, '/');
    size_t len = slash ? (size_t)(slash - s) : strlen(s);
    if (!len || len >= 256) return false;
    char tmp[256];
    memcpy(tmp, s, len);
    tmp[len] = 0;
    char *colon = strrchr(tmp, ':');
    if (!colon || colon == tmp || !colon[1]) return false;
    *colon = 0;
    snprintf(ohost, hsz, "%.*s", (int)(hsz - 1), tmp);
    snprintf(oport, psz, "%.*s", (int)(psz - 1), colon + 1);
    return true;
}

static bool json_extract_string(const char *json, const char *key, char *out, size_t outsz) {
    char pat[128];
    snprintf(pat, sizeof pat, "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return false;
    p += strlen(pat);
    while (*p == ' ' || *p == '\t' || *p == ':') p++;
    if (*p != '"') return false;
    p++;
    size_t n = 0;
    while (*p && *p != '"' && n + 1 < outsz) {
        if (*p == '\\' && p[1]) {
            p++;
            if (*p == 'n') out[n++] = '\n';
            else if (*p == 'r') out[n++] = '\r';
            else if (*p == 't') out[n++] = '\t';
            else out[n++] = *p;
            p++;
        } else {
            out[n++] = *p++;
        }
    }
    out[n] = 0;
    return (*p == '"');
}

static bool write_text_file(const char *path, const char *data) {
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd < 0) return false;
    size_t len = strlen(data), off = 0;
    while (off < len) {
        ssize_t w = write(fd, data + off, len - off);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) { close(fd); return false; }
        off += (size_t)w;
    }
    close(fd);
    return true;
}

static int http_poold_request(const char *method, const char *path, const char *body,
                              char *resp_body, size_t resp_cap) {
    if (resp_body && resp_cap > 0) resp_body[0] = 0;
    char phost[128], pport[32];
    if (!parse_host_port(comp_poold_addr, phost, sizeof phost, pport, sizeof pport)) return -EINVAL;
    struct addrinfo hints = { .ai_socktype = SOCK_STREAM }, *ai = NULL;
    if (getaddrinfo(phost, pport, &hints, &ai) || !ai) return -EHOSTUNREACH;
    int fd = socket(ai->ai_family, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) { int e = errno; freeaddrinfo(ai); return -e; }
    struct timeval tv = { .tv_sec = 5, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    if (connect(fd, ai->ai_addr, ai->ai_addrlen) < 0) {
        int e = errno; close(fd); freeaddrinfo(ai); return -e;
    }
    freeaddrinfo(ai);

    char req[2048];
    size_t blen = body ? strlen(body) : 0;
    int rlen;
    if (comp_token && comp_token[0]) {
        rlen = snprintf(req, sizeof req,
                        "%s %s HTTP/1.1\r\nHost: %s:%s\r\nAuthorization: Bearer %s\r\n"
                        "Content-Type: application/json\r\nContent-Length: %zu\r\n"
                        "Connection: close\r\n\r\n%s",
                        method, path, phost, pport, comp_token, blen, body ? body : "");
    } else {
        rlen = snprintf(req, sizeof req,
                        "%s %s HTTP/1.1\r\nHost: %s:%s\r\n"
                        "Content-Type: application/json\r\nContent-Length: %zu\r\n"
                        "Connection: close\r\n\r\n%s",
                        method, path, phost, pport, blen, body ? body : "");
    }
    if (rlen <= 0 || (size_t)rlen >= sizeof req) { close(fd); return -EINVAL; }
    struct iovec iov = { req, (size_t)rlen };
    if (!write_all_iov(fd, &iov, 1)) { close(fd); return -EIO; }

    size_t cap = 65536, len = 0;
    char *raw = malloc(cap);
    if (!raw) { close(fd); return -ENOMEM; }
    for (;;) {
        if (len + 4096 >= cap) {
            if (cap >= (1u << 20)) break;
            cap *= 2;
            char *nr = realloc(raw, cap);
            if (!nr) { free(raw); close(fd); return -ENOMEM; }
            raw = nr;
        }
        ssize_t r = recv(fd, raw + len, cap - len - 1, 0);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) break;
        len += (size_t)r;
    }
    raw[len] = 0;
    close(fd);

    int status = -EPROTO;
    if (strncmp(raw, "HTTP/1.", 7) == 0) {
        const char *sp = strchr(raw, ' ');
        if (sp) status = atoi(sp + 1);
    }
    const char *sep = strstr(raw, "\r\n\r\n");
    if (resp_body && resp_cap > 0) {
        if (sep) snprintf(resp_body, resp_cap, "%s", sep + 4);
        else resp_body[0] = 0;
    }
    free(raw);
    return status;
}

static void cleanup_comp_tmp_certs(void) {
    if (comp_tmp_ca[0]) { unlink(comp_tmp_ca); comp_tmp_ca[0] = 0; }
    if (comp_tmp_cert[0]) { unlink(comp_tmp_cert); comp_tmp_cert[0] = 0; }
    if (comp_tmp_key[0]) { unlink(comp_tmp_key); comp_tmp_key[0] = 0; }
}

static int poold_release_compute_lease(uint64_t sid) {
    if (!comp_poold_addr || !comp_poold_addr[0]) return 0;
    char path[128], resp[1024];
    snprintf(path, sizeof path, "/v1/leases/%llu", (unsigned long long)sid);
    int st = http_poold_request("DELETE", path, NULL, resp, sizeof resp);
    if (verbose) fprintf(stderr, "xm2v-relay: poold DELETE %s -> HTTP %d\n", path, st);
    if (st == 200 || st == 204 || st == 404) {
        cleanup_comp_tmp_certs();
        return 0;
    }
    return st < 0 ? st : -EIO;
}

static int poold_acquire_and_connect(uint64_t sid) {
    char req_body[512];
    if (comp_pool_tag && comp_pool_tag[0]) {
        snprintf(req_body, sizeof req_body,
                 "{\"sandbox_id\":%llu,\"vram_quota_mb\":%llu,\"pool\":\"%s\"}",
                 (unsigned long long)sid, (unsigned long long)comp_vram_mb, comp_pool_tag);
    } else {
        snprintf(req_body, sizeof req_body,
                 "{\"sandbox_id\":%llu,\"vram_quota_mb\":%llu}",
                 (unsigned long long)sid, (unsigned long long)comp_vram_mb);
    }
    char *resp = malloc(65536);
    if (!resp) return -ENOMEM;
    resp[0] = 0;
    int st = http_poold_request("POST", "/v1/leases", req_body, resp, 65536);
    if (st == 429) {
        fprintf(stderr, "xm2v-relay: compute pool capacity exhausted (HTTP 429) -- honest reject\n");
        free(resp);
        return -EAGAIN;
    }
    if (st != 200 && st != 201) {
        fprintf(stderr, "xm2v-relay: poold POST /v1/leases failed (HTTP %d): %s\n", st, resp);
        free(resp);
        return st < 0 ? st : -ECONNREFUSED;
    }
    /* Verify returned pool tag matches requested compute pool (defense-in-depth against misrouting) */
    if (comp_pool_tag && comp_pool_tag[0]) {
        char got_pool[64] = "";
        if (!json_extract_string(resp, "pool", got_pool, sizeof got_pool) ||
            strcmp(got_pool, comp_pool_tag) != 0) {
            fprintf(stderr, "xm2v-relay: poold returned pool='%s' != requested '%s' -- rejecting\n",
                    got_pool, comp_pool_tag);
            free(resp);
            poold_release_compute_lease(sid);
            return -EPROTO;
        }
    }
    char ep[256] = "", tr[32] = "tcp", chost[128] = "", cport[32] = "";
    if (!json_extract_string(resp, "endpoint", ep, sizeof ep) ||
        !parse_host_port(ep, chost, sizeof chost, cport, sizeof cport)) {
        fprintf(stderr, "xm2v-relay: invalid poold endpoint in response\n");
        free(resp);
        poold_release_compute_lease(sid);
        return -EPROTO;
    }
    json_extract_string(resp, "transport", tr, sizeof tr);
    bool use_q = (strcmp(tr, "quic") == 0);
    const char *ca_p = NULL, *cert_p = NULL, *key_p = NULL;
    if (use_q) {
        char *ca_pem = malloc(16384), *cert_pem = malloc(16384), *key_pem = malloc(16384);
        if (!ca_pem || !cert_pem || !key_pem ||
            !json_extract_string(resp, "ca_cert_pem", ca_pem, 16384) ||
            !json_extract_string(resp, "client_cert_pem", cert_pem, 16384) ||
            !json_extract_string(resp, "client_key_pem", key_pem, 16384)) {
            free(ca_pem); free(cert_pem); free(key_pem); free(resp);
            poold_release_compute_lease(sid);
            return -EPROTO;
        }
        pid_t pid = getpid();
        snprintf(comp_tmp_ca, sizeof comp_tmp_ca, "/tmp/xm2v-comp-%d-ca.pem", (int)pid);
        snprintf(comp_tmp_cert, sizeof comp_tmp_cert, "/tmp/xm2v-comp-%d-cert.pem", (int)pid);
        snprintf(comp_tmp_key, sizeof comp_tmp_key, "/tmp/xm2v-comp-%d-key.pem", (int)pid);
        bool wok = write_text_file(comp_tmp_ca, ca_pem) &&
                   write_text_file(comp_tmp_cert, cert_pem) &&
                   write_text_file(comp_tmp_key, key_pem);
        free(ca_pem); free(cert_pem); free(key_pem);
        if (!wok) {
            free(resp);
            poold_release_compute_lease(sid);
            return -EIO;
        }
        ca_p = comp_tmp_ca; cert_p = comp_tmp_cert; key_p = comp_tmp_key;
    }
    free(resp);

    int rc = connect_upstream_worker(&compute_up, chost, cport, sid, use_q,
                                     ca_p, cert_p, key_p, comp_tls_sni ? comp_tls_sni : "localhost", 5);
    if (rc < 0) {
        poold_release_compute_lease(sid);
        return rc;
    }
    fprintf(stderr, "xm2v-relay: lazy-attached compute lane -> %s (%s, pool=%s, sid=%llu)\n",
            ep, use_q ? "QUIC/mTLS" : "TCP", comp_pool_tag ? comp_pool_tag : "",
            (unsigned long long)sid);
    return 0;
}

/* ---- Downstream frame dispatch (Desktop Card A & Compute Card B -> Guest) ---- */

static void handle_remote_frame(uint8_t lane_id, uint32_t cid, uint32_t mtype, const uint8_t *tmp, size_t flen) {
    if (lane_id == XM2V_LANE_DESKTOP && mtype == MUX_CTRL && cid == 0) {
        if (flen >= sizeof(struct xm2v_ctrl_ans)) {
            struct xm2v_ctrl_ans ans;
            memcpy(&ans, tmp, sizeof ans);
            uint8_t *copy = NULL;
            if (ans.len && sizeof ans + ans.len <= flen) {
                copy = malloc((size_t)ans.len);
                if (copy) memcpy(copy, tmp + sizeof ans, (size_t)ans.len);
            }
            pthread_mutex_lock(&ctrl_mu);
            for (struct ctrl_waiter *w = ctrl_waiters; w; w = w->next) {
                if (w->req_id == ans.req_id) {
                    w->ans = ans;
                    w->payload = copy;
                    w->done = true;
                    copy = NULL;
                    pthread_cond_signal(&w->cv);
                    break;
                }
            }
            pthread_mutex_unlock(&ctrl_mu);
            free(copy);
        }
        return;
    }

    if (cid == 0 || cid >= MAX_CLIENTS) return;

    if (chan_path && (!dual_hostcall || cid < CHAN_CID_SPLIT)) {
        if (mtype == MUX_DATA || mtype == MUX_CLOSE) {
            if (lane_id == XM2V_LANE_COMPUTE) {
                pthread_mutex_lock(&comp_mu);
                bool matches = client_active[cid] && client_lane[cid] == XM2V_LANE_COMPUTE;
                if (matches && mtype == MUX_CLOSE) {
                    client_active[cid] = false;
                    if (comp_active_clients > 0 && --comp_active_clients == 0) {
                        comp_idle_since = monotonic_sec();
                    }
                }
                pthread_mutex_unlock(&comp_mu);
                if (!matches) return; /* drop stale late frame for a closed/reused slot */
            }
            enqueue_chan_tx(cid, mtype, lane_id, tmp, flen);
        }
    } else if (mtype == MUX_DATA) {
        pthread_mutex_lock(&rx_mu);
        buf_append_locked(&clients[cid], tmp, flen, CLIENT_RX_MAX);
        pthread_mutex_unlock(&rx_mu);
    } else if (mtype == MUX_CLOSE) {
        pthread_mutex_lock(&rx_mu);
        clients[cid].eof = true;
        pthread_mutex_unlock(&rx_mu);
    }
}

/* Snapshot-based frame reader: uses caller's own (use_q, qc, fd) so an exiting old RX thread
 * can NEVER read from a newly established connection on the global upstream_conn struct. */
static bool recv_from_handle(bool use_q, xm2v_qconn_t qc, int fd, uint8_t lane_id,
                             uint8_t **tmp, size_t *tmp_cap,
                             uint32_t *cid, uint32_t *mtype, size_t *flen) {
    if (use_q) {
        if (!qc) return false;
        int rc = qapi.recv_frame(qc, cid, mtype, *tmp, *tmp_cap, flen);
        if (rc == -EMSGSIZE && *flen <= MAX_CHAN_FRAME) {
            uint8_t *nt = realloc(*tmp, *flen);
            if (!nt) return false;
            *tmp = nt; *tmp_cap = *flen;
            rc = qapi.recv_frame(qc, cid, mtype, *tmp, *tmp_cap, flen);
        }
        return rc == 0;
    }
    if (fd < 0) return false;
    struct xm2v_mux_hdr mh;
    if (!read_all(fd, &mh, sizeof mh)) return false;
    if (mh.len > MAX_CHAN_FRAME) {
        fprintf(stderr, "xm2v-relay: oversize mux frame %llu (lane=%u)\n",
                (unsigned long long)mh.len, lane_id);
        return false;
    }
    if (mh.len > *tmp_cap) {
        uint8_t *nt = realloc(*tmp, (size_t)mh.len);
        if (!nt) return false;
        *tmp = nt; *tmp_cap = (size_t)mh.len;
    }
    if (mh.len && !read_all(fd, *tmp, (size_t)mh.len)) return false;
    *cid = mh.client_id;
    *mtype = XM2V_MUX_TYPE(mh.type_flags);
    *flen = (size_t)mh.len;
    return true;
}

static void *desktop_rx_thread(void *unused) {
    (void)unused;
    pthread_mutex_lock(&desktop_up.tx_mu);
    bool use_q = desktop_up.use_quic;
    xm2v_qconn_t qc = desktop_up.qconn;
    int fd = desktop_up.net_fd;
    pthread_mutex_unlock(&desktop_up.tx_mu);

    size_t tmp_cap = 1 << 20;
    uint8_t *tmp = malloc(tmp_cap);
    while (tmp) {
        uint32_t cid = 0, mtype = 0;
        size_t flen = 0;
        if (!recv_from_handle(use_q, qc, fd, XM2V_LANE_DESKTOP, &tmp, &tmp_cap, &cid, &mtype, &flen)) break;
        handle_remote_frame(XM2V_LANE_DESKTOP, cid, mtype, tmp, flen);
    }
    free(tmp);
    pthread_mutex_lock(&desktop_up.tx_mu);
    atomic_store(&desktop_up.dead, true);
    atomic_store(&desktop_up.connected, false);
    pthread_mutex_unlock(&desktop_up.tx_mu);
    pthread_mutex_lock(&rx_mu);
    for (int i = 1; i < MAX_CLIENTS; i++) clients[i].eof = true;
    pthread_mutex_unlock(&rx_mu);
    pthread_mutex_lock(&ctrl_mu);
    for (struct ctrl_waiter *w = ctrl_waiters; w; w = w->next) {
        w->ans.status = -EPIPE;
        w->done = true;
        pthread_cond_signal(&w->cv);
    }
    pthread_mutex_unlock(&ctrl_mu);
    wake_chan_loop();
    return NULL;
}

struct comp_rx_arg {
    uint64_t epoch;
    bool use_quic;
    xm2v_qconn_t qconn;
    int net_fd;
};

static size_t collect_and_clear_compute_clients_locked(uint32_t *out_cids) {
    size_t n = 0;
    for (uint32_t i = 1; i < MAX_CLIENTS; i++) {
        if (client_active[i] && client_lane[i] == XM2V_LANE_COMPUTE) {
            client_active[i] = false;
            out_cids[n++] = i;
        }
    }
    comp_active_clients = 0;
    comp_idle_since = monotonic_sec();
    comp_tx_clear_locked();
    return n;
}

static void *compute_rx_thread(void *varg) {
    struct comp_rx_arg *arg = (struct comp_rx_arg *)varg;
    uint64_t my_epoch = arg->epoch;
    bool use_q = arg->use_quic;
    xm2v_qconn_t qc = arg->qconn;
    int fd = arg->net_fd;
    free(arg);

    size_t tmp_cap = 1 << 20;
    uint8_t *tmp = malloc(tmp_cap);
    while (tmp) {
        uint32_t cid = 0, mtype = 0;
        size_t flen = 0;
        if (!recv_from_handle(use_q, qc, fd, XM2V_LANE_COMPUTE, &tmp, &tmp_cap, &cid, &mtype, &flen)) break;
        handle_remote_frame(XM2V_LANE_COMPUTE, cid, mtype, tmp, flen);
    }
    free(tmp);

    /* Fault isolation: Compute Card B disconnect ONLY closes active lane=1 clients;
     * desktop_up and g_stop are NEVER touched! */
    uint32_t to_close[MAX_CLIENTS];
    size_t n_close = 0;

    pthread_mutex_lock(&comp_mu);
    if (my_epoch == comp_epoch) {
        if (atomic_load(&compute_up.connected)) {
            comp_disconnects++;
            fprintf(stderr, "xm2v-relay: compute lane disconnected (desktop lane unaffected)\n");
        }
        close_upstream_conn(&compute_up);
        n_close = collect_and_clear_compute_clients_locked(to_close);
        if (comp_lease_held) comp_want_release = true;
        pthread_cond_broadcast(&comp_cv);
    }
    pthread_mutex_unlock(&comp_mu);

    for (size_t i = 0; i < n_close; i++) {
        enqueue_chan_tx(to_close[i], MUX_CLOSE, XM2V_LANE_COMPUTE, NULL, 0);
    }
    return NULL;
}

/* Async manager for Compute Card B: lazy attach, non-blocking TX drain, fault cleanup & idle release */
static void *compute_mgr_thread(void *unused) {
    (void)unused;
    while (!g_stop) {
        pthread_mutex_lock(&comp_mu);
        while (!g_stop) {
            bool is_conn = atomic_load(&compute_up.connected) && !atomic_load(&compute_up.dead);
            bool need_tx = is_conn && (comp_tx_head != NULL);
            bool need_attach = comp_want_attach && !is_conn && !comp_connecting;
            bool need_release = comp_want_release && comp_active_clients == 0 && (is_conn || comp_lease_held);
            bool idle_expired = (is_conn || comp_lease_held) &&
                                comp_active_clients == 0 && comp_idle_sec > 0 && comp_idle_since > 0 &&
                                (monotonic_sec() - comp_idle_since) >= comp_idle_sec;
            if (need_tx || need_attach || need_release || idle_expired) break;

            struct timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_nsec += 250000000L;
            if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
            pthread_cond_timedwait(&comp_cv, &comp_mu, &ts);
        }
        if (g_stop) {
            pthread_mutex_unlock(&comp_mu);
            break;
        }

        bool is_conn = atomic_load(&compute_up.connected) && !atomic_load(&compute_up.dead);

        /* 1. Drain async compute TX queue WITHOUT holding comp_mu during socket/QUIC send */
        if (is_conn && comp_tx_head) {
            struct comp_tx_item *it = comp_tx_pop_locked();
            pthread_mutex_unlock(&comp_mu);

            bool ok = send_mux_frame_lane(&compute_up, it->cid, it->mtype,
                                          it->len ? it->data : NULL, it->len, NULL, 0);
            free(it);
            if (!ok) {
                /* Send failure: tear down compute lane cleanly so next client can re-attach! */
                uint32_t to_close[MAX_CLIENTS];
                size_t n_close = 0;
                pthread_mutex_lock(&comp_mu);
                if (atomic_load(&compute_up.connected) || atomic_load(&compute_up.dead)) {
                    comp_epoch++;
                    close_upstream_conn(&compute_up);
                    comp_disconnects++;
                }
                n_close = collect_and_clear_compute_clients_locked(to_close);
                if (comp_lease_held) comp_want_release = true;
                pthread_cond_broadcast(&comp_cv);
                pthread_mutex_unlock(&comp_mu);
                for (size_t i = 0; i < n_close; i++) {
                    enqueue_chan_tx(to_close[i], MUX_CLOSE, XM2V_LANE_COMPUTE, NULL, 0);
                }
            }
            continue;
        }

        /* 2. Lazy attach to Compute Card B (static or xm2v-poold dynamic lease) */
        if (comp_want_attach && !is_conn && !comp_connecting) {
            if (atomic_load(&compute_up.connected) || atomic_load(&compute_up.dead)) {
                comp_epoch++;
                close_upstream_conn(&compute_up);
            }
            comp_connecting = true;
            comp_want_attach = false;
            uint64_t csid = comp_sandbox_id;
            pthread_mutex_unlock(&comp_mu);

            int rc;
            bool acquired_lease = false;
            if (comp_poold_addr && comp_poold_addr[0]) {
                rc = poold_acquire_and_connect(csid);
                if (rc == 0) acquired_lease = true;
            } else {
                rc = connect_upstream_worker(&compute_up, comp_static_host, comp_static_port,
                                             csid, comp_static_quic,
                                             comp_tls_ca, comp_tls_cert, comp_tls_key, comp_tls_sni, 5);
                if (rc == 0) {
                    fprintf(stderr, "xm2v-relay: lazy-attached static compute lane -> %s:%s (%s)\n",
                            comp_static_host, comp_static_port, comp_static_quic ? "QUIC/mTLS" : "TCP");
                }
            }

            uint32_t reject_cids[MAX_CLIENTS];
            size_t n_reject = 0;

            pthread_mutex_lock(&comp_mu);
            comp_connecting = false;
            comp_last_err = rc;
            if (rc == 0) {
                comp_want_attach = false; /* clear any concurrent second-client attach request */
                comp_epoch++;
                comp_attaches++;
                if (acquired_lease) comp_lease_held = true;
                if (comp_active_clients == 0) comp_idle_since = monotonic_sec();

                struct comp_rx_arg *rarg = malloc(sizeof *rarg);
                if (rarg) {
                    pthread_mutex_lock(&compute_up.tx_mu);
                    rarg->epoch = comp_epoch;
                    rarg->use_quic = compute_up.use_quic;
                    rarg->qconn = compute_up.qconn;
                    rarg->net_fd = compute_up.net_fd;
                    pthread_mutex_unlock(&compute_up.tx_mu);
                    pthread_t rxt;
                    pthread_create(&rxt, NULL, compute_rx_thread, rarg);
                    pthread_detach(rxt);
                }
            } else {
                comp_want_attach = false;
                n_reject = collect_and_clear_compute_clients_locked(reject_cids);
            }
            pthread_cond_broadcast(&comp_cv);
            pthread_mutex_unlock(&comp_mu);

            for (size_t i = 0; i < n_reject; i++) {
                enqueue_chan_tx(reject_cids[i], MUX_CLOSE, XM2V_LANE_COMPUTE, NULL, 0);
            }
            continue;
        }

        /* 3. Explicit or idle release of Compute Card B (preserves comp_lease_held on DELETE failure) */
        bool do_release = comp_active_clients == 0 &&
                          (comp_want_release ||
                           ((is_conn || comp_lease_held) &&
                            comp_idle_sec > 0 && comp_idle_since > 0 &&
                            (monotonic_sec() - comp_idle_since) >= comp_idle_sec));
        if (do_release) {
            bool had_conn = atomic_load(&compute_up.connected);
            bool had_lease = comp_lease_held;
            uint64_t csid = comp_sandbox_id;
            if (had_conn) {
                comp_epoch++;
                close_upstream_conn(&compute_up);
                comp_releases++;
            }
            comp_tx_clear_locked();
            pthread_mutex_unlock(&comp_mu);

            int rel_rc = 0;
            if (had_lease) {
                rel_rc = poold_release_compute_lease(csid);
                if (rel_rc == 0) {
                    fprintf(stderr, "xm2v-relay: auto-released idle compute lease (sid=%llu)\n",
                            (unsigned long long)csid);
                } else {
                    fprintf(stderr, "xm2v-relay: WARNING failed to release compute lease sid=%llu (%d), will retry\n",
                            (unsigned long long)csid, rel_rc);
                }
            } else if (had_conn) {
                fprintf(stderr, "xm2v-relay: auto-disconnected idle static compute lane\n");
            }

            pthread_mutex_lock(&comp_mu);
            comp_want_release = false;
            comp_release_err = rel_rc;
            if (had_lease && rel_rc == 0) {
                comp_lease_held = false;
                comp_idle_since = 0;
            } else if (!had_lease) {
                comp_idle_since = 0;
            }
            pthread_cond_broadcast(&comp_cv);
            pthread_mutex_unlock(&comp_mu);
            continue;
        }

        pthread_mutex_unlock(&comp_mu);
    }

    /* Final shutdown cleanup: release any held compute lease */
    pthread_mutex_lock(&comp_mu);
    bool release_on_exit = comp_lease_held;
    uint64_t csid = comp_sandbox_id;
    comp_epoch++;
    close_upstream_conn(&compute_up);
    comp_tx_clear_locked();
    comp_lease_held = false;
    pthread_mutex_unlock(&comp_mu);
    if (release_on_exit) poold_release_compute_lease(csid);
    return NULL;
}

/* ---- Local Unix control proxy (desktop worker ops + relay-local dual-lane ops) ---- */

static int handle_relay_local_ctrl(const struct xm2v_ctrl_hdr *ch, struct xm2v_ctrl_ans *ans,
                                   uint8_t **out_payload) {
    memset(ans, 0, sizeof *ans);
    ans->req_id = ch->req_id;
    *out_payload = NULL;

    if (ch->op == CTRL_PREPARE_COMPUTE) {
        if (!comp_enabled) { ans->status = -ENODEV; return 1; }
        pthread_mutex_lock(&comp_mu);
        if (!atomic_load(&compute_up.connected) || atomic_load(&compute_up.dead)) {
            comp_want_attach = true;
            pthread_cond_broadcast(&comp_cv);
            struct timespec deadline;
            clock_gettime(CLOCK_REALTIME, &deadline);
            deadline.tv_sec += 15;
            while (!g_stop && (!atomic_load(&compute_up.connected) || atomic_load(&compute_up.dead)) &&
                   (comp_want_attach || comp_connecting)) {
                if (pthread_cond_timedwait(&comp_cv, &comp_mu, &deadline) == ETIMEDOUT) break;
            }
        }
        bool ready = atomic_load(&compute_up.connected) && !atomic_load(&compute_up.dead);
        ans->status = ready ? 0 : (comp_last_err < 0 ? comp_last_err : -ETIMEDOUT);
        pthread_mutex_unlock(&comp_mu);
        return 1;
    }

    if (ch->op == CTRL_RELEASE_COMPUTE) {
        if (!comp_enabled) { ans->status = -ENODEV; return 1; }
        pthread_mutex_lock(&comp_mu);
        if (comp_active_clients > 0) {
            ans->status = -EBUSY;
            pthread_mutex_unlock(&comp_mu);
            return 1;
        }
        if (atomic_load(&compute_up.connected) || comp_lease_held) {
            comp_release_err = 0;
            comp_want_release = true;
            pthread_cond_broadcast(&comp_cv);
            struct timespec deadline;
            clock_gettime(CLOCK_REALTIME, &deadline);
            deadline.tv_sec += 10;
            while (!g_stop && comp_want_release) {
                if (pthread_cond_timedwait(&comp_cv, &comp_mu, &deadline) == ETIMEDOUT) break;
            }
        }
        if (comp_release_err < 0) ans->status = comp_release_err;
        else ans->status = (!atomic_load(&compute_up.connected) && !comp_lease_held) ? 0 : -ETIMEDOUT;
        pthread_mutex_unlock(&comp_mu);
        return 1;
    }

    if (ch->op == CTRL_LANE_STATS) {
        struct xm2v_ctrl_lane_stats *st = calloc(1, sizeof *st);
        if (!st) { ans->status = -ENOMEM; return 1; }
        pthread_mutex_lock(&comp_mu);
        st->desktop_connected = (atomic_load(&desktop_up.connected) && !atomic_load(&desktop_up.dead)) ? 1u : 0u;
        st->compute_connected = (atomic_load(&compute_up.connected) && !atomic_load(&compute_up.dead)) ? 1u : 0u;
        st->compute_active_clients = comp_active_clients;
        st->compute_lease_active = comp_lease_held ? 1u : 0u;
        st->compute_attaches = comp_attaches;
        st->compute_releases = comp_releases;
        st->compute_disconnects = comp_disconnects;
        st->desktop_frames = atomic_load(&desktop_up.frames_tx);
        st->compute_frames = atomic_load(&compute_up.frames_tx);
        pthread_mutex_unlock(&comp_mu);
        ans->status = 0;
        ans->len = sizeof *st;
        *out_payload = (uint8_t *)st;
        return 1;
    }

    return 0;
}

static void *ctrl_proxy_thread(void *unused) {
    (void)unused;
    unlink(ctrl_sock_path);
    int ls = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (ls < 0) return NULL;
    struct sockaddr_un sa;
    memset(&sa, 0, sizeof sa);
    sa.sun_family = AF_UNIX;
    snprintf(sa.sun_path, sizeof sa.sun_path, "%.*s", (int)(sizeof sa.sun_path - 1), ctrl_sock_path);
    if (bind(ls, (struct sockaddr *)&sa, sizeof sa) < 0 || listen(ls, 16) < 0) {
        perror("xm2v-relay ctrl bind");
        close(ls);
        return NULL;
    }
    fprintf(stderr, "xm2v-relay: control socket %s\n", ctrl_sock_path);
    for (;;) {
        int cfd = accept(ls, NULL, NULL);
        if (cfd < 0) continue;
        struct xm2v_ctrl_hdr ch;
        if (!read_all(cfd, &ch, sizeof ch) || ch.len > (16u << 20)) { close(cfd); continue; }
        uint8_t *body = ch.len ? malloc((size_t)ch.len) : NULL;
        if (ch.len && (!body || !read_all(cfd, body, (size_t)ch.len))) { free(body); close(cfd); continue; }

        struct xm2v_ctrl_ans local_ans;
        uint8_t *local_payload = NULL;
        if (handle_relay_local_ctrl(&ch, &local_ans, &local_payload)) {
            free(body);
            struct iovec iov[2] = { { &local_ans, sizeof local_ans }, { local_payload, (size_t)local_ans.len } };
            write_all_iov(cfd, iov, local_payload ? 2 : 1);
            free(local_payload);
            close(cfd);
            continue;
        }

        struct ctrl_waiter w;
        memset(&w, 0, sizeof w);
        pthread_cond_init(&w.cv, NULL);
        pthread_mutex_lock(&ctrl_mu);
        uint64_t orig_req = ch.req_id;
        ch.req_id = w.req_id = ctrl_next_req++;
        w.next = ctrl_waiters; ctrl_waiters = &w;
        pthread_mutex_unlock(&ctrl_mu);

        bool sent = send_mux_frame_lane(&desktop_up, 0, MUX_CTRL, &ch, sizeof ch, body, (size_t)ch.len);
        free(body);

        pthread_mutex_lock(&ctrl_mu);
        if (!sent) { w.ans.status = -EPIPE; w.done = true; }
        while (!w.done) pthread_cond_wait(&w.cv, &ctrl_mu);
        for (struct ctrl_waiter **pw = &ctrl_waiters; *pw; pw = &(*pw)->next) {
            if (*pw == &w) { *pw = w.next; break; }
        }
        pthread_mutex_unlock(&ctrl_mu);
        pthread_cond_destroy(&w.cv);

        w.ans.req_id = orig_req;
        struct iovec iov[2] = { { &w.ans, sizeof w.ans }, { w.payload, (size_t)w.ans.len } };
        write_all_iov(cfd, iov, w.payload ? 2 : 1);
        free(w.payload);
        close(cfd);
    }
}

/* ---- Guest upstream mux router: lane=0 -> Desktop Card A; lane=1 -> non-blocking async queue to Card B ---- */

static bool route_guest_frame(uint32_t cid, uint32_t type_flags, const uint8_t *body, size_t len) {
    uint32_t mt = XM2V_MUX_TYPE(type_flags);
    uint8_t lane = (uint8_t)XM2V_MUX_LANE(type_flags);

    if (mt == MUX_OPEN) {
        if (lane == XM2V_LANE_COMPUTE) {
            if (!comp_enabled) {
                enqueue_chan_tx(cid, MUX_CLOSE, XM2V_LANE_COMPUTE, NULL, 0);
                return true;
            }
            pthread_mutex_lock(&comp_mu);
            client_lane[cid] = XM2V_LANE_COMPUTE;
            client_active[cid] = true;
            comp_active_clients++;
            comp_idle_since = 0;
            bool queued = comp_tx_push_locked(cid, MUX_OPEN, NULL, 0);
            if (!queued) {
                client_active[cid] = false;
                if (comp_active_clients > 0 && --comp_active_clients == 0) comp_idle_since = monotonic_sec();
                pthread_mutex_unlock(&comp_mu);
                enqueue_chan_tx(cid, MUX_CLOSE, XM2V_LANE_COMPUTE, NULL, 0);
                return true;
            }
            if (!atomic_load(&compute_up.connected) || atomic_load(&compute_up.dead)) {
                comp_want_attach = true;
            }
            pthread_cond_broadcast(&comp_cv);
            pthread_mutex_unlock(&comp_mu);
            return true;
        }
        pthread_mutex_lock(&comp_mu);
        client_lane[cid] = XM2V_LANE_DESKTOP;
        client_active[cid] = true;
        pthread_mutex_unlock(&comp_mu);
        return send_mux_frame_lane(&desktop_up, cid, MUX_OPEN, NULL, 0, NULL, 0);
    }

    pthread_mutex_lock(&comp_mu);
    uint8_t eff_lane = client_active[cid] ? client_lane[cid] : lane;
    if (eff_lane == XM2V_LANE_COMPUTE) {
        if (mt == MUX_CLOSE) {
            bool was_active = client_active[cid];
            client_active[cid] = false;
            if (was_active && comp_active_clients > 0 && --comp_active_clients == 0) {
                comp_idle_since = monotonic_sec();
            }
            if (was_active && atomic_load(&compute_up.connected) && !atomic_load(&compute_up.dead)) {
                comp_tx_push_locked(cid, MUX_CLOSE, NULL, 0);
                pthread_cond_broadcast(&comp_cv);
            }
            pthread_mutex_unlock(&comp_mu);
            return true;
        }
        if (mt == MUX_DATA) {
            if (!client_active[cid]) {
                pthread_mutex_unlock(&comp_mu);
                return true;
            }
            bool queued = comp_tx_push_locked(cid, MUX_DATA, body, len);
            if (!queued) {
                client_active[cid] = false;
                if (comp_active_clients > 0 && --comp_active_clients == 0) comp_idle_since = monotonic_sec();
                pthread_mutex_unlock(&comp_mu);
                enqueue_chan_tx(cid, MUX_CLOSE, XM2V_LANE_COMPUTE, NULL, 0);
                return true;
            }
            pthread_cond_broadcast(&comp_cv);
            pthread_mutex_unlock(&comp_mu);
            return true;
        }
        pthread_mutex_unlock(&comp_mu);
        return true;
    }

    if (mt == MUX_CLOSE) client_active[cid] = false;
    pthread_mutex_unlock(&comp_mu);
    return send_mux_frame_lane(&desktop_up, cid, mt, body, len, NULL, 0);
}

static int open_chan_endpoint(const char *path) {
    if (strncmp(path, "listen:", 7) == 0) {
        const char *spath = path + 7;
        unlink(spath);
        int ls = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (ls < 0) return -1;
        struct sockaddr_un un;
        memset(&un, 0, sizeof un);
        un.sun_family = AF_UNIX;
        snprintf(un.sun_path, sizeof un.sun_path, "%.*s", (int)(sizeof un.sun_path - 1), spath);
        if (bind(ls, (struct sockaddr *)&un, sizeof un) < 0 || listen(ls, 2) < 0) {
            close(ls);
            return -1;
        }
        fprintf(stderr, "xm2v-relay: listening on simulated channel %s\n", spath);
        int cfd = accept(ls, NULL, NULL);
        close(ls);
        if (cfd < 0) return -1;
        int fl = fcntl(cfd, F_GETFL, 0);
        if (fl >= 0) fcntl(cfd, F_SETFL, fl | O_NONBLOCK);
        return cfd;
    }
    return open(path, O_RDWR | O_NONBLOCK | O_CLOEXEC);
}

/* Event-driven poll(2) loop on /dev/xnu-chan* (0 syscalls/sec when idle!) */
static int run_chan_loop(void) {
    if (pipe2(chan_wake, O_NONBLOCK | O_CLOEXEC) < 0) {
        perror("pipe2");
        signal_stop_all();
        return 1;
    }
    int cfd = open_chan_endpoint(chan_path);
    if (cfd < 0) {
        perror(chan_path);
        close(chan_wake[0]); close(chan_wake[1]);
        chan_wake[0] = chan_wake[1] = -1;
        signal_stop_all();
        return 1;
    }

    bool is_char_chan = (strncmp(chan_path, "listen:", 7) != 0);
    bool chan_open_cids[MAX_CLIENTS];
    memset(chan_open_cids, 0, sizeof chan_open_cids);
    fprintf(stderr, "xm2v-relay: serving v8 dual-lane chan=%s (%s), sandbox %llu -> desktop=%s:%s compute=%s (caps=0x%llx)\n",
            chan_path, desktop_use_quic ? "QUIC/mTLS" : "TCP", (unsigned long long)sandbox_id,
            host, port,
            comp_poold_addr ? comp_poold_addr : (comp_static_host ? comp_static_host : "(disabled)"),
            (unsigned long long)desktop_up.negotiated_caps);
    fflush(stderr);

    uint8_t hdr_buf[sizeof(struct xm2v_mux_hdr)];
    size_t hdr_have = 0;
    struct xm2v_mux_hdr cur_mh = { 0 };
    bool have_mh = false;
    uint8_t *rx_body = NULL;
    size_t rx_have = 0, rx_cap = 0;
    uint8_t io_tmp[65536];

    while (!g_stop && !atomic_load(&desktop_up.dead)) {
        if (g_dump_stats) {
            g_dump_stats = 0;
            fprintf(stderr, "xm2v-relay: stats chan_reads=%lu chan_writes=%lu wakeups=%lu desktop_tx=%llu compute_tx=%llu\n",
                    atomic_load(&g_chan_reads), atomic_load(&g_chan_writes), atomic_load(&g_loop_wakeups),
                    (unsigned long long)atomic_load(&desktop_up.frames_tx),
                    (unsigned long long)atomic_load(&compute_up.frames_tx));
            fflush(stderr);
        }

        pthread_mutex_lock(&chan_tx_mu);
        bool have_tx = (chan_tx.tail > chan_tx.head);
        pthread_mutex_unlock(&chan_tx_mu);

        struct pollfd pfds[2] = {
            { .fd = cfd, .events = POLLIN | (have_tx ? POLLOUT : 0) },
            { .fd = chan_wake[0], .events = POLLIN },
        };
        int rc = poll(pfds, 2, -1);
        if (rc < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }
        atomic_fetch_add(&g_loop_wakeups, 1);
        if (pfds[1].revents & POLLIN) {
            uint8_t drain[64];
            while (read(chan_wake[0], drain, sizeof drain) > 0) ;
        }

        bool need_reopen = false;
        if (pfds[0].revents & POLLIN) {
            ssize_t r = read(cfd, io_tmp, sizeof io_tmp);
            atomic_fetch_add(&g_chan_reads, 1);
            if (r == 0) {
                if (is_char_chan) need_reopen = true;
                else break;
            }
            if (r < 0) {
                if (errno != EAGAIN && errno != EINTR) { perror("chan read"); break; }
            } else {
                const uint8_t *p = io_tmp;
                size_t left = (size_t)r;
                while (left > 0) {
                    if (!have_mh) {
                        size_t need = sizeof hdr_buf - hdr_have;
                        size_t take = left < need ? left : need;
                        memcpy(hdr_buf + hdr_have, p, take);
                        hdr_have += take; p += take; left -= take;
                        if (hdr_have < sizeof hdr_buf) continue;
                        memcpy(&cur_mh, hdr_buf, sizeof cur_mh);
                        hdr_have = 0;
                        if (cur_mh.len > MAX_CHAN_FRAME) { g_stop = 1; break; }
                        if (cur_mh.len > rx_cap) {
                            uint8_t *nb = realloc(rx_body, (size_t)cur_mh.len);
                            if (!nb) { g_stop = 1; break; }
                            rx_body = nb; rx_cap = (size_t)cur_mh.len;
                        }
                        rx_have = 0;
                        have_mh = true;
                    }
                    if (cur_mh.len > rx_have) {
                        size_t need = (size_t)cur_mh.len - rx_have;
                        size_t take = left < need ? left : need;
                        memcpy(rx_body + rx_have, p, take);
                        rx_have += take; p += take; left -= take;
                        if (rx_have < cur_mh.len) continue;
                    }
                    uint32_t mt = XM2V_MUX_TYPE(cur_mh.type_flags);
                    uint32_t chan_cid_lim = dual_hostcall ? CHAN_CID_SPLIT : MAX_CLIENTS;
                    if (cur_mh.client_id > 0 && cur_mh.client_id < chan_cid_lim) {
                        if (mt == MUX_OPEN) chan_open_cids[cur_mh.client_id] = true;
                        else if (mt == MUX_CLOSE) chan_open_cids[cur_mh.client_id] = false;
                        if (!route_guest_frame(cur_mh.client_id, cur_mh.type_flags, rx_body, (size_t)cur_mh.len)) {
                            g_stop = 1;
                            break;
                        }
                    }
                    have_mh = false;
                    rx_have = 0;
                }
            }
        }

        if (!need_reopen && (pfds[0].revents & POLLOUT)) {
            pthread_mutex_lock(&chan_tx_mu);
            size_t avail = chan_tx.tail - chan_tx.head;
            if (avail > 0) {
                size_t chunk = avail > 65536 ? 65536 : avail;
                ssize_t w = write(cfd, chan_tx.data + chan_tx.head, chunk);
                atomic_fetch_add(&g_chan_writes, 1);
                if (w > 0) {
                    chan_tx.head += (size_t)w;
                    if (chan_tx.head == chan_tx.tail) chan_tx.head = chan_tx.tail = 0;
                } else if (w < 0 && errno != EAGAIN && errno != EINTR) {
                    pthread_mutex_unlock(&chan_tx_mu);
                    if (is_char_chan && (errno == EPIPE || errno == EIO)) {
                        need_reopen = true;
                    } else {
                        perror("chan write");
                        break;
                    }
                }
            }
            if (!need_reopen) pthread_mutex_unlock(&chan_tx_mu);
        }

        if (!need_reopen && (pfds[0].revents & (POLLERR | POLLHUP))) {
            if (!(pfds[0].revents & POLLIN)) {
                if (is_char_chan) need_reopen = true;
                else break;
            }
        }

        if (need_reopen) {
            for (uint32_t cid = 1; cid < MAX_CLIENTS; cid++) {
                if (chan_open_cids[cid]) {
                    chan_open_cids[cid] = false;
                    (void)route_guest_frame(cid, MUX_CLOSE, NULL, 0);
                }
            }
            pthread_mutex_lock(&chan_tx_mu);
            chan_tx.head = chan_tx.tail = 0;
            pthread_mutex_unlock(&chan_tx_mu);
            hdr_have = 0; have_mh = false; rx_have = 0;
            close(cfd);
            usleep(50000);
            cfd = open_chan_endpoint(chan_path);
            if (cfd < 0) { perror(chan_path); break; }
            fprintf(stderr, "xm2v-relay: guest channel reset, reopened %s\n", chan_path);
            fflush(stderr);
            continue;
        }
    }

    pthread_mutex_lock(&chan_tx_mu);
    chan_tx_closed = true;
    pthread_mutex_unlock(&chan_tx_mu);

    signal_stop_all();
    fprintf(stderr, "xm2v-relay: chan exit chan_reads=%lu chan_writes=%lu\n",
            atomic_load(&g_chan_reads), atomic_load(&g_chan_writes));
    free(rx_body);
    close(cfd);
    if (strncmp(chan_path, "listen:", 7) == 0) unlink(chan_path + 7);
    close(chan_wake[0]); close(chan_wake[1]);
    chan_wake[0] = chan_wake[1] = -1;
    if (!dual_hostcall) {
        close_upstream_conn(&desktop_up);
    }
    return 0;
}

static void *chan_loop_thread(void *unused) { (void)unused; run_chan_loop(); return NULL; }

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s HOST PORT [--sandbox ID] [--ctrl SOCK] [--chan PATH] "
                        "[--transport tcp|quic] [--ca CA --cert CERT --key KEY] [--sni SNI] "
                        "[--compute-host H --compute-port P] [--compute-poold HOST:PORT] "
                        "[--compute-pool POOL] [--compute-vram-mb MB] [--compute-sandbox ID] "
                        "[--compute-token TOK] [--compute-idle-sec SEC] [-v]\n", argv[0]);
        return 2;
    }
    host = argv[1]; port = argv[2];
    ctrl_sock_path = getenv("XM2V_CTRL_SOCK");
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "-v") == 0) verbose = 1;
        else if (strcmp(argv[i], "--sandbox") == 0 && i + 1 < argc) sandbox_id = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--ctrl") == 0 && i + 1 < argc) ctrl_sock_path = argv[++i];
        else if (strcmp(argv[i], "--chan") == 0 && i + 1 < argc) chan_path = argv[++i];
        else if (strcmp(argv[i], "--hostcall") == 0) dual_hostcall = true;
        else if (strcmp(argv[i], "--transport") == 0 && i + 1 < argc) desktop_use_quic = (strcmp(argv[++i], "quic") == 0);
        else if (strcmp(argv[i], "--ca") == 0 && i + 1 < argc) tls_ca = argv[++i];
        else if (strcmp(argv[i], "--cert") == 0 && i + 1 < argc) tls_cert = argv[++i];
        else if (strcmp(argv[i], "--key") == 0 && i + 1 < argc) tls_key = argv[++i];
        else if (strcmp(argv[i], "--sni") == 0 && i + 1 < argc) tls_sni = argv[++i];
        else if (strcmp(argv[i], "--compute-host") == 0 && i + 1 < argc) comp_static_host = argv[++i];
        else if (strcmp(argv[i], "--compute-port") == 0 && i + 1 < argc) comp_static_port = argv[++i];
        else if (strcmp(argv[i], "--compute-transport") == 0 && i + 1 < argc) comp_static_quic = (strcmp(argv[++i], "quic") == 0);
        else if (strcmp(argv[i], "--compute-ca") == 0 && i + 1 < argc) comp_tls_ca = argv[++i];
        else if (strcmp(argv[i], "--compute-cert") == 0 && i + 1 < argc) comp_tls_cert = argv[++i];
        else if (strcmp(argv[i], "--compute-key") == 0 && i + 1 < argc) comp_tls_key = argv[++i];
        else if (strcmp(argv[i], "--compute-sni") == 0 && i + 1 < argc) comp_tls_sni = argv[++i];
        else if (strcmp(argv[i], "--compute-poold") == 0 && i + 1 < argc) comp_poold_addr = argv[++i];
        else if (strcmp(argv[i], "--compute-pool") == 0 && i + 1 < argc) comp_pool_tag = argv[++i];
        else if (strcmp(argv[i], "--compute-vram-mb") == 0 && i + 1 < argc) comp_vram_mb = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--compute-sandbox") == 0 && i + 1 < argc) comp_sandbox_id = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--compute-token") == 0 && i + 1 < argc) comp_token = argv[++i];
        else if (strcmp(argv[i], "--compute-idle-sec") == 0 && i + 1 < argc) comp_idle_sec = atoi(argv[++i]);
    }
    if (!comp_sandbox_id) comp_sandbox_id = sandbox_id + 1000000ull;
    comp_enabled = (comp_poold_addr && comp_poold_addr[0]) ||
                   (comp_static_host && comp_static_host[0] && comp_static_port && comp_static_port[0]);

    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sig;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGUSR1, &sa, NULL);

    int rc = connect_upstream_worker(&desktop_up, host, port, sandbox_id, desktop_use_quic,
                                     tls_ca, tls_cert, tls_key, tls_sni, 10);
    if (rc < 0) {
        fprintf(stderr, "xm2v-relay: desktop worker %s:%s: %s\n", host, port, strerror(-rc));
        return 1;
    }

    pthread_t rxt;
    pthread_create(&rxt, NULL, desktop_rx_thread, NULL);
    pthread_detach(rxt);

    pthread_t cmgr = 0;
    bool cmgr_started = false;
    if (comp_enabled) {
        pthread_create(&cmgr, NULL, compute_mgr_thread, NULL);
        cmgr_started = true;
    }

    if (ctrl_sock_path && ctrl_sock_path[0]) {
        pthread_t ct;
        pthread_create(&ct, NULL, ctrl_proxy_thread, NULL);
        pthread_detach(ct);
    }

    int exit_rc = 0;
    if (chan_path && chan_path[0] && !dual_hostcall) {
        exit_rc = run_chan_loop();
        if (cmgr_started) pthread_join(cmgr, NULL);
        pthread_mutex_lock(&chan_tx_mu);
        free(chan_tx.data);
        chan_tx.data = NULL;
        chan_tx.head = chan_tx.tail = chan_tx.cap = 0;
        pthread_mutex_unlock(&chan_tx_mu);
        return exit_rc;
    }
    if (chan_path && chan_path[0] && dual_hostcall) {
        pthread_t chant;
        pthread_create(&chant, NULL, chan_loop_thread, NULL);
        pthread_detach(chant);
    }

    /* Legacy /dev/xnu-hostcall loop (desktop lane only) */
    int hc = open("/dev/xnu-hostcall", O_RDWR | O_CLOEXEC);
    if (hc < 0) {
        perror("/dev/xnu-hostcall");
        signal_stop_all();
        if (cmgr_started) pthread_join(cmgr, NULL);
        close_upstream_conn(&desktop_up);
        return 1;
    }
    size_t cap = 8 + XNUDRM_MAX_MSG + sizeof(struct xnudrm_hdr);
    uint8_t *msg = malloc(cap), *rep = malloc(cap);
    fprintf(stderr, "xm2v-relay: serving v8 hostcall (%s), sandbox %llu -> %s:%s (caps=0x%llx)\n",
            desktop_use_quic ? "QUIC/mTLS" : "TCP", (unsigned long long)sandbox_id, host, port,
            (unsigned long long)desktop_up.negotiated_caps);
    fflush(stderr);

    unsigned long calls = 0, sent = 0, got = 0, empty = 0;
    while (!g_stop && !atomic_load(&desktop_up.dead)) {
        if (g_dump_stats) {
            g_dump_stats = 0;
            fprintf(stderr, "xm2v-relay: hostcall_stats calls=%lu sent=%lu got=%lu empty=%lu chan_reads=%lu chan_writes=%lu\n",
                    calls, sent, got, empty, atomic_load(&g_chan_reads), atomic_load(&g_chan_writes));
            fflush(stderr);
        }
        ssize_t n = read(hc, msg, cap);
        if (n < 0) {
            if (errno == EINTR) { if (g_stop) break; continue; }
            if (errno == EAGAIN) continue;
            perror("read");
            break;
        }
        struct xnudrm_hdr *h = (void *)(msg + 8), *rh = (void *)(rep + 8);
        uint8_t *payload = (uint8_t *)(h + 1), *rpayload = (uint8_t *)(rh + 1);
        uint32_t rlen = 0; int st = 0;
        memcpy(rep, msg, 8);
        if ((size_t)n < 8 + sizeof *h || h->magic != XNUDRM_MAGIC || h->payload_len > (size_t)n - 8 - sizeof *h) {
            *rh = (struct xnudrm_hdr){ .magic = XNUDRM_MAGIC, .status = -EINVAL };
            if (write(hc, rep, 8 + sizeof *rh) < 0) perror("write");
            continue;
        }
        *rh = *h; rh->payload_len = 0;
        uint32_t cid = h->client;

        switch (h->op) {
        case XNUDRM_OPEN: {
            if (h->arg0 != XNUDRM_VERSION) { st = -EPROTO; break; }
            pthread_mutex_lock(&rx_mu);
            uint32_t c;
            uint32_t c_start = (chan_path && dual_hostcall) ? CHAN_CID_SPLIT : 1;
            for (c = c_start; c < MAX_CLIENTS && clients[c].open; c++) ;
            if (c == MAX_CLIENTS) {
                st = -EMFILE;
                pthread_mutex_unlock(&rx_mu);
                break;
            }
            clients[c].open = true;
            clients[c].eof = false;
            clients[c].head = clients[c].tail = 0;
            pthread_mutex_unlock(&rx_mu);

            if (!send_mux_frame_lane(&desktop_up, c, MUX_OPEN, NULL, 0, NULL, 0)) {
                pthread_mutex_lock(&rx_mu);
                clients[c].open = false;
                pthread_mutex_unlock(&rx_mu);
                st = -EPIPE;
                break;
            }
            rh->client = c;
            break;
        }
        case XNUDRM_CLOSE: {
            if (!cid || cid >= MAX_CLIENTS) { st = -EBADF; break; }
            pthread_mutex_lock(&rx_mu);
            bool was_open = clients[cid].open;
            clients[cid].open = false;
            clients[cid].eof = false;
            free(clients[cid].data);
            clients[cid].data = NULL;
            clients[cid].head = clients[cid].tail = clients[cid].cap = 0;
            pthread_mutex_unlock(&rx_mu);
            if (!was_open) { st = -EBADF; break; }
            send_mux_frame_lane(&desktop_up, cid, MUX_CLOSE, NULL, 0, NULL, 0);
            break;
        }
        case XNUDRM_IOCTL: {
            if (!cid || cid >= MAX_CLIENTS) { st = -EBADF; break; }
            if (h->arg0 == 1) {
                pthread_mutex_lock(&rx_mu);
                bool ok = clients[cid].open;
                pthread_mutex_unlock(&rx_mu);
                if (!ok) { st = -EBADF; break; }
                if (!send_mux_frame_lane(&desktop_up, cid, MUX_DATA, payload, h->payload_len, NULL, 0)) st = -EPIPE;
                else sent += h->payload_len;
            } else if (h->arg0 == 2) {
                size_t max = h->arg1 < XNUDRM_MAX_MSG - 4096 ? h->arg1 : XNUDRM_MAX_MSG - 4096;
                pthread_mutex_lock(&rx_mu);
                if (!clients[cid].open) {
                    st = -EBADF;
                } else {
                    size_t avail = clients[cid].tail - clients[cid].head;
                    if (avail > 0) {
                        size_t k = avail < max ? avail : max;
                        memcpy(rpayload, clients[cid].data + clients[cid].head, k);
                        clients[cid].head += k;
                        if (clients[cid].head == clients[cid].tail) clients[cid].head = clients[cid].tail = 0;
                        rlen = (uint32_t)k;
                        got += k;
                    } else if (clients[cid].eof || atomic_load(&desktop_up.dead)) {
                        st = -EPIPE;
                    } else {
                        empty++;
                    }
                }
                pthread_mutex_unlock(&rx_mu);
            } else {
                st = -ENOSYS;
            }
            break;
        }
        default:
            st = -ENOSYS;
        }

        rh->status = st; rh->payload_len = rlen;
        if (write(hc, rep, 8 + sizeof *rh + rlen) < 0 && errno != ESTALE) perror("write");
        if (verbose && !(++calls % 100000)) {
            fprintf(stderr, "%lu calls, %lu bytes sent, %lu received, %lu empty\n", calls, sent, got, empty);
        }
    }
    signal_stop_all();
    if (cmgr_started) pthread_join(cmgr, NULL);
    free(msg); free(rep);
    close(hc);
    close_upstream_conn(&desktop_up);
    return 0;
}
