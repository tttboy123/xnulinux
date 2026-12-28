// SPDX-License-Identifier: GPL-2.0-or-later
// xm2v-relay (v8 Phase 2): runs on the ARM64 Linux host (one instance per macOS sandbox).
// Guest-side transport:
//   - Event-driven byte channel (--chan /dev/xnu-chan1 or listen:/tmp/chan.sock) using poll(2):
//     0 syscalls/sec when idle (eliminates 5,000/sec /dev/xnu-hostcall polling storm).
//   - Legacy /dev/xnu-hostcall fallback when --chan is not specified.
// Remote GPU-pool transport:
//   - --transport quic (default when --ca/--cert/--key provided, or explicit): RFC 9000 QUIC +
//     TLS 1.3 mTLS via libxm2v_quic.so with Stream 0 Control + per-client bidirectional streams.
//   - --transport tcp (default): persistent TCP mux connection.
//
// usage: xm2v-relay HOST PORT [--sandbox ID] [--ctrl SOCK] [--chan PATH]
//                   [--transport tcp|quic] [--ca CA] [--cert CERT] [--key KEY] [--sni SNI] [-v]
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

#define MAX_CLIENTS    1024
#define CLIENT_RX_INIT (256u << 10)
#define CLIENT_RX_MAX  (256u << 20)
#define MAX_CHAN_FRAME (64u << 20)
#define CHAN_TX_MAX    (128u << 20)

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

static pthread_mutex_t tx_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t rx_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t ctrl_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t chan_tx_mu = PTHREAD_MUTEX_INITIALIZER;

static struct rx_buf clients[MAX_CLIENTS];
static struct ctrl_waiter *ctrl_waiters;
static uint64_t ctrl_next_req = 1;

/* Transport state (TCP or QUIC) */
static bool use_quic = false;
static struct xm2v_quic_api qapi;
static xm2v_qconn_t qconn = 0;
static int net_fd = -1;
static bool net_dead = false;

static const char *host, *port, *ctrl_sock_path, *chan_path;
static const char *tls_ca, *tls_cert, *tls_key, *tls_sni;
static uint64_t sandbox_id = 1;
static uint64_t negotiated_caps = 0;
static int verbose;
static bool dual_hostcall = false;
#define CHAN_CID_SPLIT 512

/* Event-driven byte-channel state (--chan) */
static struct rx_buf chan_tx;
static int chan_wake[2] = { -1, -1 };
static volatile sig_atomic_t g_stop = 0;
static volatile sig_atomic_t g_dump_stats = 0;
static _Atomic unsigned long g_chan_reads = 0, g_chan_writes = 0, g_loop_wakeups = 0;

static void on_sig(int s) {
    if (s == SIGUSR1) g_dump_stats = 1;
    else {
        g_stop = 1;
        if (chan_wake[1] >= 0) {
            uint8_t b = 1;
            ssize_t ignored = write(chan_wake[1], &b, 1);
            (void)ignored;
        }
    }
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

static bool send_mux_frame(uint32_t client_id, uint32_t type, const void *p1, size_t n1, const void *p2, size_t n2) {
    if (use_quic) {
        if (!qconn) return false;
        int rc = 0;
        if (type == MUX_OPEN && client_id > 0) {
            rc = qapi.open_client_stream(qconn, client_id);
        } else if (type == MUX_CLOSE && client_id > 0) {
            rc = qapi.close_client_stream(qconn, client_id);
        } else {
            rc = qapi.send_frame(qconn, client_id, type, p1, n1, p2, n2, NULL, 0);
        }
        return rc == 0;
    }

    struct xm2v_mux_hdr mh = { .client_id = client_id, .type_flags = type, .len = (uint64_t)(n1 + n2) };
    struct iovec iov[3] = {
        { &mh, sizeof mh },
        { (void *)p1, n1 },
        { (void *)p2, n2 }
    };
    pthread_mutex_lock(&tx_mu);
    bool ok = (net_fd >= 0 && !net_dead) && write_all_iov(net_fd, iov, 3);
    if (!ok) net_dead = true;
    pthread_mutex_unlock(&tx_mu);
    return ok;
}

static int connect_sandbox_worker(void) {
    struct xr_hello req = {
        .magic = XM2V_MUX_MAGIC,
        .version = 8,
        .caps = XM2V_CAP_MUX | XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT |
                XM2V_CAP_SHARED_EVENT_XPROC | XM2V_CAP_ON_DEMAND_SCREENSHOT | XM2V_CAP_NVENC_ZERO_COPY,
        .sandbox_id = sandbox_id,
        .max_clients = MAX_CLIENTS,
        .flags = 0,
    };
    struct xr_hello ack;
    memset(&ack, 0, sizeof ack);

    if (use_quic) {
        if (!tls_ca || !tls_cert || !tls_key) {
            fprintf(stderr, "xm2v-relay: --transport quic requires --ca, --cert, and --key\n");
            return -EINVAL;
        }
        if (!xm2v_quic_load(&qapi, getenv("XM2V_QUIC_LIB"))) return -ELIBACC;
        char addrport[256], errbuf[256] = { 0 };
        snprintf(addrport, sizeof addrport, "%s:%s", host, port);
        qconn = qapi.dial(addrport, tls_sni ? tls_sni : host, tls_ca, tls_cert, tls_key,
                          &req, &ack, sizeof req, errbuf, sizeof errbuf);
        if (!qconn) {
            fprintf(stderr, "xm2v-relay: QUIC dial %s failed: %s\n", addrport, errbuf);
            return -ECONNREFUSED;
        }
        if (ack.magic != XM2V_MUX_MAGIC || ack.version != 8) {
            qapi.close(qconn); qconn = 0;
            return -EPROTO;
        }
        negotiated_caps = ack.caps;
        return 0;
    }

    struct addrinfo hints = { .ai_socktype = SOCK_STREAM }, *ai = NULL;
    if (getaddrinfo(host, port, &hints, &ai) || !ai) return -EHOSTUNREACH;
    int fd = socket(ai->ai_family, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) { int e = errno; freeaddrinfo(ai); return -e; }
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
    negotiated_caps = ack.caps;
    return fd;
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

static void enqueue_chan_tx(uint32_t cid, uint32_t mtype, const uint8_t *p, size_t n) {
    struct xm2v_mux_hdr mh = { .client_id = cid, .type_flags = mtype, .len = n };
    pthread_mutex_lock(&chan_tx_mu);
    bool ok = buf_append_locked(&chan_tx, (const uint8_t *)&mh, sizeof mh, CHAN_TX_MAX) &&
              (!n || buf_append_locked(&chan_tx, p, n, CHAN_TX_MAX));
    pthread_mutex_unlock(&chan_tx_mu);
    if (ok && chan_wake[1] >= 0) {
        uint8_t b = 1;
        ssize_t ignored = write(chan_wake[1], &b, 1);
        (void)ignored;
    }
}

static void handle_remote_frame(uint32_t cid, uint32_t mtype, const uint8_t *tmp, size_t flen) {
    if (mtype == MUX_CTRL && cid == 0) {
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
    } else if (chan_path && (!dual_hostcall || cid < CHAN_CID_SPLIT)) {
        if ((mtype == MUX_DATA || mtype == MUX_CLOSE) && cid > 0 && cid < MAX_CLIENTS) {
            enqueue_chan_tx(cid, mtype, tmp, flen);
        }
    } else if (mtype == MUX_DATA && cid > 0 && cid < MAX_CLIENTS) {
        pthread_mutex_lock(&rx_mu);
        buf_append_locked(&clients[cid], tmp, flen, CLIENT_RX_MAX);
        pthread_mutex_unlock(&rx_mu);
    } else if (mtype == MUX_CLOSE && cid > 0 && cid < MAX_CLIENTS) {
        pthread_mutex_lock(&rx_mu);
        clients[cid].eof = true;
        pthread_mutex_unlock(&rx_mu);
    }
}

static void *net_rx_thread(void *unused) {
    (void)unused;
    size_t tmp_cap = 1 << 20;
    uint8_t *tmp = malloc(tmp_cap);
    for (;;) {
        uint32_t cid = 0, mtype = 0;
        size_t flen = 0;
        if (use_quic) {
            int rc = qapi.recv_frame(qconn, &cid, &mtype, tmp, tmp_cap, &flen);
            if (rc == -EMSGSIZE && flen <= MAX_CHAN_FRAME) {
                uint8_t *nt = realloc(tmp, flen);
                if (!nt) break;
                tmp = nt; tmp_cap = flen;
                rc = qapi.recv_frame(qconn, &cid, &mtype, tmp, tmp_cap, &flen);
            }
            if (rc != 0) break;
        } else {
            struct xm2v_mux_hdr mh;
            if (!read_all(net_fd, &mh, sizeof mh)) break;
            if (mh.len > MAX_CHAN_FRAME) {
                fprintf(stderr, "xm2v-relay: oversize mux frame %llu\n", (unsigned long long)mh.len);
                break;
            }
            if (mh.len > tmp_cap) {
                uint8_t *nt = realloc(tmp, (size_t)mh.len);
                if (!nt) break;
                tmp = nt; tmp_cap = (size_t)mh.len;
            }
            if (mh.len && !read_all(net_fd, tmp, (size_t)mh.len)) break;
            cid = mh.client_id;
            mtype = XM2V_MUX_TYPE(mh.type_flags);
            flen = (size_t)mh.len;
        }
        handle_remote_frame(cid, mtype, tmp, flen);
    }
    free(tmp);
    pthread_mutex_lock(&tx_mu);
    net_dead = true;
    pthread_mutex_unlock(&tx_mu);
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
    if (chan_wake[1] >= 0) {
        uint8_t b = 1;
        ssize_t ignored = write(chan_wake[1], &b, 1);
        (void)ignored;
    }
    return NULL;
}

/* Optional local Unix domain control proxy: forwards [xm2v_ctrl_hdr][payload] -> [xm2v_ctrl_ans][payload] */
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

        struct ctrl_waiter w;
        memset(&w, 0, sizeof w);
        pthread_cond_init(&w.cv, NULL);
        pthread_mutex_lock(&ctrl_mu);
        uint64_t orig_req = ch.req_id;
        ch.req_id = w.req_id = ctrl_next_req++;
        w.next = ctrl_waiters; ctrl_waiters = &w;
        pthread_mutex_unlock(&ctrl_mu);

        bool sent = send_mux_frame(0, MUX_CTRL, &ch, sizeof ch, body, (size_t)ch.len);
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
    if (pipe2(chan_wake, O_NONBLOCK | O_CLOEXEC) < 0) { perror("pipe2"); return 1; }
    int cfd = open_chan_endpoint(chan_path);
    if (cfd < 0) { perror(chan_path); return 1; }

    bool is_char_chan = (strncmp(chan_path, "listen:", 7) != 0);
    bool chan_open_cids[MAX_CLIENTS];
    memset(chan_open_cids, 0, sizeof chan_open_cids);
    fprintf(stderr, "xm2v-relay: serving v8 event-driven chan=%s (%s), sandbox %llu -> %s:%s (caps=0x%llx)\n",
            chan_path, use_quic ? "QUIC/mTLS" : "TCP", (unsigned long long)sandbox_id,
            host, port, (unsigned long long)negotiated_caps);
    fflush(stderr);

    uint8_t hdr_buf[sizeof(struct xm2v_mux_hdr)];
    size_t hdr_have = 0;
    struct xm2v_mux_hdr cur_mh = { 0 };
    bool have_mh = false;
    uint8_t *rx_body = NULL;
    size_t rx_have = 0, rx_cap = 0;
    uint8_t io_tmp[65536];

    while (!g_stop && !net_dead) {
        if (g_dump_stats) {
            g_dump_stats = 0;
            fprintf(stderr, "xm2v-relay: stats chan_reads=%lu chan_writes=%lu wakeups=%lu\n",
                    atomic_load(&g_chan_reads), atomic_load(&g_chan_writes), atomic_load(&g_loop_wakeups));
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
                        if (!send_mux_frame(cur_mh.client_id, mt, rx_body, (size_t)cur_mh.len, NULL, 0)) {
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
                    (void)send_mux_frame(cid, MUX_CLOSE, NULL, 0, NULL, 0);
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

    fprintf(stderr, "xm2v-relay: chan exit chan_reads=%lu chan_writes=%lu\n",
            atomic_load(&g_chan_reads), atomic_load(&g_chan_writes));
    free(rx_body);
    free(chan_tx.data);
    close(cfd);
    if (strncmp(chan_path, "listen:", 7) == 0) unlink(chan_path + 7);
    close(chan_wake[0]); close(chan_wake[1]);
    if (!dual_hostcall) {
        if (use_quic && qconn) qapi.close(qconn);
        if (net_fd >= 0) close(net_fd);
    }
    return 0;
}

static void *chan_loop_thread(void *unused) { (void)unused; run_chan_loop(); return NULL; }

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s HOST PORT [--sandbox ID] [--ctrl SOCK] [--chan PATH] [--transport tcp|quic] [--ca CA --cert CERT --key KEY] [--sni SNI] [-v]\n", argv[0]);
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
        else if (strcmp(argv[i], "--transport") == 0 && i + 1 < argc) use_quic = (strcmp(argv[++i], "quic") == 0);
        else if (strcmp(argv[i], "--ca") == 0 && i + 1 < argc) tls_ca = argv[++i];
        else if (strcmp(argv[i], "--cert") == 0 && i + 1 < argc) tls_cert = argv[++i];
        else if (strcmp(argv[i], "--key") == 0 && i + 1 < argc) tls_key = argv[++i];
        else if (strcmp(argv[i], "--sni") == 0 && i + 1 < argc) tls_sni = argv[++i];
    }
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sig;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGUSR1, &sa, NULL);

    int rc = connect_sandbox_worker();
    if (rc < 0) {
        fprintf(stderr, "xm2v-relay: worker %s:%s: %s\n", host, port, strerror(-rc));
        return 1;
    }
    if (!use_quic) net_fd = rc;

    pthread_t rxt;
    pthread_create(&rxt, NULL, net_rx_thread, NULL);
    pthread_detach(rxt);
    if (ctrl_sock_path && ctrl_sock_path[0]) {
        pthread_t ct;
        pthread_create(&ct, NULL, ctrl_proxy_thread, NULL);
        pthread_detach(ct);
    }

    if (chan_path && chan_path[0] && !dual_hostcall) {
        return run_chan_loop();
    }
    if (chan_path && chan_path[0] && dual_hostcall) {
        pthread_t chant;
        pthread_create(&chant, NULL, chan_loop_thread, NULL);
        pthread_detach(chant);
    }

    /* Legacy /dev/xnu-hostcall loop */
    int hc = open("/dev/xnu-hostcall", O_RDWR | O_CLOEXEC);
    if (hc < 0) { perror("/dev/xnu-hostcall"); return 1; }
    size_t cap = 8 + XNUDRM_MAX_MSG + sizeof(struct xnudrm_hdr);
    uint8_t *msg = malloc(cap), *rep = malloc(cap);
    fprintf(stderr, "xm2v-relay: serving v8 hostcall (%s), sandbox %llu -> %s:%s (caps=0x%llx)\n",
            use_quic ? "QUIC/mTLS" : "TCP", (unsigned long long)sandbox_id, host, port, (unsigned long long)negotiated_caps); fflush(stderr);

    unsigned long calls = 0, sent = 0, got = 0, empty = 0;
    while (!g_stop && !net_dead) {
        if (g_dump_stats) {
            g_dump_stats = 0;
            fprintf(stderr, "xm2v-relay: hostcall_stats calls=%lu sent=%lu got=%lu empty=%lu chan_reads=%lu chan_writes=%lu\n", calls, sent, got, empty, atomic_load(&g_chan_reads), atomic_load(&g_chan_writes));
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

            if (!send_mux_frame(c, MUX_OPEN, NULL, 0, NULL, 0)) {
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
            send_mux_frame(cid, MUX_CLOSE, NULL, 0, NULL, 0);
            break;
        }
        case XNUDRM_IOCTL: {
            if (!cid || cid >= MAX_CLIENTS) { st = -EBADF; break; }
            if (h->arg0 == 1) {
                pthread_mutex_lock(&rx_mu);
                bool ok = clients[cid].open;
                pthread_mutex_unlock(&rx_mu);
                if (!ok) { st = -EBADF; break; }
                if (!send_mux_frame(cid, MUX_DATA, payload, h->payload_len, NULL, 0)) st = -EPIPE;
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
                    } else if (clients[cid].eof || net_dead) {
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
    free(msg); free(rep);
    close(hc);
    if (use_quic && qconn) qapi.close(qconn);
    if (net_fd >= 0) close(net_fd);
    return 0;
}
