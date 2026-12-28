// SPDX-License-Identifier: GPL-2.0-or-later
// xm2v-relay (v8): on the ARM64 Linux host, one instance per macOS sandbox in xnudrmd's place.
// Multiplexes all macOS Metal processes (client_id 1..MAX_CLIENTS-1) over ONE persistent TCP
// connection to xm2v-worker using 16-byte xm2v_mux_hdr framing, and exposes an optional local
// Unix control socket (--ctrl PATH) for host-side streaming lease / on-demand /screenshot calls.
//
// usage: xm2v-relay HOST PORT [--sandbox ID] [--ctrl SOCK_PATH] [-v]
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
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

#define MAX_CLIENTS 1024
#define CLIENT_RX_INIT (256u << 10)
#define CLIENT_RX_MAX  (256u << 20) /* supports up to 8K uncompressed texture readbacks */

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

static struct rx_buf clients[MAX_CLIENTS];
static struct ctrl_waiter *ctrl_waiters;
static uint64_t ctrl_next_req = 1;

static int net_fd = -1;
static bool net_dead = false;
static const char *host, *port, *ctrl_sock_path;
static uint64_t sandbox_id = 1;
static uint64_t negotiated_caps = 0;
static int verbose;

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

    struct xr_hello req = {
        .magic = XM2V_MUX_MAGIC,
        .version = 8,
        .caps = XM2V_CAP_MUX | XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT |
                XM2V_CAP_SHARED_EVENT_XPROC | XM2V_CAP_ON_DEMAND_SCREENSHOT | XM2V_CAP_NVENC_ZERO_COPY,
        .sandbox_id = sandbox_id,
        .max_clients = MAX_CLIENTS,
        .flags = 0,
    };
    struct iovec iov = { &req, sizeof req };
    if (!write_all_iov(fd, &iov, 1)) { close(fd); return -EPIPE; }
    struct xr_hello ack;
    if (!read_all(fd, &ack, sizeof ack) || ack.magic != XM2V_MUX_MAGIC || ack.version != 8) {
        close(fd);
        return -EPROTO;
    }
    negotiated_caps = ack.caps;
    return fd;
}

static void rx_append_locked(struct rx_buf *rb, const uint8_t *src, size_t n) {
    if (!rb->open || !n) return;
    size_t have = rb->tail - rb->head;
    if (have + n > CLIENT_RX_MAX) {
        fprintf(stderr, "xm2v-relay: client rx buffer overflow (%zu bytes)\n", have + n);
        rb->eof = true;
        return;
    }
    if (rb->head > 0 && rb->tail + n > rb->cap) {
        memmove(rb->data, rb->data + rb->head, have);
        rb->head = 0; rb->tail = have;
    }
    if (rb->tail + n > rb->cap) {
        size_t ncap = rb->cap ? rb->cap * 2 : CLIENT_RX_INIT;
        while (ncap < rb->tail + n) ncap *= 2;
        uint8_t *nd = realloc(rb->data, ncap);
        if (!nd) { rb->eof = true; return; }
        rb->data = nd; rb->cap = ncap;
    }
    memcpy(rb->data + rb->tail, src, n);
    rb->tail += n;
}

static void *net_rx_thread(void *unused) {
    (void)unused;
    uint8_t *tmp = malloc(1 << 20);
    size_t tmp_cap = 1 << 20;
    for (;;) {
        struct xm2v_mux_hdr mh;
        if (!read_all(net_fd, &mh, sizeof mh)) break;
        if (mh.len > (64ull << 20)) {
            fprintf(stderr, "xm2v-relay: oversize mux frame %llu\n", (unsigned long long)mh.len);
            break;
        }
        if (mh.len > tmp_cap) {
            size_t nc = (size_t)mh.len;
            uint8_t *nt = realloc(tmp, nc);
            if (!nt) break;
            tmp = nt; tmp_cap = nc;
        }
        if (mh.len && !read_all(net_fd, tmp, (size_t)mh.len)) break;

        uint32_t mtype = XM2V_MUX_TYPE(mh.type_flags);
        if (mtype == MUX_CTRL && mh.client_id == 0) {
            if (mh.len >= sizeof(struct xm2v_ctrl_ans)) {
                struct xm2v_ctrl_ans ans;
                memcpy(&ans, tmp, sizeof ans);
                uint8_t *copy = NULL;
                if (ans.len && sizeof ans + ans.len <= mh.len) {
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
        } else if (mtype == MUX_DATA && mh.client_id > 0 && mh.client_id < MAX_CLIENTS) {
            pthread_mutex_lock(&rx_mu);
            rx_append_locked(&clients[mh.client_id], tmp, (size_t)mh.len);
            pthread_mutex_unlock(&rx_mu);
        } else if (mtype == MUX_CLOSE && mh.client_id > 0 && mh.client_id < MAX_CLIENTS) {
            pthread_mutex_lock(&rx_mu);
            clients[mh.client_id].eof = true;
            pthread_mutex_unlock(&rx_mu);
        }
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
    snprintf(sa.sun_path, sizeof sa.sun_path, "%s", ctrl_sock_path);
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

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s HOST PORT [--sandbox ID] [--ctrl SOCK] [-v]\n", argv[0]);
        return 2;
    }
    host = argv[1]; port = argv[2];
    ctrl_sock_path = getenv("XM2V_CTRL_SOCK");
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "-v") == 0) verbose = 1;
        else if (strcmp(argv[i], "--sandbox") == 0 && i + 1 < argc) sandbox_id = strtoull(argv[++i], NULL, 0);
        else if (strcmp(argv[i], "--ctrl") == 0 && i + 1 < argc) ctrl_sock_path = argv[++i];
    }
    signal(SIGPIPE, SIG_IGN);

    net_fd = connect_sandbox_worker();
    if (net_fd < 0) {
        fprintf(stderr, "xm2v-relay: worker %s:%s: %s\n", host, port, strerror(-net_fd));
        return 1;
    }

    pthread_t rxt;
    pthread_create(&rxt, NULL, net_rx_thread, NULL);
    pthread_detach(rxt);
    if (ctrl_sock_path && ctrl_sock_path[0]) {
        pthread_t ct;
        pthread_create(&ct, NULL, ctrl_proxy_thread, NULL);
        pthread_detach(ct);
    }

    int hc = open("/dev/xnu-hostcall", O_RDWR | O_CLOEXEC);
    if (hc < 0) { perror("/dev/xnu-hostcall"); return 1; }
    size_t cap = 8 + XNUDRM_MAX_MSG + sizeof(struct xnudrm_hdr);
    uint8_t *msg = malloc(cap), *rep = malloc(cap);
    fprintf(stderr, "xm2v-relay: serving v8 mux, sandbox %llu -> %s:%s (caps=0x%llx)\n",
            (unsigned long long)sandbox_id, host, port, (unsigned long long)negotiated_caps);

    unsigned long calls = 0, sent = 0, got = 0, empty = 0;
    for (;;) {
        ssize_t n = read(hc, msg, cap);
        if (n < 0) { if (errno == EINTR || errno == EAGAIN) continue; perror("read"); return 1; }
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
            for (c = 1; c < MAX_CLIENTS && clients[c].open; c++) ;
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
            if (verbose) fprintf(stderr, "open: client %u (muxed on single worker)\n", c);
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
            if (verbose) fprintf(stderr, "close: client %u\n", cid);
            break;
        }
        case XNUDRM_IOCTL: {
            if (!cid || cid >= MAX_CLIENTS) { st = -EBADF; break; }
            if (h->arg0 == 1) {
                pthread_mutex_lock(&rx_mu);
                bool ok = clients[cid].open;
                pthread_mutex_unlock(&rx_mu);
                if (!ok) { st = -EBADF; break; }
                if (!send_mux_frame(cid, MUX_DATA, payload, h->payload_len, NULL, 0)) {
                    st = -EPIPE;
                } else {
                    sent += h->payload_len;
                }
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
}
