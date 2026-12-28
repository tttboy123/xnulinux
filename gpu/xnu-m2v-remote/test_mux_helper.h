// SPDX-License-Identifier: GPL-2.0-or-later
// Lightweight v8 multi-client mux & control-plane test client helper for t4/t5/t6.
#ifndef XM2V_TEST_MUX_HELPER_H
#define XM2V_TEST_MUX_HELPER_H

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>
#include "xnu_m2v.h"
#include "proto.h"

struct t_waiter {
    uint32_t cid;
    uint64_t req;
    bool is_ctrl;
    bool done;
    struct xm2v_ctrl_ans cans;
    uint8_t *data;
    uint64_t len;
    pthread_cond_t cv;
    struct t_waiter *next;
};

struct t_conn {
    int fd;
    bool dead;
    uint64_t caps;
    pthread_mutex_t tx_mu;
    pthread_mutex_t rx_mu;
    pthread_t rx_th;
    struct t_waiter *waiters;
    uint64_t next_req;
    uint64_t total_rx_data_bytes;
};

static bool t_read_all(int fd, void *buf, size_t n) {
    uint8_t *p = buf;
    while (n) {
        ssize_t r = recv(fd, p, n, 0);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) return false;
        p += r; n -= (size_t)r;
    }
    return true;
}

static bool t_write_iov(int fd, struct iovec *iov, int n) {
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

static void *t_rx_loop(void *arg) {
    struct t_conn *c = arg;
    for (;;) {
        struct xm2v_mux_hdr mh;
        if (!t_read_all(c->fd, &mh, sizeof mh)) break;
        uint8_t *buf = mh.len ? malloc((size_t)mh.len + 8) : NULL;
        if (mh.len && (!buf || !t_read_all(c->fd, buf, (size_t)mh.len))) { free(buf); break; }

        uint32_t mtype = XM2V_MUX_TYPE(mh.type_flags);
        if (mtype == MUX_CTRL && mh.client_id == 0 && mh.len >= sizeof(struct xm2v_ctrl_ans)) {
            struct xm2v_ctrl_ans cans; memcpy(&cans, buf, sizeof cans);
            uint8_t *payload = NULL;
            if (cans.len && sizeof cans + cans.len <= mh.len) {
                payload = malloc((size_t)cans.len + 1);
                if (payload) memcpy(payload, buf + sizeof cans, (size_t)cans.len);
            }
            free(buf);
            pthread_mutex_lock(&c->rx_mu);
            for (struct t_waiter *w = c->waiters; w; w = w->next) {
                if (w->is_ctrl && w->req == cans.req_id) {
                    w->cans = cans; w->data = payload; w->len = cans.len; w->done = true;
                    payload = NULL;
                    pthread_cond_signal(&w->cv);
                    break;
                }
            }
            pthread_mutex_unlock(&c->rx_mu);
            free(payload);
        } else if (mtype == MUX_DATA && mh.len >= sizeof(struct xr_ans)) {
            struct xr_ans ans; memcpy(&ans, buf, sizeof ans);
            uint8_t *payload = NULL;
            if (ans.len && sizeof ans + ans.len <= mh.len) {
                payload = malloc((size_t)ans.len + 1);
                if (payload) memcpy(payload, buf + sizeof ans, (size_t)ans.len);
            }
            free(buf);
            pthread_mutex_lock(&c->rx_mu);
            c->total_rx_data_bytes += ans.len;
            for (struct t_waiter *w = c->waiters; w; w = w->next) {
                if (!w->is_ctrl && w->cid == mh.client_id && w->req == ans.req) {
                    w->data = payload; w->len = ans.len; w->done = true;
                    payload = NULL;
                    pthread_cond_signal(&w->cv);
                    break;
                }
            }
            pthread_mutex_unlock(&c->rx_mu);
            free(payload);
        } else {
            free(buf);
        }
    }
    pthread_mutex_lock(&c->rx_mu);
    c->dead = true;
    for (struct t_waiter *w = c->waiters; w; w = w->next) {
        w->done = true; w->cans.status = -EPIPE;
        pthread_cond_signal(&w->cv);
    }
    pthread_mutex_unlock(&c->rx_mu);
    return NULL;
}

static bool t_connect(struct t_conn *c, const char *host, int port, uint64_t sandbox_id) {
    memset(c, 0, sizeof *c);
    c->fd = socket(AF_INET, SOCK_STREAM, 0);
    if (c->fd < 0) return false;
    struct sockaddr_in sa = { .sin_family = AF_INET, .sin_port = htons((uint16_t)port) };
    inet_pton(AF_INET, host, &sa.sin_addr);
    if (connect(c->fd, (struct sockaddr *)&sa, sizeof sa) < 0) { close(c->fd); return false; }
    int one = 1; setsockopt(c->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);

    struct xr_hello hello = {
        .magic = XM2V_MUX_MAGIC, .version = XR_VERSION,
        .caps = XM2V_CAP_MUX | XM2V_CAP_REMOTE_IOSURFACE | XM2V_CAP_REMOTE_PRESENT |
                XM2V_CAP_SHARED_EVENT_XPROC | XM2V_CAP_ON_DEMAND_SCREENSHOT | XM2V_CAP_NVENC_ZERO_COPY,
        .sandbox_id = sandbox_id, .max_clients = 1024, .flags = 0,
    };
    struct iovec iov = { &hello, sizeof hello };
    if (!t_write_iov(c->fd, &iov, 1)) { close(c->fd); return false; }
    struct xr_hello ack;
    if (!t_read_all(c->fd, &ack, sizeof ack) || ack.magic != XM2V_MUX_MAGIC || ack.version != XR_VERSION) {
        close(c->fd); return false;
    }
    c->caps = ack.caps;
    c->next_req = 1;
    pthread_mutex_init(&c->tx_mu, NULL);
    pthread_mutex_init(&c->rx_mu, NULL);
    pthread_create(&c->rx_th, NULL, t_rx_loop, c);
    return true;
}

static void t_close(struct t_conn *c) {
    shutdown(c->fd, SHUT_RDWR);
    close(c->fd);
    pthread_join(c->rx_th, NULL);
    pthread_mutex_destroy(&c->tx_mu);
    pthread_mutex_destroy(&c->rx_mu);
}

static bool t_mux_ctrl_open_close(struct t_conn *c, uint32_t cid, uint32_t type) {
    struct xm2v_mux_hdr mh = { .client_id = cid, .type_flags = type, .len = 0 };
    struct iovec iov = { &mh, sizeof mh };
    pthread_mutex_lock(&c->tx_mu);
    bool ok = t_write_iov(c->fd, &iov, 1);
    pthread_mutex_unlock(&c->tx_mu);
    return ok;
}

static uint64_t t_next_req(struct t_conn *c) {
    pthread_mutex_lock(&c->rx_mu);
    uint64_t r = c->next_req++;
    pthread_mutex_unlock(&c->rx_mu);
    return r;
}

static bool t_send_op_async(struct t_conn *c, uint32_t cid, uint32_t op, const void *body, size_t len) {
    struct xr_hdr h = { .op = op, .pad = 0, .len = len, .req = 0 };
    struct xm2v_mux_hdr mh = { .client_id = cid, .type_flags = MUX_DATA, .len = sizeof h + len };
    struct iovec iov[3] = { { &mh, sizeof mh }, { &h, sizeof h }, { (void *)body, len } };
    pthread_mutex_lock(&c->tx_mu);
    bool ok = t_write_iov(c->fd, iov, len ? 3 : 2);
    pthread_mutex_unlock(&c->tx_mu);
    return ok;
}

static uint8_t *t_call_op(struct t_conn *c, uint32_t cid, uint32_t op, const void *body, size_t len, uint64_t *out_len) {
    struct t_waiter w = { .cid = cid, .req = t_next_req(c), .is_ctrl = false };
    pthread_cond_init(&w.cv, NULL);
    pthread_mutex_lock(&c->rx_mu);
    w.next = c->waiters; c->waiters = &w;
    pthread_mutex_unlock(&c->rx_mu);

    struct xr_hdr h = { .op = op, .pad = 0, .len = len, .req = w.req };
    struct xm2v_mux_hdr mh = { .client_id = cid, .type_flags = MUX_DATA, .len = sizeof h + len };
    struct iovec iov[3] = { { &mh, sizeof mh }, { &h, sizeof h }, { (void *)body, len } };
    pthread_mutex_lock(&c->tx_mu);
    bool ok = t_write_iov(c->fd, iov, len ? 3 : 2);
    pthread_mutex_unlock(&c->tx_mu);

    pthread_mutex_lock(&c->rx_mu);
    if (!ok) w.done = true;
    while (!w.done && !c->dead) pthread_cond_wait(&w.cv, &c->rx_mu);
    for (struct t_waiter **pw = &c->waiters; *pw; pw = &(*pw)->next) {
        if (*pw == &w) { *pw = w.next; break; }
    }
    pthread_mutex_unlock(&c->rx_mu);
    pthread_cond_destroy(&w.cv);
    if (out_len) *out_len = w.len;
    return w.data;
}

static uint64_t t_call_u64(struct t_conn *c, uint32_t cid, uint32_t op, const void *body, size_t len) {
    uint64_t alen = 0, v = 0;
    uint8_t *d = t_call_op(c, cid, op, body, len, &alen);
    if (d && alen >= 8) memcpy(&v, d, 8);
    free(d);
    return v;
}

static int t_ctrl(struct t_conn *c, uint32_t op, const void *body, size_t len,
                  uint8_t **out_buf, uint64_t *out_len) {
    struct t_waiter w = { .cid = 0, .req = t_next_req(c), .is_ctrl = true };
    pthread_cond_init(&w.cv, NULL);
    pthread_mutex_lock(&c->rx_mu);
    w.next = c->waiters; c->waiters = &w;
    pthread_mutex_unlock(&c->rx_mu);

    struct xm2v_ctrl_hdr ch = { .op = op, .pad = 0, .req_id = w.req, .len = len };
    struct xm2v_mux_hdr mh = { .client_id = 0, .type_flags = MUX_CTRL, .len = sizeof ch + len };
    struct iovec iov[3] = { { &mh, sizeof mh }, { &ch, sizeof ch }, { (void *)body, len } };
    pthread_mutex_lock(&c->tx_mu);
    bool ok = t_write_iov(c->fd, iov, len ? 3 : 2);
    pthread_mutex_unlock(&c->tx_mu);

    pthread_mutex_lock(&c->rx_mu);
    if (!ok) { w.done = true; w.cans.status = -EPIPE; }
    while (!w.done && !c->dead) pthread_cond_wait(&w.cv, &c->rx_mu);
    for (struct t_waiter **pw = &c->waiters; *pw; pw = &(*pw)->next) {
        if (*pw == &w) { *pw = w.next; break; }
    }
    pthread_mutex_unlock(&c->rx_mu);
    pthread_cond_destroy(&w.cv);
    if (out_buf) *out_buf = w.data; else free(w.data);
    if (out_len) *out_len = w.len;
    return w.cans.status;
}

static bool t_get_stats(struct t_conn *c, struct xm2v_ctrl_stats *st) {
    uint8_t *buf = NULL; uint64_t len = 0;
    int rc = t_ctrl(c, CTRL_STATS_REQ, NULL, 0, &buf, &len);
    if (rc != 0 || !buf || len < sizeof *st) { free(buf); return false; }
    memcpy(st, buf, sizeof *st);
    free(buf);
    return true;
}

static uint8_t *t_pack_str(uint8_t *p, const char *s) {
    uint64_t n = strlen(s) + 1;
    memcpy(p, &n, 8); p += 8;
    memcpy(p, s, (size_t)n);
    size_t pad = (size_t)(-n & 7);
    if (pad) memset(p + n, 0, pad);
    return p + n + pad;
}

static double t_now_ms(void) {
    struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}

#endif /* XM2V_TEST_MUX_HELPER_H */
