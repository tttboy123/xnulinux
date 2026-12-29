// SPDX-License-Identifier: GPL-2.0-or-later
// xm2v-guestd: event-driven byte-channel multiplexer for macOS guest (and Linux Tier 1 tests).
// Owns the single-opener /dev/xnuchan1 (using select(2) — required by XnuChan.cpp on macOS
// because poll(2) returns POLLNVAL on specfs char devices) and multiplexes up to 1023 local
// Metal processes connecting over a Unix domain socket (--sock /tmp/xm2v-guest.sock).
// When idle, sleeps in select(2) with 0 syscalls/sec and 0% CPU.
//
// usage: xm2v-guestd --chan /dev/xnuchan1 --sock /tmp/xm2v-guest.sock [-v]
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>
#include "mux.h"

#define MAX_CLIENTS 1024
#define MAX_FRAME   (64u << 20)
#define MAX_CL_TX   (64u << 20)
#define CHAN_TX_HI  (2u << 20)

struct byteq {
    uint8_t *buf;
    size_t head, tail, cap;
};

struct gclient {
    int fd;
    uint8_t lane;
    struct byteq tx;
};

static volatile sig_atomic_t g_stop = 0;
static volatile sig_atomic_t g_dump_stats = 0;
static unsigned long g_chan_reads = 0, g_chan_writes = 0, g_loop_wakeups = 0;
static unsigned long g_bytes_up = 0, g_bytes_down = 0;

static void on_sig(int s) {
    if (s == SIGUSR1) g_dump_stats = 1;
    else g_stop = 1;
}

static bool bq_append(struct byteq *q, const void *p, size_t n, size_t limit) {
    if (!n) return true;
    size_t used = q->tail - q->head;
    if (used + n > limit) return false;
    if (q->head > 0 && q->tail + n > q->cap) {
        memmove(q->buf, q->buf + q->head, used);
        q->head = 0;
        q->tail = used;
    }
    if (q->tail + n > q->cap) {
        size_t nc = q->cap ? q->cap * 2 : 65536;
        while (nc < q->tail + n) nc *= 2;
        if (nc > limit) nc = limit;
        uint8_t *nb = realloc(q->buf, nc);
        if (!nb) return false;
        q->buf = nb;
        q->cap = nc;
    }
    memcpy(q->buf + q->tail, p, n);
    q->tail += n;
    return true;
}

static void bq_consume(struct byteq *q, size_t n) {
    q->head += n;
    if (q->head >= q->tail) q->head = q->tail = 0;
}

static void bq_free(struct byteq *q) {
    free(q->buf);
    memset(q, 0, sizeof *q);
}

static int open_channel(const char *path) {
    struct stat st;
    if (stat(path, &st) == 0 && S_ISSOCK(st.st_mode)) {
        int fd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd < 0) return -1;
        struct sockaddr_un un;
        memset(&un, 0, sizeof un);
        un.sun_family = AF_UNIX;
        snprintf(un.sun_path, sizeof un.sun_path, "%.*s", (int)(sizeof un.sun_path - 1), path);
        if (connect(fd, (struct sockaddr *)&un, sizeof un) < 0) {
            close(fd);
            return -1;
        }
        int fl = fcntl(fd, F_GETFL, 0);
        if (fl >= 0) fcntl(fd, F_SETFL, fl | O_NONBLOCK);
        return fd;
    }
    int fd = open(path, O_RDWR | O_NONBLOCK);
    if (fd < 0) return -1;
#ifdef F_SETNOSIGPIPE
    fcntl(fd, F_SETNOSIGPIPE, 1);
#endif
    return fd;
}

static int open_listen_sock(const char *path) {
    unlink(path);
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_un un;
    memset(&un, 0, sizeof un);
    un.sun_family = AF_UNIX;
    snprintf(un.sun_path, sizeof un.sun_path, "%.*s", (int)(sizeof un.sun_path - 1), path);
    mode_t old_um = umask(0);
    int brc = bind(fd, (struct sockaddr *)&un, sizeof un);
    umask(old_um);
    if (brc < 0 || listen(fd, 128) < 0) {
        close(fd);
        return -1;
    }
    chmod(path, 0666);
    int fl = fcntl(fd, F_GETFL, 0);
    if (fl >= 0) fcntl(fd, F_SETFL, fl | O_NONBLOCK);
    return fd;
}

static bool path_is_sock(const char *path) {
    struct stat st;
    return stat(path, &st) == 0 && S_ISSOCK(st.st_mode);
}

static int open_channel_wait(const char *path, int max_wait_ms) {
    int waited = 0;
    for (;;) {
        int fd = open_channel(path);
        if (fd >= 0) return fd;
        if (g_stop || waited >= max_wait_ms || (errno != ENOENT && errno != EBUSY && errno != ENXIO))
            return -1;
        usleep(100000);
        waited += 100;
    }
}

static bool queue_mux(struct byteq *tx, uint32_t cid, uint32_t mtype, uint8_t lane, const void *data, size_t n) {
    struct xm2v_mux_hdr mh = { .client_id = cid, .type_flags = XM2V_MUX_MAKE_TF(mtype, lane), .len = n };
    if (!bq_append(tx, &mh, sizeof mh, 128u << 20)) return false;
    if (n && !bq_append(tx, data, n, 128u << 20)) return false;
    return true;
}

int main(int argc, char **argv) {
    const char *chan_path = "/dev/xnuchan1";
    const char *sock_path = "/tmp/xm2v-guest.sock";
    const char *compute_sock_path = NULL;
    bool verbose = false;
    int pos = 0;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--chan") == 0 && i + 1 < argc) chan_path = argv[++i];
        else if (strcmp(argv[i], "--sock") == 0 && i + 1 < argc) sock_path = argv[++i];
        else if (strcmp(argv[i], "--compute-sock") == 0 && i + 1 < argc) compute_sock_path = argv[++i];
        else if (strcmp(argv[i], "-v") == 0) verbose = true;
        else if (argv[i][0] != '-') {
            if (pos == 0) chan_path = argv[i];
            else if (pos == 1) sock_path = argv[i];
            pos++;
        }
    }
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sig;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGUSR1, &sa, NULL);

    bool is_sock_chan = path_is_sock(chan_path);
    int chan_fd = open_channel_wait(chan_path, is_sock_chan ? 0 : 30000);
    if (chan_fd < 0) { perror(chan_path); return 1; }
    int ls_fd = open_listen_sock(sock_path);
    if (ls_fd < 0) { perror(sock_path); close(chan_fd); return 1; }
    int comp_ls_fd = -1;
    if (compute_sock_path && compute_sock_path[0]) {
        comp_ls_fd = open_listen_sock(compute_sock_path);
        if (comp_ls_fd < 0) {
            perror(compute_sock_path);
            close(ls_fd); unlink(sock_path); close(chan_fd);
            return 1;
        }
    }
    if (chan_fd >= FD_SETSIZE || ls_fd >= FD_SETSIZE || (comp_ls_fd >= 0 && comp_ls_fd >= FD_SETSIZE)) {
        fprintf(stderr, "xm2v-guestd: fd >= FD_SETSIZE\n");
        if (comp_ls_fd >= 0) { close(comp_ls_fd); unlink(compute_sock_path); }
        close(ls_fd); unlink(sock_path); close(chan_fd);
        return 1;
    }

    struct gclient cl[MAX_CLIENTS];
    for (int i = 0; i < MAX_CLIENTS; i++) { cl[i].fd = -1; cl[i].lane = XM2V_LANE_DESKTOP; memset(&cl[i].tx, 0, sizeof cl[i].tx); }
    int next_slot_hint = 1;

    struct byteq chan_tx = { 0 };
    uint8_t hdr_buf[sizeof(struct xm2v_mux_hdr)];
    size_t hdr_have = 0;
    struct xm2v_mux_hdr cur_mh = { 0 };
    bool have_mh = false;
    uint8_t *rx_body = NULL;
    size_t rx_have = 0, rx_cap = 0;
    uint8_t io_tmp[65536];

    fprintf(stderr, "xm2v-guestd: ready chan=%s sock=%s compute_sock=%s (event-driven select)\n",
            chan_path, sock_path, compute_sock_path ? compute_sock_path : "(disabled)");
    fflush(stderr);

    while (!g_stop) {
        if (g_dump_stats) {
            g_dump_stats = 0;
            fprintf(stderr, "xm2v-guestd: stats chan_reads=%lu chan_writes=%lu wakeups=%lu up=%lu down=%lu\n",
                    g_chan_reads, g_chan_writes, g_loop_wakeups, g_bytes_up, g_bytes_down); fflush(stderr);
        }

        fd_set rfds, wfds;
        FD_ZERO(&rfds);
        FD_ZERO(&wfds);
        int maxfd = chan_fd > ls_fd ? chan_fd : ls_fd;
        if (comp_ls_fd > maxfd) maxfd = comp_ls_fd;
        FD_SET(chan_fd, &rfds);
        if (chan_tx.tail > chan_tx.head) FD_SET(chan_fd, &wfds);
        if (ls_fd < FD_SETSIZE) FD_SET(ls_fd, &rfds);
        if (comp_ls_fd >= 0 && comp_ls_fd < FD_SETSIZE) FD_SET(comp_ls_fd, &rfds);

        bool backpressure = (chan_tx.tail - chan_tx.head) > CHAN_TX_HI;
        for (int i = 1; i < MAX_CLIENTS; i++) {
            if (cl[i].fd < 0 || cl[i].fd >= FD_SETSIZE) continue;
            if (!backpressure) FD_SET(cl[i].fd, &rfds);
            if (cl[i].tx.tail > cl[i].tx.head) FD_SET(cl[i].fd, &wfds);
            if (cl[i].fd > maxfd) maxfd = cl[i].fd;
        }

        int rc = select(maxfd + 1, &rfds, &wfds, NULL, NULL);
        if (rc < 0) {
            if (errno == EINTR) continue;
            perror("select");
            break;
        }
        g_loop_wakeups++;

        /* 1. Accept new local macOS Metal process connections (desktop lane=0 or compute lane=1) */
        int accept_fds[2] = { ls_fd, comp_ls_fd };
        uint8_t accept_lanes[2] = { XM2V_LANE_DESKTOP, XM2V_LANE_COMPUTE };
        for (int li = 0; li < 2; li++) {
            int afd = accept_fds[li];
            if (afd < 0 || !FD_ISSET(afd, &rfds)) continue;
            for (;;) {
                int cfd = accept(afd, NULL, NULL);
                if (cfd < 0) break;
                if (cfd >= FD_SETSIZE) { close(cfd); continue; }
                int fl = fcntl(cfd, F_GETFL, 0);
                if (fl >= 0) fcntl(cfd, F_SETFL, fl | O_NONBLOCK);
                int sbsz = 1 << 20;
                (void)setsockopt(cfd, SOL_SOCKET, SO_SNDBUF, &sbsz, sizeof sbsz);
                (void)setsockopt(cfd, SOL_SOCKET, SO_RCVBUF, &sbsz, sizeof sbsz);
                int slot = 0;
                for (int k = 0; k < MAX_CLIENTS - 1; k++) {
                    int cand = ((next_slot_hint - 1 + k) % (MAX_CLIENTS - 1)) + 1;
                    if (cl[cand].fd < 0) {
                        slot = cand;
                        next_slot_hint = (cand % (MAX_CLIENTS - 1)) + 1;
                        break;
                    }
                }
                if (!slot) { close(cfd); continue; }
                cl[slot].fd = cfd;
                cl[slot].lane = accept_lanes[li];
                queue_mux(&chan_tx, (uint32_t)slot, MUX_OPEN, cl[slot].lane, NULL, 0);
                if (verbose) fprintf(stderr, "xm2v-guestd: client %d opened (lane=%u)\n", slot, cl[slot].lane);
            }
        }

        /* 2. Read upstream bytes from local clients -> frame into chan_tx */
        for (int i = 1; i < MAX_CLIENTS; i++) {
            if (cl[i].fd < 0 || !FD_ISSET(cl[i].fd, &rfds)) continue;
            ssize_t r = read(cl[i].fd, io_tmp, sizeof io_tmp);
            if (r > 0) {
                g_bytes_up += (unsigned long)r;
                if (!queue_mux(&chan_tx, (uint32_t)i, MUX_DATA, cl[i].lane, io_tmp, (size_t)r)) {
                    close(cl[i].fd); cl[i].fd = -1; bq_free(&cl[i].tx);
                    queue_mux(&chan_tx, (uint32_t)i, MUX_CLOSE, cl[i].lane, NULL, 0);
                }
            } else if (r == 0 || (r < 0 && errno != EAGAIN && errno != EINTR)) {
                close(cl[i].fd); cl[i].fd = -1; bq_free(&cl[i].tx);
                queue_mux(&chan_tx, (uint32_t)i, MUX_CLOSE, cl[i].lane, NULL, 0);
                if (verbose) fprintf(stderr, "xm2v-guestd: client %d closed\n", i);
            }
        }

        /* 3. Flush chan_tx -> /dev/xnuchan1 */
        if (chan_tx.tail > chan_tx.head && FD_ISSET(chan_fd, &wfds)) {
            size_t avail = chan_tx.tail - chan_tx.head;
            ssize_t w = write(chan_fd, chan_tx.buf + chan_tx.head, avail > 65536 ? 65536 : avail);
            g_chan_writes++;
            if (w > 0) {
                bq_consume(&chan_tx, (size_t)w);
            } else if (w < 0 && errno != EAGAIN && errno != EINTR) {
                if (!is_sock_chan && (errno == EPIPE || errno == EIO)) {
                    fprintf(stderr, "xm2v-guestd: host channel reset on write (%s), reopening\n", strerror(errno)); fflush(stderr);
                    for (int i = 1; i < MAX_CLIENTS; i++) { if (cl[i].fd >= 0) { close(cl[i].fd); cl[i].fd = -1; } bq_free(&cl[i].tx); }
                    bq_free(&chan_tx); hdr_have = 0; have_mh = false; rx_have = 0;
                    close(chan_fd); usleep(100000);
                    chan_fd = open_channel_wait(chan_path, 30000);
                    if (chan_fd < 0 || chan_fd >= FD_SETSIZE) break;
                    continue;
                }
                perror("chan write");
                break;
            }
        }

        /* 4. Read downstream framed replies from /dev/xnuchan1 -> client tx queues */
        if (FD_ISSET(chan_fd, &rfds)) {
            ssize_t r = read(chan_fd, io_tmp, sizeof io_tmp);
            g_chan_reads++;
            if (r == 0) {
                if (!is_sock_chan) {
                    fprintf(stderr, "xm2v-guestd: host channel EOF, reopening\n"); fflush(stderr);
                    for (int i = 1; i < MAX_CLIENTS; i++) { if (cl[i].fd >= 0) { close(cl[i].fd); cl[i].fd = -1; } bq_free(&cl[i].tx); }
                    bq_free(&chan_tx); hdr_have = 0; have_mh = false; rx_have = 0;
                    close(chan_fd); usleep(100000);
                    chan_fd = open_channel_wait(chan_path, 30000);
                    if (chan_fd < 0 || chan_fd >= FD_SETSIZE) break;
                    continue;
                }
                if (verbose) fprintf(stderr, "xm2v-guestd: channel EOF\n");
                break;
            }
            if (r < 0) {
                if (errno != EAGAIN && errno != EINTR) { perror("chan read"); break; }
            } else {
                g_bytes_down += (unsigned long)r;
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
                        if (cur_mh.len > MAX_FRAME) {
                            fprintf(stderr, "xm2v-guestd: oversize mux frame %llu\n", (unsigned long long)cur_mh.len);
                            g_stop = 1;
                            break;
                        }
                        if (cur_mh.len > rx_cap) {
                            size_t nc = (size_t)cur_mh.len;
                            uint8_t *nb = realloc(rx_body, nc);
                            if (!nb) { g_stop = 1; break; }
                            rx_body = nb; rx_cap = nc;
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
                    uint32_t cid = cur_mh.client_id;
                    uint32_t mt = XM2V_MUX_TYPE(cur_mh.type_flags);
                    uint8_t flane = (uint8_t)XM2V_MUX_LANE(cur_mh.type_flags);
                    if (cid > 0 && cid < MAX_CLIENTS && cl[cid].fd >= 0 && flane == cl[cid].lane) {
                        if (mt == MUX_DATA && cur_mh.len > 0) {
                            if (!bq_append(&cl[cid].tx, rx_body, (size_t)cur_mh.len, MAX_CL_TX)) {
                                close(cl[cid].fd); cl[cid].fd = -1; bq_free(&cl[cid].tx);
                                queue_mux(&chan_tx, cid, MUX_CLOSE, cl[cid].lane, NULL, 0);
                            }
                        } else if (mt == MUX_CLOSE) {
                            close(cl[cid].fd); cl[cid].fd = -1; bq_free(&cl[cid].tx);
                        }
                    }
                    have_mh = false;
                    rx_have = 0;
                }
            }
        }

        /* 5. Flush client tx queues -> local clients */
        for (int i = 1; i < MAX_CLIENTS; i++) {
            if (cl[i].fd < 0 || cl[i].tx.tail <= cl[i].tx.head || !FD_ISSET(cl[i].fd, &wfds)) continue;
            size_t avail = cl[i].tx.tail - cl[i].tx.head;
            ssize_t w = write(cl[i].fd, cl[i].tx.buf + cl[i].tx.head, avail);
            if (w > 0) {
                bq_consume(&cl[i].tx, (size_t)w);
            } else if (w < 0 && errno != EAGAIN && errno != EINTR) {
                close(cl[i].fd); cl[i].fd = -1; bq_free(&cl[i].tx);
                queue_mux(&chan_tx, (uint32_t)i, MUX_CLOSE, cl[i].lane, NULL, 0);
            }
        }
    }

    fprintf(stderr, "xm2v-guestd: exit chan_reads=%lu chan_writes=%lu up=%lu down=%lu\n",
            g_chan_reads, g_chan_writes, g_bytes_up, g_bytes_down);
    for (int i = 1; i < MAX_CLIENTS; i++) {
        if (cl[i].fd >= 0) close(cl[i].fd);
        bq_free(&cl[i].tx);
    }
    bq_free(&chan_tx);
    free(rx_body);
    if (comp_ls_fd >= 0) { close(comp_ls_fd); unlink(compute_sock_path); }
    close(ls_fd);
    unlink(sock_path);
    close(chan_fd);
    return 0;
}
