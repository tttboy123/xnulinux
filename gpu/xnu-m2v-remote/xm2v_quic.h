// SPDX-License-Identifier: GPL-2.0-or-later
// C ABI for libxm2v_quic.so (QUIC RFC 9000 + TLS 1.3 mTLS multi-stream transport).
#ifndef XM2V_QUIC_H
#define XM2V_QUIC_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef uint64_t xm2v_qlistener_t;
typedef uint64_t xm2v_qconn_t;

/* Listen on UDP addr (e.g. "0.0.0.0:7443") with mandatory TLS 1.3 mTLS (ALPN "xm2v/8").
 * Returns non-zero listener handle on success, 0 on error (errbuf populated). */
xm2v_qlistener_t xm2v_quic_listen(const char *addr,
                                  const char *ca_pem,
                                  const char *cert_pem,
                                  const char *key_pem,
                                  char *errbuf, size_t errlen);

void xm2v_quic_listener_close(xm2v_qlistener_t listener);

/* Accept one mTLS-authenticated QUIC connection and read the initial 48-byte xr_hello on Stream 0.
 * Writes the verified peer certificate Subject CommonName into peer_cn_buf.
 * Returns non-zero conn handle on success, 0 on error. */
xm2v_qconn_t xm2v_quic_accept(xm2v_qlistener_t listener,
                              void *hello_out, size_t hello_len,
                              char *peer_cn_buf, size_t peer_cn_len,
                              char *errbuf, size_t errlen);

/* Server sends 48-byte xr_hello ack on Stream 0 and starts multi-stream background readers.
 * Returns 0 on success, negative errno on error. */
int xm2v_quic_server_start(xm2v_qconn_t conn, const void *hello_ack, size_t hello_len);

/* Client dials UDP addr with TLS 1.3 mTLS, exchanges 48-byte xr_hello on Stream 0,
 * and starts multi-stream background readers. Returns non-zero conn handle on success. */
xm2v_qconn_t xm2v_quic_dial(const char *addr,
                            const char *sni,
                            const char *ca_pem,
                            const char *cert_pem,
                            const char *key_pem,
                            const void *hello_send,
                            void *hello_ack_out, size_t hello_len,
                            char *errbuf, size_t errlen);

/* Open a dedicated bidirectional QUIC stream for client_id (sends MUX_OPEN prelude). */
int xm2v_quic_open_client_stream(xm2v_qconn_t conn, uint32_t client_id);

/* Send MUX_CLOSE and half-close (FIN) client_id's dedicated QUIC stream. */
int xm2v_quic_close_client_stream(xm2v_qconn_t conn, uint32_t client_id);

/* Send one framed message: client_id==0 routes to Stream 0 (Control), client_id>0 routes
 * to client_id's dedicated QUIC stream (per-stream lock, zero cross-stream HoL). */
int xm2v_quic_send_frame(xm2v_qconn_t conn,
                         uint32_t client_id, uint32_t mtype,
                         const void *a, size_t an,
                         const void *b, size_t bn,
                         const void *c, size_t cn);

/* Receive next ready frame from any QUIC stream (Stream 0 Control frames are prioritized).
 * Returns 0 on success; -EMSGSIZE if *out_len > cap (frame stays queued for retry);
 * -EPIPE/-ECONNRESET on connection close. */
int xm2v_quic_recv_frame(xm2v_qconn_t conn,
                         uint32_t *out_cid, uint32_t *out_mtype,
                         void *buf, size_t cap, size_t *out_len);

void xm2v_quic_close(xm2v_qconn_t conn);

#ifdef __cplusplus
}
#endif

#endif /* XM2V_QUIC_H */
