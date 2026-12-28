// SPDX-License-Identifier: GPL-2.0-or-later
package main

/*
#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
*/
import "C"

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/quic-go/quic-go"
)

const (
	alpnProto    = "xm2v/8"
	muxData      = 1
	muxOpen      = 2
	muxClose     = 3
	muxCtrl      = 4
	maxFrameLen  = 64 << 20
	maxDataChunk = 4 << 20
)

type rxFrame struct {
	cid     uint32
	mtype   uint32
	payload []byte
}

type txItem struct {
	cid   uint32
	mtype uint32
	a     []byte
	b     []byte
	c     []byte
	close bool
}

type qStream struct {
	s       quic.Stream
	wmu     sync.Mutex
	txCh    chan txItem
	txOnce  sync.Once
	closed  atomic.Bool
}

func newQStream(ctx context.Context, s quic.Stream) *qStream {
	qs := &qStream{
		s:    s,
		txCh: make(chan txItem, 64),
	}
	go qs.writerLoop(ctx)
	return qs
}

func (qs *qStream) writerLoop(ctx context.Context) {
	for {
		var it txItem
		select {
		case it = <-qs.txCh:
		case <-ctx.Done():
			qs.closed.Store(true)
			return
		}
		if it.close {
			_ = qs.writeMux(it.cid, muxClose, nil, nil, nil)
			qs.wmu.Lock()
			_ = qs.s.Close()
			qs.wmu.Unlock()
			return
		}
		if err := qs.writeMux(it.cid, it.mtype, it.a, it.b, it.c); err != nil {
			qs.closed.Store(true)
			qs.wmu.Lock()
			_ = qs.s.Close()
			qs.wmu.Unlock()
			return
		}
	}
}

func (qs *qStream) enqueueWrite(ctx context.Context, it txItem) error {
	if qs.closed.Load() {
		return errors.New("stream closed")
	}
	select {
	case qs.txCh <- it:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (qs *qStream) closeWriter(ctx context.Context, cid uint32) {
	qs.txOnce.Do(func() {
		qs.closed.Store(true)
		select {
		case qs.txCh <- txItem{cid: cid, close: true}:
		case <-ctx.Done():
			qs.wmu.Lock()
			_ = qs.s.Close()
			qs.wmu.Unlock()
		}
	})
}

type pendingConn struct {
	conn   quic.Connection
	peerCN string
}

type qListener struct {
	ln        *quic.Listener
	udp       *net.UDPConn
	tr        *quic.Transport
	ctx       context.Context
	cancel    context.CancelFunc
	pendingCh chan pendingConn
	errCh     chan error

	activeMu      sync.Mutex
	activeRawByCN map[string]quic.Connection
	activeByCN    map[string]*qConn
	once          sync.Once
}

type qConn struct {
	conn     quic.Connection
	udp      *net.UDPConn
	tr       *quic.Transport
	isServer bool
	ctrl     *qStream

	mu      sync.Mutex
	streams map[uint32]*qStream

	rxMu    sync.Mutex
	pending *rxFrame

	ctrlCh chan rxFrame
	dataCh chan rxFrame

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	onClose   func()
}

var (
	regMu     sync.Mutex
	nextID    atomic.Uint64
	listeners = make(map[uint64]*qListener)
	conns     = make(map[uint64]*qConn)
)

func setErr(buf *C.char, buflen C.size_t, err error) {
	if buf == nil || buflen == 0 || err == nil {
		return
	}
	msg := err.Error()
	max := int(buflen) - 1
	if len(msg) > max {
		msg = msg[:max]
	}
	dst := unsafe.Slice((*byte)(unsafe.Pointer(buf)), int(buflen))
	copy(dst, msg)
	dst[len(msg)] = 0
}

func envDurationMs(key string, defMs, minMs int) time.Duration {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= minMs {
			return time.Duration(n) * time.Millisecond
		}
	}
	return time.Duration(defMs) * time.Millisecond
}

func quicConfig() *quic.Config {
	return &quic.Config{
		MaxIncomingStreams:             2048,
		MaxIncomingUniStreams:          0,
		InitialStreamReceiveWindow:     4 << 20,
		MaxStreamReceiveWindow:         32 << 20,
		InitialConnectionReceiveWindow: 16 << 20,
		MaxConnectionReceiveWindow:     128 << 20,
		KeepAlivePeriod:                envDurationMs("XM2V_QUIC_KEEPALIVE_MS", 2000, 200),
		MaxIdleTimeout:                 envDurationMs("XM2V_QUIC_IDLE_TIMEOUT_MS", 10000, 1000),
	}
}

func loadTLSConfig(caPath, certPath, keyPath string, isServer bool, sni string) (*tls.Config, error) {
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("read CA %s: %w", caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("parse CA %s failed", caPath)
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("load cert/key: %w", err)
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{alpnProto},
		Certificates: []tls.Certificate{cert},
	}
	if isServer {
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	} else {
		cfg.RootCAs = pool
		if sni != "" {
			cfg.ServerName = sni
		}
	}
	return cfg, nil
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func (qs *qStream) writeMux(cid, mtype uint32, a, b, c []byte) error {
	total := uint64(len(a)) + uint64(len(b)) + uint64(len(c))
	qs.wmu.Lock()
	defer qs.wmu.Unlock()

	var hdr [16]byte
	if mtype != muxData || total <= maxDataChunk {
		binary.LittleEndian.PutUint32(hdr[0:4], cid)
		binary.LittleEndian.PutUint32(hdr[4:8], mtype)
		binary.LittleEndian.PutUint64(hdr[8:16], total)
		if err := writeAll(qs.s, hdr[:]); err != nil {
			return err
		}
		if len(a) > 0 {
			if err := writeAll(qs.s, a); err != nil {
				return err
			}
		}
		if len(b) > 0 {
			if err := writeAll(qs.s, b); err != nil {
				return err
			}
		}
		if len(c) > 0 {
			if err := writeAll(qs.s, c); err != nil {
				return err
			}
		}
		return nil
	}

	// Chunk large MUX_DATA payloads while holding per-stream wmu so frames stay <= 4 MiB and ordered
	segs := [3][]byte{a, b, c}
	si, soff := 0, 0
	rem := total
	for rem > 0 {
		chunk := rem
		if chunk > maxDataChunk {
			chunk = maxDataChunk
		}
		binary.LittleEndian.PutUint32(hdr[0:4], cid)
		binary.LittleEndian.PutUint32(hdr[4:8], mtype)
		binary.LittleEndian.PutUint64(hdr[8:16], chunk)
		if err := writeAll(qs.s, hdr[:]); err != nil {
			return err
		}
		cleft := int(chunk)
		for cleft > 0 && si < 3 {
			avail := len(segs[si]) - soff
			if avail == 0 {
				si++
				soff = 0
				continue
			}
			take := avail
			if take > cleft {
				take = cleft
			}
			if err := writeAll(qs.s, segs[si][soff:soff+take]); err != nil {
				return err
			}
			soff += take
			cleft -= take
		}
		rem -= chunk
	}
	return nil
}

func readMuxFrame(r io.Reader) (uint32, uint32, []byte, error) {
	var hdr [16]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	cid := binary.LittleEndian.Uint32(hdr[0:4])
	mtype := binary.LittleEndian.Uint32(hdr[4:8]) & 0xff
	plen := binary.LittleEndian.Uint64(hdr[8:16])
	if plen > maxFrameLen {
		return 0, 0, nil, fmt.Errorf("oversize mux frame %d", plen)
	}
	var payload []byte
	if plen > 0 {
		payload = make([]byte, plen)
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, 0, nil, err
		}
	}
	return cid, mtype, payload, nil
}

func (qc *qConn) enqueue(ch chan rxFrame, f rxFrame) bool {
	select {
	case ch <- f:
		return true
	case <-qc.ctx.Done():
		return false
	}
}

func (qc *qConn) closeWithCode(code quic.ApplicationErrorCode, reason string) {
	qc.closeOnce.Do(func() {
		if qc.onClose != nil {
			qc.onClose()
		}
		qc.cancel()
		_ = qc.conn.CloseWithError(code, reason)
		if qc.tr != nil {
			_ = qc.tr.Close()
		}
		if qc.udp != nil {
			_ = qc.udp.Close()
		}
	})
}

func (qc *qConn) closeInternal() {
	qc.closeWithCode(0, "closed")
}

func (qc *qConn) startReaders() {
	// Stream 0: Control plane reader (high-priority ctrlCh; strictly requires cid==0 && mtype==muxCtrl)
	go func() {
		for {
			cid, mtype, payload, err := readMuxFrame(qc.ctrl.s)
			if err != nil || cid != 0 || mtype != muxCtrl {
				qc.closeInternal()
				return
			}
			if !qc.enqueue(qc.ctrlCh, rxFrame{cid: cid, mtype: mtype, payload: payload}) {
				return
			}
		}
	}()

	// Accept peer-opened per-client bidirectional streams (on server side, client opens per client_id)
	go func() {
		for {
			s, err := qc.conn.AcceptStream(qc.ctx)
			if err != nil {
				qc.closeInternal()
				return
			}
			qs := newQStream(qc.ctx, s)
			go qc.readClientStream(qs, 0)
		}
	}()
}

func (qc *qConn) readClientStream(qs *qStream, knownCID uint32) {
	boundCID := knownCID
	sawExplicitClose := false
	defer func() {
		if boundCID > 0 {
			qc.mu.Lock()
			if qc.streams[boundCID] == qs {
				delete(qc.streams, boundCID)
			}
			qc.mu.Unlock()
			if !sawExplicitClose {
				_ = qc.enqueue(qc.dataCh, rxFrame{cid: boundCID, mtype: muxClose})
			}
		}
		qs.closed.Store(true)
		_ = qs.s.Close()
	}()

	for {
		cid, mtype, payload, err := readMuxFrame(qs.s)
		if err != nil {
			return
		}
		if cid == 0 {
			return // client streams may never spoof Control Stream cid==0
		}
		if boundCID == 0 {
			boundCID = cid
			qc.mu.Lock()
			qc.streams[boundCID] = qs
			qc.mu.Unlock()
		} else if cid != boundCID {
			return // reject cross-client spoofing on a bound stream
		}
		if mtype == muxClose {
			sawExplicitClose = true
		}
		if !qc.enqueue(qc.dataCh, rxFrame{cid: cid, mtype: mtype, payload: payload}) {
			return
		}
		if sawExplicitClose {
			return
		}
	}
}

func newQConn(conn quic.Connection, udp *net.UDPConn, tr *quic.Transport, isServer bool, ctrlStream quic.Stream) *qConn {
	ctx, cancel := context.WithCancel(context.Background())
	return &qConn{
		conn:     conn,
		udp:      udp,
		tr:       tr,
		isServer: isServer,
		ctrl:     newQStream(ctx, ctrlStream),
		streams:  make(map[uint32]*qStream),
		ctrlCh:   make(chan rxFrame, 256),
		dataCh:   make(chan rxFrame, 1024),
		ctx:      ctx,
		cancel:   cancel,
	}
}


func listenManaged(addr, ca, cert, key string) (*qListener, error) {
	tlsCfg, err := loadTLSConfig(ca, cert, key, true, "")
	if err != nil {
		return nil, err
	}
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	udpConn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}
	tr := &quic.Transport{Conn: udpConn}
	ln, err := tr.Listen(tlsCfg, quicConfig())
	if err != nil {
		_ = tr.Close()
		_ = udpConn.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	ql := &qListener{
		ln:            ln,
		udp:           udpConn,
		tr:            tr,
		ctx:           ctx,
		cancel:        cancel,
		pendingCh:     make(chan pendingConn, 16),
		errCh:         make(chan error, 1),
		activeRawByCN: make(map[string]quic.Connection),
		activeByCN:    make(map[string]*qConn),
	}
	go ql.acceptLoop()
	return ql, nil
}

func (ql *qListener) acceptLoop() {
	for {
		conn, err := ql.ln.Accept(ql.ctx)
		if err != nil {
			select {
			case ql.errCh <- err:
			default:
			}
			return
		}
		peerCN := ""
		st := conn.ConnectionState().TLS
		if len(st.PeerCertificates) > 0 {
			peerCN = st.PeerCertificates[0].Subject.CommonName
		}
		validCN := peerCN != ""
		for i := 0; i < len(peerCN); i++ {
			if peerCN[i] == 0 {
				validCN = false
				break
			}
		}
		if !validCN {
			_ = conn.CloseWithError(4, "invalid peer CN")
			continue
		}

		// Same-tenant fast-reboot preemption: if a newer mTLS-authenticated connection arrives
		// with the exact same sandbox CN, immediately close the stale session so serve_sandbox
		// unblocks in milliseconds instead of waiting for MaxIdleTimeout.
		var oldQC *qConn
		var oldRaw quic.Connection
		ql.activeMu.Lock()
		if cur, ok := ql.activeByCN[peerCN]; ok {
			oldQC = cur
			delete(ql.activeByCN, peerCN)
		}
		if raw, ok := ql.activeRawByCN[peerCN]; ok {
			oldRaw = raw
		}
		ql.activeRawByCN[peerCN] = conn
		ql.activeMu.Unlock()

		if oldQC != nil {
			oldQC.closeWithCode(0x102, "preempted by newer sandbox session")
		} else if oldRaw != nil {
			_ = oldRaw.CloseWithError(0x102, "preempted by newer sandbox session")
		}

		select {
		case ql.pendingCh <- pendingConn{conn: conn, peerCN: peerCN}:
		case <-ql.ctx.Done():
			_ = conn.CloseWithError(0, "listener closed")
			return
		}
	}
}

func (ql *qListener) closeManaged() {
	ql.once.Do(func() {
		ql.cancel()
		_ = ql.ln.Close()
		_ = ql.tr.Close()
		_ = ql.udp.Close()
		ql.activeMu.Lock()
		qcs := make([]*qConn, 0, len(ql.activeByCN))
		for cn, qc := range ql.activeByCN {
			delete(ql.activeByCN, cn)
			qcs = append(qcs, qc)
		}
		raws := make([]quic.Connection, 0, len(ql.activeRawByCN))
		for cn, raw := range ql.activeRawByCN {
			delete(ql.activeRawByCN, cn)
			raws = append(raws, raw)
		}
		ql.activeMu.Unlock()
		for _, qc := range qcs {
			qc.closeInternal()
		}
		for _, raw := range raws {
			_ = raw.CloseWithError(0, "listener closed")
		}
	})
}

func (ql *qListener) acceptManaged(helloLen int) (*qConn, []byte, string, error) {
	for {
		var pc pendingConn
		select {
		case pc = <-ql.pendingCh:
		case err := <-ql.errCh:
			return nil, nil, "", err
		case <-ql.ctx.Done():
			return nil, nil, "", errors.New("listener closed")
		}
		if pc.conn.Context().Err() != nil {
			ql.activeMu.Lock()
			if ql.activeRawByCN[pc.peerCN] == pc.conn {
				delete(ql.activeRawByCN, pc.peerCN)
			}
			ql.activeMu.Unlock()
			continue // already closed or preempted before acceptManaged popped it
		}
		hctx, hcancel := context.WithTimeout(pc.conn.Context(), 10*time.Second)
		ctrlStream, err := pc.conn.AcceptStream(hctx)
		hcancel()
		if err != nil {
			_ = pc.conn.CloseWithError(1, "no control stream")
			ql.activeMu.Lock()
			if ql.activeRawByCN[pc.peerCN] == pc.conn {
				delete(ql.activeRawByCN, pc.peerCN)
			}
			ql.activeMu.Unlock()
			return nil, nil, "", err
		}
		_ = ctrlStream.SetReadDeadline(time.Now().Add(10 * time.Second))
		hbuf := make([]byte, helloLen)
		if _, err := io.ReadFull(ctrlStream, hbuf); err != nil {
			_ = pc.conn.CloseWithError(2, "bad hello")
			ql.activeMu.Lock()
			if ql.activeRawByCN[pc.peerCN] == pc.conn {
				delete(ql.activeRawByCN, pc.peerCN)
			}
			ql.activeMu.Unlock()
			return nil, nil, "", err
		}
		_ = ctrlStream.SetReadDeadline(time.Time{})

		qc := newQConn(pc.conn, nil, nil, true, ctrlStream)
		cn := pc.peerCN
		qc.onClose = func() {
			ql.activeMu.Lock()
			if ql.activeByCN[cn] == qc {
				delete(ql.activeByCN, cn)
			}
			if ql.activeRawByCN[cn] == pc.conn {
				delete(ql.activeRawByCN, cn)
			}
			ql.activeMu.Unlock()
		}

		ql.activeMu.Lock()
		if ql.activeRawByCN[cn] != pc.conn {
			ql.activeMu.Unlock()
			qc.closeWithCode(0x102, "superseded before ready")
			continue
		}
		ql.activeByCN[cn] = qc
		ql.activeMu.Unlock()
		return qc, hbuf, cn, nil
	}
}

func getConn(id uint64) *qConn {
	regMu.Lock()
	defer regMu.Unlock()
	return conns[id]
}

//export xm2v_quic_listen
func xm2v_quic_listen(addrC, caC, certC, keyC *C.char, errbuf *C.char, errlen C.size_t) C.uint64_t {
	ql, err := listenManaged(C.GoString(addrC), C.GoString(caC), C.GoString(certC), C.GoString(keyC))
	if err != nil {
		setErr(errbuf, errlen, err)
		return 0
	}
	id := nextID.Add(1)
	regMu.Lock()
	listeners[id] = ql
	regMu.Unlock()
	return C.uint64_t(id)
}

//export xm2v_quic_listener_close
func xm2v_quic_listener_close(lid C.uint64_t) {
	regMu.Lock()
	ql := listeners[uint64(lid)]
	delete(listeners, uint64(lid))
	regMu.Unlock()
	if ql != nil {
		ql.closeManaged()
	}
}

//export xm2v_quic_accept
func xm2v_quic_accept(lid C.uint64_t, helloOut unsafe.Pointer, helloLen C.size_t, peerCNBuf *C.char, peerCNLen C.size_t, errbuf *C.char, errlen C.size_t) C.uint64_t {
	regMu.Lock()
	ql := listeners[uint64(lid)]
	regMu.Unlock()
	if ql == nil {
		setErr(errbuf, errlen, errors.New("invalid listener"))
		return 0
	}
	qc, hbuf, peerCN, err := ql.acceptManaged(int(helloLen))
	if err != nil {
		setErr(errbuf, errlen, err)
		return 0
	}
	if peerCNBuf != nil && peerCNLen > 0 {
		if len(peerCN) >= int(peerCNLen) {
			qc.closeWithCode(4, "peer CN too long")
			setErr(errbuf, errlen, errors.New("peer CN exceeds buffer"))
			return 0
		}
		dst := unsafe.Slice((*byte)(unsafe.Pointer(peerCNBuf)), int(peerCNLen))
		copy(dst, peerCN)
		dst[len(peerCN)] = 0
	}
	if helloOut != nil && helloLen > 0 {
		dst := unsafe.Slice((*byte)(helloOut), int(helloLen))
		copy(dst, hbuf)
	}
	id := nextID.Add(1)
	regMu.Lock()
	conns[id] = qc
	regMu.Unlock()
	return C.uint64_t(id)
}

//export xm2v_quic_server_start
func xm2v_quic_server_start(cid C.uint64_t, helloAck unsafe.Pointer, helloLen C.size_t) C.int {
	qc := getConn(uint64(cid))
	if qc == nil {
		return -C.EBADF
	}
	ack := unsafe.Slice((*byte)(helloAck), int(helloLen))
	qc.ctrl.wmu.Lock()
	err := writeAll(qc.ctrl.s, ack)
	qc.ctrl.wmu.Unlock()
	if err != nil {
		qc.closeInternal()
		return -C.EPIPE
	}
	qc.startReaders()
	return 0
}

//export xm2v_quic_dial
func xm2v_quic_dial(addrC, sniC, caC, certC, keyC *C.char, helloSend unsafe.Pointer, helloAckOut unsafe.Pointer, helloLen C.size_t, errbuf *C.char, errlen C.size_t) C.uint64_t {
	addr := C.GoString(addrC)
	sni := C.GoString(sniC)
	if sni == "" {
		if h, _, err := net.SplitHostPort(addr); err == nil {
			sni = h
		}
	}
	tlsCfg, err := loadTLSConfig(C.GoString(caC), C.GoString(certC), C.GoString(keyC), false, sni)
	if err != nil {
		setErr(errbuf, errlen, err)
		return 0
	}
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		setErr(errbuf, errlen, err)
		return 0
	}
	tr := &quic.Transport{Conn: udpConn}
	raddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		_ = tr.Close()
		_ = udpConn.Close()
		setErr(errbuf, errlen, err)
		return 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := tr.Dial(ctx, raddr, tlsCfg, quicConfig())
	if err != nil {
		_ = tr.Close()
		_ = udpConn.Close()
		setErr(errbuf, errlen, err)
		return 0
	}
	ctrlStream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		_ = conn.CloseWithError(1, "open ctrl failed")
		_ = tr.Close()
		_ = udpConn.Close()
		setErr(errbuf, errlen, err)
		return 0
	}
	hsend := unsafe.Slice((*byte)(helloSend), int(helloLen))
	if err := writeAll(ctrlStream, hsend); err != nil {
		_ = conn.CloseWithError(2, "hello write failed")
		_ = tr.Close()
		_ = udpConn.Close()
		setErr(errbuf, errlen, err)
		return 0
	}
	_ = ctrlStream.SetReadDeadline(time.Now().Add(10 * time.Second))
	hack := make([]byte, int(helloLen))
	if _, err := io.ReadFull(ctrlStream, hack); err != nil {
		_ = conn.CloseWithError(3, "hello ack failed")
		_ = tr.Close()
		_ = udpConn.Close()
		setErr(errbuf, errlen, err)
		return 0
	}
	_ = ctrlStream.SetReadDeadline(time.Time{})
	if helloAckOut != nil && helloLen > 0 {
		dst := unsafe.Slice((*byte)(helloAckOut), int(helloLen))
		copy(dst, hack)
	}

	qc := newQConn(conn, udpConn, tr, false, ctrlStream)
	qc.startReaders()
	id := nextID.Add(1)
	regMu.Lock()
	conns[id] = qc
	regMu.Unlock()
	return C.uint64_t(id)
}

//export xm2v_quic_open_client_stream
func xm2v_quic_open_client_stream(connID C.uint64_t, clientID C.uint32_t) C.int {
	qc := getConn(uint64(connID))
	if qc == nil || clientID == 0 {
		return -C.EINVAL
	}
	cid := uint32(clientID)
	qc.mu.Lock()
	if _, exists := qc.streams[cid]; exists {
		qc.mu.Unlock()
		return 0
	}
	qc.mu.Unlock()

	s, err := qc.conn.OpenStreamSync(qc.ctx)
	if err != nil {
		return -C.EPIPE
	}
	qs := newQStream(qc.ctx, s)
	qc.mu.Lock()
	qc.streams[cid] = qs
	qc.mu.Unlock()
	go qc.readClientStream(qs, cid)

	if err := qs.enqueueWrite(qc.ctx, txItem{cid: cid, mtype: muxOpen}); err != nil {
		qc.mu.Lock()
		if qc.streams[cid] == qs {
			delete(qc.streams, cid)
		}
		qc.mu.Unlock()
		_ = s.Close()
		return -C.EPIPE
	}
	return 0
}

//export xm2v_quic_close_client_stream
func xm2v_quic_close_client_stream(connID C.uint64_t, clientID C.uint32_t) C.int {
	qc := getConn(uint64(connID))
	if qc == nil || clientID == 0 {
		return -C.EINVAL
	}
	cid := uint32(clientID)
	qc.mu.Lock()
	qs := qc.streams[cid]
	delete(qc.streams, cid)
	qc.mu.Unlock()
	if qs == nil {
		return 0
	}
	qs.closeWriter(qc.ctx, cid)
	return 0
}

//export xm2v_quic_send_frame
func xm2v_quic_send_frame(connID C.uint64_t, clientID, mtype C.uint32_t,
	a unsafe.Pointer, an C.size_t, b unsafe.Pointer, bn C.size_t, c unsafe.Pointer, cn C.size_t) C.int {
	qc := getConn(uint64(connID))
	if qc == nil {
		return -C.EBADF
	}
	cid := uint32(clientID)
	mt := uint32(mtype) & 0xff

	var qs *qStream
	if cid == 0 || mt == muxCtrl {
		qs = qc.ctrl
	} else {
		qc.mu.Lock()
		qs = qc.streams[cid]
		qc.mu.Unlock()
		if qs == nil && !qc.isServer {
			if rc := xm2v_quic_open_client_stream(connID, clientID); rc != 0 {
				return rc
			}
			qc.mu.Lock()
			qs = qc.streams[cid]
			qc.mu.Unlock()
		}
		if qs == nil {
			return -C.EPIPE
		}
	}

	/* Copy C slices before async enqueue onto the per-stream writer goroutine so caller memory
	 * can be freed immediately and slow streams NEVER block relay poll() or sibling streams! */
	var sa, sb, sc []byte
	if a != nil && an > 0 {
		sa = append([]byte(nil), unsafe.Slice((*byte)(a), int(an))...)
	}
	if b != nil && bn > 0 {
		sb = append([]byte(nil), unsafe.Slice((*byte)(b), int(bn))...)
	}
	if c != nil && cn > 0 {
		sc = append([]byte(nil), unsafe.Slice((*byte)(c), int(cn))...)
	}
	if err := qs.enqueueWrite(qc.ctx, txItem{cid: cid, mtype: mt, a: sa, b: sb, c: sc}); err != nil {
		return -C.EPIPE
	}
	return 0
}

//export xm2v_quic_recv_frame
func xm2v_quic_recv_frame(connID C.uint64_t, outCID, outMtype *C.uint32_t,
	buf unsafe.Pointer, capLen C.size_t, outLen *C.size_t) C.int {
	qc := getConn(uint64(connID))
	if qc == nil {
		return -C.EBADF
	}

	qc.rxMu.Lock()
	var f rxFrame
	have := false
	if qc.pending != nil {
		f = *qc.pending
		qc.pending = nil
		have = true
	}
	qc.rxMu.Unlock()

	if !have {
		// Strict priority for Stream 0 Control frames before data frames (zero HoL!)
		select {
		case f = <-qc.ctrlCh:
			have = true
		default:
		}
	}
	if !have {
		select {
		case f = <-qc.ctrlCh:
		case f = <-qc.dataCh:
		case <-qc.ctx.Done():
			// Drain any already-buffered frames before reporting EOF
			select {
			case f = <-qc.ctrlCh:
			default:
				select {
				case f = <-qc.dataCh:
				default:
					return -C.EPIPE
				}
			}
		}
	}

	if outCID != nil {
		*outCID = C.uint32_t(f.cid)
	}
	if outMtype != nil {
		*outMtype = C.uint32_t(f.mtype)
	}
	if outLen != nil {
		*outLen = C.size_t(len(f.payload))
	}
	if len(f.payload) > int(capLen) {
		qc.rxMu.Lock()
		fc := f
		qc.pending = &fc
		qc.rxMu.Unlock()
		return -C.EMSGSIZE
	}
	if len(f.payload) > 0 && buf != nil {
		dst := unsafe.Slice((*byte)(buf), len(f.payload))
		copy(dst, f.payload)
	}
	return 0
}

//export xm2v_quic_close
func xm2v_quic_close(connID C.uint64_t) {
	regMu.Lock()
	qc := conns[uint64(connID)]
	delete(conns, uint64(connID))
	regMu.Unlock()
	if qc != nil {
		qc.closeInternal()
	}
}

func main() {}
