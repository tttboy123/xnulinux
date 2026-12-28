// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"bytes"
	"io"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

func genTestPKI(t *testing.T, dir string) (caFile, srvCert, srvKey, cliCert, cliKey, badCert, badKey string) {
	t.Helper()
	makeCert := func(cn string, isCA bool, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey, string, string) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(time.Now().UnixNano()),
			Subject:               pkix.Name{CommonName: cn},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			BasicConstraintsValid: true,
			IsCA:                  isCA,
			IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
			DNSNames:              []string{"localhost", cn},
			KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		if isCA {
			tmpl.KeyUsage |= x509.KeyUsageCertSign
			parent = tmpl
			parentKey = k
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &k.PublicKey, parentKey)
		if err != nil {
			t.Fatal(err)
		}
		certObj, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		cp := filepath.Join(dir, cn+".crt")
		kp := filepath.Join(dir, cn+".key")
		_ = os.WriteFile(cp, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600)
		kder, _ := x509.MarshalECPrivateKey(k)
		_ = os.WriteFile(kp, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder}), 0600)
		return certObj, k, cp, kp
	}
	ca, caK, caF, _ := makeCert("xm2v-ca", true, nil, nil)
	_, _, sC, sK := makeCert("xm2v-server", false, ca, caK)
	_, _, cC, cK := makeCert("sandbox-42", false, ca, caK)
	_, _, bC, bK := makeCert("untrusted-client", true, nil, nil)
	return caF, sC, sK, cC, cK, bC, bK
}

func TestQUICMultiStreamAndMTLS(t *testing.T) {
	dir := t.TempDir()
	ca, sC, sK, cC, cK, bC, bK := genTestPKI(t, dir)

	srvTLS, err := loadTLSConfig(ca, sC, sK, true, "")
	if err != nil {
		t.Fatal(err)
	}
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	tr := &quic.Transport{Conn: udp}
	defer tr.Close()
	ln, err := tr.Listen(srvTLS, quicConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := udp.LocalAddr().String()

	// 1. Untrusted client cert MUST fail mTLS handshake (TLS 1.3 client auth error arrives on server verify / first stream read)
	badTLS, err := loadTLSConfig(ca, bC, bK, false, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	ctxBad, cancelBad := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelBad()
	if c, err := quic.DialAddr(ctxBad, addr, badTLS, quicConfig()); err == nil {
		s, serr := c.OpenStreamSync(ctxBad)
		if serr == nil {
			var b [1]byte
			_, serr = s.Read(b[:])
		}
		_ = c.CloseWithError(0, "done")
		if serr == nil {
			t.Fatalf("expected untrusted mTLS client to be rejected")
		}
	}

	// 2. Valid mTLS client: Stream 0 priority + per-client streams concurrently under -race
	srvDone := make(chan error, 1)
	clientDone := make(chan struct{})
	go func() {
		conn, err := ln.Accept(context.Background())
		if err != nil {
			srvDone <- err
			return
		}
		if cn := conn.ConnectionState().TLS.PeerCertificates[0].Subject.CommonName; cn != "sandbox-42" {
			srvDone <- err
			return
		}
		s0, err := conn.AcceptStream(context.Background())
		if err != nil {
			srvDone <- err
			return
		}
		var h [5]byte
		if _, err := io.ReadFull(s0, h[:]); err != nil {
			srvDone <- err
			return
		}
		if _, err := s0.Write([]byte("OK")); err != nil {
			srvDone <- err
			return
		}
		qc := newQConn(conn, nil, nil, true, s0)
		defer qc.closeInternal()
		qc.startReaders()
		// Echo back 1 ctrl frame + 2 chunked data frames (5 MiB = 4 MiB + 1 MiB)
		for i := 0; i < 3; i++ {
			var f rxFrame
			select {
			case f = <-qc.ctrlCh:
			case f = <-qc.dataCh:
			case <-time.After(5 * time.Second):
				srvDone <- context.DeadlineExceeded
				return
			}
			var qs *qStream
			if f.cid == 0 {
				qs = qc.ctrl
			} else {
				qc.mu.Lock()
				qs = qc.streams[f.cid]
				qc.mu.Unlock()
			}
			if err := qs.writeMux(f.cid, f.mtype, f.payload, nil, nil); err != nil {
				srvDone <- err
				return
			}
		}
		<-clientDone
		srvDone <- nil
	}()

	cliTLS, err := loadTLSConfig(ca, cC, cK, false, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	c, err := quic.DialAddr(context.Background(), addr, cliTLS, quicConfig())
	if err != nil {
		t.Fatal(err)
	}
	s0, err := c.OpenStreamSync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s0.Write([]byte("HELLO")); err != nil {
		t.Fatal(err)
	}
	var okb [2]byte
	if _, err := io.ReadFull(s0, okb[:]); err != nil {
		t.Fatal(err)
	}
	cqc := newQConn(c, nil, nil, false, s0)
	defer cqc.closeInternal()
	cqc.startReaders()

	s1, err := c.OpenStreamSync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	qs1 := newQStream(cqc.ctx, s1)
	cqc.mu.Lock()
	cqc.streams[7] = qs1
	cqc.mu.Unlock()
	go cqc.readClientStream(qs1, 7)

	big := bytes.Repeat([]byte{0xAB}, 5<<20) // > 4 MiB triggers chunking!
	if err := qs1.writeMux(7, muxData, big, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := cqc.ctrl.writeMux(0, muxCtrl, []byte("ping-ctrl"), nil, nil); err != nil {
		t.Fatal(err)
	}

	select {
	case cf := <-cqc.ctrlCh:
		if string(cf.payload) != "ping-ctrl" {
			t.Fatalf("bad ctrl echo: %q", cf.payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ctrl echo timeout")
	}

	// Reassemble chunked 5 MiB reply on dataCh
	got := 0
	for got < len(big) {
		select {
		case df := <-cqc.dataCh:
			got += len(df.payload)
		case <-time.After(5 * time.Second):
			t.Fatalf("data echo timeout got=%d", got)
		}
	}
	close(clientDone)
	if err := <-srvDone; err != nil {
		t.Fatal(err)
	}
}

func TestQUICFastRebootPreemption(t *testing.T) {
	dir := t.TempDir()
	ca, sC, sK, cC, cK, _, _ := genTestPKI(t, dir)

	ql, err := listenManaged("127.0.0.1:0", ca, sC, sK)
	if err != nil {
		t.Fatal(err)
	}
	defer ql.closeManaged()
	addr := ql.udp.LocalAddr().String()

	cliTLS, err := loadTLSConfig(ca, cC, cK, false, "localhost")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate server.c sequential single-sandbox accept loop:
	// accept conn -> startReaders -> block reading until EOF -> close -> accept next conn
	sessionCount := make(chan int, 2)
	srvErr := make(chan error, 1)
	go func() {
		for i := 1; i <= 2; i++ {
			qc, h, cn, err := ql.acceptManaged(5)
			if err != nil {
				srvErr <- err
				return
			}
			if cn != "sandbox-42" || string(h) != "HELLO" {
				qc.closeInternal()
				srvErr <- err
				return
			}
			if err := writeAll(qc.ctrl.s, []byte("ACKOK")); err != nil {
				qc.closeInternal()
				srvErr <- err
				return
			}
			qc.startReaders()
			sessionCount <- i
			if i == 1 {
				// Block waiting for session 1 to end (simulates serve_sandbox blocked in recv_frame)
				<-qc.ctx.Done()
				qc.closeInternal()
			} else {
				// Session 2: echo 1 ctrl frame to prove immediate live RPC
				select {
				case f := <-qc.ctrlCh:
					_ = qc.ctrl.writeMux(0, muxCtrl, f.payload, nil, nil)
				case <-time.After(2 * time.Second):
					qc.closeInternal()
					srvErr <- context.DeadlineExceeded
					return
				}
				<-qc.ctx.Done()
				qc.closeInternal()
			}
		}
		srvErr <- nil
	}()

	// Client 1 connects cleanly and then goes silent WITHOUT closing (simulating SIGKILL of Firecracker VM!)
	c1, err := quic.DialAddr(context.Background(), addr, cliTLS, quicConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer c1.CloseWithError(0, "test-cleanup")
	s1, err := c1.OpenStreamSync(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s1.Write([]byte("HELLO")); err != nil {
		t.Fatal(err)
	}
	var ack1 [5]byte
	if _, err := io.ReadFull(s1, ack1[:]); err != nil {
		t.Fatal(err)
	}
	if got := <-sessionCount; got != 1 {
		t.Fatalf("expected session 1, got %d", got)
	}

	// Client 2 (rebooted sandbox-42, valid mTLS cert) dials immediately while Client 1 is still silent!
	start := time.Now()
	dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer dcancel()
	c2, err := quic.DialAddr(dctx, addr, cliTLS, quicConfig())
	if err != nil {
		t.Fatalf("fast-reboot client 2 dial failed (no preemption): %v", err)
	}
	defer c2.CloseWithError(0, "done")
	s2, err := c2.OpenStreamSync(dctx)
	if err != nil {
		t.Fatalf("client 2 open ctrl stream failed: %v", err)
	}
	if _, err := s2.Write([]byte("HELLO")); err != nil {
		t.Fatal(err)
	}
	_ = s2.SetReadDeadline(time.Now().Add(2 * time.Second))
	var ack2 [5]byte
	if _, err := io.ReadFull(s2, ack2[:]); err != nil {
		t.Fatalf("fast-reboot client 2 hello ack timed out after %v (stale session 1 not preempted): %v", time.Since(start), err)
	}
	_ = s2.SetReadDeadline(time.Time{})

	cqc2 := newQConn(c2, nil, nil, false, s2)
	cqc2.startReaders()
	if err := cqc2.ctrl.writeMux(0, muxCtrl, []byte("reboot-ok"), nil, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-cqc2.ctrlCh:
		if string(f.payload) != "reboot-ok" {
			t.Fatalf("bad echo: %q", f.payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("client 2 ctrl echo timeout")
	}
	elapsed := time.Since(start)
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("preemption too slow: %v", elapsed)
	}
	cqc2.closeInternal()
	if err := <-srvErr; err != nil {
		t.Fatal(err)
	}
}

func TestQUICDifferentTenantCannotPreempt(t *testing.T) {
	dir := t.TempDir()
	// Create CA + server + sandbox-42 + sandbox-99
	makeCert := func(cn string, isCA bool, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey, string, string) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(time.Now().UnixNano()),
			Subject:               pkix.Name{CommonName: cn},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			BasicConstraintsValid: true,
			IsCA:                  isCA,
			IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
			DNSNames:              []string{"localhost", cn},
			KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		if isCA {
			tmpl.KeyUsage |= x509.KeyUsageCertSign
			parent = tmpl
			parentKey = k
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &k.PublicKey, parentKey)
		if err != nil {
			t.Fatal(err)
		}
		certObj, _ := x509.ParseCertificate(der)
		cp := filepath.Join(dir, cn+".crt")
		kp := filepath.Join(dir, cn+".key")
		_ = os.WriteFile(cp, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600)
		kder, _ := x509.MarshalECPrivateKey(k)
		_ = os.WriteFile(kp, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder}), 0600)
		return certObj, k, cp, kp
	}
	ca, caK, caF, _ := makeCert("xm2v-ca", true, nil, nil)
	_, _, sC, sK := makeCert("xm2v-server", false, ca, caK)
	_, _, c42, k42 := makeCert("sandbox-42", false, ca, caK)
	_, _, c99, k99 := makeCert("sandbox-99", false, ca, caK)

	ql, err := listenManaged("127.0.0.1:0", caF, sC, sK)
	if err != nil {
		t.Fatal(err)
	}
	defer ql.closeManaged()
	addr := ql.udp.LocalAddr().String()

	tls42, _ := loadTLSConfig(caF, c42, k42, false, "localhost")
	tls99, _ := loadTLSConfig(caF, c99, k99, false, "localhost")

	srvDone := make(chan error, 1)
	go func() {
		qc, _, cn, err := ql.acceptManaged(5)
		if err != nil || cn != "sandbox-42" {
			srvDone <- context.Canceled
			return
		}
		_ = writeAll(qc.ctrl.s, []byte("ACK42"))
		qc.startReaders()
		// Wait for ctrl ping AFTER sandbox-99 tries to dial
		select {
		case f := <-qc.ctrlCh:
			_ = qc.ctrl.writeMux(0, muxCtrl, f.payload, nil, nil)
		case <-qc.ctx.Done():
			srvDone <- context.DeadlineExceeded
			return
		case <-time.After(2 * time.Second):
			srvDone <- context.DeadlineExceeded
			return
		}
		<-qc.ctx.Done()
		qc.closeInternal()
		srvDone <- nil
	}()

	c1, err := quic.DialAddr(context.Background(), addr, tls42, quicConfig())
	if err != nil {
		t.Fatal(err)
	}
	s1, _ := c1.OpenStreamSync(context.Background())
	_, _ = s1.Write([]byte("HELLO"))
	var a1 [5]byte
	_, _ = io.ReadFull(s1, a1[:])
	cqc1 := newQConn(c1, nil, nil, false, s1)
	cqc1.startReaders()

	// sandbox-99 dials same listener — MUST NOT preempt active sandbox-42!
	c2, err := quic.DialAddr(context.Background(), addr, tls99, quicConfig())
	if err == nil {
		defer c2.CloseWithError(0, "cleanup")
	}
	time.Sleep(100 * time.Millisecond)

	// sandbox-42 MUST still be alive and respond to ctrl RPC!
	if err := cqc1.ctrl.writeMux(0, muxCtrl, []byte("still-alive"), nil, nil); err != nil {
		t.Fatalf("sandbox-42 was unexpectedly preempted: %v", err)
	}
	select {
	case f := <-cqc1.ctrlCh:
		if string(f.payload) != "still-alive" {
			t.Fatalf("bad reply: %q", f.payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sandbox-42 stopped responding after different-tenant dial")
	}
	cqc1.closeInternal()
	if err := <-srvDone; err != nil {
		t.Fatal(err)
	}
}

func TestQUICListenerCloseWithActiveConnNoDeadlock(t *testing.T) {
	dir := t.TempDir()
	ca, sC, sK, cC, cK, _, _ := genTestPKI(t, dir)
	ql, err := listenManaged("127.0.0.1:0", ca, sC, sK)
	if err != nil {
		t.Fatal(err)
	}
	addr := ql.udp.LocalAddr().String()
	cliTLS, _ := loadTLSConfig(ca, cC, cK, false, "localhost")

	accepted := make(chan *qConn, 1)
	go func() {
		qc, _, _, err := ql.acceptManaged(5)
		if err == nil {
			_ = writeAll(qc.ctrl.s, []byte("ACKOK"))
			qc.startReaders()
			accepted <- qc
		}
	}()

	c1, err := quic.DialAddr(context.Background(), addr, cliTLS, quicConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer c1.CloseWithError(0, "done")
	s1, _ := c1.OpenStreamSync(context.Background())
	_, _ = s1.Write([]byte("HELLO"))
	var ack [5]byte
	_, _ = io.ReadFull(s1, ack[:])
	<-accepted

	// Calling closeManaged() while an active connection exists in activeByCN MUST NOT deadlock!
	done := make(chan struct{})
	go func() {
		ql.closeManaged()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ql.closeManaged() deadlocked with active connection")
	}
}
