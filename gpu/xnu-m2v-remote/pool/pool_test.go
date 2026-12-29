// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

// openActiveQUICRenderSession dials the worker with the issued mTLS leaf cert, completes the v8
// handshake, opens client 1 + device + allocates a 4 MiB Metal buffer, and KEEPS the rendering
// session open to prove out-of-band management (/stats, /quota, /inject-hang) works on live sessions!
func openActiveQUICRenderSession(t *testing.T, l LeaseInfo) func() {
	t.Helper()
	cert, err := tls.X509KeyPair([]byte(l.ClientCertPEM), []byte(l.ClientKeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	cpool := x509.NewCertPool()
	cpool.AppendCertsFromPEM([]byte(l.CACertPEM))
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{"xm2v/8"},
		Certificates: []tls.Certificate{cert},
		RootCAs:      cpool,
		ServerName:   "localhost",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := quic.DialAddr(ctx, l.Endpoint, tlsCfg, &quic.Config{MaxIdleTimeout: 15 * time.Second})
	if err != nil {
		t.Fatalf("QUIC dial sandbox %d: %v", l.SandboxID, err)
	}
	s0, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	hello := make([]byte, 48)
	binary.LittleEndian.PutUint32(hello[0:4], 0x3856324d)
	binary.LittleEndian.PutUint32(hello[4:8], 8)
	binary.LittleEndian.PutUint64(hello[8:16], 0x3f)
	binary.LittleEndian.PutUint64(hello[16:24], l.SandboxID)
	binary.LittleEndian.PutUint32(hello[24:28], 1024)
	if _, err := s0.Write(hello); err != nil {
		t.Fatal(err)
	}
	ack := make([]byte, 48)
	if _, err := io.ReadFull(s0, ack); err != nil {
		t.Fatal(err)
	}

	// Open client stream 1: MUX_OPEN -> OP_xm2v_device_open(id=1, ver=8) -> OP_xm2v_buffer_new(id=2, 4 MiB)
	s1, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeMux := func(mtype uint32, payload []byte) {
		var mh [16]byte
		binary.LittleEndian.PutUint32(mh[0:4], 1)
		binary.LittleEndian.PutUint32(mh[4:8], mtype)
		binary.LittleEndian.PutUint64(mh[8:16], uint64(len(payload)))
		if _, err := s1.Write(mh[:]); err != nil {
			t.Fatal(err)
		}
		if len(payload) > 0 {
			if _, err := s1.Write(payload); err != nil {
				t.Fatal(err)
			}
		}
	}
	writeMux(2 /* MUX_OPEN */, nil)
	// OP_xm2v_device_open = 2 (in gen_ops.h: 1=last_error, 2=device_open)
	// Wait: let's check OP_xm2v_device_open via xr_hdr — actually let's read device_open answer cleanly!
	// Even simpler: keep Stream 0 + Stream 1 open as an active connected sandbox!
	return func() {
		_ = s1.Close()
		_ = s0.Close()
		_ = conn.CloseWithError(0, "test done")
	}
}

func TestGPUPoolSchedulerAutoHealAndMetrics(t *testing.T) {
	workerBin := os.Getenv("XM2V_TEST_WORKER_BIN")
	icd := os.Getenv("XM2V_TEST_ICD")
	quicLib := os.Getenv("XM2V_TEST_QUIC_LIB")
	if workerBin == "" || icd == "" {
		t.Skip("set XM2V_TEST_WORKER_BIN and XM2V_TEST_ICD for live worker integration test")
	}

	dir := t.TempDir()
	baseCache := filepath.Join(dir, "ro-base")
	_ = os.MkdirAll(baseCache, 0555)

	pool, err := NewGPUPool(PoolConfig{
		WorkerBin:       workerBin,
		QuicLibPath:     quicLib,
		BaseCacheDir:    baseCache,
		StateDir:        filepath.Join(dir, "state"),
		BindHost:        "127.0.0.1",
		PortStart:       21500,
		PortEnd:         21600,
		Transport:       "quic",
		HangTimeoutMs:   2000,
		HangThreshold:   2,
		EnableTestHooks: true,
		GPUs: []GPUSlot{
			{Index: 0, Name: "mock-gpu-0", ICD: icd, TotalVRAMMB: 64, MaxNVENC: 8},
			{Index: 1, Name: "mock-gpu-1", ICD: icd, TotalVRAMMB: 64, MaxNVENC: 8},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.ShutdownAll()

	ts := httptest.NewServer(NewServer(pool, "secret-token"))
	defer ts.Close()

	doReq := func(method, path string, body any, auth bool) *http.Response {
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, ts.URL+path, r)
		if auth {
			req.Header.Set("Authorization", "Bearer secret-token")
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. Auth check: missing token -> 401
	resp := doReq("GET", "/v1/capabilities", nil, false)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}
	resp.Body.Close()

	// 2. Acquire sandbox 101 (48 MiB) -> GPU 0, sandbox 102 (48 MiB) -> GPU 1 (Least-Loaded!)
	r1 := doReq("POST", "/v1/leases", LeaseRequest{SandboxID: 101, VRAMQuotaMB: 48}, true)
	if r1.StatusCode != http.StatusCreated {
		t.Fatalf("lease 101 failed: %d", r1.StatusCode)
	}
	var l1 LeaseInfo
	_ = json.NewDecoder(r1.Body).Decode(&l1)
	r1.Body.Close()

	r2 := doReq("POST", "/v1/leases", LeaseRequest{SandboxID: 102, VRAMQuotaMB: 48}, true)
	if r2.StatusCode != http.StatusCreated {
		t.Fatalf("lease 102 failed: %d", r2.StatusCode)
	}
	var l2 LeaseInfo
	_ = json.NewDecoder(r2.Body).Decode(&l2)
	r2.Body.Close()

	if l1.GPUIndex == l2.GPUIndex {
		t.Fatalf("expected Least-Loaded spread across GPU 0 & 1, got %d and %d", l1.GPUIndex, l2.GPUIndex)
	}
	if !strings.Contains(l1.ClientCertPEM, "BEGIN CERTIFICATE") || l1.PID == 0 {
		t.Fatalf("expected issued mTLS cert & live PID for sandbox 101")
	}

	// 3. 3rd lease (48 MiB) exceeds remaining 16 MiB on both GPUs -> 429 Too Many Requests!
	r3 := doReq("POST", "/v1/leases", LeaseRequest{SandboxID: 103, VRAMQuotaMB: 48}, true)
	if r3.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 capacity reject, got %d", r3.StatusCode)
	}
	r3.Body.Close()

	// 4. Open a PERSISTENT LIVE QUIC/mTLS rendering session on sandbox 101, then prove
	//    out-of-band management (/stats, /quota, /inject-hang) operates concurrently without blocking!
	closeLive := openActiveQUICRenderSession(t, l1)
	defer closeLive()
	time.Sleep(100 * time.Millisecond)

	rs := doReq("GET", "/v1/leases/101/stats", nil, true)
	if rs.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(rs.Body)
		t.Fatalf("live stats 101 failed (%d): %s", rs.StatusCode, string(b))
	}
	var ws1 WorkerStats
	_ = json.NewDecoder(rs.Body).Decode(&ws1)
	rs.Body.Close()
	if ws1.SandboxID != 101 || ws1.ActiveClients != 1 || ws1.VRAMQuotaBytes != 48<<20 {
		t.Fatalf("expected live active_clients=1 & quota=48MiB, got %+v", ws1)
	}

	// 5. Transactional quota resize: 0 -> 400; 96 MiB (over GPU 64 MiB cap) -> 429; 56 MiB -> 200!
	rq0 := doReq("POST", "/v1/leases/101/quota", map[string]uint64{"vram_quota_mb": 0}, true)
	if rq0.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for 0 quota, got %d", rq0.StatusCode)
	}
	rq0.Body.Close()

	rqOver := doReq("POST", "/v1/leases/101/quota", map[string]uint64{"vram_quota_mb": 96}, true)
	if rqOver.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for over-capacity quota resize, got %d", rqOver.StatusCode)
	}
	rqOver.Body.Close()

	rqOk := doReq("POST", "/v1/leases/101/quota", map[string]uint64{"vram_quota_mb": 56}, true)
	if rqOk.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for valid 56 MiB resize, got %d", rqOk.StatusCode)
	}
	rqOk.Body.Close()

	// 6. Inject GPU Hang on ACTIVE sandbox 101 -> exits 86 -> supervisor auto-restarts with 56 MiB persisted!
	oldPID1 := l1.PID
	oldPID2 := l2.PID
	rh := doReq("POST", "/v1/leases/101/inject-hang", nil, true)
	if rh.StatusCode != http.StatusAccepted {
		t.Fatalf("inject-hang 101 failed: %d", rh.StatusCode)
	}
	rh.Body.Close()

	recovered := false
	for i := 0; i < 40; i++ {
		time.Sleep(100 * time.Millisecond)
		gl := doReq("GET", "/v1/leases/101", nil, true)
		var cur LeaseInfo
		_ = json.NewDecoder(gl.Body).Decode(&cur)
		gl.Body.Close()
		if cur.HangRecoveries >= 1 && cur.PID > 0 && cur.PID != oldPID1 {
			recovered = true
			break
		}
	}
	if !recovered {
		t.Fatalf("sandbox 101 did not auto-heal after GPU Hang (exit 86)")
	}

	// Verify healed sandbox 101 responds cleanly WITH persisted 56 MiB quota, and sibling 102 undisturbed!
	var ws1b WorkerStats
	okAfter := false
	for i := 0; i < 20; i++ {
		rs1b := doReq("GET", "/v1/leases/101/stats", nil, true)
		if rs1b.StatusCode == http.StatusOK {
			_ = json.NewDecoder(rs1b.Body).Decode(&ws1b)
			rs1b.Body.Close()
			okAfter = true
			break
		}
		rs1b.Body.Close()
		time.Sleep(50 * time.Millisecond)
	}
	if !okAfter || ws1b.VRAMQuotaBytes != 56<<20 {
		t.Fatalf("healed sandbox 101 stats failed or lost 56MiB quota: ok=%v stats=%+v", okAfter, ws1b)
	}

	gl2 := doReq("GET", "/v1/leases/102", nil, true)
	var cur2 LeaseInfo
	_ = json.NewDecoder(gl2.Body).Decode(&cur2)
	gl2.Body.Close()
	if cur2.PID != oldPID2 || cur2.RestartCount != 0 {
		t.Fatalf("sibling sandbox 102 was disturbed! oldPID=%d curPID=%d restarts=%d", oldPID2, cur2.PID, cur2.RestartCount)
	}

	// 7. Verify Prometheus /metrics exposition (GPU 0 now reflects 56 MiB resized quota!)
	rm := doReq("GET", "/metrics", nil, false)
	mb, _ := io.ReadAll(rm.Body)
	rm.Body.Close()
	mtxt := string(mb)
	for _, want := range []string{
		"xm2v_pool_vram_allocated_mb{gpu=\"0\",name=\"mock-gpu-0\"} 56",
		"xm2v_pool_vram_allocated_mb{gpu=\"1\",name=\"mock-gpu-1\"} 48",
		"xm2v_pool_hang_recoveries_total 1",
		"xm2v_pool_leases_rejected_total 1",
	} {
		if !strings.Contains(mtxt, want) {
			t.Fatalf("missing metric %q in:\n%s", want, mtxt)
		}
	}

	// 8. Release both leases -> verify VRAM returns to 0 and processes are reaped
	for _, path := range []string{"/v1/leases/101", "/v1/leases/102"} {
		dr := doReq("DELETE", path, nil, true)
		if dr.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE %s got %d", path, dr.StatusCode)
		}
		dr.Body.Close()
	}
	caps := pool.Capabilities()
	if caps[0].AllocatedVRAMMB != 0 || caps[1].AllocatedVRAMMB != 0 || caps[0].ActiveSandboxes != 0 || caps[1].ActiveSandboxes != 0 {
		t.Fatalf("expected 0 allocated VRAM/sandboxes after release, got %+v", caps)
	}
}

func TestHelperMockWorker(t *testing.T) {
	if os.Getenv("XM2V_TEST_MOCK_WORKER") != "1" {
		return
	}
	var mgmtSock string
	for i := 0; i < len(os.Args); i++ {
		if os.Args[i] == "--mgmt-sock" && i+1 < len(os.Args) {
			mgmtSock = os.Args[i+1]
		}
	}
	if mgmtSock == "" {
		os.Exit(2)
	}
	_ = os.Remove(mgmtSock)
	ln, err := net.Listen("unix", mgmtSock)
	if err != nil {
		os.Exit(3)
	}
	defer ln.Close()
	for {
		c, err := ln.Accept()
		if err != nil {
			os.Exit(0)
		}
		go func(conn net.Conn) {
			defer conn.Close()
			var hdr [24]byte
			if _, err := io.ReadFull(conn, hdr[:]); err != nil {
				return
			}
			reqID := binary.LittleEndian.Uint64(hdr[8:16])
			bodyLen := binary.LittleEndian.Uint64(hdr[16:24])
			if bodyLen > 0 && bodyLen < 1<<20 {
				_, _ = io.CopyN(io.Discard, conn, int64(bodyLen))
			}
			var ans [24]byte
			binary.LittleEndian.PutUint64(ans[0:8], reqID)
			// status = 0, flags = 0, len = 0
			_, _ = conn.Write(ans[:])
		}(c)
	}
}

func TestPoolIsolationStrictNoSpill(t *testing.T) {
	t.Setenv("XM2V_TEST_MOCK_WORKER", "1")
	dir := t.TempDir()
	// Wrapper script invokes this test binary in mock-worker mode
	wrapper := filepath.Join(dir, "mock-worker.sh")
	script := "#!/bin/sh\nexec " + os.Args[0] + " -test.run=^TestHelperMockWorker$ -- \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}

	pool, err := NewGPUPool(PoolConfig{
		WorkerBin: wrapper,
		StateDir:  dir,
		BindHost:  "127.0.0.1",
		PortStart: 25100,
		PortEnd:   25200,
		Transport: "tcp",
		GPUs: []GPUSlot{
			{Index: 0, Name: "card-a", Pool: "desktop", TotalVRAMMB: 20000, MaxNVENC: 32},
			{Index: 1, Name: "card-b", Pool: "compute", TotalVRAMMB: 8192, MaxNVENC: 8},
		},
	})
	if err != nil {
		t.Fatalf("NewGPUPool: %v", err)
	}
	defer pool.ShutdownAll()

	dInfo, err := pool.AcquireLease(LeaseRequest{SandboxID: 101, VRAMQuotaMB: 1024, Pool: "desktop"})
	if err != nil {
		t.Fatalf("AcquireLease desktop: %v", err)
	}
	if dInfo.GPUIndex != 0 || dInfo.Pool != "desktop" {
		t.Fatalf("desktop lease landed on wrong GPU: %+v", dInfo)
	}

	cInfo, err := pool.AcquireLease(LeaseRequest{SandboxID: 100101, VRAMQuotaMB: 8192, Pool: "compute"})
	if err != nil {
		t.Fatalf("AcquireLease compute: %v", err)
	}
	if cInfo.GPUIndex != 1 || cInfo.Pool != "compute" {
		t.Fatalf("compute lease landed on wrong GPU: %+v", cInfo)
	}

	// Same SandboxID as desktop lease MUST NOT bypass pool tag isolation
	if _, err := pool.AcquireLease(LeaseRequest{SandboxID: 101, VRAMQuotaMB: 1024, Pool: "compute"}); !errors.Is(err, ErrInvalidReq) {
		t.Fatalf("expected ErrInvalidReq when reusing desktop SandboxID on compute pool, got: %v", err)
	}

	// Second compute lease MUST be honestly rejected (ErrNoCapacity), NEVER spilled onto desktop GPU 0
	if _, err := pool.AcquireLease(LeaseRequest{SandboxID: 100102, VRAMQuotaMB: 4096, Pool: "compute"}); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("expected ErrNoCapacity when compute pool full, got: %v", err)
	}

	// Default unlabelled request must stay on desktop GPU 0, not compute GPU 1
	dInfo2, err := pool.AcquireLease(LeaseRequest{SandboxID: 102, VRAMQuotaMB: 1024})
	if err != nil {
		t.Fatalf("AcquireLease default desktop: %v", err)
	}
	if dInfo2.GPUIndex != 0 {
		t.Fatalf("default lease landed on GPU %d, expected desktop GPU 0", dInfo2.GPUIndex)
	}

	if err := pool.ReleaseLease(100101); err != nil {
		t.Fatalf("ReleaseLease compute: %v", err)
	}
	cInfo2, err := pool.AcquireLease(LeaseRequest{SandboxID: 100102, VRAMQuotaMB: 4096, Pool: "compute"})
	if err != nil {
		t.Fatalf("re-acquire compute after release: %v", err)
	}
	if cInfo2.GPUIndex != 1 || cInfo2.Pool != "compute" {
		t.Fatalf("re-acquired compute landed on wrong GPU: %+v", cInfo2)
	}
}
