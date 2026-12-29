// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type Server struct {
	pool   *GPUPool
	webrtc *WebRTCGateway
	token  string
	mux    *http.ServeMux
}

func NewServer(pool *GPUPool, token string) *Server {
	return NewServerWithWebRTC(pool, nil, token)
}

func NewServerWithWebRTC(pool *GPUPool, rtc *WebRTCGateway, token string) *Server {
	s := &Server{pool: pool, webrtc: rtc, token: token, mux: http.NewServeMux()}
	s.mux.HandleFunc("/v1/capabilities", s.withAuth(s.handleCapabilities))
	s.mux.HandleFunc("/v1/leases", s.withAuth(s.handleLeases))
	s.mux.HandleFunc("/v1/leases/", s.withAuth(s.handleLeaseItem))
	s.mux.HandleFunc("/v1/cache/", s.withAuth(s.handleCache))
	s.mux.HandleFunc("/metrics", s.handleMetrics)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if got != s.token {
				http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
				return
			}
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleCapabilities(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"transport":       s.pool.cfg.Transport,
		"gpus":            s.pool.Capabilities(),
		"worker_restarts": s.pool.totalRestarts.Load(),
		"hang_recoveries": s.pool.totalHangRecovs.Load(),
	})
}

func (s *Server) handleLeases(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req LeaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	info, err := s.pool.AcquireLease(req)
	if err != nil {
		if errors.Is(err, ErrNoCapacity) {
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": err.Error()})
			return
		}
		if errors.Is(err, ErrInvalidReq) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, info)
}

func (s *Server) handleLeaseItem(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/leases/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.NotFound(w, r)
		return
	}
	sid, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid sandbox_id"})
		return
	}

	if len(parts) == 1 {
		switch r.Method {
		case http.MethodGet:
			info, err := s.pool.GetLease(sid)
			if errors.Is(err, ErrLeaseNotFound) {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, http.StatusOK, info)
		case http.MethodDelete:
			if err := s.pool.ReleaseLease(sid); errors.Is(err, ErrLeaseNotFound) {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}

	// Long-lived streaming & WebRTC endpoints (do not clamp to 5s RPC timeout)
	if parts[1] == "stream" && len(parts) >= 3 && parts[2] == "h264" {
		s.handleStreamH264(sid, w, r)
		return
	}
	if parts[1] == "webrtc" {
		if s.webrtc == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "webrtc gateway disabled"})
			return
		}
		if len(parts) == 2 && r.Method == http.MethodGet {
			s.webrtc.HandleViewerHTML(sid, w, r)
			return
		}
		if len(parts) >= 3 && parts[2] == "offer" {
			hub, err := s.pool.GetOrCreateStreamHub(sid)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			s.webrtc.HandleOffer(hub, w, r)
			return
		}
		http.NotFound(w, r)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	switch parts[1] {
	case "stats":
		stCode, data, err := s.pool.CallWorkerCtrl(ctx, sid, ctrlStatsReq, nil)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		if stCode != 0 {
			writeJSON(w, http.StatusBadGateway, map[string]any{"status": stCode})
			return
		}
		ws, err := ParseWorkerStats(data)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, ws)

	case "quota":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var qreq struct {
			VRAMQuotaMB uint64 `json:"vram_quota_mb"`
		}
		if err := json.NewDecoder(r.Body).Decode(&qreq); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := s.pool.ResizeQuota(ctx, sid, qreq.VRAMQuotaMB); err != nil {
			if errors.Is(err, ErrInvalidReq) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			if errors.Is(err, ErrNoCapacity) {
				writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": err.Error()})
				return
			}
			if errors.Is(err, ErrLeaseNotFound) {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sandbox_id": sid, "vram_quota_mb": qreq.VRAMQuotaMB})

	case "mode":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var mreq struct {
			Mode  string  `json:"mode"`
			Flags *uint64 `json:"flags,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&mreq); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var flags uint64
		if mreq.Flags != nil {
			flags = *mreq.Flags
		} else {
			switch mreq.Mode {
			case "force_readback", "readback", "fallback":
				flags = xm2vModeForceRB
			case "remote_present", "zero_copy", "default":
				flags = xm2vModeZeroRBSurf
			default:
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "mode must be remote_present or force_readback"})
				return
			}
		}
		if err := s.pool.SetWorkerMode(ctx, sid, flags); err != nil {
			if errors.Is(err, ErrLeaseNotFound) {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"sandbox_id": sid, "mode_flags": flags})

	case "inject-hang":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body := make([]byte, 8)
		binary.LittleEndian.PutUint32(body[0:4], 2)
		stCode, _, err := s.pool.CallWorkerCtrl(ctx, sid, ctrlInjectHang, body)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		if stCode != 0 {
			writeJSON(w, http.StatusForbidden, map[string]any{"status": stCode})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"sandbox_id": sid, "injected": true})

	case "screenshot":
		body := make([]byte, 16)
		binary.LittleEndian.PutUint32(body[0:4], 1)  // JPEG
		binary.LittleEndian.PutUint32(body[4:8], 85) // quality
		stCode, data, err := s.pool.CallWorkerCtrl(ctx, sid, ctrlScreenshotReq, body)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		if stCode != 0 || len(data) <= 24 {
			writeJSON(w, http.StatusNotFound, map[string]any{"status": stCode})
			return
		}
		w.Header().Set("Content-Type", "image/jpeg")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data[24:])

	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handleStreamH264(sid uint64, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	hub, err := s.pool.GetOrCreateStreamHub(sid)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	q := r.URL.Query()
	parseU32 := func(k string, def uint32) uint32 {
		if v := q.Get(k); v != "" {
			if n, err := strconv.ParseUint(v, 10, 32); err == nil {
				return uint32(n)
			}
		}
		return def
	}
	opts := StreamStartOpts{
		FPS:         parseU32("fps", 60),
		BitrateKbps: parseU32("bitrate_kbps", 4000),
		Width:       parseU32("width", 0),
		Height:      parseU32("height", 0),
		GraceMs:     parseU32("grace_ms", 5000),
	}
	subCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	ch, unsub, sessID, err := hub.Subscribe(subCtx, opts)
	cancel()
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	defer unsub()

	w.Header().Set("Content-Type", "video/H264")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-XM2V-Session-ID", strconv.FormatUint(sessID, 10))
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	_ = rc.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case au, ok := <-ch:
			if !ok {
				return
			}
			_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if _, err := w.Write(au.Data); err != nil {
				return
			}
			_ = rc.Flush()
		}
	}
}

func (s *Server) handleCache(w http.ResponseWriter, r *http.Request) {
	action := strings.Trim(strings.TrimPrefix(r.URL.Path, "/v1/cache/"), "/")
	switch action {
	case "status":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, s.pool.cacheMgr.Status())
	case "freeze":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			SandboxID     uint64 `json:"sandbox_id"`
			SourceDir     string `json:"source_dir,omitempty"`
			Version       string `json:"version"`
			DriverVersion string `json:"driver_version,omitempty"`
			ImageTag      string `json:"image_tag,omitempty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var man ShaderCacheManifest
		var err error
		if req.SourceDir != "" {
			man, err = s.pool.cacheMgr.FreezeVersion(req.SourceDir, req.Version, req.DriverVersion, req.ImageTag, req.SandboxID)
		} else {
			man, err = s.pool.FreezeCacheFromSandbox(req.SandboxID, req.Version, req.DriverVersion, req.ImageTag)
		}
		if err != nil {
			code := http.StatusBadRequest
			if errors.Is(err, ErrLeaseNotFound) {
				code = http.StatusNotFound
			}
			writeJSON(w, code, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, man)
	case "gc":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		reclaimed, remaining := s.pool.RunCacheGC()
		writeJSON(w, http.StatusOK, map[string]any{
			"reclaimed_bytes": reclaimed,
			"remaining_bytes": remaining,
		})
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	gpus := s.pool.Capabilities()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# HELP xm2v_pool_vram_allocated_mb Allocated sandbox VRAM quota per GPU (MiB)\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_vram_allocated_mb gauge\n")
	for _, g := range gpus {
		if g.Pool != "" {
			fmt.Fprintf(w, "xm2v_pool_vram_allocated_mb{gpu=\"%d\",name=\"%s\",pool=\"%s\"} %d\n", g.Index, g.Name, g.Pool, g.AllocatedVRAMMB)
		} else {
			fmt.Fprintf(w, "xm2v_pool_vram_allocated_mb{gpu=\"%d\",name=\"%s\"} %d\n", g.Index, g.Name, g.AllocatedVRAMMB)
		}
	}
	fmt.Fprintf(w, "# HELP xm2v_pool_active_sandboxes Active macOS sandboxes per GPU\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_active_sandboxes gauge\n")
	for _, g := range gpus {
		if g.Pool != "" {
			fmt.Fprintf(w, "xm2v_pool_active_sandboxes{gpu=\"%d\",name=\"%s\",pool=\"%s\"} %d\n", g.Index, g.Name, g.Pool, g.ActiveSandboxes)
		} else {
			fmt.Fprintf(w, "xm2v_pool_active_sandboxes{gpu=\"%d\",name=\"%s\"} %d\n", g.Index, g.Name, g.ActiveSandboxes)
		}
	}
	fmt.Fprintf(w, "# HELP xm2v_pool_worker_restarts_total Total worker process restarts\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_worker_restarts_total counter\n")
	fmt.Fprintf(w, "xm2v_pool_worker_restarts_total %d\n", s.pool.totalRestarts.Load())
	fmt.Fprintf(w, "# HELP xm2v_pool_hang_recoveries_total Total GPU Hang (exit 86) self-heal recoveries\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_hang_recoveries_total counter\n")
	fmt.Fprintf(w, "xm2v_pool_hang_recoveries_total %d\n", s.pool.totalHangRecovs.Load())
	fmt.Fprintf(w, "# HELP xm2v_pool_leases_admitted_total Total admitted leases\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_leases_admitted_total counter\n")
	fmt.Fprintf(w, "xm2v_pool_leases_admitted_total %d\n", s.pool.totalAdmitted.Load())
	fmt.Fprintf(w, "# HELP xm2v_pool_leases_rejected_total Total rejected leases (429 capacity)\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_leases_rejected_total counter\n")
	fmt.Fprintf(w, "xm2v_pool_leases_rejected_total %d\n", s.pool.totalRejected.Load())
	var rtcViewers int64
	if s.webrtc != nil {
		rtcViewers = s.webrtc.ActiveViewers()
	}
	fmt.Fprintf(w, "# HELP xm2v_pool_webrtc_active_viewers Active zero-copy WebRTC viewers\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_webrtc_active_viewers gauge\n")
	fmt.Fprintf(w, "xm2v_pool_webrtc_active_viewers %d\n", rtcViewers)
	fmt.Fprintf(w, "# HELP xm2v_pool_h264_frames_broadcast_total Total zero-copy NVENC H.264 frames fanned out\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_h264_frames_broadcast_total counter\n")
	fmt.Fprintf(w, "xm2v_pool_h264_frames_broadcast_total %d\n", s.pool.totalH264Frames.Load())
	fmt.Fprintf(w, "# HELP xm2v_pool_cache_delta_bytes Total private delta shader cache disk usage (bytes)\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_cache_delta_bytes gauge\n")
	fmt.Fprintf(w, "xm2v_pool_cache_delta_bytes %d\n", s.pool.cacheMgr.lastDeltaTot.Load())
	fmt.Fprintf(w, "# HELP xm2v_pool_cache_gc_reclaimed_bytes_total Total bytes reclaimed by shader cache GC\n")
	fmt.Fprintf(w, "# TYPE xm2v_pool_cache_gc_reclaimed_bytes_total counter\n")
	fmt.Fprintf(w, "xm2v_pool_cache_gc_reclaimed_bytes_total %d\n", s.pool.cacheMgr.reclaimed.Load())
}

func main() {
	listen := flag.String("listen", "127.0.0.1:19450", "HTTP control plane bind address")
	bindHost := flag.String("bind-host", "127.0.0.1", "worker bind IP address (e.g. 0.0.0.0 or VPC IP)")
	portStart := flag.Int("port-start", 20000, "first worker port in pool range")
	portEnd := flag.Int("port-end", 21000, "last worker port in pool range")
	workerBin := flag.String("worker-bin", "./xm2v-server", "path to xm2v-server binary")
	vulkanLoader := flag.String("vulkan-loader", "libvulkan.so.1", "path to libvulkan.so.1")
	quicLib := flag.String("quic-lib", "", "optional path to libxm2v_quic.so")
	icd := flag.String("icd", "/etc/vulkan/icd.d/nvidia_icd.json", "Vulkan ICD json path")
	baseCache := flag.String("base-cache", "", "read-only shared base shader cache directory")
	stateDir := flag.String("state-dir", "/tmp/xm2v-poold", "state directory for PKI and worker overlays")
	transport := flag.String("transport", "quic", "worker transport: quic or tcp")
	gpuCount := flag.Int("gpus", 1, "number of GPUs managed by this pool node")
	gpuVRAMMB := flag.Uint64("gpu-vram-mb", 22000, "usable VRAM budget per GPU (MiB)")
	defaultPool := flag.String("pool", "", "default pool tag for GPUs (e.g. desktop, compute, heavy)")
	gpuPoolsCSV := flag.String("gpu-pools", "", "optional comma-separated per-GPU pool tags (e.g. desktop,compute)")
	token := flag.String("control-token", os.Getenv("XM2V_POOL_TOKEN"), "optional Bearer control token")
	enableHooks := flag.Bool("enable-test-hooks", false, "enable CTRL_INJECT_HANG test hooks on workers")
	deltaCacheMaxMB := flag.Uint64("delta-cache-max-mb", 128, "per-sandbox private delta shader cache cap (MiB)")
	webrtcEnabled := flag.Bool("webrtc-enabled", true, "enable built-in zero-copy Pion WebRTC gateway")
	webrtcUDPPort := flag.Int("webrtc-udp-port", 0, "optional fixed UDP mux port for WebRTC ICE (0 = ephemeral)")
	webrtcNATIP := flag.String("webrtc-nat-1to1-ip", "", "optional NAT 1:1 public/VPC IP for WebRTC ICE")
	webrtcSTUN := flag.String("webrtc-stun", "", "optional STUN server URL")
	flag.Parse()

	var perGPUPools []string
	if strings.TrimSpace(*gpuPoolsCSV) != "" {
		for _, tok := range strings.Split(*gpuPoolsCSV, ",") {
			perGPUPools = append(perGPUPools, strings.TrimSpace(tok))
		}
	}
	gpus := make([]GPUSlot, *gpuCount)
	for i := 0; i < *gpuCount; i++ {
		ptag := *defaultPool
		if i < len(perGPUPools) && perGPUPools[i] != "" {
			ptag = perGPUPools[i]
		}
		gpus[i] = GPUSlot{Index: i, Name: fmt.Sprintf("gpu-%d", i), Pool: ptag, ICD: *icd, TotalVRAMMB: *gpuVRAMMB, MaxNVENC: 32}
	}
	pool, err := NewGPUPool(PoolConfig{
		WorkerBin:       *workerBin,
		VulkanLoader:    *vulkanLoader,
		QuicLibPath:     *quicLib,
		BindHost:        *bindHost,
		PortStart:       *portStart,
		PortEnd:         *portEnd,
		BaseCacheDir:    *baseCache,
		StateDir:        *stateDir,
		Transport:       *transport,
		EnableTestHooks: *enableHooks,
		DeltaCacheMaxMB: *deltaCacheMaxMB,
		GPUs:            gpus,
	})
	if err != nil {
		log.Fatalf("init pool: %v", err)
	}
	var rtc *WebRTCGateway
	if *webrtcEnabled {
		rtc, err = NewWebRTCGateway(WebRTCConfig{
			Enabled:   true,
			UDPPort:   *webrtcUDPPort,
			NAT1To1IP: *webrtcNATIP,
			STUNURL:   *webrtcSTUN,
		})
		if err != nil {
			pool.ShutdownAll()
			log.Fatalf("init webrtc: %v", err)
		}
	}
	srv := &http.Server{Addr: *listen, Handler: NewServerWithWebRTC(pool, rtc, *token)}
	shutdownDone := make(chan struct{})
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		if rtc != nil {
			rtc.Close()
		}
		pool.ShutdownAll()
		close(shutdownDone)
	}()
	log.Printf("xm2v-poold listening on %s (%d GPUs, transport=%s)", *listen, *gpuCount, *transport)
	err = srv.ListenAndServe()
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		pool.ShutdownAll()
		log.Fatalf("listen: %v", err)
	}
	<-shutdownDone
}
