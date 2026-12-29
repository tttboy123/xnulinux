// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	xm2vExitGPUHang   = 86
	ctrlStreamStart   = 1
	ctrlStreamHB      = 2
	ctrlStreamStop    = 3
	ctrlStreamIDR     = 4
	ctrlScreenshotReq = 5
	ctrlStatsReq      = 7
	ctrlSetQuota      = 8
	ctrlInjectHang    = 9
)

type GPUSlot struct {
	Index           int    `json:"index"`
	Name            string `json:"name"`
	Pool            string `json:"pool,omitempty"`
	ICD             string `json:"icd"`
	TotalVRAMMB     uint64 `json:"total_vram_mb"`
	AllocatedVRAMMB uint64 `json:"allocated_vram_mb"`
	MaxNVENC        int    `json:"max_nvenc_sessions"`
	ActiveSandboxes int    `json:"active_sandboxes"`
}

type PoolConfig struct {
	WorkerBin       string
	VulkanLoader    string
	QuicLibPath     string
	BaseCacheDir    string
	StateDir        string
	BindHost        string
	PortStart       int
	PortEnd         int
	Transport       string // "quic" or "tcp"
	HangTimeoutMs   uint64
	HangThreshold   uint32
	EnableTestHooks bool
	DeltaCacheMaxMB uint64
	GPUs            []GPUSlot
}

type LeaseRequest struct {
	SandboxID   uint64 `json:"sandbox_id"`
	VRAMQuotaMB uint64 `json:"vram_quota_mb"`
	Pool        string `json:"pool,omitempty"`
	CertTTLSec  int    `json:"cert_ttl_sec,omitempty"`
}

type LeaseInfo struct {
	SandboxID      uint64    `json:"sandbox_id"`
	GPUIndex       int       `json:"gpu_index"`
	Pool           string    `json:"pool,omitempty"`
	Endpoint       string    `json:"endpoint"`
	Transport      string    `json:"transport"`
	VRAMQuotaMB    uint64    `json:"vram_quota_mb"`
	PID            int       `json:"pid"`
	RestartCount   uint64    `json:"restart_count"`
	HangRecoveries uint64    `json:"hang_recoveries"`
	CreatedAt      time.Time `json:"created_at"`
	CACertPEM      string    `json:"ca_cert_pem,omitempty"`
	ClientCertPEM  string    `json:"client_cert_pem,omitempty"`
	ClientKeyPEM   string    `json:"client_key_pem,omitempty"`
}

type WorkerStats struct {
	SandboxID          uint64 `json:"sandbox_id"`
	ActiveClients      uint32 `json:"active_clients"`
	TotalClientsOpened uint32 `json:"total_clients_opened"`
	LiveObjects        uint64 `json:"live_objects"`
	SurfaceRegEntries  uint64 `json:"surface_reg_entries"`
	SurfaceImportHits  uint64 `json:"surface_import_hits"`
	SurfaceImportMiss  uint64 `json:"surface_import_misses"`
	PresentedFrames    uint64 `json:"presented_frames"`
	EncodedFrames      uint64 `json:"encoded_frames"`
	ScreenshotsServed  uint64 `json:"screenshots_served"`
	StreamState        uint32 `json:"stream_state"`
	NVENCActive        uint32 `json:"nvenc_active"`
	ExportRingAlloc    uint32 `json:"export_ring_allocated"`
	ModeFlags          uint32 `json:"mode_flags"`
	ShaderHits         uint64 `json:"shader_hits"`
	ShaderMisses       uint64 `json:"shader_misses"`
	ShaderWrites       uint64 `json:"shader_writes"`
	ShaderEvictions    uint64 `json:"shader_evictions"`
	ShaderDriverLoads  uint64 `json:"shader_driver_loads"`
	LastFrameCRC       uint64 `json:"last_frame_crc"`
	SharedEventsActive uint64 `json:"shared_events_active"`
	VRAMUsedBytes      uint64 `json:"vram_used_bytes"`
	VRAMQuotaBytes     uint64 `json:"vram_quota_bytes"`
	VRAMPeakBytes      uint64 `json:"vram_peak_bytes"`
	VRAMQuotaRejects   uint64 `json:"vram_quota_rejects"`
	HangTrips              uint64 `json:"hang_trips"`
	CircuitTripped         uint32 `json:"circuit_tripped"`
	ComputeDispatches      uint64 `json:"compute_dispatches"`
	ComputeTimeUSTotal     uint64 `json:"compute_time_us_total"`
	ComputeTimeUSWindow    uint64 `json:"compute_time_us_window"`
	ComputeThrottleEvents  uint64 `json:"compute_throttle_events"`
	ComputeDispatchRejects uint64 `json:"compute_dispatch_rejects"`
	ComputeUpgradeHint     uint32 `json:"compute_upgrade_hint"`
}

type leaseState int

const (
	leaseStarting leaseState = iota
	leaseReady
	leaseStopping
	leaseStopped
)

type managedLease struct {
	info       LeaseInfo
	gpuSlot    GPUSlot
	port       int
	gen        uint64
	overlayDir string
	mgmtSock   string
	certPEM    []byte
	keyPEM     []byte
	caPEM      []byte

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}

	mu         sync.Mutex
	state      leaseState
	cmd        *exec.Cmd
	restarts   atomic.Uint64
	hangRecovs atomic.Uint64
}

func (ml *managedLease) currentQuotaMB() uint64 {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	return ml.info.VRAMQuotaMB
}

type GPUPool struct {
	cfg      PoolConfig
	pki      *PoolPKI
	cacheMgr *ShaderCacheManager

	mu        sync.Mutex
	nextGen   uint64
	gpus      []GPUSlot
	leases    map[uint64]*managedLease
	hubs      map[uint64]*StreamHub
	usedPorts map[int]bool

	gcStopOnce sync.Once
	gcStop     chan struct{}
	gcDone     chan struct{}

	totalRestarts   atomic.Uint64
	totalHangRecovs atomic.Uint64
	totalAdmitted   atomic.Uint64
	totalRejected   atomic.Uint64
	totalH264Frames atomic.Uint64
}

var (
	ErrNoCapacity    = errors.New("insufficient GPU VRAM capacity")
	ErrLeaseNotFound = errors.New("sandbox lease not found")
	ErrInvalidReq    = errors.New("invalid lease request")
	ErrLeaseBusy     = errors.New("sandbox lease is starting or stopping")
)

func NewGPUPool(cfg PoolConfig) (*GPUPool, error) {
	if cfg.WorkerBin == "" {
		return nil, errors.New("worker binary required")
	}
	if cfg.VulkanLoader == "" {
		cfg.VulkanLoader = "libvulkan.so.1"
	}
	if cfg.BindHost == "" {
		cfg.BindHost = "127.0.0.1"
	}
	if cfg.PortStart <= 0 {
		cfg.PortStart = 20000
	}
	if cfg.PortEnd <= cfg.PortStart {
		cfg.PortEnd = cfg.PortStart + 1000
	}
	if cfg.Transport == "" {
		cfg.Transport = "quic"
	}
	if cfg.HangTimeoutMs == 0 {
		cfg.HangTimeoutMs = 5000
	}
	if cfg.HangThreshold == 0 {
		cfg.HangThreshold = 3
	}
	if cfg.StateDir == "" {
		cfg.StateDir = "/tmp/xm2v-poold"
	}
	if err := os.MkdirAll(cfg.StateDir, 0755); err != nil {
		return nil, err
	}
	pki, err := NewPoolPKI(filepath.Join(cfg.StateDir, "pki"), net.ParseIP(cfg.BindHost))
	if err != nil {
		return nil, err
	}
	cacheMgr, err := NewShaderCacheManager(cfg.BaseCacheDir, cfg.StateDir, cfg.DeltaCacheMaxMB)
	if err != nil {
		return nil, err
	}
	gpus := make([]GPUSlot, len(cfg.GPUs))
	copy(gpus, cfg.GPUs)
	pool := &GPUPool{
		cfg:       cfg,
		pki:       pki,
		cacheMgr:  cacheMgr,
		gpus:      gpus,
		leases:    make(map[uint64]*managedLease),
		hubs:      make(map[uint64]*StreamHub),
		usedPorts: make(map[int]bool),
		gcStop:    make(chan struct{}),
		gcDone:    make(chan struct{}),
	}
	go pool.cacheGCLoop()
	return pool, nil
}

func (p *GPUPool) Capabilities() []GPUSlot {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]GPUSlot, len(p.gpus))
	copy(out, p.gpus)
	return out
}

func (p *GPUPool) AcquireLease(req LeaseRequest) (LeaseInfo, error) {
	if req.SandboxID == 0 || req.VRAMQuotaMB == 0 {
		return LeaseInfo{}, ErrInvalidReq
	}
	p.mu.Lock()
	if existing, ok := p.leases[req.SandboxID]; ok {
		existing.mu.Lock()
		st := existing.state
		existing.mu.Unlock()
		if (req.Pool != "" && existing.gpuSlot.Pool != req.Pool) ||
			(req.Pool == "" && existing.gpuSlot.Pool != "" && existing.gpuSlot.Pool != "desktop") {
			p.mu.Unlock()
			return LeaseInfo{}, fmt.Errorf("%w: sandbox %d already leased on pool %q (requested %q)", ErrInvalidReq, req.SandboxID, existing.gpuSlot.Pool, req.Pool)
		}
		if st != leaseReady {
			p.mu.Unlock()
			return LeaseInfo{}, ErrLeaseBusy
		}
		info := p.snapshotLeaseLocked(existing)
		p.mu.Unlock()
		return info, nil
	}

	// Layer-1 strict pool-label filter + Least-Loaded bin-packing scheduler:
	// If req.Pool is specified, ONLY GPUs matching that exact pool tag are eligible;
	// compute leases NEVER spill onto desktop GPUs (honest 429 ErrNoCapacity).
	bestIdx := -1
	var bestFree uint64
	for i := range p.gpus {
		if req.Pool != "" && p.gpus[i].Pool != req.Pool {
			continue
		}
		if req.Pool == "" && p.gpus[i].Pool != "" && p.gpus[i].Pool != "desktop" {
			continue
		}
		if p.gpus[i].TotalVRAMMB < p.gpus[i].AllocatedVRAMMB {
			continue
		}
		free := p.gpus[i].TotalVRAMMB - p.gpus[i].AllocatedVRAMMB
		if free >= req.VRAMQuotaMB && (bestIdx < 0 || free > bestFree) {
			bestIdx = i
			bestFree = free
		}
	}
	if bestIdx < 0 {
		p.totalRejected.Add(1)
		p.mu.Unlock()
		return LeaseInfo{}, ErrNoCapacity
	}

	port := 0
	for cand := p.cfg.PortStart; cand <= p.cfg.PortEnd; cand++ {
		if !p.usedPorts[cand] {
			port = cand
			p.usedPorts[cand] = true
			break
		}
	}
	if port == 0 {
		p.totalRejected.Add(1)
		p.mu.Unlock()
		return LeaseInfo{}, ErrNoCapacity
	}

	ttl := time.Duration(req.CertTTLSec) * time.Second
	certPEM, keyPEM, caPEM, err := p.pki.IssueSandboxCert(req.SandboxID, ttl)
	if err != nil {
		delete(p.usedPorts, port)
		p.mu.Unlock()
		return LeaseInfo{}, err
	}

	p.nextGen++
	gen := p.nextGen
	overlayDir := filepath.Join(p.cacheMgr.deltaRoot, fmt.Sprintf("cache-s%d-g%d", req.SandboxID, gen))
	if err := os.MkdirAll(overlayDir, 0755); err != nil {
		delete(p.usedPorts, port)
		p.mu.Unlock()
		return LeaseInfo{}, err
	}
	mgmtSock := filepath.Join(p.cfg.StateDir, fmt.Sprintf("mgmt-s%d-g%d.sock", req.SandboxID, gen))

	p.gpus[bestIdx].AllocatedVRAMMB += req.VRAMQuotaMB
	p.gpus[bestIdx].ActiveSandboxes++
	gpuSlot := p.gpus[bestIdx]

	ml := &managedLease{
		info: LeaseInfo{
			SandboxID:     req.SandboxID,
			GPUIndex:      gpuSlot.Index,
			Pool:          gpuSlot.Pool,
			Endpoint:      fmt.Sprintf("%s:%d", p.cfg.BindHost, port),
			Transport:     p.cfg.Transport,
			VRAMQuotaMB:   req.VRAMQuotaMB,
			CreatedAt:     time.Now().UTC(),
			CACertPEM:     string(caPEM),
			ClientCertPEM: string(certPEM),
			ClientKeyPEM:  string(keyPEM),
		},
		gpuSlot:    gpuSlot,
		port:       port,
		gen:        gen,
		overlayDir: overlayDir,
		mgmtSock:   mgmtSock,
		certPEM:    certPEM,
		keyPEM:     keyPEM,
		caPEM:      caPEM,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
		state:      leaseStarting,
	}
	p.leases[req.SandboxID] = ml
	p.totalAdmitted.Add(1)
	p.mu.Unlock()

	// Supervisor is the SOLE lifecycle owner of cmd.Start() and cmd.Wait()
	go p.supervise(ml)

	// Bounded readiness handshake via out-of-band management socket (no blind sleep!)
	ready := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		stCode, _, err := p.callMgmtSock(ctx, ml.mgmtSock, ctrlStatsReq, nil)
		cancel()
		if err == nil && stCode == 0 {
			ready = true
			break
		}
		select {
		case <-ml.doneCh:
			break
		case <-time.After(50 * time.Millisecond):
		}
	}
	if !ready {
		_ = p.ReleaseLease(req.SandboxID)
		return LeaseInfo{}, errors.New("worker failed readiness handshake")
	}

	ml.mu.Lock()
	if ml.state == leaseStarting {
		ml.state = leaseReady
	}
	ml.mu.Unlock()

	p.mu.Lock()
	info := p.snapshotLeaseLocked(ml)
	p.mu.Unlock()
	return info, nil
}

func (p *GPUPool) snapshotLeaseLocked(ml *managedLease) LeaseInfo {
	ml.mu.Lock()
	pid := 0
	if ml.cmd != nil && ml.cmd.Process != nil {
		pid = ml.cmd.Process.Pid
	}
	out := ml.info
	ml.mu.Unlock()
	out.PID = pid
	out.RestartCount = ml.restarts.Load()
	out.HangRecoveries = ml.hangRecovs.Load()
	return out
}

func (p *GPUPool) buildWorkerCmd(ml *managedLease, quotaMB uint64) (*exec.Cmd, *os.File, error) {
	args := []string{
		ml.info.Endpoint,
		p.cfg.VulkanLoader,
		ml.gpuSlot.ICD,
		ml.overlayDir,
		"--sandbox-id", fmt.Sprintf("%d", ml.info.SandboxID),
		"--mgmt-sock", ml.mgmtSock,
		"--vram-quota-mb", fmt.Sprintf("%d", quotaMB),
		"--hang-timeout-ms", fmt.Sprintf("%d", p.cfg.HangTimeoutMs),
		"--hang-threshold", fmt.Sprintf("%d", p.cfg.HangThreshold),
	}
	if p.cfg.EnableTestHooks {
		args = append(args, "--enable-test-hooks")
	}
	if p.cfg.Transport == "quic" {
		args = append(args,
			"--transport", "quic",
			"--ca", p.pki.CAPath,
			"--cert", p.pki.ServerCert,
			"--key", p.pki.ServerKey,
		)
	} else {
		/* Always persistent single-process worker in TCP mode (no fork per connection!) */
		args = append(args, "--single")
	}
	cmd := exec.Command(p.cfg.WorkerBin, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	env := append([]string{}, os.Environ()...)
	env = append(env,
		fmt.Sprintf("CUDA_VISIBLE_DEVICES=%d", ml.gpuSlot.Index),
		fmt.Sprintf("NVIDIA_VISIBLE_DEVICES=%d", ml.gpuSlot.Index),
	)
	if baseDir := p.cacheMgr.ActiveBaseDir(); baseDir != "" {
		env = append(env,
			"XNU_CPU_METAL_CACHE_BASE_DIR="+baseDir,
			"XNU_CPU_METAL_CACHE_NO_EVICT=1",
		)
	}
	if p.cfg.QuicLibPath != "" {
		env = append(env, "XM2V_QUIC_LIB="+p.cfg.QuicLibPath)
	}
	cmd.Env = env
	logFile, err := os.OpenFile(
		filepath.Join(p.cfg.StateDir, fmt.Sprintf("worker-s%d-g%d.log", ml.info.SandboxID, ml.gen)),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err == nil {
		cmd.Stdout = logFile
		cmd.Stderr = logFile
	}
	return cmd, logFile, nil
}

// supervise is the sole owner of Start() and Wait() for ml's worker process, guaranteeing
// zero orphan processes and automatic isolated respawn on GPU Hang (exit 86) or crash.
func (p *GPUPool) supervise(ml *managedLease) {
	defer close(ml.doneCh)
	for {
		ml.mu.Lock()
		if ml.state == leaseStopping || ml.state == leaseStopped {
			ml.mu.Unlock()
			return
		}
		cmd, logFile, _ := p.buildWorkerCmd(ml, ml.info.VRAMQuotaMB)
		err := cmd.Start()
		if logFile != nil {
			_ = logFile.Close()
		}
		if err != nil {
			ml.cmd = nil
			ml.mu.Unlock()
			select {
			case <-ml.stopCh:
				return
			case <-time.After(300 * time.Millisecond):
				continue
			}
		}
		ml.cmd = cmd
		ml.mu.Unlock()

		waitErr := cmd.Wait()
		ml.mu.Lock()
		ml.cmd = nil
		stopping := (ml.state == leaseStopping || ml.state == leaseStopped)
		ml.mu.Unlock()
		if stopping {
			return
		}
		select {
		case <-ml.stopCh:
			return
		default:
		}

		exitCode := 0
		if waitErr != nil {
			var ee *exec.ExitError
			if errors.As(waitErr, &ee) {
				exitCode = ee.ExitCode()
			} else {
				exitCode = -1
			}
		}

		// Worker exited unexpectedly or tripped GPU Hang circuit breaker (exit 86) -> isolated respawn!
		ml.restarts.Add(1)
		p.totalRestarts.Add(1)
		if exitCode == xm2vExitGPUHang {
			ml.hangRecovs.Add(1)
			p.totalHangRecovs.Add(1)
		}

		select {
		case <-ml.stopCh:
			return
		case <-time.After(120 * time.Millisecond):
		}
	}
}

func (p *GPUPool) ReleaseLease(sandboxID uint64) error {
	p.mu.Lock()
	ml, ok := p.leases[sandboxID]
	if !ok {
		p.mu.Unlock()
		return ErrLeaseNotFound
	}
	ml.mu.Lock()
	if ml.state == leaseStopping || ml.state == leaseStopped {
		ml.mu.Unlock()
		p.mu.Unlock()
		<-ml.doneCh
		return nil
	}
	ml.state = leaseStopping
	cmd := ml.cmd
	ml.mu.Unlock()
	hub := p.hubs[sandboxID]
	delete(p.hubs, sandboxID)
	p.mu.Unlock()
	if hub != nil {
		hub.Close()
	}

	ml.stopOnce.Do(func() { close(ml.stopCh) })

	if cmd != nil && cmd.Process != nil {
		// Terminate entire worker process group cleanly
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		select {
		case <-ml.doneCh:
		case <-time.After(3 * time.Second):
			ml.mu.Lock()
			c2 := ml.cmd
			ml.mu.Unlock()
			if c2 != nil && c2.Process != nil {
				_ = syscall.Kill(-c2.Process.Pid, syscall.SIGKILL)
			}
			<-ml.doneCh
		}
	} else {
		<-ml.doneCh
	}

	// Only release GPU capacity, port, sandbox ID, and overlay AFTER supervisor & process exited!
	_ = os.Remove(ml.mgmtSock)
	_ = os.RemoveAll(ml.overlayDir)

	p.mu.Lock()
	ml.mu.Lock()
	ml.state = leaseStopped
	quota := ml.info.VRAMQuotaMB
	ml.mu.Unlock()
	if cur, exists := p.leases[sandboxID]; exists && cur == ml {
		delete(p.leases, sandboxID)
		delete(p.usedPorts, ml.port)
		for i := range p.gpus {
			if p.gpus[i].Index == ml.info.GPUIndex {
				if p.gpus[i].AllocatedVRAMMB >= quota {
					p.gpus[i].AllocatedVRAMMB -= quota
				} else {
					p.gpus[i].AllocatedVRAMMB = 0
				}
				if p.gpus[i].ActiveSandboxes > 0 {
					p.gpus[i].ActiveSandboxes--
				}
				break
			}
		}
	}
	p.mu.Unlock()
	return nil
}

// ResizeQuota transactionally updates a sandbox's VRAM quota across both GPU scheduler accounting
// and the live running worker process (reconciling on error, forbidding 0/unlimited).
func (p *GPUPool) ResizeQuota(ctx context.Context, sandboxID, newQuotaMB uint64) error {
	if newQuotaMB == 0 {
		return ErrInvalidReq
	}
	p.mu.Lock()
	ml, ok := p.leases[sandboxID]
	if !ok {
		p.mu.Unlock()
		return ErrLeaseNotFound
	}
	ml.mu.Lock()
	if ml.state != leaseReady {
		ml.mu.Unlock()
		p.mu.Unlock()
		return ErrLeaseBusy
	}
	oldQuota := ml.info.VRAMQuotaMB
	ml.mu.Unlock()

	gpuIdx := -1
	for i := range p.gpus {
		if p.gpus[i].Index == ml.info.GPUIndex {
			gpuIdx = i
			break
		}
	}
	if gpuIdx < 0 {
		p.mu.Unlock()
		return ErrLeaseNotFound
	}

	var reservedDelta uint64
	if newQuotaMB > oldQuota {
		delta := newQuotaMB - oldQuota
		if p.gpus[gpuIdx].AllocatedVRAMMB+delta > p.gpus[gpuIdx].TotalVRAMMB {
			p.mu.Unlock()
			return ErrNoCapacity
		}
		p.gpus[gpuIdx].AllocatedVRAMMB += delta
		reservedDelta = delta
	}
	mgmtSock := ml.mgmtSock
	p.mu.Unlock()

	body := make([]byte, 8)
	binary.LittleEndian.PutUint64(body, newQuotaMB<<20)
	stCode, _, err := p.callMgmtSock(ctx, mgmtSock, ctrlSetQuota, body)
	if err != nil || stCode != 0 {
		if reservedDelta > 0 {
			p.mu.Lock()
			if p.gpus[gpuIdx].AllocatedVRAMMB >= reservedDelta {
				p.gpus[gpuIdx].AllocatedVRAMMB -= reservedDelta
			}
			p.mu.Unlock()
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("worker CTRL_SET_QUOTA failed status=%d", stCode)
	}

	p.mu.Lock()
	ml.mu.Lock()
	ml.info.VRAMQuotaMB = newQuotaMB
	ml.mu.Unlock()
	if newQuotaMB < oldQuota {
		shrink := oldQuota - newQuotaMB
		if p.gpus[gpuIdx].AllocatedVRAMMB >= shrink {
			p.gpus[gpuIdx].AllocatedVRAMMB -= shrink
		} else {
			p.gpus[gpuIdx].AllocatedVRAMMB = 0
		}
	}
	p.mu.Unlock()
	return nil
}

func (p *GPUPool) ShutdownAll() {
	p.gcStopOnce.Do(func() {
		close(p.gcStop)
		<-p.gcDone
	})
	p.mu.Lock()
	ids := make([]uint64, 0, len(p.leases))
	for id := range p.leases {
		ids = append(ids, id)
	}
	p.mu.Unlock()
	for _, id := range ids {
		_ = p.ReleaseLease(id)
	}
}

func (p *GPUPool) cacheGCLoop() {
	defer close(p.gcDone)
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-p.gcStop:
			return
		case <-ticker.C:
			_, _ = p.RunCacheGC()
		}
	}
}

func (p *GPUPool) RunCacheGC() (uint64, int64) {
	p.mu.Lock()
	active := make(map[string]bool, len(p.leases))
	for _, ml := range p.leases {
		active[ml.overlayDir] = true
	}
	p.mu.Unlock()
	return p.cacheMgr.RunGCWithGrace(active, 30*time.Second)
}

func (p *GPUPool) FreezeCacheFromSandbox(sandboxID uint64, version, driverVer, imageTag string) (ShaderCacheManifest, error) {
	p.mu.Lock()
	ml, ok := p.leases[sandboxID]
	if !ok {
		p.mu.Unlock()
		return ShaderCacheManifest{}, ErrLeaseNotFound
	}
	srcDir := ml.overlayDir
	p.mu.Unlock()
	return p.cacheMgr.FreezeVersion(srcDir, version, driverVer, imageTag, sandboxID)
}

func (p *GPUPool) GetOrCreateStreamHub(sandboxID uint64) (*StreamHub, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.leases[sandboxID]; !ok {
		return nil, ErrLeaseNotFound
	}
	if hub, ok := p.hubs[sandboxID]; ok {
		return hub, nil
	}
	hub, err := NewStreamHub(p, sandboxID, filepath.Join(p.cfg.StateDir, "streams"))
	if err != nil {
		return nil, err
	}
	p.hubs[sandboxID] = hub
	return hub, nil
}

func (p *GPUPool) SetWorkerMode(ctx context.Context, sandboxID uint64, modeFlags uint64) error {
	body := make([]byte, 8)
	binary.LittleEndian.PutUint64(body, modeFlags)
	st, _, err := p.CallWorkerCtrl(ctx, sandboxID, ctrlSetMode, body)
	if err != nil {
		return err
	}
	if st != 0 {
		return fmt.Errorf("CTRL_SET_MODE failed status=%d", st)
	}
	return nil
}

func (p *GPUPool) InjectHang(ctx context.Context, sandboxID uint64, count uint32) error {
	if count == 0 {
		count = 1
	}
	body := make([]byte, 8)
	binary.LittleEndian.PutUint32(body[0:4], count)
	st, _, err := p.CallWorkerCtrl(ctx, sandboxID, ctrlInjectHang, body)
	if err != nil {
		return err
	}
	if st != 0 {
		return fmt.Errorf("CTRL_INJECT_HANG failed status=%d", st)
	}
	return nil
}

func (p *GPUPool) GetLease(sandboxID uint64) (LeaseInfo, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ml, ok := p.leases[sandboxID]
	if !ok {
		return LeaseInfo{}, ErrLeaseNotFound
	}
	return p.snapshotLeaseLocked(ml), nil
}

// CallWorkerCtrl invokes a control-plane op over the worker's dedicated out-of-band management
// Unix socket (works concurrently while a live QUIC/TCP rendering session is active!).
func (p *GPUPool) CallWorkerCtrl(ctx context.Context, sandboxID uint64, ctrlOp uint32, body []byte) (int32, []byte, error) {
	p.mu.Lock()
	ml, ok := p.leases[sandboxID]
	p.mu.Unlock()
	if !ok {
		return 0, nil, ErrLeaseNotFound
	}
	return p.callMgmtSock(ctx, ml.mgmtSock, ctrlOp, body)
}

func (p *GPUPool) callMgmtSock(ctx context.Context, sockPath string, ctrlOp uint32, body []byte) (int32, []byte, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", sockPath)
	if err != nil {
		return 0, nil, err
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	} else {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	}

	req := make([]byte, 24+len(body))
	binary.LittleEndian.PutUint32(req[0:4], ctrlOp)
	binary.LittleEndian.PutUint64(req[8:16], 1)
	binary.LittleEndian.PutUint64(req[16:24], uint64(len(body)))
	copy(req[24:], body)
	if _, err := conn.Write(req); err != nil {
		return 0, nil, err
	}

	var ah [24]byte
	if _, err := io.ReadFull(conn, ah[:]); err != nil {
		return 0, nil, err
	}
	status := int32(binary.LittleEndian.Uint32(ah[8:12]))
	alen := binary.LittleEndian.Uint64(ah[16:24])
	if alen > (32 << 20) {
		return status, nil, fmt.Errorf("oversize mgmt payload %d", alen)
	}
	var payload []byte
	if alen > 0 {
		payload = make([]byte, alen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return status, nil, err
		}
	}
	return status, payload, nil
}

func ParseWorkerStats(b []byte) (WorkerStats, error) {
	if len(b) < 192 {
		return WorkerStats{}, fmt.Errorf("stats payload too short: %d", len(b))
	}
	var s WorkerStats
	s.SandboxID = binary.LittleEndian.Uint64(b[0:8])
	s.ActiveClients = binary.LittleEndian.Uint32(b[8:12])
	s.TotalClientsOpened = binary.LittleEndian.Uint32(b[12:16])
	s.LiveObjects = binary.LittleEndian.Uint64(b[16:24])
	s.SurfaceRegEntries = binary.LittleEndian.Uint64(b[24:32])
	s.SurfaceImportHits = binary.LittleEndian.Uint64(b[32:40])
	s.SurfaceImportMiss = binary.LittleEndian.Uint64(b[40:48])
	s.PresentedFrames = binary.LittleEndian.Uint64(b[48:56])
	s.EncodedFrames = binary.LittleEndian.Uint64(b[56:64])
	s.ScreenshotsServed = binary.LittleEndian.Uint64(b[64:72])
	s.StreamState = binary.LittleEndian.Uint32(b[72:76])
	s.NVENCActive = binary.LittleEndian.Uint32(b[76:80])
	s.ExportRingAlloc = binary.LittleEndian.Uint32(b[80:84])
	s.ModeFlags = binary.LittleEndian.Uint32(b[84:88])
	s.ShaderHits = binary.LittleEndian.Uint64(b[88:96])
	s.ShaderMisses = binary.LittleEndian.Uint64(b[96:104])
	s.ShaderWrites = binary.LittleEndian.Uint64(b[104:112])
	s.ShaderEvictions = binary.LittleEndian.Uint64(b[112:120])
	s.ShaderDriverLoads = binary.LittleEndian.Uint64(b[120:128])
	s.LastFrameCRC = binary.LittleEndian.Uint64(b[128:136])
	s.SharedEventsActive = binary.LittleEndian.Uint64(b[136:144])
	s.VRAMUsedBytes = binary.LittleEndian.Uint64(b[144:152])
	s.VRAMQuotaBytes = binary.LittleEndian.Uint64(b[152:160])
	s.VRAMPeakBytes = binary.LittleEndian.Uint64(b[160:168])
	s.VRAMQuotaRejects = binary.LittleEndian.Uint64(b[168:176])
	s.HangTrips = binary.LittleEndian.Uint64(b[176:184])
	s.CircuitTripped = binary.LittleEndian.Uint32(b[184:188])
	if len(b) >= 240 {
		s.ComputeDispatches = binary.LittleEndian.Uint64(b[192:200])
		s.ComputeTimeUSTotal = binary.LittleEndian.Uint64(b[200:208])
		s.ComputeTimeUSWindow = binary.LittleEndian.Uint64(b[208:216])
		s.ComputeThrottleEvents = binary.LittleEndian.Uint64(b[216:224])
		s.ComputeDispatchRejects = binary.LittleEndian.Uint64(b[224:232])
		s.ComputeUpgradeHint = binary.LittleEndian.Uint32(b[232:236])
	}
	return s, nil
}
