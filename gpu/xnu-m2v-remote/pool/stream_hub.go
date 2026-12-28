// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

const (
	ctrlSetMode        = 6
	xm2vSinkUnixFD     = 2
	xm2vModeForceRB    = 1 << 0
	xm2vModeZeroRBSurf = 1 << 1
)

// H264AccessUnit represents one complete Annex-B encoded video frame (one or more NALUs).
type H264AccessUnit struct {
	Data       []byte
	IsKeyframe bool
	Timestamp  time.Time
}

type StreamStartOpts struct {
	FPS         uint32
	BitrateKbps uint32
	Width       uint32
	Height      uint32
	GraceMs     uint32
}

type streamSub struct {
	id        uint64
	ch        chan H264AccessUnit
	needKey   bool
	closed    atomic.Bool
}

// StreamHub bridges a single sandbox worker's local NVENC Unix-FD H.264 output
// to 1..N concurrent viewers (WebRTC peers and/or HTTP /stream/h264 consumers) with
// automatic viewer lease lifecycle (START -> HEARTBEAT -> IDR -> STOP -> GRACE -> IDLE).
type StreamHub struct {
	pool      *GPUPool
	sandboxID uint64
	sockPath  string

	ctrlMu        sync.Mutex
	mu            sync.Mutex
	ln            net.Listener
	activeConn    net.Conn
	subs          map[uint64]*streamSub
	nextSubID     uint64
	sessionID     uint64
	width         uint32
	height        uint32
	fps           uint32
	graceMs       uint32
	lastSPS       []byte
	lastPPS       []byte
	hbCancel      context.CancelFunc
	closed        bool
	framesTotal   atomic.Uint64
	bytesTotal    atomic.Uint64
}

func NewStreamHub(pool *GPUPool, sandboxID uint64, sockDir string) (*StreamHub, error) {
	if err := os.MkdirAll(sockDir, 0755); err != nil {
		return nil, err
	}
	sockPath := filepath.Join(sockDir, fmt.Sprintf("nvenc-%d.sock", sandboxID))
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(sockPath, 0660)
	h := &StreamHub{
		pool:      pool,
		sandboxID: sandboxID,
		sockPath:  sockPath,
		ln:        ln,
		subs:      make(map[uint64]*streamSub),
		fps:       60,
		graceMs:   5000,
	}
	go h.acceptLoop()
	return h, nil
}

func (h *StreamHub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	if h.hbCancel != nil {
		h.hbCancel()
		h.hbCancel = nil
	}
	if h.activeConn != nil {
		_ = h.activeConn.Close()
		h.activeConn = nil
	}
	if h.ln != nil {
		_ = h.ln.Close()
	}
	for id, sub := range h.subs {
		if sub.closed.CompareAndSwap(false, true) {
			close(sub.ch)
		}
		delete(h.subs, id)
	}
	h.mu.Unlock()
	_ = os.Remove(h.sockPath)
}

func (h *StreamHub) ActiveViewers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

func (h *StreamHub) acceptLoop() {
	for {
		conn, err := h.ln.Accept()
		if err != nil {
			return
		}
		h.mu.Lock()
		if h.closed {
			h.mu.Unlock()
			_ = conn.Close()
			return
		}
		if h.activeConn != nil {
			_ = h.activeConn.Close()
		}
		h.activeConn = conn
		h.mu.Unlock()
		go h.readAnnexBLoop(conn)
	}
}

// splitAnnexBNALUs extracts complete Annex-B NALUs (retaining 4-byte start code 00 00 00 01)
// from a streaming buffer, returning extracted NALUs and any trailing incomplete bytes.
func splitAnnexBNALUs(buf []byte, flush bool) ([][]byte, []byte) {
	sc4 := []byte{0, 0, 0, 1}
	sc3 := []byte{0, 0, 1}

	findStart := func(data []byte, from int) (int, int) {
		i4 := bytes.Index(data[from:], sc4)
		i3 := bytes.Index(data[from:], sc3)
		if i4 >= 0 && (i3 < 0 || i4 <= i3) {
			return from + i4, 4
		}
		if i3 >= 0 {
			return from + i3, 3
		}
		return -1, 0
	}

	pos, scLen := findStart(buf, 0)
	if pos < 0 {
		if flush {
			return nil, nil
		}
		// Keep last 3 bytes in case start code straddles read boundary
		if len(buf) > 3 {
			return nil, append([]byte(nil), buf[len(buf)-3:]...)
		}
		return nil, buf
	}

	var nalus [][]byte
	for {
		nextPos, nextLen := findStart(buf, pos+scLen)
		if nextPos < 0 {
			if flush && pos+scLen < len(buf) {
				n := make([]byte, 4+len(buf)-(pos+scLen))
				copy(n, sc4)
				copy(n[4:], buf[pos+scLen:])
				nalus = append(nalus, n)
				return nalus, nil
			}
			rem := append([]byte(nil), buf[pos:]...)
			return nalus, rem
		}
		if nextPos > pos+scLen {
			n := make([]byte, 4+nextPos-(pos+scLen))
			copy(n, sc4)
			copy(n[4:], buf[pos+scLen:nextPos])
			nalus = append(nalus, n)
		}
		pos = nextPos
		scLen = nextLen
	}
}

func naluType(nalu []byte) byte {
	if len(nalu) >= 5 && nalu[0] == 0 && nalu[1] == 0 && nalu[2] == 0 && nalu[3] == 1 {
		return nalu[4] & 0x1f
	}
	if len(nalu) >= 4 && nalu[0] == 0 && nalu[1] == 0 && nalu[2] == 1 {
		return nalu[3] & 0x1f
	}
	return 0
}

func (h *StreamHub) readAnnexBLoop(conn net.Conn) {
	defer conn.Close()
	tmp := make([]byte, 256*1024)
	var accum []byte
	var auBuf []byte
	auIsKey := false
	haveVCL := false

	emitAU := func() {
		if len(auBuf) == 0 {
			return
		}
		frame := append([]byte(nil), auBuf...)
		h.broadcast(H264AccessUnit{
			Data:       frame,
			IsKeyframe: auIsKey,
			Timestamp:  time.Now(),
		})
		auBuf = auBuf[:0]
		auIsKey = false
		haveVCL = false
	}

	handleNALU := func(nalu []byte) {
		nt := naluType(nalu)
		// Cache SPS (7) and PPS (8) for late-joining viewers
		if nt == 7 {
			h.mu.Lock()
			h.lastSPS = append([]byte(nil), nalu...)
			h.mu.Unlock()
		} else if nt == 8 {
			h.mu.Lock()
			h.lastPPS = append([]byte(nil), nalu...)
			h.mu.Unlock()
		}

		// Start a new Access Unit when a delimiter/param-set/slice follows an already-complete VCL slice
		if haveVCL && (nt == 9 || nt == 7 || nt == 8 || nt == 6 || nt == 5 || nt == 1) {
			emitAU()
		}
		auBuf = append(auBuf, nalu...)
		if nt == 5 {
			auIsKey = true
			haveVCL = true
		} else if nt == 1 {
			haveVCL = true
		}
	}

	for {
		// When trailing bytes wait for either the next start code or end-of-frame silence,
		// use an 8ms idle deadline so multi-chunk >256KB keyframes reassemble completely
		// while static-desktop trailing keyframes still flush in <=8ms!
		if len(accum) > 0 || haveVCL {
			_ = conn.SetReadDeadline(time.Now().Add(8 * time.Millisecond))
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}
		n, err := conn.Read(tmp)
		if n > 0 {
			h.bytesTotal.Add(uint64(n))
			accum = append(accum, tmp[:n]...)
			nalus, rem := splitAnnexBNALUs(accum, false)
			for _, nalu := range nalus {
				handleNALU(nalu)
			}
			accum = rem
		}
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if len(accum) > 0 {
					nt := naluType(accum)
					if nt == 1 || nt == 5 || nt == 7 || nt == 8 || nt == 6 || nt == 9 {
						flushed, _ := splitAnnexBNALUs(accum, true)
						for _, nalu := range flushed {
							handleNALU(nalu)
						}
						accum = accum[:0]
					}
				}
				if haveVCL {
					emitAU()
				}
				continue
			}
			if len(accum) > 0 {
				flushed, _ := splitAnnexBNALUs(accum, true)
				for _, nalu := range flushed {
					handleNALU(nalu)
				}
			}
			emitAU()
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				log.Printf("stream_hub sandbox %d read error: %v", h.sandboxID, err)
			}
			return
		}
	}
}

func (h *StreamHub) broadcast(au H264AccessUnit) {
	h.framesTotal.Add(1)
	if h.pool != nil {
		h.pool.totalH264Frames.Add(1)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || len(h.subs) == 0 {
		return
	}
	sps := h.lastSPS
	pps := h.lastPPS

	for _, s := range h.subs {
		if s.closed.Load() {
			continue
		}
		payload := au
		if s.needKey {
			if !au.IsKeyframe {
				continue
			}
			// Ensure SPS+PPS precede the IDR if not already prepended
			if len(sps) > 0 && len(pps) > 0 && !bytes.Contains(au.Data[:minInt(len(au.Data), 64)], sps) {
				merged := make([]byte, 0, len(sps)+len(pps)+len(au.Data))
				merged = append(merged, sps...)
				merged = append(merged, pps...)
				merged = append(merged, au.Data...)
				payload.Data = merged
			}
			s.needKey = false
		}
		select {
		case s.ch <- payload:
		default:
			// Slow viewer: drop oldest frame so latency never builds up
			select {
			case <-s.ch:
			default:
			}
			select {
			case s.ch <- payload:
			default:
			}
		}
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (h *StreamHub) RequestIDR(ctx context.Context) error {
	if h.pool == nil {
		return nil
	}
	h.mu.Lock()
	sid := h.sessionID
	h.mu.Unlock()
	if sid == 0 {
		return nil
	}
	body := make([]byte, 8)
	binary.LittleEndian.PutUint64(body, sid)
	st, _, err := h.pool.CallWorkerCtrl(ctx, h.sandboxID, ctrlStreamIDR, body)
	if err != nil {
		return err
	}
	if st != 0 {
		return fmt.Errorf("CTRL_STREAM_IDR status=%d", st)
	}
	return nil
}

// Subscribe attaches a new viewer, starting/reusing the NVENC session on the worker
// and maintaining automatic heartbeats until the returned unsubscribe func is called.
func (h *StreamHub) Subscribe(ctx context.Context, opts StreamStartOpts) (<-chan H264AccessUnit, func(), uint64, error) {
	if opts.FPS == 0 {
		opts.FPS = 60
	}
	if opts.BitrateKbps == 0 {
		opts.BitrateKbps = 4000
	}
	if opts.GraceMs == 0 {
		opts.GraceMs = 5000
	}

	h.ctrlMu.Lock()
	defer h.ctrlMu.Unlock()

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, nil, 0, errors.New("stream hub closed")
	}
	wasEmpty := len(h.subs) == 0
	h.nextSubID++
	subID := h.nextSubID
	sub := &streamSub{
		id:      subID,
		ch:      make(chan H264AccessUnit, 16),
		needKey: true,
	}
	h.subs[subID] = sub
	h.fps = opts.FPS
	h.graceMs = opts.GraceMs
	existingSess := h.sessionID
	h.mu.Unlock()

	if h.pool != nil {
		if wasEmpty || existingSess == 0 {
			if err := h.startWorkerStream(ctx, opts); err != nil {
				h.mu.Lock()
				if s, ok := h.subs[subID]; ok {
					delete(h.subs, subID)
					if s.closed.CompareAndSwap(false, true) {
						close(s.ch)
					}
				}
				h.mu.Unlock()
				return nil, nil, 0, err
			}
		} else {
			// Additional viewer joining active stream: force immediate SPS+PPS+IDR
			_ = h.RequestIDR(ctx)
		}
	}

	unsub := func() { h.unsubscribe(subID) }
	h.mu.Lock()
	sessID := h.sessionID
	h.mu.Unlock()
	return sub.ch, unsub, sessID, nil
}

func (h *StreamHub) startWorkerStream(ctx context.Context, opts StreamStartOpts) error {
	body := make([]byte, 160)
	binary.LittleEndian.PutUint32(body[0:4], 1) // codec = H.264
	binary.LittleEndian.PutUint32(body[4:8], opts.FPS)
	binary.LittleEndian.PutUint32(body[8:12], opts.BitrateKbps)
	binary.LittleEndian.PutUint32(body[12:16], opts.Width)
	binary.LittleEndian.PutUint32(body[16:20], opts.Height)
	binary.LittleEndian.PutUint32(body[20:24], 15000) // lease_ttl_ms
	binary.LittleEndian.PutUint32(body[24:28], xm2vSinkUnixFD)
	binary.LittleEndian.PutUint32(body[28:32], 0)
	copy(body[32:159], h.sockPath)

	st, data, err := h.pool.CallWorkerCtrl(ctx, h.sandboxID, ctrlStreamStart, body)
	if err != nil {
		return err
	}
	if st != 0 || len(data) < 24 {
		return fmt.Errorf("CTRL_STREAM_START failed status=%d len=%d", st, len(data))
	}
	sessID := binary.LittleEndian.Uint64(data[0:8])
	w := binary.LittleEndian.Uint32(data[8:12])
	ht := binary.LittleEndian.Uint32(data[12:16])

	h.mu.Lock()
	h.sessionID = sessID
	h.width = w
	h.height = ht
	if h.hbCancel != nil {
		h.hbCancel()
	}
	hbCtx, hbCancel := context.WithCancel(context.Background())
	h.hbCancel = hbCancel
	h.mu.Unlock()

	go h.heartbeatLoop(hbCtx, sessID)
	return nil
}

func (h *StreamHub) heartbeatLoop(ctx context.Context, sessID uint64) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	body := make([]byte, 16)
	binary.LittleEndian.PutUint64(body[0:8], sessID)
	binary.LittleEndian.PutUint32(body[8:12], 15000)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.mu.Lock()
			n := len(h.subs)
			h.mu.Unlock()
			if n == 0 {
				return
			}
			cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, _, _ = h.pool.CallWorkerCtrl(cctx, h.sandboxID, ctrlStreamHB, body)
			cancel()
		}
	}
}

func (h *StreamHub) unsubscribe(subID uint64) {
	h.ctrlMu.Lock()
	defer h.ctrlMu.Unlock()

	h.mu.Lock()
	sub, ok := h.subs[subID]
	if ok {
		delete(h.subs, subID)
		if sub.closed.CompareAndSwap(false, true) {
			close(sub.ch)
		}
	}
	nowEmpty := len(h.subs) == 0
	sessID := h.sessionID
	graceMs := h.graceMs
	if nowEmpty && h.hbCancel != nil {
		h.hbCancel()
		h.hbCancel = nil
	}
	h.mu.Unlock()

	if nowEmpty && h.pool != nil && sessID != 0 {
		body := make([]byte, 16)
		binary.LittleEndian.PutUint64(body[0:8], sessID)
		binary.LittleEndian.PutUint32(body[8:12], graceMs)
		binary.LittleEndian.PutUint32(body[12:16], 1)
		cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, _, _ = h.pool.CallWorkerCtrl(cctx, h.sandboxID, ctrlStreamStop, body)
		cancel()
	}
}
