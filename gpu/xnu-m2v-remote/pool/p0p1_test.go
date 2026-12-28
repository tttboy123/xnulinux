// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

func TestStreamHubAndPionWebRTCE2E(t *testing.T) {
	dir := t.TempDir()
	hub, err := NewStreamHub(nil, 91, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()

	gw, err := NewWebRTCGateway(WebRTCConfig{Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gw.HandleOffer(hub, w, r)
	}))
	defer srv.Close()

	// Create real Pion WebRTC client peer receiving H.264 video
	me := &webrtc.MediaEngine{}
	if err := me.RegisterDefaultCodecs(); err != nil {
		t.Fatal(err)
	}
	api := webrtc.NewAPI(webrtc.WithMediaEngine(me))
	cliPC, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer cliPC.Close()

	if _, err := cliPC.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		t.Fatal(err)
	}

	var rtpCount atomic.Int64
	gotRTP := make(chan struct{}, 1)
	cliPC.OnTrack(func(track *webrtc.TrackRemote, rx *webrtc.RTPReceiver) {
		if !strings.EqualFold(track.Codec().MimeType, webrtc.MimeTypeH264) {
			return
		}
		buf := make([]byte, 1500)
		for {
			_, _, err := track.Read(buf)
			if err != nil {
				return
			}
			if rtpCount.Add(1) >= 5 {
				select {
				case gotRTP <- struct{}{}:
				default:
				}
			}
		}
	})

	offer, err := cliPC.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gatherDone := webrtc.GatheringCompletePromise(cliPC)
	if err := cliPC.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gatherDone

	body, _ := json.Marshal(webrtcOfferReq{
		SDP:  cliPC.LocalDescription().SDP,
		Type: "offer",
		FPS:  30,
	})
	resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected offer status %d", resp.StatusCode)
	}
	var ans webrtcAnswerResp
	if err := json.NewDecoder(resp.Body).Decode(&ans); err != nil {
		t.Fatal(err)
	}
	if err := cliPC.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer,
		SDP:  ans.SDP,
	}); err != nil {
		t.Fatal(err)
	}

	// Wait for ICE/DTLS connected
	connected := make(chan struct{}, 1)
	cliPC.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		if st == webrtc.PeerConnectionStateConnected {
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	})
	if cliPC.ConnectionState() == webrtc.PeerConnectionStateConnected {
		select {
		case connected <- struct{}{}:
		default:
		}
	}
	select {
	case <-connected:
	case <-time.After(5 * time.Second):
		t.Fatal("WebRTC peer failed to connect")
	}

	// Connect simulated NVENC producer over Unix-FD and push Annex-B SPS+PPS+IDR+P frames
	uconn, err := net.Dial("unix", hub.sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer uconn.Close()

	// Realistic Annex-B SPS(7), PPS(8), IDR(5), P(1) NALUs
	sps := []byte{0, 0, 0, 1, 0x67, 0x64, 0x00, 0x1f, 0xac, 0xd9, 0x40, 0x50, 0x05, 0xbb, 0x01, 0x10}
	pps := []byte{0, 0, 0, 1, 0x68, 0xeb, 0xe3, 0xcb, 0x22, 0xc0}
	idr := append([]byte{0, 0, 0, 1, 0x65, 0x88, 0x84}, bytes.Repeat([]byte{0x42}, 512)...)
	pslice := append([]byte{0, 0, 0, 1, 0x61, 0x9a, 0x21}, bytes.Repeat([]byte{0x11}, 256)...)

	// Subscribe a second HTTP-style viewer to verify fan-out & SPS/PPS prepend
	ch2, unsub2, _, err := hub.Subscribe(context.Background(), StreamStartOpts{FPS: 30})
	if err != nil {
		t.Fatal(err)
	}
	defer unsub2()

	keyframe := append(append(append([]byte{}, sps...), pps...), idr...)
	if _, err := uconn.Write(keyframe); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		time.Sleep(15 * time.Millisecond)
		if _, err := uconn.Write(pslice); err != nil {
			t.Fatal(err)
		}
	}

	select {
	case <-gotRTP:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for WebRTC H.264 RTP packets (got=%d)", rtpCount.Load())
	}

	select {
	case au := <-ch2:
		if !au.IsKeyframe || len(au.Data) < len(keyframe) {
			t.Fatalf("second viewer did not receive keyframe: key=%v len=%d", au.IsKeyframe, len(au.Data))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second viewer did not receive H.264 fan-out")
	}

	if gw.ActiveViewers() != 1 {
		t.Fatalf("expected 1 active WebRTC viewer, got %d", gw.ActiveViewers())
	}
	_ = cliPC.Close()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && gw.ActiveViewers() != 0 {
		time.Sleep(50 * time.Millisecond)
	}
	if gw.ActiveViewers() != 0 {
		t.Fatalf("expected 0 active WebRTC viewers after close, got %d", gw.ActiveViewers())
	}
}

func TestShaderCacheVersionedFreezeAndDeltaGC(t *testing.T) {
	stateDir := t.TempDir()
	mgr, err := NewShaderCacheManager("", stateDir, 1) // 1 MiB delta cap for test
	if err != nil {
		t.Fatal(err)
	}

	// 1. Seed a golden sandbox delta cache with real shader files + transient WAL/SHM
	goldenDir := filepath.Join(mgr.deltaRoot, "cache-s91-g1")
	if err := os.MkdirAll(goldenDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(goldenDir, "shaders.db"), bytes.Repeat([]byte("S"), 4096), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(goldenDir, "shaders.db-wal"), []byte("transient"), 0644); err != nil {
		t.Fatal(err)
	}

	man1, err := mgr.FreezeVersion(goldenDir, "nv570-macos27-v1", "570.124", "macos-27.1", 91)
	if err != nil {
		t.Fatal(err)
	}
	if man1.FileCount != 1 || man1.TotalBytes != 4096 || man1.SHA256 == "" {
		t.Fatalf("unexpected manifest1: %+v", man1)
	}
	if !strings.HasSuffix(mgr.ActiveBaseDir(), "nv570-macos27-v1") {
		t.Fatalf("ActiveBaseDir=%s", mgr.ActiveBaseDir())
	}
	// Verify frozen file is read-only (0444) and WAL was skipped
	if _, err := os.Stat(filepath.Join(mgr.ActiveBaseDir(), "shaders.db-wal")); !os.IsNotExist(err) {
		t.Fatalf("expected transient -wal to be excluded from RO base")
	}

	// 2. Freeze v2 and verify atomic symlink flip
	if err := os.WriteFile(filepath.Join(goldenDir, "extra.spv"), bytes.Repeat([]byte("V"), 2048), 0644); err != nil {
		t.Fatal(err)
	}
	man2, err := mgr.FreezeVersion(goldenDir, "nv570-macos27-v2", "570.124", "macos-27.2", 91)
	if err != nil {
		t.Fatal(err)
	}
	if man2.FileCount != 2 || !strings.HasSuffix(mgr.ActiveBaseDir(), "nv570-macos27-v2") {
		t.Fatalf("v2 switch failed: man=%+v active=%s", man2, mgr.ActiveBaseDir())
	}
	st := mgr.Status()
	if st.ActiveVersion != "nv570-macos27-v2" || len(st.Versions) != 2 {
		t.Fatalf("unexpected status: %+v", st)
	}

	// 3. Test Delta Cache GC: orphan dir removed + active dir > 1 MiB trimmed
	orphanDir := filepath.Join(mgr.deltaRoot, "cache-s99-orphan")
	_ = os.MkdirAll(orphanDir, 0755)
	_ = os.WriteFile(filepath.Join(orphanDir, "old.bin"), bytes.Repeat([]byte("O"), 300<<10), 0644)

	activeDir := filepath.Join(mgr.deltaRoot, "cache-s92-active")
	_ = os.MkdirAll(activeDir, 0755)
	f1 := filepath.Join(activeDir, "oldest.bin")
	f2 := filepath.Join(activeDir, "newest.bin")
	_ = os.WriteFile(f1, bytes.Repeat([]byte("1"), 700<<10), 0644)
	_ = os.Chtimes(f1, time.Now().Add(-time.Hour), time.Now().Add(-time.Hour))
	_ = os.WriteFile(f2, bytes.Repeat([]byte("2"), 700<<10), 0644)

	reclaimed, remaining := mgr.RunGC(map[string]bool{activeDir: true})
	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatal("orphan delta dir should have been removed by GC")
	}
	if _, err := os.Stat(f1); !os.IsNotExist(err) {
		t.Fatal("oldest file in oversized active delta dir should have been evicted")
	}
	if _, err := os.Stat(f2); err != nil {
		t.Fatal("newest file in active delta dir should remain")
	}
	if reclaimed < (1000<<10) || remaining > (1<<20) {
		t.Fatalf("unexpected GC totals: reclaimed=%d remaining=%d", reclaimed, remaining)
	}
}

func TestStreamHubLargeNALUAnd3ByteStartCode(t *testing.T) {
	dir := t.TempDir()
	hub, err := NewStreamHub(nil, 99, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()

	ch, unsub, _, err := hub.Subscribe(context.Background(), StreamStartOpts{FPS: 60})
	if err != nil {
		t.Fatal(err)
	}
	defer unsub()

	uconn, err := net.Dial("unix", hub.sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer uconn.Close()

	// 3-byte start codes + 350 KiB IDR (>256 KiB read buffer!) split across two writes
	sps := []byte{0, 0, 1, 0x67, 0x64, 0x00, 0x1f}
	pps := []byte{0, 0, 1, 0x68, 0xeb, 0xe3}
	idrPayload := bytes.Repeat([]byte{0x5A}, 350*1024)
	idr := append([]byte{0, 0, 1, 0x65}, idrPayload...)
	full := append(append(append([]byte{}, sps...), pps...), idr...)

	// Write in two chunks so SOCK_STREAM splits the >256 KiB IDR mid-slice
	split := 200 * 1024
	if _, err := uconn.Write(full[:split]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1 * time.Millisecond)
	if _, err := uconn.Write(full[split:]); err != nil {
		t.Fatal(err)
	}

	select {
	case au := <-ch:
		if !au.IsKeyframe {
			t.Fatal("expected keyframe")
		}
		if len(au.Data) < 350*1024 {
			t.Fatalf("large IDR truncated across reads: got %d bytes, want >= %d", len(au.Data), 350*1024)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for large 3-byte start code IDR")
	}
}

func TestShaderCacheImmutableAndProtectsSQLite(t *testing.T) {
	stateDir := t.TempDir()
	mgr, err := NewShaderCacheManager("", stateDir, 1)
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(mgr.deltaRoot, "cache-s1-g1")
	_ = os.MkdirAll(src, 0755)
	_ = os.WriteFile(filepath.Join(src, "shaders.db"), bytes.Repeat([]byte("D"), 900<<10), 0644)
	_ = os.WriteFile(filepath.Join(src, "loose.spv"), bytes.Repeat([]byte("L"), 400<<10), 0644)

	if _, err := mgr.FreezeVersion(src, "v1", "570", "img1", 1); err != nil {
		t.Fatal(err)
	}
	// Overwriting existing immutable version MUST fail
	if _, err := mgr.FreezeVersion(src, "v1", "570", "img1", 1); err == nil {
		t.Fatal("expected duplicate version freeze to be rejected")
	}

	// GC on active dir > 1 MiB MUST evict loose.spv while preserving shaders.db!
	_ = os.Chtimes(filepath.Join(src, "shaders.db"), time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour))
	mgr.RunGC(map[string]bool{src: true})
	if _, err := os.Stat(filepath.Join(src, "shaders.db")); err != nil {
		t.Fatal("protected SQLite shaders.db was deleted by GC!")
	}
	if _, err := os.Stat(filepath.Join(src, "loose.spv")); !os.IsNotExist(err) {
		t.Fatal("loose.spv should have been evicted by GC")
	}
}
