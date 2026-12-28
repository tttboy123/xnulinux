// SPDX-License-Identifier: GPL-2.0-or-later
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

type WebRTCConfig struct {
	Enabled   bool
	UDPPort   int
	NAT1To1IP string
	STUNURL   string
}

type WebRTCGateway struct {
	cfg           WebRTCConfig
	api           *webrtc.API
	udpMuxClose   func() error
	activeViewers atomic.Int64
	nextViewerID  atomic.Uint64

	mu    sync.Mutex
	peers map[string]*webrtc.PeerConnection
}

func NewWebRTCGateway(cfg WebRTCConfig) (*WebRTCGateway, error) {
	me := &webrtc.MediaEngine{}
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
		},
		PayloadType: 96,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, fmt.Errorf("register H264 codec: %w", err)
	}
	// Also accept High profile (matching NVENC High profile output!)
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=64001f",
		},
		PayloadType: 102,
	}, webrtc.RTPCodecTypeVideo); err != nil {
		return nil, fmt.Errorf("register H264 High codec: %w", err)
	}

	se := webrtc.SettingEngine{}
	var udpClose func() error
	if cfg.UDPPort > 0 {
		udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: cfg.UDPPort})
		if err != nil {
			return nil, fmt.Errorf("webrtc listen udp :%d: %w", cfg.UDPPort, err)
		}
		udpClose = udpConn.Close
		se.SetICEUDPMux(webrtc.NewICEUDPMux(nil, udpConn))
	}
	if cfg.NAT1To1IP != "" {
		se.SetNAT1To1IPs([]string{cfg.NAT1To1IP}, webrtc.ICECandidateTypeHost)
	}

	api := webrtc.NewAPI(
		webrtc.WithMediaEngine(me),
		webrtc.WithSettingEngine(se),
	)
	return &WebRTCGateway{
		cfg:         cfg,
		api:         api,
		udpMuxClose: udpClose,
		peers:       make(map[string]*webrtc.PeerConnection),
	}, nil
}

func (g *WebRTCGateway) Close() {
	g.mu.Lock()
	peers := make([]*webrtc.PeerConnection, 0, len(g.peers))
	for id, pc := range g.peers {
		peers = append(peers, pc)
		delete(g.peers, id)
	}
	g.mu.Unlock()
	for _, pc := range peers {
		_ = pc.Close()
	}
	if g.udpMuxClose != nil {
		_ = g.udpMuxClose()
	}
}

func (g *WebRTCGateway) ActiveViewers() int64 {
	return g.activeViewers.Load()
}

type webrtcOfferReq struct {
	SDP         string `json:"sdp"`
	Type        string `json:"type"`
	FPS         uint32 `json:"fps,omitempty"`
	BitrateKbps uint32 `json:"bitrate_kbps,omitempty"`
	GraceMs     uint32 `json:"grace_ms,omitempty"`
}

type webrtcAnswerResp struct {
	SDP       string `json:"sdp"`
	Type      string `json:"type"`
	ViewerID  string `json:"viewer_id"`
	SessionID uint64 `json:"session_id"`
}

func (g *WebRTCGateway) HandleOffer(hub *StreamHub, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req webrtcOfferReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.SDP == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing sdp"})
		return
	}
	if req.FPS == 0 {
		req.FPS = 60
	}
	if req.BitrateKbps == 0 {
		req.BitrateKbps = 4000
	}
	if req.GraceMs == 0 {
		req.GraceMs = 5000
	}

	var iceServers []webrtc.ICEServer
	if g.cfg.STUNURL != "" {
		iceServers = []webrtc.ICEServer{{URLs: []string{g.cfg.STUNURL}}}
	}
	pc, err := g.api.NewPeerConnection(webrtc.Configuration{ICEServers: iceServers})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	track, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeH264},
		fmt.Sprintf("video-sandbox-%d", hub.sandboxID),
		fmt.Sprintf("xm2v-sandbox-%d", hub.sandboxID),
	)
	if err != nil {
		_ = pc.Close()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	sender, err := pc.AddTrack(track)
	if err != nil {
		_ = pc.Close()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	offer := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: req.SDP}
	if err := pc.SetRemoteDescription(offer); err != nil {
		_ = pc.Close()
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("set remote desc: %v", err)})
		return
	}

	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		_ = pc.Close()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	gatherDone := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(answer); err != nil {
		_ = pc.Close()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	select {
	case <-gatherDone:
	case <-time.After(3 * time.Second):
	}

	// Subscribe to zero-copy NVENC H.264 hub (triggers CTRL_STREAM_START / GRACE reuse + IDR)
	subCtx, subCancel := context.WithTimeout(r.Context(), 5*time.Second)
	ch, unsub, sessID, err := hub.Subscribe(subCtx, StreamStartOpts{
		FPS:         req.FPS,
		BitrateKbps: req.BitrateKbps,
		GraceMs:     req.GraceMs,
	})
	subCancel()
	if err != nil {
		_ = pc.Close()
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": fmt.Sprintf("start nvenc stream: %v", err)})
		return
	}

	vid := fmt.Sprintf("viewer-%d-%d", hub.sandboxID, g.nextViewerID.Add(1))
	g.mu.Lock()
	g.peers[vid] = pc
	g.mu.Unlock()
	g.activeViewers.Add(1)

	done := make(chan struct{})
	var closeOnce sync.Once
	cleanup := func() {
		closeOnce.Do(func() {
			close(done)
			unsub()
			g.activeViewers.Add(-1)
			g.mu.Lock()
			delete(g.peers, vid)
			g.mu.Unlock()
			_ = pc.Close()
		})
	}

	pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		switch st {
		case webrtc.PeerConnectionStateConnected:
			// Request an immediate IDR once DTLS/SRTP is ready so browser decodes frame 1 immediately
			go func() {
				cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = hub.RequestIDR(cctx)
				cancel()
			}()
		case webrtc.PeerConnectionStateFailed, webrtc.PeerConnectionStateClosed, webrtc.PeerConnectionStateDisconnected:
			cleanup()
		}
	})

	// RTCP reader: translate browser PLI / FIR into immediate NVENC CTRL_STREAM_IDR
	go func() {
		buf := make([]byte, 1500)
		for {
			n, _, err := sender.Read(buf)
			if err != nil {
				return
			}
			pkts, err := rtcp.Unmarshal(buf[:n])
			if err != nil {
				continue
			}
			for _, pkt := range pkts {
				switch pkt.(type) {
				case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
					cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					_ = hub.RequestIDR(cctx)
					cancel()
				}
			}
		}
	}()

	// Zero-copy H.264 Annex-B -> RTP sample pump
	frameDur := time.Second / time.Duration(req.FPS)
	go func() {
		defer cleanup()
		var lastTS time.Time
		for {
			select {
			case <-done:
				return
			case au, ok := <-ch:
				if !ok {
					return
				}
				dur := frameDur
				if !lastTS.IsZero() {
					if d := au.Timestamp.Sub(lastTS); d > 0 && d < 500*time.Millisecond {
						dur = d
					}
				}
				lastTS = au.Timestamp
				if err := track.WriteSample(media.Sample{Data: au.Data, Duration: dur}); err != nil {
					log.Printf("webrtc %s write sample error: %v", vid, err)
					return
				}
			}
		}
	}()

	localDesc := pc.LocalDescription()
	writeJSON(w, http.StatusOK, webrtcAnswerResp{
		SDP:       localDesc.SDP,
		Type:      localDesc.Type.String(),
		ViewerID:  vid,
		SessionID: sessID,
	})
}

func (g *WebRTCGateway) HandleViewerHTML(sandboxID uint64, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprintf(w, `<!doctype html>
<html><head><meta charset="utf-8"><title>xnu-m2v Zero-Copy WebRTC — Sandbox %d</title>
<style>
body{margin:0;background:#0b1020;color:#e2e8f0;font-family:-apple-system,sans-serif;display:flex;flex-direction:column;height:100vh}
header{padding:10px 16px;background:#111827;border-bottom:1px solid #1f2937;display:flex;gap:12px;align-items:center}
video{flex:1;width:100%%;background:#000;object-fit:contain}
button{background:#059669;color:#fff;border:0;border-radius:6px;padding:6px 12px;cursor:pointer;font-weight:600}
button.sec{background:#334155}
#st{font-family:monospace;font-size:12px;color:#94a3b8;margin-left:auto}
</style></head><body>
<header>
  <strong>Sandbox %d · Zero-Copy NVENC WebRTC</strong>
  <button onclick="connect()">Connect</button>
  <button class="sec" onclick="disconnect()">Disconnect (Sleep NVENC)</button>
  <button class="sec" onclick="window.open('/v1/leases/%d/screenshot','_blank')">7.8ms JPEG Screenshot</button>
  <span id="st">idle</span>
</header>
<video id="v" autoplay playsinline muted></video>
<script>
let pc = null;
async function connect(){
  disconnect();
  document.getElementById("st").textContent = "connecting...";
  pc = new RTCPeerConnection();
  pc.addTransceiver("video", {direction:"recvonly"});
  pc.ontrack = (e) => { document.getElementById("v").srcObject = e.streams[0]; };
  pc.onconnectionstatechange = () => { document.getElementById("st").textContent = "webrtc: " + pc.connectionState; };
  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  const resp = await fetch("/v1/leases/%d/webrtc/offer", {
    method:"POST", headers:{"Content-Type":"application/json"},
    body: JSON.stringify({sdp: pc.localDescription.sdp, type: pc.localDescription.type})
  });
  const ans = await resp.json();
  await pc.setRemoteDescription(ans);
}
function disconnect(){
  if(pc){ pc.close(); pc = null; }
  document.getElementById("v").srcObject = null;
  document.getElementById("st").textContent = "disconnected (grace -> idle)";
}
connect();
</script></body></html>`, sandboxID, sandboxID, sandboxID, sandboxID)
}
