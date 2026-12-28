// SPDX-License-Identifier: GPL-2.0-or-later
// Real Pion WebRTC v4 H.264 receiver probe: performs ICE/DTLS/SRTP handshake with xm2v-poold,
// depacketizes RTP H.264 (Single NAL, STAP-A, FU-A) into an Annex-B .h264 file, and reports stats.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

func main() {
	offerURL := flag.String("offer-url", "http://127.0.0.1:19580/v1/leases/91/webrtc/offer", "WebRTC SDP offer URL")
	outPath := flag.String("out", "/tmp/webrtc-rx.h264", "output Annex-B H.264 file")
	durationSec := flag.Int("duration", 4, "seconds to record after connecting")
	graceMs := flag.Int("grace-ms", 2000, "grace window ms")
	flag.Parse()

	me := &webrtc.MediaEngine{}
	if err := me.RegisterDefaultCodecs(); err != nil {
		fmt.Fprintf(os.Stderr, "codecs: %v\n", err)
		os.Exit(1)
	}
	api := webrtc.NewAPI(webrtc.WithMediaEngine(me))
	pc, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "pc: %v\n", err)
		os.Exit(1)
	}
	defer pc.Close()

	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeVideo, webrtc.RTPTransceiverInit{
		Direction: webrtc.RTPTransceiverDirectionRecvonly,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "transceiver: %v\n", err)
		os.Exit(1)
	}

	outFile, err := os.Create(*outPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create %s: %v\n", *outPath, err)
		os.Exit(1)
	}
	defer outFile.Close()

	var mu sync.Mutex
	var rtpPkts, bytesWritten, spsCnt, ppsCnt, idrCnt, pCnt atomic.Int64
	var firstPktTS atomic.Int64
	tStart := time.Now()
	sc := []byte{0, 0, 0, 1}

	writeNAL := func(nal []byte) {
		if len(nal) == 0 {
			return
		}
		nt := nal[0] & 0x1f
		switch nt {
		case 7:
			spsCnt.Add(1)
		case 8:
			ppsCnt.Add(1)
		case 5:
			idrCnt.Add(1)
		case 1:
			pCnt.Add(1)
		}
		mu.Lock()
		_, _ = outFile.Write(sc)
		_, _ = outFile.Write(nal)
		mu.Unlock()
		bytesWritten.Add(int64(4 + len(nal)))
	}

	pc.OnTrack(func(track *webrtc.TrackRemote, rx *webrtc.RTPReceiver) {
		if !strings.EqualFold(track.Codec().MimeType, webrtc.MimeTypeH264) {
			return
		}
		// Immediately send a PLI to test RTCP PLI -> NVENC IDR path!
		_ = pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(track.SSRC())}})
		var fuaBuf []byte
		buf := make([]byte, 2048)
		for {
			n, _, err := track.Read(buf)
			if err != nil {
				return
			}
			var pkt rtp.Packet
			if err := pkt.Unmarshal(buf[:n]); err != nil || len(pkt.Payload) == 0 {
				continue
			}
			if rtpPkts.Add(1) == 1 {
				firstPktTS.Store(time.Since(tStart).Milliseconds())
			}
			p := pkt.Payload
			nalType := p[0] & 0x1f
			switch {
			case nalType >= 1 && nalType <= 23:
				writeNAL(p)
			case nalType == 24: // STAP-A
				off := 1
				for off+2 <= len(p) {
					sz := int(binary.BigEndian.Uint16(p[off : off+2]))
					off += 2
					if sz <= 0 || off+sz > len(p) {
						break
					}
					writeNAL(p[off : off+sz])
					off += sz
				}
			case nalType == 28 && len(p) >= 2: // FU-A
				fuInd, fuHdr := p[0], p[1]
				startBit := (fuHdr & 0x80) != 0
				endBit := (fuHdr & 0x40) != 0
				origHdr := (fuInd & 0xe0) | (fuHdr & 0x1f)
				if startBit {
					fuaBuf = append(fuaBuf[:0], origHdr)
					fuaBuf = append(fuaBuf, p[2:]...)
				} else if len(fuaBuf) > 0 {
					fuaBuf = append(fuaBuf, p[2:]...)
				}
				if endBit && len(fuaBuf) > 0 {
					writeNAL(fuaBuf)
					fuaBuf = fuaBuf[:0]
				}
			}
		}
	})

	connected := make(chan struct{}, 1)
	pc.OnConnectionStateChange(func(st webrtc.PeerConnectionState) {
		if st == webrtc.PeerConnectionStateConnected {
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "offer: %v\n", err)
		os.Exit(1)
	}
	gatherDone := webrtc.GatheringCompletePromise(pc)
	_ = pc.SetLocalDescription(offer)
	<-gatherDone

	reqBody, _ := json.Marshal(map[string]any{
		"sdp":      pc.LocalDescription().SDP,
		"type":     "offer",
		"fps":      60,
		"grace_ms": *graceMs,
	})
	resp, err := http.Post(*offerURL, "application/json", bytes.NewReader(reqBody))
	if err != nil {
		fmt.Fprintf(os.Stderr, "post offer: %v\n", err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		fmt.Fprintf(os.Stderr, "offer HTTP %d\n", resp.StatusCode)
		os.Exit(1)
	}
	var ans struct {
		SDP       string `json:"sdp"`
		Type      string `json:"type"`
		ViewerID  string `json:"viewer_id"`
		SessionID uint64 `json:"session_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ans); err != nil {
		fmt.Fprintf(os.Stderr, "decode answer: %v\n", err)
		os.Exit(1)
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: ans.SDP}); err != nil {
		fmt.Fprintf(os.Stderr, "set remote: %v\n", err)
		os.Exit(1)
	}

	select {
	case <-connected:
	case <-time.After(8 * time.Second):
		fmt.Fprintf(os.Stderr, "WebRTC ICE/DTLS connect timeout\n")
		os.Exit(1)
	}
	time.Sleep(time.Duration(*durationSec) * time.Second)
	_ = pc.Close()

	fmt.Printf("WEBRTC_PROBE_OK viewer=%s sid=%d first_pkt_ms=%d rtp_pkts=%d bytes=%d sps=%d pps=%d idr=%d p=%d\n",
		ans.ViewerID, ans.SessionID, firstPktTS.Load(), rtpPkts.Load(), bytesWritten.Load(),
		spsCnt.Load(), ppsCnt.Load(), idrCnt.Load(), pCnt.Load())
	if rtpPkts.Load() == 0 || idrCnt.Load() == 0 {
		os.Exit(1)
	}
}
