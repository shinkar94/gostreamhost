package gostreamhost

import (
	"log"
	"time"

	"github.com/shinkar94/goencode"
	"github.com/shinkar94/goframeproc/pkg/yuv"
)

var newEncoderFn = goencode.NewEncoder

// encoderKey pins the encoder to its construction geometry; any change forces a Close/NewEncoder rebuild.
type encoderKey struct {
	w, h, fps int
	backend   string
}

// h264Encode encodes one frame via NV12 + goencode; the first hard error
// blocks the backend to the raw RGBA wire (A1: one-shot auto fallback).
func (h *Host) h264Encode(srcBGRA []byte, w, hgt, stride int, frameIndex int64, fps int, encoderBackend string) (pk []goencode.Packet, encodeMs float64, backend string) {
	if h.h264Blocked {
		return nil, 0, "blocked"
	}
	if h.nv12Plan == nil || h.nv12Key != [3]int{w, hgt, stride} {
		h.nv12Plan = yuv.NewNV12(w, hgt, stride)
		h.nv12Key = [3]int{w, hgt, stride}
	}
	if h.nv12Plan == nil {
		return nil, 0, ""
	}
	need := h.nv12Plan.Size()
	if cap(h.nv12Buf) < need {
		h.nv12Buf = make([]byte, need)
	}
	nv12 := h.nv12Buf[:need]
	if !h.h264Nv12OK {
		log.Printf("[gostreamhost monitor %d] H264: nv12 convert %dx%d (%d B NV12, %d B BGRA in) — start", h.cfg.MonitorIndex, w, hgt, need, stride*hgt)
	}
	h.nv12Plan.Into(nv12, srcBGRA[:stride*hgt])
	if !h.h264Nv12OK {
		h.h264Nv12OK = true
		log.Printf("[gostreamhost monitor %d] H264: nv12 convert ok (yuv SSE4.1 kernels on this CPU)", h.cfg.MonitorIndex)
	}

	encKey := encoderKey{w: w, h: hgt, fps: fps, backend: encoderBackend}
	if h.enc != nil && h.encKey != encKey {
		h.enc.Close()
		h.enc = nil
	}
	if h.enc == nil {
		// After the A1 fallback "auto" keeps constructing software until a host restart.
		eff := encoderBackend
		if h.h264Fallback {
			eff = "software"
		}
		enc, err := newEncoderFn(goencode.Options{
			Width:      w,
			Height:     hgt,
			Framerate:  fps,
			LowLatency: true,
			Backend:    eff,
		})
		if err != nil {
			log.Printf("[gostreamhost monitor %d] H264: encoder unavailable (%v) — falling back to raw RGBA", h.cfg.MonitorIndex, err)
			h.h264Blocked = true
			h.h264Backend = "blocked"
			return nil, 0, h.h264Backend
		}
		h.enc, h.encKey = enc, encKey
		if rs, ok := h.currentTransport().(gopResetter); ok {
			rs.resetGOP()
		}
		h.h264Backend = enc.Backend()
		log.Printf("[gostreamhost monitor %d] H264 encoder started: backend=%s %dx%d@%dfps", h.cfg.MonitorIndex, h.h264Backend, w, hgt, fps)
	}

	encodeStart := time.Now()
	pk, err := h.enc.Encode(goencode.Frame{
		Data:   nv12,
		Width:  w,
		Height: hgt,
		Stride: w, // the NV12 buffer is packed: Y/UV rows of w bytes
		PTS:    int64(frameIndex),
	})
	encodeMs = float64(time.Since(encodeStart).Microseconds()) / 1000.0
	if err != nil {
		if encoderBackend == "auto" && h.h264Backend == "hardware" && !h.h264Fallback {
			// A1: one-shot hardware->software fallback.
			log.Printf("[gostreamhost monitor %d] H264: hardware encode failed at runtime (%v) - auto fallback to software encoder (retry: restart the host)", h.cfg.MonitorIndex, err)
			h.enc.Close()
			h.enc = nil
			h.h264Fallback = true
			h.stats.recordH264Fallback()
			return nil, encodeMs, h.h264Backend
		}
		log.Printf("[gostreamhost monitor %d] H264: encode failed (%v) — falling back to raw RGBA", h.cfg.MonitorIndex, err)
		h.enc.Close()
		h.enc = nil
		h.h264Blocked = true
		h.h264Backend = "blocked"
		return nil, encodeMs, h.h264Backend
	}
	return pk, encodeMs, h.h264Backend
}
