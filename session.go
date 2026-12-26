package gostreamhost

import (
	"encoding/binary"
	"fmt"
	"log"
	"runtime/debug"
	"time"

	"github.com/shinkar94/goencode"
	"github.com/shinkar94/goframeproc"
	"github.com/shinkar94/goframeproc/pkg/constants"
	"github.com/shinkar94/goframeproc/pkg/resize"
)

func toCompressionOptions(cfg Config) frameproc.CompressionOptions {
	mode := resize.Nearest
	if cfg.ResizeMode == "bilinear" {
		mode = resize.Bilinear
	}
	if cfg.ResizeMode == "box" {
		mode = resize.Box
	}
	return frameproc.CompressionOptions{
		OutputFormat:    "RGBA",
		InputFormat:     "BGRA",
		Quality:         80, // reserved for future WebP compression
		Resolution:      constants.ResolutionPreset(cfg.Resolution),
		Mode:            mode,
		PerformanceMode: cfg.PerformanceMode,
	}
}

// bgraToRGBAInto swaps B<->R (symmetric: also RGBA->BGRA for the H264 stage).
func bgraToRGBAInto(dst, src []byte) {
	n := min(len(src)/4, len(dst)/4)
	for i := 0; i < n; i++ {
		v := binary.LittleEndian.Uint32(src[i*4 : i*4+4])
		// bytes (LE) B,G,R,A -> R,G,B,A
		t := (v & 0xFF00FF00) | ((v & 0x00FF0000) >> 16) | ((v & 0x000000FF) << 16)
		binary.LittleEndian.PutUint32(dst[i*4:i*4+4], t)
	}
}

func (h *Host) currentSource() captureSource {
	h.srcMu.Lock()
	defer h.srcMu.Unlock()
	return h.src
}

// currentCaptureBackend returns the backend actually running ("dda"/"gdi"/fake).
func (h *Host) currentCaptureBackend() string {
	h.srcMu.Lock()
	defer h.srcMu.Unlock()
	return h.captureBackend
}

func (h *Host) currentTransport() Transport {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.transport
}

// releaseCaptureSource releases the installed capture source exactly once (nil-safe, panic-guarded).
func (h *Host) releaseCaptureSource() {
	h.srcMu.Lock()
	defer h.srcMu.Unlock()
	if h.src == nil {
		return
	}
	src := h.src
	h.src = nil
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[gostreamhost monitor %d] panic while releasing the capture source: %v", h.cfg.MonitorIndex, r)
		}
	}()
	src.Release()
}

// run is the capture loop.
func (h *Host) run() {
	// Outer recover: a loop panic counts as an error and logs its stack.
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[gostreamhost monitor %d] panic in stream: %v", h.cfg.MonitorIndex, r)
			log.Printf("[gostreamhost monitor %d] stack: %s", h.cfg.MonitorIndex, debug.Stack())
			h.stats.recordError()
		}
		h.Stop()
	}()

	// cur is owned exclusively by this goroutine; updates arrive via settingsChan.
	// h.cfg stays immutable after New.
	cur := h.cfg

	frameInterval := time.Duration(1000/cur.FPS) * time.Millisecond
	timeoutMs := uint(frameInterval.Milliseconds() / 2)
	if timeoutMs < 5 {
		timeoutMs = 5
	}
	log.Printf("[gostreamhost monitor %d] frame interval: %v, timeout: %d ms", h.cfg.MonitorIndex, frameInterval, timeoutMs)

	ticker := time.NewTicker(frameInterval)
	defer ticker.Stop()

	frameCounter := int64(0)
	defer func() {
		if h.enc != nil {
			h.enc.Close()
			h.enc = nil
		}
	}()

	defer h.releaseCaptureSource()

	if src := h.currentSource(); src != nil {
		src.SetCaptureCursor(cur.CaptureCursor)
	}

	activeBackend := h.currentCaptureBackend()

tickLoop:
	for {
		select {
		case <-h.stopChan:
			log.Printf("[gostreamhost monitor %d] stop signal received", h.cfg.MonitorIndex)
			return
		case newCfg := <-h.settingsChan:
			log.Printf("[gostreamhost monitor %d] settings update: fps %d->%d, resolution %s->%s, resize %s->%s, perf %s->%s, capture %s->%s, cursor %v->%v, h264 %v->%v, encoder %s->%s",
				h.cfg.MonitorIndex, cur.FPS, newCfg.FPS, cur.Resolution, newCfg.Resolution,
				cur.ResizeMode, newCfg.ResizeMode, cur.PerformanceMode, newCfg.PerformanceMode,
				cur.CaptureBackend, newCfg.CaptureBackend, cur.CaptureCursor, newCfg.CaptureCursor,
				cur.H264, newCfg.H264, cur.EncoderBackend, newCfg.EncoderBackend)

			if newCfg.FPS != cur.FPS {
				frameInterval = time.Duration(1000/newCfg.FPS) * time.Millisecond
				timeoutMs = uint(frameInterval.Milliseconds() / 2)
				if timeoutMs < 5 {
					timeoutMs = 5
				}
				ticker.Stop()
				ticker = time.NewTicker(frameInterval)
				log.Printf("[gostreamhost monitor %d] new frame interval: %v, timeout: %d ms", h.cfg.MonitorIndex, frameInterval, timeoutMs)
			}
			if newCfg.CaptureBackend != cur.CaptureBackend {
				// Live backend switch: rebuild the capture source without
				// touching the stream. Release the old duplication BEFORE
				// building the new one: DuplicateOutput rejects a second
				// duplication of the same output while the first is still
				// alive. On failure restore the previous backend as a fresh
				// creation; if even that fails, stop the stream honestly —
				// the loop treats a nil source as terminal.
				h.releaseCaptureSource()
				newSrc, backend, err := newCaptureSourceFn(h.cfg.MonitorIndex, newCfg.CaptureBackend)
				if err != nil {
					log.Printf("[gostreamhost monitor %d] backend switch to %s failed (%v) — restoring %s",
						h.cfg.MonitorIndex, newCfg.CaptureBackend, err, activeBackend)
					newSrc, backend, err = newCaptureSourceFn(h.cfg.MonitorIndex, activeBackend)
				}
				if err != nil {
					log.Printf("[gostreamhost monitor %d] capture unavailable (%v) — stopping stream", h.cfg.MonitorIndex, err)
					h.Stop()
					return
				}
				// After a failed switch restored to the previous backend,
				// cur.CaptureBackend keeps the requested-but-failed value
				// while activeBackend/h.captureBackend hold the restored
				// actual one — intentional: an identical re-push then
				// compares equal and must not retry the failed switch.
				h.srcMu.Lock()
				h.src = newSrc
				h.captureBackend = backend // truthful for external readers
				h.srcMu.Unlock()
				if !h.running.Load() {
					// Stop landed while the new source was being built;
					// the exit release below disposes of it instead of a
					// dead stream keeping it installed forever.
					log.Printf("[gostreamhost monitor %d] stopped during backend switch — releasing fresh %s source", h.cfg.MonitorIndex, backend)
					return
				}
				activeBackend = backend
				h.mu.Lock()
				oldW, oldH := h.width, h.height
				h.mu.Unlock()
				if w, hgt, serr := newSrc.GetSize(); serr == nil && (w != oldW || hgt != oldH) {
					h.mu.Lock()
					h.width, h.height, h.stride = w, hgt, w*4
					h.mu.Unlock()
					h.buffer = make([]byte, w*hgt*4)
					log.Printf("[gostreamhost monitor %d] capture size changed: %dx%d", h.cfg.MonitorIndex, w, hgt)
				}
				log.Printf("[gostreamhost monitor %d] capture backend switched: %s", h.cfg.MonitorIndex, backend)
			}
			if newCfg.CaptureCursor != cur.CaptureCursor || newCfg.CaptureBackend != cur.CaptureBackend {
				// a fresh source starts with cursor capture off
				if src := h.currentSource(); src != nil {
					src.SetCaptureCursor(newCfg.CaptureCursor)
				}
			}
			if newCfg.H264 != cur.H264 {
				// A settings flip gives the encoder pipeline a fresh chance:
				// machines that blocked MF output once may run it after a
				// geometry/mode change, so clear the blocked + fallback flags.
				h.h264Blocked = false
				h.h264Backend = ""
				h.h264Fallback = false
				if rs, ok := h.currentTransport().(gopResetter); ok {
					rs.resetGOP()
				}
				log.Printf("[gostreamhost monitor %d] H264 %v->%v", h.cfg.MonitorIndex, cur.H264, newCfg.H264)
			}
			if newCfg.EncoderBackend != cur.EncoderBackend {
				// EncoderBackend change: the explicit fresh chance that
				// re-arms the one-shot auto fallback (A1) — a new "auto" may
				// probe hardware again; "software"/"hardware" construct
				// literally. h264Blocked stays: only an H264 flip lifts an
				// honest block.
				h.h264Fallback = false
				log.Printf("[gostreamhost monitor %d] encoder backend %s->%s", h.cfg.MonitorIndex, cur.EncoderBackend, newCfg.EncoderBackend)
			}
			cur = newCfg
			h.stats.setSettings(cur)
			h.stats.reset()
			continue
		case <-ticker.C:
			if !h.running.Load() {
				return
			}

			dup := h.currentSource()
			if dup == nil {
				log.Printf("[gostreamhost monitor %d] capture source is nil, stopping stream", h.cfg.MonitorIndex)
				h.Stop()
				return
			}

			h.mu.Lock()
			srcW, srcH, srcStride := h.width, h.height, h.stride
			h.mu.Unlock()

			captureStart := time.Now()
			var err error
			func() {
				defer func() {
					if r := recover(); r != nil {
						log.Printf("[gostreamhost monitor %d] panic during capture: %v", h.cfg.MonitorIndex, r)
						err = fmt.Errorf("panic: %v", r)
					}
				}()
				err = dup.GetFrameBGRA(h.buffer, timeoutMs)
			}()
			captureMs := float64(time.Since(captureStart).Microseconds()) / 1000.0

			if err != nil {
				// Both sentinel strings mean "no new frame" (DDA/GDI): a timeout, not an error.
				errStr := err.Error()
				if errStr == "no image yet" || errStr == "timeout waiting for frame" {
					h.stats.recordTimeout()
					continue
				}
				log.Printf("[gostreamhost monitor %d] frame capture error: %v", h.cfg.MonitorIndex, err)

				if errStr == "outputDuplication is nil" || (len(errStr) >= 6 && errStr[:6] == "panic:") {
					log.Printf("[gostreamhost monitor %d] critical error, stopping stream", h.cfg.MonitorIndex)
					h.stats.recordError()
					h.Stop()
					return
				}

				h.stats.recordError()
				continue
			}

			expectedSize := srcW * srcH * 4
			if len(h.buffer) != expectedSize {
				log.Printf("[gostreamhost monitor %d] buffer size mismatch: expected %d, got %d", h.cfg.MonitorIndex, expectedSize, len(h.buffer))
				h.stats.recordError()
				continue
			}

			transport := h.currentTransport()
			tstats := transport.Stats()
			if tstats.Clients == 0 {
				continue
			}

			resizedBGRA := h.buffer
			resizedW, resizedH, resizedStride := srcW, srcH, srcStride

			opts := toCompressionOptions(cur)

			processStart := time.Now()
			processedBuffer, processErr := frameproc.ProcessFrameInto(h.processed, h.buffer, srcW, srcH, srcStride, opts)
			var frameWidth, frameHeight int
			if processErr != nil {
				log.Printf("[gostreamhost monitor %d] error processing frame: %v", h.cfg.MonitorIndex, processErr)
				// Fallback: manual BGRA->RGBA conversion into the reused buffer
				needed := len(h.buffer)
				if cap(h.processed) < needed {
					h.processed = make([]byte, needed)
				}
				processedBuffer = h.processed[:needed]
				bgraToRGBAInto(processedBuffer, h.buffer)
				frameWidth = srcW
				frameHeight = srcH
			} else {
				h.processed = processedBuffer
				targetW, targetH := frameproc.ResolveResolution(opts.Resolution, srcW, srcH)
				if len(processedBuffer) == targetW*targetH*4 {
					frameWidth = targetW
					frameHeight = targetH
				} else {
					// Fallback: calculate from pixel count using aspect ratio
					pixelCount := len(processedBuffer) / 4
					aspectRatio := float64(srcW) / float64(srcH)
					frameHeight = int(float64(pixelCount) / aspectRatio)
					frameHeight = int(float64(frameHeight) + 0.5) // Round
					frameWidth = pixelCount / frameHeight
				}
			}
			processMs := float64(time.Since(processStart).Microseconds()) / 1000.0

			// H264 encodes BGRA: swap frameproc's RGBA output back at the target size.
			if cur.H264 && !h.h264Blocked && (frameWidth != srcW || frameHeight != srcH) &&
				len(processedBuffer) == frameWidth*frameHeight*4 {
				needed := frameWidth * frameHeight * 4
				if cap(h.targetBGRA) < needed {
					h.targetBGRA = make([]byte, needed)
				}
				targetBgra := h.targetBGRA[:needed]
				bgraToRGBAInto(targetBgra, processedBuffer)
				resizedBGRA, resizedW, resizedH, resizedStride = targetBgra, frameWidth, frameHeight, frameWidth*4
			}

			var batch []goencode.Packet
			encodeMs := 0.0
			h264Backend := ""
			h264Mode := false
			if cur.H264 {
				batch, encodeMs, h264Backend = h.h264Encode(resizedBGRA, resizedW, resizedH, resizedStride, frameCounter, cur.FPS, cur.EncoderBackend)
				h264Mode = h264Backend != "" && h264Backend != "blocked"
			}

			bytesOnWire := len(processedBuffer)
			if h264Mode {
				frameWidth, frameHeight = resizedW, resizedH
				bytesOnWire = 0
			}

			encTargetW, encTargetH := 0, 0
			if h264Mode && h.enc != nil {
				encTargetW, encTargetH = h.encKey.w, h.encKey.h
			}

			if h264Mode && batch == nil {
				// Warm-up or A1 drop: nothing to send this tick.
				h.stats.record(frameSample{
					captureMs:  captureMs,
					processMs:  processMs,
					encodeMs:   encodeMs,
					sendMs:     0,
					frameBytes: 0,
					clients:    tstats.Clients,
					encoder:    h264Backend,
					encTargetW: encTargetW,
					encTargetH: encTargetH,
				}, frameWidth, frameHeight)
				frameCounter++
				continue
			}

			var sendMs float64
			if h264Mode {
				sendStart := time.Now()
				wireBytes := 0
				sizer, hasSizer := transport.(wireSizer)
				for _, p := range batch {
					if err := transport.SendFrame(p.Data, p.Keyframe, p.PTS); err != nil {
						log.Printf("[gostreamhost monitor %d] frame send failed: %v", h.cfg.MonitorIndex, err)
						// A send failure after Stop is the shutdown race, not an error.
						if h.running.Load() {
							h.stats.recordError()
						}
						frameCounter++
						continue tickLoop
					}
					if hasSizer {
						wireBytes += sizer.lastWireBytes()
					}
				}
				sendMs = float64(time.Since(sendStart).Microseconds()) / 1000.0
				bytesOnWire = wireBytes
			} else {
				// Raw RGBA wire (0x01): the plain path and the H264-degrade path.
				raw, ok := transport.(RawFrameSender)
				if !ok {
					log.Printf("[gostreamhost monitor %d] transport %T cannot carry the raw RGBA fallback wire - frame skipped", h.cfg.MonitorIndex, transport)
					h.stats.recordError()
					frameCounter++
					continue
				}
				sendStart := time.Now()
				sendErr := raw.SendRawFrame(processedBuffer, frameWidth, frameHeight)
				sendMs = float64(time.Since(sendStart).Microseconds()) / 1000.0
				if sendErr != nil {
					log.Printf("[gostreamhost monitor %d] raw frame send failed: %v", h.cfg.MonitorIndex, sendErr)
					// A send failure after Stop is the shutdown race, not an error.
					if h.running.Load() {
						h.stats.recordError()
					}
					frameCounter++
					continue
				}
			}

			h.stats.record(frameSample{
				captureMs:  captureMs,
				processMs:  processMs,
				encodeMs:   encodeMs,
				sendMs:     sendMs,
				frameBytes: bytesOnWire,
				clients:    tstats.Clients,
				encoder:    h264Backend,
				encTargetW: encTargetW,
				encTargetH: encTargetH,
			}, frameWidth, frameHeight)
			frameCounter++
		}
	}
}
