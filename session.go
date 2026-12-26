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

func (h *Host) toCompressionOptions() frameproc.CompressionOptions {
	mode := resize.Nearest
	if h.cfg.ResizeMode == "bilinear" {
		mode = resize.Bilinear
	}
	if h.cfg.ResizeMode == "box" {
		mode = resize.Box
	}
	return frameproc.CompressionOptions{
		OutputFormat:    "RGBA",
		InputFormat:     "BGRA",
		Quality:         80, // reserved for future WebP compression
		Resolution:      constants.ResolutionPreset(h.cfg.Resolution),
		Mode:            mode,
		PerformanceMode: h.cfg.PerformanceMode,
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

	frameInterval := time.Duration(1000/h.cfg.FPS) * time.Millisecond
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
		src.SetCaptureCursor(h.cfg.CaptureCursor)
	}

tickLoop:
	for {
		select {
		case <-h.stopChan:
			log.Printf("[gostreamhost monitor %d] stop signal received", h.cfg.MonitorIndex)
			return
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

			expectedSize := h.width * h.height * 4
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
			resizedW, resizedH, resizedStride := h.width, h.height, h.stride

			opts := h.toCompressionOptions()

			processStart := time.Now()
			processedBuffer, processErr := frameproc.ProcessFrameInto(h.processed, h.buffer, h.width, h.height, h.stride, opts)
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
				frameWidth = h.width
				frameHeight = h.height
			} else {
				h.processed = processedBuffer
				targetW, targetH := frameproc.ResolveResolution(opts.Resolution, h.width, h.height)
				if len(processedBuffer) == targetW*targetH*4 {
					frameWidth = targetW
					frameHeight = targetH
				} else {
					// Fallback: calculate from pixel count using aspect ratio
					pixelCount := len(processedBuffer) / 4
					aspectRatio := float64(h.width) / float64(h.height)
					frameHeight = int(float64(pixelCount) / aspectRatio)
					frameHeight = int(float64(frameHeight) + 0.5) // Round
					frameWidth = pixelCount / frameHeight
				}
			}
			processMs := float64(time.Since(processStart).Microseconds()) / 1000.0

			// H264 encodes BGRA: swap frameproc's RGBA output back at the target size.
			if h.cfg.H264 && !h.h264Blocked && (frameWidth != h.width || frameHeight != h.height) &&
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
			if h.cfg.H264 {
				batch, encodeMs, h264Backend = h.h264Encode(resizedBGRA, resizedW, resizedH, resizedStride, frameCounter, h.cfg.FPS, h.cfg.EncoderBackend)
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
