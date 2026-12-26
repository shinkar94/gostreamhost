package gostreamhost

import (
	"sync"
	"time"
)

const statsRingSize = 128

// statsIdleThreshold: no fresh frames for this long -> report idle instead of a misleading near-zero FPS.
const statsIdleThreshold = 1500 * time.Millisecond

type frameSample struct {
	captureMs  float64
	processMs  float64
	encodeMs   float64
	sendMs     float64
	frameBytes int
	clients    int
	encoder    string // "" = raw RGBA wire; otherwise the goencode backend ("software"/"blocked"/...)
	encTargetW int    // H264 encoder key (w) while enc != nil; 0 = raw RGBA / blocked
	encTargetH int    // H264 encoder key (h) while enc != nil; 0 = raw RGBA / blocked
}

// StatsSnapshot is the JSON-ready snapshot of the rolling per-frame statistics.
type StatsSnapshot struct {
	MonitorIndex uint   `json:"monitorIndex"`
	Settings     Config `json:"settings"`

	ServerFPS   float64 `json:"serverFPS"`
	Idle        bool    `json:"idle"` // no fresh frames (static desktop / phantom output)
	Clients     int     `json:"clients"`
	FrameWidth  int     `json:"frameWidth"`
	FrameHeight int     `json:"frameHeight"`
	FrameBytes  int     `json:"frameBytes"`
	BytesPerSec float64 `json:"bytesPerSec"`

	CaptureAvgMs float64 `json:"captureAvgMs"`
	CaptureMaxMs float64 `json:"captureMaxMs"`
	ProcessAvgMs float64 `json:"processAvgMs"`
	ProcessMaxMs float64 `json:"processMaxMs"`
	SendAvgMs    float64 `json:"sendAvgMs"`
	SendMaxMs    float64 `json:"sendMaxMs"`

	TotalFrames   int64   `json:"totalFrames"`
	Timeouts      int64   `json:"timeouts"`
	Errors        int64   `json:"errors"`
	H264Fallbacks int64   `json:"h264Fallbacks"` // stream-lifetime A1 fallback count (survives reset)
	EncodeAvgMs   float64 `json:"encodeAvgMs"`
	EncodeMaxMs   float64 `json:"encodeMaxMs"`
	Encoder       string  `json:"encoderBackend"` // "" = raw RGBA wire

	// EncodeTargetW/H: the measured H264 encoder key; 0/0 when H264 is inactive or blocked.
	EncodeTargetW int `json:"encodeTargetW"`
	EncodeTargetH int `json:"encodeTargetH"`
}

type streamStats struct {
	mu          sync.Mutex
	settings    Config
	samples     [statsRingSize]frameSample
	sampleCount int
	samplePos   int

	windowFrames int
	windowBytes  int64
	windowStart  time.Time
	serverFPS    float64
	bytesPerSec  float64
	lastFrameAt  time.Time

	totalFrames   int64
	timeouts      int64
	errors        int64
	h264Fallbacks int64 // stream-lifetime: survives reset()

	lastW, lastH int
	lastBytes    int

	lastEncoder string
}

func newStreamStats(cfg Config) *streamStats {
	return &streamStats{
		settings:    cfg,
		windowStart: time.Now(),
	}
}

func (st *streamStats) currentSettings() Config {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.settings
}

func (st *streamStats) setSettings(cfg Config) {
	st.mu.Lock()
	st.settings = cfg
	st.mu.Unlock()
}

// reset clears the ring, FPS window and last-frame tail; lifetime totals survive (pinned by tests).
func (st *streamStats) reset() {
	st.mu.Lock()
	st.samples = [statsRingSize]frameSample{}
	st.sampleCount, st.samplePos = 0, 0
	st.windowFrames, st.windowBytes = 0, 0
	st.windowStart = time.Now()
	st.lastFrameAt = time.Time{}
	st.serverFPS, st.bytesPerSec = 0, 0
	st.lastW, st.lastH, st.lastBytes = 0, 0, 0
	st.lastEncoder = ""
	st.mu.Unlock()
}

func (st *streamStats) record(fs frameSample, frameW, frameH int) {
	st.mu.Lock()
	defer st.mu.Unlock()

	// Restart the FPS window after an idle gap so a lone frame does not read as 1/N.
	now := time.Now()
	if !st.lastFrameAt.IsZero() && now.Sub(st.lastFrameAt) > statsIdleThreshold {
		st.windowFrames = 0
		st.windowBytes = 0
		st.windowStart = now
	}
	st.lastFrameAt = now

	st.samples[st.samplePos] = fs
	st.samplePos = (st.samplePos + 1) % statsRingSize
	if st.sampleCount < statsRingSize {
		st.sampleCount++
	}
	st.totalFrames++
	st.lastW, st.lastH, st.lastBytes = frameW, frameH, fs.frameBytes
	st.lastEncoder = fs.encoder

	st.windowFrames++
	st.windowBytes += int64(fs.frameBytes)
	if elapsed := now.Sub(st.windowStart).Seconds(); elapsed >= 1.0 {
		st.serverFPS = float64(st.windowFrames) / elapsed
		st.bytesPerSec = float64(st.windowBytes) / elapsed
		st.windowFrames = 0
		st.windowBytes = 0
		st.windowStart = now
	}
}

func (st *streamStats) recordTimeout() {
	st.mu.Lock()
	st.timeouts++
	st.mu.Unlock()
}

func (st *streamStats) recordError() {
	st.mu.Lock()
	st.errors++
	st.mu.Unlock()
}

// recordH264Fallback counts the A1 fallback (stream-lifetime).
func (st *streamStats) recordH264Fallback() {
	st.mu.Lock()
	st.h264Fallbacks++
	st.mu.Unlock()
}

func (st *streamStats) snapshot(monitorIndex uint) StatsSnapshot {
	st.mu.Lock()
	defer st.mu.Unlock()

	s := StatsSnapshot{
		MonitorIndex:  monitorIndex,
		Settings:      st.settings,
		ServerFPS:     st.serverFPS,
		BytesPerSec:   st.bytesPerSec,
		TotalFrames:   st.totalFrames,
		Timeouts:      st.timeouts,
		Errors:        st.errors,
		H264Fallbacks: st.h264Fallbacks,
		FrameWidth:    st.lastW,
		FrameHeight:   st.lastH,
		FrameBytes:    st.lastBytes,
		Encoder:       st.lastEncoder,
	}
	if !st.lastFrameAt.IsZero() && time.Since(st.lastFrameAt) > statsIdleThreshold {
		s.Idle = true
		s.ServerFPS = 0
		s.BytesPerSec = 0
	}

	for i := 0; i < st.sampleCount; i++ {
		sample := st.samples[i]
		s.CaptureAvgMs += sample.captureMs
		s.ProcessAvgMs += sample.processMs
		s.EncodeAvgMs += sample.encodeMs
		s.SendAvgMs += sample.sendMs
		if sample.captureMs > s.CaptureMaxMs {
			s.CaptureMaxMs = sample.captureMs
		}
		if sample.processMs > s.ProcessMaxMs {
			s.ProcessMaxMs = sample.processMs
		}
		if sample.encodeMs > s.EncodeMaxMs {
			s.EncodeMaxMs = sample.encodeMs
		}
		if sample.sendMs > s.SendMaxMs {
			s.SendMaxMs = sample.sendMs
		}
		if sample.encTargetW > 0 && sample.encTargetH > 0 {
			s.EncodeTargetW, s.EncodeTargetH = sample.encTargetW, sample.encTargetH
		}
		s.Clients = max(s.Clients, sample.clients)
	}
	if st.sampleCount > 0 {
		n := float64(st.sampleCount)
		s.CaptureAvgMs /= n
		s.ProcessAvgMs /= n
		s.EncodeAvgMs /= n
		s.SendAvgMs /= n
	}
	return s
}
