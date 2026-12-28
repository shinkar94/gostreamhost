// Package gostreamhost is a streaming-host composition facade for Windows:
// desktop capture -> encode -> ws transport -> loopback audio, with a
// Transport seam for future backends.
package gostreamhost

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/shinkar94/goencode"
	"github.com/shinkar94/goframeproc/pkg/yuv"
)

// Config is the fixed stream configuration a Host is built with; empty knobs
// get defaults in New, unknown values fail New with a named error.
type Config struct {
	MonitorIndex    uint   `json:"monitorIndex"`
	FPS             int    `json:"fps"`             // 1..120, default 15
	Resolution      string `json:"resolution"`      // original | 320p | 420p | 720p | 1080p, default 1080p
	ResizeMode      string `json:"resizeMode"`      // nearest | bilinear | box, default nearest
	PerformanceMode string `json:"performanceMode"` // saving | performance, default saving
	CaptureBackend  string `json:"captureBackend"`  // auto (DDA, GDI fallback) | dda | gdi, default auto
	CaptureCursor   bool   `json:"captureCursor"`
	H264            bool   `json:"h264"`           // encode via goencode (0x02 wire) instead of raw RGBA (0x01)
	EncoderBackend  string `json:"encoderBackend"` // "" (normalizes to auto) | software | auto | hardware
	Transport       string `json:"transport"`      // auto | ws | webrtc | wt, default auto; webrtc/wt are honest errors in v0.1.0
}

var (
	allowedResolutions      = []string{"original", "320p", "420p", "720p", "1080p"}
	allowedResizeModes      = []string{"nearest", "bilinear", "box"}
	allowedPerformanceModes = []string{"saving", "performance"}
	allowedCaptureBackends  = []string{"auto", "dda", "gdi"}
	allowedEncoderBackends  = []string{"", "software", "auto", "hardware"}
	allowedTransports       = []string{"", "auto", "ws", "webrtc", "wt"}
	defaultStreamFPS        = 15
	defaultStreamResolution = "1080p"
	defaultStreamResizeMode = "nearest"
	defaultStreamPerfMode   = "saving"
	defaultStreamCapture    = "auto"
	defaultStreamEncoderBkd = "auto"
	defaultStreamTransport  = "auto"
	errHostAlreadyRunning   = errors.New("gostreamhost: host is already running")
	// Exported sentinels: consumers match them with errors.Is; the message
	// texts are pinned byte-for-byte by TestSentinelMessageTexts.
	ErrHostAlreadyStopped    = errors.New("gostreamhost: host is already stopped (one Start per Host lifetime)")
	ErrHostNotRunning        = errors.New("gostreamhost: host is not running")
	ErrSettingsFixedField    = errors.New("monitorIndex/transport are fixed per Host in v0.1.0; create a new Host")
	ErrSettingsPending       = errors.New("gostreamhost: a previous settings update is still pending")
	ErrTransportNotSupported = errors.New("gostreamhost: transport is not supported in v0.1.0 (ws only)")
)

func normalizeConfig(cfg Config) (Config, error) {
	if cfg.FPS == 0 {
		cfg.FPS = defaultStreamFPS
	}
	if cfg.FPS < 1 || cfg.FPS > 120 {
		return cfg, fmt.Errorf("fps must be 1..120, got %d", cfg.FPS)
	}
	if cfg.Resolution == "" {
		cfg.Resolution = defaultStreamResolution
	} else if !slices.Contains(allowedResolutions, cfg.Resolution) {
		return cfg, fmt.Errorf("resolution must be one of %v, got %q", allowedResolutions, cfg.Resolution)
	}
	if cfg.ResizeMode == "" {
		cfg.ResizeMode = defaultStreamResizeMode
	} else if !slices.Contains(allowedResizeModes, cfg.ResizeMode) {
		return cfg, fmt.Errorf("resizeMode must be one of %v, got %q", allowedResizeModes, cfg.ResizeMode)
	}
	if cfg.PerformanceMode == "" {
		cfg.PerformanceMode = defaultStreamPerfMode
	} else if !slices.Contains(allowedPerformanceModes, cfg.PerformanceMode) {
		return cfg, fmt.Errorf("performanceMode must be one of %v, got %q", allowedPerformanceModes, cfg.PerformanceMode)
	}
	if cfg.CaptureBackend == "" {
		cfg.CaptureBackend = defaultStreamCapture
	} else if !slices.Contains(allowedCaptureBackends, cfg.CaptureBackend) {
		return cfg, fmt.Errorf("captureBackend must be one of %v, got %q", allowedCaptureBackends, cfg.CaptureBackend)
	}
	if cfg.EncoderBackend == "" {
		cfg.EncoderBackend = defaultStreamEncoderBkd
	} else if !slices.Contains(allowedEncoderBackends, cfg.EncoderBackend) {
		return cfg, fmt.Errorf("encoderBackend must be one of %v, got %q", allowedEncoderBackends, cfg.EncoderBackend)
	}
	if cfg.Transport == "" {
		cfg.Transport = defaultStreamTransport
	} else if !slices.Contains(allowedTransports, cfg.Transport) {
		return cfg, fmt.Errorf("transport must be one of %v, got %q", allowedTransports[1:], cfg.Transport)
	}
	if _, err := selectTransport(cfg.Transport); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Host is one running desktop stream: a capture source, the encode pipeline,
// a Transport and the machine-wide audio hub.
type Host struct {
	cfg Config

	running atomic.Bool
	stopped atomic.Bool
	// stopChan is created under h.mu before Start becomes observable to Stop.
	stopChan chan struct{}
	// settingsChan carries hot-updatable settings to the capture loop; the
	// same single-make-site discipline as stopChan (created once in Start
	// under h.mu before the running CAS).
	settingsChan chan Config

	srcMu          sync.Mutex
	src            captureSource
	captureBackend string

	mu        sync.Mutex
	transport Transport

	stats *streamStats

	audio audioHub

	buffer       []byte // BGRA readback at source size
	width        int
	height       int
	stride       int
	processed    []byte // frameproc output (RGBA at target size)
	targetBGRA   []byte // RGBA->BGRA swap target for the H264 path
	nv12Plan     *yuv.NV12
	nv12Key      [3]int // w, h, stride
	nv12Buf      []byte
	enc          goencode.Encoder
	encKey       encoderKey // w, h, fps, encoder backend
	h264Blocked  bool       // no encode attempts after the first hard error
	h264Backend  string
	h264Fallback bool // A1 one-shot fallback used
	h264Nv12OK   bool // first NV12 conversion logged (386 crash localization)
}

// New validates and normalizes cfg and returns a Host; resources are built in Start.
func New(cfg Config) (*Host, error) {
	cfg, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Host{
		cfg:   cfg,
		stats: newStreamStats(cfg),
	}, nil
}

// Start builds the capture source and the transport and launches the capture loop.
func (h *Host) Start() error {
	h.mu.Lock()
	if h.running.Load() {
		h.mu.Unlock()
		return errHostAlreadyRunning
	}
	h.stopChan = make(chan struct{})
	h.settingsChan = make(chan Config, 1)
	h.mu.Unlock()

	if !h.running.CompareAndSwap(false, true) {
		return errHostAlreadyRunning
	}
	if h.stopped.Load() {
		h.running.Store(false)
		return ErrHostAlreadyStopped
	}

	src, backend, err := newCaptureSourceFn(h.cfg.MonitorIndex, h.cfg.CaptureBackend)
	if err != nil {
		h.running.Store(false)
		return fmt.Errorf("gostreamhost: failed to create capture: %w", err)
	}
	width, height, err := src.GetSize()
	if err != nil {
		src.Release()
		h.running.Store(false)
		return fmt.Errorf("gostreamhost: failed to get size: %w", err)
	}
	tr, err := newTransportFn(h.cfg.Transport, h.cfg.MonitorIndex)
	if err != nil {
		src.Release()
		h.running.Store(false)
		return err
	}

	h.srcMu.Lock()
	h.src = src
	h.captureBackend = backend
	h.srcMu.Unlock()

	buf := make([]byte, width*height*4)
	h.mu.Lock()
	h.width, h.height, h.stride = width, height, width*4 // tightly packed: bytes per row
	h.buffer = buf
	h.transport = tr
	h.mu.Unlock()

	log.Printf("[gostreamhost monitor %d] starting stream: fps=%d resolution=%s resize=%s perf=%s capture=%s cursor=%v h264=%v encoder=%s transport=%s (%dx%d)",
		h.cfg.MonitorIndex, h.cfg.FPS, h.cfg.Resolution, h.cfg.ResizeMode, h.cfg.PerformanceMode,
		backend, h.cfg.CaptureCursor, h.cfg.H264, h.cfg.EncoderBackend, h.cfg.Transport, width, height)

	go h.run()
	return nil
}

// Stop signals the capture loop to wind down and returns promptly; idempotent.
func (h *Host) Stop() {
	if !h.running.CompareAndSwap(true, false) {
		return
	}
	h.stopped.Store(true)

	h.mu.Lock()
	sc := h.stopChan
	h.mu.Unlock()
	if sc != nil {
		select {
		case <-sc:
		default:
			close(sc)
		}
	}

	h.mu.Lock()
	tr := h.transport
	h.mu.Unlock()
	if tr != nil {
		if err := tr.Close(); err != nil {
			log.Printf("[gostreamhost monitor %d] transport close: %v", h.cfg.MonitorIndex, err)
		}
	}
}

// Stats returns a snapshot of the rolling per-frame statistics; safe from any goroutine.
func (h *Host) Stats() StatsSnapshot {
	return h.stats.snapshot(h.cfg.MonitorIndex)
}

// ServeWS upgrades an HTTP connection to the stream WebSocket; a not-running
// host answers the pinned not-running handshake.
func (h *Host) ServeWS(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	tr := h.transport
	h.mu.Unlock()

	wsTr, ok := tr.(*wsTransport)
	if !ok {
		wsTr = newWSTransport(h.cfg.MonitorIndex)
	}
	wsTr.serveWS(h.running.Load(), w, r)
}

// UpdateSettings pushes hot-reloadable settings onto a running host: FPS,
// Resolution, ResizeMode, PerformanceMode, CaptureBackend, CaptureCursor,
// H264 and EncoderBackend apply live; MonitorIndex and Transport are fixed
// per Host. The config is validated like New before any state change, an
// equal config is a no-op, and one update may wait in the queue while a
// previous one is still being applied (ErrSettingsPending).
func (h *Host) UpdateSettings(cfg Config) error {
	cfg, err := normalizeConfig(cfg)
	if err != nil {
		return err
	}
	if cfg.MonitorIndex != h.cfg.MonitorIndex {
		return fmt.Errorf("monitorIndex %d does not match the host monitor %d: %w", cfg.MonitorIndex, h.cfg.MonitorIndex, ErrSettingsFixedField)
	}
	wantTransport, _ := selectTransport(h.cfg.Transport)
	gotTransport, _ := selectTransport(cfg.Transport)
	if wantTransport != gotTransport {
		return fmt.Errorf("transport %q does not match the host transport %q: %w", cfg.Transport, h.cfg.Transport, ErrSettingsFixedField)
	}
	if h.stopped.Load() {
		return ErrHostAlreadyStopped
	}
	if !h.running.Load() {
		return ErrHostNotRunning
	}
	if h.stats.currentSettings() == cfg {
		return nil
	}

	h.mu.Lock()
	sc := h.settingsChan
	h.mu.Unlock()
	if sc == nil {
		return ErrHostNotRunning
	}
	select {
	case sc <- cfg:
		return nil
	default:
		return ErrSettingsPending
	}
}

// Dims returns the current capture geometry (width, height); 0, 0 before Start.
func (h *Host) Dims() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.width, h.height
}
