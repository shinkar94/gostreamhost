package gostreamhost

import (
	"errors"
	"strings"
	"testing"
)

// TestNormalizeConfigDefaults: an all-zero Config normalizes to the documented defaults.
func TestNormalizeConfigDefaults(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New(zero config): %v", err)
	}
	cfg := h.cfg
	if cfg.FPS != 15 {
		t.Errorf("FPS default = %d, want 15", cfg.FPS)
	}
	if cfg.Resolution != "1080p" {
		t.Errorf("Resolution default = %q, want 1080p", cfg.Resolution)
	}
	if cfg.ResizeMode != "nearest" {
		t.Errorf("ResizeMode default = %q, want nearest", cfg.ResizeMode)
	}
	if cfg.PerformanceMode != "saving" {
		t.Errorf("PerformanceMode default = %q, want saving", cfg.PerformanceMode)
	}
	if cfg.CaptureBackend != "auto" {
		t.Errorf("CaptureBackend default = %q, want auto", cfg.CaptureBackend)
	}
	if cfg.EncoderBackend != "auto" {
		t.Errorf("EncoderBackend default = %q, want auto", cfg.EncoderBackend)
	}
	if cfg.Transport != "auto" {
		t.Errorf("Transport default = %q, want auto", cfg.Transport)
	}
}

// TestNormalizeConfigExplicitValuesStay: explicit valid values survive unchanged.
func TestNormalizeConfigExplicitValuesStay(t *testing.T) {
	h, err := New(Config{
		MonitorIndex:    2,
		FPS:             60,
		Resolution:      "720p",
		ResizeMode:      "bilinear",
		PerformanceMode: "performance",
		CaptureBackend:  "gdi",
		CaptureCursor:   true,
		H264:            true,
		EncoderBackend:  "software",
		Transport:       "ws",
	})
	if err != nil {
		t.Fatalf("New(explicit): %v", err)
	}
	if h.cfg != (Config{
		MonitorIndex: 2, FPS: 60, Resolution: "720p", ResizeMode: "bilinear",
		PerformanceMode: "performance", CaptureBackend: "gdi", CaptureCursor: true,
		H264: true, EncoderBackend: "software", Transport: "ws",
	}) {
		t.Errorf("explicit config mutated: %+v", h.cfg)
	}
}

// TestNormalizeConfigRejectsInvalid: every knob fails New with a named error.
func TestNormalizeConfigRejectsInvalid(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"fps too high", Config{FPS: 121}, "fps must be 1..120"},
		{"fps negative", Config{FPS: -3}, "fps must be 1..120"},
		{"resolution", Config{Resolution: "4k"}, "resolution must be one of"},
		{"resizeMode", Config{ResizeMode: "lanczos"}, "resizeMode must be one of"},
		{"performanceMode", Config{PerformanceMode: "turbo"}, "performanceMode must be one of"},
		{"captureBackend", Config{CaptureBackend: "dxgi"}, "captureBackend must be one of"},
		{"encoderBackend", Config{EncoderBackend: "gpu"}, "encoderBackend must be one of"},
		{"transport unknown", Config{Transport: "quic"}, "transport must be one of"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.cfg)
			if err == nil {
				t.Fatalf("New accepted invalid config %+v", tc.cfg)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want substring %q", err, tc.want)
			}
		})
	}
}

// TestTransportSelector: auto -> ws; webrtc/wt are honest errors; unknown values fail.
func TestTransportSelector(t *testing.T) {
	for _, name := range []string{"", "auto", "ws"} {
		got, err := selectTransport(name)
		if err != nil {
			t.Fatalf("selectTransport(%q): %v", name, err)
		}
		if got != "ws" {
			t.Errorf("selectTransport(%q) = %q, want ws", name, got)
		}
	}
	for _, name := range []string{"webrtc", "wt"} {
		_, err := selectTransport(name)
		if !errors.Is(err, ErrTransportNotSupported) {
			t.Fatalf("selectTransport(%q) error = %v, want ErrTransportNotSupported", name, err)
		}
		if !strings.Contains(err.Error(), "not supported in v0.1.0") {
			t.Errorf("selectTransport(%q) error = %q, want honest v0.1.0 message", name, err)
		}
	}
	if _, err := New(Config{Transport: "webrtc"}); err == nil || !strings.Contains(err.Error(), "not supported in v0.1.0") {
		t.Errorf("New(webrtc) error = %v, want honest unsupported error", err)
	}
	if _, err := New(Config{Transport: "wt"}); err == nil || !strings.Contains(err.Error(), "not supported in v0.1.0") {
		t.Errorf("New(wt) error = %v, want honest unsupported error", err)
	}
}

// TestNewTransportBuildsWS: the resolved backend in v0.1.0 is always the ws transport.
func TestNewTransportBuildsWS(t *testing.T) {
	for _, name := range []string{"", "auto", "ws"} {
		tr, err := newTransport(name, 0)
		if err != nil {
			t.Fatalf("newTransport(%q): %v", name, err)
		}
		if _, ok := tr.(*wsTransport); !ok {
			t.Errorf("newTransport(%q) = %T, want *wsTransport", name, tr)
		}
	}
}
