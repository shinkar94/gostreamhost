package gostreamhost

import (
	"errors"
	"testing"
	"time"
)

// TestSentinelIdentityThroughDocumentedPaths: every documented sentinel
// return path resolves through errors.Is (direct return or %w wrap).
func TestSentinelIdentityThroughDocumentedPaths(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.UpdateSettings(Config{}); !errors.Is(err, ErrHostNotRunning) {
		t.Fatalf("update on a never-started host = %v, want ErrHostNotRunning", err)
	}

	// The fixed-field gate precedes state gating, so a never-started host answers it.
	if err := h.UpdateSettings(Config{MonitorIndex: 1}); !errors.Is(err, ErrSettingsFixedField) {
		t.Fatalf("monitorIndex mismatch = %v, want ErrSettingsFixedField", err)
	}

	// ErrTransportNotSupported reaches callers wrapped with %w (transport name).
	if _, err := New(Config{Transport: "webrtc"}); !errors.Is(err, ErrTransportNotSupported) {
		t.Fatalf("webrtc New = %v, want ErrTransportNotSupported through the wrap", err)
	}

	hs := startFakeHost(t, Config{}, newFakeCapture(), &fakeTransport{clients: 1}, &fakeEncoderFactory{})
	hs.Stop()
	if err := hs.UpdateSettings(Config{}); !errors.Is(err, ErrHostAlreadyStopped) {
		t.Fatalf("update after Stop = %v, want ErrHostAlreadyStopped", err)
	}

	fc := newFakeCapture()
	gt := &gatedTransport{fakeTransport: &fakeTransport{clients: 1}, enter: make(chan struct{}, 8), gate: make(chan struct{})}
	hp := startFakeHost(t, Config{Resolution: "original"}, fc, gt, &fakeEncoderFactory{})
	t.Cleanup(gt.open)
	select {
	case <-gt.enter:
	case <-time.After(5 * time.Second):
		t.Fatal("loop never reached Send")
	}
	if err := hp.UpdateSettings(Config{FPS: 30, Resolution: "original"}); err != nil {
		t.Fatalf("first update: %v", err)
	}
	if err := hp.UpdateSettings(Config{FPS: 45, Resolution: "original"}); !errors.Is(err, ErrSettingsPending) {
		t.Fatalf("second update = %v, want ErrSettingsPending", err)
	}

	ha, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	src := newFakeAudioSource(fakeAudioStep{pkt: AudioPacket{Data: []byte("a"), PTS: 1}})
	old := newAudioSourceFn
	newAudioSourceFn = func(AudioConfig) (AudioSource, error) { return src, nil }
	t.Cleanup(func() { newAudioSourceFn = old })
	if err := ha.StartAudio(AudioConfig{}); err != nil {
		t.Fatalf("StartAudio: %v", err)
	}
	if err := ha.StartAudio(AudioConfig{}); !errors.Is(err, ErrAudioAlreadyRunning) {
		t.Fatalf("second StartAudio = %v, want ErrAudioAlreadyRunning", err)
	}
}

// TestSentinelMessageTextsPinned: the exported sentinel message texts stay
// byte-identical to the pre-v0.3.0 internal errors, including the two
// formatted fixed-field paths and the wrapped transport text.
func TestSentinelMessageTextsPinned(t *testing.T) {
	cases := []struct {
		name string
		got  error
		want string
	}{
		{"ErrHostNotRunning", ErrHostNotRunning, "gostreamhost: host is not running"},
		{"ErrHostAlreadyStopped", ErrHostAlreadyStopped, "gostreamhost: host is already stopped (one Start per Host lifetime)"},
		{"ErrSettingsPending", ErrSettingsPending, "gostreamhost: a previous settings update is still pending"},
		{"ErrSettingsFixedField", ErrSettingsFixedField, "monitorIndex/transport are fixed per Host in v0.1.0; create a new Host"},
		{"ErrAudioAlreadyRunning", ErrAudioAlreadyRunning, "gostreamhost: audio session is already running"},
		{"ErrTransportNotSupported", ErrTransportNotSupported, "gostreamhost: transport is not supported in v0.1.0 (ws only)"},
	}
	for _, tc := range cases {
		if tc.got == nil {
			t.Fatalf("%s is nil", tc.name)
		}
		if tc.got.Error() != tc.want {
			t.Fatalf("%s text = %q, want %q", tc.name, tc.got.Error(), tc.want)
		}
	}

	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	err = h.UpdateSettings(Config{MonitorIndex: 1})
	if want := "monitorIndex 1 does not match the host monitor 0: monitorIndex/transport are fixed per Host in v0.1.0; create a new Host"; err == nil || err.Error() != want {
		t.Fatalf("monitorIndex mismatch text = %q, want %q", err, want)
	}
	err = h.UpdateSettings(Config{Transport: "wt"})
	if want := `gostreamhost: transport is not supported in v0.1.0 (ws only): "wt"`; err == nil || err.Error() != want {
		t.Fatalf("wt update text = %q, want %q", err, want)
	}
	_, err = New(Config{Transport: "webrtc"})
	if want := `gostreamhost: transport is not supported in v0.1.0 (ws only): "webrtc"`; err == nil || err.Error() != want {
		t.Fatalf("webrtc New text = %q, want %q", err, want)
	}
}

// TestSentinelNegativeControl: a sentinel-matched error must not satisfy a
// different sentinel (errors.Is stays false).
func TestSentinelNegativeControl(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	err = h.UpdateSettings(Config{MonitorIndex: 1})
	if !errors.Is(err, ErrSettingsFixedField) {
		t.Fatalf("monitorIndex mismatch = %v, want ErrSettingsFixedField", err)
	}
	for _, other := range []error{ErrHostNotRunning, ErrHostAlreadyStopped, ErrSettingsPending, ErrAudioAlreadyRunning, ErrTransportNotSupported} {
		if errors.Is(err, other) {
			t.Fatalf("ErrSettingsFixedField error must not match %v: %v", other, err)
		}
	}

	err = h.UpdateSettings(Config{})
	if !errors.Is(err, ErrHostNotRunning) {
		t.Fatalf("never-started update = %v, want ErrHostNotRunning", err)
	}
	for _, other := range []error{ErrHostAlreadyStopped, ErrSettingsPending, ErrSettingsFixedField, ErrAudioAlreadyRunning} {
		if errors.Is(err, other) {
			t.Fatalf("ErrHostNotRunning error must not match %v: %v", other, err)
		}
	}
}
