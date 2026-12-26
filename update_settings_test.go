package gostreamhost

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/shinkar94/goencode"
)

// withCaptureFactory swaps the capture-constructor seam and restores it after
// the test (on top of the seam startFakeHost already installed).
func withCaptureFactory(t *testing.T, fn func(monitorIndex uint, backend string) (captureSource, string, error)) {
	t.Helper()
	orig := newCaptureSourceFn
	newCaptureSourceFn = fn
	t.Cleanup(func() { newCaptureSourceFn = orig })
}

// TestUpdateSettingsValidationBeforeStateChange: normalize/fixed-field errors
// return before any state gating, so a broken config never masks the
// not-running signal.
func TestUpdateSettingsValidationBeforeStateChange(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.UpdateSettings(Config{FPS: 500}); err == nil || !strings.Contains(err.Error(), "fps must be") {
		t.Fatalf("FPS 500 = %v, want a named fps error", err)
	}
	if err := h.UpdateSettings(Config{Resolution: "360p"}); err == nil || !strings.Contains(err.Error(), "resolution must be") {
		t.Fatalf("resolution 360p = %v, want a named resolution error", err)
	}
	if err := h.UpdateSettings(Config{Transport: "webrtc"}); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("transport webrtc = %v, want the not-supported error", err)
	}
	if err := h.UpdateSettings(Config{MonitorIndex: 1}); err == nil || !strings.Contains(err.Error(), errSettingsFixedField) {
		t.Fatalf("monitorIndex 1 = %v, want the fixed-field error", err)
	}
}

// TestUpdateSettingsNotRunningAndStopped: state gating matches the Start rules.
func TestUpdateSettingsNotRunningAndStopped(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.UpdateSettings(Config{}); !errors.Is(err, errHostNotRunning) {
		t.Fatalf("update on a never-started host = %v, want errHostNotRunning", err)
	}
	w, hgt := h.Dims()
	if w != 0 || hgt != 0 {
		t.Fatalf("Dims before Start = %dx%d, want 0x0", w, hgt)
	}

	hs := startFakeHost(t, Config{}, newFakeCapture(), &fakeTransport{clients: 1}, &fakeEncoderFactory{})
	hs.Stop()
	if err := hs.UpdateSettings(Config{}); !errors.Is(err, errHostAlreadyStopped) {
		t.Fatalf("update after Stop = %v, want errHostAlreadyStopped", err)
	}
}

// TestUpdateSettingsPendingFull: one update may wait in the queue; a second
// while the loop cannot consume returns errSettingsPending. The gated
// transport parks the loop inside Send, making the queue state deterministic.
func TestUpdateSettingsPendingFull(t *testing.T) {
	fc := newFakeCapture()
	gt := &gatedTransport{fakeTransport: &fakeTransport{clients: 1}, enter: make(chan struct{}, 8), gate: make(chan struct{})}
	h := startFakeHost(t, Config{Resolution: "original"}, fc, gt, &fakeEncoderFactory{})
	t.Cleanup(gt.open)

	select {
	case <-gt.enter:
	case <-time.After(5 * time.Second):
		t.Fatal("loop never reached Send")
	}

	if err := h.UpdateSettings(Config{FPS: 30, Resolution: "original"}); err != nil {
		t.Fatalf("first update: %v", err)
	}
	if err := h.UpdateSettings(Config{FPS: 45, Resolution: "original"}); !errors.Is(err, errSettingsPending) {
		t.Fatalf("second update = %v, want errSettingsPending", err)
	}

	gt.open()
	waitFor(t, 5*time.Second, func() bool { return h.Stats().Settings.FPS == 30 }, "queued update applied")
	if err := h.UpdateSettings(Config{FPS: 45, Resolution: "original"}); err != nil {
		t.Fatalf("update after the queue drained: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return h.Stats().Settings.FPS == 45 }, "drained update applied")
}

// TestUpdateSettingsEqualFastPath: a config equal to the running one returns
// nil and queues nothing (the next different update still finds room).
func TestUpdateSettingsEqualFastPath(t *testing.T) {
	fc := newFakeCapture()
	gt := &gatedTransport{fakeTransport: &fakeTransport{clients: 1}, enter: make(chan struct{}, 8), gate: make(chan struct{})}
	h := startFakeHost(t, Config{Resolution: "original"}, fc, gt, &fakeEncoderFactory{})
	t.Cleanup(gt.open)

	select {
	case <-gt.enter:
	case <-time.After(5 * time.Second):
		t.Fatal("loop never reached Send")
	}

	if err := h.UpdateSettings(Config{FPS: 60, Resolution: "original"}); err != nil {
		t.Fatalf("equal update: %v", err)
	}
	if err := h.UpdateSettings(Config{FPS: 30, Resolution: "original"}); err != nil {
		t.Fatalf("different update after the equal no-op: %v (the equal push must not queue)", err)
	}
	if err := h.UpdateSettings(Config{FPS: 45, Resolution: "original"}); !errors.Is(err, errSettingsPending) {
		t.Fatalf("third update = %v, want errSettingsPending (queue holds the FPS 30 push)", err)
	}
	gt.open()
	waitFor(t, 5*time.Second, func() bool { return h.Stats().Settings.FPS == 30 }, "queued update applied")
}

// TestUpdateSettingsAppliesAndResetsStats: setSettings+reset observable in
// Stats() — new settings echo, ring cleared, lifetime totals survive.
func TestUpdateSettingsAppliesAndResetsStats(t *testing.T) {
	fc := newFakeCapture()
	fc.frameErr = errors.New("no image yet") // timeouts only: no records race with the reset
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{Resolution: "original"}, fc, tr, &fakeEncoderFactory{})

	h.stats.record(frameSample{frameBytes: 100}, 64, 48)
	if snap := h.Stats(); snap.FrameWidth != 64 || snap.FrameBytes != 100 {
		t.Fatalf("seeded stats = %dx%d %d B, want 64x48 100 B", snap.FrameWidth, snap.FrameHeight, snap.FrameBytes)
	}

	if err := h.UpdateSettings(Config{FPS: 30, Resolution: "original"}); err != nil {
		t.Fatalf("update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		s := h.Stats()
		return s.Settings.FPS == 30 && s.FrameWidth == 0 && s.FrameBytes == 0 && s.TotalFrames == 1
	}, "settings echo updated, ring reset, lifetime total kept")
}

// TestUpdateSettingsBackendSwitchSuccess: the old source is released once, the
// new one is installed and captures, and a geometry change updates Dims.
func TestUpdateSettingsBackendSwitchSuccess(t *testing.T) {
	fcA := newFakeCapture()
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{Resolution: "original", CaptureBackend: "dda"}, fcA, tr, &fakeEncoderFactory{})

	fcB := newFakeCapture()
	fcB.w, fcB.h = 128, 96
	withCaptureFactory(t, func(uint, string) (captureSource, string, error) {
		return fcB, "gdi", nil
	})

	if err := h.UpdateSettings(Config{FPS: 60, Resolution: "original", CaptureBackend: "gdi"}); err != nil {
		t.Fatalf("update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return fcB.frames.Load() >= 2 }, "new source capturing")
	if got := h.currentCaptureBackend(); got != "gdi" {
		t.Fatalf("captureBackend = %q, want gdi", got)
	}
	if w, hgt := h.Dims(); w != 128 || hgt != 96 {
		t.Fatalf("Dims after the geometry change = %dx%d, want 128x96", w, hgt)
	}
	if n := fcA.releases.Load(); n != 1 {
		t.Fatalf("old source releases = %d, want exactly 1", n)
	}
	if snap := h.Stats(); snap.Errors != 0 {
		t.Fatalf("Errors = %d, want 0 on a clean switch", snap.Errors)
	}
}

// TestUpdateSettingsBackendSwitchRestoreOnFailure: a failed switch restores
// the previous backend as a fresh creation; cur keeps the requested value so
// an identical re-push compares equal and does not retry.
func TestUpdateSettingsBackendSwitchRestoreOnFailure(t *testing.T) {
	fcA := newFakeCapture()
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{Resolution: "original", CaptureBackend: "dda"}, fcA, tr, &fakeEncoderFactory{})

	fcC := newFakeCapture()
	withCaptureFactory(t, func(_ uint, backend string) (captureSource, string, error) {
		if backend == "gdi" {
			return nil, "gdi", errors.New("fake gdi unavailable")
		}
		return fcC, backend, nil
	})

	if err := h.UpdateSettings(Config{FPS: 60, Resolution: "original", CaptureBackend: "gdi"}); err != nil {
		t.Fatalf("update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return fcC.frames.Load() >= 2 }, "restored source capturing")
	// The restored actual backend is the seam's name for the non-gdi source.
	if got := h.currentCaptureBackend(); got != "fake" {
		t.Fatalf("captureBackend = %q, want the restored fake", got)
	}
	if snap := h.Stats(); snap.Settings.CaptureBackend != "gdi" {
		t.Fatalf("stats settings captureBackend = %q, want the requested gdi", snap.Settings.CaptureBackend)
	}
	if n := fcA.releases.Load(); n != 1 {
		t.Fatalf("old source releases = %d, want exactly 1", n)
	}

	// The identical re-push takes the equality fast-path: it queues nothing,
	// so this different update still finds room in the buffer-1 queue.
	if err := h.UpdateSettings(Config{FPS: 60, Resolution: "original", CaptureBackend: "gdi"}); err != nil {
		t.Fatalf("identical re-push: %v", err)
	}
	if err := h.UpdateSettings(Config{FPS: 30, Resolution: "original", CaptureBackend: "gdi"}); err != nil {
		t.Fatalf("queue full after the re-push (a retry was queued): %v", err)
	}
}

// TestUpdateSettingsBackendSwitchBothFailStops: when neither the requested nor
// the previous backend can be built, the loop stops honestly and the old
// source was released exactly once.
func TestUpdateSettingsBackendSwitchBothFailStops(t *testing.T) {
	fcA := newFakeCapture()
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{Resolution: "original", CaptureBackend: "dda"}, fcA, tr, &fakeEncoderFactory{})

	withCaptureFactory(t, func(_ uint, backend string) (captureSource, string, error) {
		return nil, backend, errors.New("fake capture unavailable")
	})

	if err := h.UpdateSettings(Config{FPS: 60, Resolution: "original", CaptureBackend: "gdi"}); err != nil {
		t.Fatalf("update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return !h.running.Load() }, "loop stopped after both builds failed")
	time.Sleep(100 * time.Millisecond)
	if n := fcA.releases.Load(); n != 1 {
		t.Fatalf("old source releases = %d, want exactly 1", n)
	}
	if err := h.UpdateSettings(Config{}); !errors.Is(err, errHostAlreadyStopped) {
		t.Fatalf("update after the honest stop = %v, want errHostAlreadyStopped", err)
	}
}

// TestUpdateSettingsH264FlipUnblocks: an H264 flip clears an honest block and
// gives the encoder pipeline a fresh chance (A1 fallback flag reset too).
func TestUpdateSettingsH264FlipUnblocks(t *testing.T) {
	tr := &fakeTransport{clients: 1}
	broken := &fakeEncoderFactory{err: errors.New("goencode: no encoder MFT on this machine")}
	h := startFakeHost(t, Config{FPS: 60, H264: true, EncoderBackend: "software", Resolution: "original"},
		newFakeCapture(), tr, broken)

	waitFor(t, 5*time.Second, func() bool {
		return h.h264Blocked && h.Stats().Encoder == "blocked"
	}, "encoder blocked after the construction failure")

	if err := h.UpdateSettings(Config{FPS: 60, H264: false, EncoderBackend: "software", Resolution: "original"}); err != nil {
		t.Fatalf("H264 off update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		return !h.h264Blocked && len(tr.rawFrames()) >= 1
	}, "raw wire takes over after the flip")

	good := &fakeEncoder{backend: "software", steps: []fakeEncodeStep{
		{pkts: []goencode.Packet{{Data: []byte("k"), Keyframe: true, PTS: 0}}},
	}}
	oldEnc := newEncoderFn
	newEncoderFn = (&fakeEncoderFactory{encoders: []*fakeEncoder{good}}).new
	t.Cleanup(func() { newEncoderFn = oldEnc })

	if err := h.UpdateSettings(Config{FPS: 60, H264: true, EncoderBackend: "software", Resolution: "original"}); err != nil {
		t.Fatalf("H264 on update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		return len(tr.sentFrames()) >= 1 && h.Stats().Encoder == "software"
	}, "fresh encoder constructs and routes after the flip")
	if h.h264Blocked || h.h264Fallback {
		t.Fatalf("fresh chance state wrong: blocked=%v fallback=%v", h.h264Blocked, h.h264Fallback)
	}
}

// TestUpdateSettingsEncoderBackendRearmsA1: an EncoderBackend change resets
// the one-shot auto fallback flag so "auto" may probe hardware again.
func TestUpdateSettingsEncoderBackendRearmsA1(t *testing.T) {
	tr := &fakeTransport{clients: 1}
	hw := &fakeEncoder{backend: "hardware", steps: []fakeEncodeStep{
		{err: errors.New("hardware encode exploded")},
	}}
	h := startFakeHost(t, Config{FPS: 60, H264: true, EncoderBackend: "auto", Resolution: "original"},
		newFakeCapture(), tr, &fakeEncoderFactory{encoders: []*fakeEncoder{hw}})

	waitFor(t, 5*time.Second, func() bool {
		s := h.Stats()
		return s.H264Fallbacks == 1 && s.Encoder == "software"
	}, "A1 fallback landed and software took over")
	if !h.h264Fallback {
		t.Fatal("h264Fallback must be set after the A1 runtime fallback")
	}
	if h.h264Blocked {
		t.Fatal("A1 is a fallback, not a block")
	}

	if err := h.UpdateSettings(Config{FPS: 60, H264: true, EncoderBackend: "software", Resolution: "original"}); err != nil {
		t.Fatalf("update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		return !h.h264Fallback && h.Stats().H264Fallbacks == 1
	}, "A1 re-armed without touching the lifetime counter")
	time.Sleep(150 * time.Millisecond)
	if h.h264Fallback || h.h264Blocked {
		t.Fatalf("re-armed state drifted: blocked=%v fallback=%v", h.h264Blocked, h.h264Fallback)
	}
}

// TestUpdateSettingsEncoderBackendKeepsBlock: an EncoderBackend change must
// NOT lift an honest block — only an H264 flip does.
func TestUpdateSettingsEncoderBackendKeepsBlock(t *testing.T) {
	tr := &fakeTransport{clients: 1}
	broken := &fakeEncoderFactory{err: errors.New("goencode: no encoder MFT on this machine")}
	h := startFakeHost(t, Config{FPS: 60, H264: true, EncoderBackend: "software", Resolution: "original"},
		newFakeCapture(), tr, broken)

	waitFor(t, 5*time.Second, func() bool {
		return h.h264Blocked && h.Stats().Encoder == "blocked"
	}, "encoder blocked after the construction failure")

	if err := h.UpdateSettings(Config{FPS: 60, H264: true, EncoderBackend: "auto", Resolution: "original"}); err != nil {
		t.Fatalf("update: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		return h.Stats().Settings.EncoderBackend == "auto"
	}, "encoder backend change applied")
	if !h.h264Blocked {
		t.Fatal("h264Blocked must survive an EncoderBackend change")
	}
	if h.h264Fallback {
		t.Fatal("h264Fallback must stay false (no A1 happened)")
	}
	waitFor(t, 5*time.Second, func() bool { return len(tr.rawFrames()) >= 1 }, "raw wire keeps flowing")
	if !h.h264Blocked {
		t.Fatal("h264Blocked must still hold while the raw wire flows (no encode attempts)")
	}
}

// TestSettingsChanSingleMakeSite pins the settingsChan discipline: exactly one
// make(chan Config, 1) site in the package, created in Start under h.mu.
func TestSettingsChanSingleMakeSite(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	count := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		n := strings.Count(string(data), "make(chan Config, 1)")
		if n > 0 {
			t.Logf("%s: %d make(chan Config, 1) site(s)", name, n)
		}
		count += n
	}
	if count != 1 {
		t.Fatalf("settingsChan make sites = %d, want exactly 1", count)
	}
}
