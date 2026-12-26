package gostreamhost

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/shinkar94/goencode"
)

// TestStopIdempotentAndReleaseOnce: Stop only signals; the source is released exactly once.
func TestStopIdempotentAndReleaseOnce(t *testing.T) {
	fc := newFakeCapture()
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{}, fc, tr, &fakeEncoderFactory{})

	waitFor(t, 5*time.Second, func() bool { return fc.frames.Load() >= 2 }, "capture ticking")

	h.Stop()
	h.Stop()

	select {
	case <-fc.releaseCh:
	case <-time.After(5 * time.Second):
		t.Fatal("capture source not released within 5 s of Stop")
	}

	time.Sleep(100 * time.Millisecond)
	if got := fc.releases.Load(); got != 1 {
		t.Fatalf("Release calls = %d, want exactly 1", got)
	}
	if h.running.Load() {
		t.Error("host still running after Stop")
	}
	if h.stopped.Load() != true {
		t.Error("host must be marked stopped")
	}
}

// TestPanicInCaptureReleasesOnceAndStops: a capture panic stops the stream and releases exactly once.
func TestPanicInCaptureReleasesOnceAndStops(t *testing.T) {
	fc := newFakeCapture()
	fc.onFrame = func([]byte) { panic("capture exploded") }
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{}, fc, tr, &fakeEncoderFactory{})

	waitFor(t, 5*time.Second, func() bool { return !h.running.Load() }, "loop stopped itself after the capture panic")
	waitFor(t, 5*time.Second, func() bool { return fc.releases.Load() >= 1 }, "source released")

	time.Sleep(100 * time.Millisecond)
	if got := fc.releases.Load(); got != 1 {
		t.Fatalf("Release calls after panic unwind = %d, want exactly 1", got)
	}
	if snap := h.Stats(); snap.Errors == 0 {
		t.Error("the capture panic must count as an error (critical path)")
	}
	h.Stop()
	if got := fc.releases.Load(); got != 1 {
		t.Fatalf("Release calls after double-Stop = %d, want 1", got)
	}
}

// TestPanicOutsideCaptureCountsError: a loop panic escaping the capture recover hits the outer
// recover, stops the run and still reports Errors >= 1.
func TestPanicOutsideCaptureCountsError(t *testing.T) {
	fc := newFakeCapture()
	tr := &panicStatsTransport{fakeTransport: &fakeTransport{clients: 1}}
	h := startFakeHost(t, Config{}, fc, tr, &fakeEncoderFactory{})

	waitFor(t, 5*time.Second, func() bool { return !h.running.Load() }, "outer recover stopped the loop after the panic")
	waitFor(t, 5*time.Second, func() bool { return fc.releases.Load() >= 1 }, "source released")

	if snap := h.Stats(); snap.Errors < 1 {
		t.Errorf("Stats().Errors = %d, want >= 1 after a panic-stopped run", snap.Errors)
	}
	h.Stop()
	if got := fc.releases.Load(); got != 1 {
		t.Fatalf("Release calls after double-Stop = %d, want 1", got)
	}
}

// TestPanicInReleaseStillReleasesExactlyOnce: a panicking Release still releases exactly once.
func TestPanicInReleaseStillReleasesExactlyOnce(t *testing.T) {
	fc := newFakeCapture()
	fc.onFrame = func([]byte) { panic("explode inside Release next") }
	var released bool
	wrapped := &panicRelease{captureSource: fc, hook: func() {
		fc.Release()
		if !released {
			released = true
			panic("release exploded")
		}
	}}
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{}, wrapped, tr, &fakeEncoderFactory{})

	waitFor(t, 5*time.Second, func() bool { return !h.running.Load() }, "loop stopped (panic in capture)")
	waitFor(t, 5*time.Second, func() bool {
		h.srcMu.Lock()
		defer h.srcMu.Unlock()
		return h.src == nil
	}, "source pointer niled despite the panicking Release")

	time.Sleep(100 * time.Millisecond)
	if got := fc.releases.Load(); got != 1 {
		t.Fatalf("underlying Release calls = %d, want exactly 1 (nil before Release)", got)
	}
}

type panicRelease struct {
	captureSource
	hook func()
}

func (p *panicRelease) Release() {
	p.hook()
}

// panicStatsTransport panics in Stats: that call sits outside the capture recover in the loop.
type panicStatsTransport struct {
	*fakeTransport
}

func (p *panicStatsTransport) Stats() TransportStats {
	panic("stats exploded")
}

// gatedTransport parks the first send until the gate opens: the test Stops the host while the
// tick is blocked inside Send, then lets the send fail on the just-closed transport (the
// shutdown race, made deterministic by channel ordering).
type gatedTransport struct {
	*fakeTransport
	enter    chan struct{} // one token per Send entry
	gate     chan struct{} // closed by open()
	openOnce sync.Once
}

func (g *gatedTransport) park() {
	select {
	case g.enter <- struct{}{}:
	default:
	}
	<-g.gate
}

func (g *gatedTransport) open() {
	g.openOnce.Do(func() { close(g.gate) })
}

func (g *gatedTransport) SendFrame(frame []byte, key bool, pts int64) error {
	g.park()
	return g.fakeTransport.SendFrame(frame, key, pts)
}

func (g *gatedTransport) SendRawFrame(rgba []byte, w, h int) error {
	g.park()
	return g.fakeTransport.SendRawFrame(rgba, w, h)
}

// TestRawSendFailureAfterStopNotCounted: a raw-wire send failure after Stop is the shutdown
// race - still logged, but not counted as an error.
func TestRawSendFailureAfterStopNotCounted(t *testing.T) {
	fc := newFakeCapture()
	gt := &gatedTransport{fakeTransport: &fakeTransport{clients: 1}, enter: make(chan struct{}, 8), gate: make(chan struct{})}
	h := startFakeHost(t, Config{}, fc, gt, &fakeEncoderFactory{})
	t.Cleanup(gt.open)

	select {
	case <-gt.enter:
	case <-time.After(5 * time.Second):
		t.Fatal("loop never reached SendRawFrame")
	}

	h.Stop()
	gt.open() // let the parked send fail on the closed transport

	waitFor(t, 5*time.Second, func() bool { return fc.releases.Load() >= 1 }, "loop exited after the post-Stop send failure")
	if snap := h.Stats(); snap.Errors != 0 {
		t.Errorf("Stats().Errors = %d, want 0 (post-Stop send failure is not an error)", snap.Errors)
	}
}

// TestH264SendFailureAfterStopNotCounted: the same shutdown race on the H264 SendFrame wire.
func TestH264SendFailureAfterStopNotCounted(t *testing.T) {
	fc := newFakeCapture()
	gt := &gatedTransport{fakeTransport: &fakeTransport{clients: 1}, enter: make(chan struct{}, 8), gate: make(chan struct{})}
	enc := &fakeEncoder{backend: "software", steps: []fakeEncodeStep{
		{pkts: []goencode.Packet{{Data: []byte("k"), Keyframe: true}}},
	}}
	h := startFakeHost(t, Config{H264: true, EncoderBackend: "software", Resolution: "original"}, fc, gt,
		&fakeEncoderFactory{encoders: []*fakeEncoder{enc}})
	t.Cleanup(gt.open)

	select {
	case <-gt.enter:
	case <-time.After(5 * time.Second):
		t.Fatal("loop never reached SendFrame")
	}

	h.Stop()
	gt.open() // let the parked send fail on the closed transport

	waitFor(t, 5*time.Second, func() bool { return fc.releases.Load() >= 1 }, "loop exited after the post-Stop send failure")
	if snap := h.Stats(); snap.Errors != 0 {
		t.Errorf("Stats().Errors = %d, want 0 (post-Stop send failure is not an error)", snap.Errors)
	}
}

// TestStartTwiceRejected: a running host refuses Start.
func TestStartTwiceRejected(t *testing.T) {
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{}, newFakeCapture(), tr, &fakeEncoderFactory{})
	if err := h.Start(); !errors.Is(err, errHostAlreadyRunning) {
		t.Fatalf("second Start = %v, want errHostAlreadyRunning", err)
	}
}

// TestStartAfterStopRejected: one Start per Host lifetime.
func TestStartAfterStopRejected(t *testing.T) {
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{}, newFakeCapture(), tr, &fakeEncoderFactory{})
	h.Stop()
	if err := h.Start(); !errors.Is(err, errHostAlreadyStopped) {
		t.Fatalf("Start after Stop = %v, want errHostAlreadyStopped", err)
	}
}

// TestStartCaptureFailureClean: a capture constructor failure rolls the host back to not-running.
func TestStartCaptureFailureClean(t *testing.T) {
	old := newCaptureSourceFn
	newCaptureSourceFn = func(uint, string) (captureSource, string, error) {
		return nil, "", errors.New("no DDA, no GDI")
	}
	t.Cleanup(func() { newCaptureSourceFn = old })

	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.Start(); err == nil {
		t.Fatal("Start succeeded without a capture source")
	}
	if h.running.Load() {
		t.Error("host left running after a failed Start")
	}
	_ = h.Stats()
}

// TestStartGetSizeFailureReleases: a GetSize failure releases the unused source before reporting.
func TestStartGetSizeFailureReleases(t *testing.T) {
	fc := newFakeCapture()
	fc.w = 0
	old := newCaptureSourceFn
	newCaptureSourceFn = func(uint, string) (captureSource, string, error) { return fc, "fake", nil }
	t.Cleanup(func() { newCaptureSourceFn = old })

	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.Start(); err == nil {
		t.Fatal("Start succeeded with a broken GetSize")
	}
	if got := fc.releases.Load(); got != 1 {
		t.Fatalf("Release calls = %d, want 1 (unused source released)", got)
	}
	if h.running.Load() {
		t.Error("host left running after a failed Start")
	}
}
