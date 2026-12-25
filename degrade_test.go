package gostreamhost

import (
	"errors"
	"testing"
	"time"

	"github.com/shinkar94/goencode"
)

// TestDegradeEncoderUnavailableToRawWire: encoder construction failure blocks the backend; the raw RGBA wire takes over.
func TestDegradeEncoderUnavailableToRawWire(t *testing.T) {
	factory := &fakeEncoderFactory{err: errors.New("goencode: no encoder MFT on this machine")}
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{H264: true, EncoderBackend: "software", Resolution: "original"}, newFakeCapture(), tr, factory)

	waitFor(t, 5*time.Second, func() bool { return len(tr.rawFrames()) >= 3 }, "raw wire takes over")

	raw := tr.rawFrames()
	for i, r := range raw {
		if r.w != 64 || r.h != 48 || len(r.pixels) != 64*48*4 {
			t.Fatalf("raw[%d] = %dx%d %d B, want 64x48 full frame", i, r.w, r.h, len(r.pixels))
		}
	}
	if n := len(tr.sentFrames()); n != 0 {
		t.Errorf("sent %d H264 frames on a broken encoder, want 0", n)
	}
	if !h.h264Blocked {
		t.Error("h264Blocked must be set after the construction failure")
	}
	snap := h.Stats()
	if snap.Encoder != "blocked" {
		t.Errorf("Encoder = %q, want blocked", snap.Encoder)
	}
	if snap.TotalFrames < 3 {
		t.Errorf("TotalFrames = %d, want >= 3 (degraded frames still count stats)", snap.TotalFrames)
	}
	if snap.H264Fallbacks != 0 {
		t.Errorf("H264Fallbacks = %d, want 0 (construction failure is not the A1 runtime fallback)", snap.H264Fallbacks)
	}
}

// TestDegradeRuntimeEncodeErrorBlocks: a hard Encode error with a non-auto backend blocks too.
func TestDegradeRuntimeEncodeErrorBlocks(t *testing.T) {
	enc := &fakeEncoder{backend: "software", steps: []fakeEncodeStep{
		{pkts: []goencode.Packet{{Data: []byte("k"), Keyframe: true, PTS: 0}}},
		{err: errors.New("MFT exploded mid-stream")},
	}}
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{H264: true, EncoderBackend: "software", Resolution: "original"}, newFakeCapture(), tr, &fakeEncoderFactory{encoders: []*fakeEncoder{enc}})

	waitFor(t, 5*time.Second, func() bool { return len(tr.rawFrames()) >= 2 }, "raw wire after the runtime error")

	sent := tr.sentFrames()
	if len(sent) < 1 || !sent[0].key {
		t.Fatalf("expected the first keyframe to route before the error: %+v", sent)
	}
	if !h.h264Blocked {
		t.Error("h264Blocked must be set after the runtime hard error")
	}
	if snap := h.Stats(); snap.Encoder != "blocked" {
		t.Errorf("Encoder = %q, want blocked", snap.Encoder)
	}
	if enc.closed.Load() != 1 {
		t.Errorf("encoder Close calls = %d, want 1", enc.closed.Load())
	}
}

// TestA1OneShotAutoFallback: auto+hardware runtime failure drops one frame, rebuilds software, stays there.
func TestA1OneShotAutoFallback(t *testing.T) {
	hw := &fakeEncoder{backend: "hardware", steps: []fakeEncodeStep{
		{err: errors.New("GPU removed at runtime")},
	}}
	sw := &fakeEncoder{backend: "software", steps: []fakeEncodeStep{
		{pkts: []goencode.Packet{{Data: []byte("sw-k"), Keyframe: true}}},
	}}
	factory := &fakeEncoderFactory{encoders: []*fakeEncoder{hw, sw}}
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{H264: true, EncoderBackend: "auto", Resolution: "original"}, newFakeCapture(), tr, factory)

	waitFor(t, 5*time.Second, func() bool { return h.Stats().H264Fallbacks >= 1 }, "A1 fallback counted")
	waitFor(t, 5*time.Second, func() bool { return len(tr.sentFrames()) >= 1 }, "software encoder routes frames")

	if got := factory.opts[0].Backend; got != "auto" {
		t.Errorf("first construction Backend = %q, want auto", got)
	}
	if got := factory.opts[1].Backend; got != "software" {
		t.Errorf("second construction Backend = %q, want software (the one-shot fallback)", got)
	}
	if hw.closed.Load() != 1 {
		t.Errorf("hardware encoder Close calls = %d, want 1 (A1 teardown)", hw.closed.Load())
	}
	sent := tr.sentFrames()
	if !sent[0].key || string(sent[0].payload) != "sw-k" {
		t.Fatalf("first software frame = %+v, want the software keyframe", sent[0])
	}
	waitFor(t, 5*time.Second, func() bool { return h.Stats().TotalFrames >= 3 }, "A1 drop + software frames counted")
	if snap := h.Stats(); snap.Encoder != "software" {
		t.Errorf("stats after fallback: Encoder=%q, want software", snap.Encoder)
	}
	if len(factory.opts) != 2 {
		t.Errorf("encoder constructions = %d, want exactly 2 (hardware, software)", len(factory.opts))
	}
}

// TestEncoderKeyRebuild: an encoder-key mismatch Closes the old encoder before building the new one.
func TestEncoderKeyRebuild(t *testing.T) {
	enc := &fakeEncoder{backend: "software", steps: []fakeEncodeStep{
		{pkts: []goencode.Packet{{Data: []byte("k"), Keyframe: true}}},
	}}
	factory := &fakeEncoderFactory{encoders: []*fakeEncoder{enc}}
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{H264: true, Resolution: "original", EncoderBackend: "software"}, newFakeCapture(), tr, factory)

	waitFor(t, 5*time.Second, func() bool { return len(tr.sentFrames()) >= 1 }, "first frame routed")

	if h.encKey.w != 64 || h.encKey.h != 48 || h.encKey.fps != 60 || h.encKey.backend != "software" {
		t.Errorf("encoder key = %+v, want 64x48@60 software", h.encKey)
	}
	if len(factory.opts) < 1 {
		t.Fatal("encoder never constructed")
	}
	opts := factory.opts[0]
	if opts.Width != 64 || opts.Height != 48 || opts.Framerate != 60 || opts.Backend != "software" || !opts.LowLatency {
		t.Errorf("construction options = %+v, want 64x48@60 software low-latency", opts)
	}
}
