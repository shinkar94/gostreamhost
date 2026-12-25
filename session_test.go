package gostreamhost

import (
	"testing"
	"time"

	"github.com/shinkar94/goencode"
)

// TestSessionFrameRoutingAndPTS: warm-up -> keyframe -> inters route with correct flags, PTS and stats.
func TestSessionFrameRoutingAndPTS(t *testing.T) {
	enc := &fakeEncoder{backend: "software", steps: []fakeEncodeStep{
		{},
		{pkts: []goencode.Packet{{Data: []byte("k"), Keyframe: true, PTS: 1}}},
		{pkts: []goencode.Packet{{Data: []byte("i1"), Keyframe: false, PTS: 2}}},
		{pkts: []goencode.Packet{{Data: []byte("i2"), Keyframe: false, PTS: 3}}},
	}}
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{H264: true, Resolution: "original"}, newFakeCapture(), tr, &fakeEncoderFactory{encoders: []*fakeEncoder{enc}})

	waitFor(t, 5*time.Second, func() bool { return len(tr.sentFrames()) >= 3 }, "3 routed frames")

	sent := tr.sentFrames()
	if !sent[0].key {
		t.Errorf("first routed frame key = false, want true (keyframe)")
	}
	for i, s := range sent[:3] {
		if s.key == (i != 0) {
			t.Errorf("sent[%d].key = %v, wrong flag", i, s.key)
		}
		if string(s.payload) != []string{"k", "i1", "i2"}[i] {
			t.Errorf("sent[%d].payload = %q", i, s.payload)
		}
	}
	last := int64(0)
	for i, s := range sent[:3] {
		if s.pts != int64(i+1) {
			t.Errorf("sent[%d].pts = %d, want %d", i, s.pts, i+1)
		}
		if s.pts <= last && i > 0 {
			t.Errorf("PTS not monotonic at %d: %d <= %d", i, s.pts, last)
		}
		last = s.pts
	}

	pts := enc.receivedPTS()
	if len(pts) < 4 {
		t.Fatalf("encoder received %d frames, want >= 4 (warm-up included)", len(pts))
	}
	for i := 1; i < len(pts); i++ {
		if pts[i] != pts[i-1]+1 {
			t.Fatalf("encoder PTS not consecutive at %d: %v", i, pts)
		}
	}

	waitFor(t, 5*time.Second, func() bool { return h.Stats().TotalFrames >= int64(len(pts)) }, "stats catch up")
	snap := h.Stats()
	if snap.Encoder != "software" {
		t.Errorf("Encoder = %q, want software", snap.Encoder)
	}
	if snap.EncodeTargetW != 64 || snap.EncodeTargetH != 48 {
		t.Errorf("EncodeTarget = %dx%d, want the encoder key 64x48", snap.EncodeTargetW, snap.EncodeTargetH)
	}
	if snap.FrameBytes == 0 {
		t.Errorf("FrameBytes = 0, want the routed wire size")
	}

	h.stats.mu.Lock()
	var warm *frameSample
	for i := 0; i < h.stats.sampleCount; i++ {
		s := h.stats.samples[i]
		if s.frameBytes == 0 && s.encoder == "software" {
			warm = &h.stats.samples[i]
			break
		}
	}
	h.stats.mu.Unlock()
	if warm == nil {
		t.Fatal("no warm-up sample recorded (frameBytes 0 with live encoder)")
	}
	if warm.sendMs != 0 || warm.encTargetW != 64 || warm.encTargetH != 48 {
		t.Fatalf("warm-up sample wrong: %+v", *warm)
	}
}

// TestSessionNoClientGating: with no clients the loop captures but skips processing and stats.
func TestSessionNoClientGating(t *testing.T) {
	tr := &fakeTransport{clients: 0}
	h := startFakeHost(t, Config{H264: true, Resolution: "original"}, newFakeCapture(), tr, &fakeEncoderFactory{})

	waitFor(t, 5*time.Second, func() bool { return h.currentSource() != nil && h.Stats().TotalFrames == 0 }, "loop running")

	time.Sleep(100 * time.Millisecond)
	if n := len(tr.sentFrames()); n != 0 {
		t.Errorf("sent %d frames with no clients, want 0", n)
	}
	if n := len(tr.rawFrames()); n != 0 {
		t.Errorf("sent %d raw frames with no clients, want 0", n)
	}
	if snap := h.Stats(); snap.TotalFrames != 0 {
		t.Errorf("TotalFrames = %d with no clients, want 0 (gated before processing)", snap.TotalFrames)
	}
}

// TestSessionRawWireRouting: without H264 the processed frame routes as the 0x01 wire at source dims.
func TestSessionRawWireRouting(t *testing.T) {
	var patternSet bool
	fc := newFakeCapture()
	fc.onFrame = func(buf []byte) {
		if !patternSet {
			for i := range buf {
				buf[i] = byte(i * 7)
			}
			patternSet = true
		}
	}
	tr := &fakeTransport{clients: 1}
	h := startFakeHost(t, Config{Resolution: "original"}, fc, tr, &fakeEncoderFactory{})

	waitFor(t, 5*time.Second, func() bool { return len(tr.rawFrames()) >= 2 }, "raw frames routed")

	raw := tr.rawFrames()
	for i, r := range raw {
		if r.w != 64 || r.h != 48 {
			t.Errorf("raw[%d] dims = %dx%d, want source 64x48 (original)", i, r.w, r.h)
		}
		if len(r.pixels) != 64*48*4 {
			t.Errorf("raw[%d] pixel bytes = %d, want %d", i, len(r.pixels), 64*48*4)
		}
	}
	snap := h.Stats()
	if snap.Encoder != "" {
		t.Errorf("Encoder = %q, want empty (raw RGBA wire)", snap.Encoder)
	}
	if snap.FrameBytes != 64*48*4 {
		t.Errorf("FrameBytes = %d, want pixel bytes %d", snap.FrameBytes, 64*48*4)
	}
	if snap.TotalFrames < 2 {
		t.Errorf("TotalFrames = %d, want >= 2", snap.TotalFrames)
	}
}
