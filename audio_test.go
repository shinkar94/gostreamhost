package gostreamhost

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestAudioDisabledSnapshotZeros: a disabled hub reports a truthful all-zero snapshot.
func TestAudioDisabledSnapshotZeros(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	snap := h.AudioStats()
	if snap.Enabled {
		t.Error("Enabled = true on a fresh host")
	}
	if snap.Packets != 0 || snap.KeepalivePkts != 0 || snap.QueueDrops != 0 || snap.WireDrops != 0 {
		t.Errorf("counters not zero on a disabled hub: %+v", snap)
	}
	if snap.Silence {
		t.Error("Silence = true on a disabled hub")
	}
	if !snap.StartedAt.IsZero() {
		t.Errorf("StartedAt = %v, want zero on a disabled hub", snap.StartedAt)
	}
}

// TestAudioStartStopCountersZeroed: counters flow while enabled and zero again after StopAudio.
func TestAudioStartStopCountersZeroed(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	src := newFakeAudioSource(
		fakeAudioStep{pkt: AudioPacket{Data: []byte("a"), PTS: 1}},
		fakeAudioStep{pkt: AudioPacket{Data: []byte("s"), PTS: 2, Silence: true}},
	)
	old := newAudioSourceFn
	newAudioSourceFn = func(AudioConfig) (AudioSource, error) { return src, nil }
	t.Cleanup(func() { newAudioSourceFn = old })

	if err := h.StartAudio(AudioConfig{}); err != nil {
		t.Fatalf("StartAudio: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return h.AudioStats().Packets >= 2 }, "pump consumed scripted packets")

	snap := h.AudioStats()
	if !snap.Enabled {
		t.Fatal("audio not enabled after StartAudio")
	}
	if !snap.Silence {
		t.Error("Silence flag not carried from the last keep-alive packet")
	}
	if snap.StartedAt.IsZero() {
		t.Error("StartedAt not set while enabled")
	}

	h.StopAudio()
	snap = h.AudioStats()
	if snap.Enabled {
		t.Error("Enabled = true after StopAudio")
	}
	if snap.Packets != 0 || snap.KeepalivePkts != 0 || snap.WireDrops != 0 || snap.QueueDrops != 0 {
		t.Errorf("counters not zeroed on stop: %+v", snap)
	}
	if snap.Silence || !snap.StartedAt.IsZero() {
		t.Errorf("silence/startedAt tail after stop: %+v", snap)
	}
	if src.closes.Load() != 1 {
		t.Errorf("source Close calls = %d, want 1", src.closes.Load())
	}
	h.StopAudio()
	if src.closes.Load() != 1 {
		t.Errorf("source Close calls after double stop = %d, want 1", src.closes.Load())
	}
}

// TestAudioDropNotClose: a failed audio write counts a wire drop; nothing is closed.
func TestAudioDropNotClose(t *testing.T) {
	tr := &fakeTransport{clients: 1, drops: 2}
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.mu.Lock()
	h.transport = tr
	h.mu.Unlock()

	src := newFakeAudioSource(fakeAudioStep{pkt: AudioPacket{Data: []byte("a"), PTS: 5}})
	old := newAudioSourceFn
	newAudioSourceFn = func(AudioConfig) (AudioSource, error) { return src, nil }
	t.Cleanup(func() { newAudioSourceFn = old })

	if err := h.StartAudio(AudioConfig{}); err != nil {
		t.Fatalf("StartAudio: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return h.AudioStats().WireDrops >= 2 }, "wire drops counted")

	snap := h.AudioStats()
	if snap.WireDrops < 2 {
		t.Fatalf("WireDrops = %d, want >= 2", snap.WireDrops)
	}
	if !snap.Enabled {
		t.Error("audio must stay enabled after drops (audio tolerates loss)")
	}
	if src.closes.Load() != 0 {
		t.Error("drop-not-close violated: the audio source was closed")
	}
	if tr.closes.Load() != 0 {
		t.Error("drop-not-close violated: the transport was closed")
	}
}

// TestAudioStaleBroadcastGuard: a packet read after StopAudio must not broadcast.
func TestAudioStaleBroadcastGuard(t *testing.T) {
	tr := &fakeTransport{clients: 1}
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.mu.Lock()
	h.transport = tr
	h.mu.Unlock()

	src := newFakeAudioSource()
	src.inWaitMode()
	old := newAudioSourceFn
	newAudioSourceFn = func(AudioConfig) (AudioSource, error) { return src, nil }
	t.Cleanup(func() { newAudioSourceFn = old })

	if err := h.StartAudio(AudioConfig{}); err != nil {
		t.Fatalf("StartAudio: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		select {
		case <-src.entered:
			return true
		default:
			return false
		}
	}, "pump entered ReadPacket")

	h.StopAudio()

	pch := src.packetChan()
	select {
	case pch <- AudioPacket{Data: []byte("late"), PTS: 9}:
	default:
		t.Fatal("packet channel not ready")
	}

	time.Sleep(250 * time.Millisecond)
	if n := tr.audioCount(); n != 0 {
		t.Fatalf("stale packet broadcast after StopAudio: %d messages, want 0", n)
	}
	if src.closes.Load() != 1 {
		t.Errorf("source Close calls = %d, want 1 (stop closed it; the pump must not re-close)", src.closes.Load())
	}
}

// TestAudioDeviceLostSelfDisable: a terminal session error disables the hub with zeros and releases the source.
func TestAudioDeviceLostSelfDisable(t *testing.T) {
	h, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	src := newFakeAudioSource(
		fakeAudioStep{pkt: AudioPacket{Data: []byte("a"), PTS: 1}},
		fakeAudioStep{err: deviceLostErr},
	)
	old := newAudioSourceFn
	newAudioSourceFn = func(AudioConfig) (AudioSource, error) { return src, nil }
	t.Cleanup(func() { newAudioSourceFn = old })

	if err := h.StartAudio(AudioConfig{}); err != nil {
		t.Fatalf("StartAudio: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return !h.AudioStats().Enabled }, "hub disabled itself after device loss")

	snap := h.AudioStats()
	if snap.Packets != 0 || snap.WireDrops != 0 || snap.KeepalivePkts != 0 {
		t.Errorf("counters after device loss = %+v, want zeros", snap)
	}
	if src.closes.Load() != 1 {
		t.Errorf("source Close calls = %d, want 1 (self-disable released it)", src.closes.Load())
	}
	select {
	case <-src.endedOnErr:
	default:
		t.Error("device-lost error path not taken")
	}
}

// TestWSTransportAudioDropNotCloseKeepsClient: a timed-out audio write drops without removing the client.
func TestWSTransportAudioDropNotCloseKeepsClient(t *testing.T) {
	tr := newWSTransport(0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.serveWS(true, w, r)
	}))
	defer srv.Close()

	u, _ := url.Parse("ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/stream?monitor=0")
	c1, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c1.Close()

	waitFor(t, 5*time.Second, func() bool { return tr.clientCount() == 1 }, "client registered")

	big := make([]byte, 8<<20)
	drops := 0
	deadline := time.Now().Add(30 * time.Second)
	for drops == 0 && time.Now().Before(deadline) {
		drops = tr.SendAudio(buildAudioMessage(AudioPacket{Data: big, PTS: 1}))
	}
	if drops == 0 {
		t.Fatal("audio writes never hit the deadline against a never-reading client")
	}
	if got := tr.clientCount(); got != 1 {
		t.Fatalf("client count after audio drop = %d, want 1 (drop-not-close keeps the registry)", got)
	}
	if got := tr.Stats(); got.AudioDrops != 1 || got.SendErrors != 0 {
		t.Errorf("transport stats = %+v, want AudioDrops 1 and SendErrors 0 (audio failures never touch the video path)", got)
	}
}
