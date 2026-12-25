package gostreamhost

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shinkar94/goaudio"
	"github.com/shinkar94/goencode"
)

type fakeCapture struct {
	w, h      int
	frameErr  error
	onFrame   func(buffer []byte) // optional per-call hook (pattern fill, panic)
	frames    atomic.Int32
	releases  atomic.Int32
	releaseCh chan struct{} // buffered, non-blocking: one token per Release
}

func newFakeCapture() *fakeCapture {
	return &fakeCapture{w: 64, h: 48, releaseCh: make(chan struct{}, 8)}
}

func (f *fakeCapture) GetSize() (int, int, error) {
	if f.w == 0 {
		return 0, 0, errors.New("fake capture: no size")
	}
	return f.w, f.h, nil
}

func (f *fakeCapture) GetFrameBGRA(buffer []byte, timeoutMs uint) error {
	f.frames.Add(1)
	if f.onFrame != nil {
		f.onFrame(buffer)
	}
	return f.frameErr
}

func (f *fakeCapture) SetCaptureCursor(bool) {}

func (f *fakeCapture) Release() {
	f.releases.Add(1)
	select {
	case f.releaseCh <- struct{}{}:
	default:
	}
}

type fakeEncodeStep struct {
	pkts []goencode.Packet
	err  error
}

type fakeEncoder struct {
	mu      sync.Mutex
	backend string
	steps   []fakeEncodeStep
	idx     int
	frames  []int64 // PTS of every frame received (monotonicity pin)
	closed  atomic.Int32
}

func (e *fakeEncoder) Encode(f goencode.Frame) ([]goencode.Packet, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.frames = append(e.frames, f.PTS)
	if e.idx < len(e.steps) {
		st := e.steps[e.idx]
		e.idx++
		return st.pkts, st.err
	}
	return nil, nil // script exhausted: warm-up forever
}

func (e *fakeEncoder) Close() error {
	e.closed.Add(1)
	return nil
}

func (e *fakeEncoder) Backend() string { return e.backend }

func (e *fakeEncoder) receivedPTS() []int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]int64(nil), e.frames...)
}

type fakeEncoderFactory struct {
	encoders []*fakeEncoder
	opts     []goencode.Options
	err      error // when set, every construction fails
}

func (f *fakeEncoderFactory) new(opts goencode.Options) (goencode.Encoder, error) {
	f.opts = append(f.opts, opts)
	if f.err != nil {
		return nil, f.err
	}
	if len(f.encoders) == 0 {
		return &fakeEncoder{backend: "software"}, nil
	}
	e := f.encoders[0]
	f.encoders = f.encoders[1:]
	return e, nil
}

type fakeSent struct {
	payload []byte
	key     bool
	pts     int64
}

type fakeRaw struct {
	pixels []byte
	w, h   int
}

type fakeTransport struct {
	mu      sync.Mutex
	sent    []fakeSent
	raws    []fakeRaw
	audios  [][]byte
	clients int   // reported by Stats (gating input)
	wireLen int   // lastWireBytes answer; 0 -> len(payload)
	drops   int   // SendAudio answer
	sendErr error // SendFrame/SendRawFrame failure injection
	closed  atomic.Bool
	closes  atomic.Int32
}

func (f *fakeTransport) SendFrame(frame []byte, key bool, pts int64) error {
	if f.closed.Load() {
		return errTransportClosed
	}
	if f.sendErr != nil {
		return f.sendErr
	}
	f.mu.Lock()
	cp := append([]byte(nil), frame...)
	f.sent = append(f.sent, fakeSent{payload: cp, key: key, pts: pts})
	f.mu.Unlock()
	return nil
}

func (f *fakeTransport) SendRawFrame(rgba []byte, w, h int) error {
	if f.closed.Load() {
		return errTransportClosed
	}
	if f.sendErr != nil {
		return f.sendErr
	}
	f.mu.Lock()
	f.raws = append(f.raws, fakeRaw{pixels: append([]byte(nil), rgba...), w: w, h: h})
	f.mu.Unlock()
	return nil
}

func (f *fakeTransport) SendAudio(wire []byte) (drops int) {
	f.mu.Lock()
	f.audios = append(f.audios, append([]byte(nil), wire...))
	f.mu.Unlock()
	return f.drops
}

func (f *fakeTransport) lastWireBytes() int {
	if f.wireLen != 0 {
		return f.wireLen
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := len(f.sent); n > 0 {
		return len(f.sent[n-1].payload)
	}
	return 0
}

func (f *fakeTransport) resetGOP() {}

func (f *fakeTransport) Stats() TransportStats {
	return TransportStats{Name: "fake", Clients: f.clients}
}

func (f *fakeTransport) Close() error {
	f.closes.Add(1)
	f.closed.Store(true)
	return nil
}

func (f *fakeTransport) sentFrames() []fakeSent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeSent(nil), f.sent...)
}

func (f *fakeTransport) rawFrames() []fakeRaw {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeRaw(nil), f.raws...)
}

func (f *fakeTransport) audioCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.audios)
}

type fakeAudioStep struct {
	pkt AudioPacket
	err error
}

type fakeAudioSource struct {
	mu         sync.Mutex
	steps      []fakeAudioStep
	idx        int
	pktCh      chan AudioPacket // after the script: wait-mode (stale-broadcast test)
	stopSig    chan struct{}    // closed by Close to release a waiting read
	closeOnce  sync.Once
	stats      AudioSessionStats
	entered    chan struct{} // non-blocking token per ReadPacket entry
	closeErr   error         // returned by Close (default nil)
	closes     atomic.Int32
	endedOnErr chan struct{} // closed when ReadPacket returns a non-EOF error
}

func newFakeAudioSource(steps ...fakeAudioStep) *fakeAudioSource {
	return &fakeAudioSource{
		steps:      steps,
		stopSig:    make(chan struct{}),
		entered:    make(chan struct{}, 64),
		endedOnErr: make(chan struct{}, 1),
	}
}

func (f *fakeAudioSource) inWaitMode() {
	f.mu.Lock()
	f.pktCh = make(chan AudioPacket, 8)
	f.mu.Unlock()
}

func (f *fakeAudioSource) packetChan() chan AudioPacket {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pktCh
}

func (f *fakeAudioSource) Start() error { return nil }

func (f *fakeAudioSource) ReadPacket() (AudioPacket, error) {
	select {
	case f.entered <- struct{}{}:
	default:
	}
	f.mu.Lock()
	if f.idx < len(f.steps) {
		st := f.steps[f.idx]
		f.idx++
		f.mu.Unlock()
		if st.err != nil {
			select {
			case f.endedOnErr <- struct{}{}:
			default:
			}
			return AudioPacket{}, st.err
		}
		f.notePacket(st.pkt)
		return st.pkt, nil
	}
	ch := f.pktCh
	f.mu.Unlock()

	if ch == nil {
		// Script done: park until Close (live sessions keep producing until stop).
		<-f.stopSig
		return AudioPacket{}, io.EOF
	}
	select {
	case p := <-ch:
		f.notePacket(p)
		return p, nil
	case <-f.stopSig:
		return AudioPacket{}, io.EOF
	}
}

func (f *fakeAudioSource) notePacket(p AudioPacket) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stats.Packets++
	if p.Silence {
		f.stats.KeepalivePkts++
		f.stats.RmsDbfs = -120
	} else {
		f.stats.PeakDbfs = -6
		f.stats.RmsDbfs = -14
	}
}

func (f *fakeAudioSource) Stats() AudioSessionStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

func (f *fakeAudioSource) Close() error {
	f.closes.Add(1)
	f.closeOnce.Do(func() { close(f.stopSig) })
	return f.closeErr
}

// startFakeHost wires a Host around the fakes; seams restored and the host stopped via t.Cleanup.
func startFakeHost(t *testing.T, cfg Config, src captureSource, tr Transport, enc *fakeEncoderFactory) *Host {
	t.Helper()
	oldCapture, oldEncoder, oldTransport := newCaptureSourceFn, newEncoderFn, newTransportFn
	newCaptureSourceFn = func(uint, string) (captureSource, string, error) { return src, "fake", nil }
	if enc != nil {
		newEncoderFn = enc.new
	}
	newTransportFn = func(string, uint) (Transport, error) { return tr, nil }
	t.Cleanup(func() {
		newCaptureSourceFn, newEncoderFn, newTransportFn = oldCapture, oldEncoder, oldTransport
	})

	if cfg.FPS == 0 {
		cfg.FPS = 60
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := h.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(h.Stop)
	return h
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, d time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", d, msg)
}

var deviceLostErr = errors.New("fake audio: " + goaudio.ErrDeviceLost.Error())
