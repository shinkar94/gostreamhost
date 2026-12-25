package gostreamhost

import (
	"bytes"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/shinkar94/goencode"
)

const e2eKeyPayload = "annexb-keyframe-payload"

func e2eExpectedKeyframe(t *testing.T) []byte {
	t.Helper()
	return buildH264Message(goencode.Packet{Data: []byte(e2eKeyPayload), Keyframe: true, PTS: 1})
}

func dialWS(t *testing.T, srvURL string) *websocket.Conn {
	t.Helper()
	u, _ := url.Parse("ws" + strings.TrimPrefix(srvURL, "http") + "/ws/stream?monitor=0")
	c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		t.Fatalf("dial %s: %v", u, err)
	}
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	return c
}

// TestE2EStreamFlow: a live client gets the keyframe; a late client gets the GOP replay; Stop closes both.
func TestE2EStreamFlow(t *testing.T) {
	enc := &fakeEncoder{backend: "software", steps: []fakeEncodeStep{
		{},
		{pkts: []goencode.Packet{{Data: []byte(e2eKeyPayload), Keyframe: true, PTS: 1}}},
	}}
	fc := newFakeCapture()
	factory := &fakeEncoderFactory{encoders: []*fakeEncoder{enc}}

	oldCapture, oldEncoder := newCaptureSourceFn, newEncoderFn
	newCaptureSourceFn = func(uint, string) (captureSource, string, error) { return fc, "fake", nil }
	newEncoderFn = factory.new
	t.Cleanup(func() { newCaptureSourceFn, newEncoderFn = oldCapture, oldEncoder })

	h, err := New(Config{FPS: 60, H264: true, EncoderBackend: "software"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws/stream", h.ServeWS)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	if err := h.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, ok := h.currentTransport().(*wsTransport); !ok {
		t.Fatalf("transport = %T, want *wsTransport", h.currentTransport())
	}

	c1 := dialWS(t, srv.URL)
	defer c1.Close()

	waitFor(t, 5*time.Second, func() bool {
		return h.Stats().TotalFrames >= 2
	}, "session processed the scripted frames")

	kind, msg1, err := c1.ReadMessage()
	if err != nil {
		t.Fatalf("c1 read: %v", err)
	}
	if kind != websocket.BinaryMessage {
		t.Fatalf("c1 message kind = %d, want binary", kind)
	}
	want := e2eExpectedKeyframe(t)
	if !bytes.Equal(msg1, want) {
		t.Fatalf("c1 message = %x, want golden keyframe %x", msg1, want)
	}
	if msg1[0] != 0x02 || msg1[1] != 1 {
		t.Fatalf("c1 header = % x, want 0x02 keyframe", msg1[:2])
	}
	if pts := int64(binary.LittleEndian.Uint64(msg1[2:10])); pts != 1 {
		t.Fatalf("c1 pts = %d, want 1", pts)
	}

	c2 := dialWS(t, srv.URL)
	defer c2.Close()
	kind, msg2, err := c2.ReadMessage()
	if err != nil {
		t.Fatalf("c2 read (replay): %v", err)
	}
	if kind != websocket.BinaryMessage || !bytes.Equal(msg2, want) {
		t.Fatalf("c2 replay = (%d) %x, want binary %x", kind, msg2, want)
	}

	h.Stop()
	c1.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := c1.ReadMessage(); err == nil {
		t.Fatal("c1 still receiving after Stop")
	}

	c3 := dialWS(t, srv.URL)
	defer c3.Close()
	_, msg3, err := c3.ReadMessage()
	if err != nil {
		t.Fatalf("c3 read: %v", err)
	}
	if !bytes.Equal(msg3, []byte(`{"error":"stream_not_running"}`)) {
		t.Fatalf("c3 message = %q, want the pinned not-running JSON", msg3)
	}

	waitFor(t, 5*time.Second, func() bool { return fc.releases.Load() == 1 }, "capture released once")
	time.Sleep(50 * time.Millisecond)
	if got := fc.releases.Load(); got != 1 {
		t.Fatalf("Release calls = %d, want 1", got)
	}
}
