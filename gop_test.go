package gostreamhost

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/shinkar94/goencode"
)

func ringPTS(t *testing.T, msg []byte) int64 {
	t.Helper()
	if len(msg) < 14 || msg[0] != 0x02 {
		t.Fatalf("not a 0x02 wire message: %x", msg)
	}
	return int64(binary.LittleEndian.Uint64(msg[2:10]))
}

// TestGOPRingCap512: the ring never grows past 512 entries.
func TestGOPRingCap512(t *testing.T) {
	tr := newWSTransport(0)
	tr.SendFrame([]byte("k1"), true, 1)
	for i := int64(2); i <= 601; i++ {
		if err := tr.SendFrame([]byte("v"), false, i); err != nil {
			t.Fatalf("SendFrame: %v", err)
		}
	}
	ring := tr.lastMessagesCopy()
	if len(ring) != gopReplayCap {
		t.Fatalf("ring length = %d, want %d", len(ring), gopReplayCap)
	}
	if got := ringPTS(t, ring[0]); got != 90 {
		t.Errorf("oldest retained pts = %d, want 90", got)
	}
	if got := ringPTS(t, ring[len(ring)-1]); got != 601 {
		t.Errorf("newest retained pts = %d, want 601", got)
	}
}

// TestGOPRingResetsOnKeyframe: a keyframe clears the ring before appending.
func TestGOPRingResetsOnKeyframe(t *testing.T) {
	tr := newWSTransport(0)
	tr.SendFrame([]byte("k1"), true, 1)
	for i := int64(2); i <= 40; i++ {
		tr.SendFrame([]byte("v"), false, i)
	}
	tr.SendFrame([]byte("k2"), true, 41)
	ring := tr.lastMessagesCopy()
	if len(ring) != 1 {
		t.Fatalf("ring length after keyframe = %d, want 1", len(ring))
	}
	if got := ringPTS(t, ring[0]); got != 41 {
		t.Errorf("replay pts = %d, want 41", got)
	}
	if ring[0][1] != 1 {
		t.Errorf("key flag = %d, want 1", ring[0][1])
	}
}

// TestGOPReplayOrder: replay returns packets in encode order as deep copies.
func TestGOPReplayOrder(t *testing.T) {
	tr := newWSTransport(0)
	tr.SendFrame([]byte("k"), true, 3)
	tr.SendFrame([]byte("i1"), false, 4)
	tr.SendFrame([]byte("i2"), false, 5)

	ring := tr.lastMessagesCopy()
	if len(ring) != 3 {
		t.Fatalf("ring length = %d, want 3", len(ring))
	}
	wantPTS := []int64{3, 4, 5}
	for i, m := range ring {
		if got := ringPTS(t, m); got != wantPTS[i] {
			t.Errorf("ring[%d] pts = %d, want %d", i, got, wantPTS[i])
		}
		if m[1] != map[bool]byte{true: 1, false: 0}[i == 0] {
			t.Errorf("ring[%d] key flag = %d", i, m[1])
		}
	}

	ring[0][14] = 0xFF
	fresh := tr.lastMessagesCopy()
	if fresh[0][14] == 0xFF {
		t.Fatal("replay aliases the internal ring buffer")
	}
}

// TestGOPResetCapability: resetGOP clears the ring; the next packet starts a fresh GOP.
func TestGOPResetCapability(t *testing.T) {
	tr := newWSTransport(0)
	tr.SendFrame([]byte("k"), true, 1)
	tr.SendFrame([]byte("i"), false, 2)
	var trI Transport = tr
	rs, ok := trI.(gopResetter)
	if !ok {
		t.Fatal("wsTransport does not implement the gopResetter capability")
	}
	rs.resetGOP()

	tr.SendFrame([]byte("new"), false, 3)
	ring := tr.lastMessagesCopy()
	if len(ring) != 1 {
		t.Fatalf("ring after reset + first packet = %d entries, want 1", len(ring))
	}
	if got := ringPTS(t, ring[0]); got != 3 {
		t.Errorf("ring pts = %d, want 3 (no old-GOP packets mixed in)", got)
	}
}

// TestWireSizeOfLastSend: wireSizer reports the built message size (payload + 14-byte header).
func TestWireSizeOfLastSend(t *testing.T) {
	tr := newWSTransport(0)
	tr.SendFrame([]byte("abcd"), true, 9)
	if got := tr.lastWireBytes(); got != 14+4 {
		t.Errorf("lastWireBytes = %d, want %d", got, 14+4)
	}
	if _, ok := Transport(tr).(wireSizer); !ok {
		t.Fatal("wsTransport does not implement the wireSizer capability")
	}
}

// TestSendFrameKeyFlagAndPTSEncoding: SendFrame routes (frame, key, pts) into the exact golden wire layout.
func TestSendFrameKeyFlagAndPTSEncoding(t *testing.T) {
	tr := newWSTransport(0)
	if err := tr.SendFrame([]byte("k"), true, 1); err != nil {
		t.Fatalf("SendFrame: %v", err)
	}
	if err := tr.SendFrame([]byte("i"), false, 2); err != nil {
		t.Fatalf("SendFrame: %v", err)
	}
	ring := tr.lastMessagesCopy()
	want0 := buildH264Message(goencode.Packet{Data: []byte("k"), Keyframe: true, PTS: 1})
	want1 := buildH264Message(goencode.Packet{Data: []byte("i"), Keyframe: false, PTS: 2})
	if !bytes.Equal(ring[0], want0) || !bytes.Equal(ring[1], want1) {
		t.Fatalf("ring wire mismatch: %x / %x", ring[0], ring[1])
	}
}

// TestTransportClosedRejectsSend: sends after Close return errTransportClosed.
func TestTransportClosedRejectsSend(t *testing.T) {
	tr := newWSTransport(0)
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("double Close: %v", err)
	}
	if err := tr.SendFrame([]byte("x"), true, 1); err == nil {
		t.Fatal("SendFrame after Close succeeded, want errTransportClosed")
	}
	if err := tr.SendRawFrame([]byte{1}, 1, 1); err == nil {
		t.Fatal("SendRawFrame after Close succeeded, want errTransportClosed")
	}
}
