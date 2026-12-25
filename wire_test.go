package gostreamhost

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/shinkar94/goencode"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad golden hex: %v", err)
	}
	return b
}

// TestGoldenH264Wire pins [0x02][key:u8][pts:u64 LE][len:u32 LE][annexb].
func TestGoldenH264Wire(t *testing.T) {
	payload := mustHex(t, "000000016588ae")
	msg := buildH264Message(goencode.Packet{Data: payload, Keyframe: true, PTS: 1234})
	want := mustHex(t, "0201"+"d204000000000000"+"07000000"+"000000016588ae")
	if !bytes.Equal(msg, want) {
		t.Fatalf("keyframe wire = %x, want %x", msg, want)
	}

	msg = buildH264Message(goencode.Packet{Data: mustHex(t, "aabb"), Keyframe: false, PTS: 77})
	want = mustHex(t, "0200"+"4d00000000000000"+"02000000"+"aabb")
	if !bytes.Equal(msg, want) {
		t.Fatalf("inter frame wire = %x, want %x", msg, want)
	}

	msg = buildH264Message(goencode.Packet{PTS: 0})
	if len(msg) != 14 || msg[0] != 0x02 {
		t.Fatalf("empty payload wire = %x, want a 14-byte 0x02 header", msg)
	}
}

// TestGoldenRGBAWire pins [0x01][w:u32 LE][h:u32 LE][pixels].
func TestGoldenRGBAWire(t *testing.T) {
	pixels := make([]byte, 16)
	for i := range pixels {
		pixels[i] = byte(i)
	}
	msg := buildRGBAMessage(2, 2, pixels)
	want := mustHex(t, "01"+"02000000"+"02000000"+"000102030405060708090a0b0c0d0e0f")
	if !bytes.Equal(msg, want) {
		t.Fatalf("raw wire = %x, want %x", msg, want)
	}
}

// TestGoldenAudioWire pins [0x03][ptsUs:i64 LE][flags:u8 bit0=silence][len:u32 LE][opus payload].
func TestGoldenAudioWire(t *testing.T) {
	msg := buildAudioMessage(AudioPacket{Data: []byte("opus"), PTS: 1000, Silence: true})
	want := mustHex(t, "03"+"e803000000000000"+"01"+"04000000"+"6f707573")
	if !bytes.Equal(msg, want) {
		t.Fatalf("audio wire (silence) = %x, want %x", msg, want)
	}

	msg = buildAudioMessage(AudioPacket{Data: []byte("zz"), PTS: -1})
	want = mustHex(t, "03"+"ffffffffffffffff"+"00"+"02000000"+"7a7a")
	if !bytes.Equal(msg, want) {
		t.Fatalf("audio wire (non-silence) = %x, want %x", msg, want)
	}
}
