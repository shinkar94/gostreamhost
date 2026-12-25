package gostreamhost

import (
	"errors"
	"fmt"
)

// errTransportClosed is returned by SendFrame/SendRawFrame after Close.
var errTransportClosed = errors.New("gostreamhost: transport is closed")

// Transport routes encoded frames to clients; implementations must be safe for concurrent use.
type Transport interface {
	// SendFrame routes one encoded Annex-B frame to every attached client.
	SendFrame(frame []byte, key bool, pts int64) error
	// Stats returns a snapshot of the transport counters.
	Stats() TransportStats
	// Close disconnects every client; idempotent, sends after Close return errTransportClosed.
	Close() error
}

// TransportStats is the counter snapshot of one Transport.
type TransportStats struct {
	// Name is the resolved backend name ("ws" in v0.1.0).
	Name string
	// Clients is the number of currently attached clients.
	Clients int
	// FramesSent counts successful per-client frame deliveries.
	FramesSent int64
	// BytesSent counts wire bytes handed to successfully written frames.
	BytesSent int64
	// SendErrors counts video-path client write failures (each drops and closes the dead client).
	SendErrors int64
	// AudioDrops counts 0x03 write failures; audio drops never close a client.
	AudioDrops uint64
}

// RawFrameSender is the optional Transport capability for the raw RGBA fallback wire (0x01).
type RawFrameSender interface {
	// SendRawFrame wraps one RGBA frame into the 0x01 wire message and routes it to every client.
	SendRawFrame(rgba []byte, w, h int) error
}

// AudioSender is the optional Transport capability for the audio wire (0x03).
type AudioSender interface {
	// SendAudio routes one pre-built 0x03 wire message to every client; failures are drop-not-close.
	SendAudio(wire []byte) (drops int)
}

// wireSizer reports the size of the last built wire message (read right after SendFrame by ownership).
type wireSizer interface {
	lastWireBytes() int
}

// gopResetter clears the connect replay ring after an H264 encoder rebuild.
type gopResetter interface {
	resetGOP()
}

// selectTransport resolves the config knob: "" and "auto" resolve to ws; webrtc/wt fail in v0.1.0.
func selectTransport(name string) (string, error) {
	switch name {
	case "", "auto", "ws":
		return "ws", nil
	case "webrtc", "wt":
		return "", fmt.Errorf("%w: %q", errTransportNotSupported, name)
	default:
		return "", fmt.Errorf("transport must be one of %v, got %q", []string{"auto", "ws", "webrtc", "wt"}, name)
	}
}

// newTransport builds the resolved backend.
func newTransport(name string, monitorIndex uint) (Transport, error) {
	resolved, err := selectTransport(name)
	if err != nil {
		return nil, err
	}
	switch resolved {
	case "ws":
		return newWSTransport(monitorIndex), nil
	}
	// Unreachable while selectTransport only resolves to "ws"; kept for future backend arms.
	return nil, fmt.Errorf("transport %q has no backend in v0.1.0", resolved)
}

var newTransportFn = newTransport
