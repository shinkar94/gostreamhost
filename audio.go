package gostreamhost

import (
	"encoding/binary"
	"errors"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shinkar94/goaudio"
)

// AudioConfig carries the audio knobs; the zero value is the default
// (64 kbps Opus, complexity 5, keep-alive silence).
type AudioConfig struct {
	BitrateKbps int `json:"bitrateKbps"`
	Complexity  int `json:"complexity"`
}

// AudioPacket is one encoded Opus packet: Data, PTS in microseconds, silence flag.
type AudioPacket struct {
	Data    []byte
	PTS     int64
	Silence bool
}

// AudioSessionStats is the session-level counter snapshot.
type AudioSessionStats struct {
	Packets       uint64  // encoded packets enqueued (incl. keep-alive)
	KeepalivePkts uint64  // synthetic silence packets
	PeakDbfs      float64 // measured over the trailing 1 s window
	RmsDbfs       float64
	QueueDrops    uint64 // packets dropped (drop-oldest on queue overflow)
}

// AudioSource is the audio capture seam behind StartAudio: Start, then ReadPacket in a loop.
type AudioSource interface {
	Start() error
	// ReadPacket blocks until the next packet; after Close it returns io.EOF.
	ReadPacket() (AudioPacket, error)
	Stats() AudioSessionStats
	Close() error
}

type goaudioAudioSource struct {
	sess goaudio.Session
}

func (g *goaudioAudioSource) Start() error { return g.sess.Start() }

func (g *goaudioAudioSource) ReadPacket() (AudioPacket, error) {
	p, err := g.sess.ReadPacket()
	if err != nil {
		return AudioPacket{}, err
	}
	return AudioPacket{Data: p.Data, PTS: p.PTS, Silence: p.Silence}, nil
}

func (g *goaudioAudioSource) Stats() AudioSessionStats {
	st := g.sess.Stats()
	return AudioSessionStats{
		Packets:       st.Packets,
		KeepalivePkts: st.KeepalivePkts,
		PeakDbfs:      st.PeakDbfs,
		RmsDbfs:       st.RmsDbfs,
		QueueDrops:    st.QueueDrops,
	}
}

func (g *goaudioAudioSource) Close() error { return g.sess.Close() }

var newAudioSourceFn = func(cfg AudioConfig) (AudioSource, error) {
	sess, err := goaudio.New(goaudio.Options{
		BitrateKbps: cfg.BitrateKbps,
		Complexity:  cfg.Complexity,
	})
	if err != nil {
		return nil, err
	}
	return &goaudioAudioSource{sess: sess}, nil
}

// buildAudioMessage wraps one Opus packet into the 0x03 wire message.
func buildAudioMessage(p AudioPacket) []byte {
	msg := make([]byte, 14+len(p.Data))
	msg[0] = 0x03
	binary.LittleEndian.PutUint64(msg[1:9], uint64(p.PTS))
	if p.Silence {
		msg[9] = 1
	}
	binary.LittleEndian.PutUint32(msg[10:14], uint32(len(p.Data)))
	copy(msg[14:], p.Data)
	return msg
}

type audioHub struct {
	mu        sync.Mutex
	source    AudioSource // nil = disabled (default)
	startedAt time.Time

	wireDrops   atomic.Uint64 // client write failures: lost, never fatal
	lastSilence atomic.Bool   // last packet was keep-alive silence
}

// StartAudio starts the machine-wide loopback session and its pump; double-start returns ErrAudioAlreadyRunning.
func (h *Host) StartAudio(cfg AudioConfig) error {
	h.audio.mu.Lock()
	defer h.audio.mu.Unlock()

	if h.audio.source != nil {
		return ErrAudioAlreadyRunning
	}

	src, err := newAudioSourceFn(cfg)
	if err != nil {
		log.Printf("[gostreamhost monitor %d] audio start failed: %v", h.cfg.MonitorIndex, err)
		return err
	}
	if err := src.Start(); err != nil {
		src.Close() // no half-start: release the encoder before reporting
		log.Printf("[gostreamhost monitor %d] audio start failed: %v", h.cfg.MonitorIndex, err)
		return err
	}

	h.audio.source = src
	h.audio.startedAt = time.Now()
	h.audio.wireDrops.Store(0)
	h.audio.lastSilence.Store(false)
	go h.runAudioPump(src)

	log.Printf("[gostreamhost monitor %d] loopback audio session started (machine-wide)", h.cfg.MonitorIndex)
	return nil
}

// StopAudio closes the session; safe to call twice.
func (h *Host) StopAudio() {
	h.audio.mu.Lock()
	src := h.audio.source
	if src == nil {
		h.audio.mu.Unlock()
		return
	}
	h.audio.source = nil
	h.audio.startedAt = time.Time{}
	h.audio.wireDrops.Store(0)
	h.audio.lastSilence.Store(false)
	h.audio.mu.Unlock()

	if err := src.Close(); err != nil {
		log.Printf("[gostreamhost monitor %d] audio close error: %v", h.cfg.MonitorIndex, err)
	}
	log.Printf("[gostreamhost monitor %d] loopback audio session stopped", h.cfg.MonitorIndex)
}

// runAudioPump drains the session and broadcasts packets until it ends; never blocks the video path.
func (h *Host) runAudioPump(src AudioSource) {
	for {
		p, err := src.ReadPacket()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("[gostreamhost monitor %d] audio session ended: %v", h.cfg.MonitorIndex, err)
			}
			break
		}
		h.audio.lastSilence.Store(p.Silence)

		// Broadcast only while this session is still the active one.
		h.audio.mu.Lock()
		active := h.audio.source == src
		h.audio.mu.Unlock()
		if !active {
			break
		}

		if sender, ok := h.currentTransport().(AudioSender); ok {
			drops := sender.SendAudio(buildAudioMessage(p))
			if drops > 0 {
				h.audio.wireDrops.Add(uint64(drops))
			}
		}
	}

	// The pump died on its own (device lost): disable the hub and release the source.
	h.audio.mu.Lock()
	if h.audio.source == src {
		h.audio.source = nil
		h.audio.startedAt = time.Time{}
		if err := src.Close(); err != nil {
			log.Printf("[gostreamhost monitor %d] audio close after session end: %v", h.cfg.MonitorIndex, err)
		}
	}
	h.audio.mu.Unlock()
}

// AudioStatsSnapshot is the JSON shape of AudioStats; counters are truthful zeros when disabled.
type AudioStatsSnapshot struct {
	Enabled       bool      `json:"enabled"`
	Packets       uint64    `json:"packets"`
	KeepalivePkts uint64    `json:"keepalivePkts"`
	Silence       bool      `json:"silence"`
	PeakDbfs      float64   `json:"peakDbfs"`
	RmsDbfs       float64   `json:"rmsDbfs"`
	QueueDrops    uint64    `json:"queueDrops"`
	WireDrops     uint64    `json:"wireDrops"`
	StartedAt     time.Time `json:"startedAt"`
}

// AudioStats returns the audio hub snapshot; safe from any goroutine.
func (h *Host) AudioStats() AudioStatsSnapshot {
	h.audio.mu.Lock()
	src := h.audio.source
	startedAt := h.audio.startedAt
	h.audio.mu.Unlock()

	snap := AudioStatsSnapshot{
		Enabled:   src != nil,
		StartedAt: startedAt,
		WireDrops: h.audio.wireDrops.Load(),
		Silence:   h.audio.lastSilence.Load(),
	}
	if src != nil {
		st := src.Stats()
		snap.Packets = st.Packets
		snap.KeepalivePkts = st.KeepalivePkts
		snap.PeakDbfs = st.PeakDbfs
		snap.RmsDbfs = st.RmsDbfs
		snap.QueueDrops = st.QueueDrops
	}
	return snap
}

var ErrAudioAlreadyRunning = errors.New("gostreamhost: audio session is already running")
