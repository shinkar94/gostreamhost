# gostreamhost

A streaming-host composition facade for Windows: desktop capture -> frame
processing -> H.264 encoding -> WebSocket transport, plus machine-wide
loopback audio. Windows-only, pure syscalls in the dependencies, no cgo,
small public surface. **v0.1.0 ships only the proven paths** — everything
else lands additively later.

```
DDA (godesktopdup) ──┐
                     ├─ BGRA ──> goframeproc (resize/swap) ──> raw RGBA (0x01 wire)
GDI (gogdidesktop) ──┘                │
                                      └─> NV12 ──> goencode ──> Annex-B (0x02 wire)
                                                                      │
                                                        Transport seam
                                                                      │
                                              gorilla/websocket (0x01 / 0x02 / 0x03)
goaudio (WASAPI loopback -> Opus) ─────────────────────────── 0x03 wire ┘
```

## Install

```
go get github.com/shinkar94/gostreamhost@v0.1.0
```

## Usage

```go
h, err := gostreamhost.New(gostreamhost.Config{
    MonitorIndex:   0,
    FPS:            15,
    Resolution:     "1080p",   // original | 320p | 420p | 720p | 1080p
    ResizeMode:     "nearest", // nearest | bilinear | box
    PerformanceMode: "saving", // saving | performance
    CaptureBackend: "auto",    // auto (DDA, GDI fallback) | dda | gdi
    CaptureCursor:  true,
    H264:           true,
    EncoderBackend: "auto",    // "" -> auto | software | auto | hardware
    Transport:      "auto",    // auto -> ws | ws; webrtc/wt fail in v0.1.0
})
if err != nil {
    return err
}
if err := h.Start(); err != nil {
    return err
}
defer h.Stop()

http.HandleFunc("/ws/stream", h.ServeWS) // real WS endpoint

// machine-wide loopback audio (default off)
_ = h.StartAudio(gostreamhost.AudioConfig{}) // 64 kbps, complexity 5, keep-alive silence
defer h.StopAudio()

snap := h.Stats()            // rolling per-frame snapshot (JSON-ready)
audio := h.AudioStats()      // audio counters (JSON-ready)
w, hgt := h.Dims()           // current capture geometry

// live settings update on a running host (see below)
err = h.UpdateSettings(gostreamhost.Config{FPS: 30, CaptureBackend: "gdi"})
```

A Host serves exactly one monitor for exactly one `Start()` lifetime;
`Stop()` is idempotent and the capture source is released exactly once on
every exit path, including panics inside the loop. A failed Start may be
retried on the same Host.

## Settings hot-update

`UpdateSettings(cfg)` pushes hot-reloadable settings onto a running host.
The config is normalized and validated exactly like `New` before any state
change. **Hot** fields: `FPS`, `Resolution`, `ResizeMode`,
`PerformanceMode`, `CaptureBackend` (live source rebuild with the old
source released first and the previous backend restored on failure),
`CaptureCursor`, `H264` (a flip clears an honest encoder block and resets
the GOP replay ring), `EncoderBackend` (re-arms the one-shot auto
fallback; a block is only lifted by an H264 flip). **Start-only** fields:
`MonitorIndex` and `Transport` — a mismatch returns
`ErrSettingsFixedField`; create a new Host instead. An equal config is a
no-op; one update may wait in the queue while a previous one is still
being applied, a further push returns `ErrSettingsPending`. Updates on a
never-started host return `ErrHostNotRunning`, after `Stop` the existing
`ErrHostAlreadyStopped`. `Dims()` reports the current capture geometry
(width, height).

## Error sentinels

Consumers match facade failures with `errors.Is`; the message texts are
pinned byte-for-byte by the test suite.

| Sentinel | Return path |
|----------|-------------|
| `ErrHostNotRunning` | `UpdateSettings` on a host that never started |
| `ErrHostAlreadyStopped` | `Start`/`UpdateSettings` after `Stop` (one Start per Host lifetime) |
| `ErrSettingsPending` | a further `UpdateSettings` push while a previous one is still pending |
| `ErrSettingsFixedField` | a `MonitorIndex`/`Transport` mismatch in `UpdateSettings` |
| `ErrTransportNotSupported` | `New`/`UpdateSettings` with `webrtc`/`wt` (wrapped `%w` with the offending name; `errors.Is` resolves through the wrap) |
| `ErrAudioAlreadyRunning` | a second `StartAudio` while the machine-wide session is live |

## Deployment notes

`ServeWS` accepts any Origin (`CheckOrigin` allows all) and performs no
authentication. Mounting `/ws/stream`, restricting origins and adding
authentication are the application's responsibility; do not expose the
endpoint on an untrusted network as-is.

## Wire formats

The demultiplexer is the first byte; the layouts below are pinned by
golden-byte tests.

| Type  | Layout | Producer |
|-------|--------|----------|
| `0x02` H264 | `[0x02][key:u8][pts:u64 LE][len:u32 LE][Annex-B payload...]` | goencode packets, one message per packet |
| `0x01` RGBA | `[0x01][w:u32 LE][h:u32 LE][RGBA pixels...]` | raw fallback while H264 is off or blocked |
| `0x03` Opus | `[0x03][ptsUs:i64 LE][flags:u8 bit0=silence][len:u32 LE][opus payload...]` | goaudio loopback session |

A client connecting mid-stream receives the packets since the last
keyframe (GOP replay ring, capped at 512) before the live feed, so the
decoder can start mid-GOP. A host that is not running still completes the
WebSocket upgrade, sends `{"error":"stream_not_running"}` as a text
message and closes with code **4000** `stream_not_running` — clients stop
their reconnect loop on that code. The `monitor` query parameter is
accepted for client compatibility; the Host serves the monitor it was
built for.

## Honest degrade paths

- Encoder construction or encode failure (strict `software`/`hardware`,
  or a failing software encoder): the H264 path **blocks** on the first
  hard error and the stream continues on the raw `0x01` RGBA wire instead
  of erroring per frame.
- `EncoderBackend: "auto"` with a hardware encoder that dies at runtime
  (decision A1): exactly **one** controlled fallback to software — the
  failing frame is dropped like a warm-up frame, `Stats().H264Fallbacks`
  counts the event, and the stream stays on software until a fresh Host.
- Capture: `auto` tries DDA first and falls back to GDI when the driver
  cannot provide it. `no image yet` (DDA) and `timeout waiting for frame`
  (GDI unchanged desktop) count as timeouts, never errors.
- Audio tolerates loss: a failed audio write counts a wire drop and moves
  on; the client is never removed or closed by the audio path.
- Idle zeroing: no fresh frames for 1500 ms flips `Stats().Idle` and
  zeroes `ServerFPS`/`BytesPerSec` (DDA emits frames only on change).

## Config reference

| Field | Values | Default |
|-------|--------|---------|
| `MonitorIndex` | output index (DDA enumeration) | 0 |
| `FPS` | 1..120 | 15 |
| `Resolution` | `original`, `320p`, `420p`, `720p`, `1080p` | `1080p` |
| `ResizeMode` | `nearest`, `bilinear`, `box` | `nearest` |
| `PerformanceMode` | `saving`, `performance` | `saving` |
| `CaptureBackend` | `auto`, `dda`, `gdi` | `auto` |
| `CaptureCursor` | bool | false |
| `H264` | bool | false |
| `EncoderBackend` | `""`, `software`, `auto`, `hardware` | `auto` |
| `Transport` | `auto`, `ws`, `webrtc`, `wt` | `auto` |

Unknown values fail `New` with a named error. `webrtc` and `wt` fail with
an honest "not supported in v0.1.0" error.

## Transport seam

`Transport` is the frame-routing interface behind the encoder:
`SendFrame(frame []byte, key bool, pts int64) error` receives
one Annex-B payload and the backend owns the wire framing,
`Stats() TransportStats`, `Close() error`. v0.1.0 ships the gorilla
WebSocket backend and `auto` resolves to it. Optional capabilities
follow the goencode `Informer` optional-assertion idiom:

- `RawFrameSender` — the `0x01` raw fallback wire, asserted by the session
  when degrading;
- `AudioSender` — the `0x03` audio send, asserted by the audio hub;
- `gopResetter` / `wireSizer` (unexported) — replay-ring reset after an
  encoder rebuild and true wire-byte stats.

Future WebTransport (`wt`) and WebRTC-lite (`webrtc`) backends implement
the same interface additively; the Annex-B seam after the encoder does
not change.

## Out of scope in v0.1.0 (additive later)

WebTransport/WebRTC transports, the zero-copy GPU texture path
(goencode v0.5.0 + godesktopdup v0.4.0), input injection, the SIMD resize
knobs (`SIMD`, `FixedRatio32`, `FixedRatio21` — the scalar channel swap
covers the H264 target-size path), PSNR quality measurement
(`MeasureQuality`, `psnr`/`psnrAvg` snapshot fields) and the process CPU
sampler (`cpuPercent`).

## Dependencies

Released tags only:

- `github.com/gorilla/websocket` v1.5.3
- `github.com/shinkar94/goaudio` v0.1.0
- `github.com/shinkar94/godesktopdup` v0.4.0
- `github.com/shinkar94/goencode` v0.6.1
- `github.com/shinkar94/goframeproc` v0.8.1
- `github.com/shinkar94/gogdidesktop` v0.1.1
- `golang.org/x/sys` v0.30.0 (indirect)

## Tests

The plain suite runs on deterministic fakes (no desktop, no Media
Foundation, no WASAPI) and pins: the three golden wire vectors, frame
routing / keyframe flag / PTS monotonicity / warm-up stats, the GOP ring
(reset, cap-512, replay order), the degrade paths, stop discipline
(CAS idempotence, release-exactly-once incl. panic paths), settings
hot-update (validation/state gating/pending queue, backend switch with
restore-on-failure and stop-on-double-failure, H264 flip fresh chance,
A1 re-arm, single settingsChan make site), rolling stats
(ring averages, idle zeroing, JSON contract minus
`psnr`/`psnrAvg`/`cpuPercent`), the audio hub contract and an end-to-end
WebSocket flow over `httptest` with real gorilla clients.
`-race` is excluded (machine-wide TSan breakage on the dev machine).

## License

MIT — see [LICENSE](LICENSE).
