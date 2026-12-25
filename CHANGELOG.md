# Changelog

All notable changes to this project are documented in this file.

## v0.1.0 - 2026-12-25 (local only; tag and push await owner go-ahead after lab validation)

### Added

- `Host` facade: `New(Config)`, `Start`, `Stop` (CAS idempotent), `Stats`,
  `ServeWS`, `StartAudio`/`StopAudio`/`AudioStats`; one monitor, one
  Start per Host lifetime; config normalization (fps 1..120 default 15,
  resolutions, resize modes, performance modes, capture backends,
  encoderBackend "" -> auto, transport auto|ws|webrtc|wt with honest
  v0.1.0 errors for webrtc/wt).
- `Transport` seam: `SendFrame(frame, key, pts)` / `Stats` / `Close` +
  the auto->ws selector; optional capabilities `RawFrameSender` (0x01
  fallback wire) and `AudioSender` (0x03 audio send) following the
  goencode `Informer` optional-assertion idiom.
- gorilla/websocket transport: 0x02 H264 and 0x01 RGBA wire builders
  (golden-byte pinned), client registry with per-client write mutexes +
  5 s write deadlines + dead-client drop/close, GOP replay ring
  (keyframe reset, cap 512, ordered replay for new clients), connection
  lifecycle (ping ticker 30 s, 5-minute read deadline, not-running JSON
  error + close 4000 `stream_not_running`).
- Capture composition: `captureSource` trimmed to the system-memory path
  (so `gogdidesktop.Capture` satisfies it natively), DDA constructor,
  `auto` -> DDA with honest GDI fallback; timeout strings (`no image
  yet`, `timeout waiting for frame`) count timeouts, critical errors
  stop the stream.
- Sysmem H264 stage: NV12 plan reuse, encoder-key rebuild,
  block-on-first-hard-error degrade to the raw RGBA wire, A1 one-shot
  auto hardware->software runtime fallback counting `H264Fallbacks`.
- Session loop (fixed loop-owned settings, no PSNR/SIMD/texture
  branches): ticker + timeout discipline, no-client gating, panic
  guards, warm-up frames send nothing but count stats, capture source
  released exactly once on every exit path including panics.
- Rolling stats: 128-sample ring, 1500 ms idle threshold zeroing
  FPS/bytes, stream-lifetime totals + `H264Fallbacks`, `StatsSnapshot`
  JSON contract minus `psnr`/`psnrAvg`/`cpuPercent`.
- Audio hub: `AudioSource` seam over goaudio, single-session lock, pump
  with the stale-broadcast guard, device-lost self-disable,
  drop-not-close wire contract, counters zeroed on start/stop,
  `AudioStatsSnapshot` JSON shape, 0x03 wire builder golden-pinned.
- Deterministic fake-based test suite (43 tests): golden wire vectors for
  0x01/0x02/0x03, frame routing/keyframe/PTS/warm-up, GOP ring
  semantics, degrade paths, stop discipline, stats contract, audio hub
  contract, transport selector, end-to-end WebSocket flow over
  `httptest` with real gorilla clients.
- House files: MIT LICENSE, `.gitattributes`, README, this changelog.
