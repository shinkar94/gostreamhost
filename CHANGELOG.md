# Changelog

All notable changes to this project are documented in this file.

## v0.3.0 (2026-12-28)

### Added

- Exported error sentinels for `errors.Is` consumers: `ErrHostNotRunning`,
  `ErrHostAlreadyStopped`, `ErrSettingsPending`, `ErrSettingsFixedField`,
  `ErrTransportNotSupported`, `ErrAudioAlreadyRunning`. Message texts are
  byte-identical to the previous internal errors (pinned by tests). The
  fixed-field error, previously a message fragment joined with `%s`, is a
  real sentinel now and `UpdateSettings` wraps it with `%w`, so `errors.Is`
  resolves through the formatted path too.

### Fixed

- `Start` writes the capture geometry (`width`/`height`/`stride`/`buffer`)
  under the host mutex; the write previously sat between `srcMu` and `mu`,
  the only `width`/`height`/`stride` write outside `h.mu` (racy in theory
  against a concurrent `Dims()` while `Start` is still in flight; the buffer
  allocation itself stays outside the lock — it touches locals only, and the
  pre-existing same-goroutine `buffer` write in the backend-switch path is
  not part of the `Dims()`-synchronized pair and is unchanged).

## v0.2.0 (2026-12-27)

### Added

- `Host.UpdateSettings(cfg Config) error`: settings hot-update on a running
  host. Hot fields: FPS, Resolution, ResizeMode, PerformanceMode,
  CaptureBackend (live source rebuild — old source released before the new
  one is built, previous backend restored on failure, honest stop when both
  fail), CaptureCursor, H264 (flip clears an honest block and resets the GOP
  replay ring), EncoderBackend (re-arms the one-shot A1 auto fallback; a
  block is only lifted by an H264 flip). Start-only fields: MonitorIndex and
  Transport (named fixed-field error). Validation mirrors `New` before any
  state change; an equal config is a no-op; the update queue holds one
  pending update (`errSettingsPending`); never-started hosts answer
  `errHostNotRunning`, stopped hosts `errHostAlreadyStopped`. The update
  channel copies the stopChan single-make-site discipline (created once in
  `Start` under `h.mu` before the running CAS; pinned by a source-scan test).
- `Host.Dims() (width, height int)`: the current capture geometry; all
  post-Start geometry writes and external reads go under the host mutex.
- Deterministic fake-based hot-update tests: validation/state/pending
  gating, equal-config fast path, backend switch success / restore-on-
  failure / both-fail-stop, H264 flip fresh chance, A1 re-arm, block kept
  on EncoderBackend change, setSettings+reset observability in Stats().

### Changed

- `github.com/shinkar94/goencode` v0.6.0 -> v0.6.1.

## v0.1.0 - 2026-12-25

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
