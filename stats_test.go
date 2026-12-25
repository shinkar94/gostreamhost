package gostreamhost

import (
	"encoding/json"
	"testing"
	"time"
)

func testStatsConfig() Config {
	cfg, _ := normalizeConfig(Config{})
	return cfg
}

// TestStatsRingAveragesAndTotals: ring averages/maxes, client max, lifetime totals.
func TestStatsRingAveragesAndTotals(t *testing.T) {
	st := newStreamStats(testStatsConfig())
	samples := []frameSample{
		{captureMs: 10, processMs: 1, encodeMs: 5, sendMs: 2, frameBytes: 100, clients: 1, encoder: "software", encTargetW: 64, encTargetH: 48},
		{captureMs: 20, processMs: 2, encodeMs: 7, sendMs: 4, frameBytes: 200, clients: 3, encoder: "software", encTargetW: 64, encTargetH: 48},
		{captureMs: 30, processMs: 3, encodeMs: 9, sendMs: 6, frameBytes: 300, clients: 2, encoder: "software", encTargetW: 64, encTargetH: 48},
	}
	for _, fs := range samples {
		st.record(fs, 64, 48)
	}
	st.recordTimeout()
	st.recordTimeout()
	st.recordError()
	st.recordH264Fallback()

	snap := st.snapshot(0)
	if snap.TotalFrames != 3 {
		t.Errorf("TotalFrames = %d, want 3", snap.TotalFrames)
	}
	if snap.Timeouts != 2 || snap.Errors != 1 || snap.H264Fallbacks != 1 {
		t.Errorf("totals = (timeouts %d, errors %d, fallbacks %d), want (2, 1, 1)", snap.Timeouts, snap.Errors, snap.H264Fallbacks)
	}
	if snap.CaptureAvgMs != 20 || snap.CaptureMaxMs != 30 {
		t.Errorf("capture avg/max = %v/%v, want 20/30", snap.CaptureAvgMs, snap.CaptureMaxMs)
	}
	if snap.ProcessAvgMs != 2 || snap.ProcessMaxMs != 3 {
		t.Errorf("process avg/max = %v/%v, want 2/3", snap.ProcessAvgMs, snap.ProcessMaxMs)
	}
	if snap.EncodeAvgMs != 7 || snap.EncodeMaxMs != 9 {
		t.Errorf("encode avg/max = %v/%v, want 7/9", snap.EncodeAvgMs, snap.EncodeMaxMs)
	}
	if snap.SendAvgMs != 4 || snap.SendMaxMs != 6 {
		t.Errorf("send avg/max = %v/%v, want 4/6", snap.SendAvgMs, snap.SendMaxMs)
	}
	if snap.Clients != 3 {
		t.Errorf("Clients = %d, want the ring max 3", snap.Clients)
	}
	if snap.FrameWidth != 64 || snap.FrameHeight != 48 || snap.FrameBytes != 300 {
		t.Errorf("frame tail = %dx%d %d B, want 64x48 300 B", snap.FrameWidth, snap.FrameHeight, snap.FrameBytes)
	}
	if snap.Encoder != "software" || snap.EncodeTargetW != 64 || snap.EncodeTargetH != 48 {
		t.Errorf("encoder stats = %s %dx%d, want software 64x48", snap.Encoder, snap.EncodeTargetW, snap.EncodeTargetH)
	}
	if snap.Idle {
		t.Error("fresh frames must not report idle")
	}
}

// TestStatsRingWraps: past 128 samples the ring keeps the newest 128; totals survive.
func TestStatsRingWraps(t *testing.T) {
	st := newStreamStats(testStatsConfig())
	for i := 0; i < statsRingSize+10; i++ {
		st.record(frameSample{captureMs: 1, processMs: 1, encodeMs: 1, sendMs: 1}, 64, 48)
	}
	snap := st.snapshot(0)
	if snap.TotalFrames != statsRingSize+10 {
		t.Errorf("TotalFrames = %d, want %d (totals survive the wrap)", snap.TotalFrames, statsRingSize+10)
	}
	if snap.CaptureAvgMs != 1 || snap.SendAvgMs != 1 {
		t.Errorf("averages after wrap = %v/%v, want 1/1", snap.CaptureAvgMs, snap.SendAvgMs)
	}
}

// TestStatsServerFPSWindow: one frame over a ~2 s window reports ~0.5 FPS / ~500 B/s.
func TestStatsServerFPSWindow(t *testing.T) {
	st := newStreamStats(testStatsConfig())
	st.mu.Lock()
	st.windowStart = time.Now().Add(-2 * time.Second)
	st.mu.Unlock()
	st.record(frameSample{frameBytes: 1000}, 64, 48)

	snap := st.snapshot(0)
	if snap.ServerFPS < 0.45 || snap.ServerFPS > 0.55 {
		t.Errorf("ServerFPS = %v, want ~0.5 (1 frame / 2 s window)", snap.ServerFPS)
	}
	if snap.BytesPerSec < 450 || snap.BytesPerSec > 550 {
		t.Errorf("BytesPerSec = %v, want ~500 (1000 B / 2 s window)", snap.BytesPerSec)
	}
}

// TestStatsIdleZeroing: a stale last frame reports idle with zeroed rates.
func TestStatsIdleZeroing(t *testing.T) {
	st := newStreamStats(testStatsConfig())
	st.mu.Lock()
	st.windowStart = time.Now().Add(-2 * time.Second)
	st.mu.Unlock()
	st.record(frameSample{frameBytes: 1000}, 64, 48)

	st.mu.Lock()
	st.lastFrameAt = time.Now().Add(-statsIdleThreshold - time.Second)
	st.mu.Unlock()

	snap := st.snapshot(0)
	if !snap.Idle {
		t.Error("stale last frame must report Idle")
	}
	if snap.ServerFPS != 0 || snap.BytesPerSec != 0 {
		t.Errorf("idle snapshot rates = %v/%v, want 0/0", snap.ServerFPS, snap.BytesPerSec)
	}
	if snap.TotalFrames != 1 {
		t.Errorf("TotalFrames = %d, want 1 (idle keeps totals)", snap.TotalFrames)
	}
}

// TestStatsResetSemantics: reset clears ring/window/tail; lifetime totals survive.
func TestStatsResetSemantics(t *testing.T) {
	st := newStreamStats(testStatsConfig())
	st.record(frameSample{captureMs: 10, frameBytes: 100, encoder: "software", encTargetW: 64, encTargetH: 48}, 64, 48)
	st.recordTimeout()
	st.recordError()
	st.recordH264Fallback()

	st.reset()

	snap := st.snapshot(0)
	if snap.TotalFrames != 1 || snap.Timeouts != 1 || snap.Errors != 1 || snap.H264Fallbacks != 1 {
		t.Errorf("lifetime totals after reset = (%d, %d, %d, %d), want (1, 1, 1, 1)",
			snap.TotalFrames, snap.Timeouts, snap.Errors, snap.H264Fallbacks)
	}
	if snap.CaptureAvgMs != 0 || snap.FrameBytes != 0 || snap.FrameWidth != 0 || snap.FrameHeight != 0 {
		t.Errorf("ring tail survived reset: %+v", snap)
	}
	if snap.Encoder != "" || snap.EncodeTargetW != 0 || snap.EncodeTargetH != 0 {
		t.Errorf("encoder tail survived reset: %+v", snap)
	}
}

// TestStatsSnapshotJSONNames: the snapshot JSON contract minus the deferred psnr/cpu fields.
func TestStatsSnapshotJSONNames(t *testing.T) {
	snap := stSnapshotForJSON()
	b, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal StatsSnapshot: %v", err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(b, &keys); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	want := map[string]bool{
		"monitorIndex": false, "settings": false,
		"serverFPS": false, "idle": false, "clients": false,
		"frameWidth": false, "frameHeight": false, "frameBytes": false, "bytesPerSec": false,
		"captureAvgMs": false, "captureMaxMs": false, "processAvgMs": false, "processMaxMs": false,
		"sendAvgMs": false, "sendMaxMs": false,
		"totalFrames": false, "timeouts": false, "errors": false, "h264Fallbacks": false,
		"encodeAvgMs": false, "encodeMaxMs": false, "encoderBackend": false,
		"encodeTargetW": false, "encodeTargetH": false,
	}
	for k := range keys {
		if _, ok := want[k]; !ok {
			t.Errorf("unexpected snapshot JSON key %q", k)
			continue
		}
		want[k] = true
	}
	for k, seen := range want {
		if !seen {
			t.Errorf("missing snapshot JSON key %q", k)
		}
	}
	for _, gone := range []string{"psnr", "psnrAvg", "cpuPercent"} {
		if _, ok := keys[gone]; ok {
			t.Errorf("deferred key %q must not exist in v0.1.0", gone)
		}
	}
}

func stSnapshotForJSON() StatsSnapshot {
	st := newStreamStats(testStatsConfig())
	st.record(frameSample{frameBytes: 1, clients: 1}, 64, 48)
	return st.snapshot(0)
}
