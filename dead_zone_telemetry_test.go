package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDeadZoneTelemetry_MetricsPercentilesAndPerHost(t *testing.T) {
	dt := NewDeadZoneTelemetry("")
	defer dt.Stop()

	dt.RecordProbe(deadZoneProbeRecord{
		TargetURL:     "http://edge1.example.net:8080/movie/1.mkv",
		Found:         true,
		CoarseHopSize: 2 * 1024 * 1024,
		RefinedSize:   1280 * 1024,
		BytesSaved:    768 * 1024,
		ProbeRequests: 5,
		ProbeTimeouts: 1,
		Duration:      450 * time.Millisecond,
	})
	dt.RecordProbe(deadZoneProbeRecord{
		TargetURL:     "http://edge1.example.net:8080/movie/2.mkv",
		Found:         true,
		CoarseHopSize: 1 * 1024 * 1024,
		RefinedSize:   512 * 1024,
		BytesSaved:    512 * 1024,
		ProbeRequests: 4,
		ProbeTimeouts: 0,
		Duration:      200 * time.Millisecond,
	})
	dt.RecordProbe(deadZoneProbeRecord{
		TargetURL:     "http://edge2.example.net/movie/3.mkv",
		Found:         false,
		CoarseHopSize: 256*1024*1024 + 1,
		ProbeRequests: 10,
		ProbeTimeouts: 10,
		Duration:      16 * time.Second,
	})
	dt.RecordProbe(deadZoneProbeRecord{
		TargetURL:     "http://edge1.example.net:8080/movie/4.mkv",
		Found:         true,
		CoarseHopSize: 32 * 1024 * 1024,
		RefinedSize:   24 * 1024 * 1024,
		BytesSaved:    8 * 1024 * 1024,
		ProbeRequests: 9,
		ProbeTimeouts: 6,
		Duration:      14 * time.Second,
	})
	dt.RecordProbe(deadZoneProbeRecord{
		TargetURL:     "http://edge1.example.net:8080/movie/5.mkv",
		Found:         true,
		CoarseHopSize: 128 * 1024 * 1024,
		RefinedSize:   96 * 1024 * 1024,
		BytesSaved:    32 * 1024 * 1024,
		ProbeRequests: 10,
		ProbeTimeouts: 7,
		Duration:      15 * time.Second,
	})

	dt.RecordGapQuarantined("http://edge1.example.net:8080/movie/1.mkv")
	dt.RecordGapPromotedDead("http://edge1.example.net:8080/movie/1.mkv")
	dt.RecordReaderZeroFill("http://edge1.example.net:8080/movie/1.mkv", 65536)
	dt.RecordGapHealed("http://edge1.example.net:8080/movie/1.mkv", HealedGapEvent{
		Start:       100,
		End:         200,
		WasDead:     true,
		HadZeroFill: true,
		TimeToHeal:  18 * time.Second,
	})
	dt.RecordGapHealed("http://edge1.example.net:8080/movie/2.mkv", HealedGapEvent{
		Start:      300,
		End:        400,
		WasDead:    false,
		TimeToHeal: 4 * time.Second,
	})
	dt.RecordGapAbandoned("http://edge2.example.net/movie/3.mkv", 2)

	snap := dt.Snapshot()
	if snap.Overall.ProbesTotal != 5 || snap.Overall.ProbesFound != 4 || snap.Overall.ProbesNotFound != 1 {
		t.Fatalf("Unexpected probe totals: %+v", snap.Overall)
	}
	if snap.Overall.ProbeRequestsTotal != 38 || snap.Overall.ProbeTimeoutsTotal != 24 {
		t.Fatalf("Unexpected probe request/timeout counts: %+v", snap.Overall)
	}
	if snap.Overall.CoarseHopHits["1-2MB"] != 1 || snap.Overall.CoarseHopHits["256KB-1MB"] != 1 ||
		snap.Overall.CoarseHopHits["16-32MB"] != 1 || snap.Overall.CoarseHopHits["64-128MB"] != 1 ||
		snap.Overall.CoarseHopHits[">256MB_not_found"] != 1 {
		t.Fatalf("Unexpected coarse hop hits: %+v", snap.Overall.CoarseHopHits)
	}
	if snap.Overall.BytesSavedByRefinement != (768+512)*1024+40*1024*1024 {
		t.Fatalf("Expected BytesSavedByRefinement=%d, got %d", (768+512)*1024+40*1024*1024, snap.Overall.BytesSavedByRefinement)
	}
	if snap.Overall.RefinedGapSizeKB.Count != 4 || snap.Overall.RefinedGapSizeKB.MaxKB != 98304 ||
		snap.Overall.RefinedGapSizeKB.Buckets["16-32MB"] != 1 || snap.Overall.RefinedGapSizeKB.Buckets["64-128MB"] != 1 {
		t.Fatalf("Unexpected refined gap size stats: %+v", snap.Overall.RefinedGapSizeKB)
	}
	if snap.Overall.GapsQuarantined != 1 || snap.Overall.GapsPromotedDead != 1 ||
		snap.Overall.GapsHealedBeforeReader != 1 || snap.Overall.GapsHealedAfterZeroFill != 1 ||
		snap.Overall.GapsAbandonedCleanup != 2 {
		t.Fatalf("Unexpected gap lifecycle counters: %+v", snap.Overall)
	}
	if snap.Overall.ReaderZeroFillEvents != 1 || snap.Overall.ReaderZeroFillBytesTotal != 65536 {
		t.Fatalf("Unexpected zero-fill stats: %+v", snap.Overall)
	}
	if snap.Overall.TimeToHealSec.Count != 2 || snap.Overall.TimeToHealSec.MaxSec != 18 {
		t.Fatalf("Unexpected time_to_heal_sec stats: %+v", snap.Overall.TimeToHealSec)
	}

	e1, ok1 := snap.ByHost["edge1.example.net"]
	e2, ok2 := snap.ByHost["edge2.example.net"]
	if !ok1 || !ok2 {
		t.Fatalf("Expected per-host entries for edge1 and edge2, got %+v", snap.ByHost)
	}
	if e1.ProbesFound != 4 || e2.ProbesNotFound != 1 || e2.GapsAbandonedCleanup != 2 {
		t.Fatalf("Unexpected per-host stats: e1=%+v e2=%+v", e1, e2)
	}
}

func TestDeadZoneTelemetry_MigratesV1ToV2PreservingNotFoundHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dead_zone_telemetry.json")
	v1 := `{
		"schema_version": 1,
		"tracking_since": "2026-12-08T06:23:08Z",
		"overall": {
			"probes_total": 472,
			"probes_found": 290,
			"probes_not_found": 138,
			"coarse_hop_hits": [44, 49, 19, 68, 53, 57, 138]
		},
		"by_host": {
			"dispatcharr": {
				"probes_total": 472,
				"probes_not_found": 138,
				"coarse_hop_hits": [44, 49, 19, 68, 53, 57, 138]
			}
		}
	}`
	if err := os.WriteFile(path, []byte(v1), 0644); err != nil {
		t.Fatalf("write v1 fixture: %v", err)
	}
	dt := NewDeadZoneTelemetry(path)
	defer dt.Stop()

	snap := dt.Snapshot()
	if snap.Overall.CoarseHopHits["16-32MB"] != 0 || snap.Overall.CoarseHopHits["32-64MB"] != 0 || snap.Overall.CoarseHopHits[">256MB_not_found"] != 138 {
		t.Fatalf("expected v1 index 6 (138) migrated to >256MB_not_found, got %+v", snap.Overall.CoarseHopHits)
	}
	if snap.Overall.CoarseHopHits["8-16MB"] != 57 || snap.ByHost["dispatcharr"].CoarseHopHits[">256MB_not_found"] != 138 {
		t.Fatalf("expected v1 buckets preserved across overall and by_host, got overall=%+v host=%+v", snap.Overall.CoarseHopHits, snap.ByHost["dispatcharr"].CoarseHopHits)
	}

	// Verify v2 -> v3 migration preserves >64MB_not_found (index 8 -> index 10)
	pathV2 := filepath.Join(t.TempDir(), "dead_zone_telemetry_v2.json")
	v2 := `{
		"schema_version": 2,
		"tracking_since": "2026-12-20T00:00:00Z",
		"overall": {
			"probes_total": 50,
			"probes_found": 35,
			"probes_not_found": 15,
			"coarse_hop_hits": [1, 2, 3, 4, 5, 6, 7, 7, 15]
		},
		"by_host": {
			"dispatcharr": {
				"probes_total": 50,
				"probes_not_found": 15,
				"coarse_hop_hits": [1, 2, 3, 4, 5, 6, 7, 7, 15]
			}
		}
	}`
	if err := os.WriteFile(pathV2, []byte(v2), 0644); err != nil {
		t.Fatalf("write v2 fixture: %v", err)
	}
	dtV2 := NewDeadZoneTelemetry(pathV2)
	defer dtV2.Stop()
	snapV2 := dtV2.Snapshot()
	if snapV2.Overall.CoarseHopHits["32-64MB"] != 7 || snapV2.Overall.CoarseHopHits["64-128MB"] != 0 || snapV2.Overall.CoarseHopHits[">256MB_not_found"] != 15 {
		t.Fatalf("expected v2 index 8 (15) migrated to >256MB_not_found, got %+v", snapV2.Overall.CoarseHopHits)
	}
	if snapV2.ByHost["dispatcharr"].CoarseHopHits[">256MB_not_found"] != 15 {
		t.Fatalf("expected v2 host not_found migrated, got %+v", snapV2.ByHost["dispatcharr"].CoarseHopHits)
	}
}

func TestDeadZoneTelemetry_PersistenceResetAndDebugEndpoints(t *testing.T) {
	app := newBareTestApp(t)
	stateDir := app.Config.GetStateDir()

	app.DeadZoneTelemetry.Stop()
	dt := NewDeadZoneTelemetryForConfig(app.Config)
	app.DeadZoneTelemetry = dt
	app.BindSubsystems()

	dt.RecordProbe(deadZoneProbeRecord{
		TargetURL:     "http://cdn.test.local/video.mkv",
		Found:         true,
		CoarseHopSize: 256 * 1024,
		RefinedSize:   256 * 1024,
		ProbeRequests: 1,
		Duration:      50 * time.Millisecond,
	})
	dt.RecordGapQuarantined("http://cdn.test.local/video.mkv")
	if err := dt.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}

	persistFile := filepath.Join(stateDir, "dead_zone_telemetry.json")
	if !FileExists(persistFile) {
		t.Fatalf("Expected persisted file %s to exist", persistFile)
	}

	// Re-initialize from disk and verify reload
	dt.Stop()
	dtReloaded := NewDeadZoneTelemetryForConfig(app.Config)
	app.DeadZoneTelemetry = dtReloaded
	app.BindSubsystems()
	reloaded := dtReloaded.Snapshot()
	if reloaded.Overall.ProbesFound != 1 || reloaded.Overall.GapsQuarantined != 1 {
		t.Fatalf("Expected reloaded stats ProbesFound=1 GapsQuarantined=1, got %+v", reloaded.Overall)
	}

	// Verify /debug/state exposes dead_zone_telemetry while SSE payload excludes it
	recState := httptest.NewRecorder()
	reqState := httptest.NewRequest(http.MethodGet, "/debug/state", nil)
	app.handleDebugState(recState, reqState)
	if recState.Code != http.StatusOK {
		t.Fatalf("Expected 200 from /debug/state, got %d", recState.Code)
	}
	var dbgMap map[string]interface{}
	if err := json.Unmarshal(recState.Body.Bytes(), &dbgMap); err != nil {
		t.Fatalf("Failed to decode /debug/state: %v", err)
	}
	if _, hasDZ := dbgMap["dead_zone_telemetry"]; !hasDZ {
		t.Fatalf("Expected dead_zone_telemetry in /debug/state response")
	}

	sseBytes, err := app.buildStatePayload()
	if err != nil {
		t.Fatalf("buildStatePayload error: %v", err)
	}
	var sseMap map[string]interface{}
	if err := json.Unmarshal(sseBytes, &sseMap); err != nil {
		t.Fatalf("Failed to decode SSE payload: %v", err)
	}
	if _, hasDZ := sseMap["dead_zone_telemetry"]; hasDZ {
		t.Fatalf("Expected SSE payload NOT to include dead_zone_telemetry")
	}

	// GET on reset endpoint must return 405
	recGet := httptest.NewRecorder()
	app.handleDebugDeadZoneTelemetryReset(recGet, httptest.NewRequest(http.MethodGet, "/debug/dead-zone-telemetry/reset", nil))
	if recGet.Code != http.StatusMethodNotAllowed {
		t.Fatalf("Expected 405 for GET reset, got %d", recGet.Code)
	}

	// POST on reset endpoint resets counters and flushes clean baseline
	recPost := httptest.NewRecorder()
	app.handleDebugDeadZoneTelemetryReset(recPost, httptest.NewRequest(http.MethodPost, "/debug/dead-zone-telemetry/reset", nil))
	if recPost.Code != http.StatusOK {
		t.Fatalf("Expected 200 for POST reset, got %d", recPost.Code)
	}
	afterReset := app.DeadZoneTelemetry.Snapshot()
	if afterReset.Overall.ProbesTotal != 0 || afterReset.Overall.GapsQuarantined != 0 || len(afterReset.ByHost) != 0 {
		t.Fatalf("Expected all counters cleared after reset, got %+v", afterReset)
	}

	// Corrupt JSON recovery
	app.DeadZoneTelemetry.Stop()
	_ = os.WriteFile(persistFile, []byte("{not-json"), 0644)
	dtRecovered := NewDeadZoneTelemetryForConfig(app.Config)
	app.DeadZoneTelemetry = dtRecovered
	app.BindSubsystems()
	recovered := dtRecovered.Snapshot()
	if recovered.Overall.ProbesTotal != 0 {
		t.Fatalf("Expected fresh baseline after corrupt JSON recovery, got %+v", recovered.Overall)
	}
}
