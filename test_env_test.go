package main

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"
)

// saveAndRestoreRuntimeGlobals snapshots all package-level runtime singletons
// and restores them on test cleanup, stopping any newly created background
// subsystems so tests leave no leaked goroutines or cross-test global state.
func saveAndRestoreRuntimeGlobals(t *testing.T) {
	t.Helper()
	oldCfg := GlobalConfig
	oldReg := GlobalRegistry
	oldStorage := GlobalStorage
	oldCacheIdx := GlobalCacheIndex
	oldS3Idx := GlobalS3Index
	oldDemoter := getGlobalHybridDemoter()
	oldHealth := getGlobalStorageHealth()
	oldPM := GlobalPrehydrationManager
	oldBroker := GlobalLogBroker
	oldMeta := GlobalVODMetadataCache
	oldAnalytics := getCacheAnalytics()
	globalGraceTelemetryMu.Lock()
	oldGrace := GlobalGraceTelemetry
	globalGraceTelemetryMu.Unlock()
	globalDeadZoneTelemetryMu.Lock()
	oldDeadZone := GlobalDeadZoneTelemetry
	globalDeadZoneTelemetryMu.Unlock()
	oldTopo := GetStorageTopology()
	oldProbes := GlobalInFlightProbes.Load()
	oldClient := UpstreamHTTPClient
	oldLogOut := log.Writer()

	t.Cleanup(func() {
		// Stop active workers/pollers before draining pending commits and stopping stores
		// (matching App.Shutdown ordering).
		if h := getGlobalStorageHealth(); h != nil && h != oldHealth {
			h.Stop()
		}
		if d := getGlobalHybridDemoter(); d != nil && d != oldDemoter {
			d.Stop()
		}
		if GlobalPrehydrationManager != nil && GlobalPrehydrationManager != oldPM {
			GlobalPrehydrationManager.Stop()
		}
		if GlobalRegistry != nil && GlobalRegistry != oldReg {
			GlobalRegistry.Stop()
		}
		WaitForPendingCommits()
		if GlobalCacheIndex != nil && GlobalCacheIndex != oldCacheIdx {
			GlobalCacheIndex.Stop()
		}
		if GlobalS3Index != nil && GlobalS3Index != oldS3Idx && GlobalS3Index != GlobalCacheIndex {
			GlobalS3Index.Stop()
		}
		if cur := getCacheAnalytics(); cur != nil && cur != oldAnalytics {
			setGlobalCacheAnalytics(oldAnalytics)
		} else {
			cacheAnalyticsMu.Lock()
			globalCacheAnalytics = oldAnalytics
			cacheAnalyticsMu.Unlock()
		}
		globalGraceTelemetryMu.Lock()
		curGrace := GlobalGraceTelemetry
		GlobalGraceTelemetry = oldGrace
		globalGraceTelemetryMu.Unlock()
		if curGrace != nil && curGrace != oldGrace {
			curGrace.Stop()
		}
		globalDeadZoneTelemetryMu.Lock()
		curDeadZone := GlobalDeadZoneTelemetry
		GlobalDeadZoneTelemetry = oldDeadZone
		globalDeadZoneTelemetryMu.Unlock()
		if curDeadZone != nil && curDeadZone != oldDeadZone {
			curDeadZone.Stop()
		}
		if GlobalLogBroker != nil && GlobalLogBroker != oldBroker {
			GlobalLogBroker.Stop()
		}

		GlobalConfig = oldCfg
		GlobalRegistry = oldReg
		GlobalStorage = oldStorage
		GlobalCacheIndex = oldCacheIdx
		GlobalS3Index = oldS3Idx
		setGlobalHybridDemoter(oldDemoter)
		setGlobalStorageHealth(oldHealth)
		GlobalPrehydrationManager = oldPM
		GlobalLogBroker = oldBroker
		if GlobalVODMetadataCache != oldMeta {
			GlobalVODMetadataCache = oldMeta
		}
		SetStorageTopology(oldTopo)
		GlobalInFlightProbes.Store(oldProbes)
		if UpstreamHTTPClient != oldClient {
			UpstreamHTTPClient = oldClient
		}
		if log.Writer() != oldLogOut {
			log.SetOutput(oldLogOut)
		}
	})
}

// clearConfigEnv unsets Skimmarr config environment variables for deterministic config parsing tests.
func clearConfigEnv(t *testing.T) {
	t.Helper()
	keys := []string{
		"PORT",
		"STORAGE_BACKEND",
		"CACHE_DIR",
		"TMP_DIR",
		"STATE_DIR",
		"CACHE_MAX_BYTES",
		"CACHE_MAX_ITEM_PCT",
		"CACHE_MIN_DISK_FREE_BYTES",
		"NAS_SEQUENTIAL_STAGE",
		"TMP_FILE_MAX_BYTES",
		"TMP_MIN_DISK_FREE_BYTES",
		"CACHE_MAX_IDLE_AGE",
		"CACHE_EVICT_INTERVAL",
		"HYBRID_DEMOTE_THRESHOLD",
		"HYBRID_EAGER_S3_BACKUP",
		"S3_UPLOAD_CONCURRENCY",
		"S3_RECOMPOSE_CONCURRENCY",
		"UPSTREAM_USER_AGENT_MODE",
		"BLOCK_SIZE",
		"SCHEDULER_MIN_BYTES",
		"MIN_DISK_FREE_BYTES",
		"S3_SCRATCH_MAX_BYTES",
		"S3_SCRATCH_MIN_FREE_BYTES",
		"S3_MAX_IDLE_AGE",
		"S3_EVICT_INTERVAL",
	}
	for _, k := range keys {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
}

// waitForCondition polls cond until it returns true or timeout elapses.
func waitForCondition(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(15 * time.Millisecond)
	}
	return cond()
}

// newRangeSeekUpstream returns an httptest.Server serving data with Range and HEAD support.
func newRangeSeekUpstream(data []byte) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("ETag", `"range-seek-etag"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		http.ServeContent(w, r, "video.mp4", time.Unix(1700000000, 0), bytes.NewReader(data))
	}))
}
