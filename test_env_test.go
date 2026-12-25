package main

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

type testAppOptions struct {
	configure func(*Config)
	appOpts   []AppOption
}

type testAppOption func(*testAppOptions)

func withTestConfig(fn func(*Config)) testAppOption {
	return func(o *testAppOptions) {
		prev := o.configure
		o.configure = func(c *Config) {
			if prev != nil {
				prev(c)
			}
			if fn != nil {
				fn(c)
			}
		}
	}
}

func withTestAppOpts(opts ...AppOption) testAppOption {
	return func(o *testAppOptions) {
		o.appOpts = append(o.appOpts, opts...)
	}
}

// newTestConfig creates an isolated disk-backed Config rooted in t.TempDir()
// suitable for parallel tests without mutating env vars or package globals.
func newTestConfig(t *testing.T, configure ...func(*Config)) *Config {
	t.Helper()
	base := t.TempDir()
	cfg := &Config{
		Port:                  "127.0.0.1:0",
		StorageBackend:        "disk",
		CacheDir:              filepath.Join(base, "cache"),
		TmpDir:                filepath.Join(base, "tmp"),
		StateDir:              filepath.Join(base, "state"),
		CacheMaxBytes:         256 * 1024 * 1024,
		CacheMaxIdleAge:       48 * time.Hour,
		CacheEvictInterval:    time.Hour,
		MaxUpstreamWorkers:     2,
		UpstreamReadTimeout:    5 * time.Second,
		StarvationStallTimeout: 5 * time.Second,
		StallTeardownCooldown: 200 * time.Millisecond,
		StallAbandonTimeout:   30 * time.Minute,
		ClientHydrationWait:   200 * time.Millisecond,
		ProbeFailureCooldown:  5 * time.Second,
		SchedulerMinTime:      200 * time.Millisecond,
		MinReadThresholdBytes: 5 * 1024 * 1024,
		MaxProbeBuffers:       16,
		LiveSessionGrace:      2 * time.Minute,
		EvictionPolicy:        "scored",
		TmpFileMaxBytes:       512 * 1024 * 1024,
		WritebackBufferSize:   4 * 1024 * 1024,
		S3Config: S3Config{
			UploadConcurrency:    2,
			RecomposeConcurrency: 2,
			ReadBufferSize:       2 * 1024 * 1024,
			ChunkSize:            5 * 1024 * 1024,
		},
	}
	for _, fn := range configure {
		if fn != nil {
			fn(cfg)
		}
	}
	return cfg
}

// newTestApp constructs an isolated, fully wired *App rooted in t.TempDir() with
// automatic Shutdown cleanup on t.Cleanup and zero mutation of package globals.
func newTestApp(t *testing.T, opts ...testAppOption) *App {
	t.Helper()
	var o testAppOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	cfg := newTestConfig(t, o.configure)
	appOpts := append([]AppOption{WithLogOutput(io.Discard)}, o.appOpts...)
	app, err := NewAppFromConfig(cfg, appOpts...)
	if err != nil {
		t.Fatalf("NewAppFromConfig failed: %v", err)
	}
	t.Cleanup(func() {
		app.Shutdown(5 * time.Second)
	})
	return app
}
