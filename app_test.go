package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestAppLifecycleInitServeAndShutdown(t *testing.T) {
	saveAndRestoreRuntimeGlobals(t)
	clearConfigEnv(t)

	base := t.TempDir()
	t.Setenv("STORAGE_BACKEND", "disk")
	t.Setenv("CACHE_DIR", filepath.Join(base, "files"))
	t.Setenv("TMP_DIR", filepath.Join(base, "tmp"))
	t.Setenv("STATE_DIR", filepath.Join(base, "state"))
	t.Setenv("PORT", "127.0.0.1:0")

	app, err := InitApp()
	if err != nil {
		t.Fatalf("InitApp failed: %v", err)
	}
	if app.Config == nil || app.HTTPClient == nil || app.LogBroker == nil ||
		app.Storage == nil || app.StorageHealth == nil || app.Registry == nil ||
		app.Prehydration == nil || app.GraceTelemetry == nil ||
		app.DeadZoneTelemetry == nil || app.CacheAnalytics == nil ||
		app.VODMetadata == nil {
		t.Fatalf("expected core App dependencies to be initialized, got %+v", app)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- ServeWithContext(ctx, ln, app.NewHandler(), 2*time.Second)
	}()

	resp, err := http.Get("http://" + ln.Addr().String() + "/api/version")
	if err != nil {
		cancel()
		<-serveErrCh
		app.Shutdown(2 * time.Second)
		t.Fatalf("GET /api/version failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		cancel()
		<-serveErrCh
		app.Shutdown(2 * time.Second)
		t.Fatalf("expected 200 from /api/version, got %d", resp.StatusCode)
	}

	cancel()
	if err := <-serveErrCh; err != nil {
		app.Shutdown(2 * time.Second)
		t.Fatalf("ServeWithContext returned unexpected error: %v", err)
	}
	app.Shutdown(2 * time.Second)
}

func TestAppIsolatedHandlersDashboardAndShutdown(t *testing.T) {
	saveAndRestoreRuntimeGlobals(t)

	// Point package globals to completely separate / nil values so any unintended
	// global fallback inside App-wired handlers or dashboard snapshot is exposed.
	GlobalConfig = &Config{AdminToken: "global-wrong-token", StorageBackend: "tmp", EvictionPolicy: "lru"}
	GlobalRegistry = &CacheRegistry{
		Files:    make(map[string]*FileCacheState),
		Sessions: make(map[string]*ClientSession),
	}
	GlobalCacheIndex = nil
	GlobalS3Index = nil

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")

	appCfg := &Config{
		StorageBackend:   "disk",
		CacheDir:         cacheDir,
		TmpDir:           tmpDir,
		StateDir:         stateDir,
		CacheMaxBytes:    256 * 1024 * 1024,
		CacheMaxIdleAge:  48 * time.Hour,
		EvictionPolicy:   "scored",
		AdminToken:       "app-secret-token",
		LiveSessionGrace: 2 * time.Minute,
	}
	appReg := &CacheRegistry{
		Files:    make(map[string]*FileCacheState),
		Sessions: make(map[string]*ClientSession),
		cfg:      appCfg,
	}
	appReg.Sessions["sess-app-1"] = &ClientSession{
		ID:          "sess-app-1",
		Key:         "app_movie.mkv",
		URL:         "http://origin.example/movie/user/pass/123.mkv",
		Username:    "alice",
		Offset:      1024,
		MaxOffset:   1024,
		TotalSize:   4096,
		StartTime:   time.Now().Add(-10 * time.Second).Unix(),
		LastActive:  time.Now(),
		ActiveConns: 0,
		Conns:       map[string]*SessionConnInfo{},
	}
	appIdx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	appIdx.RecordCommitForTier("app_movie.mkv", FileMeta{TotalSize: 4096, URL: "http://origin.example/movie/123.mkv"}, IndexTierDisk)
	appAnalytics := NewCacheAnalytics(stateDir, 0)
	appGrace := NewGraceTelemetry("")
	appDeadZone := NewDeadZoneTelemetry("")
	appStorage := NewLocalStorageBackend(cacheDir, tmpDir)
	appHealth := NewStorageHealthMonitor(appCfg, appStorage)
	appBroker := NewLogBroker(io.Discard, "", 0, 32)

	app := &App{
		Config:            appCfg,
		LogBroker:         appBroker,
		Storage:           appStorage,
		StorageHealth:     appHealth,
		Registry:          appReg,
		CacheIndex:        appIdx,
		GraceTelemetry:    appGrace,
		DeadZoneTelemetry: appDeadZone,
		CacheAnalytics:    appAnalytics,
		VODMetadata:       NewVODMetadataCache(),
	}
	appHealth.SetRuntimeDeps(appReg, nil, nil, appIdx, appBroker)
	defer app.Shutdown(time.Second)

	handler := app.NewHandler()

	// 1. Admin auth uses app.Config.AdminToken (rejects missing or global token, accepts app token)
	recUnauth := httptest.NewRecorder()
	reqUnauth := httptest.NewRequest(http.MethodGet, "/api/sessions", nil)
	reqUnauth.Header.Set("X-Admin-Token", "global-wrong-token")
	handler.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for global token against isolated App, got %d", recUnauth.Code)
	}

	// 2. /api/sessions reads from app.Registry (not GlobalRegistry)
	recSess := httptest.NewRecorder()
	reqSess := httptest.NewRequest(http.MethodGet, "/api/sessions?user=alice", nil)
	reqSess.Header.Set("X-Admin-Token", "app-secret-token")
	handler.ServeHTTP(recSess, reqSess)
	if recSess.Code != http.StatusOK {
		t.Fatalf("expected 200 from /api/sessions, got %d", recSess.Code)
	}
	var sessResp struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(recSess.Body.Bytes(), &sessResp); err != nil || sessResp.Count != 1 {
		t.Fatalf("expected 1 session from app.Registry, got count=%d err=%v body=%s", sessResp.Count, err, recSess.Body.String())
	}

	// 3. /debug/state and app.collectDashboardSnapshot read from app.CacheIndex and app.Config
	recDbg := httptest.NewRecorder()
	reqDbg := httptest.NewRequest(http.MethodGet, "/debug/state", nil)
	reqDbg.Header.Set("X-Admin-Token", "app-secret-token")
	handler.ServeHTTP(recDbg, reqDbg)
	if recDbg.Code != http.StatusOK {
		t.Fatalf("expected 200 from /debug/state, got %d", recDbg.Code)
	}
	var dbg map[string]interface{}
	if err := json.Unmarshal(recDbg.Body.Bytes(), &dbg); err != nil {
		t.Fatalf("decode /debug/state: %v", err)
	}
	if got := dbg["disk_cached_objects"]; got != float64(1) {
		t.Fatalf("expected disk_cached_objects=1 from app.CacheIndex, got %v", got)
	}
	if got := dbg["storage_backend"]; got != "disk" {
		t.Fatalf("expected storage_backend=disk from app.Config, got %v", got)
	}

	// 4. /api/cache/analytics reads from app.CacheAnalytics + app.CacheIndex + app.Config
	recAn := httptest.NewRecorder()
	reqAn := httptest.NewRequest(http.MethodGet, "/api/cache/analytics", nil)
	reqAn.Header.Set("X-Admin-Token", "app-secret-token")
	handler.ServeHTTP(recAn, reqAn)
	if recAn.Code != http.StatusOK {
		t.Fatalf("expected 200 from /api/cache/analytics, got %d", recAn.Code)
	}
	var anResp CacheAnalyticsResponse
	if err := json.Unmarshal(recAn.Body.Bytes(), &anResp); err != nil {
		t.Fatalf("decode /api/cache/analytics: %v", err)
	}
	if anResp.RuntimeConfig == nil || anResp.RuntimeConfig.EvictionPolicy != "scored" {
		t.Fatalf("expected runtime_config.eviction_policy=scored from app.Config, got %+v", anResp.RuntimeConfig)
	}
	if anResp.EvictionQueues == nil || anResp.EvictionQueues.LivePolicy != "scored" {
		t.Fatalf("expected eviction_queues.live_policy=scored from app.Config (not GlobalConfig=lru), got %+v", anResp.EvictionQueues)
	}

	// 5. Reset endpoints operate on app's telemetry/analytics stores cleanly
	for _, ep := range []string{
		"/debug/grace-telemetry/reset",
		"/debug/dead-zone-telemetry/reset",
		"/debug/cache-analytics/reset",
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, ep, nil)
		req.Header.Set("X-Admin-Token", "app-secret-token")
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 from POST %s, got %d (%s)", ep, rec.Code, rec.Body.String())
		}
	}
}
