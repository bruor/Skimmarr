package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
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

	sentinelCfg := &Config{AdminToken: "sentinel-untouched"}
	sentinelReg := &CacheRegistry{Files: make(map[string]*FileCacheState)}
	GlobalConfig = sentinelCfg
	GlobalRegistry = sentinelReg
	GlobalStorage = nil
	GlobalCacheIndex = nil
	GlobalS3Index = nil
	GlobalPrehydrationManager = nil

	app, err := InitApp()
	if err != nil {
		t.Fatalf("InitApp failed: %v", err)
	}
	if app.Config == nil || app.HTTPClient == nil || app.LogBroker == nil ||
		app.Storage == nil || app.StorageHealth == nil || app.Registry == nil ||
		app.CacheIndex == nil || app.Prehydration == nil || app.GraceTelemetry == nil ||
		app.DeadZoneTelemetry == nil || app.CacheAnalytics == nil ||
		app.VODMetadata == nil || app.runtimeStorageTopology() == nil {
		t.Fatalf("expected core App dependencies to be initialized, got %+v", app)
	}
	if GlobalConfig != sentinelCfg || GlobalRegistry != sentinelReg ||
		GlobalStorage != nil || GlobalCacheIndex != nil || GlobalS3Index != nil ||
		GlobalPrehydrationManager != nil {
		t.Fatalf("expected InitApp to initialize an isolated App without mutating package globals")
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

func TestAppIsolatedStreamingCommitHitAndPrehydration(t *testing.T) {
	saveAndRestoreRuntimeGlobals(t)

	// Poison every package-level global so any unintended global leak during
	// probing, streaming, disk commit, CacheIndex update, Cache HIT, or
	// next-episode prehydration fails immediately.
	GlobalConfig = &Config{
		StorageBackend:            "tmp",
		AllowedHosts:              []string{"blocked.invalid"},
		EnableEpisodePrehydration: false,
		CacheDir:                  filepath.Join(t.TempDir(), "wrong-global-cache"),
		TmpDir:                    filepath.Join(t.TempDir(), "wrong-global-tmp"),
	}
	GlobalStorage = nil
	GlobalRegistry = &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
	}
	GlobalCacheIndex = nil
	GlobalS3Index = nil
	GlobalPrehydrationManager = nil
	GlobalVODMetadataCache = nil
	GlobalLogBroker = nil
	setGlobalStorageHealth(nil)
	setGlobalHybridDemoter(nil)
	setGlobalCacheAnalytics(nil)

	ep1Data := bytes.Repeat([]byte("EP1-DATA-"), 8192) // 73,728 bytes
	ep2Data := bytes.Repeat([]byte("EP2-NEXT-"), 8192) // 73,728 bytes

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ep1.mp4":
			w.Header().Set("Content-Type", "video/mp4")
			http.ServeContent(w, r, "ep1.mp4", time.Unix(1700000000, 0), bytes.NewReader(ep1Data))
		case "/ep2.mp4":
			w.Header().Set("Content-Type", "video/mp4")
			http.ServeContent(w, r, "ep2.mp4", time.Unix(1700000000, 0), bytes.NewReader(ep2Data))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")

	appCfg := &Config{
		StorageBackend:          "disk",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           64 * 1024 * 1024,
		CacheMaxIdleAge:         24 * time.Hour,
		CacheRevalidateInterval: 24 * time.Hour,
		EvictionPolicy:          "scored",
		WritebackBufferSize:     1 * 1024 * 1024,
		MinReadThresholdBytes:   1024,
		LiveSessionGrace:        2 * time.Minute,
		MaxUpstreamWorkers:      1,
		UpstreamReadTimeout:       5 * time.Second,
		StarvationStallTimeout:    5 * time.Second,
		EnableEpisodePrehydration: true,
		UpstreamUserAgent:         "Skimmarr-Test-UA",
		UpstreamUserAgentMode:     "force",
	}
	appReg := &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
		cfg:          appCfg,
		stopCh:       make(chan struct{}),
	}
	appStorage := NewLocalStorageBackend(cacheDir, tmpDir)
	appIdx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	appAnalytics := NewCacheAnalytics(stateDir, 0)
	appHealth := NewStorageHealthMonitor(appCfg, appStorage)
	appBroker := NewLogBroker(io.Discard, "", 0, 32)

	app := &App{
		Config:            appCfg,
		HTTPClient:        NewHTTPClientForConfig(appCfg),
		LogBroker:         appBroker,
		Storage:           appStorage,
		StorageHealth:     appHealth,
		Registry:          appReg,
		CacheIndex:        appIdx,
		GraceTelemetry:    NewGraceTelemetry(""),
		DeadZoneTelemetry: NewDeadZoneTelemetry(""),
		CacheAnalytics:    appAnalytics,
		VODMetadata:       NewVODMetadataCache(),
	}
	app.Prehydration = NewPrehydrationManager(app)
	app.BindSubsystems()
	defer app.Shutdown(5 * time.Second)

	srv := httptest.NewServer(app.NewHandler())
	defer srv.Close()

	ep1URL := upstream.URL + "/ep1.mp4"
	ep2URL := upstream.URL + "/ep2.mp4"
	ep1Key, ep1Ext := getCacheKeyAndExt(ep1URL)
	ep1CacheName := ep1Key + ep1Ext
	ep2Key, ep2Ext := getCacheKeyAndExt(ep2URL)
	ep2CacheName := ep2Key + ep2Ext

	// 1. Cache MISS stream of ep1 with next_url=ep2 through isolated App
	streamURL := srv.URL + "/stream?url=" + url.QueryEscape(ep1URL) + "&next_url=" + url.QueryEscape(ep2URL) + "&user=isolated_tester"
	resp1, err := http.Get(streamURL)
	if err != nil {
		t.Fatalf("GET ep1 failed: %v", err)
	}
	body1, err := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if err != nil {
		t.Fatalf("read ep1 body: %v", err)
	}
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for ep1 MISS, got %d", resp1.StatusCode)
	}
	if got := resp1.Header.Get("X-Cache"); got != "MISS" {
		t.Fatalf("expected X-Cache=MISS for ep1, got %q", got)
	}
	if !bytes.Equal(body1, ep1Data) {
		t.Fatalf("ep1 body mismatch: got %d bytes, want %d", len(body1), len(ep1Data))
	}

	// 2. Verify ep1 committed into app.Storage + app.CacheIndex, and ep2 prehydrated into app.Storage
	if !waitForCondition(5*time.Second, func() bool {
		_, ok := appIdx.Get(ep1CacheName)
		return ok && FileExists(filepath.Join(cacheDir, ep1CacheName))
	}) {
		t.Fatalf("timed out waiting for ep1 committed in isolated App CacheIndex")
	}
	if !waitForCondition(8*time.Second, func() bool {
		_, ok := appIdx.Get(ep2CacheName)
		return ok && FileExists(filepath.Join(cacheDir, ep2CacheName))
	}) {
		t.Fatalf("timed out waiting for ep2 prehydrated and committed in isolated App")
	}

	// 3. Verify GlobalRegistry remained completely untouched
	GlobalRegistry.Lock.RLock()
	globalFiles := len(GlobalRegistry.Files)
	globalConns := len(GlobalRegistry.Connections)
	GlobalRegistry.Lock.RUnlock()
	if globalFiles != 0 || globalConns != 0 {
		t.Fatalf("expected poisoned GlobalRegistry to remain empty, got files=%d conns=%d", globalFiles, globalConns)
	}

	// 4. Verify Cache HIT for ep2 served cleanly from isolated App
	resp2, err := http.Get(srv.URL + "/stream?url=" + url.QueryEscape(ep2URL) + "&user=isolated_tester")
	if err != nil {
		t.Fatalf("GET ep2 failed: %v", err)
	}
	body2, err := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if err != nil {
		t.Fatalf("read ep2 body: %v", err)
	}
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for ep2 HIT, got %d", resp2.StatusCode)
	}
	if got := resp2.Header.Get("X-Cache"); got != "HIT" {
		t.Fatalf("expected X-Cache=HIT for prehydrated ep2, got %q", got)
	}
	if !bytes.Equal(body2, ep2Data) {
		t.Fatalf("ep2 body mismatch: got %d bytes, want %d", len(body2), len(ep2Data))
	}
}

func TestNewTestAppParallelIsolation(t *testing.T) {
	t.Run("instance-A", func(t *testing.T) {
		t.Parallel()
		payload := bytes.Repeat([]byte("A"), 256*1024)
		upstream := newRangeSeekUpstream(payload)
		defer upstream.Close()

		app := newTestApp(t, withTestConfig(func(c *Config) {
			c.AdminToken = "token-A"
			c.MinReadThresholdBytes = 32 * 1024
		}))
		srv := httptest.NewServer(app.NewHandler())
		defer srv.Close()

		mediaURL := upstream.URL + "/movie-a.mp4"
		resp, err := http.Get(srv.URL + "/stream?url=" + url.QueryEscape(mediaURL) + "&user=alice")
		if err != nil {
			t.Fatalf("GET A failed: %v", err)
		}
		got, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
			t.Fatalf("unexpected A response: status=%d len=%d err=%v", resp.StatusCode, len(got), err)
		}
		key, ext := getCacheKeyAndExt(mediaURL)
		cacheName := key + ext
		if !waitForCondition(5*time.Second, func() bool {
			_, ok := app.CacheIndex.Get(cacheName)
			return ok
		}) {
			t.Fatalf("timed out waiting for instance-A commit")
		}
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/debug/state", nil)
		req.Header.Set("Authorization", "Bearer token-A")
		dbgResp, err := http.DefaultClient.Do(req)
		if err != nil || dbgResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on instance-A /debug/state, got resp=%v err=%v", dbgResp, err)
		}
		_ = dbgResp.Body.Close()
	})

	t.Run("instance-B", func(t *testing.T) {
		t.Parallel()
		payload := bytes.Repeat([]byte("B"), 256*1024)
		upstream := newRangeSeekUpstream(payload)
		defer upstream.Close()

		app := newTestApp(t, withTestConfig(func(c *Config) {
			c.AdminToken = "token-B"
			c.MinReadThresholdBytes = 32 * 1024
		}))
		srv := httptest.NewServer(app.NewHandler())
		defer srv.Close()

		mediaURL := upstream.URL + "/movie-b.mp4"
		resp, err := http.Get(srv.URL + "/stream?url=" + url.QueryEscape(mediaURL) + "&user=bob")
		if err != nil {
			t.Fatalf("GET B failed: %v", err)
		}
		got, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
			t.Fatalf("unexpected B response: status=%d len=%d err=%v", resp.StatusCode, len(got), err)
		}
		key, ext := getCacheKeyAndExt(mediaURL)
		cacheName := key + ext
		if !waitForCondition(5*time.Second, func() bool {
			_, ok := app.CacheIndex.Get(cacheName)
			return ok
		}) {
			t.Fatalf("timed out waiting for instance-B commit")
		}
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/debug/state", nil)
		req.Header.Set("Authorization", "Bearer token-A")
		dbgResp, err := http.DefaultClient.Do(req)
		if err != nil || dbgResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 when using instance-A token on instance-B, got resp=%v err=%v", dbgResp, err)
		}
		_ = dbgResp.Body.Close()
	})
}
