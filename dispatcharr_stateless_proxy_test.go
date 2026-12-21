package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeadZoneProbeClearsSessionURLOnFullTimeoutExhaustion(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:       tmpDir,
		TmpDir:         tmpDir,
		StorageBackend: "disk",
	}
	GlobalStorage = NewLocalStorageBackend(tmpDir, tmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	InitHTTPClient()

	const (
		totalSize   = int64(20 * 1024 * 1024)
		barePath    = "/proxy/vod/movie/22222222-2222-2222-2222-222222222222"
		sessionPath = barePath + "/vod_9999999999_1234"
	)

	var sessionHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == barePath {
			w.Header().Set("Location", sessionPath)
			w.WriteHeader(http.StatusMovedPermanently)
			return
		}
		if r.URL.Path == sessionPath {
			sessionHits.Add(1)
			select {
			case <-r.Context().Done():
			case <-time.After(500 * time.Millisecond):
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	bareURL := srv.URL + barePath
	sessURL := srv.URL + sessionPath
	state := NewFileCacheState("probe_timeout_clear.mkv", bareURL, filepath.Join(tmpDir, "a.mkv"), filepath.Join(tmpDir, "a.mkv.part"), filepath.Join(tmpDir, "a.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.SetUpstreamSessionURL(sessURL, time.Hour)

	_, rec, err := probeNextReadableOffsetWithOptions(context.Background(), bareURL, 0, totalSize, "TestUA", state.RangeSet, deadZoneProbeOptions{
		State:          state,
		Hops:           []int64{256 * 1024, 1024 * 1024},
		HopTimeout:     80 * time.Millisecond,
		SkipRefinement: true,
	})
	if err == nil {
		t.Fatalf("expected timeout exhaustion error, got nil")
	}
	if rec.ProbeTimeouts != 2 {
		t.Fatalf("expected 2 probe timeouts, got %d", rec.ProbeTimeouts)
	}
	if sessionHits.Load() != 2 {
		t.Fatalf("expected both hops to hit cached session URL before clearing, got %d", sessionHits.Load())
	}
	if got := state.GetUpstreamSessionURL(); got != "" {
		t.Fatalf("expected cached upstream session URL cleared after all-timeout exhaustion, got %q", got)
	}
}

func TestSkimmarrUpstreamHeadersScopedToDispatcharrProxyVodOnly(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:               tmpDir,
		TmpDir:                 tmpDir,
		StorageBackend:         "disk",
		StarvationStallTimeout: 10 * time.Second,
	}
	InitHTTPClient()

	var mu sync.Mutex
	var gotHeaders http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHeaders = r.Header.Clone()
		mu.Unlock()
		w.Header().Set("Content-Range", "bytes 0-0/1024")
		w.Header().Set("Content-Type", "video/x-matroska")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte{0x1a})
	}))
	defer srv.Close()

	// 1. Standalone non-/proxy/vod/ URL must NEVER receive X-Skimmarr-* headers
	nonDPURL := srv.URL + "/movie/user/pass/12345.mkv"
	_, _, _, _, _, err := tryRangeProbe(context.Background(), nonDPURL, http.Header{"User-Agent": {"TestUA"}}, nil)
	if err != nil {
		t.Fatalf("tryRangeProbe non-DP failed: %v", err)
	}
	mu.Lock()
	for _, h := range []string{skimmarrHeaderUpstreamMode, skimmarrHeaderReadTimeout, skimmarrHeaderExcludeProfiles} {
		if v := gotHeaders.Get(h); v != "" {
			mu.Unlock()
			t.Fatalf("non-Dispatcharr URL unexpectedly received header %s=%q", h, v)
		}
	}
	mu.Unlock()

	// 2. Dispatcharr /proxy/vod/ URL MUST receive probe headers
	dpURL := srv.URL + "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
	probeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _, _, _, _, err = tryRangeProbe(probeCtx, dpURL, http.Header{"User-Agent": {"TestUA"}}, nil)
	if err != nil {
		t.Fatalf("tryRangeProbe DP failed: %v", err)
	}
	mu.Lock()
	if got := gotHeaders.Get(skimmarrHeaderUpstreamMode); got != "probe" {
		mu.Unlock()
		t.Fatalf("expected %s=probe, got %q", skimmarrHeaderUpstreamMode, got)
	}
	if got := gotHeaders.Get(skimmarrHeaderReadTimeout); got == "" {
		mu.Unlock()
		t.Fatalf("expected %s header on DP probe", skimmarrHeaderReadTimeout)
	}
	mu.Unlock()

	// 3. Helper respects non-/proxy/vod/ exclusion for worker mode and exclude profile ID
	req, _ := http.NewRequest("GET", nonDPURL, nil)
	applySkimmarrUpstreamHeaders(req, nonDPURL, "worker", 10*time.Second, 36)
	if req.Header.Get(skimmarrHeaderUpstreamMode) != "" || req.Header.Get(skimmarrHeaderExcludeProfiles) != "" {
		t.Fatalf("applySkimmarrUpstreamHeaders leaked headers onto non-DP URL: %v", req.Header)
	}

	reqDP, _ := http.NewRequest("GET", dpURL, nil)
	applySkimmarrUpstreamHeaders(reqDP, dpURL, "worker", 12*time.Second, 36)
	if reqDP.Header.Get(skimmarrHeaderUpstreamMode) != "worker" ||
		reqDP.Header.Get(skimmarrHeaderReadTimeout) != "12" ||
		reqDP.Header.Get(skimmarrHeaderExcludeProfiles) != "36" {
		t.Fatalf("unexpected DP worker headers: %v", reqDP.Header)
	}
}

func TestStatelessDispatcharrProxyWorkerAndProfileExclusionRotation(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:               tmpDir,
		TmpDir:                 tmpDir,
		StorageBackend:         "disk",
		StarvationStallTimeout: 10 * time.Second,
	}
	GlobalStorage = NewLocalStorageBackend(tmpDir, tmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	InitHTTPClient()

	const (
		totalSize   = int64(512 * 1024)
		barePath    = "/proxy/vod/movie/33333333-3333-3333-3333-333333333333"
		sessionPath = barePath + "/vod_stale_9999"
	)

	var (
		mu             sync.Mutex
		workerAttempts int
		seenPaths      []string
		seenModes      []string
		seenExcludes   []string
		probeExcludes  []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		mode := r.Header.Get(skimmarrHeaderUpstreamMode)
		excl := r.Header.Get(skimmarrHeaderExcludeProfiles)
		seenPaths = append(seenPaths, r.URL.Path)
		seenModes = append(seenModes, mode)
		if mode == "probe" {
			probeExcludes = append(probeExcludes, excl)
			mu.Unlock()
			w.Header().Set(skimmarrHeaderStatelessProxy, "1")
			w.Header().Set(skimmarrHeaderProfileID, "39")
			w.Header().Set("Content-Range", "bytes 4096-8191/8192")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(make([]byte, 4096))
			return
		}
		seenExcludes = append(seenExcludes, excl)
		workerAttempts++
		attempt := workerAttempts
		mu.Unlock()

		w.Header().Set(skimmarrHeaderStatelessProxy, "1")
		if attempt == 1 {
			w.Header().Set(skimmarrHeaderProfileID, "36")
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set(skimmarrHeaderProfileID, "39")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", totalSize-1, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(make([]byte, totalSize))
	}))
	defer srv.Close()

	bareURL := srv.URL + barePath
	partPath := filepath.Join(tmpDir, "stateless_rot.mkv.part")
	partFile, err := os.Create(partPath)
	if err != nil {
		t.Fatalf("create part file: %v", err)
	}
	defer partFile.Close()

	state := NewFileCacheState("stateless_rot.mkv", bareURL, filepath.Join(tmpDir, "stateless_rot.mkv"), partPath, filepath.Join(tmpDir, "stateless_rot.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.DiskMaterialized = true
	state.File = partFile
	// Seed a stale session URL to verify stateless response clears it and never reuses it.
	state.SetUpstreamSessionURL(srv.URL+sessionPath, time.Hour)

	// Verify dead-zone probe skips cached session URL when marked stateless and forwards exclude header.
	state.MarkStatelessDispatcharrProxy()
	probeCtx := withExcludeProfileID(context.Background(), 36)
	goodOff, err := defaultProbeNextReadableOffsetWithState(probeCtx, state, 0)
	if err != nil || goodOff <= 0 {
		t.Fatalf("expected stateless probe to succeed, got off=%d err=%v", goodOff, err)
	}
	mu.Lock()
	if len(probeExcludes) == 0 || probeExcludes[0] != "36" {
		mu.Unlock()
		t.Fatalf("expected probe to forward X-Skimmarr-Exclude-Profiles=36, got %v", probeExcludes)
	}
	if len(seenPaths) == 0 || seenPaths[0] != barePath {
		mu.Unlock()
		t.Fatalf("expected probe to hit bare path %s (not stale session), got %v", barePath, seenPaths)
	}
	mu.Unlock()

	// Reset flag and seed stale session URL again; first worker response advertises stateless=1 + 502 on profile 36.
	state.statelessDispatcharrProxy.Store(false)
	state.SetUpstreamSessionURL(srv.URL+sessionPath, time.Hour)

	w1 := &Worker{id: 1, startOffset: 0, currentOffset: 0, targetEndOffset: totalSize, done: make(chan struct{})}
	state.WorkersLock.Lock()
	state.ActiveWorkers = []*Worker{w1}
	state.WorkersLock.Unlock()
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	runDownloadWorker(ctx1, w1, state, make(http.Header), partFile, nil, func(*Worker) {
		state.WorkersLock.Lock()
		state.ActiveWorkers = nil
		state.WorkersLock.Unlock()
	}, cancel1)

	if !state.IsStatelessDispatcharrProxy() {
		t.Fatalf("expected state to be marked stateless after response header")
	}
	if got := state.GetUpstreamSessionURL(); got != "" {
		t.Fatalf("expected stale session URL cleared once stateless confirmed, got %q", got)
	}
	if atomic.LoadInt64(&w1.upstreamProfileID) != 39 {
		t.Fatalf("expected worker upstreamProfileID=39 after rotation, got %d", atomic.LoadInt64(&w1.upstreamProfileID))
	}

	mu.Lock()
	if len(seenExcludes) < 2 {
		mu.Unlock()
		t.Fatalf("expected at least 2 worker attempts, got %d (%v)", len(seenExcludes), seenExcludes)
	}
	if seenExcludes[1] != "36" {
		got := seenExcludes[1]
		mu.Unlock()
		t.Fatalf("expected retry worker attempt to send X-Skimmarr-Exclude-Profiles=36, got %q", got)
	}
	mu.Unlock()
	// Once payload flowed on profile 39, worker exclusion resets so next request shouldn't exclude 36.
	state.RangeSet = NewRangeSet()
	w2 := &Worker{id: 2, startOffset: 0, currentOffset: 0, targetEndOffset: totalSize, done: make(chan struct{})}
	state.WorkersLock.Lock()
	state.ActiveWorkers = []*Worker{w2}
	state.WorkersLock.Unlock()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	runDownloadWorker(ctx2, w2, state, make(http.Header), partFile, nil, func(*Worker) {
		state.WorkersLock.Lock()
		state.ActiveWorkers = nil
		state.WorkersLock.Unlock()
	}, cancel2)
	mu.Lock()
	defer mu.Unlock()
	if got := seenExcludes[len(seenExcludes)-1]; got != "" {
		t.Fatalf("expected fresh worker without stall exclusion to omit header, got %q", got)
	}
	if got := seenPaths[len(seenPaths)-1]; got != barePath {
		t.Fatalf("expected stateless worker to hit bare path %s, got %q", barePath, got)
	}
	if got := seenModes[len(seenModes)-1]; got != "worker" {
		t.Fatalf("expected X-Skimmarr-Upstream-Mode=worker, got %q", got)
	}
	_ = io.Discard
}

func TestStockDispatcharrAllTimeoutProbeAppliesLongerFallbackCooldown(t *testing.T) {
	dpURL := "http://dispatcharr:9191/proxy/vod/movie/44444444-4444-4444-4444-444444444444"
	nonDPURL := "http://provider.example/movie/user/pass/44444.mkv"

	saveAndRestoreResilienceGlobals(t)
	GlobalConfig = &Config{
		StallTeardownCooldown: 2 * time.Second,
	}

	stockState := NewFileCacheState("stock.mkv", dpURL, "", "", "", "video/x-matroska", "", "", 1024)
	if got := calcStallBreakoutCooldown(stockState, 1); got != 15*time.Second {
		t.Fatalf("expected stock Dispatcharr consecutive #1 cooldown 15s, got %s", got)
	}
	if got := calcStallBreakoutCooldown(stockState, 2); got != 30*time.Second {
		t.Fatalf("expected stock Dispatcharr consecutive #2 cooldown 30s, got %s", got)
	}
	if got := calcStallBreakoutCooldown(stockState, 4); got != 30*time.Second {
		t.Fatalf("expected stock Dispatcharr consecutive #4 cooldown capped at 30s, got %s", got)
	}

	statelessState := NewFileCacheState("stateless.mkv", dpURL, "", "", "", "video/x-matroska", "", "", 1024)
	statelessState.MarkStatelessDispatcharrProxy()
	if got := calcStallBreakoutCooldown(statelessState, 1); got != 2*time.Second {
		t.Fatalf("expected stateless Dispatcharr consecutive #1 cooldown 2s, got %s", got)
	}
	if got := calcStallBreakoutCooldown(statelessState, 4); got != 8*time.Second {
		t.Fatalf("expected stateless Dispatcharr consecutive #4 cooldown 8s, got %s", got)
	}

	directState := NewFileCacheState("direct.mkv", nonDPURL, "", "", "", "video/x-matroska", "", "", 1024)
	if got := calcStallBreakoutCooldown(directState, 1); got != 2*time.Second {
		t.Fatalf("expected direct XC consecutive #1 cooldown 2s, got %s", got)
	}
}
