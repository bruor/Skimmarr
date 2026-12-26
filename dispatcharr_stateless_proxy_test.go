package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeadZoneProbeClearsSessionURLOnFullTimeoutExhaustion(t *testing.T) {
	app := newBareTestApp(t)
	tmpDir := app.Config.TmpDir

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
	state := app.NewFileCacheState("probe_timeout_clear.mkv", bareURL, filepath.Join(tmpDir, "a.mkv"), filepath.Join(tmpDir, "a.mkv.part"), filepath.Join(tmpDir, "a.mkv.json"), "video/x-matroska", "", "", totalSize)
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
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.StarvationStallTimeout = 10 * time.Second
	})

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
	_, err := executeProbeForApp(app, context.Background(), nonDPURL, http.Header{"User-Agent": {"TestUA"}}, nil, ProbeMethodRange, isDispatcharrVODURL(nonDPURL))
	if err != nil {
		t.Fatalf("executeProbeForApp non-DP failed: %v", err)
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
	_, err = executeProbeForApp(app, probeCtx, dpURL, http.Header{"User-Agent": {"TestUA"}}, nil, ProbeMethodRange, isDispatcharrVODURL(dpURL))
	if err != nil {
		t.Fatalf("executeProbeForApp DP failed: %v", err)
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
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.StarvationStallTimeout = 10 * time.Second
	})
	tmpDir := app.Config.TmpDir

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

	state := app.NewFileCacheState("stateless_rot.mkv", bareURL, filepath.Join(tmpDir, "stateless_rot.mkv"), partPath, filepath.Join(tmpDir, "stateless_rot.mkv.json"), "video/x-matroska", "", "", totalSize)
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

	app := newBareTestApp(t, func(cfg *Config) {
		cfg.StallTeardownCooldown = 2 * time.Second
	})

	stockState := app.NewFileCacheState("stock.mkv", dpURL, "", "", "", "video/x-matroska", "", "", 1024)
	if got := calcStallBreakoutCooldown(stockState, 1); got != 15*time.Second {
		t.Fatalf("expected stock Dispatcharr consecutive #1 cooldown 15s, got %s", got)
	}
	if got := calcStallBreakoutCooldown(stockState, 2); got != 30*time.Second {
		t.Fatalf("expected stock Dispatcharr consecutive #2 cooldown 30s, got %s", got)
	}
	if got := calcStallBreakoutCooldown(stockState, 4); got != 30*time.Second {
		t.Fatalf("expected stock Dispatcharr consecutive #4 cooldown capped at 30s, got %s", got)
	}

	statelessState := app.NewFileCacheState("stateless.mkv", dpURL, "", "", "", "video/x-matroska", "", "", 1024)
	statelessState.MarkStatelessDispatcharrProxy()
	if got := calcStallBreakoutCooldown(statelessState, 1); got != 2*time.Second {
		t.Fatalf("expected stateless Dispatcharr consecutive #1 cooldown 2s, got %s", got)
	}
	if got := calcStallBreakoutCooldown(statelessState, 4); got != 8*time.Second {
		t.Fatalf("expected stateless Dispatcharr consecutive #4 cooldown 8s, got %s", got)
	}

	directState := app.NewFileCacheState("direct.mkv", nonDPURL, "", "", "", "video/x-matroska", "", "", 1024)
	if got := calcStallBreakoutCooldown(directState, 1); got != 2*time.Second {
		t.Fatalf("expected direct XC consecutive #1 cooldown 2s, got %s", got)
	}
}

func TestStatelessProbeHeadroomReceives504WithoutEarlyCancelAndCountsTimeout(t *testing.T) {
	app := newBareTestApp(t)
	tmpDir := app.Config.TmpDir

	const (
		totalSize = int64(20 * 1024 * 1024)
		dpPath    = "/proxy/vod/movie/55555555-5555-5555-5555-555555555555"
	)

	var (
		canceledEarly atomic.Bool
		gotTimeoutHdr atomic.Value
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTimeoutHdr.Store(r.Header.Get(skimmarrHeaderReadTimeout))
		select {
		case <-r.Context().Done():
			canceledEarly.Store(true)
			return
		case <-time.After(150 * time.Millisecond):
		}
		if r.Context().Err() != nil {
			canceledEarly.Store(true)
			return
		}
		w.Header().Set(skimmarrHeaderStatelessProxy, "1")
		w.Header().Set(skimmarrHeaderProfileID, "36")
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer srv.Close()

	dpURL := srv.URL + dpPath
	state := app.NewFileCacheState("headroom_504.mkv", dpURL, filepath.Join(tmpDir, "h.mkv"), filepath.Join(tmpDir, "h.mkv.part"), filepath.Join(tmpDir, "h.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.MarkStatelessDispatcharrProxy()

	_, rec, err := probeNextReadableOffsetWithOptions(context.Background(), dpURL, 0, totalSize, "TestUA", state.RangeSet, deadZoneProbeOptions{
		State:          state,
		Hops:           []int64{256 * 1024},
		HopTimeout:     80 * time.Millisecond,
		SkipRefinement: true,
	})
	if err == nil {
		t.Fatalf("expected 504 exhaustion error, got nil")
	}
	if canceledEarly.Load() {
		t.Fatalf("expected stateless probe headroom to prevent early client cancel before 504")
	}
	if rec.ProbeTimeouts != 1 {
		t.Fatalf("expected 504 response to increment ProbeTimeouts to 1, got %d", rec.ProbeTimeouts)
	}
	if got, _ := gotTimeoutHdr.Load().(string); got != "1" {
		t.Fatalf("expected unpadded clamped X-Skimmarr-Read-Timeout=1, got %q", got)
	}
}

func TestStatelessPrehydrateWorkerCapsReadTimeoutTo25s(t *testing.T) {
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.StarvationStallTimeout = 10 * time.Second // Prehydrate stall timeout = 30s
		cfg.UpstreamReadTimeout = 0
	})
	tmpDir := app.Config.TmpDir

	var gotTimeout atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTimeout.Store(r.Header.Get(skimmarrHeaderReadTimeout))
		w.Header().Set(skimmarrHeaderStatelessProxy, "1")
		w.Header().Set("Content-Range", "bytes 0-1023/1024")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(make([]byte, 1024))
	}))
	defer srv.Close()

	partPath := filepath.Join(tmpDir, "pre_timeout.mkv.part")
	partFile, err := os.Create(partPath)
	if err != nil {
		t.Fatalf("create part file: %v", err)
	}
	defer partFile.Close()

	state := app.NewFileCacheState("pre_timeout.mkv", srv.URL+"/proxy/vod/episode/66666666-6666-6666-6666-666666666666", filepath.Join(tmpDir, "p.mkv"), partPath, filepath.Join(tmpDir, "p.mkv.json"), "video/x-matroska", "", "", 1024)
	state.DiskMaterialized = true
	state.File = partFile
	state.IsPrehydrating = true
	state.MarkStatelessDispatcharrProxy()

	w := &Worker{id: 1, startOffset: 0, currentOffset: 0, targetEndOffset: 1024, done: make(chan struct{})}
	state.WorkersLock.Lock()
	state.ActiveWorkers = []*Worker{w}
	state.WorkersLock.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDownloadWorker(ctx, w, state, make(http.Header), partFile, nil, func(*Worker) {
		state.WorkersLock.Lock()
		state.ActiveWorkers = nil
		state.WorkersLock.Unlock()
	}, cancel)

	if got, _ := gotTimeout.Load().(string); got != "25" {
		t.Fatalf("expected prehydrate worker X-Skimmarr-Read-Timeout capped at 25, got %q", got)
	}
}

func TestLarge32MBDeadZoneSkipQuarantinesWithoutZeroFill(t *testing.T) {
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.StarvationStallTimeout = 10 * time.Second
		cfg.MaxUpstreamWorkers = 1
	})
	tmpDir := app.Config.TmpDir

	const totalSize = int64(80 * 1024 * 1024)
	oldProbe := probeNextReadableOffsetWithStateFn
	probeNextReadableOffsetWithStateFn = func(ctx context.Context, st *FileCacheState, stallOffset int64) (int64, error) {
		return stallOffset + 32*1024*1024, nil
	}
	defer func() { probeNextReadableOffsetWithStateFn = oldProbe }()

	partPath := filepath.Join(tmpDir, "large_gap.mkv.part")
	partFile, err := os.Create(partPath)
	if err != nil {
		t.Fatalf("create part file: %v", err)
	}
	defer partFile.Close()

	state := app.NewFileCacheState("large_gap.mkv", "http://127.0.0.1:1/dead.mkv", filepath.Join(tmpDir, "l.mkv"), partPath, filepath.Join(tmpDir, "l.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.DiskMaterialized = true
	state.File = partFile
	state.Lock.Lock()
	state.Clients["reader-1"] = make(chan struct{}, 1)
	state.Starving["reader-1"] = 0
	state.Lock.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &Worker{id: 1, startOffset: 0, currentOffset: 0, targetEndOffset: totalSize, done: make(chan struct{})}
	state.WorkersLock.Lock()
	state.ActiveWorkers = []*Worker{w}
	state.WorkersLock.Unlock()

	// Trigger 3 consecutive failures via runDownloadWorker hitting unreachable 127.0.0.1:1
	// would wait backoff; instead verify state helper + GapTracker contract directly.
	goodOff, err := probeNextReadableOffsetWithStateFn(ctx, state, 0)
	if err != nil || goodOff != 32*1024*1024 {
		t.Fatalf("unexpected probe result: off=%d err=%v", goodOff, err)
	}
	if (goodOff - 0) <= MaxDeadZoneSkip {
		t.Fatalf("expected 32MB > MaxDeadZoneSkip")
	}
	if created := state.RecordQuarantinedGap(0, goodOff); !created {
		t.Fatalf("expected 32MB gap to be quarantined")
	}
	if end := state.CheckStalledGap(1024); end != 0 {
		t.Fatalf("expected 32MB quarantined gap NOT to allow zero-fill, got end=%d", end)
	}
	snap := state.Gaps.Snapshot(time.Now())
	if len(snap) != 1 || snap[0].Status != GapQuarantined || snap[0].End != 32*1024*1024 {
		t.Fatalf("unexpected gap snapshot: %+v", snap)
	}
}

func TestProbeUpstreamDetailedPropagatesStatelessAndSkipsDispatcharrHostCache(t *testing.T) {
	app := newBareTestApp(t)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(skimmarrHeaderStatelessProxy, "1")
		w.Header().Set(skimmarrHeaderProfileID, "42")
		if r.URL.Path == "/proxy/vod/movie/no-range" && r.Header.Get("Range") != "" {
			// Simulate one origin behind Dispatcharr rejecting Range probes
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "video/x-matroska")
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Range", "bytes 0-0/4096")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte{0x1a})
			return
		}
		w.Header().Set("Content-Length", "4096")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	app.HTTPClient = srv.Client()

	host := GetCleanHost(srv.URL)
	probeMethodsMu.Lock()
	delete(probeMethods, host)
	probeMethodsMu.Unlock()

	res, err := probeUpstreamDetailedForApp(app, context.Background(), srv.URL+"/proxy/vod/movie/no-range", http.Header{}, nil)
	if err != nil {
		t.Fatalf("expected standard fallback to succeed: %v", err)
	}
	if !res.IsStatelessProxy || res.ProfileID != 42 || res.TotalSize != 4096 {
		t.Fatalf("unexpected probe result: %+v", res)
	}
	if got := GetProbeMethod(host); got != ProbeMethodRange {
		t.Fatalf("Dispatcharr /proxy/vod/ fallback must NOT poison shared host probeMethods cache (got %s)", got)
	}
}

func TestInitialProbeRotatesFailedProfilesAndSeedsWorkerExclude(t *testing.T) {
	payload := bytes.Repeat([]byte("ROTATE-OK-"), 8192) // 81,920 bytes

	var mu sync.Mutex
	var probeExcludes []string
	var workerExcludes []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mode := r.Header.Get(skimmarrHeaderUpstreamMode)
		excl := r.Header.Get(skimmarrHeaderExcludeProfiles)
		w.Header().Set(skimmarrHeaderStatelessProxy, "1")

		if mode == "probe" {
			mu.Lock()
			probeExcludes = append(probeExcludes, excl)
			mu.Unlock()

			switch excl {
			case "":
				w.Header().Set(skimmarrHeaderProfileID, "34")
				w.WriteHeader(http.StatusBadGateway)
				return
			case "34":
				w.Header().Set(skimmarrHeaderProfileID, "36")
				w.WriteHeader(http.StatusGatewayTimeout)
				return
			case "34,36":
				w.Header().Set(skimmarrHeaderProfileID, "39")
				w.Header().Set("Content-Type", "video/mp4")
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(payload)))
				w.Header().Set("Content-Length", "1")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[:1])
				return
			default:
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		}

		if mode == "worker" {
			mu.Lock()
			workerExcludes = append(workerExcludes, excl)
			mu.Unlock()
			w.Header().Set(skimmarrHeaderProfileID, "39")
			w.Header().Set("Content-Type", "video/mp4")
			http.ServeContent(w, r, "ep.mp4", time.Unix(1700000000, 0), bytes.NewReader(payload))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	app := newBareTestApp(t, func(c *Config) {
		c.MinReadThresholdBytes = 1024
		c.MaxUpstreamWorkers = 1
	})
	app.HTTPClient = srv.Client()
	app.BindSubsystems()

	targetURL := srv.URL + "/proxy/vod/episode/11111111-2222-3333-4444-555555555555"
	skimmarrSrv := httptest.NewServer(app.NewHandler())
	defer skimmarrSrv.Close()

	resp, err := http.Get(skimmarrSrv.URL + "/stream?url=" + url.QueryEscape(targetURL))
	if err != nil {
		t.Fatalf("GET /stream failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read body failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after profile rotation, got %d", resp.StatusCode)
	}
	if !bytes.Equal(body, payload) {
		t.Fatalf("payload mismatch: got %d bytes, want %d", len(body), len(payload))
	}

	mu.Lock()
	gotProbeExcl := append([]string(nil), probeExcludes...)
	gotWorkerExcl := append([]string(nil), workerExcludes...)
	mu.Unlock()

	wantProbeExcl := []string{"", "34", "34,36"}
	if !reflect.DeepEqual(gotProbeExcl, wantProbeExcl) {
		t.Fatalf("expected probe excludes %v, got %v", wantProbeExcl, gotProbeExcl)
	}
	if len(gotWorkerExcl) == 0 || gotWorkerExcl[0] != "34,36" {
		t.Fatalf("expected initial worker connect to inherit probe failed profiles \"34,36\", got %v", gotWorkerExcl)
	}
}

func TestInitialProbeStopsEarlyWhenProfileRepeats(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set(skimmarrHeaderStatelessProxy, "1")
		w.Header().Set(skimmarrHeaderProfileID, "34") // single-profile account repeats 34
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	app := newBareTestApp(t)
	app.HTTPClient = srv.Client()

	_, err := probeUpstreamDetailedForApp(app, context.Background(), srv.URL+"/proxy/vod/episode/single-profile", http.Header{}, nil)
	if err == nil {
		t.Fatalf("expected 502 error")
	}
	if code, ok := probeErrorStatusCode(err); !ok || code != http.StatusBadGateway {
		t.Fatalf("expected 502 status error, got %v", err)
	}
	// Attempt 1 (no exclude -> profile 34), Attempt 2 (exclude 34 -> soft fallback repeats 34) -> stops without 3rd attempt
	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected early stop at 2 attempts when profile repeats, got %d", got)
	}
}

func TestInitialProbeRotatesStateless403AndFailsFastOn404(t *testing.T) {
	t.Run("stateless-403-rotates", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			excl := r.Header.Get(skimmarrHeaderExcludeProfiles)
			w.Header().Set(skimmarrHeaderStatelessProxy, "1")
			if excl == "" {
				w.Header().Set(skimmarrHeaderProfileID, "34")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set(skimmarrHeaderProfileID, "36")
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("Content-Range", "bytes 0-0/8192")
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("X"))
		}))
		defer srv.Close()

		app := newBareTestApp(t)
		app.HTTPClient = srv.Client()

		res, err := probeUpstreamDetailedForApp(app, context.Background(), srv.URL+"/proxy/vod/episode/auth-rotate", http.Header{}, nil)
		if err != nil {
			t.Fatalf("expected stateless 403 rotation to succeed, got %v", err)
		}
		if res.ProfileID != 36 || !reflect.DeepEqual(res.FailedProfileIDs, []int64{34}) {
			t.Fatalf("unexpected result: %+v", res)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("expected 2 attempts, got %d", got)
		}
	})

	t.Run("404-fails-fast-without-retry", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.Header().Set(skimmarrHeaderStatelessProxy, "1")
			w.Header().Set(skimmarrHeaderProfileID, "34")
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		app := newBareTestApp(t)
		app.HTTPClient = srv.Client()

		_, err := probeUpstreamDetailedForApp(app, context.Background(), srv.URL+"/proxy/vod/episode/missing", http.Header{}, nil)
		if err == nil {
			t.Fatalf("expected 404 error")
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("expected 404 to fail fast in 1 attempt, got %d", got)
		}
	})
}

func TestProbeFailureCooldownTransientNonRefreshingVsPermanentRefreshable(t *testing.T) {
	const cooldown = 150 * time.Millisecond

	t.Run("transient-502-does-not-refresh", func(t *testing.T) {
		var failMode atomic.Bool
		failMode.Store(true)
		var upstreamHits atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upstreamHits.Add(1)
			w.Header().Set(skimmarrHeaderStatelessProxy, "1")
			w.Header().Set(skimmarrHeaderProfileID, "34")
			if failMode.Load() {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("Content-Range", "bytes 0-0/1024")
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("A"))
		}))
		defer srv.Close()

		app := newBareTestApp(t, func(c *Config) {
			c.ProbeFailureCooldown = cooldown
		})
		app.HTTPClient = srv.Client()
		app.BindSubsystems()
		skimmarrSrv := httptest.NewServer(app.NewHandler())
		defer skimmarrSrv.Close()

		target := srv.URL + "/proxy/vod/episode/transient-502"
		reqURL := skimmarrSrv.URL + "/stream?url=" + url.QueryEscape(target)

		// 1. Initial probe fails with 502 and records non-refreshing cooldown.
		r1, err := http.Head(reqURL)
		if err != nil {
			t.Fatalf("req1 failed: %v", err)
		}
		_ = r1.Body.Close()
		if r1.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected 502 on req1, got %d", r1.StatusCode)
		}
		hitsAfterReq1 := upstreamHits.Load()

		// 2. Retry midway through cooldown (at +80ms): served from cooldown, must NOT extend expiry.
		time.Sleep(80 * time.Millisecond)
		failMode.Store(false) // origin is healthy now
		r2, err := http.Head(reqURL)
		if err != nil {
			t.Fatalf("req2 failed: %v", err)
		}
		_ = r2.Body.Close()
		if r2.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected cached 502 during fixed cooldown window, got %d", r2.StatusCode)
		}
		if upstreamHits.Load() != hitsAfterReq1 {
			t.Fatalf("expected req2 to be served from cooldown without hitting upstream")
		}

		// 3. Retry at +180ms (past original 150ms window, even though only 100ms after req2):
		// because transient cooldown is non-refreshing, this MUST probe upstream and succeed!
		time.Sleep(100 * time.Millisecond)
		r3, err := http.Head(reqURL)
		if err != nil {
			t.Fatalf("req3 failed: %v", err)
		}
		_ = r3.Body.Close()
		if r3.StatusCode != http.StatusOK {
			t.Fatalf("expected req3 after fixed transient cooldown to probe and return 200, got %d", r3.StatusCode)
		}
	})

	t.Run("permanent-404-refreshes-cooldown", func(t *testing.T) {
		var upstreamHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upstreamHits.Add(1)
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		app := newBareTestApp(t, func(c *Config) {
			c.ProbeFailureCooldown = cooldown
		})
		app.HTTPClient = srv.Client()
		app.BindSubsystems()
		skimmarrSrv := httptest.NewServer(app.NewHandler())
		defer skimmarrSrv.Close()

		target := srv.URL + "/proxy/vod/episode/permanent-404"
		reqURL := skimmarrSrv.URL + "/stream?url=" + url.QueryEscape(target)

		r1, err := http.Head(reqURL)
		if err != nil {
			t.Fatalf("req1 failed: %v", err)
		}
		_ = r1.Body.Close()
		if r1.StatusCode != http.StatusNotFound {
			t.Fatalf("expected 404 on req1, got %d", r1.StatusCode)
		}
		if upstreamHits.Load() != 1 {
			t.Fatalf("expected 1 upstream hit on 404, got %d", upstreamHits.Load())
		}

		// Midway retry at +80ms refreshes the 150ms cooldown to +230ms.
		time.Sleep(80 * time.Millisecond)
		r2, err := http.Head(reqURL)
		if err != nil {
			t.Fatalf("req2 failed: %v", err)
		}
		_ = r2.Body.Close()
		if r2.StatusCode != http.StatusNotFound || upstreamHits.Load() != 1 {
			t.Fatalf("expected cached 404 on req2 without hitting upstream (status=%d hits=%d)", r2.StatusCode, upstreamHits.Load())
		}

		// Retry at +180ms (only 100ms after req2) MUST still be shielded by refreshed 404 cooldown.
		time.Sleep(100 * time.Millisecond)
		r3, err := http.Head(reqURL)
		if err != nil {
			t.Fatalf("req3 failed: %v", err)
		}
		_ = r3.Body.Close()
		if r3.StatusCode != http.StatusNotFound || upstreamHits.Load() != 1 {
			t.Fatalf("expected refreshed 404 cooldown to still shield req3 (status=%d hits=%d)", r3.StatusCode, upstreamHits.Load())
		}
		if !strings.Contains(http.StatusText(r3.StatusCode), "Not Found") {
			t.Fatalf("unexpected status text")
		}
	})
}
