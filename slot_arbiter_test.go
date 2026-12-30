package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newArbiterTestApp(t *testing.T, configure ...func(*Config)) *App {
	t.Helper()
	t.Cleanup(resetArbiterWarningStateForTest)
	resetArbiterWarningStateForTest()

	return newBareTestApp(t, append([]func(*Config){func(cfg *Config) {
		cfg.Port = ":0"
		cfg.StorageBackend = "disk"
		cfg.CacheMaxBytes = 512 * 1024 * 1024
		cfg.CacheMaxItemPct = 100
		cfg.CacheMinDiskFreeBytes = 1
		cfg.TmpFileMaxBytes = 8 * 1024 * 1024
		cfg.TmpMinDiskFreeBytes = 1
		cfg.CacheRevalidateInterval = 1 * time.Second
		cfg.SchedulerMinTime = 10 * time.Millisecond
		cfg.ClientHydrationWait = 0
		cfg.MinReadThresholdBytes = 5 * 1024 * 1024
		cfg.MaxUpstreamWorkers = 2
		cfg.MaxUpstreamRetries = 4
		cfg.ProbeFailureCooldown = 5 * time.Second
		cfg.PrehydrateYieldBackoff = 30 * time.Second
		cfg.EnableEpisodePrehydration = true
		cfg.LiveSessionGrace = 5 * time.Minute
	}}, configure...)...)
}

func TestSlotArbiterReservationDefaultsAndExplicitZero(t *testing.T) {
	// Case 1: Unset PREHYDRATE_CAPACITY_RESERVATION & MAX_UPSTREAM_CONNECTIONS
	t.Setenv("PREHYDRATE_CAPACITY_RESERVATION", "")
	t.Setenv("MAX_UPSTREAM_CONNECTIONS", "")
	cfg := parseConfigFromEnv()
	if got := cfg.GetPrehydrateCapacityReservation(); got != 1 {
		t.Fatalf("Expected unset GetPrehydrateCapacityReservation=1, got %d", got)
	}
	if got := cfg.GetEffectivePrehydrateCapacityReservation(true); got != 1 {
		t.Fatalf("Expected unset Dispatcharr effective reservation=1, got %d", got)
	}
	if got := cfg.GetEffectivePrehydrateCapacityReservation(false); got != 0 {
		t.Fatalf("Expected unset standalone effective reservation=0, got %d", got)
	}
	if got := cfg.GetMaxUpstreamConnections(); got != 0 {
		t.Fatalf("Expected unset MAX_UPSTREAM_CONNECTIONS=0, got %d", got)
	}

	// Case 2: Explicit PREHYDRATE_CAPACITY_RESERVATION=0 & MAX_UPSTREAM_CONNECTIONS=1
	t.Setenv("PREHYDRATE_CAPACITY_RESERVATION", "0")
	t.Setenv("MAX_UPSTREAM_CONNECTIONS", "1")
	cfgZero := parseConfigFromEnv()
	if got := cfgZero.GetPrehydrateCapacityReservation(); got != 0 {
		t.Fatalf("Expected explicit PREHYDRATE_CAPACITY_RESERVATION=0, got %d", got)
	}
	if got := cfgZero.GetEffectivePrehydrateCapacityReservation(true); got != 0 {
		t.Fatalf("Expected explicit 0 in Dispatcharr mode, got %d", got)
	}
	if got := cfgZero.GetEffectivePrehydrateCapacityReservation(false); got != 0 {
		t.Fatalf("Expected explicit 0 in standalone mode, got %d", got)
	}
	if got := cfgZero.GetMaxUpstreamConnections(); got != 1 {
		t.Fatalf("Expected MAX_UPSTREAM_CONNECTIONS=1, got %d", got)
	}

	// Case 3: Explicit PREHYDRATE_CAPACITY_RESERVATION=2
	t.Setenv("PREHYDRATE_CAPACITY_RESERVATION", "2")
	cfgTwo := parseConfigFromEnv()
	if got := cfgTwo.GetPrehydrateCapacityReservation(); got != 2 {
		t.Fatalf("Expected explicit PREHYDRATE_CAPACITY_RESERVATION=2, got %d", got)
	}
	if got := cfgTwo.GetEffectivePrehydrateCapacityReservation(true); got != 2 {
		t.Fatalf("Expected explicit 2 in Dispatcharr mode, got %d", got)
	}
	if got := cfgTwo.GetEffectivePrehydrateCapacityReservation(false); got != 2 {
		t.Fatalf("Expected explicit 2 in standalone mode, got %d", got)
	}
}

func TestSlotArbiterCapacityReservationWarningLog(t *testing.T) {
	app := newArbiterTestApp(t)

	var buf bytes.Buffer
	oldLogOut := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(oldLogOut) })

	// Dispatcharr 1-slot with default reservation=1
	app.Prehydration = &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		latestCapacity: &ProviderCapacityReport{
			Status:                 "ok",
			TotalMaxStreams:        1,
			TotalActiveStreams:     0,
			TotalAvailableStreams:  1,
			TargetAvailableStreams: 1,
		},
	}
	app.BindSubsystems()

	_ = SnapshotUpstreamCapacityForApp(app, "http://dispatcharr:9191/proxy/vod/episode/1")
	_ = SnapshotUpstreamCapacityForApp(app, "http://dispatcharr:9191/proxy/vod/episode/1")

	logged := buf.String()
	if cnt := strings.Count(logged, "[Arbiter] WARNING:"); cnt != 1 {
		t.Fatalf("Expected Dispatcharr warning to log once (deduplicated), got %d times:\n%s", cnt, logged)
	}
	if !strings.Contains(logged, "PREHYDRATE_CAPACITY_RESERVATION=0") || !strings.Contains(logged, "conflict with Live TV / Catch-Up viewing") {
		t.Fatalf("Expected warning to explain PREHYDRATE_CAPACITY_RESERVATION=0 and Live TV / Catch-Up conflict, got:\n%s", logged)
	}

	// Standalone MAX_UPSTREAM_CONNECTIONS=1 + explicit PREHYDRATE_CAPACITY_RESERVATION=1
	app.Prehydration = nil
	app.BindSubsystems()
	resetArbiterWarningStateForTest()
	buf.Reset()
	app.Config.SetMaxUpstreamConnections(1)
	app.Config.SetPrehydrateCapacityReservation(1)

	_ = SnapshotUpstreamCapacityForApp(app, "http://origin.example/video.mkv")
	_ = SnapshotUpstreamCapacityForApp(app, "http://origin.example/video.mkv")

	standaloneLogged := buf.String()
	if cnt := strings.Count(standaloneLogged, "[Arbiter] WARNING:"); cnt != 1 {
		t.Fatalf("Expected standalone warning to log once (deduplicated), got %d times:\n%s", cnt, standaloneLogged)
	}
	if !strings.Contains(standaloneLogged, "PREHYDRATE_CAPACITY_RESERVATION=0") || !strings.Contains(standaloneLogged, "conflict with Live TV / Catch-Up viewing") {
		t.Fatalf("Expected standalone warning to include Live TV conflict warning, got:\n%s", standaloneLogged)
	}
}

func TestSlotArbiterSingleSlotDispatcharrDefaults(t *testing.T) {
	app := newArbiterTestApp(t, func(cfg *Config) {
		cfg.DispatcharrURL = "http://dispatcharr:9191"
		cfg.PrehydrateCapacityReservation = 1
		cfg.PrehydrateCapacityReservationSet = false
	})

	liveZero := 0
	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		latestCapacity: &ProviderCapacityReport{
			Status:                 "ok",
			TotalMaxStreams:        1,
			TotalActiveStreams:     0,
			TotalAvailableStreams:  1,
			TargetAvailableStreams: 1,
			LiveStreams:            &liveZero,
			LiveClients:            0,
		},
	}
	app.Prehydration = pm
	app.BindSubsystems()

	// 1-slot Dispatcharr default (Reservation=1): idle P4 blocked, idle P2 boost allowed
	if CanAcquireUpstreamSlotForApp(app, SlotPriorityPrehydration, "http://dispatcharr:9191/proxy/vod/episode/ep2") {
		t.Fatalf("Expected P4 prehydration to be blocked on 1-slot Dispatcharr when Reservation=1")
	}
	if !CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, "http://dispatcharr:9191/proxy/vod/movie/m1") {
		t.Fatalf("Expected P2 boost to be allowed when 1-slot Dispatcharr has Available=1")
	}

	// Simulate active stream filling the sole slot (Available=0)
	liveOne := 1
	pm.mu.Lock()
	pm.latestCapacity = &ProviderCapacityReport{
		Status:                 "ok",
		TotalMaxStreams:        1,
		TotalActiveStreams:     1,
		TotalAvailableStreams:  0,
		TargetAvailableStreams: 0,
		LiveStreams:            &liveOne,
		LiveClients:            1,
	}
	pm.mu.Unlock()

	if CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, "http://dispatcharr:9191/proxy/vod/movie/m1") {
		t.Fatalf("Expected P2 boost to be denied on 1-slot Dispatcharr when Available=0")
	}

	// EffectiveLiveSessionGrace caps 5m -> 3s when capacity is tight
	if effGrace := EffectiveLiveSessionGraceForApp(app, "http://dispatcharr:9191/proxy/vod/movie/m1", 5*time.Minute); effGrace != 3*time.Second {
		t.Fatalf("Expected EffectiveLiveSessionGrace=3s under tight capacity, got %v", effGrace)
	}

	// HIT revalidation should be deferred (0 upstream probe hits) when Available=0
	var probeHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probeHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	revalKey := "expired_cached.mp4"
	revalPath := filepath.Join(app.Config.CacheDir, revalKey)
	_ = os.WriteFile(revalPath, make([]byte, 64), 0644)
	metaBytes, _ := json.Marshal(FileMeta{
		URL:           srv.URL,
		TotalSize:     64,
		ETag:          "v1",
		LastValidated: time.Now().Add(-2 * time.Hour).Unix(),
		Completed:     true,
	})
	_ = os.WriteFile(revalPath+".json", metaBytes, 0644)

	valid, err := app.Revalidate(revalKey, srv.URL, nil)
	if err != nil || !valid {
		t.Fatalf("Expected deferred Revalidate to succeed with valid=true, got valid=%v err=%v", valid, err)
	}
	if hits := probeHits.Load(); hits != 0 {
		t.Fatalf("Expected expired HIT revalidation to be deferred under tight capacity (0 upstream probes), got %d", hits)
	}

	// Manual +Worker (POST /add-worker) must be rejected with 409 Conflict when Available=0
	activeFS := app.NewFileCacheState(
		"active_vod.mkv",
		"http://dispatcharr:9191/proxy/vod/movie/m1",
		filepath.Join(app.Config.CacheDir, "active_vod.mkv"),
		filepath.Join(app.Config.TmpDir, "active_vod.mkv.part"),
		filepath.Join(app.Config.CacheDir, "active_vod.mkv.json"),
		"video/mp4",
		"",
		"",
		10*1024*1024,
	)
	activeFS.Lock.Lock()
	activeFS.WriterActive = true
	activeFS.Lock.Unlock()
	activeFS.WorkersLock.Lock()
	activeFS.ActiveWorkers = []*Worker{{id: 1, done: make(chan struct{})}}
	activeFS.WorkersLock.Unlock()

	app.Registry.Lock.Lock()
	app.Registry.Files[activeFS.Key] = activeFS
	app.Registry.Lock.Unlock()

	req := httptest.NewRequest(http.MethodPost, "/add-worker?key="+url.QueryEscape(activeFS.Key), nil)
	rec := httptest.NewRecorder()
	app.handleAddWorker(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("Expected handleAddWorker to return 409 Conflict when no spare slot exists, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestSlotArbiterSingleSlotDispatcharrExplicitZeroAndLivePreemption(t *testing.T) {
	app := newArbiterTestApp(t, func(cfg *Config) {
		cfg.DispatcharrURL = "http://dispatcharr:9191"
	})
	app.Config.SetPrehydrateCapacityReservation(0)

	liveZero := 0
	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		latestCapacity: &ProviderCapacityReport{
			Status:                 "ok",
			TotalMaxStreams:        1,
			TotalActiveStreams:     0,
			TotalAvailableStreams:  1,
			TargetAvailableStreams: 1,
			LiveStreams:            &liveZero,
			LiveClients:            0,
		},
	}
	app.Prehydration = pm
	app.BindSubsystems()

	if !CanAcquireUpstreamSlotForApp(app, SlotPriorityPrehydration, "http://dispatcharr:9191/proxy/vod/episode/ep2") {
		t.Fatalf("Expected P4 prehydration allowed when Reservation=0 and 1-slot account is idle")
	}

	// Active LiveClient blocks starting new P4 when Available<=1 and Reservation==0
	pm.mu.Lock()
	pm.latestCapacity.LiveClients = 1
	pm.mu.Unlock()
	if CanAcquireUpstreamSlotForApp(app, SlotPriorityPrehydration, "http://dispatcharr:9191/proxy/vod/episode/ep2") {
		t.Fatalf("Expected P4 blocked when LiveClients=1 and Available<=1 even with Reservation=0")
	}

	// Simulate P4 active worker occupying the sole slot (Available=0)
	pm.mu.Lock()
	pm.latestCapacity.TotalActiveStreams = 1
	pm.latestCapacity.TotalAvailableStreams = 0
	pm.latestCapacity.TargetAvailableStreams = 0
	pm.latestCapacity.LiveClients = 0
	pm.mu.Unlock()

	makeMockFile := func(key string, totalSize int64, isPrehydrating bool, holdUntil time.Time, clients int, workerOffsets []int64) (*FileCacheState, []*atomic.Bool) {
		fs := app.NewFileCacheState(
			key,
			"http://dispatcharr:9191/proxy/vod/"+key,
			filepath.Join(app.Config.CacheDir, key),
			filepath.Join(app.Config.TmpDir, key+".part"),
			filepath.Join(app.Config.CacheDir, key+".json"),
			"video/mp4",
			"",
			"",
			totalSize,
		)
		fs.Lock.Lock()
		fs.WriterActive = true
		fs.IsPrehydrating = isPrehydrating
		fs.LiveHoldUntil = holdUntil
		for i := 0; i < clients; i++ {
			fs.Clients[fmt.Sprintf("client-%d", i)] = make(chan struct{})
			fs.ClientOffsets[fmt.Sprintf("client-%d", i)] = 0
		}
		fs.Lock.Unlock()

		var workers []*Worker
		var closedFlags []*atomic.Bool
		var wgCancel sync.Once
		cancelCh := make(chan struct{})
		fs.Lock.Lock()
		fs.Cancel = func() {
			wgCancel.Do(func() { close(cancelCh) })
		}
		fs.Lock.Unlock()

		for idx, off := range workerOffsets {
			closedFlag := &atomic.Bool{}
			closedFlags = append(closedFlags, closedFlag)
			doneCh := make(chan struct{})
			w := &Worker{
				id:            idx + 1,
				startOffset:   off,
				currentOffset: off,
				done:          doneCh,
			}
			flag := closedFlag
			if len(workerOffsets) == 1 {
				go func() {
					<-cancelCh
					time.Sleep(40 * time.Millisecond)
					flag.Store(true)
					w.signalDone()
				}()
			} else {
				wCancelCh := make(chan struct{})
				var once sync.Once
				w.cancel = func() { once.Do(func() { close(wCancelCh) }) }
				go func(ch chan struct{}) {
					<-ch
					time.Sleep(25 * time.Millisecond)
					flag.Store(true)
					w.signalDone()
				}(wCancelCh)
			}
			workers = append(workers, w)
		}
		fs.WorkersLock.Lock()
		fs.ActiveWorkers = workers
		fs.WorkersLock.Unlock()
		return fs, closedFlags
	}

	p4FS, p4Closed := makeMockFile("p4_ep.mkv", 10*1024*1024, true, time.Time{}, 0, []int64{0})
	p3FS, p3Closed := makeMockFile("p3_grace.mkv", 10*1024*1024, false, time.Now().Add(2*time.Minute), 0, []int64{0})
	p2FS, _ := makeMockFile("p2_boost.mkv", 10*1024*1024, false, time.Time{}, 1, []int64{0, 8 * 1024 * 1024})

	app.Registry.Lock.Lock()
	app.Registry.Files[p4FS.Key] = p4FS
	app.Registry.Files[p3FS.Key] = p3FS
	app.Registry.Files[p2FS.Key] = p2FS
	app.Registry.Lock.Unlock()

	// 1. P1 incoming playback preempts P4 first and waits synchronously until P4's w.done closes
	if !PrepareForLiveUpstreamRequestForApp(app, context.Background(), "http://dispatcharr:9191/proxy/vod/incoming.mkv", "incoming.mkv") {
		t.Fatalf("Expected PrepareForLiveUpstreamRequest to preempt P4")
	}
	if !p4Closed[0].Load() {
		t.Fatalf("Expected PrepareForLiveUpstreamRequest to wait synchronously until P4 worker closed done channel")
	}
	p4FS.Lock.Lock()
	p4Yielding := p4FS.IsYielding
	p4FS.Lock.Unlock()
	if !p4Yielding {
		t.Fatalf("Expected P4 file to be marked IsYielding")
	}

	// 2. Next preemption yields P3 (grace hold) before trimming P2 boost
	if !PreemptLowerPrioritySlotForApp(app, context.Background(), SlotPriorityLivePrimary, "incoming.mkv", "live request 2") {
		t.Fatalf("Expected P3 grace hold to be preempted second")
	}
	if !p3Closed[0].Load() {
		t.Fatalf("Expected P3 worker socket to be closed synchronously before PreemptLowerPrioritySlot returned")
	}

	// 3. Next preemption trims P2 secondary boost worker (leaving primary P1 worker running)
	if !PreemptLowerPrioritySlotForApp(app, context.Background(), SlotPriorityLivePrimary, "incoming.mkv", "live request 3") {
		t.Fatalf("Expected P2 secondary worker on active file to be preempted third")
	}
	p2FS.WorkersLock.Lock()
	remainingWorkers := len(p2FS.ActiveWorkers)
	remainingID := -1
	if remainingWorkers == 1 {
		remainingID = p2FS.ActiveWorkers[0].id
	}
	p2FS.WorkersLock.Unlock()
	if remainingWorkers != 1 || remainingID != 1 {
		t.Fatalf("Expected P2 boost worker #2 trimmed while leaving primary worker #1 intact, got count=%d id=%d", remainingWorkers, remainingID)
	}

	// 4. Subsequent preemption refuses to kill the sole P1 live primary worker
	if PreemptLowerPrioritySlotForApp(app, context.Background(), SlotPriorityLivePrimary, "incoming.mkv", "should not kill P1") {
		t.Fatalf("Expected PreemptLowerPrioritySlot NOT to preempt sole remaining P1 live primary worker")
	}
}

func TestSlotArbiterStandaloneMaxUpstreamConnections(t *testing.T) {
	app := newArbiterTestApp(t, func(cfg *Config) {
		cfg.DispatcharrURL = ""
		cfg.PrehydrateCapacityReservation = 1
		cfg.PrehydrateCapacityReservationSet = false
		cfg.MaxUpstreamWorkers = 2
		cfg.EnableTailPrefetch = true
	})
	app.Config.SetMaxUpstreamConnections(1)

	// Idle standalone (MAX_UPSTREAM_CONNECTIONS=1, unset reservation -> effective 0): P4 allowed
	if !CanAcquireUpstreamSlotForApp(app, SlotPriorityPrehydration, "http://origin.example/ep2.mkv") {
		t.Fatalf("Expected idle P4 allowed when MAX_UPSTREAM_CONNECTIONS=1 and reservation is unset (effective=0)")
	}

	// Simulate 1 active worker -> P2 boost & P4 blocked
	dummyFS := app.NewFileCacheState("occupied.mkv", "http://origin.example/occupied.mkv", filepath.Join(app.Config.CacheDir, "occupied.mkv"), filepath.Join(app.Config.TmpDir, "occupied.mkv.part"), filepath.Join(app.Config.CacheDir, "occupied.mkv.json"), "video/mp4", "", "", 1024)
	dummyFS.WorkersLock.Lock()
	dummyFS.ActiveWorkers = []*Worker{{id: 1, done: make(chan struct{})}}
	dummyFS.WorkersLock.Unlock()
	app.Registry.Lock.Lock()
	app.Registry.Files[dummyFS.Key] = dummyFS
	app.Registry.Lock.Unlock()

	if CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, "http://origin.example/occupied.mkv") {
		t.Fatalf("Expected P2 boost denied when MAX_UPSTREAM_CONNECTIONS=1 and 1 worker is active")
	}
	if CanAcquireUpstreamSlotForApp(app, SlotPriorityPrehydration, "http://origin.example/ep2.mkv") {
		t.Fatalf("Expected P4 denied when MAX_UPSTREAM_CONNECTIONS=1 and 1 worker is active")
	}

	// Remove dummy file and verify explicit SetPrehydrateCapacityReservation(1) blocks idle P4
	app.Registry.Lock.Lock()
	delete(app.Registry.Files, dummyFS.Key)
	app.Registry.Lock.Unlock()

	app.Config.SetPrehydrateCapacityReservation(1)
	if CanAcquireUpstreamSlotForApp(app, SlotPriorityPrehydration, "http://origin.example/ep2.mkv") {
		t.Fatalf("Expected P4 blocked when MAX_UPSTREAM_CONNECTIONS=1 and Reservation explicitly set to 1")
	}

	// End-to-end seek + non-faststart MP4 under MAX_UPSTREAM_CONNECTIONS=1:
	// Verify TailPrefetch does NOT open a 2nd concurrent connection and seek preempts cleanly with <= 1 active request.
	app.Config.SetPrehydrateCapacityReservation(0)

	const mdatSize = int64(1536 * 1024)
	ftyp := buildMp4Box("ftyp", 16, 8)
	mdat := buildMp4Box("mdat", mdatSize, 0)
	moovOffset := int64(len(ftyp)) + mdatSize
	const moovBody = 512 * 1024
	totalSize := moovOffset + 8 + moovBody
	moov := buildMp4Box("moov", 8+moovBody, 0)

	responseBytes := make([]byte, totalSize)
	copy(responseBytes[0:], ftyp)
	copy(responseBytes[len(ftyp):], mdat)
	copy(responseBytes[moovOffset:], moov)
	moovMarker := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	copy(responseBytes[moovOffset+8:], moovMarker)

	var reqMu sync.Mutex
	var requestedRanges []string
	var firstReqCanceled atomic.Bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		reqMu.Lock()
		requestedRanges = append(requestedRanges, rng)
		reqMu.Unlock()

		var start int64
		_, _ = fmt.Sscanf(rng, "bytes=%d-", &start)
		if start < 0 || start >= totalSize {
			start = 0
		}
		sendLen := int64(256 * 1024)
		if start > 0 {
			sendLen = 64 * 1024
		}
		if start+sendLen > totalSize {
			sendLen = totalSize - start
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, totalSize-1, totalSize))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", totalSize-start))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(responseBytes[start : start+sendLen])
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if start == 0 {
			<-r.Context().Done()
			firstReqCanceled.Store(true)
		}
	}))
	defer ts.Close()

	key := "single_conn_seek.mp4"
	state := app.NewFileCacheState(key, ts.URL, filepath.Join(app.Config.CacheDir, key), filepath.Join(app.Config.TmpDir, key+".part"), filepath.Join(app.Config.CacheDir, key+".json"), "video/mp4", "", "", totalSize)
	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()
	defer stopTestCoordinator(t, state)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	reader := NewCacheReader(ctx, state, nil)
	defer reader.Close()
	StartCoordinator(state, nil)

	hdrBuf := make([]byte, 1024)
	if _, err := io.ReadFull(io.NewSectionReader(reader, 0, int64(len(hdrBuf))), hdrBuf); err != nil {
		t.Fatalf("Initial read failed: %v", err)
	}

	// Wait until container header is sniffed
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		state.Lock.Lock()
		sniffed := state.Sniffed
		state.Lock.Unlock()
		if sniffed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)

	// TailPrefetch must NOT spawn a 2nd concurrent worker when MAX_UPSTREAM_CONNECTIONS=1
	reqMu.Lock()
	beforeSeekCount := len(requestedRanges)
	reqMu.Unlock()
	if beforeSeekCount != 1 {
		t.Fatalf("Expected TailPrefetch skipped under MAX_UPSTREAM_CONNECTIONS=1 (got %d upstream requests before seek: %v)", beforeSeekCount, requestedRanges)
	}

	// Seek to moovOffset: coordinator must preempt worker 1, wait for done, then spawn worker 2
	gotMoov := make([]byte, 12)
	if _, err := io.ReadFull(io.NewSectionReader(reader, moovOffset, int64(len(gotMoov))), gotMoov); err != nil {
		t.Fatalf("Seek read at moovOffset failed: %v", err)
	}
	if !bytes.Equal(gotMoov[8:12], moovMarker) {
		t.Fatalf("Expected moov marker %x, got %x", moovMarker, gotMoov[8:12])
	}

	// First request context cancellation should be observed once worker 1 was preempted
	cancelDeadline := time.Now().Add(1 * time.Second)
	for !firstReqCanceled.Load() && time.Now().Before(cancelDeadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !firstReqCanceled.Load() {
		t.Fatalf("Expected Worker 1 HTTP request to be cleanly canceled on single-slot seek")
	}
}

func TestSlotArbiterBlindStandaloneReactivePreemption(t *testing.T) {
	if !isCapacityBackpressureError(errors.New("unexpected status code: 503")) ||
		!isCapacityBackpressureError(errors.New("unexpected status code: 429")) ||
		!isCapacityBackpressureError(errors.New("unexpected status code: 403")) {
		t.Fatalf("Expected isCapacityBackpressureError to match 503, 429, and 403")
	}
	if isCapacityBackpressureError(errors.New("unexpected status code: 404")) ||
		isCapacityBackpressureError(errors.New("unexpected status code: 500")) ||
		isCapacityBackpressureError(nil) {
		t.Fatalf("Expected isCapacityBackpressureError to reject 404, 500, and nil")
	}

	app := newArbiterTestApp(t, func(cfg *Config) {
		cfg.DispatcharrURL = ""
	})
	app.Config.SetMaxUpstreamConnections(0)

	// Setup an active P4 prehydration worker in blind standalone mode
	var p4Canceled atomic.Bool
	p4Done := make(chan struct{})
	p4FS := app.NewFileCacheState(
		"blind_p4.mkv",
		"http://origin.example/blind_p4.mkv",
		filepath.Join(app.Config.CacheDir, "blind_p4.mkv"),
		filepath.Join(app.Config.TmpDir, "blind_p4.mkv.part"),
		filepath.Join(app.Config.CacheDir, "blind_p4.mkv.json"),
		"video/mp4",
		"",
		"",
		1024,
	)
	p4Worker := &Worker{id: 1, done: p4Done}
	var cancelOnce sync.Once
	p4CancelCh := make(chan struct{})
	p4FS.Lock.Lock()
	p4FS.WriterActive = true
	p4FS.IsPrehydrating = true
	p4FS.Cancel = func() {
		cancelOnce.Do(func() { close(p4CancelCh) })
	}
	p4FS.Lock.Unlock()
	p4FS.WorkersLock.Lock()
	p4FS.ActiveWorkers = []*Worker{p4Worker}
	p4FS.WorkersLock.Unlock()

	go func() {
		<-p4CancelCh
		time.Sleep(25 * time.Millisecond)
		p4Canceled.Store(true)
		p4Worker.signalDone()
	}()

	app.Registry.Lock.Lock()
	app.Registry.Files[p4FS.Key] = p4FS
	app.Registry.Lock.Unlock()

	payload := bytes.Repeat([]byte("A"), 1024)
	var probeAttempts atomic.Int32
	var capMu sync.Mutex
	var capturedLiveFS *FileCacheState
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probeAttempts.Add(1)
		rng := r.Header.Get("Range")
		if !p4Canceled.Load() {
			http.Error(w, "connection limit reached", http.StatusServiceUnavailable)
			return
		}
		if rng != "bytes=0-0" {
			app.Registry.Lock.RLock()
			for _, fs := range app.Registry.Files {
				if fs != nil && fs.Key != p4FS.Key {
					capMu.Lock()
					capturedLiveFS = fs
					capMu.Unlock()
					break
				}
			}
			app.Registry.Lock.RUnlock()
		}
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("ETag", "\"ok-etag\"")
		if rng == "bytes=0-0" {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(payload)))
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[:1])
			return
		}
		if rng == "" {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	req := httptest.NewRequest(http.MethodGet, "/stream?url="+url.QueryEscape(srv.URL+"/live_vod.mp4"), nil)
	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()
	req = req.WithContext(ctx)
	rec := httptest.NewRecorder()

	app.handleMediaStream(rec, req)

	if rec.Code != http.StatusOK && rec.Code != http.StatusPartialContent {
		t.Fatalf("Expected handleMediaStream to recover after preempting P4 on 503, got HTTP %d (%s)", rec.Code, rec.Body.String())
	}
	if !p4Canceled.Load() {
		t.Fatalf("Expected active P4 worker to be preempted on blind 503 backpressure")
	}
	if attempts := probeAttempts.Load(); attempts < 2 {
		t.Fatalf("Expected at least 2 upstream attempts (initial 503 + reactive retry), got %d", attempts)
	}
	if !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("Expected full 1024-byte payload after reactive preemption, got %d bytes", rec.Body.Len())
	}

	// Collect any live FileCacheState (both captured pointer and registry entries) so we wait even if commit already removed it from Files
	seenFS := make(map[*FileCacheState]bool)
	capMu.Lock()
	if capturedLiveFS != nil {
		seenFS[capturedLiveFS] = true
	}
	capMu.Unlock()
	app.Registry.Lock.RLock()
	for _, fs := range app.Registry.Files {
		if fs != nil && fs.Key != p4FS.Key {
			seenFS[fs] = true
		}
	}
	app.Registry.Lock.RUnlock()
	// Wait for coordinator/commit goroutines started by handleMediaStream to finish before cleanup
	for fs := range seenFS {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			fs.Lock.Lock()
			busy := fs.WriterActive || fs.IsCommitting
			fs.Lock.Unlock()
			if !busy {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		stopTestCoordinator(t, fs)
	}
}

func TestCanContinuePrehydrationSlot(t *testing.T) {
	t.Cleanup(resetArbiterWarningStateForTest)
	resetArbiterWarningStateForTest()
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.MaxUpstreamWorkers = 1
		cfg.StorageBackend = "disk"
	})

	// 1. Standalone uncapped (!Known): activePrehydrations non-empty blocks new P4,
	//    but CanContinuePrehydrationSlot allows the active prehydration to continue.
	pm := &PrehydrationManager{
		activePrehydrations: map[string]bool{"ep1.mkv": true},
	}
	pm.BindApp(app)
	target := "http://origin.example/ep1.mkv"
	if canAcquireUpstreamSlotForAppWithPM(app, SlotPriorityPrehydration, target, pm) {
		t.Fatalf("Expected CanAcquireUpstreamSlot(P4) to return false when !Known and activePrehydrations is non-empty")
	}
	if !canContinuePrehydrationSlotForAppWithPM(app, target, pm) {
		t.Fatalf("Expected CanContinuePrehydrationSlot to allow continuation in uncapped standalone mode")
	}

	// 2. Dispatcharr known capacity: enforces Available >= Reservation + 1
	app.Config.Lock()
	app.Config.DispatcharrURL = "http://dispatcharr:9191"
	app.Config.Unlock()
	app.Config.SetPrehydrateCapacityReservation(1)

	pm.mu.Lock()
	pm.latestCapacity = &ProviderCapacityReport{
		Status:                 "ok",
		TotalMaxStreams:        3,
		TotalActiveStreams:     2,
		TotalAvailableStreams:  1,
		TargetAvailableStreams: 1,
	}
	pm.mu.Unlock()
	if canContinuePrehydrationSlotForAppWithPM(app, "http://dispatcharr:9191/proxy/vod/episode/ep1", pm) {
		t.Fatalf("Expected CanContinuePrehydrationSlot false when Available=1 <= Reservation=1")
	}

	pm.mu.Lock()
	pm.latestCapacity.TotalActiveStreams = 1
	pm.latestCapacity.TotalAvailableStreams = 2
	pm.latestCapacity.TargetAvailableStreams = 2
	pm.mu.Unlock()
	if !canContinuePrehydrationSlotForAppWithPM(app, "http://dispatcharr:9191/proxy/vod/episode/ep1", pm) {
		t.Fatalf("Expected CanContinuePrehydrationSlot true when Available=2 >= Reservation+1=2")
	}

	// 3. Explicit Reservation=0 with active LiveClients and Available=1 blocks continuation
	app.Config.SetPrehydrateCapacityReservation(0)
	pm.mu.Lock()
	pm.latestCapacity.TotalActiveStreams = 2
	pm.latestCapacity.TotalAvailableStreams = 1
	pm.latestCapacity.TargetAvailableStreams = 1
	pm.latestCapacity.LiveClients = 1
	pm.mu.Unlock()
	if canContinuePrehydrationSlotForAppWithPM(app, "http://dispatcharr:9191/proxy/vod/episode/ep1", pm) {
		t.Fatalf("Expected CanContinuePrehydrationSlot false when Reservation=0, LiveClients=1, Available=1")
	}
}

func TestSlotArbiterWithinPollLocalDeltaAndProbeAccounting(t *testing.T) {
	t.Cleanup(resetArbiterWarningStateForTest)
	resetArbiterWarningStateForTest()
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.DispatcharrURL = "http://dispatcharr:9191"
		cfg.MaxUpstreamWorkers = 3
		cfg.StorageBackend = "disk"
	})
	app.Config.SetPrehydrateCapacityReservation(1)

	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
	}
	pm.BindApp(app)
	app.Prehydration = pm

	// Simulate a completed Dispatcharr capacity poll showing 1 available slot with 1 local worker active.
	fs := app.NewFileCacheState("live_delta.mkv", "http://dispatcharr:9191/proxy/vod/movie/m1", "", "", "", "video/x-matroska", "", "", 1024*1024)
	w1 := &Worker{id: 1, done: make(chan struct{})}
	fs.ActiveWorkers = []*Worker{w1}
	app.Registry.Lock.Lock()
	app.Registry.Files[fs.Key] = fs
	app.Registry.Lock.Unlock()

	pm.mu.Lock()
	pm.latestCapacity = &ProviderCapacityReport{
		Status:                 "ok",
		TotalMaxStreams:        2,
		TotalActiveStreams:     1,
		TotalAvailableStreams:  1,
		TargetAvailableStreams: 1,
	}
	pm.activeLocalAtLastPoll = 1
	pm.hasPollBaseline = true
	pm.mu.Unlock()

	// Before spawning a 2nd worker or probe: Available=1 -> boost allowed.
	view := snapshotUpstreamCapacityForAppWithPM(app, fs.URL, pm)
	if view.Available != 1 {
		t.Fatalf("Expected Available=1 before within-poll growth, got %+v", view)
	}

	// Simulate spawning a 2nd worker within the 5s poll window: Available drops immediately to 0.
	w2 := &Worker{id: 2, done: make(chan struct{})}
	fs.WorkersLock.Lock()
	fs.ActiveWorkers = append(fs.ActiveWorkers, w2)
	fs.WorkersLock.Unlock()

	view = snapshotUpstreamCapacityForAppWithPM(app, fs.URL, pm)
	if view.Available != 0 {
		t.Fatalf("Expected Available=0 after within-poll 2nd worker spawn, got %+v", view)
	}
	if canAcquireUpstreamSlotForAppWithPM(app, SlotPriorityBoost, fs.URL, pm) {
		t.Fatalf("Expected boost denied once within-poll growth consumed the sole free slot")
	}

	// Verify active dead-zone probe increments inFlightProbes and also reduces within-poll Available.
	fs.WorkersLock.Lock()
	fs.ActiveWorkers = []*Worker{w1}
	fs.WorkersLock.Unlock()
	app.addInFlightProbe(1)
	defer app.addInFlightProbe(-1)

	view = snapshotUpstreamCapacityForAppWithPM(app, fs.URL, pm)
	if view.Available != 0 {
		t.Fatalf("Expected Available=0 while an in-flight probe occupies the free slot, got %+v", view)
	}

	// Verify max(startedSincePoll, localGrowth) does NOT double-subtract when a new prehydration
	// both increments startedSincePoll AND spawns its worker.
	app.addInFlightProbe(-1)
	defer app.addInFlightProbe(1)
	pm.mu.Lock()
	pm.latestCapacity.TotalAvailableStreams = 2
	pm.latestCapacity.TargetAvailableStreams = 2
	pm.prehydrationsStartedSinceLastPoll = 1
	pm.mu.Unlock()
	fs.WorkersLock.Lock()
	fs.ActiveWorkers = []*Worker{w1, w2}
	fs.WorkersLock.Unlock()

	view = snapshotUpstreamCapacityForAppWithPM(app, fs.URL, pm)
	if view.Available != 1 {
		t.Fatalf("Expected Available=1 (2 - max(started=1, growth=1)), got %+v", view)
	}
}

func TestSlotArbiterPreemptionTrimsStalledP2AndExtraP4WorkersFirst(t *testing.T) {
	t.Cleanup(resetArbiterWarningStateForTest)
	resetArbiterWarningStateForTest()
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.MaxUpstreamWorkers = 3
		cfg.StarvationStallTimeout = 100 * time.Millisecond
		cfg.StorageBackend = "disk"
	})

	// 1. Tier 3: Live file with client at 10MB, stalled W1 at 12MB, healthy Scout W2 at 90MB.
	//    Preemption must trim stalled W1 even though healthy W2 is much further from the client!
	liveFS := app.NewFileCacheState("live_trim.mkv", "http://origin/live.mkv", "", "", "", "video/x-matroska", "", "", 200*1024*1024)
	liveFS.WriterActive = true
	liveFS.Clients["c1"] = make(chan struct{}, 1)
	liveFS.ClientOffsets["c1"] = 10 * 1024 * 1024

	w1Canceled := false
	w1Done := make(chan struct{})
	w1 := &Worker{
		id:                  1,
		currentOffset:       12 * 1024 * 1024,
		state:               workerStateRetrying,
		lastPayloadByteNano: time.Now().Add(-5 * time.Second).UnixNano(),
		done:                w1Done,
		cancel: func() {
			w1Canceled = true
			close(w1Done)
		},
	}
	w2Canceled := false
	w2Done := make(chan struct{})
	w2 := &Worker{
		id:                  2,
		currentOffset:       90 * 1024 * 1024,
		state:               workerStateDownloading,
		lastPayloadByteNano: time.Now().UnixNano(),
		done:                w2Done,
		cancel: func() {
			w2Canceled = true
			close(w2Done)
		},
	}
	liveFS.ActiveWorkers = []*Worker{w1, w2}

	app.Registry.Lock.Lock()
	app.Registry.Files[liveFS.Key] = liveFS
	app.Registry.Lock.Unlock()

	if !PreemptLowerPrioritySlotForApp(app, context.Background(), SlotPriorityLivePrimary, "other.mkv", "test tier 3") {
		t.Fatalf("Expected Tier 3 preemption to succeed")
	}
	if !w1Canceled || w2Canceled {
		t.Fatalf("Expected stalled/retrying W1 to be trimmed instead of healthy Scout W2 (w1Canceled=%v, w2Canceled=%v)", w1Canceled, w2Canceled)
	}

	// 2. Tier 1: P4 prehydration with 2 active workers trims extra worker down to 1 before yielding the file.
	preFS := app.NewFileCacheState("pre_trim.mkv", "http://origin/pre.mkv", "", "", "", "video/x-matroska", "", "", 200*1024*1024)
	preFS.WriterActive = true
	preFS.IsPrehydrating = true
	p1Canceled := false
	p1Done := make(chan struct{})
	p1 := &Worker{
		id:                  10,
		currentOffset:       5 * 1024 * 1024,
		state:               workerStateDownloading,
		lastPayloadByteNano: time.Now().UnixNano(),
		done:                p1Done,
		cancel: func() {
			p1Canceled = true
			close(p1Done)
		},
	}
	p2Canceled := false
	p2Done := make(chan struct{})
	p2 := &Worker{
		id:                  11,
		currentOffset:       50 * 1024 * 1024,
		state:               workerStateDownloading,
		lastPayloadByteNano: time.Now().UnixNano(),
		done:                p2Done,
		cancel: func() {
			p2Canceled = true
			close(p2Done)
		},
	}
	preFS.ActiveWorkers = []*Worker{p1, p2}
	app.Registry.Lock.Lock()
	app.Registry.Files[preFS.Key] = preFS
	app.Registry.Lock.Unlock()

	if !PreemptLowerPrioritySlotForApp(app, context.Background(), SlotPriorityLivePrimary, "other.mkv", "test tier 1 trim") {
		t.Fatalf("Expected Tier 1 extra-worker trim to succeed")
	}
	if !p2Canceled || p1Canceled || preFS.IsYielding {
		t.Fatalf("Expected Tier 1 to trim extra P4 worker p2 while leaving p1 running (p1Canceled=%v, p2Canceled=%v, yielding=%v)", p1Canceled, p2Canceled, preFS.IsYielding)
	}
}
