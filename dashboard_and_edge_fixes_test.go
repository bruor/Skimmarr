package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLogBrokerSharedSSEBroadcasterBuildsOncePerTickForMultipleClients(t *testing.T) {
	lb := NewLogBroker(io.Discard, "", 0, 16)
	defer lb.Stop()

	var buildCount atomic.Int64
	lb.lock.Lock()
	lb.stateActiveInterval = 25 * time.Millisecond
	lb.stateIdleInterval = 25 * time.Millisecond
	lb.statePayloadBuilder = func() ([]byte, error) {
		buildCount.Add(1)
		return []byte(`{"ok":true}`), nil
	}
	lb.lock.Unlock()

	const numClients = 5
	clients := make([]chan SSEEvent, numClients)
	received := make([]int, numClients)
	for i := range clients {
		clients[i] = make(chan SSEEvent, 32)
		lb.Register(clients[i])
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		minRecv := -1
		for i, ch := range clients {
			for {
				select {
				case evt := <-ch:
					if evt.Type == "state" {
						received[i]++
					}
				default:
					goto nextClient
				}
			}
		nextClient:
			if minRecv == -1 || received[i] < minRecv {
				minRecv = received[i]
			}
		}
		if minRecv >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	minRecv := received[0]
	maxRecv := received[0]
	for _, c := range received[1:] {
		if c < minRecv {
			minRecv = c
		}
		if c > maxRecv {
			maxRecv = c
		}
	}
	if minRecv < 2 {
		t.Fatalf("expected all %d SSE clients to receive >=2 state events, got %v", numClients, received)
	}

	builds := buildCount.Load()
	if builds > int64(maxRecv+2) {
		t.Fatalf("expected shared broadcaster to build once per tick (<=%d), got builds=%d received=%v", maxRecv+2, builds, received)
	}
	if builds >= int64(numClients*minRecv) {
		t.Fatalf("expected builds (%d) << numClients*minRecv (%d)", builds, numClients*minRecv)
	}

	for _, ch := range clients {
		lb.Unregister(ch)
	}
	// Let any in-flight broadcast drain, then verify the broadcaster stays parked with 0 listeners.
	time.Sleep(15 * time.Millisecond)
	afterUnreg := buildCount.Load()
	time.Sleep(80 * time.Millisecond)
	if got := buildCount.Load(); got != afterUnreg {
		t.Fatalf("expected broadcaster to park with 0 listeners (builds=%d), grew to %d", afterUnreg, got)
	}
}

func TestCollectDashboardSnapshotDoesNotMutateRecentConnections(t *testing.T) {
	origReg := GlobalRegistry
	origConfig := GlobalConfig
	origBroker := GlobalLogBroker
	origPM := GlobalPrehydrationManager
	defer func() {
		GlobalRegistry = origReg
		GlobalConfig = origConfig
		GlobalLogBroker = origBroker
		GlobalPrehydrationManager = origPM
	}()

	GlobalConfig = &Config{StorageBackend: "disk"}
	GlobalLogBroker = nil
	GlobalPrehydrationManager = nil
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	GlobalRegistry = reg

	now := time.Now()
	state := &FileCacheState{
		Key:              "readonly_recent_conns.mkv",
		URL:              "http://origin.example/readonly_recent_conns.mkv",
		TotalSize:        1000,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
		DiskMaterialized: true,
		UpstreamStatus:   "Downloading",
		RecentConnections: map[string]*ConnectionInfo{
			"active": {ID: "active", Opened: now.Add(-10 * time.Second)},
			"recent": {ID: "recent", Opened: now.Add(-20 * time.Second), Closed: now.Add(-5 * time.Second)},
			"old":    {ID: "old", Opened: now.Add(-3 * time.Minute), Closed: now.Add(-2 * time.Minute)},
		},
	}
	reg.Files[state.Key] = state

	snap := collectDashboardSnapshot()
	if len(state.RecentConnections) != 3 || state.RecentConnections["old"] == nil {
		t.Fatalf("expected collectDashboardSnapshot not to mutate RecentConnections, got %+v", state.RecentConnections)
	}
	if len(snap.ActiveFiles) != 1 {
		t.Fatalf("expected 1 active file in dashboard snapshot, got %d", len(snap.ActiveFiles))
	}
	if snap.ActiveFiles[0].ConnectionsLast30s != 2 {
		t.Fatalf("expected ConnectionsLast30s=2 (1 active + 1 closed within 30s), got %d", snap.ActiveFiles[0].ConnectionsLast30s)
	}
	if snap.ActiveFiles[0].ActiveWorkers != 1 {
		t.Fatalf("expected ActiveWorkers=1, got %d", snap.ActiveFiles[0].ActiveWorkers)
	}

	// Verify write-site pruning bounds RecentConnections when >32 old closed entries accumulate,
	// while retaining active connections and the single most-recently-closed connection.
	bounded := &FileCacheState{
		Key:               "bounded_recent_conns.mkv",
		RecentConnections: make(map[string]*ConnectionInfo),
	}
	bounded.RecentConnections["still-active"] = &ConnectionInfo{
		ID:     "still-active",
		Opened: now.Add(-10 * time.Minute),
	}
	for i := 0; i < 39; i++ {
		id := fmt.Sprintf("old-%02d", i)
		bounded.RecentConnections[id] = &ConnectionInfo{
			ID:     id,
			Opened: now.Add(-15 * time.Minute),
			Closed: now.Add(-10*time.Minute + time.Duration(i)*time.Second),
		}
	}
	bounded.RecentConnections["newest-closed"] = &ConnectionInfo{
		ID:     "newest-closed",
		Opened: now.Add(-7 * time.Minute),
		Closed: now.Add(-5*time.Minute - time.Second),
	}

	bounded.RecordConnStart("trigger-active")
	if len(bounded.RecentConnections) != 3 {
		t.Fatalf("expected pruning to keep 2 active + 1 newest-closed (3 total), got %d", len(bounded.RecentConnections))
	}
	for _, keepID := range []string{"still-active", "trigger-active", "newest-closed"} {
		if bounded.RecentConnections[keepID] == nil {
			t.Fatalf("expected %q to be retained after pruning", keepID)
		}
	}

	bounded.RecordConnEnd("trigger-active")
	if bounded.RecentConnections["trigger-active"] == nil || bounded.RecentConnections["trigger-active"].Closed.IsZero() {
		t.Fatalf("expected trigger-active to remain recorded as closed after RecordConnEnd")
	}
}

func TestGetCacheKeyAndExtAvoidsAuxiliaryExtensions(t *testing.T) {
	cases := []struct {
		rawURL  string
		wantExt string
	}{
		{"http://example.com/item.json", ".mkv"},
		{"http://example.com/item.JSON?token=abc", ".mkv"},
		{"http://example.com/item.part", ".mkv"},
		{"http://example.com/item.PART#frag", ".mkv"},
		{"http://example.com/item.staging", ".mkv"},
		{"http://example.com/item.tmp?foo=bar", ".mkv"},
		{"http://[::1/foo.part?a=1", ".mkv"},
		{"http://[::1/foo.json#b", ".mkv"},
		{"http://example.com/movie.mp4?sig=1", ".mp4"},
		{"http://example.com/movie.mkv", ".mkv"},
		{"http://example.com/stream.ts", ".ts"},
		{"http://example.com/noext", ".mkv"},
	}

	for _, tc := range cases {
		key, ext := getCacheKeyAndExt(tc.rawURL)
		if key == "" {
			t.Fatalf("getCacheKeyAndExt(%q) returned empty key", tc.rawURL)
		}
		if ext != tc.wantExt {
			t.Errorf("getCacheKeyAndExt(%q) ext=%q, want %q", tc.rawURL, ext, tc.wantExt)
		}
		if isAuxiliaryCacheFile(key + ext) {
			t.Errorf("getCacheKeyAndExt(%q) produced auxiliary filename %q", tc.rawURL, key+ext)
		}
	}
}

func TestFormatS3CopySourceAndRecomposeWithSpecialCharacters(t *testing.T) {
	got := formatS3CopySource("my bucket", "chunks/movie #1 (2025) 100% + a?b/résumé.mkv")
	want := "my%20bucket/chunks/movie%20%231%20%282025%29%20100%25%20+%20a%3Fb/r%C3%A9sum%C3%A9.mkv"
	if got != want {
		t.Fatalf("formatS3CopySource mismatch:\n got: %q\nwant: %q", got, want)
	}
	if !strings.Contains(got, "/chunks/") || strings.Contains(got, "%2F") {
		t.Fatalf("expected slash path separators to be preserved, got %q", got)
	}

	mockS3 := NewMockS3Server("special-bucket")
	defer mockS3.Close()

	backend, err := NewS3StorageBackend(S3Config{
		Endpoint:     mockS3.URL(),
		Bucket:       "special-bucket",
		Region:       "us-east-1",
		AccessKey:    "test",
		SecretKey:    "test",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend failed: %v", err)
	}

	key := "movie #1 (2025) 100%.mkv"
	part0 := bytes.Repeat([]byte("A"), 1024)
	part1 := bytes.Repeat([]byte("B"), 512)
	wantBytes := append(append([]byte(nil), part0...), part1...)

	ctx := context.Background()
	if err := backend.UploadChunk(ctx, key, 0, bytes.NewReader(part0), int64(len(part0))); err != nil {
		t.Fatalf("UploadChunk 0 failed: %v", err)
	}
	if err := backend.UploadChunk(ctx, key, 1, bytes.NewReader(part1), int64(len(part1))); err != nil {
		t.Fatalf("UploadChunk 1 failed: %v", err)
	}

	meta := FileMeta{
		URL:       "http://origin.example/" + key,
		TotalSize: int64(len(wantBytes)),
		Completed: true,
	}
	if err := backend.Recompose(ctx, key, 2, meta); err != nil {
		t.Fatalf("Recompose failed for key %q: %v", key, err)
	}

	rc, err := backend.Open(ctx, key)
	if err != nil {
		t.Fatalf("Open recomposed object failed: %v", err)
	}
	defer func() { _ = rc.Close() }()

	gotBytes, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll recomposed object failed: %v", err)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("recomposed object bytes mismatch: got %d bytes, want %d bytes", len(gotBytes), len(wantBytes))
	}
}

func TestStarvationDisplayGraceSuppressesHealthyLiveEdgeAndFlagsTrueStalls(t *testing.T) {
	origReg := GlobalRegistry
	origConfig := GlobalConfig
	defer func() {
		GlobalRegistry = origReg
		GlobalConfig = origConfig
	}()

	GlobalConfig = &Config{StorageBackend: "disk"}
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	GlobalRegistry = reg

	now := time.Now()
	const key = "starve_grace.mkv"
	state := &FileCacheState{
		Key:              key,
		URL:              "http://origin.example/" + key,
		TotalSize:        100000,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
		DiskMaterialized: true,
		UpstreamStatus:   "Downloading",
		Starving:         map[string]int64{"c1": 50000},
		StarvingSince:    map[string]time.Time{"c1": now.Add(-100 * time.Millisecond)},
	}
	reg.Files[key] = state
	reg.Connections["c1"] = &ClientConnection{
		ID:             "c1",
		Key:            key,
		Offset:         50000,
		StarvingOffset: -1,
	}
	reg.Sessions["s1"] = &ClientSession{
		ID:             "s1",
		Key:            key,
		Offset:         50000,
		MaxOffset:      50000,
		ActiveConns:    1,
		StarvingOffset: -1,
		LastActive:     now,
		Conns:          map[string]*SessionConnInfo{"c1": {Opened: now}},
	}
	reg.UpdateConnectionStarvation("c1", 50000)

	// 1. Brief wait (100ms) on healthy upstream: internal state retains client, UI/API stay healthy.
	sessions := reg.GetActiveSessions()
	if len(sessions) != 1 || sessions[0].StarvingOffset != -1 {
		t.Fatalf("expected brief wait on healthy upstream to suppress external StarvingOffset, got %+v", sessions)
	}
	snap := collectDashboardSnapshot()
	if len(snap.ActiveFiles) != 1 || len(snap.ActiveFiles[0].StarvingQueue) != 0 || len(snap.ActiveFiles[0].StarvingList) != 0 {
		t.Fatalf("expected empty dashboard starvation lists during grace window, got %+v", snap.ActiveFiles)
	}
	if len(snap.ActiveFiles[0].ClientPositions) != 1 || snap.ActiveFiles[0].ClientPositions[0].IsStarving {
		t.Fatalf("expected ClientPositions[0].IsStarving=false during grace window, got %+v", snap.ActiveFiles[0].ClientPositions)
	}
	if _, ok := state.Starving["c1"]; !ok {
		t.Fatalf("expected internal FileCacheState.Starving to remain immediate")
	}

	// 2. Continuous wait >= 2s on healthy upstream: flags STARVING.
	state.Lock.Lock()
	state.StarvingSince["c1"] = now.Add(-2500 * time.Millisecond)
	state.Lock.Unlock()
	reg.Lock.Lock()
	reg.Sessions["s1"].StarvingSince = now.Add(-2500 * time.Millisecond)
	reg.Lock.Unlock()

	sessions = reg.GetActiveSessions()
	if len(sessions) != 1 || sessions[0].StarvingOffset != 50000 {
		t.Fatalf("expected >=2s wait to surface StarvingOffset=50000, got %+v", sessions)
	}
	snap = collectDashboardSnapshot()
	if len(snap.ActiveFiles[0].StarvingQueue) != 1 || !snap.ActiveFiles[0].ClientPositions[0].IsStarving {
		t.Fatalf("expected dashboard to report STARVING after >=2s wait, got %+v", snap.ActiveFiles[0])
	}

	// 3. Fresh wait (50ms) on already-stalled upstream (ZeroSpeedSec >= 3): flags STARVING immediately.
	state.Lock.Lock()
	state.StarvingSince["c1"] = now.Add(-50 * time.Millisecond)
	state.ZeroSpeedSec = 3
	state.upstreamStalled.Store(true)
	state.Lock.Unlock()
	reg.Lock.Lock()
	reg.Sessions["s1"].StarvingSince = now.Add(-50 * time.Millisecond)
	reg.Lock.Unlock()

	sessions = reg.GetActiveSessions()
	if len(sessions) != 1 || sessions[0].StarvingOffset != 50000 {
		t.Fatalf("expected stalled upstream to flag StarvingOffset=50000 immediately, got %+v", sessions)
	}
	snap = collectDashboardSnapshot()
	if len(snap.ActiveFiles[0].StarvingQueue) != 1 || !snap.ActiveFiles[0].ClientPositions[0].IsStarving {
		t.Fatalf("expected dashboard to report STARVING when ZeroSpeedSec>=3, got %+v", snap.ActiveFiles[0])
	}

	// 4. Legacy synthetic fixture (StarvingOffset set, StarvingSince zero): remains STARVING.
	state.Lock.Lock()
	state.ZeroSpeedSec = 0
	state.upstreamStalled.Store(false)
	delete(state.StarvingSince, "c1")
	state.Lock.Unlock()
	reg.Lock.Lock()
	reg.Sessions["s1"].StarvingSince = time.Time{}
	reg.Lock.Unlock()

	sessions = reg.GetActiveSessions()
	if len(sessions) != 1 || sessions[0].StarvingOffset != 50000 {
		t.Fatalf("expected zero StarvingSince legacy fixture to remain STARVING, got %+v", sessions)
	}
	snap = collectDashboardSnapshot()
	if len(snap.ActiveFiles[0].StarvingQueue) != 1 || !snap.ActiveFiles[0].ClientPositions[0].IsStarving {
		t.Fatalf("expected dashboard to report STARVING for zero StarvingSince legacy fixture, got %+v", snap.ActiveFiles[0])
	}
}

func TestEmbeddedDashboardAssetsServed(t *testing.T) {
	mux := newServerMux()

	cases := []struct {
		path        string
		wantCode    int
		wantTypeSub string
		nonEmpty    bool
	}{
		{path: "/", wantCode: http.StatusOK, wantTypeSub: "text/html", nonEmpty: true},
		{path: "/assets/dashboard.css", wantCode: http.StatusOK, wantTypeSub: "text/css", nonEmpty: true},
		{path: "/assets/format.js", wantCode: http.StatusOK, wantTypeSub: "javascript", nonEmpty: true},
		{path: "/assets/streams.js", wantCode: http.StatusOK, wantTypeSub: "javascript", nonEmpty: true},
		{path: "/assets/modals.js", wantCode: http.StatusOK, wantTypeSub: "javascript", nonEmpty: true},
		{path: "/assets/app.js", wantCode: http.StatusOK, wantTypeSub: "javascript", nonEmpty: true},
		{path: "/assets/nonexistent.js", wantCode: http.StatusNotFound},
		{path: "/unknown", wantCode: http.StatusNotFound},
	}

	for _, tc := range cases {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		mux.ServeHTTP(rec, req)
		if rec.Code != tc.wantCode {
			t.Fatalf("%s: expected status %d, got %d", tc.path, tc.wantCode, rec.Code)
		}
		if tc.wantTypeSub != "" {
			ct := strings.ToLower(rec.Header().Get("Content-Type"))
			if !strings.Contains(ct, tc.wantTypeSub) {
				t.Fatalf("%s: expected Content-Type containing %q, got %q", tc.path, tc.wantTypeSub, ct)
			}
		}
		if tc.nonEmpty && rec.Body.Len() == 0 {
			t.Fatalf("%s: expected non-empty response body", tc.path)
		}
	}
}

func TestDashboardAddWorkerParityAndWorkerCount(t *testing.T) {
	oldReg := GlobalRegistry
	oldCfg := GlobalConfig
	oldPM := GlobalPrehydrationManager
	defer func() {
		GlobalRegistry = oldReg
		GlobalConfig = oldCfg
		GlobalPrehydrationManager = oldPM
	}()

	GlobalConfig = &Config{
		MaxUpstreamWorkers: 2,
		StorageBackend:     "disk",
	}
	GlobalPrehydrationManager = nil
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	GlobalRegistry = reg

	key := "add_worker_parity.mkv"
	totalSize := int64(10 * 1024 * 1024)
	state := NewFileCacheState(key, "http://origin.example/video.mkv", "", "", "", "video/x-matroska", "", "", totalSize)
	state.RangeSet.Add(0, 1*1024*1024)
	state.DiskMaterialized = true
	state.WriterActive = true
	state.UpstreamStatus = "Downloading"
	// Worker goroutine is still connecting/paused (no RecentConnections entry yet).
	w1 := &Worker{id: 1, currentOffset: 1 * 1024 * 1024, state: workerStateBudgetWait, done: make(chan struct{})}
	state.ActiveWorkers = []*Worker{w1}
	// Live-edge starving right at Worker 1's cursor (NOT a skip!).
	state.Starving["live-edge"] = 1*1024*1024 + 64*1024
	state.StarvingSince["live-edge"] = time.Now()
	reg.Files[key] = state

	snap := collectDashboardSnapshot()
	if len(snap.ActiveFiles) != 1 {
		t.Fatalf("expected 1 active file, got %d", len(snap.ActiveFiles))
	}
	f := snap.ActiveFiles[0]
	if f.ActiveWorkers != 1 {
		t.Fatalf("expected ActiveWorkers=1 from live worker goroutine even with 0 RecentConnections, got %d", f.ActiveWorkers)
	}
	if len(f.Workers) != 1 || f.Workers[0].Status != "paused" {
		t.Fatalf("expected worker status 'paused', got %+v", f.Workers)
	}
	if !f.CanAddWorker || f.AddWorkerBlockReason != "" {
		t.Fatalf("expected CanAddWorker=true during live-edge wait, got canAdd=%v reason=%q", f.CanAddWorker, f.AddWorkerBlockReason)
	}

	// Genuine distant skip (8MB away from Worker 1) must disable CanAddWorker with exact block reason.
	state.Lock.Lock()
	state.Starving["skip-client"] = 9 * 1024 * 1024
	state.Lock.Unlock()
	snap = collectDashboardSnapshot()
	f = snap.ActiveFiles[0]
	if f.CanAddWorker || f.AddWorkerBlockReason != "Cannot manually add worker while a player skip event is active" {
		t.Fatalf("expected CanAddWorker=false with skip reason, got canAdd=%v reason=%q", f.CanAddWorker, f.AddWorkerBlockReason)
	}

	// Once skip clears and max workers (2/2) are active, CanAddWorker must be false with worker-limit reason.
	state.Lock.Lock()
	delete(state.Starving, "skip-client")
	state.Lock.Unlock()
	state.WorkersLock.Lock()
	state.ActiveWorkers = append(state.ActiveWorkers, &Worker{id: 2, currentOffset: 5 * 1024 * 1024, state: workerStateConnecting, done: make(chan struct{})})
	state.WorkersLock.Unlock()
	snap = collectDashboardSnapshot()
	f = snap.ActiveFiles[0]
	if f.ActiveWorkers != 2 || f.CanAddWorker || !strings.Contains(f.AddWorkerBlockReason, "Maximum upstream workers already active (2/2)") {
		t.Fatalf("expected 2/2 workers to block CanAddWorker, got active=%d canAdd=%v reason=%q", f.ActiveWorkers, f.CanAddWorker, f.AddWorkerBlockReason)
	}
}
