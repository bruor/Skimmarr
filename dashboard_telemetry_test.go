package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRollingSpeedWindow3Sec(t *testing.T) {
	state := &FileCacheState{WriterActive: true}

	// Tick 1: 36 MB burst
	if got := state.recordSpeedTickLocked(36_000_000); got != 36_000_000 {
		t.Fatalf("tick 1 speed = %d, want 36000000", got)
	}
	// Tick 2: 0 B/s TCP gap -> 36M / 2 = 18M (does not flicker to 0)
	if got := state.recordSpeedTickLocked(0); got != 18_000_000 {
		t.Fatalf("tick 2 speed = %d, want 18000000", got)
	}
	// Tick 3: 18 MB -> (36 + 0 + 18) / 3 = 18M
	if got := state.recordSpeedTickLocked(18_000_000); got != 18_000_000 {
		t.Fatalf("tick 3 speed = %d, want 18000000", got)
	}

	// Simulate full stall:
	// Prior ticks: [36M, 0, 18M], idx=0, count=3
	// stall1: overwrites idx 0 -> [0, 0, 18M] -> 6M
	if got := state.recordSpeedTickLocked(0); got != 6_000_000 {
		t.Fatalf("stall sec 1 speed = %d, want 6000000", got)
	}
	// stall2: overwrites idx 1 -> [0, 0, 18M] -> 6M
	if got := state.recordSpeedTickLocked(0); got != 6_000_000 {
		t.Fatalf("stall sec 2 speed = %d, want 6000000", got)
	}
	// stall3: overwrites idx 2 -> [0, 0, 0] -> exact 0
	if got := state.recordSpeedTickLocked(0); got != 0 {
		t.Fatalf("stall sec 3 speed = %d, want 0", got)
	}

	// Inactive writer immediately resets window to 0
	state.recordSpeedTickLocked(12_000_000)
	state.WriterActive = false
	if got := state.recordSpeedTickLocked(0); got != 0 {
		t.Fatalf("inactive writer speed = %d, want 0", got)
	}
}

func TestLiveBufferWindowAround(t *testing.T) {
	lb := NewLiveBuffer(16 * 1024 * 1024)
	lb.Put(newPooledChunk(0, bytes.Repeat([]byte{1}, 1000), 1))
	lb.Put(newPooledChunk(1000, bytes.Repeat([]byte{2}, 2000), 1))
	lb.Put(newPooledChunk(4000, bytes.Repeat([]byte{3}, 1500), 1))

	// Playhead inside second chunk at offset 1500:
	// lookback = [0,1000) (1000) + [1000,1500) (500) = 1500
	// ahead    = [1500,3000) (1500) + [4000,5500) (1500) = 3000
	back, ahead, total, capBytes := lb.WindowAround(1500)
	if back != 1500 || ahead != 3000 || total != 4500 || capBytes != 16*1024*1024 {
		t.Fatalf("WindowAround(1500) = (%d, %d, %d, %d), want (1500, 3000, 4500, %d)",
			back, ahead, total, capBytes, 16*1024*1024)
	}
}

func TestS3ReadBufferSnapshotForSession(t *testing.T) {
	mgr := newS3ReadBufferManager(S3Config{
		ReadBufferSize:        128 * 1024 * 1024,
		ReadAheadSize:         32 * 1024 * 1024,
		ReadBufferMaxBytes:    2 * 1024 * 1024 * 1024,
		ReadBufferMaxBytesSet: true,
	}, 2*time.Second)
	info := S3ReadClientInfo{
		ClientIP:  "10.0.0.5:41234",
		UserAgent: "Infuse/7.7",
		Username:  "alice",
	}
	bKey := makeS3ClientBucketKey("movie.mkv", info)
	buf := newS3SlidingBuffer(
		mgr,
		bKey,
		"movie.mkv",
		500*1024*1024,
		64*1024*1024,
		128*1024*1024,
		32*1024*1024,
		96*1024*1024,
		2*time.Second,
		10*1024*1024,
		0,
		false,
		false,
		false,
		func(ctx context.Context, off, length int64) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(nil)), nil
		},
	)

	sp1 := newS3BufSpan(4*1024*1024, 8*1024*1024)
	sp1.appendData(make([]byte, 8*1024*1024)) // [4MB, 12MB)
	sp2 := newS3BufSpan(10*1024*1024, 6*1024*1024)
	sp2.appendData(make([]byte, 6*1024*1024)) // [10MB, 16MB) — overlaps sp1 by 2MB

	buf.mu.Lock()
	buf.activeConns = 1
	buf.playhead = 10 * 1024 * 1024
	buf.spans = []*s3BufSpan{sp1, sp2}
	buf.mu.Unlock()

	mgr.mu.Lock()
	mgr.buckets[bKey] = []*s3SlidingBuffer{buf}
	mgr.mu.Unlock()

	snap, ok := mgr.SnapshotForSession("movie.mkv", "10.0.0.5:55555", "Infuse/7.7", "alice", 10*1024*1024)
	if !ok {
		t.Fatal("expected SnapshotForSession to find matching head")
	}
	// Merged span is [4MB, 16MB) around refPos 10MB -> 6MB lookback, 6MB ahead, 12MB total
	if snap.LookbackBytes != 6*1024*1024 || snap.AheadBytes != 6*1024*1024 || snap.BufferedBytes != 12*1024*1024 {
		t.Fatalf("unexpected merged snapshot bytes: %+v", snap)
	}
	if snap.LookbackCapBytes != 96*1024*1024 || snap.AheadCapBytes != 32*1024*1024 {
		t.Fatalf("unexpected cap bytes: %+v", snap)
	}
}

func TestVODMetadataCacheLookupAndBackoff(t *testing.T) {
	cType, id, key, ok := parseDispatcharrVODItem("http://dispatcharr:9191/proxy/vod/episode/ABC-123.mkv")
	if !ok || cType != "episode" || id != "abc-123" || key != "episode:abc-123" {
		t.Fatalf("parseDispatcharrVODItem failed: got (%q, %q, %q, %v)", cType, id, key, ok)
	}

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path != "/plugins/skimmarr/vod-metadata" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(vodMetadataResponse{
			Status: "ok",
			Items: map[string]VODMetadata{
				"movie:1111-2222": {
					Title:     "Dune: Part Two (2024)",
					MediaType: "movie",
					Year:      2024,
				},
			},
		})
	}))
	defer srv.Close()

	cache := NewVODMetadataCache()
	cache.baseURLOverride = srv.URL

	okFetch := cache.fetchBatch(srv.URL, []string{"movie:1111-2222", "episode:9999-0000"})
	if !okFetch {
		t.Fatal("expected fetchBatch to resolve movie:1111-2222")
	}

	meta, found := cache.Lookup("http://dispatcharr:9191/proxy/vod/movie/1111-2222")
	if !found || meta.Title != "Dune: Part Two (2024)" || meta.MediaType != "movie" {
		t.Fatalf("unexpected cached metadata: %+v, found=%v", meta, found)
	}

	// Missing UUID should be negative-cached (EnqueueMissing should not hit server again)
	prevHits := hits.Load()
	cache.EnqueueMissing([]string{
		"http://dispatcharr:9191/proxy/vod/movie/1111-2222",
		"http://dispatcharr:9191/proxy/vod/episode/9999-0000",
	})
	time.Sleep(30 * time.Millisecond)
	if hits.Load() != prevHits {
		t.Fatalf("expected cached & negative-cached items to skip HTTP, hits went %d -> %d", prevHits, hits.Load())
	}

	// 404 endpoint backoff test
	srv404 := httptest.NewServer(http.NotFoundHandler())
	defer srv404.Close()
	cache404 := NewVODMetadataCache()
	cache404.baseURLOverride = srv404.URL
	if cache404.fetchBatch(srv404.URL, []string{"movie:aaaa"}) {
		t.Fatal("expected 404 fetchBatch to return false")
	}
	if !time.Now().Before(cache404.endpointUnavailableUntil) {
		t.Fatal("expected 404 response to trigger endpointUnavailableUntil backoff")
	}
}

func TestDashboardSnapshotIncludesTelemetryFields(t *testing.T) {
	oldCfg := GlobalConfig
	oldReg := GlobalRegistry
	oldStorage := GlobalStorage
	oldMeta := GlobalVODMetadataCache
	oldPre := GlobalPrehydrationManager
	t.Cleanup(func() {
		GlobalConfig = oldCfg
		GlobalRegistry = oldReg
		GlobalStorage = oldStorage
		GlobalVODMetadataCache = oldMeta
		GlobalPrehydrationManager = oldPre
	})

	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		TmpDir:         tmpDir,
		CacheDir:       tmpDir,
		StorageBackend: "tmp",
	}
	GlobalStorage = NewTmpStorageBackend(tmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}

	cache := NewVODMetadataCache()
	cache.entries["movie:deadbeef-1234"] = VODMetadata{
		Title:     "Blade Runner 2049 (2017)",
		MediaType: "movie",
		Year:      2017,
	}
	GlobalVODMetadataCache = cache

	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		queue: []*PrehydrationTask{
			{TargetURL: "http://dp:9191/proxy/vod/episode/ep-queued-1"},
		},
	}
	GlobalPrehydrationManager = pm

	movieURL := "http://dp:9191/proxy/vod/movie/deadbeef-1234"
	key, ext := getCacheKeyAndExt(movieURL)
	fullKey := key + ext

	lb := NewLiveBuffer(8 * 1024 * 1024)
	lb.Put(newPooledChunk(0, bytes.Repeat([]byte{'a'}, 4096), 1))

	fs := &FileCacheState{
		Key:              fullKey,
		URL:              movieURL,
		TotalSize:        100000,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
		Clients:          map[string]chan struct{}{"c1": make(chan struct{}, 1)},
		Starving:         make(map[string]int64),
		StarvingSince:    make(map[string]time.Time),
		LiveBuffer:       lb,
		DiskMaterialized: true,
		TargetTier:       TierTmp,
		UpstreamStatus:   "Downloading",
	}
	fs.RangeSet.Add(0, 4096)
	GlobalRegistry.Files[fullKey] = fs

	GlobalRegistry.RegisterConnection("c1", &ClientConnection{
		ID:             "c1",
		Key:            fullKey,
		URL:            movieURL,
		RemoteAddr:     "10.0.0.9:1234",
		UserAgent:      "Infuse/7.7",
		Username:       "alice",
		Offset:         1024,
		TotalSize:      100000,
		ReadSource:     "ram",
		StarvingOffset: -1,
	})

	snap := collectDashboardSnapshot()
	if len(snap.ActiveFiles) != 1 || snap.ActiveFiles[0].Title != "Blade Runner 2049 (2017)" || snap.ActiveFiles[0].MediaType != "movie" {
		t.Fatalf("unexpected ActiveFiles metadata: %+v", snap.ActiveFiles)
	}
	if len(snap.ActiveSessions) != 1 {
		t.Fatalf("expected 1 active session, got %d", len(snap.ActiveSessions))
	}
	s := snap.ActiveSessions[0]
	if s.ReadSource != "ram" || s.BufferKind != "live_ram" || s.BufferLookbackBytes != 1024 || s.BufferAheadBytes != 3072 {
		t.Fatalf("unexpected session buffer/source fields: %+v", s)
	}
	if s.Title != "Blade Runner 2049 (2017)" || s.MediaType != "movie" {
		t.Fatalf("unexpected session title/type: %+v", s)
	}
	if len(snap.QueuedPrehydrationsList) != 1 || snap.QueuedPrehydrationsList[0].MediaType != "series" {
		t.Fatalf("unexpected queued prehydrations list: %+v", snap.QueuedPrehydrationsList)
	}
}

func TestS3ReadBufferSnapshotForSession_GenericUAAndUsernameMatching(t *testing.T) {
	mgr := newS3ReadBufferManager(S3Config{
		ReadBufferSize:        128 * 1024 * 1024,
		ReadAheadSize:         32 * 1024 * 1024,
		ReadBufferMaxBytes:    2 * 1024 * 1024 * 1024,
		ReadBufferMaxBytesSet: true,
	}, 2*time.Second)

	addHead := func(key, ip, ua, username string, playhead int64) {
		info := S3ReadClientInfo{
			ClientIP:  ip,
			UserAgent: ua,
			Username:  username,
		}
		bKey := makeS3ClientBucketKey(key, info)
		buf := newS3SlidingBuffer(
			mgr,
			bKey,
			key,
			500*1024*1024,
			64*1024*1024,
			128*1024*1024,
			32*1024*1024,
			96*1024*1024,
			2*time.Second,
			playhead,
			0,
			false,
			false,
			false,
			func(ctx context.Context, off, length int64) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(nil)), nil
			},
		)
		sp := newS3BufSpan(playhead-4*1024*1024, 8*1024*1024)
		sp.appendData(make([]byte, 8*1024*1024))
		buf.mu.Lock()
		buf.activeConns = 1
		buf.playhead = playhead
		buf.spans = []*s3BufSpan{sp}
		buf.mu.Unlock()

		mgr.mu.Lock()
		mgr.buckets[bKey] = append(mgr.buckets[bKey], buf)
		mgr.mu.Unlock()
	}

	// 1. Stored under Unknown, queried with Lavf/59.27.100 (and vice versa).
	addHead("movie.mkv", "172.31.0.12:41234", "Unknown", "emby2", 10*1024*1024)
	if snap, ok := mgr.SnapshotForSession("movie.mkv", "172.31.0.12:55555", "Lavf/59.27.100", "emby2", 10*1024*1024); !ok || snap.BufferedBytes != 8*1024*1024 {
		t.Fatalf("expected Unknown head to match Lavf query, got ok=%v snap=%+v", ok, snap)
	}

	addHead("movie2.mkv", "172.31.0.12:41235", "Lavf/59.27.100", "emby2", 10*1024*1024)
	if snap, ok := mgr.SnapshotForSession("movie2.mkv", "172.31.0.12:55556", "Unknown", "emby2", 10*1024*1024); !ok || snap.BufferedBytes != 8*1024*1024 {
		t.Fatalf("expected Lavf head to match Unknown query, got ok=%v snap=%+v", ok, snap)
	}

	// 2. Case-insensitive username and empty-username merge.
	addHead("case.mkv", "10.0.0.5:1111", "Unknown", "Emby2", 10*1024*1024)
	if snap, ok := mgr.SnapshotForSession("case.mkv", "10.0.0.5:2222", "Unknown", "emby2", 10*1024*1024); !ok || snap.BufferedBytes != 8*1024*1024 {
		t.Fatalf("expected case-insensitive username match, got ok=%v snap=%+v", ok, snap)
	}

	addHead("empty_user_head.mkv", "10.0.0.6:1111", "Unknown", "", 10*1024*1024)
	if snap, ok := mgr.SnapshotForSession("empty_user_head.mkv", "10.0.0.6:2222", "Lavf/59.27.100", "emby2", 10*1024*1024); !ok || snap.BufferedBytes != 8*1024*1024 {
		t.Fatalf("expected empty-username head to match named query, got ok=%v snap=%+v", ok, snap)
	}

	addHead("named_user_head.mkv", "10.0.0.7:1111", "Unknown", "emby2", 10*1024*1024)
	if snap, ok := mgr.SnapshotForSession("named_user_head.mkv", "10.0.0.7:2222", "Lavf/59.27.100", "", 10*1024*1024); !ok || snap.BufferedBytes != 8*1024*1024 {
		t.Fatalf("expected named-username head to match empty-username query, got ok=%v snap=%+v", ok, snap)
	}

	// 3. Strict isolation across distinct non-empty usernames and distinct non-generic UAs.
	addHead("shared.mkv", "10.0.0.1:1000", "Unknown", "userA", 10*1024*1024)
	if snap, ok := mgr.SnapshotForSession("shared.mkv", "10.0.0.1:2000", "Lavf/59.27.100", "userB", 10*1024*1024); ok {
		t.Fatalf("expected distinct non-empty usernames not to cross-match, got %+v", snap)
	}

	addHead("nongeneric.mkv", "10.0.0.2:1000", "Infuse/7.7", "", 10*1024*1024)
	if snap, ok := mgr.SnapshotForSession("nongeneric.mkv", "10.0.0.2:2000", "VLC/3.0.20", "", 10*1024*1024); ok {
		t.Fatalf("expected distinct non-generic UAs not to cross-match, got %+v", snap)
	}
}

func TestDashboardSnapshot_ProbeLavfToUnknownPlaybackSession(t *testing.T) {
	oldCfg := GlobalConfig
	oldReg := GlobalRegistry
	oldStorage := GlobalStorage
	oldMeta := GlobalVODMetadataCache
	oldPre := GlobalPrehydrationManager
	t.Cleanup(func() {
		GlobalConfig = oldCfg
		GlobalRegistry = oldReg
		GlobalStorage = oldStorage
		GlobalVODMetadataCache = oldMeta
		GlobalPrehydrationManager = oldPre
	})
	setupIsolatedGraceTelemetry(t, "")

	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		TmpDir:         tmpDir,
		CacheDir:       tmpDir,
		StorageBackend: "s3",
	}
	_, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
		cfg.ReadBufferSize = 128 * 1024 * 1024
		cfg.ReadAheadSize = 32 * 1024 * 1024
	})
	GlobalStorage = backend
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	GlobalVODMetadataCache = nil
	GlobalPrehydrationManager = nil

	movieURL := "http://dp:9191/proxy/vod/episode/emby-s3-1"
	key, ext := getCacheKeyAndExt(movieURL)
	fullKey := key + ext
	totalSize := int64(100 * 1024 * 1024)

	// Active S3 buffer registered under Unknown (playback connection's UA).
	info := S3ReadClientInfo{
		ClientIP:  "172.31.0.12",
		UserAgent: "Unknown",
		Username:  "emby2",
	}
	bKey := makeS3ClientBucketKey(fullKey, info)
	buf := newS3SlidingBuffer(
		backend.readBuffers,
		bKey,
		fullKey,
		totalSize,
		64*1024*1024,
		128*1024*1024,
		32*1024*1024,
		96*1024*1024,
		2*time.Second,
		10*1024*1024,
		0,
		false,
		false,
		false,
		func(ctx context.Context, off, length int64) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(nil)), nil
		},
	)
	sp := newS3BufSpan(6*1024*1024, 8*1024*1024)
	sp.appendData(make([]byte, 8*1024*1024))
	buf.mu.Lock()
	buf.activeConns = 1
	buf.playhead = 10 * 1024 * 1024
	buf.spans = []*s3BufSpan{sp}
	buf.mu.Unlock()
	backend.readBuffers.mu.Lock()
	backend.readBuffers.buckets[bKey] = []*s3SlidingBuffer{buf}
	backend.readBuffers.mu.Unlock()

	// 1. Lavf probe opens first as PendingProbe, then Unknown playback merges and graduates.
	GlobalRegistry.RegisterConnection("probe-1", &ClientConnection{
		ID:           "probe-1",
		Key:          fullKey,
		URL:          movieURL,
		RemoteAddr:   "172.31.0.12:1001",
		UserAgent:    "Lavf/59.27.100",
		Username:     "emby2",
		Offset:       0,
		TotalSize:    totalSize,
		StartTime:    time.Now().Unix(),
		CacheSource:  "s3",
		ReadSource:   "s3",
		PendingProbe: true,
	})
	GlobalRegistry.RegisterConnection("play-1", &ClientConnection{
		ID:           "play-1",
		Key:          fullKey,
		URL:          movieURL,
		RemoteAddr:   "172.31.0.12:1002",
		UserAgent:    "Unknown",
		Username:     "emby2",
		Offset:       10 * 1024 * 1024,
		TotalSize:    totalSize,
		StartTime:    time.Now().Unix(),
		CacheSource:  "s3",
		ReadSource:   "s3",
		PendingProbe: true,
	})
	GlobalRegistry.UnregisterConnectionWithProbe("probe-1", true)
	GlobalRegistry.UpdateConnectionOffset("play-1", 10*1024*1024)
	GlobalRegistry.MarkConnectionGraduated("play-1")

	sessions := GlobalRegistry.GetActiveSessions()
	if len(sessions) != 1 {
		t.Fatalf("expected 1 active session, got %d", len(sessions))
	}
	if sessions[0].UserAgent != "Unknown" {
		t.Fatalf("expected graduated session UserAgent to update to Unknown, got %q", sessions[0].UserAgent)
	}

	snap := collectDashboardSnapshot()
	if len(snap.ActiveSessions) != 1 {
		t.Fatalf("expected 1 dashboard session, got %d", len(snap.ActiveSessions))
	}
	ds := snap.ActiveSessions[0]
	if ds.BufferKind != "s3_ram" || ds.BufferBytes != 8*1024*1024 {
		t.Fatalf("expected s3_ram buffer with 8MB buffered, got kind=%q bytes=%d", ds.BufferKind, ds.BufferBytes)
	}

	// 2. An already-active Lavf session does NOT lose its UA when a second Unknown connection
	// briefly attaches (< 2s) and then splits off in GetActiveSessions().
	otherKey := "other_split.mkv"
	GlobalRegistry.RegisterConnection("orig-lavf", &ClientConnection{
		ID:          "orig-lavf",
		Key:         otherKey,
		URL:         "http://dp:9191/proxy/vod/episode/emby-s3-2",
		RemoteAddr:  "172.31.0.20:2001",
		UserAgent:   "Lavf/59.27.100",
		Username:    "emby2",
		Offset:      10 * 1024 * 1024,
		TotalSize:   totalSize,
		StartTime:   time.Now().Unix(),
		InCache:     true,
		CacheSource: "s3",
		ReadSource:  "s3",
	})
	GlobalRegistry.RegisterConnection("second-unknown", &ClientConnection{
		ID:          "second-unknown",
		Key:         otherKey,
		URL:         "http://dp:9191/proxy/vod/episode/emby-s3-2",
		RemoteAddr:  "172.31.0.20:2002",
		UserAgent:   "Unknown",
		Username:    "emby2",
		Offset:      12 * 1024 * 1024,
		TotalSize:   totalSize,
		StartTime:   time.Now().Unix(),
		InCache:     true,
		CacheSource: "s3",
		ReadSource:  "s3",
	})

	// While briefly attached (<2s), orig-lavf stays the oldest non-probe connection.
	GlobalRegistry.Lock.RLock()
	origSess := GlobalRegistry.Sessions["orig-lavf"]
	var uaWhileAttached string
	if origSess != nil {
		uaWhileAttached = origSess.UserAgent
	}
	GlobalRegistry.Lock.RUnlock()
	if uaWhileAttached != "Lavf/59.27.100" {
		t.Fatalf("expected active Lavf session to retain UA while second conn briefly attached, got %q", uaWhileAttached)
	}

	// Backdate both connections (keeping orig-lavf oldest) so second-unknown exceeds the 2s split window.
	GlobalRegistry.Lock.Lock()
	if origSess != nil {
		if origSess.Conns["orig-lavf"] != nil {
			origSess.Conns["orig-lavf"].Opened = time.Now().Add(-5 * time.Second)
		}
		if origSess.Conns["second-unknown"] != nil {
			origSess.Conns["second-unknown"].Opened = time.Now().Add(-3 * time.Second)
		}
	}
	GlobalRegistry.Lock.Unlock()

	splitSessions := GlobalRegistry.GetActiveSessions()
	uaByID := make(map[string]string)
	for _, s := range splitSessions {
		uaByID[s.ID] = s.UserAgent
	}
	if uaByID["orig-lavf"] != "Lavf/59.27.100" || uaByID["second-unknown"] != "Unknown" {
		t.Fatalf("expected split sessions to preserve Lavf and Unknown UAs respectively, got %+v", uaByID)
	}
}

func TestDashboardSnapshotStorageTopologyFields(t *testing.T) {
	oldCfg := GlobalConfig
	oldReg := GlobalRegistry
	oldStorage := GlobalStorage
	oldCacheIdx := GlobalCacheIndex
	oldS3Idx := GlobalS3Index
	oldMeta := GlobalVODMetadataCache
	oldPre := GlobalPrehydrationManager
	oldTopo := GetStorageTopology()
	t.Cleanup(func() {
		GlobalConfig = oldCfg
		GlobalRegistry = oldReg
		GlobalStorage = oldStorage
		GlobalCacheIndex = oldCacheIdx
		GlobalS3Index = oldS3Idx
		GlobalVODMetadataCache = oldMeta
		GlobalPrehydrationManager = oldPre
		SetStorageTopology(oldTopo)
	})

	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	GlobalStorage = nil
	GlobalCacheIndex = nil
	GlobalS3Index = nil
	GlobalVODMetadataCache = nil
	GlobalPrehydrationManager = nil

	// 1. Hybrid + SameFilesystem=true with local ext4 FS -> shared local DISK bar
	GlobalConfig = &Config{
		StorageBackend: "hybrid",
		TmpDir:         "/var/cache/skimmarr/tmp",
		CacheDir:       "/var/cache/skimmarr/files",
	}
	SetStorageTopology(&StorageTopology{
		TmpDir:         "/var/cache/skimmarr/tmp",
		CacheDir:       "/var/cache/skimmarr/files",
		UsesCacheDir:   true,
		SameFilesystem: true,
		TmpFSType:      "ext4",
		CacheFSType:    "ext4",
	})
	snap1 := collectDashboardSnapshot()
	if !snap1.Storage.SameFilesystem || snap1.Storage.CacheIsRemote || snap1.Storage.CacheFSType != "ext4" || snap1.Storage.TmpFSType != "ext4" {
		t.Fatalf("case 1 (hybrid local shared): unexpected storage topology fields %+v", snap1.Storage)
	}

	// 2. Hybrid + SameFilesystem=false with remote nfs4 cache + tmpfs tmp -> separate NAS + TMP rows
	SetStorageTopology(&StorageTopology{
		TmpDir:         "/tmp/skimmarr",
		CacheDir:       "/mnt/nas/cache",
		UsesCacheDir:   true,
		SameFilesystem: false,
		TmpFSType:      "tmpfs",
		CacheFSType:    "nfs4",
	})
	GlobalConfig = &Config{
		StorageBackend: "hybrid",
		TmpDir:         "/tmp/skimmarr",
		CacheDir:       "/mnt/nas/cache",
	}
	snap2 := collectDashboardSnapshot()
	if snap2.Storage.SameFilesystem || !snap2.Storage.CacheIsRemote || snap2.Storage.CacheFSType != "nfs4" || snap2.Storage.TmpFSType != "tmpfs" {
		t.Fatalf("case 2 (hybrid nfs4 separate): unexpected storage topology fields %+v", snap2.Storage)
	}

	// 3. Disk-only + SameFilesystem=false with remote cifs cache -> CacheIsRemote=true
	GlobalConfig = &Config{
		StorageBackend: "disk",
		TmpDir:         "/tmp/skimmarr",
		CacheDir:       "/mnt/smb/cache",
	}
	SetStorageTopology(&StorageTopology{
		TmpDir:         "/tmp/skimmarr",
		CacheDir:       "/mnt/smb/cache",
		UsesCacheDir:   true,
		SameFilesystem: false,
		TmpFSType:      "ext4",
		CacheFSType:    "cifs",
	})
	snap3 := collectDashboardSnapshot()
	if snap3.Storage.SameFilesystem || !snap3.Storage.CacheIsRemote || snap3.Storage.CacheFSType != "cifs" || snap3.Storage.TmpFSType != "ext4" {
		t.Fatalf("case 3 (disk cifs separate): unexpected storage topology fields %+v", snap3.Storage)
	}

	// 4. S3-only (cache_enabled=false): force SameFilesystem=false, CacheIsRemote=false, CacheFSType=""
	GlobalConfig = &Config{
		StorageBackend: "s3",
		TmpDir:         "/tmp/skimmarr",
		CacheDir:       "/mnt/nas/cache",
	}
	SetStorageTopology(&StorageTopology{
		TmpDir:         "/tmp/skimmarr",
		CacheDir:       "/mnt/nas/cache",
		UsesCacheDir:   true,
		SameFilesystem: true,
		TmpFSType:      "tmpfs",
		CacheFSType:    "nfs4",
	})
	snap4 := collectDashboardSnapshot()
	if snap4.Storage.CacheEnabled || snap4.Storage.SameFilesystem || snap4.Storage.CacheIsRemote || snap4.Storage.CacheFSType != "" || snap4.Storage.TmpFSType != "tmpfs" {
		t.Fatalf("case 4 (s3-only): unexpected storage topology fields %+v", snap4.Storage)
	}
}
