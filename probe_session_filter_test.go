package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func setupProbeSessionTestEnv(t *testing.T, configure ...func(*Config)) *App {
	t.Helper()
	return newBareTestApp(t, append([]func(*Config){func(cfg *Config) {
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

func TestProbeSessionSuppression_UnmaterializedAndTailProbe(t *testing.T) {
	app := setupProbeSessionTestEnv(t)

	// 1. In-flight unmaterialized head probe (< 5MB) must NOT appear in ActiveSessions or ActiveVODClients,
	// while still counting toward ActiveVODProbes / ProbeActive, and must purge immediately on Close().
	probeKey := "probe_unmat.mkv"
	totalSize := int64(20 * 1024 * 1024)
	probeFS := app.NewFileCacheState(
		probeKey,
		"http://origin.example/probe_unmat.mkv",
		filepath.Join(app.Config.CacheDir, probeKey),
		filepath.Join(app.Config.TmpDir, probeKey+".part"),
		filepath.Join(app.Config.CacheDir, probeKey+".json"),
		"video/mp4",
		"",
		"",
		totalSize,
	)
	headChunk := bytes.Repeat([]byte("P"), 64*1024)
	probeFS.RangeSet.Add(0, int64(len(headChunk)))
	probeFS.LiveBuffer.PutSlice(0, headChunk, false)
	probeFS.RangeSet.Add(totalSize-64*1024, totalSize)
	probeFS.LiveBuffer.PutSlice(totalSize-64*1024, headChunk, false)

	app.Registry.Lock.Lock()
	app.Registry.Files[probeKey] = probeFS
	app.Registry.Lock.Unlock()

	probeReq := httptest.NewRequest(http.MethodGet, "/stream?url="+url.QueryEscape(probeFS.URL), nil)
	probeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	probeReq.RemoteAddr = "10.0.0.5:12345"

	reader := NewCacheReader(context.Background(), probeFS, probeReq)
	buf := make([]byte, 64*1024)
	if _, err := reader.ReadAt(buf, 0); err != nil {
		_ = reader.Close()
		t.Fatalf("Probe head ReadAt failed: %v", err)
	}

	snap := app.collectDashboardSnapshot()
	if len(snap.ActiveSessions) != 0 {
		_ = reader.Close()
		t.Fatalf("Expected pending probe NOT to appear in snapshot.ActiveSessions, got %+v", snap.ActiveSessions)
	}
	if snap.ActiveVODClients != 0 {
		_ = reader.Close()
		t.Fatalf("Expected ActiveVODClients=0 while only probe is active, got %d", snap.ActiveVODClients)
	}
	if !snap.ProbeActive || snap.ActiveVODProbes == 0 {
		_ = reader.Close()
		t.Fatalf("Expected ProbeActive=true and ActiveVODProbes>0 during unmaterialized probe, got ProbeActive=%v ActiveVODProbes=%d",
			snap.ProbeActive, snap.ActiveVODProbes)
	}

	_ = reader.Close()
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected closed <5MB probe to purge immediately from GetActiveSessions, got %+v", sessions)
	}

	// 2. Unmaterialized tail probe (< 2MB from EOF, < 5MB total read) also purges immediately on Close().
	tailReader := NewCacheReader(context.Background(), probeFS, probeReq)
	if _, err := tailReader.ReadAt(buf, totalSize-64*1024); err != nil {
		_ = tailReader.Close()
		t.Fatalf("Probe tail ReadAt failed: %v", err)
	}
	snapTail := app.collectDashboardSnapshot()
	if len(snapTail.ActiveSessions) != 0 {
		_ = tailReader.Close()
		t.Fatalf("Expected pending tail probe NOT to appear in snapshot.ActiveSessions, got %+v", snapTail.ActiveSessions)
	}
	_ = tailReader.Close()
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected closed tail probe to purge immediately from GetActiveSessions, got %+v", sessions)
	}

	// Clean up probe file before testing live graduation
	app.Registry.Lock.Lock()
	delete(app.Registry.Files, probeKey)
	app.Registry.Lock.Unlock()
}

func TestProbeSessionSuppression_LiveGraduationAndGrace(t *testing.T) {
	app := setupProbeSessionTestEnv(t)

	liveKey := "live_graduated.mkv"
	totalSize := int64(8 * 1024 * 1024)
	partPath := filepath.Join(app.Config.TmpDir, liveKey+".part")
	liveFS := app.NewFileCacheState(
		liveKey,
		"http://origin.example/live_graduated.mkv",
		filepath.Join(app.Config.CacheDir, liveKey),
		partPath,
		filepath.Join(app.Config.CacheDir, liveKey+".json"),
		"video/mp4",
		"",
		"",
		totalSize,
	)

	// Populate 6MB in LiveBuffer (without setting DiskMaterialized initially so graduation triggers via recordRead)
	data6MB := bytes.Repeat([]byte("L"), 6*1024*1024)
	liveFS.LiveBuffer = NewLiveBuffer(8 * 1024 * 1024)
	liveFS.LiveBuffer.PutSlice(0, data6MB, false)
	liveFS.RangeSet.Add(0, int64(len(data6MB)))
	liveFS.WriterActive = true
	liveFS.UpstreamStatus = "Downloading"

	app.Registry.Lock.Lock()
	app.Registry.Files[liveKey] = liveFS
	app.Registry.Lock.Unlock()

	liveReq := httptest.NewRequest(http.MethodGet, "/stream?url="+url.QueryEscape(liveFS.URL), nil)
	liveReq.Header.Set("User-Agent", "VLC/3.0.20")
	liveReq.RemoteAddr = "10.0.0.6:55555"

	reader := NewCacheReader(context.Background(), liveFS, liveReq)

	// First 64KB read: still below MIN_READ_THRESHOLD_BYTES -> hidden from ActiveSessions
	smallBuf := make([]byte, 64*1024)
	if _, err := io.ReadFull(io.NewSectionReader(reader, 0, int64(len(smallBuf))), smallBuf); err != nil {
		_ = reader.Close()
		t.Fatalf("Initial small ReadFull failed: %v", err)
	}
	if snapPre := app.collectDashboardSnapshot(); len(snapPre.ActiveSessions) != 0 {
		_ = reader.Close()
		t.Fatalf("Expected ungraduated connection (<5MB) hidden before threshold, got %+v", snapPre.ActiveSessions)
	}

	// Read across 5MB threshold -> graduates into ActiveSessions & stays through LiveSessionGrace on disconnect
	restBuf := make([]byte, 5*1024*1024)
	if _, err := io.ReadFull(io.NewSectionReader(reader, int64(len(smallBuf)), int64(len(restBuf))), restBuf); err != nil {
		_ = reader.Close()
		t.Fatalf("Threshold-crossing ReadFull failed: %v", err)
	}

	snapLive := app.collectDashboardSnapshot()
	if len(snapLive.ActiveSessions) != 1 || snapLive.ActiveSessions[0].Key != liveKey {
		_ = reader.Close()
		t.Fatalf("Expected graduated live session in snapshot.ActiveSessions, got %+v", snapLive.ActiveSessions)
	}
	if snapLive.ActiveVODClients != 1 {
		_ = reader.Close()
		t.Fatalf("Expected ActiveVODClients=1 after graduation, got %d", snapLive.ActiveVODClients)
	}

	_ = reader.Close()
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 1 || sessions[0].Key != liveKey {
		t.Fatalf("Expected graduated session to remain in GetActiveSessions during LIVE_SESSION_GRACE, got %+v", sessions)
	}
}

func TestProbeSessionSuppression_CacheHITHeadSmallRangeAndUnboundedProbe(t *testing.T) {
	app := setupProbeSessionTestEnv(t)

	targetURL := "http://origin.example/cached_movie.mp4"
	cacheKeyRaw, cacheExt := getCacheKeyAndExt(targetURL)
	cacheFileName := cacheKeyRaw + cacheExt
	cacheFilePath := filepath.Join(app.Config.CacheDir, cacheFileName)

	totalSize := int64(8 * 1024 * 1024)
	payload := bytes.Repeat([]byte("M"), int(totalSize))
	if err := os.WriteFile(cacheFilePath, payload, 0644); err != nil {
		t.Fatalf("Failed to write cached file: %v", err)
	}
	metaBytes, _ := json.Marshal(FileMeta{
		URL:           targetURL,
		TotalSize:     totalSize,
		ContentType:   "video/mp4",
		ETag:          "\"hit-etag\"",
		LastValidated: time.Now().Unix(),
		Completed:     true,
	})
	if err := os.WriteFile(cacheFilePath+".json", metaBytes, 0644); err != nil {
		t.Fatalf("Failed to write cached meta: %v", err)
	}

	streamURL := "/stream?url=" + url.QueryEscape(targetURL)

	// 1. HEAD probe on Cache HIT must not create a session
	headReq := httptest.NewRequest(http.MethodHead, streamURL, nil)
	headReq.Header.Set("User-Agent", "Emby-Server")
	headRec := httptest.NewRecorder()
	app.handleMediaStream(headRec, headReq)
	if headRec.Code != http.StatusOK {
		t.Fatalf("Expected 200 on HIT HEAD, got %d", headRec.Code)
	}
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected 0 sessions after HIT HEAD probe, got %+v", sessions)
	}

	// 2. Bounded small range probe (<= s3ProbeMaxBytes) on large Cache HIT must not create a session
	rangeProbeReq := httptest.NewRequest(http.MethodGet, streamURL, nil)
	rangeProbeReq.Header.Set("Range", "bytes=0-65535")
	rangeProbeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	rangeProbeRec := httptest.NewRecorder()
	app.handleMediaStream(rangeProbeRec, rangeProbeReq)
	if rangeProbeRec.Code != http.StatusPartialContent || rangeProbeRec.Body.Len() != 65536 {
		t.Fatalf("Expected 206 (65536 bytes) on HIT small range probe, got status=%d len=%d",
			rangeProbeRec.Code, rangeProbeRec.Body.Len())
	}
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected 0 sessions after HIT bounded range probe, got %+v", sessions)
	}

	// 3. Mid-sized range GET (> s3ProbeMaxBytes so it registers as pending probe, yet < 5MB)
	// must NOT graduate or linger in ActiveSessions after completion/disconnect.
	midRangeReq := httptest.NewRequest(http.MethodGet, streamURL, nil)
	midRangeReq.Header.Set("Range", "bytes=0-524287")
	midRangeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	midRangeRec := httptest.NewRecorder()
	app.handleMediaStream(midRangeRec, midRangeReq)
	if midRangeRec.Code != http.StatusPartialContent || midRangeRec.Body.Len() != 524288 {
		t.Fatalf("Expected 206 (524288 bytes) on <5MB HIT range probe, got status=%d len=%d",
			midRangeRec.Code, midRangeRec.Body.Len())
	}
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected 0 sessions after <5MB HIT range probe, got %+v", sessions)
	}

	// 4. Mid-file >= 5MB Cache HIT playback graduates and retains session across disconnect (LIVE_SESSION_GRACE)
	midPlayReq := httptest.NewRequest(http.MethodGet, streamURL, nil)
	midPlayReq.Header.Set("Range", "bytes=0-5242879")
	midPlayReq.Header.Set("User-Agent", "VLC/3.0.20")
	midPlayRec := httptest.NewRecorder()
	app.handleMediaStream(midPlayRec, midPlayReq)
	if midPlayRec.Code != http.StatusPartialContent || midPlayRec.Body.Len() != 5*1024*1024 {
		t.Fatalf("Expected mid-file 206 playback (%d bytes), got status=%d len=%d",
			5*1024*1024, midPlayRec.Code, midPlayRec.Body.Len())
	}
	sessions := app.Registry.GetActiveSessions()
	if len(sessions) != 1 || sessions[0].PendingProbe || sessions[0].Key != cacheFileName {
		t.Fatalf("Expected 1 graduated session retained after mid-file HIT playback, got %+v", sessions)
	}

	// 5. Full playback reaching EOF purges immediately without waiting for LIVE_SESSION_GRACE
	playReq := httptest.NewRequest(http.MethodGet, streamURL, nil)
	playReq.Header.Set("User-Agent", "VLC/3.0.20")
	playRec := httptest.NewRecorder()
	app.handleMediaStream(playRec, playReq)
	if playRec.Code != http.StatusOK || playRec.Body.Len() != len(payload) {
		t.Fatalf("Expected full 200 playback (%d bytes), got status=%d len=%d",
			len(payload), playRec.Code, playRec.Body.Len())
	}
	if afterEOF := app.Registry.GetActiveSessions(); len(afterEOF) != 0 {
		t.Fatalf("Expected completed EOF HIT playback to purge immediately from GetActiveSessions, got %+v", afterEOF)
	}
}

func TestTailProbe_Uncached2To5MBStaysSuppressedAndReturnsToProbedIdle(t *testing.T) {
	app := setupProbeSessionTestEnv(t)

	key := "uncached_tail_probe_3mb.mkv"
	totalSize := int64(100 * 1024 * 1024)
	tailStart := totalSize - 4*1024*1024 // Inside 10MB tail zone (> old 2MB window)
	tailLen := int64(3 * 1024 * 1024)    // Between old 2MB cap and 5MB MIN_READ_THRESHOLD_BYTES

	fs := app.NewFileCacheState(
		key,
		"http://origin.example/"+key,
		filepath.Join(app.Config.CacheDir, key),
		filepath.Join(app.Config.TmpDir, key+".part"),
		filepath.Join(app.Config.CacheDir, key+".json"),
		"video/x-matroska",
		"",
		"",
		totalSize,
	)
	tailData := bytes.Repeat([]byte("T"), int(tailLen))
	fs.LiveBuffer = NewLiveBuffer(16 * 1024 * 1024)
	fs.LiveBuffer.PutSlice(tailStart, tailData, false)
	fs.RangeSet.Add(tailStart, tailStart+tailLen)
	fs.WriterActive = true
	fs.UpstreamStatus = "Downloading"

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = fs
	app.Registry.Lock.Unlock()
	defer func() {
		app.Registry.Lock.Lock()
		delete(app.Registry.Files, key)
		app.Registry.Lock.Unlock()
	}()

	req := httptest.NewRequest(http.MethodGet, "/stream?url="+url.QueryEscape(fs.URL), nil)
	req.Header.Set("User-Agent", "Lavf/60.3.100")
	req.Header.Set("Range", "bytes=100663296-")
	req.RemoteAddr = "10.0.0.15:44444"

	reader := NewCacheReader(context.Background(), fs, req)
	buf := make([]byte, tailLen)
	if _, err := io.ReadFull(io.NewSectionReader(reader, tailStart, tailLen), buf); err != nil {
		_ = reader.Close()
		t.Fatalf("Tail probe ReadFull failed: %v", err)
	}

	if reader.graduated.Load() {
		_ = reader.Close()
		t.Fatalf("Expected 3MB tail probe at TotalSize-4MB NOT to graduate")
	}
	if fs.IsDiskMaterialized() {
		_ = reader.Close()
		t.Fatalf("Expected 3MB tail probe NOT to materialize .part file on disk")
	}
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 0 {
		_ = reader.Close()
		t.Fatalf("Expected in-flight tail probe hidden from GetActiveSessions, got %+v", sessions)
	}
	if snap := app.collectDashboardSnapshot(); len(snap.ActiveSessions) != 0 {
		_ = reader.Close()
		t.Fatalf("Expected in-flight tail probe hidden from dashboard ActiveSessions, got %+v", snap.ActiveSessions)
	}

	_ = reader.Close()

	fs.Lock.Lock()
	isProbe := fs.IsProbe
	status := fs.UpstreamStatus
	holdUntil := fs.LiveHoldUntil
	fs.Lock.Unlock()
	if !isProbe || status != "Probed (Idle)" || !holdUntil.IsZero() {
		t.Fatalf("Expected closed 3MB tail probe to return to Probed (Idle) without LiveHoldUntil, got IsProbe=%v status=%q hold=%v",
			isProbe, status, holdUntil)
	}
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected 0 sessions after closing 3MB tail probe, got %+v", sessions)
	}
}

func TestTailMetaOffset_LargeMoovAndFrontLoadedFallback(t *testing.T) {
	app := setupProbeSessionTestEnv(t)
	totalSize := int64(100 * 1024 * 1024)
	largeMoovOffset := int64(86 * 1024 * 1024) // 14MB trailing moov (> 10MB fallback)

	// 1. Exact TailMetaOffset (within final 20%) expands tail probe zone & sets completion boundary.
	key := "large_moov.mp4"
	fs := app.NewFileCacheState(
		key,
		"http://origin.example/"+key,
		filepath.Join(app.Config.CacheDir, key),
		filepath.Join(app.Config.TmpDir, key+".part"),
		filepath.Join(app.Config.CacheDir, key+".json"),
		"video/mp4",
		"",
		"",
		totalSize,
	)
	fs.SetTailMetaOffset(largeMoovOffset)
	probeLen := int64(3 * 1024 * 1024)
	fs.LiveBuffer = NewLiveBuffer(16 * 1024 * 1024)
	fs.LiveBuffer.PutSlice(largeMoovOffset, bytes.Repeat([]byte("V"), int(probeLen)), false)
	fs.RangeSet.Add(largeMoovOffset, largeMoovOffset+probeLen)
	fs.WriterActive = true

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = fs
	app.Registry.Lock.Unlock()

	probeReq := httptest.NewRequest(http.MethodGet, "/stream?url="+url.QueryEscape(fs.URL), nil)
	probeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	probeReq.RemoteAddr = "10.0.0.20:11111"
	probeReader := NewCacheReader(context.Background(), fs, probeReq)
	probeBuf := make([]byte, probeLen)
	if _, err := io.ReadFull(io.NewSectionReader(probeReader, largeMoovOffset, probeLen), probeBuf); err != nil {
		_ = probeReader.Close()
		t.Fatalf("Large moov probe ReadFull failed: %v", err)
	}
	if probeReader.graduated.Load() {
		_ = probeReader.Close()
		t.Fatalf("Expected 3MB probe at TailMetaOffset=%d NOT to graduate", largeMoovOffset)
	}
	_ = probeReader.Close()

	// Mid-file disconnect at 50MB keeps grace; disconnect near dataEnd (85.5MB) drops immediately.
	app.Registry.RegisterConnection("moov-mid", &ClientConnection{
		ID:             "moov-mid",
		Key:            key,
		URL:            fs.URL,
		RemoteAddr:     "10.0.0.21:11111",
		UserAgent:      "VLC/3.0.20",
		Offset:         50 * 1024 * 1024,
		StartOffset:    0,
		TotalSize:      totalSize,
		StartTime:      time.Now().Unix(),
		InCache:        true,
		TailMetaOffset: largeMoovOffset,
	})
	app.Registry.UnregisterConnection("moov-mid")
	if sessions := app.Registry.GetActiveSessions(); len(sessions) != 1 {
		t.Fatalf("Expected mid-file 50MB disconnect to stay in grace, got %+v", sessions)
	}

	app.Registry.RegisterConnection("moov-done", &ClientConnection{
		ID:             "moov-done",
		Key:            key,
		URL:            fs.URL,
		RemoteAddr:     "10.0.0.22:11111",
		UserAgent:      "VLC/3.0.20",
		Offset:         85*1024*1024 + 512*1024, // Within 2MB slack before dataEnd=86MB
		StartOffset:    0,
		TotalSize:      totalSize,
		StartTime:      time.Now().Unix(),
		InCache:        true,
		TailMetaOffset: largeMoovOffset,
	})
	app.Registry.UnregisterConnection("moov-done")
	for _, s := range app.Registry.GetActiveSessions() {
		if s.RemoteAddr == "10.0.0.22:11111" {
			t.Fatalf("Expected playback ending at 85.5MB (dataEnd=86MB) to purge immediately without grace")
		}
	}

	// 2. Front-loaded TailMetaOffset (4096) is rejected and falls back to 10MB tail margin.
	if got := validTailMetaOffset(totalSize, 4096); got != 0 {
		t.Fatalf("Expected front-loaded offset 4096 to be rejected by validTailMetaOffset, got %d", got)
	}
	if isSessionCompleted(85*1024*1024+512*1024, totalSize, 4096) {
		t.Fatalf("Expected 85.5MB NOT to be treated as completed when TailMetaOffset=4096 falls back to 10MB margin")
	}
	if !isSessionCompleted(91*1024*1024, totalSize, 4096) {
		t.Fatalf("Expected 91MB to be treated as completed under 10MB fallback margin")
	}
}

func TestTailMetaOffset_SniffAndPersistenceRoundTrip(t *testing.T) {
	app := setupProbeSessionTestEnv(t, func(cfg *Config) {
		cfg.EnableTailPrefetch = false
		cfg.MaxUpstreamWorkers = 1
	})

	// 1. S3 metadata map round-trip
	s3b := &S3StorageBackend{}
	inMeta := FileMeta{
		URL:            "http://origin.example/movie.mp4",
		TotalSize:      100 * 1024 * 1024,
		ContentType:    "video/mp4",
		LastValidated:  1700000000,
		Completed:      true,
		TailMetaOffset: 86 * 1024 * 1024,
	}
	s3Map := s3b.metaToMap(inMeta)
	if s3Map["tail-meta-offset"] != "90177536" {
		t.Fatalf("Expected tail-meta-offset in S3 metadata map, got %+v", s3Map)
	}
	outMeta := s3b.mapToMeta(s3Map)
	if outMeta.TailMetaOffset != inMeta.TailMetaOffset {
		t.Fatalf("S3 metadata round-trip mismatch: got %d want %d", outMeta.TailMetaOffset, inMeta.TailMetaOffset)
	}

	// 2. Disk .json FileMeta round-trip
	diskKey := "disk_meta_roundtrip.mp4"
	diskPath := filepath.Join(app.Config.CacheDir, diskKey)
	if err := os.WriteFile(diskPath, []byte("MP4"), 0644); err != nil {
		t.Fatalf("Failed to write disk cache file: %v", err)
	}
	metaBytes, _ := json.Marshal(inMeta)
	if err := os.WriteFile(diskPath+".json", metaBytes, 0644); err != nil {
		t.Fatalf("Failed to write disk cache json: %v", err)
	}
	localStore := NewLocalStorageBackend(app.Config.CacheDir, app.Config.TmpDir)
	statMeta, exists, err := localStore.Stat(context.Background(), diskKey)
	if err != nil || !exists || statMeta.TailMetaOffset != inMeta.TailMetaOffset {
		t.Fatalf("Disk FileMeta round-trip failed: exists=%v err=%v meta=%+v", exists, err, statMeta)
	}

	// 3. sniffAndSchedulePrefetch populates TailMetaOffset even when ENABLE_TAIL_PREFETCH=false
	totalSize := int64(100 * 1024 * 1024)
	moovOffset := int64(86 * 1024 * 1024)
	hdr := make([]byte, 128*1024)
	binary.BigEndian.PutUint32(hdr[0:4], 24)
	copy(hdr[4:8], "ftyp")
	copy(hdr[8:12], "isom")
	binary.BigEndian.PutUint32(hdr[24:28], uint32(moovOffset-24))
	copy(hdr[28:32], "mdat")

	sniffKey := "sniff_non_faststart.mp4"
	sniffFS := app.NewFileCacheState(
		sniffKey,
		"http://origin.example/"+sniffKey,
		filepath.Join(app.Config.CacheDir, sniffKey),
		filepath.Join(app.Config.TmpDir, sniffKey+".part"),
		filepath.Join(app.Config.CacheDir, sniffKey+".json"),
		"",
		"",
		"",
		totalSize,
	)
	sniffFS.LiveBuffer = NewLiveBuffer(16 * 1024 * 1024)
	sniffFS.LiveBuffer.PutSlice(0, hdr, false)
	sniffFS.RangeSet.Add(0, int64(len(hdr)))

	app.Registry.RegisterConnection("sniff-conn", &ClientConnection{
		ID:         "sniff-conn",
		Key:        sniffKey,
		URL:        sniffFS.URL,
		RemoteAddr: "10.0.0.30:22222",
		UserAgent:  "VLC/3.0.20",
		Offset:     10 * 1024 * 1024,
		TotalSize:  totalSize,
		StartTime:  time.Now().Unix(),
	})

	sniffAndSchedulePrefetch(sniffFS, nil)
	if got := sniffFS.GetTailMetaOffset(); got != moovOffset {
		t.Fatalf("Expected sniffAndSchedulePrefetch to capture TailMetaOffset=%d even with tail prefetch off, got %d", moovOffset, got)
	}
	app.Registry.Lock.RLock()
	sessTail := app.Registry.Sessions["sniff-conn"].TailMetaOffset
	app.Registry.Lock.RUnlock()
	if sessTail != moovOffset {
		t.Fatalf("Expected SetKeyTailMetaOffset to update active session TailMetaOffset=%d, got %d", moovOffset, sessTail)
	}
}

func TestPendingProbeIsolation_IdleSessionAndAPISessions(t *testing.T) {
	app := setupProbeSessionTestEnv(t)

	key := "idle_isolation.mkv"
	totalSize := int64(100 * 1024 * 1024)
	fileURL := "http://origin.example/" + key

	// 1. Graduated idle session paused mid-file at 20MB with LastActive 2m ago
	app.Registry.RegisterConnection("idle-main", &ClientConnection{
		ID:          "idle-main",
		Key:         key,
		URL:         fileURL,
		RemoteAddr:  "10.0.0.40:10001",
		UserAgent:   "Lavf/60.3.100",
		Username:    "alice",
		Offset:      20 * 1024 * 1024,
		StartOffset: 0,
		TotalSize:   totalSize,
		StartTime:   time.Now().Add(-10 * time.Minute).Unix(),
		InCache:     true,
		ReadSource:  "disk",
	})
	app.Registry.UnregisterConnection("idle-main")

	origLastActive := time.Now().Add(-2 * time.Minute)
	app.Registry.Lock.Lock()
	idleSess := app.Registry.Sessions["idle-main"]
	idleSess.LastActive = origLastActive
	app.Registry.Lock.Unlock()

	// 2. Second file with an in-flight PendingProbe must stay excluded from /api/sessions
	probeKey := "inflight_probe_only.mkv"
	probeFS := app.NewFileCacheState(
		probeKey,
		"http://origin.example/"+probeKey,
		filepath.Join(app.Config.CacheDir, probeKey),
		filepath.Join(app.Config.TmpDir, probeKey+".part"),
		filepath.Join(app.Config.CacheDir, probeKey+".json"),
		"video/x-matroska",
		"",
		"",
		totalSize,
	)
	probeReq := httptest.NewRequest(http.MethodGet, "/stream?url="+url.QueryEscape(probeFS.URL)+"&user=alice", nil)
	probeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	probeReq.RemoteAddr = "10.0.0.40:10002"
	probeReader := NewCacheReader(context.Background(), probeFS, probeReq)

	// 3. Incoming tail probe against idle-main's file attaches, triggers read-source update, then disconnects
	tailConn := &ClientConnection{
		ID:           "tail-probe-on-idle",
		Key:          key,
		URL:          fileURL,
		RemoteAddr:   "10.0.0.40:10003",
		UserAgent:    "Lavf/60.3.100",
		Username:     "alice",
		Offset:       95 * 1024 * 1024,
		StartOffset:  95 * 1024 * 1024,
		TotalSize:    totalSize,
		StartTime:    time.Now().Unix(),
		InCache:      true,
		PendingProbe: true,
	}
	app.Registry.RegisterConnection(tailConn.ID, tailConn)
	app.Registry.UpdateConnectionOffset(tailConn.ID, 98*1024*1024)
	app.Registry.UpdateConnectionReadSource(tailConn.ID, "ram")

	// While open: /api/sessions must return only idle-main (not inflight_probe_only), with ActiveConns=0 & Offset=20MB
	apiReq := httptest.NewRequest(http.MethodGet, "/api/sessions?user=alice", nil)
	apiRec := httptest.NewRecorder()
	app.handleAPISessions(apiRec, apiReq)
	if apiRec.Code != http.StatusOK {
		_ = probeReader.Close()
		t.Fatalf("Expected 200 OK from /api/sessions, got %d", apiRec.Code)
	}
	var apiResp struct {
		Count    int             `json:"count"`
		Sessions []ClientSession `json:"sessions"`
	}
	if err := json.Unmarshal(apiRec.Body.Bytes(), &apiResp); err != nil {
		_ = probeReader.Close()
		t.Fatalf("Failed to unmarshal /api/sessions: %v", err)
	}
	if apiResp.Count != 1 || len(apiResp.Sessions) != 1 || apiResp.Sessions[0].Key != key {
		_ = probeReader.Close()
		t.Fatalf("Expected only %q in /api/sessions while probe is in flight, got %+v", key, apiResp)
	}
	if apiResp.Sessions[0].ActiveConns != 0 || apiResp.Sessions[0].Offset != 20*1024*1024 {
		_ = probeReader.Close()
		t.Fatalf("Expected idle-main ActiveConns=0 & Offset=20MB while tail probe is open, got %+v", apiResp.Sessions[0])
	}

	app.Registry.UnregisterConnectionWithProbe(tailConn.ID, true)
	_ = probeReader.Close()

	// After tail probe closes: idle-main's LastActive and Offset must remain untouched
	app.Registry.Lock.RLock()
	afterSess := app.Registry.Sessions["idle-main"]
	app.Registry.Lock.RUnlock()
	if afterSess == nil {
		t.Fatalf("Expected idle-main to survive tail probe disconnect")
	}
	if !afterSess.LastActive.Equal(origLastActive) {
		t.Fatalf("Expected idle-main LastActive (%v) NOT to be refreshed by probe, got %v", origLastActive, afterSess.LastActive)
	}
	if afterSess.Offset != 20*1024*1024 || afterSess.ReadSource != "disk" {
		t.Fatalf("Expected idle-main Offset=20MB and ReadSource='disk' preserved, got offset=%d readSource=%q",
			afterSess.Offset, afterSess.ReadSource)
	}
}
