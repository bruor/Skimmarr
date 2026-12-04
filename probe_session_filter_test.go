package main

import (
	"bytes"
	"context"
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

func setupProbeSessionTestEnv(t *testing.T) string {
	t.Helper()
	tmpDir := setupIsolatedArbiterEnv(t)
	GlobalConfig.Lock()
	GlobalConfig.MinReadThresholdBytes = 5 * 1024 * 1024
	GlobalConfig.LiveSessionGrace = 5 * time.Minute
	GlobalConfig.StorageBackend = "disk"
	GlobalConfig.Unlock()
	return tmpDir
}

func TestProbeSessionSuppression_UnmaterializedAndTailProbe(t *testing.T) {
	tmpDir := setupProbeSessionTestEnv(t)

	// 1. In-flight unmaterialized head probe (< 5MB) must NOT appear in ActiveSessions or ActiveVODClients,
	// while still counting toward ActiveVODProbes / ProbeActive, and must purge immediately on Close().
	probeKey := "probe_unmat.mkv"
	totalSize := int64(20 * 1024 * 1024)
	probeFS := NewFileCacheState(
		probeKey,
		"http://origin.example/probe_unmat.mkv",
		filepath.Join(tmpDir, "cache", probeKey),
		filepath.Join(tmpDir, "tmp", probeKey+".part"),
		filepath.Join(tmpDir, "cache", probeKey+".json"),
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

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[probeKey] = probeFS
	GlobalRegistry.Lock.Unlock()

	probeReq := httptest.NewRequest(http.MethodGet, "/stream?url="+url.QueryEscape(probeFS.URL), nil)
	probeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	probeReq.RemoteAddr = "10.0.0.5:12345"

	reader := NewCacheReader(context.Background(), probeFS, probeReq)
	buf := make([]byte, 64*1024)
	if _, err := reader.ReadAt(buf, 0); err != nil {
		_ = reader.Close()
		t.Fatalf("Probe head ReadAt failed: %v", err)
	}

	snap := collectDashboardSnapshot()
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
	if sessions := GlobalRegistry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected closed <5MB probe to purge immediately from GetActiveSessions, got %+v", sessions)
	}

	// 2. Unmaterialized tail probe (< 2MB from EOF, < 5MB total read) also purges immediately on Close().
	tailReader := NewCacheReader(context.Background(), probeFS, probeReq)
	if _, err := tailReader.ReadAt(buf, totalSize-64*1024); err != nil {
		_ = tailReader.Close()
		t.Fatalf("Probe tail ReadAt failed: %v", err)
	}
	snapTail := collectDashboardSnapshot()
	if len(snapTail.ActiveSessions) != 0 {
		_ = tailReader.Close()
		t.Fatalf("Expected pending tail probe NOT to appear in snapshot.ActiveSessions, got %+v", snapTail.ActiveSessions)
	}
	_ = tailReader.Close()
	if sessions := GlobalRegistry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected closed tail probe to purge immediately from GetActiveSessions, got %+v", sessions)
	}

	// Clean up probe file before testing live graduation
	GlobalRegistry.Lock.Lock()
	delete(GlobalRegistry.Files, probeKey)
	GlobalRegistry.Lock.Unlock()
}

func TestProbeSessionSuppression_LiveGraduationAndGrace(t *testing.T) {
	tmpDir := setupProbeSessionTestEnv(t)

	liveKey := "live_graduated.mkv"
	totalSize := int64(8 * 1024 * 1024)
	partPath := filepath.Join(tmpDir, "tmp", liveKey+".part")
	liveFS := NewFileCacheState(
		liveKey,
		"http://origin.example/live_graduated.mkv",
		filepath.Join(tmpDir, "cache", liveKey),
		partPath,
		filepath.Join(tmpDir, "cache", liveKey+".json"),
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

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[liveKey] = liveFS
	GlobalRegistry.Lock.Unlock()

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
	if snapPre := collectDashboardSnapshot(); len(snapPre.ActiveSessions) != 0 {
		_ = reader.Close()
		t.Fatalf("Expected ungraduated connection (<5MB) hidden before threshold, got %+v", snapPre.ActiveSessions)
	}

	// Read across 5MB threshold -> graduates into ActiveSessions & stays through LiveSessionGrace on disconnect
	restBuf := make([]byte, 5*1024*1024)
	if _, err := io.ReadFull(io.NewSectionReader(reader, int64(len(smallBuf)), int64(len(restBuf))), restBuf); err != nil {
		_ = reader.Close()
		t.Fatalf("Threshold-crossing ReadFull failed: %v", err)
	}

	snapLive := collectDashboardSnapshot()
	if len(snapLive.ActiveSessions) != 1 || snapLive.ActiveSessions[0].Key != liveKey {
		_ = reader.Close()
		t.Fatalf("Expected graduated live session in snapshot.ActiveSessions, got %+v", snapLive.ActiveSessions)
	}
	if snapLive.ActiveVODClients != 1 {
		_ = reader.Close()
		t.Fatalf("Expected ActiveVODClients=1 after graduation, got %d", snapLive.ActiveVODClients)
	}

	_ = reader.Close()
	if sessions := GlobalRegistry.GetActiveSessions(); len(sessions) != 1 || sessions[0].Key != liveKey {
		t.Fatalf("Expected graduated session to remain in GetActiveSessions during LIVE_SESSION_GRACE, got %+v", sessions)
	}
}

func TestProbeSessionSuppression_CacheHITHeadSmallRangeAndUnboundedProbe(t *testing.T) {
	setupProbeSessionTestEnv(t)

	targetURL := "http://origin.example/cached_movie.mp4"
	cacheKeyRaw, cacheExt := getCacheKeyAndExt(targetURL)
	cacheFileName := cacheKeyRaw + cacheExt
	cacheFilePath := filepath.Join(GlobalConfig.CacheDir, cacheFileName)

	totalSize := int64(6 * 1024 * 1024)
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
	handleMediaStream(headRec, headReq)
	if headRec.Code != http.StatusOK {
		t.Fatalf("Expected 200 on HIT HEAD, got %d", headRec.Code)
	}
	if sessions := GlobalRegistry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected 0 sessions after HIT HEAD probe, got %+v", sessions)
	}

	// 2. Bounded small range probe (<= s3ProbeMaxBytes) on large Cache HIT must not create a session
	rangeProbeReq := httptest.NewRequest(http.MethodGet, streamURL, nil)
	rangeProbeReq.Header.Set("Range", "bytes=0-65535")
	rangeProbeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	rangeProbeRec := httptest.NewRecorder()
	handleMediaStream(rangeProbeRec, rangeProbeReq)
	if rangeProbeRec.Code != http.StatusPartialContent || rangeProbeRec.Body.Len() != 65536 {
		t.Fatalf("Expected 206 (65536 bytes) on HIT small range probe, got status=%d len=%d",
			rangeProbeRec.Code, rangeProbeRec.Body.Len())
	}
	if sessions := GlobalRegistry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected 0 sessions after HIT bounded range probe, got %+v", sessions)
	}

	// 3. Mid-sized range GET (> s3ProbeMaxBytes so it registers as pending probe, yet < 5MB)
	// must NOT graduate or linger in ActiveSessions after completion/disconnect.
	midRangeReq := httptest.NewRequest(http.MethodGet, streamURL, nil)
	midRangeReq.Header.Set("Range", "bytes=0-524287")
	midRangeReq.Header.Set("User-Agent", "Lavf/60.3.100")
	midRangeRec := httptest.NewRecorder()
	handleMediaStream(midRangeRec, midRangeReq)
	if midRangeRec.Code != http.StatusPartialContent || midRangeRec.Body.Len() != 524288 {
		t.Fatalf("Expected 206 (524288 bytes) on <5MB HIT range probe, got status=%d len=%d",
			midRangeRec.Code, midRangeRec.Body.Len())
	}
	if sessions := GlobalRegistry.GetActiveSessions(); len(sessions) != 0 {
		t.Fatalf("Expected 0 sessions after <5MB HIT range probe, got %+v", sessions)
	}

	// 4. Full >= 5MB Cache HIT playback graduates and retains session across disconnect
	playReq := httptest.NewRequest(http.MethodGet, streamURL, nil)
	playReq.Header.Set("User-Agent", "VLC/3.0.20")
	playRec := httptest.NewRecorder()
	handleMediaStream(playRec, playReq)
	if playRec.Code != http.StatusOK || playRec.Body.Len() != len(payload) {
		t.Fatalf("Expected full 200 playback (%d bytes), got status=%d len=%d",
			len(payload), playRec.Code, playRec.Body.Len())
	}
	sessions := GlobalRegistry.GetActiveSessions()
	if len(sessions) != 1 || sessions[0].PendingProbe || sessions[0].Key != cacheFileName {
		t.Fatalf("Expected 1 graduated session retained after full HIT playback, got %+v", sessions)
	}
}
