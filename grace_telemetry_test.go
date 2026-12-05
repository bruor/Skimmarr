package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func setupIsolatedGraceTelemetry(t *testing.T, persistPath string) *GraceTelemetry {
	t.Helper()
	globalGraceTelemetryMu.Lock()
	oldGT := GlobalGraceTelemetry
	gt := NewGraceTelemetry(persistPath)
	GlobalGraceTelemetry = gt
	globalGraceTelemetryMu.Unlock()

	t.Cleanup(func() {
		globalGraceTelemetryMu.Lock()
		cur := GlobalGraceTelemetry
		GlobalGraceTelemetry = oldGT
		globalGraceTelemetryMu.Unlock()
		if cur != nil {
			cur.Stop()
		}
	})
	return gt
}

func TestGraceTelemetry_CacheHitReconnectGapAndProbeIsolation(t *testing.T) {
	setupIsolatedArbiterEnv(t)
	gt := setupIsolatedGraceTelemetry(t, "")
	GlobalConfig.SetLiveSessionGrace(5 * time.Minute)
	GlobalConfig.MinReadThresholdBytes = 5 * 1024 * 1024

	key := "hit_grace_gap.mkv"
	url := "http://dispatcharr:9191/proxy/vod/episode/ep-1"
	totalSize := int64(100 * 1024 * 1024)

	// 1. Register Cache-HIT connection starting as PendingProbe, read >5MB, graduate, disconnect mid-stream.
	conn1 := &ClientConnection{
		ID:           "hit-c1",
		Key:          key,
		URL:          url,
		RemoteAddr:   "203.0.113.10:12345",
		UserAgent:    "Roku/DVP-12.5",
		Username:     "alice",
		Offset:       0,
		StartOffset:  0,
		TotalSize:    totalSize,
		StartTime:    time.Now().Unix(),
		InCache:      true,
		CacheSource:  "disk",
		ReadSource:   "disk",
		PendingProbe: true,
	}
	GlobalRegistry.RegisterConnection("hit-c1", conn1)
	GlobalRegistry.UpdateConnectionOffset("hit-c1", 10*1024*1024)
	GlobalRegistry.MarkConnectionGraduated("hit-c1")
	GlobalRegistry.UnregisterConnectionWithProbe("hit-c1", false)

	snap := gt.Snapshot(S3ReadBufferLiveStats{})
	if snap.Sessions.Overall.HoldsStarted != 1 {
		t.Fatalf("Expected HoldsStarted=1, got %d", snap.Sessions.Overall.HoldsStarted)
	}

	// Backdate session idle timestamps by 20s to simulate a 20s playback burst gap.
	GlobalRegistry.Lock.Lock()
	sess := GlobalRegistry.Sessions["hit-c1"]
	if sess == nil || sess.IdleSince.IsZero() {
		GlobalRegistry.Lock.Unlock()
		t.Fatalf("Expected idle session with non-zero IdleSince, got %+v", sess)
	}
	sess.IdleSince = time.Now().Add(-20 * time.Second)
	sess.LastActive = sess.IdleSince
	GlobalRegistry.Lock.Unlock()

	// 2. A sub-threshold probe arriving and exiting mid-hold must NOT overwrite IdleSince or start a second hold.
	probeConn := &ClientConnection{
		ID:           "hit-probe",
		Key:          key,
		URL:          url,
		RemoteAddr:   "203.0.113.10:12346",
		UserAgent:    "Roku/DVP-12.5",
		Username:     "alice",
		Offset:       0,
		StartOffset:  0,
		TotalSize:    totalSize,
		StartTime:    time.Now().Unix(),
		InCache:      true,
		PendingProbe: true,
	}
	GlobalRegistry.RegisterConnection("hit-probe", probeConn)
	GlobalRegistry.UpdateConnectionOffset("hit-probe", 128*1024)
	GlobalRegistry.UnregisterConnectionWithProbe("hit-probe", true)

	snapAfterProbe := gt.Snapshot(S3ReadBufferLiveStats{})
	if snapAfterProbe.Sessions.Overall.HoldsStarted != 1 || snapAfterProbe.Sessions.Overall.Reconnected != 0 {
		t.Fatalf("Sub-threshold probe should not alter hold/reconnect counts, got %+v", snapAfterProbe.Sessions.Overall)
	}

	// 3. Real reconnect opens as PendingProbe=true, takes 120ms to read 5MB, then graduates.
	// Recorded reconnect gap must measure Opened - IdleSince (~20.0s), NOT graduation latency.
	conn2 := &ClientConnection{
		ID:           "hit-c2",
		Key:          key,
		URL:          url,
		RemoteAddr:   "203.0.113.10:12347",
		UserAgent:    "Roku/DVP-12.5",
		Username:     "alice",
		Offset:       10 * 1024 * 1024,
		StartOffset:  10 * 1024 * 1024,
		TotalSize:    totalSize,
		StartTime:    time.Now().Unix(),
		InCache:      true,
		PendingProbe: true,
	}
	GlobalRegistry.RegisterConnection("hit-c2", conn2)
	time.Sleep(120 * time.Millisecond)
	GlobalRegistry.UpdateConnectionOffset("hit-c2", 16*1024*1024)
	GlobalRegistry.MarkConnectionGraduated("hit-c2")

	snap2 := gt.Snapshot(S3ReadBufferLiveStats{})
	if snap2.Sessions.Overall.Reconnected != 1 {
		t.Fatalf("Expected Reconnected=1, got %d", snap2.Sessions.Overall.Reconnected)
	}
	gap := snap2.Sessions.Overall.ReconnectGap
	if gap.Count != 1 || gap.P50Sec < 19.8 || gap.P50Sec > 20.09 {
		t.Fatalf("Expected reconnect gap ~20.0s (Opened - IdleSince, unaffected by 120ms graduation delay), got %+v", gap)
	}
	if gap.Buckets["15-30s"] != 1 {
		t.Fatalf("Expected 15-30s bucket=1, got %+v", gap.Buckets)
	}
	rokuStats, ok := snap2.Sessions.ByUAFamily["Roku"]
	if !ok || rokuStats.Reconnected != 1 || rokuStats.HoldsStarted != 1 {
		t.Fatalf("Expected Roku UA stats recorded, got %+v", snap2.Sessions.ByUAFamily)
	}
	clientStats, ok := snap2.Sessions.ByClient["alice | Roku"]
	if !ok || clientStats.Reconnected != 1 {
		t.Fatalf("Expected client stats for 'alice | Roku', got %+v", snap2.Sessions.ByClient)
	}
}

func TestGraceTelemetry_EOFExclusionAndLateReconnect(t *testing.T) {
	setupIsolatedArbiterEnv(t)
	gt := setupIsolatedGraceTelemetry(t, "")
	GlobalConfig.SetLiveSessionGrace(60 * time.Second)

	totalSize := int64(100 * 1024 * 1024)

	// 1. Clean EOF completion records CompletedImmediately and NOT HoldsStarted/ExpiredUnused.
	connEOF := &ClientConnection{
		ID:          "eof-c1",
		Key:         "eof_movie.mkv",
		URL:         "http://dispatcharr:9191/proxy/vod/movie/m1",
		RemoteAddr:  "198.51.100.5:4000",
		UserAgent:   "Lavf/59.27.100",
		Username:    "emby1",
		Offset:      0,
		StartOffset: 0,
		TotalSize:   totalSize,
		StartTime:   time.Now().Unix(),
		InCache:     true,
	}
	GlobalRegistry.RegisterConnection("eof-c1", connEOF)
	GlobalRegistry.UpdateConnectionOffset("eof-c1", totalSize)
	GlobalRegistry.UnregisterConnectionWithProbe("eof-c1", false)

	snapEOF := gt.Snapshot(S3ReadBufferLiveStats{})
	if snapEOF.Sessions.Overall.CompletedImmediately != 1 || snapEOF.Sessions.Overall.HoldsStarted != 0 {
		t.Fatalf("Expected CompletedImmediately=1 and HoldsStarted=0 on EOF, got %+v", snapEOF.Sessions.Overall)
	}

	// 2. Mid-stream idle session expires via SweepExpiredSessions, then reopens within 15m -> late_reconnect_after_expiry.
	key := "late_reopen.mkv"
	connMid := &ClientConnection{
		ID:          "mid-c1",
		Key:         key,
		URL:         "http://dispatcharr:9191/proxy/vod/episode/e2",
		RemoteAddr:  "198.51.100.6:5000",
		UserAgent:   "Unknown",
		Username:    "emby2",
		Offset:      10 * 1024 * 1024,
		StartOffset: 0,
		TotalSize:   totalSize,
		StartTime:   time.Now().Unix(),
		InCache:     true,
	}
	GlobalRegistry.RegisterConnection("mid-c1", connMid)
	GlobalRegistry.UnregisterConnectionWithProbe("mid-c1", false)

	GlobalRegistry.Lock.Lock()
	sess := GlobalRegistry.Sessions["mid-c1"]
	sess.IdleSince = time.Now().Add(-65 * time.Second)
	sess.LastActive = sess.IdleSince
	GlobalRegistry.Lock.Unlock()

	GlobalRegistry.SweepExpiredSessions()

	GlobalRegistry.Lock.RLock()
	remaining := len(GlobalRegistry.Sessions)
	GlobalRegistry.Lock.RUnlock()
	if remaining != 0 {
		t.Fatalf("Expected SweepExpiredSessions to remove expired idle session, remaining=%d", remaining)
	}

	snapExp := gt.Snapshot(S3ReadBufferLiveStats{})
	if snapExp.Sessions.Overall.ExpiredUnused != 1 {
		t.Fatalf("Expected ExpiredUnused=1 after sweep, got %d", snapExp.Sessions.Overall.ExpiredUnused)
	}

	// Reopen same file as PendingProbe HIT and graduate -> detects late reconnect ~65s.
	connLate := &ClientConnection{
		ID:           "mid-c2",
		Key:          key,
		URL:          "http://dispatcharr:9191/proxy/vod/episode/e2",
		RemoteAddr:   "198.51.100.6:5001",
		UserAgent:    "Unknown",
		Username:     "emby2",
		Offset:       10 * 1024 * 1024,
		StartOffset:  10 * 1024 * 1024,
		TotalSize:    totalSize,
		StartTime:    time.Now().Unix(),
		InCache:      true,
		PendingProbe: true,
	}
	GlobalRegistry.RegisterConnection("mid-c2", connLate)
	GlobalRegistry.UpdateConnectionOffset("mid-c2", 16*1024*1024)
	GlobalRegistry.MarkConnectionGraduated("mid-c2")

	snapLate := gt.Snapshot(S3ReadBufferLiveStats{})
	if snapLate.Sessions.Overall.LateReconnectAfterExpiry != 1 {
		t.Fatalf("Expected LateReconnectAfterExpiry=1, got %d", snapLate.Sessions.Overall.LateReconnectAfterExpiry)
	}
	if snapLate.Sessions.Overall.LateReconnectGap.Buckets["60-90s"] != 1 {
		t.Fatalf("Expected LateReconnectGap bucket 60-90s=1, got %+v", snapLate.Sessions.Overall.LateReconnectGap.Buckets)
	}
}

func TestGraceTelemetry_CrossUserSessionIsolation(t *testing.T) {
	setupIsolatedArbiterEnv(t)
	gt := setupIsolatedGraceTelemetry(t, "")
	GlobalConfig.SetLiveSessionGrace(5 * time.Minute)

	key := "shared_proxy_ip.mkv"
	url := "http://dispatcharr:9191/proxy/vod/movie/shared"
	totalSize := int64(50 * 1024 * 1024)

	connA := &ClientConnection{
		ID:          "userA-1",
		Key:         key,
		URL:         url,
		RemoteAddr:  "172.20.0.3:40001",
		UserAgent:   "Unknown",
		Username:    "userA",
		Offset:      8 * 1024 * 1024,
		StartOffset: 0,
		TotalSize:   totalSize,
		StartTime:   time.Now().Unix(),
		InCache:     true,
	}
	connB := &ClientConnection{
		ID:          "userB-1",
		Key:         key,
		URL:         url,
		RemoteAddr:  "172.20.0.3:40002",
		UserAgent:   "Unknown",
		Username:    "userB",
		Offset:      8 * 1024 * 1024,
		StartOffset: 0,
		TotalSize:   totalSize,
		StartTime:   time.Now().Unix(),
		InCache:     true,
	}
	GlobalRegistry.RegisterConnection("userA-1", connA)
	GlobalRegistry.RegisterConnection("userB-1", connB)

	sessions := GlobalRegistry.GetActiveSessions()
	if len(sessions) != 2 {
		t.Fatalf("Expected 2 isolated sessions for userA and userB from same proxy IP, got %d", len(sessions))
	}

	GlobalRegistry.UnregisterConnectionWithProbe("userA-1", false)
	snap := gt.Snapshot(S3ReadBufferLiveStats{})
	if snap.Sessions.ByClient["userA | Unknown"].HoldsStarted != 1 {
		t.Fatalf("Expected userA hold started, got %+v", snap.Sessions.ByClient)
	}
	if snap.Sessions.ByClient["userB | Unknown"].HoldsStarted != 0 {
		t.Fatalf("Expected userB unaffected, got %+v", snap.Sessions.ByClient)
	}
}

func TestGraceTelemetry_S3ReadBufferStatsAndLifecycle(t *testing.T) {
	setupIsolatedArbiterEnv(t)
	gt := setupIsolatedGraceTelemetry(t, "")
	GlobalConfig.SetLiveSessionGrace(5 * time.Minute)

	payload := bytes.Repeat([]byte("S"), 8*1024*1024)
	opener := func(ctx context.Context, off, length int64) (io.ReadCloser, error) {
		end := off + length
		if end > int64(len(payload)) {
			end = int64(len(payload))
		}
		if off >= end {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		return io.NopCloser(bytes.NewReader(payload[off:end])), nil
	}

	mgr := newS3ReadBufferManager(S3Config{
		ReadBufferSize:        4 * 1024 * 1024,
		ReadAheadSize:         2 * 1024 * 1024,
		ReadBufferMaxBytes:    4 * 1024 * 1024,
		ReadBufferMaxBytesSet: true,
	}, 2*time.Second)
	mgr.minThresholdOver = 1024 // low threshold for fast unit test
	mgr.graceTTLOverride = 5 * time.Minute

	infoExo := S3ReadClientInfo{
		ClientIP:  "10.0.0.5",
		UserAgent: "ExoPlayerLib/2.18.1",
		Username:  "rokuuser",
	}

	// 1. Acquire, read past threshold, check ActiveHeads, Release -> HoldStarted.
	head1 := mgr.Acquire(context.Background(), "s3_key_1.mkv", int64(len(payload)), 0, infoExo, opener)
	buf := make([]byte, 64*1024)
	if _, err := head1.ReadFullAt(context.Background(), buf, 0, int64(len(payload))); err != nil {
		t.Fatalf("head1.ReadFullAt failed: %v", err)
	}
	liveActive := mgr.StatsSnapshot()
	if liveActive.ActiveHeads != 1 || liveActive.IdleGraceHeads != 0 || liveActive.TotalBufferedBytes == 0 {
		t.Fatalf("Unexpected active S3 live stats: %+v", liveActive)
	}
	mgr.Release(head1)

	liveIdle := mgr.StatsSnapshot()
	if liveIdle.ActiveHeads != 0 || liveIdle.IdleGraceHeads != 1 || liveIdle.IdleGraceBytes == 0 {
		t.Fatalf("Unexpected idle S3 live stats: %+v", liveIdle)
	}

	// Backdate idleSince by 10s, then reattach within cached RAM window.
	head1.mu.Lock()
	head1.idleSince = time.Now().Add(-10 * time.Second)
	head1.mu.Unlock()

	headReattach := mgr.Acquire(context.Background(), "s3_key_1.mkv", int64(len(payload)), 0, S3ReadClientInfo{
		ClientIP:   "10.0.0.5",
		UserAgent:  "ExoPlayerLib/2.18.1",
		Username:   "rokuuser",
		RangeStart: 32 * 1024,
	}, opener)
	if headReattach != head1 {
		t.Fatalf("Expected reattach to existing idle S3 head")
	}
	mgr.Release(headReattach)

	// Expire head1 cleanly via graceTTLOverride.
	mgr.mu.Lock()
	mgr.graceTTLOverride = 50 * time.Millisecond
	headReattach.mu.Lock()
	headReattach.idleSince = time.Now().Add(-100 * time.Millisecond)
	headReattach.mu.Unlock()
	mgr.sweepExpiredLocked(time.Now())
	mgr.mu.Unlock()

	// 2. Trigger Tier-1 global cap eviction: cap=4MB, fill headA (~2MB) and release, then fill headB (~2MB+) so cap evicts headA.
	mgrCap := newS3ReadBufferManager(S3Config{
		ReadBufferSize:        4 * 1024 * 1024,
		ReadAheadSize:         2 * 1024 * 1024,
		ReadBufferMaxBytes:    3 * 1024 * 1024,
		ReadBufferMaxBytesSet: true,
	}, 2*time.Second)
	mgrCap.minThresholdOver = 1024
	mgrCap.graceTTLOverride = 5 * time.Minute

	hA := mgrCap.Acquire(context.Background(), "cap_a.mkv", int64(len(payload)), 0, infoExo, opener)
	if _, err := hA.ReadFullAt(context.Background(), buf, 0, int64(len(payload))); err != nil {
		t.Fatalf("hA.ReadFullAt failed: %v", err)
	}
	// Wait briefly for initial 2MB prefetch span to finish filling so TotalBufferedBytes >= 2MB.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if mgrCap.StatsSnapshot().TotalBufferedBytes >= 2*1024*1024 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mgrCap.Release(hA)

	hB := mgrCap.Acquire(context.Background(), "cap_b.mkv", int64(len(payload)), 0, S3ReadClientInfo{
		ClientIP:  "10.0.0.6",
		UserAgent: "VLC/3.0.20",
		Username:  "vlcuser",
	}, opener)
	if _, err := hB.ReadFullAt(context.Background(), buf, 0, int64(len(payload))); err != nil {
		t.Fatalf("hB.ReadFullAt failed: %v", err)
	}
	deadlineB := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadlineB) {
		mgrCap.EnforceGlobalCap()
		if gt.Snapshot(S3ReadBufferLiveStats{}).S3ReadBuffers.Overall.EvictedCap >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mgrCap.Release(hB)

	snap := gt.Snapshot(mgr.StatsSnapshot())
	s3 := snap.S3ReadBuffers.Overall
	if s3.HoldsStarted < 2 || s3.Reattached != 1 || s3.ReattachedRAMHit != 1 || s3.ExpiredUnused != 1 || s3.EvictedCap < 1 {
		t.Fatalf("Unexpected S3 buffer grace stats: %+v", s3)
	}
	if s3.ReattachGap.Buckets["5-15s"] != 1 {
		t.Fatalf("Expected S3 reattach gap in 5-15s bucket, got %+v", s3.ReattachGap.Buckets)
	}
	if snap.S3ReadBuffers.ByUAFamily["ExoPlayer"].ReattachedRAMHit != 1 {
		t.Fatalf("Expected ExoPlayer S3 breakdown, got %+v", snap.S3ReadBuffers.ByUAFamily)
	}
}

func TestGraceTelemetry_LiveHydrationHolds(t *testing.T) {
	setupIsolatedArbiterEnv(t)
	gt := setupIsolatedGraceTelemetry(t, "")
	GlobalConfig.SetLiveSessionGrace(5 * time.Minute)
	GlobalConfig.MinReadThresholdBytes = 1024
	GlobalConfig.DispatcharrURL = "http://dispatcharr:9191"

	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
	}
	GlobalPrehydrationManager = pm

	// Tight Dispatcharr capacity -> EffectiveLiveSessionGrace caps 5m -> 3s.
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

	targetURL := "http://dispatcharr:9191/proxy/vod/movie/hyd-1"
	key, ext := getCacheKeyAndExt(targetURL)
	fullKey := key + ext
	fs := NewFileCacheState(fullKey, targetURL,
		filepath.Join(GlobalConfig.CacheDir, fullKey),
		filepath.Join(GlobalConfig.TmpDir, fullKey+".part"),
		filepath.Join(GlobalConfig.CacheDir, fullKey+".json"),
		"video/x-matroska", "", "", 10*1024*1024)
	if err := fs.MaterializeDiskFile(); err != nil {
		t.Fatalf("MaterializeDiskFile failed: %v", err)
	}
	payload := make([]byte, 64*1024)
	payload[0] = 'H'
	if _, err := fs.File.WriteAt(payload, 0); err != nil {
		t.Fatalf("fs.File.WriteAt failed: %v", err)
	}
	fs.RangeSet.Add(0, 64*1024)
	fs.DiskRangeSet.Add(0, 64*1024)
	fs.WriterActive = true
	fs.UpstreamStatus = "Downloading"
	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[fullKey] = fs
	GlobalRegistry.Lock.Unlock()

	// 1. Live client disconnects -> HoldStarted + CappedTo3s, then reconnects via NewCacheReader.
	req := httptest.NewRequest(http.MethodGet, "/stream", nil)
	r1 := NewCacheReader(context.Background(), fs, req)
	buf := make([]byte, 2048)
	if _, err := r1.ReadAt(buf, 0); err != nil {
		t.Fatalf("r1.ReadAt failed: %v", err)
	}
	if err := r1.Close(); err != nil {
		t.Fatalf("r1.Close failed: %v", err)
	}

	r2 := NewCacheReader(context.Background(), fs, req)
	if err := r2.Close(); err != nil {
		t.Fatalf("r2.Close failed: %v", err)
	}

	// 2. Expired hold downshifts cleanly.
	fs.Lock.Lock()
	fs.LiveHoldUntil = time.Now().Add(-1 * time.Second)
	fs.IsPrehydrating = false
	fs.IsYielding = false
	fs.IsProbe = false
	fs.Lock.Unlock()
	pm.checkExpiredLiveHolds()

	// 3. P3 capacity preemption via yieldFileForArbiter -> pm.YieldState (must count once, not double-count).
	fs.Lock.Lock()
	fs.IsPrehydrating = false
	fs.IsYielding = false
	fs.LiveHoldStartedAt = time.Now()
	fs.LiveHoldUntil = time.Now().Add(2 * time.Minute)
	fs.Lock.Unlock()
	yieldFileForArbiter(fs, "test P3 preemption")

	// 4. Completion during live hold.
	fs.Lock.Lock()
	fs.IsPrehydrating = false
	fs.IsYielding = false
	fs.LiveHoldStartedAt = time.Now()
	fs.LiveHoldUntil = time.Now().Add(2 * time.Minute)
	fs.RangeSet.Add(0, fs.TotalSize)
	fs.Lock.Unlock()
	commitCompletedFile(fs, nil, nil, false, "[Test]")

	snap := gt.Snapshot(S3ReadBufferLiveStats{})
	lh := snap.LiveHydrations
	if lh.HoldsStarted != 2 || lh.CappedTo3s != 2 || lh.Reconnected != 1 ||
		lh.ExpiredDownshifted != 1 || lh.PreemptedCapacity != 1 || lh.CompletedDuringHold != 1 {
		t.Fatalf("Unexpected live hydration telemetry: %+v", lh)
	}
	if lh.ReconnectGap.Count != 1 {
		t.Fatalf("Expected ReconnectGap.Count=1, got %+v", lh.ReconnectGap)
	}
}

func TestGraceTelemetry_PersistenceCorruptResetAndDebugEndpoints(t *testing.T) {
	tmpDir := setupIsolatedArbiterEnv(t)
	stateDir := filepath.Join(tmpDir, "state")
	GlobalConfig.StateDir = stateDir
	GlobalConfig.SetLiveSessionGrace(90 * time.Second)

	oldGT := GlobalGraceTelemetry
	t.Cleanup(func() {
		globalGraceTelemetryMu.Lock()
		cur := GlobalGraceTelemetry
		GlobalGraceTelemetry = oldGT
		globalGraceTelemetryMu.Unlock()
		if cur != nil {
			cur.Stop()
		}
	})

	InitGraceTelemetry()
	gt := getGraceTelemetry()
	gt.RecordSessionHoldStarted("Roku/DVP-12.5", "alice")
	gt.RecordSessionReconnect("Roku/DVP-12.5", "alice", 18*time.Second)
	gt.RecordS3HoldStarted("Lavf/59.27.100")
	gt.RecordS3Reattach("Lavf/59.27.100", 7*time.Second, true)
	gt.RecordLiveHydrationHoldStarted(false)
	gt.RecordLiveHydrationReconnect(4 * time.Second)

	if err := gt.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	persistFile := filepath.Join(stateDir, "grace_telemetry.json")
	if _, err := os.Stat(persistFile); err != nil {
		t.Fatalf("Expected persisted file %s: %v", persistFile, err)
	}

	origTrackingSince := gt.Snapshot(S3ReadBufferLiveStats{}).TrackingSince

	// Simulate restart by calling InitGraceTelemetry() again.
	InitGraceTelemetry()
	reloaded := getGraceTelemetry().Snapshot(S3ReadBufferLiveStats{})
	if !reloaded.TrackingSince.Equal(origTrackingSince) {
		t.Fatalf("Expected TrackingSince preserved across reload: want %v, got %v", origTrackingSince, reloaded.TrackingSince)
	}
	if reloaded.ConfiguredLiveSessionGraceSec != 90 || reloaded.EffectiveSessionIdleTTLSec != 90 {
		t.Fatalf("Unexpected grace config telemetry: %+v", reloaded)
	}
	if reloaded.Sessions.Overall.Reconnected != 1 ||
		reloaded.Sessions.Overall.ReconnectGap.P50Sec != 18 ||
		reloaded.S3ReadBuffers.Overall.ReattachedRAMHit != 1 ||
		reloaded.LiveHydrations.Reconnected != 1 {
		t.Fatalf("Expected persisted telemetry restored across reload, got %+v", reloaded)
	}

	// Verify /debug/state includes grace_telemetry, while dashboard SSE base map does NOT.
	reqState := httptest.NewRequest(http.MethodGet, "/debug/state", nil)
	recState := httptest.NewRecorder()
	handleDebugState(recState, reqState)
	if recState.Code != http.StatusOK {
		t.Fatalf("Expected 200 from /debug/state, got %d", recState.Code)
	}
	var debugMap map[string]interface{}
	if err := json.Unmarshal(recState.Body.Bytes(), &debugMap); err != nil {
		t.Fatalf("Failed to decode /debug/state: %v", err)
	}
	if _, ok := debugMap["grace_telemetry"]; !ok {
		t.Fatalf("Expected grace_telemetry in /debug/state response")
	}

	sseBase := collectDashboardSnapshot().toBaseMap()
	if _, ok := sseBase["grace_telemetry"]; ok {
		t.Fatalf("Expected grace_telemetry NOT to be included in SSE dashboard base map")
	}

	// Verify GET /debug/grace-telemetry/reset returns 405 and POST resets persisted telemetry.
	recGet := httptest.NewRecorder()
	handleDebugGraceTelemetryReset(recGet, httptest.NewRequest(http.MethodGet, "/debug/grace-telemetry/reset", nil))
	if recGet.Code != http.StatusMethodNotAllowed {
		t.Fatalf("Expected 405 on GET reset, got %d", recGet.Code)
	}

	recPost := httptest.NewRecorder()
	handleDebugGraceTelemetryReset(recPost, httptest.NewRequest(http.MethodPost, "/debug/grace-telemetry/reset", nil))
	if recPost.Code != http.StatusOK {
		t.Fatalf("Expected 200 on POST reset, got %d", recPost.Code)
	}

	InitGraceTelemetry()
	afterReset := getGraceTelemetry().Snapshot(S3ReadBufferLiveStats{})
	if afterReset.Sessions.Overall.Reconnected != 0 || afterReset.S3ReadBuffers.Overall.Reattached != 0 || afterReset.LiveHydrations.Reconnected != 0 {
		t.Fatalf("Expected zeroed telemetry after reset & reload, got %+v", afterReset)
	}

	// Verify corrupt JSON on disk recovers cleanly without failing startup.
	if err := os.WriteFile(persistFile, []byte("{not-valid-json"), 0644); err != nil {
		t.Fatal(err)
	}
	corruptGT := NewGraceTelemetry(persistFile)
	defer corruptGT.Stop()
	if corruptGT.Snapshot(S3ReadBufferLiveStats{}).Sessions.Overall.Reconnected != 0 {
		t.Fatalf("Expected corrupt JSON fallback to start fresh")
	}
}
