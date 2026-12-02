package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestConfigLiveSessionGraceAndLogMaxBytesDefaults(t *testing.T) {
	t.Setenv("LIVE_SESSION_GRACE", "")
	_ = os.Unsetenv("LIVE_SESSION_GRACE")
	t.Setenv("LOG_MAX_BYTES", "")
	_ = os.Unsetenv("LOG_MAX_BYTES")

	cfg := parseConfigFromEnv()
	if cfg.GetLiveSessionGrace() != 5*time.Minute {
		t.Fatalf("Expected default LiveSessionGrace=5m, got %s", cfg.GetLiveSessionGrace())
	}
	if cfg.GetLogMaxBytes() != 10*1024*1024 {
		t.Fatalf("Expected default LogMaxBytes=10MB, got %d", cfg.GetLogMaxBytes())
	}

	t.Setenv("LIVE_SESSION_GRACE", "0s")
	t.Setenv("LOG_MAX_BYTES", "off")
	cfgOff := parseConfigFromEnv()
	if cfgOff.GetLiveSessionGrace() != 0 {
		t.Fatalf("Expected LiveSessionGrace=0 when set to 0s, got %s", cfgOff.GetLiveSessionGrace())
	}
	if cfgOff.GetLogMaxBytes() != 0 {
		t.Fatalf("Expected LogMaxBytes=0 when set to off, got %d", cfgOff.GetLogMaxBytes())
	}
}

func TestS3CacheReaderPromotesPrehydrationAndSkipsMaterializeOnCompleted(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)

	const bucket = "s3-promote-bucket"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	const chunkSize = int64(32 * 1024)
	const totalParts = 4
	totalSize := chunkSize * totalParts
	payload := bytes.Repeat([]byte("S"), int(totalSize))

	tempDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:                  filepath.Join(tempDir, "cache"),
		TmpDir:                    filepath.Join(tempDir, "tmp"),
		StateDir:                  filepath.Join(tempDir, "state"),
		TmpFileMaxBytes:           4 * 1024 * 1024,
		TmpMinDiskFreeBytes:       1024,
		MinReadThresholdBytes:     64 * 1024,
		StorageBackend:            "s3",
		EnableEpisodePrehydration: true,
		S3Config: S3Config{
			Endpoint:             mockS3.URL(),
			Bucket:               bucket,
			Region:               "us-east-1",
			AccessKey:            "test-ak",
			SecretKey:            "test-sk",
			UsePathStyle:         true,
			DisableSSL:           true,
			ChunkSize:            chunkSize,
			UploadConcurrency:    2,
			RecomposeConcurrency: 2,
		},
	}
	_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
	_ = os.MkdirAll(GlobalConfig.StateDir, 0755)

	backend, err := NewS3StorageBackend(GlobalConfig.S3Config)
	if err != nil {
		t.Fatalf("NewS3StorageBackend error: %v", err)
	}
	GlobalStorage = backend
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	setGlobalStorageHealth(nil)

	pm := &PrehydrationManager{
		activePrehydrations: map[string]bool{"s3_prehydrate.mp4": true},
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
	}
	GlobalPrehydrationManager = pm

	// Part A: Active S3 prehydration with chunks 0..1 already in S3 and empty LiveBuffer.
	key := "s3_prehydrate.mp4"
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		off := int64(i) * chunkSize
		if err := backend.UploadChunk(ctx, key, i, bytes.NewReader(payload[off:off+chunkSize]), chunkSize); err != nil {
			t.Fatalf("UploadChunk %d failed: %v", i, err)
		}
	}

	state := NewFileCacheState(key, "http://origin/"+key, "", filepath.Join(GlobalConfig.TmpDir, key+".part"), "", "video/mp4", "", "", totalSize)
	state.Lock.Lock()
	state.IsPrehydrating = true
	state.WriterActive = true
	state.UpstreamStatus = "Prehydrating"
	state.DiskMaterialized = true
	state.RangeSet.Add(0, 2*chunkSize)
	cm := state.ChunkManager
	state.Lock.Unlock()
	if cm == nil {
		t.Fatalf("Expected non-nil ScratchChunkManager in TierS3")
	}
	cm.mu.Lock()
	cm.uploaded[0] = true
	cm.uploaded[1] = true
	cm.mu.Unlock()

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()

	readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRead()
	reader := NewCacheReader(readCtx, state, nil)
	buf := make([]byte, 2*chunkSize)
	if _, err := io.ReadFull(io.NewSectionReader(reader, 0, int64(len(buf))), buf); err != nil {
		reader.Close()
		t.Fatalf("S3 chunk ReadFull failed: %v", err)
	}
	if !bytes.Equal(buf, payload[:2*chunkSize]) {
		reader.Close()
		t.Fatalf("S3 chunk read mismatch")
	}

	state.Lock.Lock()
	stillPre := state.IsPrehydrating
	status := state.UpstreamStatus
	state.Lock.Unlock()
	pm.mu.RLock()
	stillActivePre := pm.activePrehydrations[key]
	pm.mu.RUnlock()
	reader.Close()
	if stillPre {
		t.Fatalf("Expected S3 chunk playback >= MinReadThresholdBytes to clear IsPrehydrating")
	}
	if status != "Downloading" {
		t.Fatalf("Expected UpstreamStatus='Downloading' after S3 priority upgrade with active writer, got %q", status)
	}
	if stillActivePre {
		t.Fatalf("Expected OnPriorityUpgrade to remove %s from activePrehydrations", key)
	}

	// Part B: PromoteToLivePlayback resumes paused ChunkManager uploads when upgrading from Yielding.
	cm.PauseUploads()
	if !cm.uploadsPaused.Load() {
		t.Fatalf("Expected PauseUploads to pause chunk manager")
	}
	state.Lock.Lock()
	state.IsYielding = true
	state.IsPrehydrating = true
	state.WriterActive = true
	state.UpstreamStatus = "Yielding"
	state.Lock.Unlock()
	if !state.PromoteToLivePlayback(false) {
		t.Fatalf("Expected PromoteToLivePlayback to return true from Yielding")
	}
	if cm.uploadsPaused.Load() {
		t.Fatalf("Expected PromoteToLivePlayback to resume paused ChunkManager uploads")
	}
	state.Lock.Lock()
	if state.UpstreamStatus != "Downloading" || state.IsYielding || state.IsPrehydrating {
		t.Fatalf("Unexpected state after PromoteToLivePlayback: status=%q yielding=%v pre=%v",
			state.UpstreamStatus, state.IsYielding, state.IsPrehydrating)
	}
	state.Lock.Unlock()

	// Part C: Completed/recomposed S3 reads must record read accounting without recreating .part on disk.
	sealedKey := "s3_sealed.mp4"
	sealedTmp := filepath.Join(tempDir, "sealed_src.mp4")
	_ = os.WriteFile(sealedTmp, payload, 0644)
	if err := backend.CommitLocalFile(ctx, sealedKey, sealedTmp, FileMeta{TotalSize: totalSize}); err != nil {
		t.Fatalf("CommitLocalFile failed: %v", err)
	}
	sealedPart := filepath.Join(GlobalConfig.TmpDir, sealedKey+".part")
	sealedState := NewFileCacheState(sealedKey, "http://origin/"+sealedKey, "", sealedPart, "", "video/mp4", "", "", totalSize)
	sealedState.RangeSet.Add(0, totalSize)
	sealedState.ChunkManager.mu.Lock()
	sealedState.ChunkManager.recomposed = true
	sealedState.ChunkManager.mu.Unlock()

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[sealedKey] = sealedState
	GlobalRegistry.Lock.Unlock()

	sealedReader := NewCacheReader(readCtx, sealedState, nil)
	sealedBuf := make([]byte, totalSize)
	if _, err := io.ReadFull(io.NewSectionReader(sealedReader, 0, totalSize), sealedBuf); err != nil {
		sealedReader.Close()
		t.Fatalf("Sealed S3 ReadFull failed: %v", err)
	}
	GlobalRegistry.Lock.RLock()
	cc := GlobalRegistry.Connections[sealedReader.clientID]
	inCache := cc != nil && cc.InCache
	GlobalRegistry.Lock.RUnlock()
	sealedReader.Close()

	if !inCache {
		t.Fatalf("Expected sealed S3 read to mark ClientConnection.InCache=true")
	}
	if FileExists(sealedPart) {
		t.Fatalf("Expected completed/recomposed S3 read NOT to recreate %s on disk", sealedPart)
	}
}

func TestLiveSessionGraceAndTwoTierYieldFallback(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)

	tempDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:                      filepath.Join(tempDir, "cache"),
		TmpDir:                        filepath.Join(tempDir, "tmp"),
		StateDir:                      filepath.Join(tempDir, "state"),
		TmpFileMaxBytes:               4 * 1024 * 1024,
		TmpMinDiskFreeBytes:           1024,
		MinReadThresholdBytes:         32 * 1024,
		LiveSessionGrace:              5 * time.Minute,
		PrehydrateCapacityReservation: 1,
		EnableEpisodePrehydration:     true,
		StorageBackend:                "disk",
	}
	_ = os.MkdirAll(GlobalConfig.CacheDir, 0755)
	_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
	_ = os.MkdirAll(GlobalConfig.StateDir, 0755)
	GlobalStorage = NewLocalStorageBackend(GlobalConfig.CacheDir, GlobalConfig.TmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	setGlobalStorageHealth(nil)

	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
	}
	GlobalPrehydrationManager = pm

	// 1. Confirmed live playback disconnect holds LiveHoldUntil without immediate downshift.
	liveKey := "grace_live.mp4"
	liveState := NewFileCacheState(liveKey, "http://origin/"+liveKey, filepath.Join(GlobalConfig.CacheDir, liveKey), filepath.Join(GlobalConfig.TmpDir, liveKey+".part"), "", "video/mp4", "", "", 512*1024)
	if err := liveState.MaterializeDiskFile(); err != nil {
		t.Fatalf("MaterializeDiskFile error: %v", err)
	}
	liveData := bytes.Repeat([]byte("G"), 64*1024)
	if _, err := liveState.File.WriteAt(liveData, 0); err != nil {
		t.Fatalf("WriteAt error: %v", err)
	}
	liveState.RangeSet.Add(0, int64(len(liveData)))
	liveState.DiskRangeSet.Add(0, int64(len(liveData)))
	liveState.WriterActive = true
	liveState.UpstreamStatus = "Downloading"

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[liveKey] = liveState
	GlobalRegistry.Lock.Unlock()

	r1 := NewCacheReader(context.Background(), liveState, nil)
	buf := make([]byte, 64*1024)
	if _, err := io.ReadFull(io.NewSectionReader(r1, 0, int64(len(buf))), buf); err != nil {
		r1.Close()
		t.Fatalf("ReadFull failed: %v", err)
	}
	r1.Close()

	liveState.Lock.Lock()
	holdUntil := liveState.LiveHoldUntil
	isPre := liveState.IsPrehydrating
	liveState.Lock.Unlock()
	if isPre {
		t.Fatalf("Expected LiveSessionGrace to keep IsPrehydrating=false immediately after live client disconnect")
	}
	if holdUntil.IsZero() || time.Until(holdUntil) < 4*time.Minute {
		t.Fatalf("Expected LiveHoldUntil ~5m in the future, got %v", holdUntil)
	}

	// Idle ClientSession must stay visible in GetActiveSessions during LiveSessionGrace (> 120s).
	GlobalRegistry.Lock.Lock()
	for _, sess := range GlobalRegistry.Sessions {
		sess.LastActive = time.Now().Add(-3 * time.Minute)
	}
	GlobalRegistry.Lock.Unlock()
	sessions := GlobalRegistry.GetActiveSessions()
	if len(sessions) != 1 || sessions[0].Key != liveKey {
		t.Fatalf("Expected idle ClientSession to remain active within 5m LiveSessionGrace, got %+v", sessions)
	}

	// Reconnecting within grace clears LiveHoldUntil.
	r2 := NewCacheReader(context.Background(), liveState, nil)
	liveState.Lock.Lock()
	clearedOnReconnect := liveState.LiveHoldUntil.IsZero()
	liveState.Lock.Unlock()
	if !clearedOnReconnect {
		r2.Close()
		t.Fatalf("Expected reconnecting reader to clear LiveHoldUntil")
	}
	r2.Close()

	// 2. <5MB probe on unmaterialized file must NEVER receive a live session hold.
	probeKey := "probe_only.mp4"
	probeState := NewFileCacheState(probeKey, "http://origin/"+probeKey, filepath.Join(GlobalConfig.CacheDir, probeKey), filepath.Join(GlobalConfig.TmpDir, probeKey+".part"), "", "video/mp4", "", "", 512*1024)
	probeState.RangeSet.Add(0, 8*1024)
	probeState.LiveBuffer.PutSlice(0, bytes.Repeat([]byte("P"), 8*1024), false)
	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[probeKey] = probeState
	GlobalRegistry.Lock.Unlock()

	probeReader := NewCacheReader(context.Background(), probeState, nil)
	smallBuf := make([]byte, 4*1024)
	if _, err := probeReader.ReadAt(smallBuf, 0); err != nil {
		probeReader.Close()
		t.Fatalf("Probe ReadAt error: %v", err)
	}
	probeReader.Close()

	probeState.Lock.Lock()
	if !probeState.IsProbe || !probeState.IsPrehydrating || !probeState.LiveHoldUntil.IsZero() {
		t.Fatalf("Expected <5MB probe to stay gated without LiveHoldUntil (IsProbe=%v IsPre=%v Hold=%v)",
			probeState.IsProbe, probeState.IsPrehydrating, probeState.LiveHoldUntil)
	}
	probeState.Lock.Unlock()
	GlobalRegistry.Lock.Lock()
	delete(GlobalRegistry.Files, probeKey)
	GlobalRegistry.Lock.Unlock()

	// 3. Expiring LiveHoldUntil transitions liveState to Prehydrating via checkExpiredLiveHolds.
	liveState.Lock.Lock()
	liveState.LiveHoldUntil = time.Now().Add(-1 * time.Second)
	liveState.Lock.Unlock()
	pm.latestCapacity = &ProviderCapacityReport{Status: "ok", TotalMaxStreams: 3, TotalActiveStreams: 1, TotalAvailableStreams: 2}
	pm.checkExpiredLiveHolds()

	liveState.Lock.Lock()
	if !liveState.IsPrehydrating || !liveState.LiveHoldUntil.IsZero() || liveState.UpstreamStatus != "Prehydrating" {
		t.Fatalf("Expected checkExpiredLiveHolds to downshift to Prehydrating, got pre=%v hold=%v status=%q",
			liveState.IsPrehydrating, liveState.LiveHoldUntil, liveState.UpstreamStatus)
	}
	liveState.Lock.Unlock()

	// 4. Two-tier yield fallback in checkYieldConditions:
	//    a) 0-socket grace-held files must NOT count as hasActiveVODPlayback when LiveStreams==0.
	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files = make(map[string]*FileCacheState)
	GlobalRegistry.Lock.Unlock()

	heldOld := NewFileCacheState("held_old.mp4", "http://origin/held_old.mp4", "", filepath.Join(GlobalConfig.TmpDir, "held_old.mp4.part"), "", "video/mp4", "", "", 1024*1024)
	heldOld.WriterActive = true
	heldOld.UpstreamStatus = "Downloading"
	heldOld.LiveHoldUntil = time.Now().Add(1 * time.Minute)

	heldNew := NewFileCacheState("held_new.mp4", "http://origin/held_new.mp4", "", filepath.Join(GlobalConfig.TmpDir, "held_new.mp4.part"), "", "video/mp4", "", "", 1024*1024)
	heldNew.WriterActive = true
	heldNew.UpstreamStatus = "Downloading"
	heldNew.LiveHoldUntil = time.Now().Add(4 * time.Minute)

	preState := NewFileCacheState("pre_t1.mp4", "http://origin/pre_t1.mp4", "", filepath.Join(GlobalConfig.TmpDir, "pre_t1.mp4.part"), "", "video/mp4", "", "", 1024*1024)
	preState.WriterActive = true
	preState.IsPrehydrating = true
	preState.UpstreamStatus = "Prehydrating"

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[heldOld.Key] = heldOld
	GlobalRegistry.Files[heldNew.Key] = heldNew
	GlobalRegistry.Files[preState.Key] = preState
	GlobalRegistry.Lock.Unlock()

	zeroLive := 0
	pm.latestCapacity = &ProviderCapacityReport{
		Status:                "ok",
		TotalMaxStreams:       3,
		TotalActiveStreams:    3,
		TotalAvailableStreams: 0,
		LiveStreams:           &zeroLive,
		LiveClients:           0,
	}
	pm.checkYieldConditions()
	if preState.IsYielding || heldOld.IsYielding || heldNew.IsYielding {
		t.Fatalf("Expected 0-socket grace-held files NOT to trigger yield against themselves when LiveStreams=0")
	}

	//    b) When 1 live stream arrives (neededToYield=1), Tier-1 preState yields first.
	oneLive := 1
	pm.latestCapacity.LiveStreams = &oneLive
	pm.checkYieldConditions()
	if !preState.IsYielding || heldOld.IsYielding || heldNew.IsYielding {
		t.Fatalf("Expected Tier-1 prehydration to yield before Tier-2 grace-held files (pre=%v old=%v new=%v)",
			preState.IsYielding, heldOld.IsYielding, heldNew.IsYielding)
	}

	//    c) When capacity is still tight with only grace-held files left, oldest-idle (earliest LiveHoldUntil) yields first.
	pm.checkYieldConditions()
	if !heldOld.IsYielding || heldNew.IsYielding {
		t.Fatalf("Expected oldest-idle Tier-2 held file to yield next (heldOld=%v heldNew=%v)",
			heldOld.IsYielding, heldNew.IsYielding)
	}
}

func TestHybridDemoterOperationalAndS3ChunkLogs(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)

	const bucket = "demote-logs-bucket"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	root := t.TempDir()
	cacheDir := filepath.Join(root, "cache")
	tmpDir := filepath.Join(root, "tmp")
	stateDir := filepath.Join(root, "state")
	_ = os.MkdirAll(cacheDir, 0755)
	_ = os.MkdirAll(tmpDir, 0755)
	_ = os.MkdirAll(stateDir, 0755)

	cfg := &Config{
		StorageBackend:        "hybrid",
		CacheDir:              cacheDir,
		TmpDir:                tmpDir,
		StateDir:              stateDir,
		CacheMaxBytes:         120 * 1024, // 120KB L1 cap
		CacheMaxItemPct:       100,
		HybridDemoteThreshold: 50, // 60KB target
		S3Config: S3Config{
			Endpoint:             mockS3.URL(),
			Bucket:               bucket,
			Region:               "us-east-1",
			AccessKey:            "ak",
			SecretKey:            "sk",
			UsePathStyle:         true,
			DisableSSL:           true,
			ChunkSize:            32 * 1024, // 96KB -> 3 multipart parts
			UploadConcurrency:    2,
			RecomposeConcurrency: 2,
		},
	}
	GlobalConfig = cfg

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3b, err := NewS3StorageBackend(cfg.S3Config)
	if err != nil {
		t.Fatalf("NewS3StorageBackend error: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3b)
	GlobalStorage = tiered
	setGlobalStorageHealth(nil)

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))

	// Write a 96KB local L1 asset (> 60KB threshold -> triggers 3-part S3 demotion)
	key := "demote_logged.mkv"
	data := bytes.Repeat([]byte("D"), 96*1024)
	tmpPart := filepath.Join(tmpDir, key+".part")
	_ = os.WriteFile(tmpPart, data, 0644)
	meta := FileMeta{
		URL:           "http://origin/" + key,
		TotalSize:     int64(len(data)),
		ContentType:   "video/x-matroska",
		LastValidated: time.Now().Add(-10 * time.Minute).Unix(),
		Completed:     true,
	}
	if err := local.CommitLocalFile(context.Background(), key, tmpPart, meta); err != nil {
		t.Fatalf("CommitLocalFile error: %v", err)
	}
	idx.RecordCommitForTier(key, meta, IndexTierDisk)

	demoter := NewHybridDemoter(tiered, idx, reg, cfg)
	defer demoter.Stop()

	var logBuf safeBuffer
	prevOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(prevOut)

	demoted, freed, err := demoter.RunDemotionPass(context.Background())
	if err != nil {
		t.Fatalf("RunDemotionPass error: %v", err)
	}
	if demoted != 1 || freed != int64(len(data)) {
		t.Fatalf("Expected demoted=1 freed=%d, got demoted=%d freed=%d", len(data), demoted, freed)
	}

	logs := logBuf.String()
	expected := []string{
		"[HybridDemoter] Starting demotion pass:",
		"[HybridDemoter] Demoting " + key,
		"[S3/Demote] Starting multipart upload for vod/" + key,
		"[S3/Demote] Uploaded part ",
		"(3/3 complete)",
		"[S3/Demote] Completed multipart upload for vod/" + key,
		"[HybridDemoter] Removed local L1 copy of " + key,
	}
	for _, want := range expected {
		if !strings.Contains(logs, want) {
			t.Errorf("Expected log output to contain %q.\nFull logs:\n%s", want, logs)
		}
	}
}

func TestLogBrokerDiskPersistenceRotationAndSSEReplay(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)

	stateDir := t.TempDir()
	logPath := filepath.Join(stateDir, "skimmarr.log")
	const maxBytes = int64(2048)

	lb1 := NewLogBroker(io.Discard, logPath, maxBytes, 50)
	for i := 1; i <= 80; i++ {
		msg := fmt.Sprintf("2026/12/02 11:00:%02d [Test] Persistent operational log entry #%03d padding-0123456789abcdef\n", i%60, i)
		if _, err := lb1.Write([]byte(msg)); err != nil {
			t.Fatalf("LogBroker Write failed: %v", err)
		}
	}
	lb1.Stop()

	var totalSize int64
	for _, p := range []string{logPath, logPath + ".1"} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("Expected rotated/active log file %s to exist: %v", p, err)
		}
		totalSize += info.Size()
	}
	if totalSize == 0 || totalSize > maxBytes {
		t.Fatalf("Expected combined log size in (0, %d], got %d", maxBytes, totalSize)
	}

	// Simulate container restart by creating a new LogBroker against the same logPath.
	lb2 := NewLogBroker(io.Discard, logPath, maxBytes, 50)
	defer lb2.Stop()
	hist := lb2.SnapshotHistory()
	if len(hist) == 0 {
		t.Fatalf("Expected restarted LogBroker to seed history from disk")
	}
	if !strings.Contains(hist[len(hist)-1], "#080") {
		t.Fatalf("Expected newest persisted line #080 at tail of SnapshotHistory, got %q", hist[len(hist)-1])
	}
	for i := 1; i < len(hist); i++ {
		if hist[i-1] >= hist[i] {
			t.Fatalf("Expected chronological order in reloaded history: %q before %q", hist[i-1], hist[i])
		}
	}

	// Verify /dashboard/sse emits event: log_history with persisted lines upon connect.
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	GlobalConfig = &Config{StateDir: stateDir}
	GlobalLogBroker = lb2

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/dashboard/sse", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	go func() {
		time.Sleep(40 * time.Millisecond)
		cancel()
	}()
	handleSSE(rec, req)

	body := rec.Body.String()
	if !strings.Contains(body, "event: log_history\ndata: ") {
		t.Fatalf("Expected SSE output to emit event: log_history, got:\n%s", body)
	}
	if !strings.Contains(body, "event: state\ndata: ") {
		t.Fatalf("Expected SSE output to emit event: state, got:\n%s", body)
	}

	// Parse the log_history payload to confirm valid JSON array matching SnapshotHistory.
	idx := strings.Index(body, "event: log_history\ndata: ")
	lineStart := idx + len("event: log_history\ndata: ")
	lineEnd := strings.Index(body[lineStart:], "\n")
	if lineEnd <= 0 {
		t.Fatalf("Malformed log_history SSE event")
	}
	var replayed []string
	if err := json.Unmarshal([]byte(body[lineStart:lineStart+lineEnd]), &replayed); err != nil {
		t.Fatalf("Failed to parse log_history JSON: %v", err)
	}
	if len(replayed) != len(hist) || !strings.Contains(replayed[len(replayed)-1], "#080") {
		t.Fatalf("Unexpected replayed history: got %d items (want %d), last=%v", len(replayed), len(hist), replayed)
	}
}

func TestConfigEnableTailPrefetchDefaultAndParsing(t *testing.T) {
	t.Setenv("ENABLE_TAIL_PREFETCH", "")
	_ = os.Unsetenv("ENABLE_TAIL_PREFETCH")

	cfg := parseConfigFromEnv()
	if cfg.GetEnableTailPrefetch() {
		t.Fatalf("Expected default EnableTailPrefetch=false, got true")
	}

	var nilCfg *Config
	if nilCfg.GetEnableTailPrefetch() {
		t.Fatalf("Expected nil Config.GetEnableTailPrefetch()=false")
	}

	t.Setenv("ENABLE_TAIL_PREFETCH", "true")
	cfgEnabled := parseConfigFromEnv()
	if !cfgEnabled.GetEnableTailPrefetch() {
		t.Fatalf("Expected EnableTailPrefetch=true when ENABLE_TAIL_PREFETCH=true")
	}
}

func stopTestCoordinator(t *testing.T, state *FileCacheState) {
	t.Helper()
	if state == nil {
		return
	}
	CancelCoordinator(state)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		state.Lock.Lock()
		writerActive := state.WriterActive
		state.Lock.Unlock()
		state.WorkersLock.Lock()
		activeWorkers := len(state.ActiveWorkers)
		state.WorkersLock.Unlock()
		if !writerActive && activeWorkers == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTailPrefetchGatingUnifiedWorkerAndHTTP200Handling(t *testing.T) {
	t.Run("DefaultOff_MultiWorkerDemandOnly", func(t *testing.T) {
		saveAndRestoreResilienceGlobals(t)

		tempDir := t.TempDir()
		GlobalConfig = &Config{
			CacheDir:              filepath.Join(tempDir, "cache"),
			TmpDir:                filepath.Join(tempDir, "tmp"),
			StateDir:              filepath.Join(tempDir, "state"),
			CacheMaxBytes:         1024 * 1024 * 1024,
			CacheMaxItemPct:       100,
			CacheMinDiskFreeBytes: 1,
			TmpFileMaxBytes:       8 * 1024 * 1024,
			TmpMinDiskFreeBytes:   1,
			MaxUpstreamWorkers:    2,
			EnableTailPrefetch:    false,
			ClientHydrationWait:   0,
			SchedulerMinTime:      50 * time.Millisecond,
			MinReadThresholdBytes: 5 * 1024 * 1024,
			StorageBackend:        "disk",
		}
		_ = os.MkdirAll(GlobalConfig.CacheDir, 0755)
		_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
		_ = os.MkdirAll(GlobalConfig.StateDir, 0755)
		GlobalStorage = NewLocalStorageBackend(GlobalConfig.CacheDir, GlobalConfig.TmpDir)
		GlobalRegistry = &CacheRegistry{
			Files:       make(map[string]*FileCacheState),
			Connections: make(map[string]*ClientConnection),
		}
		setGlobalStorageHealth(nil)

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

		var mu sync.Mutex
		var requestedRanges []string
		releaseFirst := make(chan struct{})
		var releaseOnce sync.Once
		closeFirst := func() { releaseOnce.Do(func() { close(releaseFirst) }) }

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rng := r.Header.Get("Range")
			mu.Lock()
			requestedRanges = append(requestedRanges, rng)
			mu.Unlock()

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
			select {
			case <-releaseFirst:
			case <-r.Context().Done():
			}
		}))
		defer ts.Close()
		defer closeFirst()

		key := "default_off.mp4"
		state := NewFileCacheState(key, ts.URL, filepath.Join(GlobalConfig.CacheDir, key), filepath.Join(GlobalConfig.TmpDir, key+".part"), filepath.Join(GlobalConfig.CacheDir, key+".json"), "video/mp4", "", "", totalSize)
		GlobalRegistry.Lock.Lock()
		GlobalRegistry.Files[key] = state
		GlobalRegistry.Lock.Unlock()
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

		mu.Lock()
		beforeCount := len(requestedRanges)
		beforeRanges := append([]string(nil), requestedRanges...)
		mu.Unlock()
		if beforeCount != 1 {
			t.Fatalf("Expected no speculative tail request when ENABLE_TAIL_PREFETCH=false, got %d requests: %v", beforeCount, beforeRanges)
		}
		if state.RangeSet.Contains(moovOffset) {
			t.Fatalf("Expected moov offset %d NOT to be speculatively fetched when ENABLE_TAIL_PREFETCH=false", moovOffset)
		}

		// Demand-driven seek to moovOffset spawns Worker 2 and serves exact marker bytes.
		moovBuf := make([]byte, 12)
		if _, err := io.ReadFull(io.NewSectionReader(reader, moovOffset, int64(len(moovBuf))), moovBuf); err != nil {
			t.Fatalf("Demand-driven moov read failed: %v", err)
		}
		if !bytes.Equal(moovBuf[8:12], moovMarker) {
			t.Fatalf("Expected moov marker %x, got %x", moovMarker, moovBuf[8:12])
		}
	})

	t.Run("FrontCues_SpawnsRegularWorkerAndDropsClampedFirst", func(t *testing.T) {
		saveAndRestoreResilienceGlobals(t)

		tempDir := t.TempDir()
		GlobalConfig = &Config{
			CacheDir:              filepath.Join(tempDir, "cache"),
			TmpDir:                filepath.Join(tempDir, "tmp"),
			StateDir:              filepath.Join(tempDir, "state"),
			CacheMaxBytes:         1024 * 1024 * 1024,
			CacheMaxItemPct:       100,
			CacheMinDiskFreeBytes: 1,
			TmpFileMaxBytes:       64 * 1024 * 1024,
			TmpMinDiskFreeBytes:   1,
			MaxUpstreamWorkers:    2,
			EnableTailPrefetch:    true,
			ClientHydrationWait:   0,
			SchedulerMinTime:      50 * time.Millisecond,
			MinReadThresholdBytes: 5 * 1024 * 1024,
			StorageBackend:        "disk",
		}
		_ = os.MkdirAll(GlobalConfig.CacheDir, 0755)
		_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
		_ = os.MkdirAll(GlobalConfig.StateDir, 0755)
		GlobalStorage = NewLocalStorageBackend(GlobalConfig.CacheDir, GlobalConfig.TmpDir)
		GlobalRegistry = &CacheRegistry{
			Files:       make(map[string]*FileCacheState),
			Connections: make(map[string]*ClientConnection),
		}
		setGlobalStorageHealth(nil)

		const totalSize = int64(40 * 1024 * 1024)
		const cuesRelOffset = int64(512 * 1024) // >39MB remaining (>32MB legacy cap, uncapped regular worker)
		headerData, cuesAbsOffset := buildTestNonFaststartMkvHeader(totalSize, cuesRelOffset, 256*1024)
		cuesMarker := []byte{0x1C, 0x53, 0xBB, 0x6B, 0xDE, 0xAD, 0xBE, 0xEF}
		cuesBurst := make([]byte, 64*1024)
		copy(cuesBurst, cuesMarker)

		var mu sync.Mutex
		var requestedRanges []string
		cuesReqSeen := make(chan struct{})
		var cuesOnce sync.Once
		releaseWorker2 := make(chan struct{})
		var releaseW2Once sync.Once
		closeWorker2 := func() { releaseW2Once.Do(func() { close(releaseWorker2) }) }

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rng := r.Header.Get("Range")
			mu.Lock()
			requestedRanges = append(requestedRanges, rng)
			mu.Unlock()

			var start int64
			_, _ = fmt.Sscanf(rng, "bytes=%d-", &start)

			if start == 0 {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", totalSize-1, totalSize))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", totalSize))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(headerData)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}

				// Wait until Worker 2 spawns at cuesAbsOffset and clamps Worker 1's targetEndOffset.
				select {
				case <-cuesReqSeen:
				case <-r.Context().Done():
					return
				}

				sent := int64(len(headerData))
				streamEnd := cuesAbsOffset + 128*1024
				zeroBuf := make([]byte, 32*1024)
				for sent < streamEnd {
					select {
					case <-r.Context().Done():
						return
					default:
					}
					n := int64(len(zeroBuf))
					if sent+n > streamEnd {
						n = streamEnd - sent
					}
					if _, werr := w.Write(zeroBuf[:n]); werr != nil {
						return
					}
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
					sent += n
				}
				return
			}

			if start == cuesAbsOffset {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", cuesAbsOffset, totalSize-1, totalSize))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", totalSize-cuesAbsOffset))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(cuesBurst)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				cuesOnce.Do(func() { close(cuesReqSeen) })
				select {
				case <-releaseWorker2:
				case <-r.Context().Done():
				}
				return
			}

			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, totalSize-1, totalSize))
			w.WriteHeader(http.StatusPartialContent)
			select {
			case <-releaseWorker2:
			case <-r.Context().Done():
			}
		}))

		key := "front_cues_regular_worker.mkv"
		state := NewFileCacheState(key, ts.URL, filepath.Join(GlobalConfig.CacheDir, key), filepath.Join(GlobalConfig.TmpDir, key+".part"), filepath.Join(GlobalConfig.CacheDir, key+".json"), "video/x-matroska", "", "", totalSize)
		GlobalRegistry.Lock.Lock()
		GlobalRegistry.Files[key] = state
		GlobalRegistry.Lock.Unlock()
		defer func() {
			closeWorker2()
			stopTestCoordinator(t, state)
			ts.Close()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reader := NewCacheReader(ctx, state, nil)
		defer reader.Close()
		StartCoordinator(state, nil)

		hdrBuf := make([]byte, 1024)
		if _, err := io.ReadFull(io.NewSectionReader(reader, 0, int64(len(hdrBuf))), hdrBuf); err != nil {
			t.Fatalf("Initial read failed: %v", err)
		}

		select {
		case <-cuesReqSeen:
		case <-time.After(3 * time.Second):
			mu.Lock()
			reqs := append([]string(nil), requestedRanges...)
			mu.Unlock()
			t.Fatalf("Expected regular Worker 2 to request Cues offset %d (>32MB remaining); requests=%v", cuesAbsOffset, reqs)
		}

		// Reading cuesMarker at cuesAbsOffset succeeds and returns exact bytes.
		gotCues := make([]byte, len(cuesMarker))
		if _, err := io.ReadFull(io.NewSectionReader(reader, cuesAbsOffset, int64(len(gotCues))), gotCues); err != nil {
			t.Fatalf("Reading Cues marker at %d failed: %v", cuesAbsOffset, err)
		}
		if !bytes.Equal(gotCues, cuesMarker) {
			t.Fatalf("Cues marker mismatch: got %x want %x", gotCues, cuesMarker)
		}

		// Verify Worker 1 finishes [0, cuesAbsOffset) and drops cleanly while regular Worker 2 remains active.
		deadline := time.Now().Add(3 * time.Second)
		droppedCleanly := false
		var lastCount int
		var lastStarts []int64
		for time.Now().Before(deadline) {
			state.WorkersLock.Lock()
			lastCount = len(state.ActiveWorkers)
			lastStarts = lastStarts[:0]
			for _, w := range state.ActiveWorkers {
				if w != nil {
					lastStarts = append(lastStarts, w.startOffset)
				}
			}
			state.WorkersLock.Unlock()
			if lastCount == 1 && len(lastStarts) == 1 && lastStarts[0] == cuesAbsOffset {
				droppedCleanly = true
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !droppedCleanly {
			t.Fatalf("Expected clamped Worker 1 to exit leaving only regular Worker 2 at %d; activeCount=%d starts=%v", cuesAbsOffset, lastCount, lastStarts)
		}
	})

	t.Run("HTTP200IgnoredRange_SecondaryWorkerAbortsCleanly", func(t *testing.T) {
		saveAndRestoreResilienceGlobals(t)

		tempDir := t.TempDir()
		GlobalConfig = &Config{
			CacheDir:              filepath.Join(tempDir, "cache"),
			TmpDir:                filepath.Join(tempDir, "tmp"),
			StateDir:              filepath.Join(tempDir, "state"),
			CacheMaxBytes:         1024 * 1024 * 1024,
			CacheMaxItemPct:       100,
			CacheMinDiskFreeBytes: 1,
			TmpFileMaxBytes:       8 * 1024 * 1024,
			TmpMinDiskFreeBytes:   1,
			MaxUpstreamWorkers:    2,
			EnableTailPrefetch:    true,
			MinReadThresholdBytes: 5 * 1024 * 1024,
			StorageBackend:        "disk",
		}
		_ = os.MkdirAll(GlobalConfig.CacheDir, 0755)
		_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
		_ = os.MkdirAll(GlobalConfig.StateDir, 0755)
		GlobalStorage = NewLocalStorageBackend(GlobalConfig.CacheDir, GlobalConfig.TmpDir)
		GlobalRegistry = &CacheRegistry{
			Files:       make(map[string]*FileCacheState),
			Connections: make(map[string]*ClientConnection),
		}
		setGlobalStorageHealth(nil)

		const mdatSize = int64(1536 * 1024)
		ftyp := buildMp4Box("ftyp", 16, 8)
		mdat := buildMp4Box("mdat", mdatSize, 0)
		moovOffset := int64(len(ftyp)) + mdatSize
		const moovBody = 256 * 1024
		totalSize := moovOffset + 8 + moovBody

		headerBurst := make([]byte, 256*1024)
		copy(headerBurst[0:], ftyp)
		copy(headerBurst[len(ftyp):], mdat)

		var mu sync.Mutex
		var requestedRanges []string
		tailReqCount := 0
		releaseFirst := make(chan struct{})
		var releaseOnce sync.Once
		closeFirst := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
		defer closeFirst()

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rng := r.Header.Get("Range")
			mu.Lock()
			requestedRanges = append(requestedRanges, rng)
			isTailReq := strings.HasPrefix(rng, fmt.Sprintf("bytes=%d-", moovOffset))
			if isTailReq {
				tailReqCount++
			}
			mu.Unlock()

			if strings.HasPrefix(rng, "bytes=0-") {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", totalSize-1, totalSize))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", totalSize))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(headerBurst)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				select {
				case <-releaseFirst:
				case <-r.Context().Done():
				}
				return
			}

			// Upstream ignores Range header and returns 200 OK starting from byte 0.
			w.Header().Set("Content-Length", fmt.Sprintf("%d", 64*1024))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bytes.Repeat([]byte{0xAA}, 64*1024))
		}))
		defer ts.Close()

		key := "http200_tail.mp4"
		state := NewFileCacheState(key, ts.URL, filepath.Join(GlobalConfig.CacheDir, key), filepath.Join(GlobalConfig.TmpDir, key+".part"), filepath.Join(GlobalConfig.CacheDir, key+".json"), "video/mp4", "", "", totalSize)
		GlobalRegistry.Lock.Lock()
		GlobalRegistry.Files[key] = state
		GlobalRegistry.Lock.Unlock()
		defer func() {
			closeFirst()
			stopTestCoordinator(t, state)
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reader := NewCacheReader(ctx, state, nil)
		defer reader.Close()
		StartCoordinator(state, nil)

		hdrBuf := make([]byte, 1024)
		if _, err := io.ReadFull(io.NewSectionReader(reader, 0, int64(len(hdrBuf))), hdrBuf); err != nil {
			t.Fatalf("Initial read failed: %v", err)
		}

		// Wait for helper request to be sent and aborted on HTTP 200.
		deadline := time.Now().Add(3 * time.Second)
		helperDone := false
		for time.Now().Before(deadline) {
			mu.Lock()
			tCount := tailReqCount
			mu.Unlock()
			state.WorkersLock.Lock()
			active := len(state.ActiveWorkers)
			state.WorkersLock.Unlock()
			if tCount >= 1 && active == 1 {
				helperDone = true
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !helperDone {
			mu.Lock()
			reqs := append([]string(nil), requestedRanges...)
			mu.Unlock()
			t.Fatalf("Expected tail helper to attempt once and abort cleanly on HTTP 200; requests=%v", reqs)
		}

		time.Sleep(100 * time.Millisecond)
		mu.Lock()
		finalTailCount := tailReqCount
		mu.Unlock()
		if finalTailCount != 1 {
			t.Fatalf("Expected tail helper NOT to retry repeatedly on HTTP 200, got %d requests", finalTailCount)
		}
		if state.RangeSet.Contains(moovOffset) {
			t.Fatalf("Expected byte-0 payload NOT to be written at moovOffset %d after HTTP 200 rejection", moovOffset)
		}
	})
}

func TestSingleWorkerLivePromotionGraceAndStarvationSeek(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)

	tempDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:                      filepath.Join(tempDir, "cache"),
		TmpDir:                        filepath.Join(tempDir, "tmp"),
		StateDir:                      filepath.Join(tempDir, "state"),
		CacheMaxBytes:                 1024 * 1024 * 1024,
		CacheMaxItemPct:               100,
		CacheMinDiskFreeBytes:         1,
		TmpFileMaxBytes:               8 * 1024 * 1024,
		TmpMinDiskFreeBytes:           1,
		MaxUpstreamWorkers:            1,
		EnableTailPrefetch:            true, // Must still stay disabled at MaxUpstreamWorkers=1
		EnableEpisodePrehydration:     true,
		PrehydrateCapacityReservation: 1,
		LiveSessionGrace:              5 * time.Minute,
		MinReadThresholdBytes:         64 * 1024,
		ClientHydrationWait:           0,
		SchedulerMinTime:              50 * time.Millisecond,
		StorageBackend:                "disk",
	}
	_ = os.MkdirAll(GlobalConfig.CacheDir, 0755)
	_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
	_ = os.MkdirAll(GlobalConfig.StateDir, 0755)
	GlobalStorage = NewLocalStorageBackend(GlobalConfig.CacheDir, GlobalConfig.TmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	setGlobalStorageHealth(nil)

	key := "single_worker_grace_seek.mkv"
	pm := &PrehydrationManager{
		activePrehydrations: map[string]bool{key: true},
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
		latestCapacity: &ProviderCapacityReport{
			Status:                 "ok",
			TotalMaxStreams:        2,
			TotalActiveStreams:     1,
			TotalAvailableStreams:  1,
			TargetAvailableStreams: 1,
		},
	}
	GlobalPrehydrationManager = pm

	const totalSize = int64(2 * 1024 * 1024)
	const cuesRelOffset = int64(1500000)
	headerData, cuesAbsOffset := buildTestNonFaststartMkvHeader(totalSize, cuesRelOffset, 256*1024)
	payload := make([]byte, totalSize)
	copy(payload, headerData)
	cuesBytes := []byte{0x1C, 0x53, 0xBB, 0x6B, 0x11, 0x22, 0x33, 0x44}
	copy(payload[cuesAbsOffset:], cuesBytes)

	var mu sync.Mutex
	var requestedRanges []string
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	closeFirst := func() { releaseOnce.Do(func() { close(releaseFirst) }) }

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		mu.Lock()
		requestedRanges = append(requestedRanges, rng)
		mu.Unlock()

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
		_, _ = w.Write(payload[start : start+sendLen])
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-releaseFirst:
		case <-r.Context().Done():
		}
	}))
	defer ts.Close()
	defer closeFirst()

	state := NewFileCacheState(key, ts.URL, filepath.Join(GlobalConfig.CacheDir, key), filepath.Join(GlobalConfig.TmpDir, key+".part"), filepath.Join(GlobalConfig.CacheDir, key+".json"), "video/x-matroska", "", "", totalSize)
	state.IsPrehydrating = true
	state.UpstreamStatus = "Prehydrating"
	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()
	defer stopTestCoordinator(t, state)

	StartCoordinator(state, nil)

	// Step 1: Client 1 reads >= 64KB, promoting Prehydrating -> live playback with 1 worker and no inline tail prefetch.
	ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel1()
	r1 := NewCacheReader(ctx1, state, nil)
	buf1 := make([]byte, 128*1024)
	if _, err := io.ReadFull(io.NewSectionReader(r1, 0, int64(len(buf1))), buf1); err != nil {
		r1.Close()
		t.Fatalf("Client 1 ReadFull failed: %v", err)
	}

	state.Lock.Lock()
	stillPre := state.IsPrehydrating
	status := state.UpstreamStatus
	state.Lock.Unlock()
	if stillPre || status != "Downloading" {
		r1.Close()
		t.Fatalf("Expected live promotion to Downloading (IsPrehydrating=false), got pre=%v status=%q", stillPre, status)
	}

	// Step 2: Client 1 closes -> LiveSessionGrace holds door open (no immediate OnDownshift).
	r1.Close()
	time.Sleep(120 * time.Millisecond)

	mu.Lock()
	reqsBeforeSeek := append([]string(nil), requestedRanges...)
	mu.Unlock()
	if len(reqsBeforeSeek) != 1 {
		t.Fatalf("Expected only 1 upstream request prior to player seek in single-worker mode, got %v", reqsBeforeSeek)
	}

	state.Lock.Lock()
	isPreAfterClose := state.IsPrehydrating
	holdUntil := state.LiveHoldUntil
	writerActive := state.WriterActive
	state.Lock.Unlock()
	if isPreAfterClose || holdUntil.IsZero() || !writerActive {
		t.Fatalf("Expected active live grace hold after disconnect (pre=%v hold=%v writer=%v)", isPreAfterClose, holdUntil, writerActive)
	}

	// Step 3: Client 2 reconnects within grace (clears LiveHoldUntil) and seeks to Cues tail -> single worker preempted on demand.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	r2 := NewCacheReader(ctx2, state, nil)
	defer r2.Close()

	state.Lock.Lock()
	holdCleared := state.LiveHoldUntil.IsZero()
	state.Lock.Unlock()
	if !holdCleared {
		t.Fatalf("Expected Client 2 reconnect to clear LiveHoldUntil")
	}

	tailBuf := make([]byte, len(cuesBytes))
	if _, err := io.ReadFull(io.NewSectionReader(r2, cuesAbsOffset, int64(len(tailBuf))), tailBuf); err != nil {
		t.Fatalf("Client 2 demand-driven tail seek failed: %v", err)
	}
	if !bytes.Equal(tailBuf, cuesBytes) {
		t.Fatalf("Client 2 tail seek bytes mismatch: got %x want %x", tailBuf, cuesBytes)
	}

	state.WorkersLock.Lock()
	activeCount := len(state.ActiveWorkers)
	state.WorkersLock.Unlock()
	if activeCount > 1 {
		t.Fatalf("Expected MaxUpstreamWorkers=1 to keep ActiveWorkers <= 1, got %d", activeCount)
	}
}


func TestScratchChunkManagerGetUploadedRangesAndStagingStats(t *testing.T) {
	t.Run("S3ChunkTarget", func(t *testing.T) {
		saveAndRestoreResilienceGlobals(t)

		const bucket = "scratch-stats-s3"
		mockS3 := NewMockS3Server(bucket)
		defer mockS3.Close()

		root := t.TempDir()
		GlobalConfig = &Config{
			CacheDir:            filepath.Join(root, "cache"),
			TmpDir:              filepath.Join(root, "tmp"),
			StateDir:            filepath.Join(root, "state"),
			TmpFileMaxBytes:     2 * 1024 * 1024,
			TmpMinDiskFreeBytes: 1024,
			StorageBackend:      "s3",
			S3Config: S3Config{
				Endpoint:             mockS3.URL(),
				Bucket:               bucket,
				Region:               "us-east-1",
				AccessKey:            "ak",
				SecretKey:            "sk",
				UsePathStyle:         true,
				DisableSSL:           true,
				ChunkSize:            32 * 1024,
				UploadConcurrency:    2,
				RecomposeConcurrency: 2,
			},
		}
		_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)

		s3b, err := NewS3StorageBackend(GlobalConfig.S3Config)
		if err != nil {
			t.Fatalf("NewS3StorageBackend error: %v", err)
		}
		GlobalStorage = s3b
		setGlobalStorageHealth(nil)

		const totalSize = int64(110 * 1024) // 4 parts: [0,32K), [32K,64K), [64K,96K), [96K,110K)
		key := "scratch_s3_stats.mkv"
		state := NewFileCacheState(key, "http://origin/"+key, "", filepath.Join(GlobalConfig.TmpDir, key+".part"), "", "video/x-matroska", "", "", totalSize)
		if state.ChunkManager != nil {
			state.ChunkManager.Close()
		}
		mgr := NewScratchChunkManager(state, s3b, 32*1024)
		state.ChunkManager = mgr
		defer mgr.Close()

		if mgr.TargetName() != "s3" {
			t.Fatalf("Expected TargetName='s3', got %q", mgr.TargetName())
		}
		if mgr.GetMaxInFlightBytes() <= 0 {
			t.Fatalf("Expected GetMaxInFlightBytes() > 0, got %d", mgr.GetMaxInFlightBytes())
		}
		if mgr.TotalParts() != 4 {
			t.Fatalf("Expected TotalParts() == 4, got %d", mgr.TotalParts())
		}
		if mgr.GetUploadedChunkCount() != 0 {
			t.Fatalf("Expected initial GetUploadedChunkCount() == 0, got %d", mgr.GetUploadedChunkCount())
		}
		if ranges := mgr.GetUploadedRanges(); ranges != nil {
			t.Fatalf("Expected initial GetUploadedRanges() == nil, got %v", ranges)
		}

		mgr.mu.Lock()
		mgr.uploaded[0] = true
		mgr.uploaded[1] = true
		mgr.uploaded[3] = true
		mgr.mu.Unlock()

		if cnt := mgr.GetUploadedChunkCount(); cnt != 3 {
			t.Fatalf("Expected GetUploadedChunkCount() == 3, got %d", cnt)
		}
		ranges := mgr.GetUploadedRanges()
		if len(ranges) != 2 || ranges[0][0] != 0 || ranges[0][1] != 65536 || ranges[1][0] != 98304 || ranges[1][1] != 112640 {
			t.Fatalf("Unexpected merged ranges with gap: got %v, want [[0 65536] [98304 112640]]", ranges)
		}

		mgr.mu.Lock()
		mgr.uploaded[2] = true
		mgr.mu.Unlock()

		if cnt := mgr.GetUploadedChunkCount(); cnt != 4 {
			t.Fatalf("Expected GetUploadedChunkCount() == 4, got %d", cnt)
		}
		ranges = mgr.GetUploadedRanges()
		if len(ranges) != 1 || ranges[0][0] != 0 || ranges[0][1] != 112640 {
			t.Fatalf("Unexpected fully merged ranges: got %v, want [[0 112640]]", ranges)
		}
	})

	t.Run("NASChunkTarget", func(t *testing.T) {
		saveAndRestoreResilienceGlobals(t)

		root := t.TempDir()
		cacheDir := filepath.Join(root, "cache")
		tmpDir := filepath.Join(root, "tmp")
		_ = os.MkdirAll(cacheDir, 0755)
		_ = os.MkdirAll(tmpDir, 0755)

		GlobalConfig = &Config{
			CacheDir:            cacheDir,
			TmpDir:              tmpDir,
			StateDir:            filepath.Join(root, "state"),
			TmpFileMaxBytes:     2 * 1024 * 1024,
			TmpMinDiskFreeBytes: 1024,
			StorageBackend:      "disk",
		}
		GlobalStorage = NewLocalStorageBackend(cacheDir, tmpDir)
		setGlobalStorageHealth(nil)

		const totalSize = int64(80 * 1024) // 3 parts at 32KB chunkSize: [0,32K), [32K,64K), [64K,80K)
		key := "scratch_nas_stats.mkv"
		state := NewFileCacheState(key, "http://origin/"+key, filepath.Join(cacheDir, key), filepath.Join(tmpDir, key+".part"), "", "video/x-matroska", "", "", totalSize)
		if state.ChunkManager != nil {
			state.ChunkManager.Close()
		}

		nasTarget := NewNASStagingTarget(cacheDir, key, false)
		mgr := NewScratchChunkManagerWithTarget(state, nasTarget, 32*1024)
		state.ChunkManager = mgr
		defer mgr.Close()

		if mgr.TargetName() != "nas" {
			t.Fatalf("Expected TargetName='nas', got %q", mgr.TargetName())
		}
		if mgr.GetMaxInFlightBytes() <= 0 {
			t.Fatalf("Expected GetMaxInFlightBytes() > 0, got %d", mgr.GetMaxInFlightBytes())
		}

		mgr.mu.Lock()
		mgr.uploaded[0] = true
		mgr.uploaded[1] = true
		mgr.mu.Unlock()

		if cnt := mgr.GetUploadedChunkCount(); cnt != 2 {
			t.Fatalf("Expected GetUploadedChunkCount() == 2, got %d", cnt)
		}
		ranges := mgr.GetUploadedRanges()
		if len(ranges) != 1 || ranges[0][0] != 0 || ranges[0][1] != 2*mgr.ChunkSize() {
			t.Fatalf("Expected NAS ranges [[0 %d]], got %v", 2*mgr.ChunkSize(), ranges)
		}

		mgr.mu.Lock()
		mgr.uploaded[2] = true
		mgr.mu.Unlock()
		ranges = mgr.GetUploadedRanges()
		if len(ranges) != 1 || ranges[0][0] != 0 || ranges[0][1] != totalSize {
			t.Fatalf("Expected clamped final NAS ranges [[0 %d]], got %v", totalSize, ranges)
		}
	})
}

func TestDashboardSnapshotMultiTierWorkersAndDemotionCards(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)

	const bucket = "dashboard-multitier-bucket"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	root := t.TempDir()
	cacheDir := filepath.Join(root, "cache")
	tmpDir := filepath.Join(root, "tmp")
	stateDir := filepath.Join(root, "state")
	_ = os.MkdirAll(cacheDir, 0755)
	_ = os.MkdirAll(tmpDir, 0755)
	_ = os.MkdirAll(stateDir, 0755)

	GlobalConfig = &Config{
		CacheDir:               cacheDir,
		TmpDir:                 tmpDir,
		StateDir:               stateDir,
		CacheMaxBytes:          1024 * 1024,
		CacheMaxItemPct:        100,
		TmpFileMaxBytes:        2 * 1024 * 1024,
		TmpMinDiskFreeBytes:    1024,
		MaxUpstreamWorkers:     4,
		StarvationStallTimeout: 35 * time.Second,
		StorageBackend:         "hybrid",
		HybridDemoteThreshold:  80,
		S3Config: S3Config{
			Endpoint:             mockS3.URL(),
			Bucket:               bucket,
			Region:               "us-east-1",
			AccessKey:            "ak",
			SecretKey:            "sk",
			UsePathStyle:         true,
			DisableSSL:           true,
			ChunkSize:            32 * 1024,
			UploadConcurrency:    2,
			RecomposeConcurrency: 2,
		},
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3b, err := NewS3StorageBackend(GlobalConfig.S3Config)
	if err != nil {
		t.Fatalf("NewS3StorageBackend error: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3b)
	GlobalStorage = tiered
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	setGlobalStorageHealth(nil)

	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	defer idx.Stop()
	GlobalCacheIndex = idx

	demoter := NewHybridDemoter(tiered, idx, GlobalRegistry, GlobalConfig)
	defer demoter.Stop()
	setGlobalHybridDemoter(demoter)

	const totalSize = int64(128 * 1024)
	key := "active_s3_workers.mkv"
	state := NewFileCacheState(key, "http://origin/"+key, filepath.Join(cacheDir, key), filepath.Join(tmpDir, key+".part"), filepath.Join(cacheDir, key+".json"), "video/x-matroska", "", "", totalSize)
	if state.ChunkManager != nil {
		state.ChunkManager.Close()
	}
	mgr := NewScratchChunkManager(state, s3b, 32*1024)
	defer mgr.Close()

	state.Lock.Lock()
	state.ChunkManager = mgr
	state.TargetTier = TierS3
	state.UseScratchManager = true
	state.DiskMaterialized = true
	state.UpstreamStatus = "Downloading"
	state.RangeSet.Add(0, 80*1024)
	state.LiveBuffer = NewLiveBuffer(256 * 1024)
	state.LiveBuffer.PutSlice(0, []byte("hello-ram"), false)
	state.LiveHoldUntil = time.Now().Add(90 * time.Second)
	state.Lock.Unlock()

	mgr.mu.Lock()
	mgr.uploaded[0] = true
	mgr.mu.Unlock()
	mgr.AddInFlightBytes(48 * 1024)

	now := time.Now()
	state.WorkersLock.Lock()
	// Populate out of ID order to verify snapshot sorts Workers ascending by ID.
	state.ActiveWorkers = []*Worker{
		{id: 4, startOffset: 96 * 1024, currentOffset: 96 * 1024, targetEndOffset: 128 * 1024, state: workerStateDownloading, lastByteTimeNano: now.Add(-60 * time.Second).UnixNano()},
		{id: 2, startOffset: 32 * 1024, currentOffset: 32 * 1024, targetEndOffset: 64 * 1024, speed: 1024 * 1024, state: workerStateDownloading, lastByteTimeNano: now.UnixNano()},
		{id: 1, startOffset: 0, currentOffset: 0, targetEndOffset: 32 * 1024, state: workerStateConnecting, lastByteTimeNano: now.UnixNano()},
		{id: 3, startOffset: 64 * 1024, currentOffset: 64 * 1024, targetEndOffset: 96 * 1024, state: workerStateRetrying, lastByteTimeNano: now.UnixNano()},
	}
	state.WorkersLock.Unlock()

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()

	const demoteKey = "demoted_movie.mkv"
	demoter.startActiveTransfer(demoteKey, "http://origin/"+demoteKey, 200*1024, "demote")
	demoter.updateActiveTransfer(demoteKey, "uploading", 2, 4)
	if !demoter.HasActiveTransfers() {
		t.Fatalf("Expected demoter.HasActiveTransfers() == true during active demotion")
	}

	snap := collectDashboardSnapshot()

	var activeEntry *dashboardFile
	var demoteEntry *dashboardFile
	for i := range snap.ActiveFiles {
		switch snap.ActiveFiles[i].Key {
		case key:
			activeEntry = &snap.ActiveFiles[i]
		case demoteKey:
			demoteEntry = &snap.ActiveFiles[i]
		}
	}

	if activeEntry == nil {
		t.Fatalf("Expected active file %s in collectDashboardSnapshot()", key)
	}
	if activeEntry.TargetTier != "s3" || activeEntry.StagingTarget != "s3" {
		t.Fatalf("Expected target_tier='s3' and staging_target='s3', got tier=%q staging=%q", activeEntry.TargetTier, activeEntry.StagingTarget)
	}
	if activeEntry.StagedChunks != 1 || activeEntry.TotalChunks != 4 {
		t.Fatalf("Expected staged_chunks=1 total_chunks=4, got %d/%d", activeEntry.StagedChunks, activeEntry.TotalChunks)
	}
	if len(activeEntry.StagedRanges) != 1 || activeEntry.StagedRanges[0][0] != 0 || activeEntry.StagedRanges[0][1] != 32768 {
		t.Fatalf("Expected staged_ranges=[[0 32768]], got %v", activeEntry.StagedRanges)
	}
	if activeEntry.RAMBufferBytes <= 0 {
		t.Fatalf("Expected ram_buffer_bytes > 0, got %d", activeEntry.RAMBufferBytes)
	}
	if activeEntry.TmpScratchBytes != 48*1024 || activeEntry.TmpScratchMaxBytes <= 0 {
		t.Fatalf("Expected tmp_scratch_bytes=%d and tmp_scratch_max_bytes > 0, got %d / %d", 48*1024, activeEntry.TmpScratchBytes, activeEntry.TmpScratchMaxBytes)
	}
	if activeEntry.LiveHoldRemainingSec <= 0 {
		t.Fatalf("Expected live_hold_remaining_sec > 0, got %d", activeEntry.LiveHoldRemainingSec)
	}
	if len(activeEntry.Workers) != 4 {
		t.Fatalf("Expected 4 worker snapshots, got %d", len(activeEntry.Workers))
	}
	wantStatuses := []string{"connecting", "downloading", "retrying", "stalled"}
	for i, wantStatus := range wantStatuses {
		if activeEntry.Workers[i].ID != i+1 || activeEntry.Workers[i].Status != wantStatus {
			t.Fatalf("Worker[%d] mismatch: got id=%d status=%q, want id=%d status=%q", i, activeEntry.Workers[i].ID, activeEntry.Workers[i].Status, i+1, wantStatus)
		}
	}

	if demoteEntry == nil {
		t.Fatalf("Expected projected demotion card %s in collectDashboardSnapshot()", demoteKey)
	}
	if demoteEntry.UpstreamStatus != "Committing" || demoteEntry.TransferKind != "demote" || demoteEntry.StagingTarget != "s3" || demoteEntry.TargetTier != "s3" {
		t.Fatalf("Unexpected demotion card metadata: %+v", *demoteEntry)
	}
	if demoteEntry.CommitProgress == nil || demoteEntry.CommitProgress.Stage != "uploading" || demoteEntry.CommitProgress.Completed != 2 || demoteEntry.CommitProgress.Total != 4 {
		t.Fatalf("Unexpected demotion CommitProgress: %+v", demoteEntry.CommitProgress)
	}
	if demoteEntry.StagedChunks != 2 || demoteEntry.TotalChunks != 4 {
		t.Fatalf("Expected demotion staged_chunks=2 total_chunks=4, got %d/%d", demoteEntry.StagedChunks, demoteEntry.TotalChunks)
	}
	if len(demoteEntry.Ranges) != 1 || demoteEntry.Ranges[0][0] != 0 || demoteEntry.Ranges[0][1] != 204800 || demoteEntry.DiskWrittenBytes != 204800 {
		t.Fatalf("Unexpected demotion ranges/disk_written_bytes: ranges=%v disk=%d", demoteEntry.Ranges, demoteEntry.DiskWrittenBytes)
	}

	demoter.updateActiveTransfer(demoteKey, "uploading", 4, 4)
	demoter.updateActiveTransfer(demoteKey, "finalizing", 0, 1)

	activeTransfers := demoter.SnapshotActiveTransfers()
	if len(activeTransfers) != 1 {
		t.Fatalf("Expected 1 active transfer during finalizing, got %d", len(activeTransfers))
	}
	if activeTransfers[0].Stage != "finalizing" || activeTransfers[0].BytesUploaded != 200*1024 || activeTransfers[0].UploadedParts != 4 || activeTransfers[0].TotalParts != 4 {
		t.Fatalf("Expected finalizing transfer to preserve uploaded bytes/parts, got %+v", activeTransfers[0])
	}

	snapFinal := collectDashboardSnapshot()
	var finalDemoteEntry *dashboardFile
	for i := range snapFinal.ActiveFiles {
		if snapFinal.ActiveFiles[i].Key == demoteKey {
			finalDemoteEntry = &snapFinal.ActiveFiles[i]
			break
		}
	}
	if finalDemoteEntry == nil {
		t.Fatalf("Expected projected demotion card %s during finalizing", demoteKey)
	}
	if finalDemoteEntry.CommitProgress == nil || finalDemoteEntry.CommitProgress.Stage != "finalizing" || finalDemoteEntry.CommitProgress.Completed != 0 || finalDemoteEntry.CommitProgress.Total != 1 {
		t.Fatalf("Unexpected finalizing CommitProgress: %+v", finalDemoteEntry.CommitProgress)
	}
	if finalDemoteEntry.StagedChunks != 4 || finalDemoteEntry.TotalChunks != 4 {
		t.Fatalf("Expected finalizing demotion card to preserve staged_chunks=4 total_chunks=4 (no reset to 0/1), got %d/%d", finalDemoteEntry.StagedChunks, finalDemoteEntry.TotalChunks)
	}

	GlobalRegistry.Lock.RLock()
	_, inRegistry := GlobalRegistry.Files[demoteKey]
	GlobalRegistry.Lock.RUnlock()
	if inRegistry {
		t.Fatalf("Expected demoted key %s NOT to pollute GlobalRegistry.Files", demoteKey)
	}

	demoter.finishActiveTransfer(demoteKey)
	if demoter.HasActiveTransfers() {
		t.Fatalf("Expected demoter.HasActiveTransfers() == false after finishActiveTransfer")
	}

	snapAfter := collectDashboardSnapshot()
	for _, f := range snapAfter.ActiveFiles {
		if f.Key == demoteKey {
			t.Fatalf("Expected %s to disappear from active_downloads after finishActiveTransfer", demoteKey)
		}
	}
}
