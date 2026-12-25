package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPendingRecomposePreservesChunksServesChunkedHITAndTransitionsToMonolithic(t *testing.T) {
	const bucket = "pending-recompose-bucket"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	const chunkSize = int64(32 * 1024)
	const totalParts = 4
	totalSize := chunkSize * totalParts
	fullData := make([]byte, totalSize)
	_, _ = rand.Read(fullData)

	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 4 * 1024 * 1024
		c.TmpMinDiskFreeBytes = 1024
		c.CacheRevalidateInterval = 1 * time.Hour
		c.StorageBackend = "s3"
		c.S3Config = S3Config{
			Endpoint:             mockS3.URL(),
			Bucket:               bucket,
			Region:               "us-east-1",
			AccessKey:            "test-access",
			SecretKey:            "test-secret",
			UsePathStyle:         true,
			DisableSSL:           true,
			ChunkSize:            chunkSize,
			UploadConcurrency:    2,
			RecomposeConcurrency: 2,
		}
	})
	backend := app.Storage.(*S3StorageBackend)
	app.StorageHealth = nil
	app.Prehydration = nil
	app.LogBroker = nil

	idx := NewCacheIndex(filepath.Join(app.Config.GetStateDir(), "s3_index.json"))
	app.CacheIndex = idx
	app.BindSubsystems()

	key := "pending_chunk_hit.mkv"
	ctx := context.Background()
	for i := 0; i < totalParts; i++ {
		off := int64(i) * chunkSize
		if err := backend.UploadChunk(ctx, key, i, bytes.NewReader(fullData[off:off+chunkSize]), chunkSize); err != nil {
			t.Fatalf("UploadChunk %d error: %v", i, err)
		}
	}

	// Age chunks > 24h to prove SweepStaleChunks exempts PendingRecompose entries.
	stale := time.Now().Add(-48 * time.Hour)
	for i := 0; i < totalParts; i++ {
		mockS3.SetObjectModTime(bucket, fmt.Sprintf("chunks/%s/chunk_%05d.bin", key, i), stale)
	}

	meta := FileMeta{
		URL:         "http://origin.example.com/" + key,
		TotalSize:   totalSize,
		ContentType: "video/x-matroska",
		Completed:   true,
	}
	idx.RecordPendingRecompose(key, meta, chunkSize, totalParts, true)

	// 1. StatsByTier must NOT count unsealed PendingRecompose entries as sealed S3 objects.
	_, _, s3Count, s3Bytes, _ := idx.StatsByTier()
	if s3Count != 0 || s3Bytes != 0 {
		t.Fatalf("Expected unsealed PendingRecompose not to count in StatsByTier, got count=%d bytes=%d", s3Count, s3Bytes)
	}

	// 2. Reconcile must preserve PendingRecompose even though vod/<key> does not exist yet.
	if err := idx.Reconcile(ctx, backend); err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}
	if !idx.IsPendingRecompose(key) {
		t.Fatalf("Expected Reconcile to preserve PendingRecompose entry for %s", key)
	}

	// 3. SweepStaleChunks must skip PendingRecompose chunks even when > 24h old.
	swept, err := backend.SweepStaleChunks(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("SweepStaleChunks error: %v", err)
	}
	if swept != 0 {
		t.Fatalf("Expected SweepStaleChunks to skip PendingRecompose chunks, swept=%d", swept)
	}

	// 4. StatWithTier must return a TierS3 HIT, and OpenWithMeta must return s3ChunkReadSeeker.
	statMeta, hitTier, exists, err := backend.StatWithTier(ctx, key)
	if err != nil || !exists || hitTier != TierS3 || statMeta == nil || statMeta.TotalSize != totalSize {
		t.Fatalf("Expected TierS3 chunked HIT from StatWithTier, got exists=%v tier=%q meta=%+v err=%v", exists, hitTier, statMeta, err)
	}

	reader, err := backend.OpenWithMeta(ctx, key, statMeta, hitTier)
	if err != nil {
		t.Fatalf("OpenWithMeta error: %v", err)
	}
	defer reader.Close()

	// Cross-chunk-boundary ReadAt spanning chunk 0 -> chunk 1 -> chunk 2.
	crossOff := chunkSize - 1024
	crossBuf := make([]byte, chunkSize+2048)
	n, err := reader.ReadAt(crossBuf, crossOff)
	if err != nil || n != len(crossBuf) {
		t.Fatalf("Cross-chunk ReadAt failed: n=%d want=%d err=%v", n, len(crossBuf), err)
	}
	if !bytes.Equal(crossBuf, fullData[crossOff:crossOff+int64(len(crossBuf))]) {
		t.Fatalf("Cross-chunk ReadAt payload mismatch")
	}

	// 5. Background retry seals vod/<key> and deletes chunks/<key>/ mid-stream;
	// the already-open s3ChunkReadSeeker must transparently fall back to vod/<key>.
	sealed := idx.ProcessPendingRecomposes(ctx, backend, app.Registry, true)
	if sealed != 1 {
		t.Fatalf("Expected ProcessPendingRecomposes to seal 1 entry, got %d", sealed)
	}
	if idx.IsPendingRecompose(key) {
		t.Fatalf("Expected PendingRecompose to be cleared after seal")
	}
	if tier := idx.GetTier(key); tier != IndexTierS3 {
		t.Fatalf("Expected sealed entry tier='s3', got %q", tier)
	}
	if mockS3.HasObject(bucket, fmt.Sprintf("chunks/%s/chunk_00003.bin", key)) {
		t.Fatalf("Expected staging chunk 3 to be deleted after Recompose")
	}

	// Read chunk 3 from the already-open reader after chunks were deleted.
	tailBuf := make([]byte, chunkSize)
	nTail, err := reader.ReadAt(tailBuf, chunkSize*3)
	if err != nil || nTail != len(tailBuf) {
		t.Fatalf("Expected seamless fallback to monolithic vod/%s after chunks deleted, n=%d err=%v", key, nTail, err)
	}
	if !bytes.Equal(tailBuf, fullData[chunkSize*3:]) {
		t.Fatalf("Monolithic fallback ReadAt payload mismatch")
	}
}

func TestCommitCompletedFileFailedRecomposeKeepsActiveViewerPlaying(t *testing.T) {
	const bucket = "active-viewer-recompose-fail"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	const chunkSize = int64(32 * 1024)
	const totalParts = 3
	totalSize := chunkSize * totalParts
	fullData := make([]byte, totalSize)
	_, _ = rand.Read(fullData)

	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 4 * 1024 * 1024
		c.TmpMinDiskFreeBytes = 1024
		c.WritebackBufferSize = 64 * 1024
		c.CacheRevalidateInterval = 1 * time.Hour
		c.StorageBackend = "s3"
		c.S3Config = S3Config{
			Endpoint:             mockS3.URL(),
			Bucket:               bucket,
			Region:               "us-east-1",
			AccessKey:            "test-access",
			SecretKey:            "test-secret",
			UsePathStyle:         true,
			DisableSSL:           true,
			ChunkSize:            chunkSize,
			UploadConcurrency:    2,
			RecomposeConcurrency: 2,
			RequestTimeout:       120 * time.Millisecond,
			RecomposeTimeout:     2 * time.Second,
		}
	})
	_ = os.MkdirAll(app.Config.GetCacheDir(), 0755)
	app.Prehydration = nil
	app.LogBroker = nil

	idx := NewCacheIndex(filepath.Join(app.Config.GetStateDir(), "s3_index.json"))
	app.CacheIndex = idx
	app.BindSubsystems()

	key := "active_viewer_recompose_fail.mkv"
	partPath := filepath.Join(app.Config.GetTmpDir(), key+".part")
	metaPath := filepath.Join(app.Config.GetCacheDir(), key+".json")
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Truncate(totalSize)

	state := app.NewFileCacheState(key, "http://origin.example.com/"+key, filepath.Join(app.Config.GetCacheDir(), key), partPath, metaPath, "video/x-matroska", "", "", totalSize)
	state.File = f
	state.DiskMaterialized = true
	state.WriterActive = true
	state.UpstreamStatus = "Downloading"
	wp := NewWritebackPipeline(f, state, app.Config.GetWritebackBufferSize())
	state.Pipeline = wp

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	reader := NewCacheReader(context.Background(), state, nil)

	for off := int64(0); off < totalSize; off += 16 * 1024 {
		end := off + 16*1024
		if err := wp.WriteChunk(off, fullData[off:end]); err != nil {
			t.Fatalf("WriteChunk error: %v", err)
		}
		state.RangeSet.Add(off, end)
	}

	// Ensure all chunks upload to S3 before UploadPartCopy stalls/fails.
	cm := state.GetChunkManager()
	if cm == nil {
		t.Fatalf("Expected ScratchChunkManager for TierS3")
	}
	if err := wp.FlushAndClose(); err != nil {
		t.Fatalf("FlushAndClose error: %v", err)
	}
	state.Lock.Lock()
	state.Pipeline = nil
	fileToClose := state.File
	state.File = nil
	state.Lock.Unlock()

	// Inject UploadPartCopy 500 failure BEFORE triggering chunk uploads so the automatic
	// AttemptRecompose on last chunk completion hits the injected error deterministically.
	mockS3.SetRequestHook(func(r *http.Request) int {
		if r.Method == http.MethodPut && r.Header.Get("x-amz-copy-source") != "" {
			return http.StatusInternalServerError
		}
		return 0
	})

	deadline := time.Now().Add(5 * time.Second)
	for !cm.AllChunksUploaded() && time.Now().Before(deadline) {
		cm.CheckAndTriggerUploads()
		time.Sleep(15 * time.Millisecond)
	}
	if !cm.AllChunksUploaded() {
		t.Fatalf("Timed out waiting for chunks to upload before Recompose failure injection")
	}

	state.Lock.Lock()
	state.IsCommitting = true
	state.UpstreamStatus = "Committing"
	state.Lock.Unlock()

	commitCompletedFile(state, fileToClose, nil, true, "[Test]")

	// Chunks MUST be preserved in S3, PendingRecompose recorded, and state kept alive for the active viewer.
	for i := 0; i < totalParts; i++ {
		if !mockS3.HasObject(bucket, fmt.Sprintf("chunks/%s/chunk_%05d.bin", key, i)) {
			t.Fatalf("Expected S3 chunk %d to remain intact after failed Recompose with active viewer", i)
		}
	}
	if !idx.IsPendingRecompose(key) {
		t.Fatalf("Expected PendingRecompose to be recorded in CacheIndex")
	}
	app.Registry.Lock.RLock()
	_, stillRegistered := app.Registry.Files[key]
	app.Registry.Lock.RUnlock()
	if !stillRegistered {
		t.Fatalf("Expected %s to remain in app.Registry.Files while active client is attached", key)
	}
	state.Lock.Lock()
	st := state.UpstreamStatus
	state.Lock.Unlock()
	if st != "Pending Recompose" {
		t.Fatalf("Expected UpstreamStatus='Pending Recompose', got %q", st)
	}

	// Active viewer must still read every byte cleanly from S3 chunks (not zeroes!).
	mockS3.SetRequestHook(nil)
	got := make([]byte, totalSize)
	for off := int64(0); off < totalSize; off += 16 * 1024 {
		n, rerr := reader.ReadAt(got[off:off+16*1024], off)
		if rerr != nil || n != 16*1024 {
			t.Fatalf("Active reader failed at offset %d after failed Recompose: n=%d err=%v", off, n, rerr)
		}
	}
	if !bytes.Equal(got, fullData) {
		t.Fatalf("Active reader received corrupted payload after failed Recompose")
	}

	// With S3 circuit open on last viewer exit, CacheReader.Close() releases local state
	// without deleting S3 chunks or blocking on another Recompose attempt.
	app.recordS3Failure(errors.New("simulated s3 outage"))
	_ = reader.Close()

	app.Registry.Lock.RLock()
	_, stillRegAfterClose := app.Registry.Files[key]
	app.Registry.Lock.RUnlock()
	if stillRegAfterClose {
		t.Fatalf("Expected %s to be removed from app.Registry.Files after last viewer closed", key)
	}
	if !idx.IsPendingRecompose(key) {
		t.Fatalf("Expected PendingRecompose to remain in CacheIndex for background retry")
	}
}

func TestCancelHydrationRequiresForceWhenClientsActiveAndDisconnectsCleanly(t *testing.T) {
	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 4 * 1024 * 1024
		c.StorageBackend = "disk"
	})
	cacheDir := app.Config.GetCacheDir()
	tmpDir := app.Config.GetTmpDir()

	// 1. Active client attached: non-forced cancel must return 409 Conflict without cancelling.
	key := "cancel_guard_active.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	_ = os.WriteFile(partPath, make([]byte, 1024), 0644)

	coordCtx, coordCancel := context.WithCancel(context.Background())
	state := app.NewFileCacheState(key, "http://origin.example.com/"+key, filepath.Join(cacheDir, key), partPath, partPath+".json", "video/x-matroska", "", "", 1024)
	_ = os.WriteFile(state.PartPath, make([]byte, 1024), 0644)
	state.WriterActive = true
	state.Cancel = coordCancel

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	reader := NewCacheReader(context.Background(), state, nil)

	reqNoForce := httptest.NewRequest(http.MethodPost, "/api/hydration/cancel?key="+key, nil)
	rrNoForce := httptest.NewRecorder()
	app.handleCancelHydration(rrNoForce, reqNoForce)
	if rrNoForce.Code != http.StatusConflict {
		t.Fatalf("Expected 409 Conflict when cancelling active playback without force=true, got %d (%s)", rrNoForce.Code, rrNoForce.Body.String())
	}
	if coordCtx.Err() != nil {
		t.Fatalf("Expected coordinator NOT to be cancelled without force=true")
	}

	// 2. Forced cancel: returns 200 OK, cancels coordinator, unregisters active reader without panic.
	reqForce := httptest.NewRequest(http.MethodPost, "/api/hydration/cancel?key="+key+"&force=true", nil)
	rrForce := httptest.NewRecorder()
	app.handleCancelHydration(rrForce, reqForce)
	if rrForce.Code != http.StatusOK {
		t.Fatalf("Expected 200 OK with force=true, got %d (%s)", rrForce.Code, rrForce.Body.String())
	}
	if coordCtx.Err() == nil {
		t.Fatalf("Expected coordinator context to be cancelled on forced cancel")
	}

	buf := make([]byte, 64)
	if _, err := reader.ReadAt(buf, 0); err == nil {
		t.Fatalf("Expected active reader ReadAt to fail cleanly after forced CancelCoordinator")
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Expected reader.Close() not to error/panic after forced CancelCoordinator, got: %v", err)
	}
	app.Registry.Lock.RLock()
	_, stillRegistered := app.Registry.Files[key]
	app.Registry.Lock.RUnlock()
	if stillRegistered {
		t.Fatalf("Expected forced-cancelled %s to be removed from app.Registry.Files after reader.Close()", key)
	}
	if FileExists(state.PartPath) {
		t.Fatalf("Expected forced-cancelled %s .part file to be deleted after reader.Close()", state.PartPath)
	}

	// 3. Prehydration (0 active clients): non-forced cancel proceeds with 200 OK.
	preKey := "cancel_prehydration_idle.mkv"
	prePart := filepath.Join(tmpDir, preKey+".part")
	_ = os.WriteFile(prePart, make([]byte, 512), 0644)
	preCtx, preCancel := context.WithCancel(context.Background())
	preState := app.NewFileCacheState(preKey, "http://origin.example.com/"+preKey, filepath.Join(cacheDir, preKey), prePart, prePart+".json", "video/x-matroska", "", "", 512)
	preState.WriterActive = true
	preState.IsPrehydrating = true
	preState.Cancel = preCancel

	app.Registry.Lock.Lock()
	app.Registry.Files[preKey] = preState
	app.Registry.Lock.Unlock()

	reqPre := httptest.NewRequest(http.MethodPost, "/api/hydration/cancel?key="+preKey, nil)
	rrPre := httptest.NewRecorder()
	app.handleCancelHydration(rrPre, reqPre)
	if rrPre.Code != http.StatusOK {
		t.Fatalf("Expected 200 OK for idle prehydration cancel without force=true, got %d", rrPre.Code)
	}
	if preCtx.Err() == nil {
		t.Fatalf("Expected idle prehydration context to be cancelled")
	}
}

func TestManualAddWorkerSplitsLargestGapAndRespectsGuards(t *testing.T) {
	// 1. Unit check: findLargestGapMidpoint splits around active worker cursors.
	gapState := &FileCacheState{
		TotalSize: 100 * 1024 * 1024,
		RangeSet:  NewRangeSet(),
	}
	gapState.RangeSet.Add(0, 10*1024*1024) // gap is [10MB, 100MB)
	gapState.ActiveWorkers = []*Worker{
		{id: 1, currentOffset: 10 * 1024 * 1024},
		{id: 2, currentOffset: 70 * 1024 * 1024},
	}
	mid, gs, ge, ok := findLargestGapMidpoint(gapState)
	if !ok || gs != 10*1024*1024 || ge != 70*1024*1024 || mid != 40*1024*1024 {
		t.Fatalf("Expected largest unclaimed span [10MB, 70MB) midpoint 40MB, got ok=%v [%d, %d) mid=%d", ok, gs, ge, mid)
	}

	// 2. End-to-end API + Coordinator check on a throttled prehydration.
	const totalSize = 256 * 1024 // 256 KB
	payload := make([]byte, totalSize)
	_, _ = rand.Read(payload)

	var mu sync.Mutex
	var requestedStarts []int64
	gateWorker1 := make(chan struct{})
	var gateOnce sync.Once

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(totalSize))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(payload)
			}
			return
		}
		trimmed := strings.TrimPrefix(rng, "bytes=")
		parts := strings.SplitN(trimmed, "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end := int64(totalSize - 1)
		if parts[1] != "" {
			if parsedEnd, err := strconv.ParseInt(parts[1], 10, 64); err == nil && parsedEnd < end {
				end = parsedEnd
			}
		}

		// Ignore 1-byte probe requests when tracking worker ranges.
		isSingleByteProbe := start == 0 && end == 0
		if !isSingleByteProbe {
			mu.Lock()
			requestedStarts = append(requestedStarts, start)
			mu.Unlock()
		}

		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)

		// Throttle initial worker starting at offset 0 so we can click +Worker mid-download.
		if start == 0 && !isSingleByteProbe {
			_, _ = w.Write(payload[:32*1024])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-gateWorker1:
			case <-r.Context().Done():
				return
			}
			// Wait slightly for targetEndOffset clamping to propagate when Worker 2 spawns.
			time.Sleep(50 * time.Millisecond)
			for off := int64(32 * 1024); off <= end; off += 16 * 1024 {
				chunkEnd := off + 16*1024
				if chunkEnd > end+1 {
					chunkEnd = end + 1
				}
				if _, err := w.Write(payload[off:chunkEnd]); err != nil {
					return
				}
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				select {
				case <-r.Context().Done():
					return
				default:
				}
			}
			return
		}

		_, _ = w.Write(payload[start : end+1])
	}))
	defer origin.Close()

	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 4 * 1024 * 1024
		c.CacheMaxBytes = 16 * 1024 * 1024
		c.CacheMaxItemPct = 90
		c.MaxUpstreamWorkers = 1 // Initially 1 -> API must reject
		c.SchedulerMinTime = 100 * time.Millisecond
		c.ClientHydrationWait = 500 * time.Millisecond
		c.StarvationStallTimeout = 10 * time.Second
		c.WritebackBufferSize = 64 * 1024
		c.CacheRevalidateInterval = 1 * time.Hour
		c.StorageBackend = "disk"
	})

	key := "manual_add_worker.mkv"
	partPath := filepath.Join(app.Config.GetTmpDir(), key+".part")
	finalPath := filepath.Join(app.Config.GetCacheDir(), key)
	state := app.NewFileCacheState(key, origin.URL+"/video.mkv", finalPath, partPath, finalPath+".json", "video/x-matroska", "", "", totalSize)
	state.IsPrehydrating = true

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	defer func() {
		gateOnce.Do(func() { close(gateWorker1) })
		CancelCoordinator(state)
	}()

	StartCoordinator(state, nil)

	// Wait until Worker 1 has downloaded the initial 32 KB.
	waitDL := time.Now().Add(3 * time.Second)
	for state.RangeSet.TotalBytes() < 32*1024 && time.Now().Before(waitDL) {
		time.Sleep(15 * time.Millisecond)
	}
	if state.RangeSet.TotalBytes() < 32*1024 {
		t.Fatalf("Timed out waiting for initial worker download")
	}

	// Guard A: MaxUpstreamWorkers == 1 -> must reject 409 Conflict.
	req1 := httptest.NewRequest(http.MethodPost, "/api/hydration/add-worker?key="+key, nil)
	rr1 := httptest.NewRecorder()
	app.handleAddWorker(rr1, req1)
	if rr1.Code != http.StatusConflict {
		t.Fatalf("Expected 409 Conflict when MaxUpstreamWorkers=1, got %d", rr1.Code)
	}

	// Raise MaxUpstreamWorkers to 2.
	app.Config.Lock()
	app.Config.MaxUpstreamWorkers = 2
	app.Config.Unlock()

	// Guard B: Uncovered player skip (Starving) active -> must reject 409 Conflict.
	state.Lock.Lock()
	state.Starving["skip-client"] = 192 * 1024
	state.Lock.Unlock()
	reqSkip := httptest.NewRequest(http.MethodPost, "/api/hydration/add-worker?key="+key, nil)
	rrSkip := httptest.NewRecorder()
	app.handleAddWorker(rrSkip, reqSkip)
	if rrSkip.Code != http.StatusConflict {
		t.Fatalf("Expected 409 Conflict while player skip is uncovered, got %d", rrSkip.Code)
	}
	state.Lock.Lock()
	delete(state.Starving, "skip-client")
	state.Lock.Unlock()

	// Valid manual +Worker on prehydration (1/2 active): spawns Worker 2 at midpoint of remaining gap.
	reqAdd := httptest.NewRequest(http.MethodPost, "/api/hydration/add-worker?key="+key, nil)
	rrAdd := httptest.NewRecorder()
	app.handleAddWorker(rrAdd, reqAdd)
	if rrAdd.Code != http.StatusOK {
		t.Fatalf("Expected 200 OK from handleAddWorker, got %d (%s)", rrAdd.Code, rrAdd.Body.String())
	}

	// Wait for Worker 2 request to hit origin at midpoint > 64KB (not 0).
	waitW2 := time.Now().Add(3 * time.Second)
	var worker2Start int64 = -1
	for time.Now().Before(waitW2) {
		mu.Lock()
		for _, s := range requestedStarts {
			if s > 32*1024 {
				worker2Start = s
				break
			}
		}
		mu.Unlock()
		if worker2Start > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if worker2Start <= 32*1024 || worker2Start >= totalSize {
		t.Fatalf("Expected manual Worker 2 to start near midpoint of remaining gap (>32KB, <%d), got %d (starts=%v)", totalSize, worker2Start, requestedStarts)
	}

	// Release Worker 1 and wait for full file commit and registry cleanup.
	gateOnce.Do(func() { close(gateWorker1) })
	waitDone := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitDone) {
		app.Registry.Lock.RLock()
		_, stillActive := app.Registry.Files[key]
		app.Registry.Lock.RUnlock()
		if !stillActive && FileExists(finalPath) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(25 * time.Millisecond)
	if !FileExists(finalPath) {
		t.Fatalf("Timed out waiting for dual-worker hydration to commit %s", finalPath)
	}
	gotBytes, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatalf("ReadFile error: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("Committed payload mismatch after manual +Worker (%d vs %d bytes)", len(gotBytes), len(payload))
	}
}

func TestDashboardHeadersAndPendingRecomposeVisibility(t *testing.T) {
	app := newBareTestApp(t)

	// 1. Verify handleDashboardUI omits Clear-Site-Data while preserving no-store headers.
	uiReq := httptest.NewRequest(http.MethodGet, "/", nil)
	uiRec := httptest.NewRecorder()
	handleDashboardUI(uiRec, uiReq)
	if uiRec.Code != http.StatusOK {
		t.Fatalf("Expected 200 OK from handleDashboardUI, got %d", uiRec.Code)
	}
	if got := uiRec.Header().Get("Clear-Site-Data"); got != "" {
		t.Errorf("Expected empty Clear-Site-Data header, got %q", got)
	}
	if !strings.Contains(uiRec.Header().Get("Cache-Control"), "no-store") {
		t.Errorf("Expected Cache-Control to include no-store, got %q", uiRec.Header().Get("Cache-Control"))
	}

	// 2. Verify handleSSE emits X-Accel-Buffering: no and omits hop-by-hop Connection: keep-alive.
	sseCtx, cancelSSE := context.WithCancel(context.Background())
	cancelSSE() // Allows handleSSE to set headers, send initial state, and exit immediately.
	sseReq := httptest.NewRequest(http.MethodGet, "/dashboard/sse", nil).WithContext(sseCtx)
	sseRec := httptest.NewRecorder()
	app.handleSSE(sseRec, sseReq)
	if got := sseRec.Header().Get("X-Accel-Buffering"); got != "no" {
		t.Errorf("Expected X-Accel-Buffering=no, got %q", got)
	}
	if got := sseRec.Header().Get("Connection"); got != "" {
		t.Errorf("Expected no Connection header on SSE response, got %q", got)
	}

	// 3. Verify collectDashboardSnapshot includes completed files in "Pending Recompose".
	key := "pending_recompose_visible.mkv"
	state := app.NewFileCacheState(key, "http://example.com/vid.mkv", "", "", "", "video/x-matroska", "", "", 1024)
	state.DiskMaterialized = true
	state.RangeSet.Add(0, 1024)
	state.SetUpstreamStatus("Pending Recompose")

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	snap := app.collectDashboardSnapshot()
	found := false
	for _, af := range snap.ActiveFiles {
		if af.Key == key {
			found = true
			if af.UpstreamStatus != "Pending Recompose" {
				t.Errorf("Expected UpstreamStatus='Pending Recompose', got %q", af.UpstreamStatus)
			}
			break
		}
	}
	if !found {
		t.Fatalf("Expected completed file in 'Pending Recompose' state to appear in dashboard ActiveFiles")
	}
}

func TestFindLargestGapMidpointAlignsToChunkBoundary(t *testing.T) {
	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 512 * 1024
	})

	const chunkSize = int64(64 * 1024)
	const totalSize = int64(512 * 1024)

	// 1. With ScratchChunkManager: gap [20 KiB, 512 KiB) snaps midpoint (266 KiB) to nearest 64 KiB multiple (256 KiB).
	state := &FileCacheState{
		Key:       "align_test.mkv",
		TotalSize: totalSize,
		RangeSet:  NewRangeSet(),
	}
	state.BindApp(app)
	state.RangeSet.Add(0, 20*1024)
	cm := NewScratchChunkManagerWithTarget(state, nil, chunkSize)
	defer cm.Close()
	state.ChunkManager = cm

	mid, gs, ge, ok := findLargestGapMidpoint(state)
	if !ok {
		t.Fatalf("Expected ok=true for [20 KiB, 512 KiB) gap")
	}
	if gs != 20*1024 || ge != totalSize {
		t.Fatalf("Unexpected gap [%d, %d), want [%d, %d)", gs, ge, 20*1024, totalSize)
	}
	if mid%chunkSize != 0 || mid <= gs || mid >= ge {
		t.Fatalf("Expected chunk-aligned midpoint multiple of %d inside (%d, %d), got %d", chunkSize, gs, ge, mid)
	}
	if mid != 256*1024 {
		t.Fatalf("Expected nearest chunk boundary 262144 (256 KiB), got %d", mid)
	}

	// 2. Sub-chunk gap [10 KiB, 50 KiB) with chunkSize=64 KiB has no interior chunk boundary: falls back to raw midpoint 30 KiB.
	subState := &FileCacheState{
		Key:       "subchunk_align_test.mkv",
		TotalSize: 60 * 1024,
		RangeSet:  NewRangeSet(),
	}
	subState.BindApp(app)
	subState.RangeSet.Add(0, 10*1024)
	subState.RangeSet.Add(50*1024, 60*1024)
	subCM := NewScratchChunkManagerWithTarget(subState, nil, chunkSize)
	defer subCM.Close()
	subState.ChunkManager = subCM

	subMid, sgs, sge, sok := findLargestGapMidpoint(subState)
	if !sok || sgs != 10*1024 || sge != 50*1024 || subMid != 30*1024 {
		t.Fatalf("Expected raw midpoint fallback 30720 for [10240, 51200), got mid=%d gap=[%d,%d) ok=%v", subMid, sgs, sge, sok)
	}

	// 3. Without ScratchChunkManager (cm == nil): returns raw midpoint (266 KiB).
	noCMState := &FileCacheState{
		Key:       "nocm_align_test.mkv",
		TotalSize: totalSize,
		RangeSet:  NewRangeSet(),
	}
	noCMState.BindApp(app)
	noCMState.RangeSet.Add(0, 20*1024)
	rawMid, _, _, rawOK := findLargestGapMidpoint(noCMState)
	if !rawOK || rawMid != (20*1024+totalSize)/2 {
		t.Fatalf("Expected raw midpoint %d without ChunkManager, got %d (ok=%v)", (20*1024+totalSize)/2, rawMid, rawOK)
	}
}

func TestDashboardSnapshotIncludesStorageTiers(t *testing.T) {
	app := newBareTestApp(t, func(c *Config) {
		c.CacheMaxBytes = 10 * 1024 * 1024
		c.TmpFileMaxBytes = 4 * 1024 * 1024
		c.CacheMaxIdleAge = 24 * time.Hour
		c.S3Config = S3Config{
			Bucket:   "dash-tier-bucket",
			Endpoint: "https://s3.example.com",
			MaxBytes: 50 * 1024 * 1024,
		}
	})
	app.Config.StorageBackend = "hybrid"
	cacheDir := app.Config.GetCacheDir()
	tmpDir := app.Config.GetTmpDir()
	stateDir := app.Config.GetStateDir()

	idx := NewCacheIndex(filepath.Join(stateDir, "s3_index.json"))
	idx.RecordCommitForTier("s3_item.mkv", FileMeta{TotalSize: 12345, URL: "http://origin/s3.mkv"}, IndexTierS3)
	idx.RecordCommitForTier("disk_item.mkv", FileMeta{TotalSize: 6789, URL: "http://origin/disk.mkv"}, IndexTierDisk)
	app.CacheIndex = idx
	app.BindSubsystems()

	activeTmpState := app.NewFileCacheState("active_tmp.mkv", "http://origin/active.mkv", "", filepath.Join(tmpDir, "active_tmp.mkv.part"), "", "video/mp4", "", "", 4096)
	activeTmpState.DiskMaterialized = true
	activeTmpState.DiskRangeSet.Add(0, 1024)
	app.Registry.Lock.Lock()
	app.Registry.Files[activeTmpState.Key] = activeTmpState
	app.Registry.Lock.Unlock()

	snap := app.collectDashboardSnapshot()
	st := snap.Storage
	if !st.CacheEnabled || !st.S3Enabled {
		t.Fatalf("Expected hybrid snapshot to enable both Cache and S3 tiers, got %+v", st)
	}
	if st.TmpObjects != 1 || st.TmpUsedBytes != 1024 {
		t.Errorf("Expected TmpObjects=1 and TmpUsedBytes=1024, got %+v", st)
	}
	if st.TmpDir != tmpDir || st.CacheDir != cacheDir {
		t.Errorf("Unexpected tier dirs: tmp=%q (want %q), cache=%q (want %q)", st.TmpDir, tmpDir, st.CacheDir, cacheDir)
	}
	if st.TmpFileMaxBytes != 4*1024*1024 || st.CacheMaxBytes != 10*1024*1024 || st.S3MaxBytes != 50*1024*1024 {
		t.Errorf("Unexpected tier limits: %+v", st)
	}
	if st.S3Bucket != "dash-tier-bucket" || st.S3UsedBytes != 12345 || st.S3Objects != 1 {
		t.Errorf("Unexpected S3 usage/bucket fields: %+v", st)
	}
	if st.CacheObjects != 1 || st.CacheMaxIdleAgeSec != int64((24*time.Hour).Seconds()) {
		t.Errorf("Unexpected cache objects/TTL fields: %+v", st)
	}
}

func TestSameFSTierDiskStagesPartInCacheDirAndAccountsUnderDisk(t *testing.T) {
	mockS3 := NewMockS3Server("disk-part-bucket")
	defer mockS3.Close()

	app := newBareTestApp(t, func(c *Config) {
		c.StorageBackend = "hybrid"
		c.CacheMaxBytes = 10 * 1024 * 1024
		c.CacheMaxItemPct = 50
		c.CacheMinDiskFreeBytes = 0
		c.TmpFileMaxBytes = 1024 * 1024
		c.TmpMinDiskFreeBytes = 0
		c.S3Config = S3Config{
			Endpoint:     mockS3.URL(),
			Bucket:       "disk-part-bucket",
			Region:       "us-east-1",
			AccessKey:    "ak",
			SecretKey:    "sk",
			UsePathStyle: true,
			DisableSSL:   true,
			ChunkSize:    64 * 1024,
		}
	})
	cacheDir := app.Config.GetCacheDir()
	tmpDir := app.Config.GetTmpDir()

	// 1. Eligible TierDisk file on same-FS mount stages .part directly in CACHE_DIR and accounts under DISK.
	diskKey := "samefs_disk_item.mkv"
	diskState := app.NewFileCacheState(
		diskKey,
		"http://origin/"+diskKey,
		filepath.Join(cacheDir, diskKey),
		filepath.Join(tmpDir, diskKey+".part"),
		filepath.Join(cacheDir, diskKey+".json"),
		"video/x-matroska",
		"", "",
		4096,
	)
	if cm := diskState.GetChunkManager(); cm != nil {
		defer cm.Close()
	}
	wantPartPath := filepath.Join(cacheDir, diskKey+".part")
	if diskState.PartPath != wantPartPath {
		t.Fatalf("Expected same-FS TierDisk PartPath=%q, got %q", wantPartPath, diskState.PartPath)
	}
	if err := diskState.MaterializeDiskFile(); err != nil {
		t.Fatalf("MaterializeDiskFile error: %v", err)
	}
	if !FileExists(wantPartPath) {
		t.Fatalf("Expected materialized part file at %s", wantPartPath)
	}
	if FileExists(filepath.Join(tmpDir, diskKey+".part")) {
		t.Errorf("Expected same-FS TierDisk NOT to create .part file in TMP_DIR")
	}
	diskState.DiskRangeSet.Add(0, 2048)

	app.Registry.Lock.Lock()
	app.Registry.Files[diskKey] = diskState
	app.Registry.Lock.Unlock()

	snap1 := app.collectDashboardSnapshot()
	if snap1.Storage.CacheUsedBytes != 2048 {
		t.Errorf("Expected TierDisk in-flight bytes accounted under CacheUsedBytes=2048, got %d", snap1.Storage.CacheUsedBytes)
	}
	if snap1.Storage.TmpUsedBytes != 0 || snap1.Storage.TmpObjects != 0 {
		t.Errorf("Expected TmpUsedBytes=0 and TmpObjects=0 for same-FS TierDisk download, got used=%d objs=%d",
			snap1.Storage.TmpUsedBytes, snap1.Storage.TmpObjects)
	}

	// 2. Oversized TierS3 file still uses TMP_DIR and accounts in-flight scratch under TMP.
	s3Key := "s3_scratch_item.mkv"
	s3TmpPart := filepath.Join(tmpDir, s3Key+".part")
	s3State := app.NewFileCacheState(
		s3Key,
		"http://origin/"+s3Key,
		filepath.Join(cacheDir, s3Key),
		s3TmpPart,
		"",
		"video/x-matroska",
		"", "",
		8*1024*1024, // > 50% of 10MB -> bypasses L1 to TierS3
	)
	cm := s3State.GetChunkManager()
	if cm == nil {
		t.Fatalf("Expected TierS3 stream to use ScratchChunkManager")
	}
	defer cm.Close()
	if s3State.PartPath != s3TmpPart {
		t.Errorf("Expected TierS3 PartPath=%q in TMP_DIR, got %q", s3TmpPart, s3State.PartPath)
	}
	cm.AddInFlightBytes(512)
	app.Registry.Lock.Lock()
	app.Registry.Files[s3Key] = s3State
	app.Registry.Lock.Unlock()

	snap2 := app.collectDashboardSnapshot()
	if snap2.Storage.TmpUsedBytes != 512 || snap2.Storage.TmpObjects != 1 {
		t.Errorf("Expected TierS3 scratch accounted under TmpUsedBytes=512 TmpObjects=1, got used=%d objs=%d",
			snap2.Storage.TmpUsedBytes, snap2.Storage.TmpObjects)
	}
	if snap2.Storage.CacheUsedBytes != 2048 {
		t.Errorf("Expected CacheUsedBytes to remain 2048, got %d", snap2.Storage.CacheUsedBytes)
	}
}

type slowMockChunkTarget struct {
	name      string
	chunkSize int64
	started   chan struct{}
	startOnce sync.Once
	aborted   atomic.Bool
	cleanedUp atomic.Bool
}

func (t *slowMockChunkTarget) Name() string     { return t.name }
func (t *slowMockChunkTarget) IsSequential() bool { return false }
func (t *slowMockChunkTarget) Concurrency() int   { return 1 }
func (t *slowMockChunkTarget) SupportsMultipart(totalSize, configuredChunkSize int64) (int64, bool) {
	return t.chunkSize, true
}
func (t *slowMockChunkTarget) PushChunk(ctx context.Context, key string, chunkIndex int, chunkStart int64, r io.Reader, size int64) error {
	t.startOnce.Do(func() { close(t.started) })
	<-ctx.Done()
	t.aborted.Store(true)
	return ctx.Err()
}
func (t *slowMockChunkTarget) Commit(ctx context.Context, key string, isMultipart bool, totalParts int, localPartPath string, meta FileMeta, onProgress CommitProgressFunc) error {
	return nil
}
func (t *slowMockChunkTarget) ReadCommittedChunk(ctx context.Context, key string, chunkIndex int, chunkStart, offsetInChunk, length int64) (io.ReadCloser, error) {
	return nil, errors.New("not implemented")
}
func (t *slowMockChunkTarget) Cleanup(ctx context.Context, key string) error {
	t.cleanedUp.Store(true)
	return nil
}

func TestSlowTargetUploadYieldsPrehydrationThenUnpairsToRingBuffer(t *testing.T) {
	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 64 * 1024
		c.PrehydrateYieldBackoff = 5 * time.Second
		c.EnableEpisodePrehydration = true
		c.S3Config = S3Config{
			Bucket:            "slow-s3-bucket",
			ChunkSize:         16 * 1024,
			UploadConcurrency: 1,
		}
	})
	app.Config.StorageBackend = "s3"
	app.Storage = nil
	app.StorageHealth = nil
	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
		pollCh:              make(chan struct{}, 1),
	}
	app.Prehydration = pm
	app.BindSubsystems()

	// 1. Register an active competing S3 prehydration that must yield under contention.
	preCtx, preCancel := context.WithCancel(context.Background())
	defer preCancel()
	preKey := "competing_prehydrate.mkv"
	preState := app.NewFileCacheState(preKey, "http://origin/pre.mkv", "", filepath.Join(app.Config.GetTmpDir(), preKey+".part"), "", "video/mp4", "", "", 128*1024)
	preState.Lock.Lock()
	preState.TargetTier = TierS3
	preState.IsPrehydrating = true
	preState.WriterActive = true
	preState.Cancel = preCancel
	preState.Lock.Unlock()
	app.Registry.Lock.Lock()
	app.Registry.Files[preKey] = preState
	app.Registry.Lock.Unlock()
	pm.mu.Lock()
	pm.activePrehydrations[preKey] = true
	pm.mu.Unlock()

	// 2. Set up live stream hitting scratch budget with a starving client and stalled S3 upload.
	liveKey := "live_slow_s3.mkv"
	livePart := filepath.Join(app.Config.GetTmpDir(), liveKey+".part")
	if err := os.WriteFile(livePart, make([]byte, 48*1024), 0644); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	liveState := app.NewFileCacheState(liveKey, "http://origin/live.mkv", "", livePart, "", "video/mp4", "", "", 128*1024)
	liveState.Lock.Lock()
	liveState.TargetTier = TierS3
	liveState.DiskMaterialized = true
	liveState.RangeSet.Add(0, 48*1024)
	liveState.DiskRangeSet.Add(0, 48*1024)
	liveState.ClientOffsets["viewer-1"] = 32 * 1024
	liveState.Starving["viewer-1"] = 32 * 1024
	liveState.StarvingSince["viewer-1"] = time.Now()
	liveState.Lock.Unlock()

	slowTarget := &slowMockChunkTarget{
		name:      "s3",
		chunkSize: 16 * 1024,
		started:   make(chan struct{}),
	}
	cm := NewScratchChunkManagerWithTarget(liveState, slowTarget, 16*1024)
	defer cm.Close()
	cm.maxInFlightBytes = 32 * 1024
	cm.starveYieldDelay = 40 * time.Millisecond
	cm.starveDegradeDelay = 120 * time.Millisecond
	liveState.Lock.Lock()
	liveState.ChunkManager = cm
	liveState.Lock.Unlock()

	cm.AddInFlightBytes(48 * 1024)
	cm.CheckAndTriggerUploads()
	<-slowTarget.started

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer waitCancel()
	if err := cm.WaitScratchBudget(waitCtx); err != nil {
		t.Fatalf("Expected WaitScratchBudget to degrade to ring buffer and unblock, got: %v", err)
	}

	if !cm.IsRingBufferMode() || liveState.GetTargetTier() != TierTmp {
		t.Fatalf("Expected stream to unpair into TierTmp ring buffer (ring=%v, tier=%s)", cm.IsRingBufferMode(), liveState.GetTargetTier())
	}
	preState.Lock.Lock()
	preYielding := preState.IsYielding
	preState.Lock.Unlock()
	if !preYielding || preCtx.Err() == nil {
		t.Fatalf("Expected competing S3 prehydration to yield (yielding=%v, ctxErr=%v)", preYielding, preCtx.Err())
	}
	if !pm.IsTierUnderContention("s3") || pm.CanStartPrehydration("http://origin/other.mkv") {
		t.Fatalf("Expected S3 tier contention to temporarily block new S3 prehydrations")
	}

	if !waitForCondition(2*time.Second, func() bool {
		return slowTarget.aborted.Load() && slowTarget.cleanedUp.Load()
	}) {
		t.Fatalf("Expected slow in-flight PushChunk to abort (%v) and trigger Cleanup (%v)",
			slowTarget.aborted.Load(), slowTarget.cleanedUp.Load())
	}
	if !app.isS3Healthy() {
		t.Fatalf("Expected S3 circuit breaker to stay closed during slow-upload unpair")
	}
}

type blockingThenReadyChunkTarget struct {
	name      string
	chunkSize int64
	block     atomic.Bool
	started   chan struct{}
	startOnce sync.Once
	aborted   atomic.Bool
	pushedCh1 atomic.Bool
}

func (t *blockingThenReadyChunkTarget) Name() string     { return t.name }
func (t *blockingThenReadyChunkTarget) IsSequential() bool { return false }
func (t *blockingThenReadyChunkTarget) Concurrency() int   { return 1 }
func (t *blockingThenReadyChunkTarget) SupportsMultipart(totalSize, configuredChunkSize int64) (int64, bool) {
	return t.chunkSize, true
}
func (t *blockingThenReadyChunkTarget) PushChunk(ctx context.Context, key string, chunkIndex int, chunkStart int64, r io.Reader, size int64) error {
	if t.block.Load() {
		t.startOnce.Do(func() { close(t.started) })
		<-ctx.Done()
		t.aborted.Store(true)
		return ctx.Err()
	}
	t.pushedCh1.Store(true)
	return nil
}
func (t *blockingThenReadyChunkTarget) Commit(ctx context.Context, key string, isMultipart bool, totalParts int, localPartPath string, meta FileMeta, onProgress CommitProgressFunc) error {
	return nil
}
func (t *blockingThenReadyChunkTarget) ReadCommittedChunk(ctx context.Context, key string, chunkIndex int, chunkStart, offsetInChunk, length int64) (io.ReadCloser, error) {
	return nil, errors.New("not implemented")
}
func (t *blockingThenReadyChunkTarget) Cleanup(ctx context.Context, key string) error { return nil }

func TestHealthyPacingDoesNotFlapPrehydrationWhileLowReadAheadPausesPrehydrationUploads(t *testing.T) {
	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 64 * 1024
		c.PrehydrateYieldBackoff = 5 * time.Second
		c.EnableEpisodePrehydration = true
		c.S3Config = S3Config{
			Bucket:            "pacing-s3-bucket",
			ChunkSize:         16 * 1024,
			UploadConcurrency: 1,
		}
	})
	app.Config.StorageBackend = "s3"
	app.Storage = nil
	app.StorageHealth = nil
	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
		pollCh:              make(chan struct{}, 1),
	}
	app.Prehydration = pm
	app.BindSubsystems()

	// 1. Start a competing S3 prehydration with an active in-flight chunk upload and 1 already-uploaded chunk.
	preKey := "pacing_prehydrate.mkv"
	prePart := filepath.Join(app.Config.GetTmpDir(), preKey+".part")
	if err := os.WriteFile(prePart, make([]byte, 32*1024), 0644); err != nil {
		t.Fatalf("WriteFile prePart error: %v", err)
	}
	preCtx, preCancel := context.WithCancel(context.Background())
	defer preCancel()
	preState := app.NewFileCacheState(preKey, "http://origin/pre2.mkv", "", prePart, "", "video/mp4", "", "", 128*1024)
	preState.Lock.Lock()
	preState.TargetTier = TierS3
	preState.DiskMaterialized = true
	preState.IsPrehydrating = true
	preState.WriterActive = true
	preState.Cancel = preCancel
	preState.RangeSet.Add(0, 16*1024)
	preState.DiskRangeSet.Add(0, 16*1024)
	preState.Lock.Unlock()

	preTarget := &blockingThenReadyChunkTarget{
		name:      "s3",
		chunkSize: 16 * 1024,
		started:   make(chan struct{}),
	}
	preTarget.block.Store(true)
	preCM := NewScratchChunkManagerWithTarget(preState, preTarget, 16*1024)
	defer preCM.Close()
	preCM.mu.Lock()
	preCM.uploaded[1] = true
	preCM.mu.Unlock()
	preState.Lock.Lock()
	preState.ChunkManager = preCM
	preState.Lock.Unlock()
	app.Registry.Lock.Lock()
	app.Registry.Files[preKey] = preState
	app.Registry.Lock.Unlock()
	pm.mu.Lock()
	pm.activePrehydrations[preKey] = true
	pm.mu.Unlock()

	preCM.CheckAndTriggerUploads()
	<-preTarget.started

	// 2. Live stream blocked in WaitScratchBudget with generous 64KB buffer ahead (lowReadAhead=8KB):
	// must NOT flap/yield the prehydration during normal pacing.
	liveKey := "healthy_pacing_live.mkv"
	livePart := filepath.Join(app.Config.GetTmpDir(), liveKey+".part")
	if err := os.WriteFile(livePart, make([]byte, 64*1024), 0644); err != nil {
		t.Fatalf("WriteFile livePart error: %v", err)
	}
	liveState := app.NewFileCacheState(liveKey, "http://origin/live2.mkv", "", livePart, "", "video/mp4", "", "", 128*1024)
	liveState.Lock.Lock()
	liveState.TargetTier = TierS3
	liveState.DiskMaterialized = true
	liveState.RangeSet.Add(0, 64*1024)
	liveState.DiskRangeSet.Add(0, 64*1024)
	liveState.ClientOffsets["viewer-1"] = 0
	liveState.Lock.Unlock()

	liveTarget := &slowMockChunkTarget{
		name:      "s3",
		chunkSize: 16 * 1024,
		started:   make(chan struct{}),
	}
	cm := NewScratchChunkManagerWithTarget(liveState, liveTarget, 16*1024)
	defer cm.Close()
	cm.maxInFlightBytes = 32 * 1024 // lowReadAhead = 8KB
	cm.starveYieldDelay = 40 * time.Millisecond
	cm.starveDegradeDelay = 5 * time.Second
	liveState.Lock.Lock()
	liveState.ChunkManager = cm
	liveState.Lock.Unlock()
	cm.AddInFlightBytes(32 * 1024)

	healthyWaitCtx, healthyWaitCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	_ = cm.WaitScratchBudget(healthyWaitCtx)
	healthyWaitCancel()

	preState.Lock.Lock()
	yieldedDuringHealthy := preState.IsYielding
	preState.Lock.Unlock()
	if yieldedDuringHealthy || preCtx.Err() != nil || pm.IsTierUnderContention("s3") || preTarget.aborted.Load() {
		t.Fatalf("Expected healthy read-ahead pacing NOT to yield/abort prehydration (yielding=%v, preCtx=%v, contended=%v, aborted=%v)",
			yieldedDuringHealthy, preCtx.Err(), pm.IsTierUnderContention("s3"), preTarget.aborted.Load())
	}

	// 3. Advance reader so read-ahead shrinks to 4KB (< 8KB lowReadAhead), WITHOUT starving:
	// must proactively yield prehydration AND PauseUploads() immediately while keeping live stream paired.
	liveState.Lock.Lock()
	liveState.ClientOffsets["viewer-1"] = 60 * 1024
	liveState.Lock.Unlock()

	lowBufCtx, lowBufCancel := context.WithTimeout(context.Background(), 160*time.Millisecond)
	_ = cm.WaitScratchBudget(lowBufCtx)
	lowBufCancel()

	preState.Lock.Lock()
	yieldedOnLowBuf := preState.IsYielding
	preState.Lock.Unlock()
	if !yieldedOnLowBuf || preCtx.Err() == nil || !pm.IsTierUnderContention("s3") {
		t.Fatalf("Expected low read-ahead to proactively yield prehydration before starvation (yielding=%v, preCtx=%v, contended=%v)",
			yieldedOnLowBuf, preCtx.Err(), pm.IsTierUnderContention("s3"))
	}
	if !waitForCondition(2*time.Second, func() bool {
		return preTarget.aborted.Load()
	}) {
		t.Fatalf("Expected yielded prehydration in-flight upload to abort via PauseUploads")
	}
	if cm.IsRingBufferMode() {
		t.Fatalf("Expected live stream to stay paired to S3 during proactive yield before starvation delay")
	}
	if !preCM.IsChunkUploaded(1) {
		t.Fatalf("Expected PauseUploads to preserve previously uploaded chunks")
	}

	// 4. Verify ResumeUploads cleanly restarts prehydration uploads once S3 contention clears.
	preTarget.block.Store(false)
	preCM.ResumeUploads()
	if !waitForCondition(2*time.Second, func() bool {
		return preTarget.pushedCh1.Load()
	}) {
		t.Fatalf("Expected prehydration ResumeUploads to push chunk 0 after unpausing")
	}
}

type noopChunkTarget struct {
	name      string
	chunkSize int64
	seq       bool
	cleanedUp atomic.Bool
}

func (t *noopChunkTarget) Name() string       { return t.name }
func (t *noopChunkTarget) IsSequential() bool { return t.seq }
func (t *noopChunkTarget) Concurrency() int   { return 1 }
func (t *noopChunkTarget) SupportsMultipart(totalSize, configuredChunkSize int64) (int64, bool) {
	return t.chunkSize, true
}
func (t *noopChunkTarget) PushChunk(ctx context.Context, key string, chunkIndex int, chunkStart int64, r io.Reader, size int64) error {
	return nil
}
func (t *noopChunkTarget) Commit(ctx context.Context, key string, isMultipart bool, totalParts int, localPartPath string, meta FileMeta, onProgress CommitProgressFunc) error {
	return nil
}
func (t *noopChunkTarget) ReadCommittedChunk(ctx context.Context, key string, chunkIndex int, chunkStart, offsetInChunk, length int64) (io.ReadCloser, error) {
	return nil, errors.New("not implemented")
}
func (t *noopChunkTarget) Cleanup(ctx context.Context, key string) error {
	t.cleanedUp.Store(true)
	return nil
}

func TestManualAddWorkerLiveEdgeAllowedAndNoSilentDrop(t *testing.T) {
	const totalSize = int64(4 * 1024 * 1024)
	payload := make([]byte, totalSize)
	_, _ = rand.Read(payload)

	var mu sync.Mutex
	var requestedStarts []int64
	gateWorker1 := make(chan struct{})
	var gateOnce sync.Once
	w1Ready := make(chan struct{})
	var w1ReadyOnce sync.Once

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		start := int64(0)
		end := totalSize - 1
		if rng != "" {
			parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
			start, _ = strconv.ParseInt(parts[0], 10, 64)
			if parts[1] != "" {
				if parsedEnd, err := strconv.ParseInt(parts[1], 10, 64); err == nil && parsedEnd < end {
					end = parsedEnd
				}
			}
		}
		mu.Lock()
		requestedStarts = append(requestedStarts, start)
		mu.Unlock()

		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)

		if start == 0 {
			_, _ = w.Write(payload[:128*1024])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			w1ReadyOnce.Do(func() { close(w1Ready) })
			select {
			case <-gateWorker1:
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write(payload[128*1024 : end+1])
			return
		}
		_, _ = w.Write(payload[start : end+1])
	}))
	defer origin.Close()

	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 16 * 1024 * 1024
		c.CacheMaxBytes = 32 * 1024 * 1024
		c.CacheMaxItemPct = 90
		c.MaxUpstreamWorkers = 2
		c.SchedulerMinTime = 100 * time.Millisecond
		c.ClientHydrationWait = 500 * time.Millisecond
		c.StarvationStallTimeout = 10 * time.Second
		c.WritebackBufferSize = 64 * 1024
		c.CacheRevalidateInterval = 1 * time.Hour
		c.StorageBackend = "disk"
	})

	key := "manual_add_live_edge.mkv"
	partPath := filepath.Join(app.Config.GetTmpDir(), key+".part")
	finalPath := filepath.Join(app.Config.GetCacheDir(), key)
	state := app.NewFileCacheState(key, origin.URL+"/video.mkv", finalPath, partPath, finalPath+".json", "video/x-matroska", "", "", totalSize)
	state.DiskMaterialized = true
	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	defer func() {
		gateOnce.Do(func() { close(gateWorker1) })
		CancelCoordinator(state)
		state.coordMu.Lock()
		state.coordMu.Unlock()
		WaitForPendingCommits()
	}()

	StartCoordinator(state, nil)
	select {
	case <-w1Ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Worker 1 initial data")
	}
	if !waitForCondition(2*time.Second, func() bool {
		return state.RangeSet.TotalBytes() >= 128*1024
	}) {
		t.Fatal("timed out waiting for RangeSet to advance to 128KB")
	}

	// Live-edge starving right at Worker 1's leading edge (128KB + 64KB <= 512KB window).
	state.Lock.Lock()
	state.Starving["live-edge"] = 192 * 1024
	state.StarvingSince["live-edge"] = time.Now()
	state.Lock.Unlock()

	// Genuine distant skip must still be rejected with 409 Conflict.
	state.Lock.Lock()
	state.Starving["distant-skip"] = 3 * 1024 * 1024
	state.Lock.Unlock()
	rrSkip := httptest.NewRecorder()
	app.handleAddWorker(rrSkip, httptest.NewRequest(http.MethodPost, "/api/hydration/add-worker?key="+key, nil))
	if rrSkip.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for distant uncovered skip, got %d (%s)", rrSkip.Code, rrSkip.Body.String())
	}
	state.Lock.Lock()
	delete(state.Starving, "distant-skip")
	state.Lock.Unlock()

	// Live-edge wait alone MUST allow manual +Worker (200 OK) AND spawn Worker 2 without silent drop.
	rrAdd := httptest.NewRecorder()
	app.handleAddWorker(rrAdd, httptest.NewRequest(http.MethodPost, "/api/hydration/add-worker?key="+key, nil))
	if rrAdd.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from handleAddWorker during live-edge wait, got %d (%s)", rrAdd.Code, rrAdd.Body.String())
	}

	if !waitForCondition(3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, s := range requestedStarts {
			if s > 512*1024 {
				return true
			}
		}
		return false
	}) {
		mu.Lock()
		got := append([]int64(nil), requestedStarts...)
		mu.Unlock()
		t.Fatalf("expected manual Worker 2 to spawn at gap midpoint without silent drop, got starts=%v", got)
	}
}

func TestScratchBudgetSoftBypassAndDeadZoneSaturation(t *testing.T) {
	const chunkSize = int64(64 * 1024)
	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 128 * 1024 // 2 chunks
		c.TmpMinDiskFreeBytes = 1
		c.EnableEpisodePrehydration = true
		c.S3Config = S3Config{Bucket: "budget-test", ChunkSize: chunkSize, UploadConcurrency: 1}
	})
	app.Config.StorageBackend = "s3"
	app.Storage = nil
	app.CacheIndex = nil
	app.StorageHealth = nil
	app.BindSubsystems()
	tmpDir := app.Config.GetTmpDir()

	// Part A: Soft-cap bypass for healers and >=50%-complete non-gapped chunks; blocks empty chunk; respects minFreeDiskBytes.
	stA := app.NewFileCacheState("bypass.mkv", "http://origin/bypass.mkv", "", filepath.Join(tmpDir, "bypass.mkv.part"), "", "video/mp4", "", "", 5*chunkSize)
	targetA := &noopChunkTarget{name: "s3", chunkSize: chunkSize}
	cmA := NewScratchChunkManagerWithTarget(stA, targetA, chunkSize)
	defer cmA.Close()
	cmA.maxInFlightBytes = 128 * 1024
	cmA.minFreeDiskBytes = 0
	stA.Lock.Lock()
	stA.ChunkManager = cmA
	stA.Lock.Unlock()

	// Chunk 0: 75% complete, no gap (eligible for >=50% soft bypass)
	stA.RangeSet.Add(0, 48*1024)
	// Chunk 1: 25% complete with a gap (eligible ONLY when isHealing=true)
	stA.RangeSet.Add(chunkSize, chunkSize+16*1024)
	stA.RecordQuarantinedGap(chunkSize+16*1024, chunkSize+32*1024)
	// Chunk 2: empty (must stay blocked at maxInFlightBytes)
	cmA.AddInFlightBytes(128 * 1024)

	if !cmA.HasScratchBudgetForOffset(48*1024, false) {
		t.Fatalf("expected >=50%% complete non-gapped chunk to bypass soft maxInFlightBytes")
	}
	if cmA.HasScratchBudgetForOffset(chunkSize+16*1024, false) {
		t.Fatalf("expected <50%% gapped chunk NOT to bypass soft cap when isHealing=false")
	}
	if !cmA.HasScratchBudgetForOffset(chunkSize+16*1024, true) {
		t.Fatalf("expected gap-healing worker to bypass soft cap for partial chunk")
	}
	if cmA.HasScratchBudgetForOffset(2*chunkSize, false) {
		t.Fatalf("expected empty chunk to remain blocked at maxInFlightBytes")
	}

	// Hard overshoot ceiling (+2*chunkSize) blocks even bypasses.
	cmA.AddInFlightBytes(2 * chunkSize)
	if cmA.HasScratchBudgetForOffset(48*1024, true) {
		t.Fatalf("expected soft cap overshoot ceiling (+2*chunkSize) to block bypass")
	}
	cmA.SubInFlightBytes(2 * chunkSize)

	// Hard minFreeDiskBytes floor must never be bypassed.
	cmA.minFreeDiskBytes = 1 << 60
	if cmA.HasScratchBudgetForOffset(48*1024, true) {
		t.Fatalf("expected impossible minFreeDiskBytes floor to block even bypasses")
	}

	// Part B1: Dead-zone saturation with live client -> immediate ring-buffer degradation + punches partial chunk behind reader.
	livePart := filepath.Join(tmpDir, "dz_live.mkv.part")
	if err := os.WriteFile(livePart, make([]byte, 4*chunkSize), 0644); err != nil {
		t.Fatalf("WriteFile dz_live: %v", err)
	}
	stLive := app.NewFileCacheState("dz_live.mkv", "http://origin/dz_live.mkv", "", livePart, "", "video/mp4", "", "", 4*chunkSize)
	stLive.Lock.Lock()
	stLive.TargetTier = TierS3
	stLive.DiskMaterialized = true
	stLive.Clients["c1"] = make(chan struct{}, 1)
	stLive.ClientOffsets["c1"] = 2 * chunkSize // reader is past chunks 0 and 1
	stLive.Lock.Unlock()
	// Chunks 0 and 1 each hold 48KB with a dead gap inside -> pinned = 96KB, remaining = 32KB < 64KB chunkSize!
	stLive.RangeSet.Add(0, 48*1024)
	stLive.DiskRangeSet.Add(0, 48*1024)
	stLive.RecordStalledGap(48*1024, chunkSize)
	stLive.RangeSet.Add(chunkSize, chunkSize+48*1024)
	stLive.DiskRangeSet.Add(chunkSize, chunkSize+48*1024)
	stLive.RecordStalledGap(chunkSize+48*1024, 2*chunkSize)

	targetLive := &noopChunkTarget{name: "s3", chunkSize: chunkSize}
	cmLive := NewScratchChunkManagerWithTarget(stLive, targetLive, chunkSize)
	defer cmLive.Close()
	cmLive.maxInFlightBytes = 128 * 1024
	cmLive.minFreeDiskBytes = 0
	cmLive.AddInFlightBytes(128 * 1024)
	stLive.Lock.Lock()
	stLive.ChunkManager = cmLive
	stLive.Lock.Unlock()

	ctxLive, cancelLive := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelLive()
	if err := cmLive.WaitScratchBudgetForOffset(ctxLive, 2*chunkSize, false); err != nil {
		t.Fatalf("expected live dead-zone saturation to degrade to ring buffer and unblock, got: %v", err)
	}
	if !cmLive.IsRingBufferMode() || stLive.GetTargetTier() != TierTmp {
		t.Fatalf("expected ring-buffer mode and TierTmp, got ring=%v tier=%s", cmLive.IsRingBufferMode(), stLive.GetTargetTier())
	}
	if cmLive.RingPunchedCount() == 0 {
		t.Fatalf("expected partial dead-zone chunk behind reader to be punched in ring-buffer mode")
	}

	// Part B2: Dead-zone saturation on background prehydration -> abandons cleanly & passes NextURLs baton.
	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
		pollCh:              make(chan struct{}, 1),
	}
	app.Prehydration = pm
	app.BindSubsystems()
	nextEpURL := "http://origin/ep2.mkv"
	prePart := filepath.Join(tmpDir, "dz_pre.mkv.part")
	if err := os.WriteFile(prePart, make([]byte, 4*chunkSize), 0644); err != nil {
		t.Fatalf("WriteFile dz_pre: %v", err)
	}
	stPre := app.NewFileCacheState("dz_pre.mkv", "http://origin/ep1.mkv", "", prePart, "", "video/mp4", "", "", 4*chunkSize)
	stPre.Lock.Lock()
	stPre.TargetTier = TierS3
	stPre.DiskMaterialized = true
	stPre.IsPrehydrating = true
	stPre.WriterActive = true
	stPre.NextURLs = []string{nextEpURL}
	stPre.Lock.Unlock()
	stPre.RangeSet.Add(0, 48*1024)
	stPre.RecordStalledGap(48*1024, chunkSize)
	stPre.RangeSet.Add(chunkSize, chunkSize+48*1024)
	stPre.RecordStalledGap(chunkSize+48*1024, 2*chunkSize)

	targetPre := &noopChunkTarget{name: "s3", chunkSize: chunkSize}
	cmPre := NewScratchChunkManagerWithTarget(stPre, targetPre, chunkSize)
	defer cmPre.Close()
	cmPre.maxInFlightBytes = 128 * 1024
	cmPre.minFreeDiskBytes = 0
	cmPre.AddInFlightBytes(128 * 1024)
	stPre.Lock.Lock()
	stPre.ChunkManager = cmPre
	stPre.Lock.Unlock()
	app.Registry.Lock.Lock()
	app.Registry.Files[stPre.Key] = stPre
	app.Registry.Lock.Unlock()

	errSat := cmPre.WaitScratchBudgetForOffset(context.Background(), 2*chunkSize, false)
	if !errors.Is(errSat, errScratchDeadZoneSaturated) {
		t.Fatalf("expected errScratchDeadZoneSaturated for background prehydration, got: %v", errSat)
	}
	abandonAndPassBaton(pm, stPre, "test dead-zone saturation")
	stPre.Lock.Lock()
	gotStatus := stPre.UpstreamStatus
	stPre.Lock.Unlock()
	if gotStatus != "Abandoned" {
		t.Fatalf("expected UpstreamStatus=Abandoned, got %q", gotStatus)
	}
	qSnap := pm.SnapshotQueue()
	if len(qSnap) != 1 || qSnap[0].TargetURL != nextEpURL {
		t.Fatalf("expected NextURLs baton %q enqueued, got %+v", nextEpURL, qSnap)
	}
}

func TestBudgetWaitWorkerExemptFromStallAndPreConnectGate(t *testing.T) {
	const chunkSize = int64(64 * 1024)
	const totalSize = 4 * chunkSize
	app := newBareTestApp(t, func(c *Config) {
		c.TmpFileMaxBytes = 128 * 1024
		c.TmpMinDiskFreeBytes = 0
		c.MaxUpstreamWorkers = 1
		c.StarvationStallTimeout = 80 * time.Millisecond
		c.StallTeardownCooldown = 20 * time.Millisecond
		c.WritebackBufferSize = 64 * 1024
		c.CacheRevalidateInterval = 1 * time.Hour
		c.S3Config = S3Config{Bucket: "pause-test", ChunkSize: chunkSize, UploadConcurrency: 1}
	})
	app.Config.StorageBackend = "s3"
	app.Storage = nil
	app.CacheIndex = nil
	app.StorageHealth = nil
	app.Prehydration = nil
	app.LogBroker = nil
	app.BindSubsystems()

	var originHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", totalSize-1, totalSize))
		w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(make([]byte, totalSize))
	}))
	defer srv.Close()

	key := "budget_pause.mkv"
	partPath := filepath.Join(app.Config.GetTmpDir(), key+".part")
	if err := os.WriteFile(partPath, make([]byte, totalSize), 0644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	state := app.NewFileCacheState(key, srv.URL+"/ep.mkv", "", partPath, "", "video/mp4", "", "", totalSize)
	target := &noopChunkTarget{name: "s3", chunkSize: chunkSize}
	cm := NewScratchChunkManagerWithTarget(state, target, chunkSize)
	defer cm.Close()
	cm.maxInFlightBytes = 128 * 1024
	cm.minFreeDiskBytes = 0
	// Full budget with zero partial chunks -> worker MUST pause BEFORE dialing upstream.
	cm.AddInFlightBytes(128 * 1024)
	state.Lock.Lock()
	state.TargetTier = TierS3
	state.DiskMaterialized = true
	state.IsPrehydrating = true
	state.ChunkManager = cm
	state.Lock.Unlock()
	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	oldProbe := probeNextReadableOffsetWithStateFn
	var probeCalls atomic.Int32
	probeNextReadableOffsetWithStateFn = func(ctx context.Context, st *FileCacheState, stallOffset int64) (int64, error) {
		probeCalls.Add(1)
		return 0, errors.New("probe should not run while budget-paused")
	}
	defer func() { probeNextReadableOffsetWithStateFn = oldProbe }()

	StartCoordinator(state, nil)
	defer func() {
		CancelCoordinator(state)
		state.coordMu.Lock()
		state.coordMu.Unlock()
		WaitForPendingCommits()
	}()

	if !waitForCondition(2*time.Second, func() bool {
		state.WorkersLock.Lock()
		defer state.WorkersLock.Unlock()
		return len(state.ActiveWorkers) == 1 && state.ActiveWorkers[0].StatusString(80*time.Millisecond) == "paused"
	}) {
		t.Fatal("timed out waiting for worker to enter paused budget-wait state")
	}

	// Wait across multiple stallTimeout intervals: worker must NOT be killed, probed, or dial upstream.
	time.Sleep(450 * time.Millisecond)
	state.WorkersLock.Lock()
	wCount := len(state.ActiveWorkers)
	var wStall time.Duration
	var wStatus string
	var wID int
	if wCount > 0 {
		wID = state.ActiveWorkers[0].id
		wStall = state.ActiveWorkers[0].stallDuration()
		wStatus = state.ActiveWorkers[0].StatusString(80 * time.Millisecond)
	}
	state.WorkersLock.Unlock()

	if wCount != 1 || wID != 1 || wStatus != "paused" || wStall != 0 {
		t.Fatalf("expected same Worker #1 paused with stallDuration=0, got count=%d id=%d status=%q stall=%s", wCount, wID, wStatus, wStall)
	}
	if originHits.Load() != 0 {
		t.Fatalf("expected pre-connect budget gate to prevent dialing upstream while paused, got %d hits", originHits.Load())
	}
	if probeCalls.Load() != 0 || (state.Gaps != nil && state.Gaps.HasAny()) {
		t.Fatalf("expected no dead-zone probes or fake gaps while budget-paused (probes=%d)", probeCalls.Load())
	}

	// Release budget -> worker immediately dials upstream and finishes downloading.
	cm.SubInFlightBytes(128 * 1024)
	if !waitForCondition(3*time.Second, func() bool {
		return originHits.Load() > 0 && state.RangeSet.IsComplete(totalSize)
	}) {
		t.Fatalf("expected worker to resume and complete download once budget freed (hits=%d, downloaded=%d/%d)",
			originHits.Load(), state.RangeSet.TotalBytes(), totalSize)
	}
}
