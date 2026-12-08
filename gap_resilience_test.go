package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGapTrackerLifecycleAndInvariants(t *testing.T) {
	oldBase := gapRetryBaseInterval
	gapRetryBaseInterval = 15 * time.Second
	defer func() { gapRetryBaseInterval = oldBase }()

	gt := NewGapTracker()
	now := time.Unix(1700000000, 0)

	// 1. Gaps > MaxDeadZoneSkip (16MB) must be rejected
	if created, _ := gt.Record(0, MaxDeadZoneSkip+1, GapQuarantined, now); created || gt.HasAny() {
		t.Fatalf("Expected gap > MaxDeadZoneSkip to be rejected")
	}

	// 2. Quarantined gap must NOT allow reader zero-fill
	if created, promoted := gt.Record(1000, 2000, GapQuarantined, now); !created || promoted {
		t.Fatalf("Expected quarantined gap to be created without promotion, got created=%v promoted=%v", created, promoted)
	}
	if end, ok := gt.CheckZeroFill(1500); ok || end != 0 {
		t.Fatalf("Expected GapQuarantined NOT to allow zero-fill, got end=%d ok=%v", end, ok)
	}
	if skipEnd, cooling := gt.IsCoolingDown(1500, now.Add(5*time.Second)); !cooling || skipEnd != 2000 {
		t.Fatalf("Expected gap to be cooling down at +5s, got skipEnd=%d cooling=%v", skipEnd, cooling)
	}

	// 3. Exponential per-gap retry backoff: 15s -> 30s -> 60s -> 120s (capped)
	if b, found := gt.MarkAttemptFailed(1500, now.Add(15*time.Second)); !found || b != 30*time.Second {
		t.Fatalf("Expected attempt 2 backoff=30s, got %s (found=%v)", b, found)
	}
	if b, _ := gt.MarkAttemptFailed(1500, now.Add(45*time.Second)); b != 60*time.Second {
		t.Fatalf("Expected attempt 3 backoff=60s, got %s", b)
	}
	if b, _ := gt.MarkAttemptFailed(1500, now.Add(105*time.Second)); b != 120*time.Second {
		t.Fatalf("Expected attempt 4 backoff=120s, got %s", b)
	}
	if b, _ := gt.MarkAttemptFailed(1500, now.Add(225*time.Second)); b != 120*time.Second {
		t.Fatalf("Expected attempt 5 backoff capped at 120s, got %s", b)
	}

	// 4. Proximity check detects approaching reader
	if gs, ge, found := gt.NextApproachingQuarantinedGap([]int64{800}, 500, now.Add(240*time.Second), 5*time.Second); !found || gs != 1000 || ge != 2000 {
		t.Fatalf("Expected approaching reader at 800 to detect gap [1000,2000), got gs=%d ge=%d found=%v", gs, ge, found)
	}

	// 5. Promote to DeadZeroFill and verify never downgrades back to Quarantined
	if end, promoted := gt.PromoteToDead(1500); !promoted || end != 2000 {
		t.Fatalf("Expected PromoteToDead to upgrade [1000,2000), got end=%d promoted=%v", end, promoted)
	}
	if _, promoted := gt.Record(1000, 2000, GapQuarantined, now); promoted {
		t.Fatalf("Unexpected downgrade/re-promotion on GapDeadZeroFill")
	}
	if end, ok := gt.CheckZeroFill(1500); !ok || end != 2000 {
		t.Fatalf("Expected GapDeadZeroFill to allow zero-fill, got end=%d ok=%v", end, ok)
	}

	// 6. Overlapping record past MaxDeadZoneSkip keeps intervals disjoint and <= 16MB
	gt.Record(10*1024*1024, 20*1024*1024, GapQuarantined, now)
	gt.Record(18*1024*1024, 30*1024*1024, GapQuarantined, now)
	snap := gt.Snapshot(now)
	for i := 0; i < len(snap); i++ {
		if snap[i].End-snap[i].Start > MaxDeadZoneSkip {
			t.Fatalf("Gap %d exceeded MaxDeadZoneSkip: %+v", i, snap[i])
		}
		if i > 0 && snap[i].Start < snap[i-1].End {
			t.Fatalf("Gaps overlapped: %+v and %+v", snap[i-1], snap[i])
		}
	}

	// 7. ReconcileWithRangeSet trims partial heal and deletes full heal
	rs := NewRangeSet()
	rs.Add(1000, 1400)
	rs.Add(1700, 2000)
	healed := gt.ReconcileWithRangeSet(rs, now.Add(250*time.Second))
	if len(healed) != 0 {
		t.Fatalf("Expected partial heal not to emit completion event yet, got %+v", healed)
	}
	if tg, ok := gt.Contains(1500); !ok || tg.Start != 1400 || tg.End != 1700 {
		t.Fatalf("Expected trimmed gap [1400, 1700), got tg=%+v ok=%v", tg, ok)
	}
	rs.Add(1400, 1700)
	healed = gt.ReconcileWithRangeSet(rs, now.Add(255*time.Second))
	if len(healed) != 1 || !healed[0].WasDead || !healed[0].HadZeroFill || healed[0].TimeToHeal != 255*time.Second {
		t.Fatalf("Expected full heal event with WasDead=true HadZeroFill=true, got %+v", healed)
	}
}

func TestWorkerHeader206ZeroByteHangEscalatesToProbe(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:           tmpDir,
		TmpDir:             tmpDir,
		MaxUpstreamWorkers: 1,
		MaxUpstreamRetries: 8,
		StorageBackend:     "disk",
	}
	GlobalStorage = NewLocalStorageBackend(tmpDir, tmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}

	coordinatorSleepMu.Lock()
	oldSleep := coordinatorSleepFn
	coordinatorSleepFn = func(d time.Duration) {}
	coordinatorSleepMu.Unlock()
	defer func() {
		coordinatorSleepMu.Lock()
		coordinatorSleepFn = oldSleep
		coordinatorSleepMu.Unlock()
	}()

	const totalSize = int64(2 * 1024 * 1024)
	const deadEnd = int64(512 * 1024)
	payload := bytes.Repeat([]byte{0x5A}, int(totalSize))

	var zeroByte206Hits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		if end <= start || end >= totalSize {
			end = totalSize - 1
		}
		if start < deadEnd {
			zeroByte206Hits.Add(1)
			// Respond HTTP 206 Partial Content headers then immediately close with 0 body bytes!
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
			w.WriteHeader(http.StatusPartialContent)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer ts.Close()

	oldProbeFn := probeNextReadableOffsetFn
	probeCalled := make(chan int64, 4)
	probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
		select {
		case probeCalled <- stallOffset:
		default:
		}
		return deadEnd, nil
	}
	defer func() { probeNextReadableOffsetFn = oldProbeFn }()

	key := "header206_zero_bytes.mkv"
	state := NewFileCacheState(key, ts.URL, filepath.Join(tmpDir, key), filepath.Join(tmpDir, key+".part"), filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()
	defer func() {
		stopTestCoordinator(t, state)
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			state.Lock.Lock()
			comm := state.IsCommitting || state.WriterActive
			state.Lock.Unlock()
			if !comm {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	StartCoordinator(state, nil)

	select {
	case off := <-probeCalled:
		if off != 0 {
			t.Fatalf("Expected dead-zone probe at 0 after 3 header-206 zero-byte failures, got %d", off)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("Timed out waiting for 206 zero-byte failures to escalate to probe (hits=%d)", zeroByte206Hits.Load())
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if state.RangeSet.AvailableFrom(deadEnd) >= totalSize-deadEnd {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if state.RangeSet.AvailableFrom(deadEnd) < totalSize-deadEnd {
		t.Fatalf("Expected downstream [%d, %d) to hydrate after leapfrog, got avail=%d",
			deadEnd, totalSize, state.RangeSet.AvailableFrom(deadEnd))
	}
	if hits := zeroByte206Hits.Load(); hits < 3 {
		t.Fatalf("Expected at least 3 failed 206 hits before probe bypass, got %d", hits)
	}
}

func TestProactiveBufferedStallQuarantinesAndHealsBeforeReader(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:               tmpDir,
		TmpDir:                 tmpDir,
		MaxUpstreamWorkers:     1,
		MaxUpstreamRetries:     8,
		StarvationStallTimeout: 75 * time.Millisecond, // Proactive = 2x = 150ms
		StallTeardownCooldown:  10 * time.Millisecond,
		ClientHydrationWait:    2 * time.Second,
		StorageBackend:         "disk",
	}
	GlobalStorage = NewLocalStorageBackend(tmpDir, tmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}

	oldBase := gapRetryBaseInterval
	gapRetryBaseInterval = 150 * time.Millisecond
	defer func() { gapRetryBaseInterval = oldBase }()

	coordinatorSleepMu.Lock()
	oldSleep := coordinatorSleepFn
	coordinatorSleepFn = func(d time.Duration) { time.Sleep(2 * time.Millisecond) }
	coordinatorSleepMu.Unlock()
	defer func() {
		coordinatorSleepMu.Lock()
		coordinatorSleepFn = oldSleep
		coordinatorSleepMu.Unlock()
	}()

	const totalSize = int64(80 * 1024 * 1024)
	const preBuffered = int64(40 * 1024 * 1024) // >= 32MB buffered ahead of reader at 0!
	const gapEnd = preBuffered + 512*1024
	const chunkByte = byte(0x7B)

	var gapStartAttempts atomic.Int32
	var gapRecovered atomic.Bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		end = totalSize - 1
		if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); n == 1 {
			end = totalSize - 1
		}
		if end >= totalSize {
			end = totalSize - 1
		}

		if start == preBuffered && !gapRecovered.Load() {
			attempt := gapStartAttempts.Add(1)
			if attempt <= 2 {
				// Hang silently on the stalled sector so coordinator triggers Step 1 reconnect + Step 2 proactive probe!
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
				w.WriteHeader(http.StatusPartialContent)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
				}
				return
			}
		}

		// After post-gap runway finishes or on heal pass, mark origin recovered on attempt >= 3
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		rem := end - start + 1
		block := bytes.Repeat([]byte{chunkByte}, 256*1024)
		for rem > 0 {
			toWrite := rem
			if toWrite > int64(len(block)) {
				toWrite = int64(len(block))
			}
			if _, werr := w.Write(block[:toWrite]); werr != nil {
				return
			}
			rem -= toWrite
		}
	}))
	defer ts.Close()

	oldProbeFn := probeNextReadableOffsetFn
	probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
		if stallOffset == preBuffered {
			return gapEnd, nil
		}
		return 0, fmt.Errorf("unexpected probe offset %d", stallOffset)
	}
	defer func() { probeNextReadableOffsetFn = oldProbeFn }()

	key := "proactive_quarantine_heal.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	finalPath := filepath.Join(tmpDir, key)
	state := NewFileCacheState(key, ts.URL, finalPath, partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	f, err := os.Create(partPath)
	if err != nil {
		t.Fatalf("Create partPath failed: %v", err)
	}
	if err := f.Truncate(totalSize); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate failed: %v", err)
	}
	// Pre-populate [0, 40MB) as already buffered on disk
	seed := bytes.Repeat([]byte{chunkByte}, 1024*1024)
	for off := int64(0); off < preBuffered; off += int64(len(seed)) {
		_, _ = f.WriteAt(seed, off)
	}
	_ = f.Close()
	state.DiskMaterialized = true
	state.RangeSet.Add(0, preBuffered)
	state.DiskRangeSet.Add(0, preBuffered)

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()
	defer func() {
		stopTestCoordinator(t, state)
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			state.Lock.Lock()
			comm := state.IsCommitting || state.WriterActive
			state.Lock.Unlock()
			if !comm {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// Attach a live reader at offset 0 (40MB read-ahead buffered!)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	reader := NewCacheReader(ctx, state, nil)
	defer reader.Close()
	state.SetClientOffset(reader.clientID, 0)

	StartCoordinator(state, nil)

	// Wait for proactive stall to quarantine [40MB, 40.5MB) and jump ahead to gapEnd
	deadline := time.Now().Add(4 * time.Second)
	sawQuarantined := false
	for time.Now().Before(deadline) {
		tg, inGap := state.Gaps.Contains(preBuffered)
		if inGap && tg.Status == GapQuarantined && state.RangeSet.AvailableFrom(gapEnd) > 0 {
			sawQuarantined = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !sawQuarantined {
		t.Fatalf("Expected proactive stall to quarantine [%d, %d) and stream downstream runway (gaps=%+v, availAtGapEnd=%d)",
			preBuffered, gapEnd, state.Gaps.Snapshot(time.Now()), state.RangeSet.AvailableFrom(gapEnd))
	}

	// Verify quarantined gap is NOT zero-filled for readers
	if end, ok := state.Gaps.CheckZeroFill(preBuffered); ok || end != 0 {
		t.Fatalf("Expected quarantined gap NOT to permit reader zero-fill before reader hits it")
	}

	// Now allow upstream origin to recover so the circling-back heal pass fills [preBuffered, gapEnd) losslessly!
	gapRecovered.Store(true)

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if FileExists(finalPath) && !state.Gaps.HasAny() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if state.Gaps.HasAny() || !FileExists(finalPath) {
		t.Fatalf("Expected quarantined gap to heal losslessly and commit final file (gaps=%+v, finalExists=%v, rangeBytes=%d/%d)",
			state.Gaps.Snapshot(time.Now()), FileExists(finalPath), state.RangeSet.TotalBytes(), totalSize)
	}
}

func TestSingleWorkerRunwayOvertakeAndEOFBackfill(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:               tmpDir,
		TmpDir:                 tmpDir,
		MaxUpstreamWorkers:     1,
		MaxUpstreamRetries:     8,
		StarvationStallTimeout: 75 * time.Millisecond,
		StallTeardownCooldown:  10 * time.Millisecond,
		StorageBackend:         "disk",
	}
	GlobalStorage = NewLocalStorageBackend(tmpDir, tmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}

	oldBase := gapRetryBaseInterval
	gapRetryBaseInterval = 120 * time.Millisecond
	defer func() { gapRetryBaseInterval = oldBase }()

	coordinatorSleepMu.Lock()
	oldSleep := coordinatorSleepFn
	coordinatorSleepFn = func(d time.Duration) { time.Sleep(2 * time.Millisecond) }
	coordinatorSleepMu.Unlock()
	defer func() {
		coordinatorSleepMu.Lock()
		coordinatorSleepFn = oldSleep
		coordinatorSleepMu.Unlock()
	}()

	const totalSize = int64(2 * 1024 * 1024)
	const gapStart = int64(256 * 1024)
	const gapEnd = int64(512 * 1024)

	var gapRecovered atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		end = totalSize - 1
		if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); n == 1 {
			end = totalSize - 1
		}
		if end >= totalSize {
			end = totalSize - 1
		}
		if start < gapStart && end >= gapStart && !gapRecovered.Load() {
			// Deliver healthy prefix up to gapStart, then drop connection at gapStart!
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, totalSize-1, totalSize))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(bytes.Repeat([]byte{0x44}, int(gapStart-start)))
			return
		}
		if start >= gapStart && start < gapEnd && !gapRecovered.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(bytes.Repeat([]byte{0x44}, int(end-start+1)))
	}))
	defer ts.Close()

	oldProbeFn := probeNextReadableOffsetFn
	probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
		if stallOffset >= gapStart && stallOffset < gapEnd {
			return gapEnd, nil
		}
		return 0, fmt.Errorf("no gap")
	}
	defer func() { probeNextReadableOffsetFn = oldProbeFn }()

	key := "single_worker_eof_backfill.mkv"
	finalPath := filepath.Join(tmpDir, key)
	state := NewFileCacheState(key, ts.URL, finalPath, filepath.Join(tmpDir, key+".part"), filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()
	defer func() {
		stopTestCoordinator(t, state)
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			state.Lock.Lock()
			comm := state.IsCommitting || state.WriterActive
			state.Lock.Unlock()
			if !comm {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	reader := NewCacheReader(ctx, state, nil)
	defer reader.Close()

	StartCoordinator(state, nil)

	// Reader streams sequentially across [0, totalSize), hitting [gapStart, gapEnd) -> promotes to GapDeadZeroFill,
	// zero-fills cleanly into cached downstream runway, and finishes reading to EOF!
	readBuf := make([]byte, 64*1024)
	var totalRead int64
	for totalRead < totalSize {
		n, rerr := reader.ReadAt(readBuf, totalRead)
		if n > 0 {
			totalRead += int64(n)
		}
		if rerr != nil {
			t.Fatalf("Reader failed at offset %d/%d: %v", totalRead, totalSize, rerr)
		}
	}

	// File MUST NOT commit while [gapStart, gapEnd) is still unhealed!
	if FileExists(finalPath) || state.RangeSet.IsComplete(totalSize) {
		t.Fatalf("File must NEVER commit while dead zone remains unhealed (complete=%v)", state.RangeSet.IsComplete(totalSize))
	}
	if !state.Gaps.HasAny() {
		t.Fatalf("Expected dead gap to still be tracked awaiting EOF backfill")
	}

	// Now origin recovers: EOF backfill (Level 5) must heal [gapStart, gapEnd) and commit cleanly!
	gapRecovered.Store(true)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if FileExists(finalPath) && !state.Gaps.HasAny() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !FileExists(finalPath) || state.Gaps.HasAny() {
		t.Fatalf("Expected EOF backfill to heal DeadZeroFill gap and commit final file (finalExists=%v, gaps=%+v)",
			FileExists(finalPath), state.Gaps.Snapshot(time.Now()))
	}
}

func TestMultiWorkerScoutAndParallelHealer(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:               tmpDir,
		TmpDir:                 tmpDir,
		MaxUpstreamWorkers:     2,
		MaxUpstreamRetries:     8,
		StarvationStallTimeout: 75 * time.Millisecond,
		StallTeardownCooldown:  10 * time.Millisecond,
		StorageBackend:         "disk",
	}
	GlobalStorage = NewLocalStorageBackend(tmpDir, tmpDir)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}

	oldBase := gapRetryBaseInterval
	gapRetryBaseInterval = 150 * time.Millisecond
	defer func() { gapRetryBaseInterval = oldBase }()

	coordinatorSleepMu.Lock()
	oldSleep := coordinatorSleepFn
	coordinatorSleepFn = func(d time.Duration) { time.Sleep(2 * time.Millisecond) }
	coordinatorSleepMu.Unlock()
	defer func() {
		coordinatorSleepMu.Lock()
		coordinatorSleepFn = oldSleep
		coordinatorSleepMu.Unlock()
	}()

	const totalSize = int64(80 * 1024 * 1024)
	const gapStart = int64(40 * 1024 * 1024)
	const gapEnd = gapStart + 512*1024

	var gapRecovered atomic.Bool
	var stallAttempts atomic.Int32
	var mu sync.Mutex
	var requestedRanges []int64

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		end = totalSize - 1
		if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); n == 1 {
			end = totalSize - 1
		}
		if end >= totalSize {
			end = totalSize - 1
		}

		mu.Lock()
		requestedRanges = append(requestedRanges, start)
		mu.Unlock()

		if start == gapStart && !gapRecovered.Load() {
			if stallAttempts.Add(1) <= 2 {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
				w.WriteHeader(http.StatusPartialContent)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
				}
				return
			}
		}

		// Throttle scout slightly so parallel healer runs concurrently before EOF!
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		rem := end - start + 1
		block := bytes.Repeat([]byte{0x33}, 256*1024)
		for rem > 0 {
			toWrite := rem
			if toWrite > int64(len(block)) {
				toWrite = int64(len(block))
			}
			if _, werr := w.Write(block[:toWrite]); werr != nil {
				return
			}
			rem -= toWrite
			if start == gapEnd {
				time.Sleep(5 * time.Millisecond)
			}
		}
	}))
	defer ts.Close()

	oldProbeFn := probeNextReadableOffsetFn
	probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
		return gapEnd, nil
	}
	defer func() { probeNextReadableOffsetFn = oldProbeFn }()

	key := "multiworker_scout_healer.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	finalPath := filepath.Join(tmpDir, key)
	state := NewFileCacheState(key, ts.URL, finalPath, partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	f, _ := os.Create(partPath)
	_ = f.Truncate(totalSize)
	_ = f.Close()
	state.DiskMaterialized = true
	state.RangeSet.Add(0, gapStart)
	state.DiskRangeSet.Add(0, gapStart)

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()
	defer func() {
		stopTestCoordinator(t, state)
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			state.Lock.Lock()
			comm := state.IsCommitting || state.WriterActive
			state.Lock.Unlock()
			if !comm {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reader := NewCacheReader(ctx, state, nil)
	defer reader.Close()
	state.SetClientOffset(reader.clientID, 0)

	StartCoordinator(state, nil)

	// Wait for Scout to start at gapEnd while [gapStart, gapEnd) is quarantined
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := state.Gaps.Contains(gapStart); ok && state.RangeSet.AvailableFrom(gapEnd) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, ok := state.Gaps.Contains(gapStart); !ok || state.RangeSet.AvailableFrom(gapEnd) == 0 {
		t.Fatalf("Expected scout to jump to gapEnd while gapStart is quarantined")
	}

	// Recover origin and wait for parallel healer + scout to finish and commit
	gapRecovered.Store(true)

	deadline = time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if FileExists(finalPath) && !state.Gaps.HasAny() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !FileExists(finalPath) || state.Gaps.HasAny() {
		t.Fatalf("Expected multi-worker scout + parallel healer to complete and commit (final=%v, gaps=%+v)",
			FileExists(finalPath), state.Gaps.Snapshot(time.Now()))
	}
}

func TestDeadZeroFillStaysAliveInGraceAndAbandonsOnTimeout(t *testing.T) {
	saveAndRestoreResilienceGlobals(t)
	tmpDir := t.TempDir()
	deletedCh := make(chan string, 1)
	GlobalStorage = &mockChunkCleanupStorage{
		StorageBackend: NewLocalStorageBackend(tmpDir, tmpDir),
		onDeleteChunks: func(key string) {
			select {
			case deletedCh <- key:
			default:
			}
		},
	}

	GlobalConfig = &Config{
		CacheDir:                  tmpDir,
		TmpDir:                    tmpDir,
		MaxUpstreamWorkers:        1,
		LiveSessionGrace:          200 * time.Millisecond,
		StallAbandonTimeout:       120 * time.Millisecond,
		EnableEpisodePrehydration: true,
		EvictYieldedParts:         true, // Even with EvictYieldedParts=true, gapped live grace must stay alive!
		MinReadThresholdBytes:     64,
		StorageBackend:            "disk",
	}
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}

	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
	}
	GlobalPrehydrationManager = pm

	oldAbandon := zeroProgressSuspensionTimeout
	zeroProgressSuspensionTimeout = 5 * time.Minute // Let GlobalConfig.GetStallAbandonTimeout() drive 120ms!
	defer func() { zeroProgressSuspensionTimeout = oldAbandon }()

	key := "grace_gapped_abandon.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	metaPath := filepath.Join(tmpDir, key+".json")
	_ = os.WriteFile(partPath, make([]byte, 4096), 0644)
	_ = os.WriteFile(metaPath, []byte("{}"), 0644)

	state := NewFileCacheState(key, "http://cdn.test.local/ep1.mkv", filepath.Join(tmpDir, key), partPath, metaPath, "video/x-matroska", "", "", 10000)
	state.DiskMaterialized = true
	state.WriterActive = true
	state.RangeSet.Add(0, 1000)
	state.RangeSet.Add(2000, 5000)
	state.RecordStalledGap(1000, 2000)
	state.NextURLs = []string{"http://cdn.test.local/ep2.mkv"}

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()

	reader := NewCacheReader(context.Background(), state, nil)
	buf := make([]byte, 128)
	if n, err := reader.ReadAt(buf, 0); err != nil || n != 128 {
		t.Fatalf("Initial read failed: n=%d err=%v", n, err)
	}
	reader.graduated.Store(true)

	// Reader disconnects -> must enter LIVE_SESSION_GRACE (NOT clean up incomplete gapped file!)
	if err := reader.Close(); err != nil {
		t.Fatalf("reader.Close() failed: %v", err)
	}

	state.Lock.Lock()
	holdUntil := state.LiveHoldUntil
	state.Lock.Unlock()
	if holdUntil.IsZero() || !FileExists(partPath) {
		t.Fatalf("Expected gapped file to retain LiveHoldUntil and .part on disconnect, got hold=%v exists=%v", holdUntil, FileExists(partPath))
	}

	// Zero-progress check while LiveHoldUntil is active MUST NOT abandon!
	atomic.StoreInt64(&state.LastProgressTimeNano, time.Now().Add(-time.Second).UnixNano())
	pm.checkZeroProgressSuspension()
	if !FileExists(partPath) {
		t.Fatalf("File must stay alive during active LIVE_SESSION_GRACE!")
	}

	// Wait for LIVE_SESSION_GRACE to expire -> downshifts to Prehydrating, still intact
	time.Sleep(250 * time.Millisecond)
	pm.checkExpiredLiveHolds()
	state.Lock.Lock()
	isPre := state.IsPrehydrating
	state.Lock.Unlock()
	if !isPre || !FileExists(partPath) {
		t.Fatalf("Expected expiry to downshift to Prehydrating while keeping .part, got isPre=%v exists=%v", isPre, FileExists(partPath))
	}

	// After STALL_ABANDON_TIMEOUT with 0 new progress, Option 2 abandonment purges everything + passes baton!
	atomic.StoreInt64(&state.LastProgressTimeNano, time.Now().Add(-500*time.Millisecond).UnixNano())
	pm.checkZeroProgressSuspension()

	if FileExists(partPath) || FileExists(metaPath) {
		t.Fatalf("Expected Option 2 abandonment to purge .part and .json")
	}
	GlobalRegistry.Lock.RLock()
	_, inReg := GlobalRegistry.Files[key]
	GlobalRegistry.Lock.RUnlock()
	if inReg {
		t.Fatalf("Expected abandoned asset to be deleted from GlobalRegistry.Files")
	}
	select {
	case delKey := <-deletedCh:
		if delKey != key {
			t.Fatalf("Expected DeleteChunks(%s), got %s", key, delKey)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Expected async DeleteChunks cleanup on Option 2 abandonment")
	}
	pm.mu.Lock()
	qLen := len(pm.queue)
	var nextTarget string
	if qLen > 0 {
		nextTarget = pm.queue[0].TargetURL
	}
	pm.mu.Unlock()
	if qLen != 1 || nextTarget != "http://cdn.test.local/ep2.mkv" {
		t.Fatalf("Expected binge baton passed to ep2.mkv, got queue len=%d target=%q", qLen, nextTarget)
	}
}

func TestDashboardFileSerializesTrackedGaps(t *testing.T) {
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

	key := "dash_gaps_test.mkv"
	state := NewFileCacheState(key, "http://cdn.test.local/dash.mkv", filepath.Join(tmpDir, key), filepath.Join(tmpDir, key+".part"), filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", 100*1024*1024)
	state.DiskMaterialized = true
	state.WriterActive = true
	state.RangeSet.Add(0, 10*1024*1024)
	state.RecordQuarantinedGap(10*1024*1024, 11*1024*1024)
	state.RecordStalledGap(20*1024*1024, 22*1024*1024)

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()

	payloadBytes, err := buildStatePayload()
	if err != nil {
		t.Fatalf("buildStatePayload error: %v", err)
	}
	var parsed struct {
		ActiveDownloads []dashboardFile `json:"active_downloads"`
	}
	if err := json.Unmarshal(payloadBytes, &parsed); err != nil {
		t.Fatalf("Unmarshal error: %v", err)
	}
	if len(parsed.ActiveDownloads) != 1 {
		t.Fatalf("Expected 1 active download, got %d", len(parsed.ActiveDownloads))
	}
	gaps := parsed.ActiveDownloads[0].Gaps
	if len(gaps) != 2 {
		t.Fatalf("Expected 2 serialized gaps, got %+v", gaps)
	}
	if gaps[0].Status != GapQuarantined || gaps[0].Start != 10*1024*1024 || gaps[0].End != 11*1024*1024 {
		t.Fatalf("Unexpected first serialized gap: %+v", gaps[0])
	}
	if gaps[1].Status != GapDeadZeroFill || gaps[1].Start != 20*1024*1024 || gaps[1].End != 22*1024*1024 {
		t.Fatalf("Unexpected second serialized gap: %+v", gaps[1])
	}
}
