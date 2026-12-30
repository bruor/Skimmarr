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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"skimmarr/internal/gaptracker"
)

func TestGapTrackerLifecycleAndInvariants(t *testing.T) {
	oldBase := gaptracker.RetryBaseInterval
	gaptracker.RetryBaseInterval = 15 * time.Second
	defer func() { gaptracker.RetryBaseInterval = oldBase }()

	gt := NewGapTracker()
	now := time.Unix(1700000000, 0)

	// 1. Gaps > MaxDeadZoneSkip (16MB) rejected for zero-fill; > MaxQuarantineGapSpan (64MB) rejected for quarantine.
	if created, _ := gt.Record(0, MaxDeadZoneSkip+1, GapDeadZeroFill, now); created || gt.HasAny() {
		t.Fatalf("Expected dead gap > MaxDeadZoneSkip to be rejected")
	}
	if created, _ := gt.Record(0, MaxQuarantineGapSpan+1, GapQuarantined, now); created || gt.HasAny() {
		t.Fatalf("Expected quarantined gap > MaxQuarantineGapSpan to be rejected")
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

	// 6. Overlapping quarantine records past MaxQuarantineGapSpan (64MB) stay disjoint and <= 64MB;
	// 32MB quarantined gap must never promote to GapDeadZeroFill.
	gt.Record(10*1024*1024, 50*1024*1024, GapQuarantined, now)
	gt.Record(40*1024*1024, 90*1024*1024, GapQuarantined, now)
	if end, ok := gt.PromoteToDead(12 * 1024 * 1024); ok || end != 0 {
		t.Fatalf("Expected 40MB quarantined gap NOT to promote to dead zero-fill, got end=%d ok=%v", end, ok)
	}
	snap := gt.Snapshot(now)
	for i := 0; i < len(snap); i++ {
		if snap[i].End-snap[i].Start > MaxQuarantineGapSpan {
			t.Fatalf("Gap %d exceeded MaxQuarantineGapSpan: %+v", i, snap[i])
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
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 1
		c.MaxUpstreamRetries = 8
		c.StorageBackend = "disk"
	})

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
	state := app.NewFileCacheState(key, ts.URL, filepath.Join(tmpDir, key), filepath.Join(tmpDir, key+".part"), filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()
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
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 1
		c.MaxUpstreamRetries = 8
		c.StarvationStallTimeout = 75 * time.Millisecond // Proactive = 2x = 150ms
		c.StallTeardownCooldown = 10 * time.Millisecond
		c.ClientHydrationWait = 2 * time.Second
		c.StorageBackend = "disk"
	})

	oldBase := gaptracker.RetryBaseInterval
	gaptracker.RetryBaseInterval = 150 * time.Millisecond
	defer func() { gaptracker.RetryBaseInterval = oldBase }()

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
	state := app.NewFileCacheState(key, ts.URL, finalPath, partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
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

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()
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
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 1
		c.MaxUpstreamRetries = 8
		c.StarvationStallTimeout = 75 * time.Millisecond
		c.StallTeardownCooldown = 10 * time.Millisecond
		c.StorageBackend = "disk"
	})

	oldBase := gaptracker.RetryBaseInterval
	gaptracker.RetryBaseInterval = 120 * time.Millisecond
	defer func() { gaptracker.RetryBaseInterval = oldBase }()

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
	state := app.NewFileCacheState(key, ts.URL, finalPath, filepath.Join(tmpDir, key+".part"), filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()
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
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 2
		c.MaxUpstreamRetries = 8
		c.StarvationStallTimeout = 75 * time.Millisecond
		c.StallTeardownCooldown = 10 * time.Millisecond
		c.StorageBackend = "disk"
	})

	oldBase := gaptracker.RetryBaseInterval
	gaptracker.RetryBaseInterval = 150 * time.Millisecond
	defer func() { gaptracker.RetryBaseInterval = oldBase }()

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
	state := app.NewFileCacheState(key, ts.URL, finalPath, partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	f, _ := os.Create(partPath)
	_ = f.Truncate(totalSize)
	_ = f.Close()
	state.DiskMaterialized = true
	state.RangeSet.Add(0, gapStart)
	state.DiskRangeSet.Add(0, gapStart)

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()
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
	tmpDir := t.TempDir()
	deletedCh := make(chan string, 1)
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 1
		c.LiveSessionGrace = 200 * time.Millisecond
		c.StallAbandonTimeout = 120 * time.Millisecond
		c.EnableEpisodePrehydration = true
		c.EvictYieldedParts = true // Even with EvictYieldedParts=true, gapped live grace must stay alive!
		c.MinReadThresholdBytes = 64
		c.StorageBackend = "disk"
	})
	app.Storage = &mockChunkCleanupStorage{
		StorageBackend: NewLocalStorageBackend(tmpDir, tmpDir),
		onDeleteChunks: func(key string) {
			select {
			case deletedCh <- key:
			default:
			}
		},
	}

	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
	}
	app.Prehydration = pm
	app.BindSubsystems()

	oldAbandon := zeroProgressSuspensionTimeout
	zeroProgressSuspensionTimeout = defaultStallAbandonTimeout // Let app.Config.GetStallAbandonTimeout() drive 120ms!
	defer func() { zeroProgressSuspensionTimeout = oldAbandon }()

	key := "grace_gapped_abandon.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	metaPath := filepath.Join(tmpDir, key+".json")
	_ = os.WriteFile(partPath, make([]byte, 4096), 0644)
	_ = os.WriteFile(metaPath, []byte("{}"), 0644)

	state := app.NewFileCacheState(key, "http://cdn.test.local/ep1.mkv", filepath.Join(tmpDir, key), partPath, metaPath, "video/x-matroska", "", "", 10000)
	state.DiskMaterialized = true
	state.WriterActive = true
	state.RangeSet.Add(0, 1000)
	state.RangeSet.Add(2000, 5000)
	state.RecordStalledGap(1000, 2000)
	state.NextURLs = []string{"http://cdn.test.local/ep2.mkv"}

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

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
	app.Registry.Lock.RLock()
	_, inReg := app.Registry.Files[key]
	app.Registry.Lock.RUnlock()
	if inReg {
		t.Fatalf("Expected abandoned asset to be deleted from app.Registry.Files")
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
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.StorageBackend = "disk"
	})

	key := "dash_gaps_test.mkv"
	state := app.NewFileCacheState(key, "http://cdn.test.local/dash.mkv", filepath.Join(tmpDir, key), filepath.Join(tmpDir, key+".part"), filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", 100*1024*1024)
	state.DiskMaterialized = true
	state.WriterActive = true
	state.RangeSet.Add(0, 10*1024*1024)
	state.RecordQuarantinedGap(10*1024*1024, 11*1024*1024)
	state.RecordStalledGap(20*1024*1024, 22*1024*1024)

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	payloadBytes, err := app.buildStatePayload()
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

func TestDispatcharr301SessionURLCaptureReuseAndInvalidation(t *testing.T) {
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.StorageBackend = "disk"
	})

	oldLiveTimeout := liveDeadZoneProbeHopTimeout
	liveDeadZoneProbeHopTimeout = 150 * time.Millisecond
	defer func() { liveDeadZoneProbeHopTimeout = oldLiveTimeout }()

	const (
		barePath    = "/proxy/vod/episode/11111111-2222-3333-4444-555555555555"
		sessionPath = barePath + "/vod_1797653486123_4821"
		totalSize   = int64(4 * 1024 * 1024)
	)
	var (
		bareHits    atomic.Int32
		sessionHits atomic.Int32
		modeMu      sync.Mutex
		mode        = "timeout_first_then_hit_1mb"
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		modeMu.Lock()
		curMode := mode
		modeMu.Unlock()

		if r.URL.Path == barePath {
			bareHits.Add(1)
			if curMode == "no_store_301" {
				w.Header().Set("Cache-Control", "no-store")
			} else {
				w.Header().Set("Cache-Control", "private, max-age=21600")
			}
			w.Header().Set("Location", sessionPath)
			w.WriteHeader(http.StatusMovedPermanently)
			return
		}
		if r.URL.Path == sessionPath {
			hit := sessionHits.Add(1)
			if curMode == "return_429" {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			if curMode == "return_503" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if curMode == "timeout_first_then_hit_1mb" && hit == 1 {
				select {
				case <-time.After(500 * time.Millisecond):
				case <-r.Context().Done():
				}
				return
			}
			if curMode == "serve_ok" {
				payload := bytes.Repeat([]byte{0xAB}, 4096)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-4095/%d", totalSize))
				w.Header().Set("Content-Length", "4096")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload)
				return
			}
			var start, end int64
			_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
			if start >= 1024*1024 {
				n := int(end - start + 1)
				if n <= 0 || n > 65536 {
					n = 4096
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+int64(n)-1, totalSize))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", n))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(bytes.Repeat([]byte{0x42}, n))
				return
			}
			select {
			case <-time.After(500 * time.Millisecond):
			case <-r.Context().Done():
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	// Cross-host 302 and Cache-Control: no-store 301 must NOT be cached
	crossSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
	}))
	defer crossSrv.Close()
	red302 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", crossSrv.URL+"/cdn/file.mkv")
		w.WriteHeader(http.StatusFound)
	}))
	defer red302.Close()

	bareURL := srv.URL + barePath
	expectedSessionURL := srv.URL + sessionPath
	state := app.NewFileCacheState("sess_reuse.mkv", bareURL, filepath.Join(tmpDir, "sess_reuse.mkv"), filepath.Join(tmpDir, "sess_reuse.mkv.part"), filepath.Join(tmpDir, "sess_reuse.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.DiskMaterialized = true
	partFile, err := os.Create(state.PartPath)
	if err != nil {
		t.Fatalf("create part file: %v", err)
	}
	defer partFile.Close()
	state.File = partFile

	// 1. Direct check: cross-host 302 and no-store 301 rejected
	modeMu.Lock()
	mode = "no_store_301"
	modeMu.Unlock()
	obsCtx := withSessionRedirectObserver(context.Background(), func(u string, ttl time.Duration) {
		state.SetUpstreamSessionURL(u, ttl)
	})
	req, _ := http.NewRequestWithContext(obsCtx, "GET", bareURL, nil)
	if resp, err := app.HTTPClient.Do(req); err == nil {
		_ = resp.Body.Close()
	}
	if got := state.GetUpstreamSessionURL(); got != "" {
		t.Fatalf("Expected no-store 301 NOT to be cached, got %q", got)
	}
	req302, _ := http.NewRequestWithContext(obsCtx, "GET", red302.URL+barePath, nil)
	if resp, err := app.HTTPClient.Do(req302); err == nil {
		_ = resp.Body.Close()
	}
	if got := state.GetUpstreamSessionURL(); got != "" {
		t.Fatalf("Expected cross-host 302 NOT to be cached, got %q", got)
	}

	// 2. Probe hop 1 times out after 301; session URL must STILL be captured and reused on hop 2+
	bareHits.Store(0)
	sessionHits.Store(0)
	modeMu.Lock()
	mode = "timeout_first_then_hit_1mb"
	modeMu.Unlock()
	goodOff, rec, err := probeNextReadableOffsetWithOptions(context.Background(), bareURL, 0, totalSize, "TestUA", state.RangeSet, deadZoneProbeOptions{
		State:          state,
		Hops:           liveDeadZoneProbeHops,
		HopTimeout:     liveDeadZoneProbeHopTimeout,
		SkipRefinement: true,
	})
	if err != nil || goodOff != 1024*1024 {
		t.Fatalf("Expected probe to find 1MB offset, got off=%d err=%v", goodOff, err)
	}
	if rec.ProbeTimeouts != 1 {
		t.Fatalf("Expected 1 timeout on hop 1, got %d", rec.ProbeTimeouts)
	}
	if bareHits.Load() != 1 {
		t.Fatalf("Expected bare URL hit exactly once across probe hops, got %d", bareHits.Load())
	}
	if sessionHits.Load() < 2 {
		t.Fatalf("Expected session URL reused on subsequent hop(s), got %d hits", sessionHits.Load())
	}
	if got := state.GetUpstreamSessionURL(); got != expectedSessionURL {
		t.Fatalf("Expected cached session URL %q, got %q", expectedSessionURL, got)
	}

	// 3. Single-worker reconnect reuses cached session URL
	bareHits.Store(0)
	sessionHits.Store(0)
	modeMu.Lock()
	mode = "serve_ok"
	modeMu.Unlock()
	state.RangeSet.Add(4096, totalSize)
	w1 := &Worker{id: 1, startOffset: 0, currentOffset: 0, targetEndOffset: 4096, done: make(chan struct{})}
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
	if bareHits.Load() != 0 || sessionHits.Load() != 1 {
		t.Fatalf("Expected single worker to reuse session URL (bare=0, session=1), got bare=%d session=%d", bareHits.Load(), sessionHits.Load())
	}

	// 4. 2nd concurrent worker must bypass cached session URL and hit bare URL
	state.RangeSet = NewRangeSet()
	state.RangeSet.Add(4096, totalSize)
	bareHits.Store(0)
	sessionHits.Store(0)
	otherW := &Worker{id: 99, startOffset: 4096, currentOffset: 4096, targetEndOffset: totalSize, done: make(chan struct{})}
	w2 := &Worker{id: 2, startOffset: 0, currentOffset: 0, targetEndOffset: 4096, done: make(chan struct{})}
	state.WorkersLock.Lock()
	state.ActiveWorkers = []*Worker{otherW, w2}
	state.WorkersLock.Unlock()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	runDownloadWorker(ctx2, w2, state, make(http.Header), partFile, nil, func(*Worker) {
		state.WorkersLock.Lock()
		state.ActiveWorkers = []*Worker{otherW}
		state.WorkersLock.Unlock()
	}, cancel2)
	if bareHits.Load() != 1 || sessionHits.Load() != 1 {
		t.Fatalf("Expected 2nd concurrent worker to hit bare URL (bare=1, session=1 via 301 follow), got bare=%d session=%d", bareHits.Load(), sessionHits.Load())
	}

	// 5. HTTP 429 and 503 invalidate cached session URL
	for _, tc := range []struct {
		name string
		mode string
	}{
		{"429", "return_429"},
		{"503", "return_503"},
	} {
		state.SetUpstreamSessionURL(expectedSessionURL, time.Hour)
		modeMu.Lock()
		mode = tc.mode
		modeMu.Unlock()
		_, _, _ = probeNextReadableOffsetWithOptions(context.Background(), bareURL, 0, totalSize, "TestUA", NewRangeSet(), deadZoneProbeOptions{
			State:          state,
			Hops:           []int64{1024 * 1024},
			HopTimeout:     liveDeadZoneProbeHopTimeout,
			SkipRefinement: true,
		})
		if got := state.GetUpstreamSessionURL(); got != "" {
			t.Fatalf("Expected HTTP %s to clear cached session URL, got %q", tc.name, got)
		}
	}

	// 6. YieldState clears cached session URL
	state.SetUpstreamSessionURL(expectedSessionURL, time.Hour)
	pm := &PrehydrationManager{activePrehydrations: map[string]bool{state.Key: true}}
	pm.BindApp(app)
	pm.YieldState(state, "test yield")
	if got := state.GetUpstreamSessionURL(); got != "" {
		t.Fatalf("Expected YieldState to clear cached session URL, got %q", got)
	}
}

func TestPrehydrateDeadZoneProbeProfile(t *testing.T) {
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.StorageBackend = "disk"
	})

	oldPreTimeout := prehydrateDeadZoneProbeHopTimeout
	oldLiveTimeout := liveDeadZoneProbeHopTimeout
	prehydrateDeadZoneProbeHopTimeout = 150 * time.Millisecond
	liveDeadZoneProbeHopTimeout = 150 * time.Millisecond
	defer func() {
		prehydrateDeadZoneProbeHopTimeout = oldPreTimeout
		liveDeadZoneProbeHopTimeout = oldLiveTimeout
	}()

	const totalSize = int64(80 * 1024 * 1024)
	var mu sync.Mutex
	var requestedStarts []int64
	var failAll atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		mu.Lock()
		requestedStarts = append(requestedStarts, start)
		mu.Unlock()
		// Readable starting at 3MB (triggers refinement in live mode, coarse 4MB hit with 0 refinement in prehydrate mode)
		if !failAll.Load() && start >= 3*1024*1024 {
			n := int(end - start + 1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+int64(n)-1, totalSize))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", n))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(bytes.Repeat([]byte{0x33}, n))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	state := app.NewFileCacheState("probe_profile.mkv", srv.URL+"/ep.mkv", filepath.Join(tmpDir, "p.mkv"), filepath.Join(tmpDir, "p.mkv.part"), filepath.Join(tmpDir, "p.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.IsPrehydrating = true

	// Background prehydrate: probes 1MB, 4MB (hits 4MB, skips refinement -> 2 requests total)
	goodOff, err := defaultProbeNextReadableOffsetWithState(context.Background(), state, 0)
	if err != nil {
		t.Fatalf("prehydrate probe error: %v", err)
	}
	mu.Lock()
	preStarts := append([]int64{}, requestedStarts...)
	requestedStarts = nil
	mu.Unlock()
	if goodOff != 4*1024*1024 {
		t.Fatalf("Expected prehydrate coarse hit at 4MB without refinement, got %d", goodOff)
	}
	if len(preStarts) != 2 || preStarts[0] != 1*1024*1024 || preStarts[1] != 4*1024*1024 {
		t.Fatalf("Unexpected prehydrate probe sequence: %v", preStarts)
	}

	// Unreadable everywhere: prehydrate sends exactly 5 hops (1MB, 4MB, 16MB, 32MB, 64MB)
	failAll.Store(true)
	mu.Lock()
	requestedStarts = nil
	mu.Unlock()
	_, _ = defaultProbeNextReadableOffsetWithState(context.Background(), state, 0)
	mu.Lock()
	missStarts := append([]int64{}, requestedStarts...)
	requestedStarts = nil
	mu.Unlock()
	if len(missStarts) != 5 || missStarts[0] != 1*1024*1024 || missStarts[1] != 4*1024*1024 || missStarts[2] != 16*1024*1024 || missStarts[3] != 32*1024*1024 || missStarts[4] != 64*1024*1024 {
		t.Fatalf("Expected prehydrate full-miss probe hops [1MB,4MB,16MB,32MB,64MB], got %v", missStarts)
	}

	// Live playback (client attached): uses 256KB..4MB coarse hops + binary-search refinement
	failAll.Store(false)
	state.Lock.Lock()
	state.Clients["live-c1"] = make(chan struct{}, 1)
	state.Lock.Unlock()
	liveOff, err := defaultProbeNextReadableOffsetWithState(context.Background(), state, 0)
	if err != nil {
		t.Fatalf("live probe error: %v", err)
	}
	mu.Lock()
	liveStarts := append([]int64{}, requestedStarts...)
	mu.Unlock()
	if liveStarts[0] != 256*1024 {
		t.Fatalf("Expected live probe to start at 256KB, got %v", liveStarts)
	}
	if liveOff >= 4*1024*1024 {
		t.Fatalf("Expected live probe refinement below 4MB, got %d (requests=%v)", liveOff, liveStarts)
	}
}

func TestPrehydrateGapHealingBackoffCooldownAndLivePromotion(t *testing.T) {
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 1
		c.MaxUpstreamRetries = 2
		c.StarvationStallTimeout = 120 * time.Millisecond
		c.StallTeardownCooldown = 20 * time.Millisecond
		c.StorageBackend = "disk"
	})

	oldLiveBase := gaptracker.RetryBaseInterval
	oldPreBase := gaptracker.PrehydrateRetryBaseInterval
	oldPreMax := gaptracker.PrehydrateRetryMaxInterval
	oldFailCD := gaptracker.PrehydrateHealFailCooldown
	gaptracker.RetryBaseInterval = 15 * time.Second
	gaptracker.PrehydrateRetryBaseInterval = 45 * time.Second
	gaptracker.PrehydrateRetryMaxInterval = 5 * time.Minute
	gaptracker.PrehydrateHealFailCooldown = 30 * time.Second
	defer func() {
		gaptracker.RetryBaseInterval = oldLiveBase
		gaptracker.PrehydrateRetryBaseInterval = oldPreBase
		gaptracker.PrehydrateRetryMaxInterval = oldPreMax
		gaptracker.PrehydrateHealFailCooldown = oldFailCD
	}()

	// 1. Backoff progression: 45s -> 90s -> 180s -> 300s (capped at 5m)
	if got := gapRetryBackoffWithLimits(1, gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval); got != 45*time.Second {
		t.Fatalf("Expected attempt 1 = 45s, got %s", got)
	}
	if got := gapRetryBackoffWithLimits(2, gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval); got != 90*time.Second {
		t.Fatalf("Expected attempt 2 = 90s, got %s", got)
	}
	if got := gapRetryBackoffWithLimits(3, gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval); got != 180*time.Second {
		t.Fatalf("Expected attempt 3 = 180s, got %s", got)
	}
	if got := gapRetryBackoffWithLimits(4, gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval); got != 5*time.Minute {
		t.Fatalf("Expected attempt 4 = 5m, got %s", got)
	}
	if got := gapRetryBackoffWithLimits(5, gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval); got != 5*time.Minute {
		t.Fatalf("Expected attempt 5 capped at 5m, got %s", got)
	}

	// 2. Background prehydrate RecordQuarantinedGap uses 45s initial backoff
	const totalSize = int64(4 * 1024 * 1024)
	state := app.NewFileCacheState("pre_heal.mkv", "http://unused.invalid/ep.mkv", filepath.Join(tmpDir, "ph.mkv"), filepath.Join(tmpDir, "ph.mkv.part"), filepath.Join(tmpDir, "ph.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.IsPrehydrating = true
	state.DiskMaterialized = true
	state.RangeSet.Add(0, 1024*1024)
	state.RangeSet.Add(1536*1024, 2560*1024)
	state.RangeSet.Add(3072*1024, totalSize)
	if !state.RecordQuarantinedGap(1024*1024, 1536*1024) {
		t.Fatalf("Expected gap 1 quarantined")
	}
	if !state.RecordQuarantinedGap(2560*1024, 3072*1024) {
		t.Fatalf("Expected gap 2 quarantined")
	}
	tg1, ok := state.Gaps.Contains(1024 * 1024)
	if !ok {
		t.Fatalf("Expected gap 1 tracked")
	}
	if rem := time.Until(tg1.RetryAfter); rem < 40*time.Second || rem > 46*time.Second {
		t.Fatalf("Expected prehydrate gap 1 initial RetryAfter ~45s, got %s", rem)
	}

	// 3. finishHealingAttemptFailure releases worker after gap 1 fails (does NOT chain into due gap 2)
	var gapReqs atomic.Int32
	var hitOffsetsMu sync.Mutex
	var hitOffsets []string
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gapReqs.Add(1)
		hitOffsetsMu.Lock()
		hitOffsets = append(hitOffsets, r.Header.Get("Range"))
		hitOffsetsMu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failSrv.Close()
	state.URL = failSrv.URL + "/ep.mkv"

	// Force both gaps due now
	state.Gaps.ClampRetryAfter(time.Now().Add(-time.Second))
	partFile, err := os.Create(state.PartPath)
	if err != nil {
		t.Fatalf("create part file: %v", err)
	}
	defer partFile.Close()
	state.File = partFile

	wHeal := &Worker{id: 1, startOffset: 1024 * 1024, currentOffset: 1024 * 1024, targetEndOffset: 1536 * 1024, isHealingGap: 1, done: make(chan struct{})}
	state.WorkersLock.Lock()
	state.ActiveWorkers = []*Worker{wHeal}
	state.WorkersLock.Unlock()
	wCtx, wCancel := context.WithCancel(context.Background())
	defer wCancel()
	runDownloadWorker(wCtx, wHeal, state, make(http.Header), partFile, nil, func(*Worker) {
		state.WorkersLock.Lock()
		state.ActiveWorkers = nil
		state.WorkersLock.Unlock()
	}, wCancel)

	if gapReqs.Load() != 1 {
		hitOffsetsMu.Lock()
		seen := append([]string{}, hitOffsets...)
		hitOffsetsMu.Unlock()
		t.Fatalf("Expected prehydrate healing worker to exit after 1 failed gap without chaining to gap 2, got %d requests: %v", gapReqs.Load(), seen)
	}
	if !state.IsPrehydrateHealCoolingDown(time.Now()) {
		t.Fatalf("Expected file-level prehydrate heal cooldown to be active after failure")
	}
	if _, _, _, found := state.findNextUnclaimedGap(0, 0); found {
		t.Fatalf("Expected findNextUnclaimedGap to suppress due gaps during prehydrate heal cooldown")
	}
	tg1After, _ := state.Gaps.Contains(1024 * 1024)
	if rem := time.Until(tg1After.RetryAfter); rem < 85*time.Second || rem > 91*time.Second {
		t.Fatalf("Expected gap 1 attempt 2 backoff ~90s, got %s", rem)
	}

	// 4. PromoteToLivePlayback clears file cooldown and clamps long RetryAfter back to live cadence
	state.PromoteToLivePlayback(false)
	defer stopTestCoordinator(t, state)
	if state.IsPrehydrateHealCoolingDown(time.Now()) {
		t.Fatalf("Expected PromoteToLivePlayback to clear prehydrate heal cooldown")
	}
	tg1Promoted, _ := state.Gaps.Contains(1024 * 1024)
	if rem := time.Until(tg1Promoted.RetryAfter); rem > gaptracker.RetryBaseInterval+time.Second {
		t.Fatalf("Expected PromoteToLivePlayback to clamp RetryAfter <= %s, got %s", gaptracker.RetryBaseInterval, rem)
	}

	// 5. Background prehydrate healing worker uses prehydrateStallTimeout (3x = 360ms), NOT baseStallTimeout (120ms)
	stallState := app.NewFileCacheState("pre_stall.mkv", "", filepath.Join(tmpDir, "ps.mkv"), filepath.Join(tmpDir, "ps.mkv.part"), filepath.Join(tmpDir, "ps.mkv.json"), "video/x-matroska", "", "", totalSize)
	stallState.IsPrehydrating = true
	stallState.DiskMaterialized = true
	psFile, err := os.Create(stallState.PartPath)
	if err != nil {
		t.Fatalf("create stall part file: %v", err)
	}
	_ = psFile.Close()
	stallState.RangeSet.Add(0, 1024*1024)
	stallState.RangeSet.Add(1536*1024, totalSize)
	stallState.RecordQuarantinedGap(1024*1024, 1536*1024)
	stallState.Gaps.ClampRetryAfter(time.Now().Add(-time.Second))

	stallSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		if end <= start || end >= totalSize {
			end = totalSize - 1
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer stallSrv.Close()
	stallState.URL = stallSrv.URL + "/ep.mkv"
	app.Registry.Lock.Lock()
	app.Registry.Files[stallState.Key] = stallState
	app.Registry.Lock.Unlock()

	StartCoordinator(stallState, make(http.Header))
	defer stopTestCoordinator(t, stallState)

	// Wait past baseStallTimeout (120ms) -> worker must still be alive (~220ms elapsed)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stallState.WorkersLock.Lock()
		n := len(stallState.ActiveWorkers)
		stallState.WorkersLock.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	stallState.WorkersLock.Lock()
	aliveAt200ms := len(stallState.ActiveWorkers)
	stallState.WorkersLock.Unlock()
	if aliveAt200ms == 0 {
		t.Fatalf("Expected prehydrate healing worker to survive past baseStallTimeout (120ms) using prehydrateStallTimeout (360ms)")
	}

	// Wait past prehydrateStallTimeout (360ms + 500ms tick slack) -> coordinator must cancel and set cooldown
	coolDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(coolDeadline) {
		if stallState.IsPrehydrateHealCoolingDown(time.Now()) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !stallState.IsPrehydrateHealCoolingDown(time.Now()) {
		t.Fatalf("Expected prehydrate heal cooldown after healing worker hit prehydrateStallTimeout")
	}
	if !strings.HasPrefix(stallState.URL, "http://") {
		t.Fatalf("Sanity check: canonical URL preserved")
	}
}

func TestCoordinatorSkipsStaleStarvingOffsetBeforePreemption(t *testing.T) {
	app := newBareTestApp(t, func(c *Config) {
		c.StorageBackend = "disk"
		c.TmpFileMaxBytes = 16 * 1024 * 1024
		c.CacheMaxBytes = 64 * 1024 * 1024
		c.CacheMaxItemPct = 90
		c.MaxUpstreamWorkers = 1
		c.SchedulerMinTime = 0
		c.ClientHydrationWait = 100 * time.Millisecond
		c.StarvationStallTimeout = 10 * time.Second
		c.WritebackBufferSize = 64 * 1024
		c.CacheRevalidateInterval = 1 * time.Hour
	})

	const totalSize = int64(2 * 1024 * 1024)
	payload := make([]byte, totalSize)
	w1Canceled := make(chan struct{})
	var w1CanceledOnce sync.Once
	w1Connected := make(chan struct{})
	var w1ConnOnce sync.Once
	var reqCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := reqCount.Add(1)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", 1024*1024, totalSize-1, totalSize))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", 1024*1024))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[:4096])
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if n == 1 {
			w1ConnOnce.Do(func() { close(w1Connected) })
			<-r.Context().Done()
			w1CanceledOnce.Do(func() { close(w1Canceled) })
			return
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	key := "stale_sb_preempt.mkv"
	state := app.NewFileCacheState(key, srv.URL+"/movie.mkv", filepath.Join(app.Config.CacheDir, key), filepath.Join(app.Config.TmpDir, key+".part"), filepath.Join(app.Config.CacheDir, key+".json"), "video/x-matroska", "", "", totalSize)
	state.RangeSet.Add(0, 512*1024)
	state.RangeSet.Add(1024*1024, 1024*1024+4096)
	state.DiskMaterialized = true
	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	StartCoordinator(state, nil)
	defer stopTestCoordinator(t, state)

	select {
	case <-w1Connected:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Worker 1 to connect")
	}

	// Simulate a starving offset that gets satisfied in RangeSet immediately before the coordinator evaluates preemption.
	sb := int64(256 * 1024) // already inside [0, 512KB)
	state.Lock.Lock()
	state.Starving["stale-client"] = sb
	state.Lock.Unlock()
	select {
	case state.NotifyChan <- struct{}{}:
	default:
	}

	select {
	case <-w1Canceled:
		t.Fatal("expected already-covered starving offset NOT to preempt active Worker 1")
	case <-time.After(250 * time.Millisecond):
	}
	if got := reqCount.Load(); got != 1 {
		t.Fatalf("expected only 1 upstream request (no preemption), got %d", got)
	}
}

func TestPhase1PrehydrateMaxWorkersConfigAndCleanFirstOrdering(t *testing.T) {
	t.Setenv("MAX_UPSTREAM_WORKERS", "3")
	t.Setenv("PREHYDRATE_MAX_WORKERS", "")
	cfgDefault := LoadConfigFromEnv()
	if got := cfgDefault.GetPrehydrateMaxWorkers(); got != 1 {
		t.Fatalf("Expected default PREHYDRATE_MAX_WORKERS=1, got %d", got)
	}

	t.Setenv("PREHYDRATE_MAX_WORKERS", "5")
	cfgClamped := LoadConfigFromEnv()
	if got := cfgClamped.GetPrehydrateMaxWorkers(); got != 3 {
		t.Fatalf("Expected PREHYDRATE_MAX_WORKERS clamped to MAX_UPSTREAM_WORKERS=3, got %d", got)
	}

	// Clean-first findNextUnclaimedGap: background prehydration prioritizes untouched forward clean bytes
	// over due quarantined gaps, while live playback prioritizes due quarantined gaps first.
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.StorageBackend = "disk"
	})
	const totalSize = int64(10 * 1024 * 1024)
	state := app.NewFileCacheState("clean_first.mkv", "http://origin/ep.mkv", filepath.Join(tmpDir, "cf.mkv"), filepath.Join(tmpDir, "cf.mkv.part"), filepath.Join(tmpDir, "cf.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.IsPrehydrating = true
	state.RangeSet.Add(0, 1*1024*1024)
	state.RangeSet.Add(2*1024*1024, 3*1024*1024)
	state.RecordQuarantinedGap(1*1024*1024, 2*1024*1024)
	state.Gaps.ClampRetryAfter(time.Now().Add(-time.Second))

	// Background prehydrate: must pick clean forward [3MB, 10MB) instead of due gap [1MB, 2MB)
	gs, ge, isHeal, ok := state.findNextUnclaimedGap(0, 0)
	if !ok || isHeal || gs != 3*1024*1024 || ge != totalSize {
		t.Fatalf("Expected clean-first prehydrate to pick [3MB, 10MB) isHeal=false, got [%d, %d) isHeal=%v ok=%v", gs, ge, isHeal, ok)
	}

	// Once all clean bytes are downloaded, background prehydrate picks due quarantined gap [1MB, 2MB)
	state.RangeSet.Add(3*1024*1024, totalSize)
	gs, ge, isHeal, ok = state.findNextUnclaimedGap(0, 0)
	if !ok || !isHeal || gs != 1*1024*1024 || ge != 2*1024*1024 {
		t.Fatalf("Expected prehydrate EOF cleanup to pick due gap [1MB, 2MB) isHeal=true, got [%d, %d) isHeal=%v ok=%v", gs, ge, isHeal, ok)
	}

	// Live playback with client attached and remaining clean bytes: prioritizes due quarantined gap ahead of reader
	state2 := app.NewFileCacheState("live_order.mkv", "http://origin/live.mkv", filepath.Join(tmpDir, "lo.mkv"), filepath.Join(tmpDir, "lo.mkv.part"), filepath.Join(tmpDir, "lo.mkv.json"), "video/x-matroska", "", "", totalSize)
	state2.Clients["c1"] = make(chan struct{}, 1)
	state2.ClientOffsets["c1"] = 0
	state2.RangeSet.Add(0, 1*1024*1024)
	state2.RangeSet.Add(2*1024*1024, 3*1024*1024)
	state2.RecordQuarantinedGap(1*1024*1024, 2*1024*1024)
	state2.Gaps.ClampRetryAfter(time.Now().Add(-time.Second))
	// Give reader >= 64MB? Here totalSize=10MB; set client at 0 with 1MB ahead, Level 2 safety runway triggers for [2MB..],
	// so place reader right behind gap [1MB, 2MB) with cached [0, 1MB) and [2MB, 3MB):
	// Level 2 checks scanUncooled(1MB, 10MB) which skips [1MB,2MB) and returns [3MB,10MB) unless reader is >= 64MB away or gap is approaching.
	// With client at 0 and 64MB+ cached before gap, Level 3 triggers directly:
	const bigSize = int64(80 * 1024 * 1024)
	state3 := app.NewFileCacheState("live_order_big.mkv", "http://origin/livebig.mkv", filepath.Join(tmpDir, "lob.mkv"), filepath.Join(tmpDir, "lob.mkv.part"), filepath.Join(tmpDir, "lob.mkv.json"), "video/x-matroska", "", "", bigSize)
	state3.Clients["c1"] = make(chan struct{}, 1)
	state3.ClientOffsets["c1"] = 0
	state3.RangeSet.Add(0, 65*1024*1024)
	state3.RangeSet.Add(66*1024*1024, 70*1024*1024)
	state3.RecordQuarantinedGap(65*1024*1024, 66*1024*1024)
	state3.Gaps.ClampRetryAfter(time.Now().Add(-time.Second))

	gs, ge, isHeal, ok = state3.findNextUnclaimedGap(0, 0)
	if !ok || !isHeal || gs != 65*1024*1024 || ge != 66*1024*1024 {
		t.Fatalf("Expected live playback with buffered runway to heal due gap [65MB, 66MB) before clean tail, got [%d, %d) isHeal=%v ok=%v", gs, ge, isHeal, ok)
	}
}

func TestPhase1LargeDeadZone256MBProbeAndSegmentedQuarantine(t *testing.T) {
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.StorageBackend = "disk"
	})

	oldPreTimeout := prehydrateDeadZoneProbeHopTimeout
	prehydrateDeadZoneProbeHopTimeout = 150 * time.Millisecond
	defer func() { prehydrateDeadZoneProbeHopTimeout = oldPreTimeout }()

	const totalSize = int64(300 * 1024 * 1024)
	var mu sync.Mutex
	var requestedStarts []int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		mu.Lock()
		requestedStarts = append(requestedStarts, start)
		mu.Unlock()
		// Readable only at >= 150MB (beyond old 64MB ceiling, caught by 256MB hop)
		if start >= 150*1024*1024 {
			n := int(end - start + 1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+int64(n)-1, totalSize))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", n))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(bytes.Repeat([]byte{0x55}, n))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	state := app.NewFileCacheState("large_dz.mkv", srv.URL+"/big.mkv", filepath.Join(tmpDir, "b.mkv"), filepath.Join(tmpDir, "b.mkv.part"), filepath.Join(tmpDir, "b.mkv.json"), "video/x-matroska", "", "", totalSize)
	state.IsPrehydrating = true

	goodOff, err := defaultProbeNextReadableOffsetWithState(context.Background(), state, 0)
	if err != nil {
		t.Fatalf("Expected 256MB probe hop to succeed, got err: %v", err)
	}
	if goodOff != 256*1024*1024 {
		t.Fatalf("Expected prehydrate coarse hit at 256MB, got %d", goodOff)
	}
	mu.Lock()
	gotStarts := append([]int64{}, requestedStarts...)
	mu.Unlock()
	wantStarts := []int64{1 << 20, 4 << 20, 16 << 20, 32 << 20, 64 << 20, 128 << 20, 256 << 20}
	if len(gotStarts) != len(wantStarts) {
		t.Fatalf("Expected 7 hops up to 256MB, got %v", gotStarts)
	}
	for i := range wantStarts {
		if gotStarts[i] != wantStarts[i] {
			t.Fatalf("Hop %d mismatch: got %d want %d (all=%v)", i, gotStarts[i], wantStarts[i], gotStarts)
		}
	}

	// Recording a 160MB dead zone segments it into adjacent <= 64MB quarantined intervals
	// (aligned to active ChunkManager chunk size when present) while GapDeadZeroFill stays blocked.
	if !state.RecordQuarantinedGap(0, 160*1024*1024) {
		t.Fatalf("Expected segmented RecordQuarantinedGap to succeed")
	}
	snap := state.Gaps.Snapshot(time.Now())
	if len(snap) < 3 {
		t.Fatalf("Expected 160MB span to segment into >= 3 intervals (<=64MB each), got %+v", snap)
	}
	var coveredCursor int64
	for _, g := range snap {
		if g.Start != coveredCursor {
			t.Fatalf("Expected contiguous segmented quarantine starting at %d, got %+v", coveredCursor, snap)
		}
		if (g.End - g.Start) > MaxQuarantineGapSpan {
			t.Fatalf("Expected each segment <= MaxQuarantineGapSpan (%d), got %d in %+v", MaxQuarantineGapSpan, g.End-g.Start, snap)
		}
		coveredCursor = g.End
	}
	if coveredCursor != 160*1024*1024 {
		t.Fatalf("Expected segmented quarantine to cover full 160MB span, ended at %d (%+v)", coveredCursor, snap)
	}
	if end, ok := state.Gaps.CheckZeroFill(1024); ok || end != 0 {
		t.Fatalf("Expected quarantined segments never to allow zero-fill")
	}
	if end, ok := state.Gaps.PromoteToDead(1024); ok || end != 0 {
		t.Fatalf("Expected 64MB quarantined segment to refuse PromoteToDead (>16MB)")
	}
}

func TestPhase1SingleWorkerGracefulRecallOnApproachingGapWhenStalledDownstream(t *testing.T) {
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 1
		c.StarvationStallTimeout = 80 * time.Millisecond
		c.StallTeardownCooldown = 10 * time.Millisecond
		c.StorageBackend = "disk"
	})

	const totalSize = int64(80 * 1024 * 1024)
	const gapStart = int64(20 * 1024 * 1024)
	const gapEnd = int64(21 * 1024 * 1024)

	var healHit atomic.Bool
	var downstreamStallEntered atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		end = totalSize - 1
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		if end >= totalSize {
			end = totalSize - 1
		}
		if start == gapStart {
			healHit.Store(true)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(bytes.Repeat([]byte{0x77}, int(end-start+1)))
			return
		}
		// Downstream request stalls (headers only, 0 payload bytes)
		downstreamStallEntered.Store(true)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	key := "graceful_recall_stalled.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	finalPath := filepath.Join(tmpDir, key)
	state := app.NewFileCacheState(key, srv.URL+"/movie.mkv", finalPath, partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	f, _ := os.Create(partPath)
	_ = f.Truncate(totalSize)
	_ = f.Close()
	state.DiskMaterialized = true
	// Cached prefix up to gapStart, plus 10MB post-gap (under 64MB!), then uncached downstream at 31MB
	state.RangeSet.Add(0, gapStart)
	state.DiskRangeSet.Add(0, gapStart)
	state.RangeSet.Add(gapEnd, 31*1024*1024)
	state.DiskRangeSet.Add(gapEnd, 31*1024*1024)
	// Quarantine [20MB, 21MB) with RetryAfter far in the future so ONLY proximity triggers recall,
	// and LastAttemptAt old enough to pass gapApproachingMinSpacing.
	state.Gaps.Record(gapStart, gapEnd, GapQuarantined, time.Now().Add(-30*time.Second))
	state.Gaps.MarkAttemptFailedWithBackoff(gapStart, time.Now().Add(-30*time.Second), 10*time.Minute, 10*time.Minute)

	// Active live reader at 10MB (within 32MB proximity of 20MB gap!)
	state.Clients["live-c1"] = make(chan struct{}, 1)
	state.ClientOffsets["live-c1"] = 10 * 1024 * 1024

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	StartCoordinator(state, nil)
	defer stopTestCoordinator(t, state)

	// Coordinator starts Worker 1 at 31MB (stalls), then proximity recall sees soleWorker unhealthy
	// and immediately recalls it via RequestGracefulStop to heal [20MB, 21MB)!
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if healHit.Load() && !state.Gaps.HasAny() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !downstreamStallEntered.Load() {
		t.Fatalf("Expected Worker 1 to first enter downstream stall at 31MB")
	}
	if !healHit.Load() || state.Gaps.HasAny() {
		t.Fatalf("Expected proximity recall to preempt stalled downstream worker and heal [20MB, 21MB) (healHit=%v, gaps=%+v)",
			healHit.Load(), state.Gaps.Snapshot(time.Now()))
	}
}

func TestPhase2MultiWorkerEarlyHedgeLaunchesScoutAndReusesProbe(t *testing.T) {
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 2
		c.MaxUpstreamRetries = 8
		// 1x = 300ms (hit on first 500ms tick -> early hedge!), 2x proactive = 600ms
		c.StarvationStallTimeout = 300 * time.Millisecond
		c.StallTeardownCooldown = 10 * time.Millisecond
		c.StorageBackend = "disk"
	})

	oldBase := gaptracker.RetryBaseInterval
	gaptracker.RetryBaseInterval = 10 * time.Minute // keep quarantined so we can observe clean release
	defer func() { gaptracker.RetryBaseInterval = oldBase }()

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

	var probeCalls atomic.Int32
	var scoutStarted atomic.Bool
	var gapHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end int64
		end = totalSize - 1
		if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); n == 1 {
			end = totalSize - 1
		}
		if end >= totalSize {
			end = totalSize - 1
		}
		if start == gapStart {
			gapHits.Add(1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
			w.WriteHeader(http.StatusPartialContent)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			return
		}
		if start == gapEnd {
			scoutStarted.Store(true)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		rem := end - start + 1
		block := bytes.Repeat([]byte{0x66}, 256*1024)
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
	defer srv.Close()

	oldProbeFn := probeNextReadableOffsetFn
	probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
		probeCalls.Add(1)
		return gapEnd, nil
	}
	defer func() { probeNextReadableOffsetFn = oldProbeFn }()

	key := "phase2_early_hedge.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	state := app.NewFileCacheState(key, srv.URL+"/live.mkv", filepath.Join(tmpDir, key), partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	f, _ := os.Create(partPath)
	_ = f.Truncate(totalSize)
	_ = f.Close()
	state.DiskMaterialized = true
	state.RangeSet.Add(0, gapStart)
	state.DiskRangeSet.Add(0, gapStart)
	// Live reader at 0 (40MB buffered >= 32MB -> proactiveStallTimeout=2x=600ms, early hedge at 1x=300ms)
	state.Clients["live-c1"] = make(chan struct{}, 1)
	state.ClientOffsets["live-c1"] = 0

	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	StartCoordinator(state, nil)
	defer stopTestCoordinator(t, state)

	// 1. Early hedge must launch Scout at gapEnd and download healthy tail even before W1 confirms 2nd stall.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if scoutStarted.Load() && state.RangeSet.AvailableFrom(gapEnd) >= (totalSize-gapEnd) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !scoutStarted.Load() || state.RangeSet.AvailableFrom(gapEnd) < (totalSize-gapEnd) {
		t.Fatalf("Expected early hedged Scout to download full healthy tail [gapEnd, EOF) (scoutStarted=%v, tailAvail=%d)",
			scoutStarted.Load(), state.RangeSet.AvailableFrom(gapEnd))
	}

	// 2. Once W1 confirms stall, [gapStart, gapEnd) must be quarantined without a 2nd probe, and W1 released (0 active workers).
	deadline = time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		_, quarantined := state.Gaps.Contains(gapStart)
		state.WorkersLock.Lock()
		activeCnt := len(state.ActiveWorkers)
		state.WorkersLock.Unlock()
		if quarantined && activeCnt == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, quarantined := state.Gaps.Contains(gapStart); !quarantined {
		t.Fatalf("Expected [gapStart, gapEnd) to be quarantined after W1 confirmed stall")
	}
	state.WorkersLock.Lock()
	finalActive := len(state.ActiveWorkers)
	state.WorkersLock.Unlock()
	if finalActive != 0 {
		t.Fatalf("Expected stalled W1 to be released once quarantined and Scout finished tail, got %d active workers", finalActive)
	}
	if calls := probeCalls.Load(); calls != 1 {
		t.Fatalf("Expected exactly 1 dead-zone probe (hedged result reused on confirmed stall), got %d", calls)
	}
}

func TestPhase2OutageGuardrailAndLegacyP3NoHedge(t *testing.T) {
	tmpDir := t.TempDir()

	// Part A: Outage guardrail — with MaxUpstreamWorkers=3, if Scout also stalls with 0 payload bytes,
	// no 3rd speculative worker may be spawned (concurrent workers capped at <= 2).
	t.Run("outage_guardrail_blocks_third_worker", func(t *testing.T) {
		app := newBareTestApp(t, func(c *Config) {
			c.CacheDir = tmpDir
			c.TmpDir = tmpDir
			c.MaxUpstreamWorkers = 3
			c.StarvationStallTimeout = 250 * time.Millisecond
			c.StallTeardownCooldown = 10 * time.Millisecond
			c.StorageBackend = "disk"
		})
		const totalSize = int64(80 * 1024 * 1024)
		const gapStart = int64(40 * 1024 * 1024)
		const gapEnd = int64(42 * 1024 * 1024)

		var curConns atomic.Int32
		var maxConns atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c := curConns.Add(1)
			defer curConns.Add(-1)
			for {
				prev := maxConns.Load()
				if c <= prev || maxConns.CompareAndSwap(prev, c) {
					break
				}
			}
			// Every offset hangs with 0 payload bytes (origin-wide outage)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", 0, totalSize-1, totalSize))
			w.WriteHeader(http.StatusPartialContent)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		}))
		defer srv.Close()

		oldProbeFn := probeNextReadableOffsetFn
		probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
			if stallOffset == gapStart {
				return gapEnd, nil
			}
			return 0, fmt.Errorf("origin outage")
		}
		defer func() { probeNextReadableOffsetFn = oldProbeFn }()

		key := "phase2_outage_guard.mkv"
		partPath := filepath.Join(tmpDir, key+".part")
		state := app.NewFileCacheState(key, srv.URL+"/outage.mkv", filepath.Join(tmpDir, key), partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
		state.DiskMaterialized = true
		state.RangeSet.Add(0, gapStart)
		state.Clients["live-c1"] = make(chan struct{}, 1)
		state.ClientOffsets["live-c1"] = 0
		app.Registry.Lock.Lock()
		app.Registry.Files[key] = state
		app.Registry.Lock.Unlock()

		StartCoordinator(state, nil)
		defer stopTestCoordinator(t, state)

		time.Sleep(1200 * time.Millisecond)
		if got := maxConns.Load(); got > 2 {
			t.Fatalf("Expected outage guardrail to prevent spawning a 3rd worker while Scout delivered 0 bytes, observed maxConns=%d", got)
		}
	})

	// Part B: Non-stateless Dispatcharr URL and P3 0-client grace hold must NOT trigger early hedging.
	t.Run("non_stateless_dispatcharr_and_p3_grace_skip_hedge", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			urlSuffix   string
			withClient  bool
			withHold    bool
			isStateless bool
		}{
			{"legacy_dispatcharr_live", "/proxy/vod/movie/11111111-1111-1111-1111-111111111111", true, false, false},
			{"p3_grace_hold_direct", "/direct.mkv", false, true, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				app := newBareTestApp(t, func(c *Config) {
					c.CacheDir = tmpDir
					c.TmpDir = tmpDir
					c.MaxUpstreamWorkers = 2
					c.StarvationStallTimeout = 300 * time.Millisecond
					c.StallTeardownCooldown = 10 * time.Millisecond
					c.StorageBackend = "disk"
				})
				const totalSize = int64(80 * 1024 * 1024)
				const gapStart = int64(40 * 1024 * 1024)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", gapStart, totalSize-1, totalSize))
					w.WriteHeader(http.StatusPartialContent)
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
					select {
					case <-r.Context().Done():
					case <-time.After(5 * time.Second):
					}
				}))
				defer srv.Close()

				var probeCalls atomic.Int32
				oldProbeFn := probeNextReadableOffsetFn
				probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
					probeCalls.Add(1)
					return gapStart + 512*1024, nil
				}
				defer func() { probeNextReadableOffsetFn = oldProbeFn }()

				key := "phase2_nohedge_" + tc.name + ".mkv"
				partPath := filepath.Join(tmpDir, key+".part")
				state := app.NewFileCacheState(key, srv.URL+tc.urlSuffix, filepath.Join(tmpDir, key), partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
				state.DiskMaterialized = true
				state.RangeSet.Add(0, gapStart)
				if tc.withClient {
					state.Clients["live-c1"] = make(chan struct{}, 1)
					state.ClientOffsets["live-c1"] = 0
				}
				if tc.withHold {
					state.LiveHoldUntil = time.Now().Add(time.Minute)
				}
				if tc.isStateless {
					state.MarkStatelessDispatcharrProxy()
				}
				app.Registry.Lock.Lock()
				app.Registry.Files[key] = state
				app.Registry.Lock.Unlock()

				StartCoordinator(state, nil)
				defer stopTestCoordinator(t, state)

				// Wait past 1x (300ms) + first 500ms tick, before 2x*2 reconnect cycle completes.
				time.Sleep(550 * time.Millisecond)
				if got := probeCalls.Load(); got != 0 {
					t.Fatalf("Expected %s NOT to launch early hedged probe on first stall, got %d probe call(s)", tc.name, got)
				}
			})
		}
	})
}

func TestPhase2AsyncProbeCancelsCleanlyOnCoordinatorCancel(t *testing.T) {
	tmpDir := t.TempDir()
	app := newBareTestApp(t, func(c *Config) {
		c.CacheDir = tmpDir
		c.TmpDir = tmpDir
		c.MaxUpstreamWorkers = 2
		c.StarvationStallTimeout = 200 * time.Millisecond
		c.StallTeardownCooldown = 10 * time.Millisecond
		c.StorageBackend = "disk"
	})

	const totalSize = int64(80 * 1024 * 1024)
	const gapStart = int64(40 * 1024 * 1024)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", gapStart, totalSize-1, totalSize))
		w.WriteHeader(http.StatusPartialContent)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	probeStarted := make(chan struct{}, 1)
	probeExited := make(chan struct{}, 1)
	oldProbeFn := probeNextReadableOffsetFn
	probeNextReadableOffsetFn = func(ctx context.Context, targetURL string, stallOffset, tsSize int64, ua string) (int64, error) {
		select {
		case probeStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case probeExited <- struct{}{}:
		default:
		}
		return 0, ctx.Err()
	}
	defer func() { probeNextReadableOffsetFn = oldProbeFn }()

	key := "phase2_async_cancel.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	state := app.NewFileCacheState(key, srv.URL+"/cancel.mkv", filepath.Join(tmpDir, key), partPath, filepath.Join(tmpDir, key+".json"), "video/x-matroska", "", "", totalSize)
	state.DiskMaterialized = true
	state.RangeSet.Add(0, gapStart)
	state.Clients["live-c1"] = make(chan struct{}, 1)
	state.ClientOffsets["live-c1"] = 0
	app.Registry.Lock.Lock()
	app.Registry.Files[key] = state
	app.Registry.Lock.Unlock()

	StartCoordinator(state, nil)

	select {
	case <-probeStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async probe goroutine to start")
	}

	CancelCoordinator(state)

	select {
	case <-probeExited:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async probe goroutine to unwind on CancelCoordinator")
	}
}
