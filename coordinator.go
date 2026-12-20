package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"skimmarr/internal/gaptracker"
)

const (
	workerStateConnecting  int32 = 0
	workerStateDownloading int32 = 1
	workerStateRetrying    int32 = 2

	defaultPostGapRunwayBytes int64 = 64 * 1024 * 1024
	readerSafetyRunwayBytes   int64 = 64 * 1024 * 1024
	gapProximityHealBytes     int64 = 32 * 1024 * 1024
	gapApproachingMinSpacing        = 10 * time.Second
)

var (
	coordinatorSleepMu sync.RWMutex
	coordinatorSleepFn func(time.Duration)

	probeNextReadableOffsetFn          = probeNextReadableOffset
	probeNextReadableOffsetWithStateFn = defaultProbeNextReadableOffsetWithState

	liveDeadZoneProbeHopTimeout       = 2 * time.Second
	prehydrateDeadZoneProbeHopTimeout = 4 * time.Second
	liveDeadZoneProbeHops             = []int64{
		256 * 1024,
		1 * 1024 * 1024,
		2 * 1024 * 1024,
		4 * 1024 * 1024,
		8 * 1024 * 1024,
		16 * 1024 * 1024,
	}
	prehydrateDeadZoneProbeHops = []int64{
		1 * 1024 * 1024,
		4 * 1024 * 1024,
		16 * 1024 * 1024,
	}
)

type deadZoneProbeOptions struct {
	State          *FileCacheState
	Hops           []int64
	HopTimeout     time.Duration
	SkipRefinement bool
}

var finalizeCommitWg sync.WaitGroup

// WaitForPendingCommits blocks until all asynchronous finalizeAndCommitCache goroutines exit.
func WaitForPendingCommits() {
	finalizeCommitWg.Wait()
}

func defaultProbeNextReadableOffsetWithState(ctx context.Context, state *FileCacheState, stallOffset int64) (int64, error) {
	var targetURL, userAgent string
	var totalSize int64
	var rs *RangeSet
	var isPrehydrating bool
	if state != nil {
		state.Lock.Lock()
		targetURL = state.URL
		totalSize = state.TotalSize
		userAgent = state.UpstreamUserAgent
		rs = state.RangeSet
		state.Lock.Unlock()
		isPrehydrating = state.IsBackgroundPrehydrating()
	}
	if reflect.ValueOf(probeNextReadableOffsetFn).Pointer() != reflect.ValueOf(probeNextReadableOffset).Pointer() {
		return probeNextReadableOffsetFn(ctx, targetURL, stallOffset, totalSize, userAgent)
	}
	opts := deadZoneProbeOptions{
		State:          state,
		Hops:           liveDeadZoneProbeHops,
		HopTimeout:     liveDeadZoneProbeHopTimeout,
		SkipRefinement: false,
	}
	if isPrehydrating {
		opts.Hops = prehydrateDeadZoneProbeHops
		opts.HopTimeout = prehydrateDeadZoneProbeHopTimeout
		opts.SkipRefinement = true
	}
	goodOffset, _, err := probeNextReadableOffsetWithOptions(ctx, targetURL, stallOffset, totalSize, userAgent, rs, opts)
	return goodOffset, err
}

func probeNextReadableOffset(ctx context.Context, targetURL string, stallOffset int64, totalSize int64, userAgent string) (int64, error) {
	goodOffset, _, err := probeNextReadableOffsetDetailed(ctx, targetURL, stallOffset, totalSize, userAgent, nil)
	return goodOffset, err
}

// probeNextReadableOffsetDetailed probes forward exponentially (+256KB..+16MB) using a bounded
// 2s per-hop context, strict HTTP 206 Partial Content validation, and 4KB payload verification,
// then runs bounded binary-search refinement down to 256KB granularity and records telemetry.
func probeNextReadableOffsetDetailed(ctx context.Context, targetURL string, stallOffset int64, totalSize int64, userAgent string, rs *RangeSet) (int64, deadZoneProbeRecord, error) {
	return probeNextReadableOffsetWithOptions(ctx, targetURL, stallOffset, totalSize, userAgent, rs, deadZoneProbeOptions{})
}

func probeNextReadableOffsetWithOptions(ctx context.Context, targetURL string, stallOffset int64, totalSize int64, userAgent string, rs *RangeSet, opts deadZoneProbeOptions) (int64, deadZoneProbeRecord, error) {
	startTime := time.Now()
	rec := deadZoneProbeRecord{
		TargetURL: targetURL,
	}
	if stallOffset < 0 {
		stallOffset = 0
	}

	hops := opts.Hops
	if len(hops) == 0 {
		hops = liveDeadZoneProbeHops
	}
	hopTimeout := opts.HopTimeout
	if hopTimeout <= 0 {
		hopTimeout = liveDeadZoneProbeHopTimeout
	}

	var cachedBound int64
	hasCachedBound := false
	if rs != nil && totalSize > 0 {
		if gs, ge, found := rs.FindNextGap(stallOffset, totalSize); found && gs == stallOffset && ge < totalSize && (ge-stallOffset) <= MaxDeadZoneSkip {
			cachedBound = ge
			hasCachedBound = true
		}
	}

	probeClient := &http.Client{Timeout: 0}
	var baseCheckRedirect func(*http.Request, []*http.Request) error
	if UpstreamHTTPClient != nil {
		probeClient.Transport = UpstreamHTTPClient.Transport
		probeClient.Jar = UpstreamHTTPClient.Jar
		baseCheckRedirect = UpstreamHTTPClient.CheckRedirect
	} else {
		probeClient.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: GlobalConfig.GetUpstreamTLSInsecureSkipVerify()},
		}
	}
	if baseCheckRedirect != nil {
		if reflect.ValueOf(baseCheckRedirect).Pointer() == reflect.ValueOf(upstreamCheckRedirect).Pointer() {
			probeClient.CheckRedirect = upstreamCheckRedirect
		} else {
			probeClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
				if err := baseCheckRedirect(req, via); err != nil {
					return err
				}
				if len(via) > 0 && req.Response != nil {
					if ttl, ok := isCacheableDispatcharrSessionRedirect(via[0].URL, req.URL, req.Response); ok {
						if obs, ok := req.Context().Value(sessionRedirectObserverKey{}).(func(string, time.Duration)); ok && obs != nil {
							obs(req.URL.String(), ttl)
						}
					}
				}
				return nil
			}
		}
	} else {
		probeClient.CheckRedirect = upstreamCheckRedirect
	}

	var probeSessionURL string
	if opts.State != nil {
		probeSessionURL = opts.State.GetUpstreamSessionURL()
	}

	var srcHeader http.Header
	if strings.TrimSpace(userAgent) != "" {
		srcHeader = make(http.Header)
		srcHeader.Set("User-Agent", userAgent)
	}

	probeAt := func(probeStart int64) (ok bool, canceled bool) {
		if ctx != nil && ctx.Err() != nil {
			return false, true
		}
		probeEnd := probeStart + 4096 - 1
		if totalSize > 0 && probeEnd >= totalSize {
			probeEnd = totalSize - 1
		}
		expected := probeEnd - probeStart + 1
		if expected <= 0 {
			return false, false
		}

		reqURL := targetURL
		usingSessionURL := false
		if opts.State != nil {
			if sessURL := opts.State.GetUpstreamSessionURL(); sessURL != "" {
				reqURL = sessURL
				probeSessionURL = sessURL
				usingSessionURL = true
			} else if probeSessionURL != "" {
				reqURL = probeSessionURL
				usingSessionURL = true
			}
		} else if probeSessionURL != "" {
			reqURL = probeSessionURL
			usingSessionURL = true
		}

		hopCtx, hopCancel := context.WithTimeout(ctx, hopTimeout)
		defer hopCancel()
		hopCtx = withSessionRedirectObserver(hopCtx, func(sessURL string, ttl time.Duration) {
			probeSessionURL = sessURL
			if opts.State != nil {
				opts.State.SetUpstreamSessionURL(sessURL, ttl)
			}
		})

		req, err := http.NewRequestWithContext(hopCtx, "GET", reqURL, nil)
		if err != nil {
			return false, false
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", probeStart, probeEnd))
		CopySafeHeaders(srcHeader, req.Header)

		rec.ProbeRequests++
		resp, err := probeClient.Do(req)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return false, true
			}
			var ne net.Error
			isTimeout := errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) || (errors.As(err, &ne) && ne.Timeout())
			if isTimeout {
				rec.ProbeTimeouts++
			} else if usingSessionURL {
				probeSessionURL = ""
				if opts.State != nil {
					opts.State.ClearUpstreamSessionURL(reqURL)
				}
			}
			log.Printf("[DeadZoneProbe] Probe at offset %d failed: %v", probeStart, err)
			return false, false
		}

		if resp.StatusCode == http.StatusPartialContent {
			buf := make([]byte, expected)
			n, rerr := io.ReadFull(resp.Body, buf)
			_ = resp.Body.Close()
			if rerr == nil || (rerr == io.EOF && n > 0 && totalSize > 0 && probeEnd == totalSize-1) {
				return true, false
			}
			if ctx != nil && ctx.Err() != nil {
				return false, true
			}
			var ne net.Error
			isTimeout := errors.Is(rerr, context.DeadlineExceeded) || os.IsTimeout(rerr) || (errors.As(rerr, &ne) && ne.Timeout())
			if isTimeout {
				rec.ProbeTimeouts++
			} else if usingSessionURL {
				probeSessionURL = ""
				if opts.State != nil {
					opts.State.ClearUpstreamSessionURL(reqURL)
				}
			}
			log.Printf("[DeadZoneProbe] Probe body read at offset %d failed: %v", probeStart, rerr)
			return false, false
		}

		_ = resp.Body.Close()
		if usingSessionURL && shouldInvalidateSessionURLStatus(resp.StatusCode) {
			probeSessionURL = ""
			if opts.State != nil {
				opts.State.ClearUpstreamSessionURL(reqURL)
			}
		}
		log.Printf("[DeadZoneProbe] Probe at offset %d returned HTTP %d (expected 206)", probeStart, resp.StatusCode)
		return false, false
	}

	lo := stallOffset
	var hi int64 = -1
	var coarseHopSize int64

	for _, hop := range hops {
		if ctx != nil && ctx.Err() != nil {
			rec.Canceled = true
			rec.Duration = time.Since(startTime)
			getDeadZoneTelemetry().RecordProbe(rec)
			return 0, rec, ctx.Err()
		}

		probeStart := stallOffset + hop
		if hasCachedBound && probeStart >= cachedBound {
			hi = cachedBound
			coarseHopSize = cachedBound - stallOffset
			break
		}
		if totalSize > 0 && probeStart >= totalSize {
			break
		}

		ok, canceled := probeAt(probeStart)
		if canceled {
			rec.Canceled = true
			rec.Duration = time.Since(startTime)
			getDeadZoneTelemetry().RecordProbe(rec)
			return 0, rec, ctx.Err()
		}
		if ok {
			hi = probeStart
			coarseHopSize = hop
			break
		}
		lo = probeStart
	}

	if hi < 0 && hasCachedBound {
		hi = cachedBound
		coarseHopSize = cachedBound - stallOffset
	}

	if hi < 0 {
		rec.Found = false
		rec.CoarseHopSize = 16*1024*1024 + 1
		rec.Duration = time.Since(startTime)
		getDeadZoneTelemetry().RecordProbe(rec)
		return 0, rec, fmt.Errorf("no readable offset found within 16MB probe window")
	}

	refined := hi
	if !opts.SkipRefinement && (hi-lo) > 512*1024 {
		refineDeadline := time.Now().Add(4 * time.Second)
		for iter := 0; iter < 3 && (hi-lo) > 256*1024 && time.Now().Before(refineDeadline); iter++ {
			if ctx != nil && ctx.Err() != nil {
				break
			}
			mid := lo + (hi-lo)/2
			mid = (mid / 4096) * 4096
			if mid <= lo || mid >= hi {
				break
			}
			ok, canceled := probeAt(mid)
			if canceled {
				break
			}
			if ok {
				hi = mid
				refined = mid
			} else {
				lo = mid
			}
		}
	}

	rec.Found = true
	rec.CoarseHopSize = coarseHopSize
	rec.RefinedSize = refined - stallOffset
	if coarseHopSize > rec.RefinedSize {
		rec.BytesSaved = coarseHopSize - rec.RefinedSize
	}
	rec.Duration = time.Since(startTime)
	getDeadZoneTelemetry().RecordProbe(rec)

	log.Printf("[DeadZoneProbe] Found readable bytes at offset %d (+%d KB from stalled %d, coarse +%d KB, saved %d KB)",
		refined, rec.RefinedSize/1024, stallOffset, coarseHopSize/1024, rec.BytesSaved/1024)

	return refined, rec, nil
}

func sleepCoordinator(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx == nil || ctx.Err() == nil
	}
	coordinatorSleepMu.RLock()
	sleepFn := coordinatorSleepFn
	coordinatorSleepMu.RUnlock()
	if sleepFn != nil {
		done := make(chan struct{})
		go func() {
			sleepFn(d)
			close(done)
		}()
		select {
		case <-done:
			return ctx == nil || ctx.Err() == nil
		case <-ctx.Done():
			return false
		}
	}
	timer := time.NewTimer(d)
	select {
	case <-timer.C:
		return ctx == nil || ctx.Err() == nil
	case <-ctx.Done():
		timer.Stop()
		return false
	}
}

func calcPostGapRunwayEnd(state *FileCacheState, goodOffset int64) int64 {
	if state == nil || state.TotalSize <= 0 {
		return goodOffset + defaultPostGapRunwayBytes
	}
	if cm := state.GetChunkManager(); cm != nil && cm.ChunkSize() > 0 {
		cs := cm.ChunkSize()
		end := ((goodOffset / cs) + 2) * cs
		if end > state.TotalSize {
			end = state.TotalSize
		}
		if end > goodOffset {
			return end
		}
	}
	end := goodOffset + defaultPostGapRunwayBytes
	if end > state.TotalSize {
		end = state.TotalSize
	}
	return end
}

// StartCoordinator spawns the manager goroutine for a given file
func StartCoordinator(state *FileCacheState, initialHeader http.Header) {
	state.Lock.Lock()
	if state.WriterActive {
		state.Lock.Unlock()
		return
	}
	state.WriterActive = true
	state.coordGen++
	myGen := state.coordGen
	cm := state.ChunkManager
	state.Lock.Unlock()

	if cm != nil {
		cm.ResumeUploads()
	}

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}

	go runCoordinator(state, initialHeader, myGen)
}

// CancelCoordinator cancels an active coordinator, stopping workers and deleting partial files if no clients exist
func CancelCoordinator(state *FileCacheState) {
	state.Lock.Lock()
	cancel := state.Cancel
	state.Cancel = nil
	prevStatus := state.UpstreamStatus
	abandonOrigin := state.OriginSource
	abandonMeta := state.MetaHint
	tier := state.targetTierLocked()
	finalPath := state.Path
	state.UpstreamStatus = "Cancelled"
	state.IsPrehydrating = false
	state.IsYielding = false
	state.IsProbe = false
	state.LiveHoldUntil = time.Time{}
	state.LiveHoldStartedAt = time.Time{}
	state.coordGen++
	clientsCount := len(state.Clients)
	for id, ch := range state.Clients {
		close(ch)
		delete(state.Clients, id)
	}
	state.Starving = make(map[string]int64)
	state.StarvingSince = make(map[string]time.Time)
	if state.ClientOffsets != nil {
		state.ClientOffsets = make(map[string]int64)
	}
	fileToClose := state.File
	state.File = nil
	pipelineToClose := state.Pipeline
	state.Pipeline = nil
	state.WriterActive = false
	partPath := state.PartPath
	metaPath := state.MetaPath
	key := state.Key
	if state.LiveBuffer != nil {
		state.LiveBuffer.Clear()
		state.LiveBuffer = nil
	}
	chunkManager := state.ChunkManager
	state.ChunkManager = nil
	if clientsCount > 0 && chunkManager != nil && !chunkManager.IsRecomposed() {
		state.cancelledChunkManager = chunkManager
	}
	state.Lock.Unlock()

	if GlobalRegistry != nil {
		GlobalRegistry.UnregisterProbeBuffer(key)
	}

	if GlobalPrehydrationManager != nil {
		GlobalPrehydrationManager.OnCancelled(key)
	}

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}

	if cancel != nil {
		cancel()
	}

	if pipelineToClose != nil {
		_ = pipelineToClose.FlushAndClose()
	}

	if chunkManager != nil {
		chunkManager.Close()
	}

	if fileToClose != nil {
		FadviseDontNeed(fileToClose.Fd(), 0, 0)
		_ = fileToClose.Close()
	}

	alreadyCommitted := (chunkManager != nil && chunkManager.IsRecomposed()) ||
		prevStatus == "Completed" ||
		(tier == TierDisk && finalPath != "" && FileExists(finalPath))

	if clientsCount == 0 {
		GlobalRegistry.Lock.Lock()
		existingState, exists := GlobalRegistry.Files[key]
		if exists && (existingState == state || existingState == nil) {
			delete(GlobalRegistry.Files, key)
			GlobalRegistry.Lock.Unlock()
			if state.cleanupDone.CompareAndSwap(false, true) {
				if !alreadyCommitted {
					state.recordAbandonOnce(abandonOrigin, state.abandonedBytes(), abandonMeta)
				}
				releaseAccountedCacheBytes(state)
				if FileExists(partPath) {
					_ = os.Remove(partPath)
				}
				if metaPath != "" && FileExists(metaPath) {
					_ = os.Remove(metaPath)
				}
				if chunkManager == nil || !chunkManager.IsRecomposed() {
					triggerAsyncTargetCleanup(chunkManager, GlobalStorage, key, "[Coord]")
				}
				log.Printf("[Coord] Manually cancelled hydration and removed partial cache files: %s", key)
			}
		} else {
			GlobalRegistry.Lock.Unlock()
		}
	} else {
		log.Printf("[Coord] Manually cancelled hydration for %s (%d active clients remain)", key, clientsCount)
	}

	GlobalRegistry.ClearFailedProbe(key)

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

type Worker struct {
	id                  int
	startOffset         int64
	cancel              context.CancelFunc
	done                chan struct{}
	doneOnce            sync.Once
	currentOffset       int64 // guarded atomically
	targetEndOffset     int64 // guarded atomically
	speed               int64 // estimated speed (bytes/sec)
	spawnTimeNano       int64 // Unix nano timestamp of worker spawn
	connStartTimeNano   int64 // Unix nano timestamp of connection start, guarded atomically
	connBytesWritten    int64 // bytes read on this connection, guarded atomically
	lastByteTimeNano    int64 // Unix nano timestamp of last byte received from upstream, guarded atomically
	lastPayloadByteNano int64 // Unix nano timestamp of last net-new payload byte written, guarded atomically
	hadPayloadOnConn    int32 // 1 once current connection wrote >= 1 payload byte, guarded atomically
	isHealingGap        int32 // 1 when worker is specifically attempting to heal a tracked gap, guarded atomically
	state               int32 // workerState* guarded atomically
}

type workerSpawnOpts struct {
	startOffset          int64
	targetEndOverride    int64
	allowPrehydrateMulti bool
	isHealingGap         bool
}

func (w *Worker) signalDone() {
	if w == nil {
		return
	}
	w.doneOnce.Do(func() {
		if w.done != nil {
			close(w.done)
		}
	})
}

func (w *Worker) stallDuration() time.Duration {
	if w == nil {
		return 0
	}
	lastPayloadNano := atomic.LoadInt64(&w.lastPayloadByteNano)
	if lastPayloadNano > 0 {
		return time.Since(time.Unix(0, lastPayloadNano))
	}
	lastByteNano := atomic.LoadInt64(&w.lastByteTimeNano)
	if lastByteNano > 0 {
		return time.Since(time.Unix(0, lastByteNano))
	}
	if w.spawnTimeNano > 0 {
		return time.Since(time.Unix(0, w.spawnTimeNano))
	}
	return 0
}

// StatusString returns the worker's live state: connecting, downloading, retrying, or stalled.
func (w *Worker) StatusString(stallTimeout time.Duration) string {
	if w == nil {
		return "connecting"
	}
	switch atomic.LoadInt32(&w.state) {
	case workerStateRetrying:
		return "retrying"
	case workerStateDownloading:
		stallDuration := w.stallDuration()
		if stallTimeout > 0 && stallDuration >= stallTimeout {
			return "stalled"
		}
		return "downloading"
	default:
		return "connecting"
	}
}

func runCoordinator(state *FileCacheState, initialHeader http.Header, myGen uint64) {
	state.coordMu.Lock()
	defer state.coordMu.Unlock()

	state.Lock.Lock()
	if state.coordGen != myGen {
		state.Lock.Unlock()
		return
	}
	shouldMaterializeImmediately := state.IsPrehydrating || FileExists(state.PartPath)
	state.Lock.Unlock()

	log.Printf("[Coord] Starting concurrent background coordinator for cache: %s", state.Key)

	if shouldMaterializeImmediately {
		if err := state.MaterializeDiskFile(); err != nil {
			log.Printf("[Coord] Error materializing part file: %v", err)
			state.Lock.Lock()
			if state.coordGen == myGen {
				state.WriterActive = false
			}
			state.Lock.Unlock()
			return
		}
	}

	var file *os.File
	state.Lock.Lock()
	file = state.File
	pipeline := state.Pipeline
	state.Lock.Unlock()

	if pipeline == nil {
		pipeline = NewWritebackPipeline(file, state, GlobalConfig.GetWritebackBufferSize())
		state.Lock.Lock()
		state.Pipeline = pipeline
		state.Lock.Unlock()
	}

	state.Lock.Lock()
	if state.HydrationStartTime == 0 {
		state.HydrationStartTime = time.Now().Unix()
	}
	state.Lock.Unlock()

	parentCtx, parentCancel := context.WithCancel(context.Background())
	state.Lock.Lock()
	state.Cancel = parentCancel
	state.Lock.Unlock()

	workerIdGen := 0
	var workersWg sync.WaitGroup

	defer func() {
		parentCancel()
		workersWg.Wait()
		state.Lock.Lock()
		isCurrentGen := state.coordGen == myGen
		if isCurrentGen {
			state.Cancel = nil
		}

		// Wake up any client readers waiting on data
		for _, ch := range state.Clients {
			safeSignal(ch)
		}

		isCompleted := state.RangeSet.IsComplete(state.TotalSize)

		if isCompleted {
			shouldMaterialize := !state.DiskMaterialized
			state.Lock.Unlock()

			if shouldMaterialize {
				if mErr := state.MaterializeDiskFile(); mErr != nil {
					log.Printf("[Coord] Disk materialization failed during completion for %s: %v", state.Key, mErr)
				}
			}

			state.Lock.Lock()
			fileToClose := state.File
			state.File = nil
			pipelineToClose := state.Pipeline
			state.Pipeline = nil
			state.IsCommitting = true
			state.UpstreamStatus = "Committing"
			state.Lock.Unlock()

			if GlobalLogBroker != nil {
				go GlobalLogBroker.BroadcastStateUpdate()
			}
			log.Printf("[Coord] Committing completed cache file to disk: %s", state.Key)

			finalizeCommitWg.Add(1)
			go func(s *FileCacheState, f *os.File, p StorageSink) {
				defer finalizeCommitWg.Done()
				finalizeAndCommitCache(s, f, p)
			}(state, fileToClose, pipelineToClose)
		} else {
			var fileToClose *os.File
			var cmToClose *ScratchChunkManager
			pipelineToClose := state.Pipeline
			state.Pipeline = nil
			tier := state.targetTierLocked()
			pm := GlobalPrehydrationManager
			liveHoldActive := !state.LiveHoldUntil.IsZero() && time.Now().Before(state.LiveHoldUntil)
			abandoned := state.UpstreamStatus == "Abandoned"
			canSuspendToYield := !abandoned && tier != TierTmp && state.DiskMaterialized && state.UpstreamStatus != "Cancelled" && pm != nil && (GlobalConfig == nil || (GlobalConfig.GetEnableEpisodePrehydration() && !GlobalConfig.GetEvictYieldedParts()))
			shouldSuspendToYield := isCurrentGen && !abandoned && len(state.Clients) == 0 && !liveHoldActive && !state.IsYielding && (state.IsPrehydrating || canSuspendToYield)
			shouldCleanUpIncomplete := isCurrentGen && !abandoned && len(state.Clients) == 0 && !liveHoldActive && !state.IsYielding && (!state.IsPrehydrating || tier == TierTmp) && !shouldSuspendToYield
			var abandonOrigin string
			var abandonMeta VODMetadata
			if shouldCleanUpIncomplete {
				fileToClose = state.File
				state.File = nil
				cmToClose = state.ChunkManager
				state.ChunkManager = nil
				abandonOrigin = state.OriginSource
				abandonMeta = state.MetaHint
			}
			if isCurrentGen {
				state.WriterActive = false
				// Reset Sniffed on incomplete exit so a restarted coordinator
				// re-sniffs and schedules uncached tail probes.
				state.Sniffed = false
			}
			state.Lock.Unlock()

			if pipelineToClose != nil {
				_ = pipelineToClose.FlushAndClose()
			}
			if cmToClose != nil {
				cmToClose.Close()
			}
			if fileToClose != nil {
				_ = fileToClose.Close()
			}

			if shouldSuspendToYield && pm != nil {
				pm.YieldState(state, "Coordinator exited before completion; suspended for retry")
			} else if shouldCleanUpIncomplete {
				shouldDeleteReg := false
				GlobalRegistry.Lock.RLock()
				if existingState, exists := GlobalRegistry.Files[state.Key]; exists && (existingState == state || existingState == nil) {
					shouldDeleteReg = true
				}
				GlobalRegistry.Lock.RUnlock()

				if shouldDeleteReg && state.cleanupDone.CompareAndSwap(false, true) {
					state.recordAbandonOnce(abandonOrigin, state.abandonedBytes(), abandonMeta)
					releaseAccountedCacheBytes(state)
					_ = os.Remove(state.PartPath)
					if state.MetaPath != "" {
						_ = os.Remove(state.MetaPath)
					}
					triggerAsyncTargetCleanup(cmToClose, GlobalStorage, state.Key, "[Coord]")

					GlobalRegistry.Lock.Lock()
					if cur, exists := GlobalRegistry.Files[state.Key]; exists && (cur == state || cur == nil) {
						delete(GlobalRegistry.Files, state.Key)
					}
					GlobalRegistry.Lock.Unlock()
					log.Printf("[Coord] Removed incomplete cache file from registry and disk: %s", state.Key)
				}
			}
		}

		log.Printf("[Coord] Exiting background coordinator for cache: %s", state.Key)
	}()

	removeWorker := func(w *Worker) {
		state.WorkersLock.Lock()
		for i, aw := range state.ActiveWorkers {
			if aw.id == w.id {
				state.ActiveWorkers = append(state.ActiveWorkers[:i], state.ActiveWorkers[i+1:]...)
				break
			}
		}
		select {
		case state.NotifyChan <- struct{}{}:
		default:
		}
		state.WorkersLock.Unlock()
		w.signalDone()
	}

	spawnWorkerWithOpts := func(opts workerSpawnOpts) {
		state.WorkersLock.Lock()
		defer state.WorkersLock.Unlock()

		state.Lock.Lock()
		isPrehydrating := state.IsPrehydrating
		hasStarving := false
		for _, off := range state.Starving {
			if !state.RangeSet.Contains(off) {
				hasStarving = true
				break
			}
		}
		state.Lock.Unlock()

		if !opts.allowPrehydrateMulti && isPrehydrating && !hasStarving && len(state.ActiveWorkers) >= 1 {
			return
		}

		startOffset := opts.startOffset
		nowNano := time.Now().UnixNano()
		workerIdGen++
		wCtx, wCancel := context.WithCancel(parentCtx)
		w := &Worker{
			id:                  workerIdGen,
			startOffset:         startOffset,
			cancel:              wCancel,
			done:                make(chan struct{}),
			currentOffset:       startOffset,
			targetEndOffset:     state.TotalSize,
			spawnTimeNano:       nowNano,
			lastByteTimeNano:    nowNano,
			lastPayloadByteNano: nowNano,
			state:               workerStateConnecting,
		}
		if opts.isHealingGap {
			atomic.StoreInt32(&w.isHealingGap, 1)
			if state.Gaps != nil {
				state.Gaps.MarkAttemptStarted(startOffset, time.Now())
			}
		}

		// Find next downstream boundary (next cached chunk, tracked gap, or downstream worker)
		gapStart, gapEnd, found := state.RangeSet.FindNextGap(startOffset, state.TotalSize)
		if found && gapStart == startOffset && gapEnd > startOffset {
			w.targetEndOffset = gapEnd
		}
		if opts.targetEndOverride > startOffset && opts.targetEndOverride < w.targetEndOffset {
			w.targetEndOffset = opts.targetEndOverride
		}
		if !opts.isHealingGap && state.Gaps != nil && state.Gaps.HasAny() {
			if tg, hasTG := state.Gaps.NextGapIntersecting(startOffset, w.targetEndOffset); hasTG && tg.Start > startOffset && tg.Start < w.targetEndOffset {
				w.targetEndOffset = tg.Start
			}
		}
		for _, other := range state.ActiveWorkers {
			otherCur := atomic.LoadInt64(&other.currentOffset)
			if otherCur > startOffset && otherCur < w.targetEndOffset {
				w.targetEndOffset = otherCur
			}
			if other.startOffset > startOffset && other.startOffset < w.targetEndOffset {
				w.targetEndOffset = other.startOffset
			}
		}

		// Immediately clamp any trailing active workers running behind startOffset
		if !opts.isHealingGap {
			for _, other := range state.ActiveWorkers {
				otherCur := atomic.LoadInt64(&other.currentOffset)
				if otherCur < startOffset {
					otherTarget := atomic.LoadInt64(&other.targetEndOffset)
					if otherTarget <= 0 || otherTarget > startOffset {
						atomic.StoreInt64(&other.targetEndOffset, startOffset)
						log.Printf("[Coord] Immediately clamped Worker %d target boundary to %d (handed off to Worker %d)", other.id, startOffset, w.id)
					}
				}
			}
		}

		state.ActiveWorkers = append(state.ActiveWorkers, w)
		workersWg.Add(1)
		go func() {
			defer workersWg.Done()
			runDownloadWorker(wCtx, w, state, initialHeader, file, pipeline, removeWorker, parentCancel)
		}()
	}

	spawnWorkerAt := func(startOffset int64, allowPrehydrateMulti bool) {
		spawnWorkerWithOpts(workerSpawnOpts{
			startOffset:          startOffset,
			allowPrehydrateMulti: allowPrehydrateMulti,
		})
	}

	spawnWorker := func(startOffset int64) {
		spawnWorkerAt(startOffset, false)
	}

	// Initial scan to start worker(s)
	state.Lock.Lock()
	initialIsPrehydrating := state.IsPrehydrating
	var initialTargetOffset int64 = -1
	for _, starvingOffset := range state.Starving {
		if !state.RangeSet.Contains(starvingOffset) {
			initialTargetOffset = starvingOffset
			break
		}
	}
	state.Lock.Unlock()

	if initialTargetOffset != -1 {
		if !initialIsPrehydrating {
			PrepareForLiveUpstreamRequest(parentCtx, state.URL, state.Key)
		}
		if initialTargetOffset < state.GetRingFloorOffset() {
			state.LowerRingFloorOffset(initialTargetOffset)
		}
		spawnWorker(initialTargetOffset)
	} else {
		gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(0, state.GetRingFloorOffset())
		if found {
			if !initialIsPrehydrating {
				PrepareForLiveUpstreamRequest(parentCtx, state.URL, state.Key)
			}
			spawnWorkerWithOpts(workerSpawnOpts{
				startOffset:       gapStart,
				targetEndOverride: gapEnd,
				isHealingGap:      isHeal,
			})
		}
	}

	consecutiveStallBreakouts := 0
	lastTotalBytesDownloaded := atomic.LoadInt64(&state.TotalBytesDownloaded)
	prehydrateTailChecked := false
	stallReconnectTried := make(map[int64]time.Time)

	// Main Coordinator Orchestration Loop
	for {
		currentTotalBytes := atomic.LoadInt64(&state.TotalBytesDownloaded)
		if currentTotalBytes > lastTotalBytesDownloaded {
			consecutiveStallBreakouts = 0
			lastTotalBytesDownloaded = currentTotalBytes
		}
		if len(stallReconnectTried) > 0 {
			maxTriedAge := 2 * GlobalConfig.GetPrehydrateStallTimeout()
			if maxTriedAge < time.Minute {
				maxTriedAge = time.Minute
			}
			nowClean := time.Now()
			for off, triedAt := range stallReconnectTried {
				if state.RangeSet.Contains(off) || nowClean.Sub(triedAt) > maxTriedAge {
					delete(stallReconnectTried, off)
				}
			}
		}
		// Sniff check for container optimization (skip PendingTailPrefetch scheduling during prehydration)
		state.Lock.Lock()
		isPrehydrating := state.IsPrehydrating
		state.Lock.Unlock()

		if !isPrehydrating {
			sniffAndSchedulePrefetch(state, file)
		} else if !prehydrateTailChecked && state.GetTailMetaOffset() == 0 {
			avail := state.RangeSet.AvailableFrom(0)
			if avail >= 128*1024 || (state.TotalSize > 0 && avail >= state.TotalSize) {
				prehydrateTailChecked = true
				if off := sniffStateTailMetaOffset(state, file); off > 0 {
					state.SetTailMetaOffset(off)
					if GlobalRegistry != nil {
						GlobalRegistry.SetKeyTailMetaOffset(state.Key, off)
					}
				}
			}
		}

		// Check if fully completed (or all ranges from ringFloorOffset to TotalSize completed in ring-buffer mode)
		if state.RangeSet.IsComplete(state.TotalSize) {
			break
		}
		if state.GetRingFloorOffset() > 0 && state.GetTargetTier() == TierTmp {
			if _, _, found := state.RangeSet.FindNextGap(state.GetRingFloorOffset(), state.TotalSize); !found {
				state.WorkersLock.Lock()
				activeCnt := len(state.ActiveWorkers)
				state.WorkersLock.Unlock()
				if activeCnt == 0 {
					break
				}
			}
		}

		// Keep-alive check: if no workers are running, start one at next due gap (or wait on cooling-down gaps)
		state.WorkersLock.Lock()
		activeCount := len(state.ActiveWorkers)
		state.WorkersLock.Unlock()

		if activeCount == 0 {
			if state.IsBackgroundPrehydrating() && !CanContinuePrehydrationSlot(state.URL) {
				state.SetUpstreamStatus("Retrying")
			} else {
				gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(0, state.GetRingFloorOffset())
				if found {
					if gapStart < state.GetRingFloorOffset() {
						state.LowerRingFloorOffset(gapStart)
					}
					state.Lock.Lock()
					coordIsPrehydrating := state.IsPrehydrating
					state.Lock.Unlock()
					if !coordIsPrehydrating {
						PrepareForLiveUpstreamRequest(parentCtx, state.URL, state.Key)
					}
					log.Printf("[Coord] No active workers but hydration incomplete. Spawning worker at offset %d", gapStart)
					spawnWorkerWithOpts(workerSpawnOpts{
						startOffset:       gapStart,
						targetEndOverride: gapEnd,
						isHealingGap:      isHeal,
					})
				} else if state.Gaps != nil && state.Gaps.HasAny() {
					// All remaining uncached ranges are tracked gaps cooling down; stay alive with 0 sockets.
					state.SetUpstreamStatus("Retrying")
				}
			}
		}

		select {
		case <-state.NotifyChan:
		case <-state.ManualAddWorkerChan:
			select {
			case state.ManualAddWorkerChan <- struct{}{}:
			default:
			}
		case <-time.After(500 * time.Millisecond):
		case <-parentCtx.Done():
			return
		}

		state.Lock.Lock()
		pendingTail := state.PendingTailPrefetchOffset
		isPrehydrating = state.IsPrehydrating
		if pendingTail > 0 && (!GlobalConfig.GetEnableTailPrefetch() || GlobalConfig.GetMaxUpstreamWorkers() <= 1) {
			state.PendingTailPrefetchOffset = -1
			pendingTail = -1
		}
		if pendingTail > 0 && !isPrehydrating {
			state.Lock.Unlock()
			state.WorkersLock.Lock()
			activeWorkerCount := len(state.ActiveWorkers)
			state.WorkersLock.Unlock()

			slotAvailable := activeWorkerCount < GlobalConfig.GetMaxUpstreamWorkers() &&
				CanAcquireUpstreamSlot(SlotPriorityBoost, state.URL)

			state.Lock.Lock()
			if !slotAvailable && state.PendingTailPrefetchOffset == pendingTail {
				state.PendingTailPrefetchOffset = -1
			} else if slotAvailable && state.PendingTailPrefetchOffset == pendingTail && !state.IsPrehydrating && GlobalConfig.GetEnableTailPrefetch() && GlobalConfig.GetMaxUpstreamWorkers() > 1 {
				state.PendingTailPrefetchOffset = -1
				alreadyCached := state.RangeSet.Contains(pendingTail)
				state.Lock.Unlock()
				if !alreadyCached {
					log.Printf("[Coord] Sniffed non-optimized container. Spawning parallel worker for metadata starting at offset %d", pendingTail)
					spawnWorker(pendingTail)
				}
				state.Lock.Lock()
			}
		}

		now := time.Now()
		hasClients := len(state.Clients) > 0
		hasLiveHold := !state.LiveHoldUntil.IsZero() && now.Before(state.LiveHoldUntil)

		// Find all starving offsets that are not covered
		var starvingOffsets []int64
		for _, sb := range state.Starving {
			if !state.RangeSet.Contains(sb) {
				alreadyInList := false
				for _, off := range starvingOffsets {
					if off == sb {
						alreadyInList = true
						break
					}
				}
				if !alreadyInList {
					starvingOffsets = append(starvingOffsets, sb)
				}
			}
		}
		state.Lock.Unlock()

		baseStallTimeout := GlobalConfig.GetUpstreamStallTimeout()
		proactiveStallTimeout := GlobalConfig.GetProactiveStallTimeout()
		prehydrateStallTimeout := GlobalConfig.GetPrehydrateStallTimeout()
		minReadAhead, hasUnfinishedReader := state.MinReaderReadAhead()
		handledWorkerIDs := make(map[int]bool)

		removeWorkerLocked := func(wID int) {
			for i, aw := range state.ActiveWorkers {
				if aw.id == wID {
					state.ActiveWorkers = append(state.ActiveWorkers[:i], state.ActiveWorkers[i+1:]...)
					break
				}
			}
		}

		spawnPostGapWorker := func(goodOffset int64) {
			state.Lock.Lock()
			active := state.WriterActive
			isYielding := state.IsYielding
			state.Lock.Unlock()
			if !active || isYielding || parentCtx.Err() != nil {
				return
			}
			maxWorkers := GlobalConfig.GetMaxUpstreamWorkers()
			state.WorkersLock.Lock()
			curActive := len(state.ActiveWorkers)
			state.WorkersLock.Unlock()
			useMultiScout := maxWorkers >= 2 && curActive < maxWorkers && CanAcquireUpstreamSlot(SlotPriorityBoost, state.URL)
			if useMultiScout {
				spawnWorkerWithOpts(workerSpawnOpts{startOffset: goodOffset})
			} else {
				runwayEnd := calcPostGapRunwayEnd(state, goodOffset)
				spawnWorkerWithOpts(workerSpawnOpts{
					startOffset:       goodOffset,
					targetEndOverride: runwayEnd,
				})
			}
		}

		if len(starvingOffsets) > 0 {
			for _, sb := range starvingOffsets {
				if state.Gaps != nil {
					if tg, inGap := state.Gaps.Contains(sb); inGap {
						if tg.Status == GapDeadZeroFill {
							state.Lock.Lock()
							for _, ch := range state.Clients {
								safeSignal(ch)
							}
							state.Lock.Unlock()
							continue
						}
						// GapQuarantined: promote to zero-fill if already retried or very recently tried.
						if tg.Attempts >= 2 || (!tg.LastAttemptAt.IsZero() && now.Sub(tg.LastAttemptAt) < gapApproachingMinSpacing) {
							if _, promoted := state.PromoteGapToDead(sb); promoted {
								getDeadZoneTelemetry().RecordGapPromotedDead(state.URL)
								log.Printf("[Coord] Starving reader hit quarantined gap [%d, %d) (attempts=%d). Promoting to zero-fill dead zone.",
									tg.Start, tg.End, tg.Attempts)
							}
							state.Lock.Lock()
							for _, ch := range state.Clients {
								safeSignal(ch)
							}
							state.Lock.Unlock()
							continue
						}
					}
				}

				state.WorkersLock.Lock()

				// 1. Classify workers covering sb into healthy vs. stalled
				var healthyWorkers []*Worker
				var stalledWorkers []*Worker

				for _, w := range state.ActiveWorkers {
					wCurrent := atomic.LoadInt64(&w.currentOffset)
					workerStallDuration := w.stallDuration()
					isWorkerStalled := baseStallTimeout > 0 && workerStallDuration >= baseStallTimeout

					covers := false

					// a) Proximity window (live cursor within 512KB)
					if wCurrent <= sb && sb-wCurrent <= 512*1024 {
						covers = true
					}

					// d) Sequential catch-up ETA calculation
					if !covers && wCurrent < sb {
						gapStart, _, found := state.RangeSet.FindNextGap(wCurrent, sb)
						if !found || gapStart == wCurrent {
							wSpeed := atomic.LoadInt64(&w.speed)
							if wSpeed == 0 {
								connStartNano := atomic.LoadInt64(&w.connStartTimeNano)
								connBytes := atomic.LoadInt64(&w.connBytesWritten)
								if connStartNano > 0 && connBytes > 0 {
									elapsedSecs := time.Since(time.Unix(0, connStartNano)).Seconds()
									if elapsedSecs > 0.1 {
										wSpeed = int64(float64(connBytes) / elapsedSecs)
									}
								}
							}

							if wSpeed > 0 {
								hydrationWait := GlobalConfig.GetClientHydrationWait()
								bytesRemaining := sb - wCurrent
								eta := time.Duration(float64(bytesRemaining)/float64(wSpeed)) * time.Second
								if eta < hydrationWait {
									covers = true
								}
							}
						}
					}

					if covers {
						handledWorkerIDs[w.id] = true
						if isWorkerStalled {
							stalledWorkers = append(stalledWorkers, w)
						} else {
							healthyWorkers = append(healthyWorkers, w)
						}
					}
				}

				// Case 1: At least one healthy worker is actively covering sb -> Suppress!
				if len(healthyWorkers) > 0 {
					if GlobalConfig.GetLogVerbose() {
						log.Printf("[Coord] [Verbose] Client Hydration Wait active for offset %d (worker %d is at %d). Suppressing jump.",
							sb, healthyWorkers[0].id, atomic.LoadInt64(&healthyWorkers[0].currentOffset))
					}
					for _, sw := range stalledWorkers {
						log.Printf("[Coord] Reaping redundant stalled worker %d (at offset %d) superseded by active worker %d",
							sw.id, atomic.LoadInt64(&sw.currentOffset), healthyWorkers[0].id)
						sw.cancel()
						removeWorkerLocked(sw.id)
					}
					state.WorkersLock.Unlock()
					continue
				}

				// Case 2: All workers covering sb are stalled (Urgent Stall Breakout!)
				if len(stalledWorkers) > 0 {
					primaryStalled := stalledWorkers[0]
					stallDuration := primaryStalled.stallDuration()
					wasHealing := atomic.LoadInt32(&primaryStalled.isHealingGap) == 1

					for _, sw := range stalledWorkers {
						sw.cancel()
						removeWorkerLocked(sw.id)
					}
					state.WorkersLock.Unlock()

					if wasHealing && state.Gaps != nil {
						if _, inGap := state.Gaps.Contains(sb); inGap {
							_, _ = state.Gaps.MarkAttemptFailed(sb, now)
							if _, promoted := state.PromoteGapToDead(sb); promoted {
								getDeadZoneTelemetry().RecordGapPromotedDead(state.URL)
							}
							state.Lock.Lock()
							for _, ch := range state.Clients {
								safeSignal(ch)
							}
							state.Lock.Unlock()
							continue
						}
					}

					if _, alreadyTried := stallReconnectTried[sb]; !alreadyTried {
						// Step 1: Fast reconnect once before declaring a dead zone.
						stallReconnectTried[sb] = now
						log.Printf("[Coord] Worker %d stalled for %s (>= %s urgent threshold) with client starving at %d. Attempting quick reconnect...",
							primaryStalled.id, stallDuration.Round(time.Millisecond), baseStallTimeout, sb)

						state.Lock.Lock()
						for clientID, starveOff := range state.Starving {
							if starveOff == sb {
								state.StarvingSince[clientID] = time.Now()
							}
						}
						state.Lock.Unlock()

						if view := SnapshotUpstreamCapacity(state.URL); view.Known && view.MaxSlots > 0 {
							effectiveAvail := view.Available
							if !view.FromDispatcharr {
								effectiveAvail--
							}
							if effectiveAvail <= 0 {
								WaitForWorkerDone(primaryStalled, parentCtx, arbiterPreemptWaitTime)
							}
						}

						state.Lock.Lock()
						active := state.WriterActive
						isYielding := state.IsYielding
						state.Lock.Unlock()
						if !active || isYielding || parentCtx.Err() != nil {
							continue
						}
						spawnWorker(sb)
						continue
					}

					// Step 2: Quick reconnect at sb also stalled -> probe forward and authorize dead-zone zero-fill!
					log.Printf("[Coord] Worker %d stalled again at starving offset %d for %s (>= %s threshold). Probing forward for dead-zone bypass...",
						primaryStalled.id, sb, stallDuration.Round(time.Millisecond), baseStallTimeout)

					goodOffset, perr := probeNextReadableOffsetWithStateFn(parentCtx, state, sb)
					spawnTarget := sb
					if perr == nil && goodOffset > sb {
						log.Printf("[Coord] Live dead zone detected [%d, %d). Authorizing zero-fill and advancing worker to %d.",
							sb, goodOffset, goodOffset)
						state.RecordStalledGap(sb, goodOffset)
						getDeadZoneTelemetry().RecordGapPromotedDead(state.URL)
						spawnTarget = goodOffset
						delete(stallReconnectTried, sb)
					}

					state.Lock.Lock()
					for clientID, starveOff := range state.Starving {
						if starveOff == sb {
							state.StarvingSince[clientID] = time.Now()
						}
					}
					for _, ch := range state.Clients {
						safeSignal(ch)
					}
					state.Lock.Unlock()

					if spawnTarget == sb {
						stallCooldown := 2 * time.Second
						if GlobalConfig != nil {
							stallCooldown = GlobalConfig.GetStallTeardownCooldown()
						}
						consecutiveStallBreakouts++
						multiplier := consecutiveStallBreakouts
						if multiplier > 4 {
							multiplier = 4
						}
						actualCooldown := stallCooldown * time.Duration(multiplier)
						if actualCooldown > 15*time.Second {
							actualCooldown = 15 * time.Second
						}
						log.Printf("[Coord] Starvation breakout teardown cooldown (%s, consecutive #%d) for %s before fresh upstream reconnect",
							actualCooldown, consecutiveStallBreakouts, state.Key)

						if !sleepCoordinator(parentCtx, actualCooldown) {
							return
						}
						state.Lock.Lock()
						active := state.WriterActive
						isYielding := state.IsYielding
						state.Lock.Unlock()
						if !active || isYielding || parentCtx.Err() != nil {
							continue
						}
						spawnWorker(sb)
						continue
					}

					consecutiveStallBreakouts = 0
					spawnPostGapWorker(spawnTarget)
					continue
				}

				// Case 3: No worker covers sb (player seek or uncovered gap)
				activeCount = len(state.ActiveWorkers)
				maxWorkers := GlobalConfig.GetMaxUpstreamWorkers()
				if activeCount < maxWorkers {
					state.WorkersLock.Unlock()
					canSpawn := activeCount == 0
					if !canSpawn {
						canSpawn = CanAcquireUpstreamSlot(SlotPriorityBoost, state.URL)
					} else {
						state.Lock.Lock()
						coordIsPrehydrating := state.IsPrehydrating
						state.Lock.Unlock()
						if !coordIsPrehydrating {
							PrepareForLiveUpstreamRequest(parentCtx, state.URL, state.Key)
						}
					}
					if canSpawn {
						if sb < state.GetRingFloorOffset() {
							state.LowerRingFloorOffset(sb)
						}
						_, isHealTarget := state.Gaps.Contains(sb)
						log.Printf("[Coord] Spawning new worker starting at starving offset %d (Active: %d/%d)", sb, activeCount+1, maxWorkers)
						spawnWorkerWithOpts(workerSpawnOpts{
							startOffset:  sb,
							isHealingGap: isHealTarget,
						})
						continue
					}
					state.WorkersLock.Lock()
					if len(state.ActiveWorkers) == 0 {
						state.WorkersLock.Unlock()
						if sb < state.GetRingFloorOffset() {
							state.LowerRingFloorOffset(sb)
						}
						_, isHealTarget := state.Gaps.Contains(sb)
						log.Printf("[Coord] Spawning new worker starting at starving offset %d (Active: 1/%d)", sb, maxWorkers)
						spawnWorkerWithOpts(workerSpawnOpts{
							startOffset:  sb,
							isHealingGap: isHealTarget,
						})
						continue
					}
				}

				// Worker limit reached. Find worker to pre-empt:
				// Priority 1: Pick any worker in ActiveWorkers that is stalled
				var workerToPreempt *Worker
				for _, w := range state.ActiveWorkers {
					if baseStallTimeout > 0 && w.stallDuration() >= baseStallTimeout {
						workerToPreempt = w
						break
					}
				}

				// Priority 2: If no stalled worker, find furthest worker past minTime
				if workerToPreempt == nil {
					maxDistance := int64(-1)
					minTime := GlobalConfig.GetSchedulerMinTime()
					for _, w := range state.ActiveWorkers {
						wCurrent := atomic.LoadInt64(&w.currentOffset)
						connStartNano := atomic.LoadInt64(&w.connStartTimeNano)
						var elapsed time.Duration
						if connStartNano > 0 {
							elapsed = time.Since(time.Unix(0, connStartNano))
						} else if w.spawnTimeNano > 0 {
							elapsed = time.Since(time.Unix(0, w.spawnTimeNano))
						}
						if minTime <= 0 || elapsed >= minTime {
							var minDistanceToClient int64 = 1e18
							for _, clientStarveOffset := range starvingOffsets {
								dist := clientStarveOffset - wCurrent
								if dist < 0 {
									dist = -dist
								}
								if dist < minDistanceToClient {
									minDistanceToClient = dist
								}
							}
							if minDistanceToClient > maxDistance {
								maxDistance = minDistanceToClient
								workerToPreempt = w
							}
						}
					}
				}

				if workerToPreempt != nil {
					log.Printf("[Coord] Pre-empting worker %d (at offset %d) to switch to starving offset %d",
						workerToPreempt.id, atomic.LoadInt64(&workerToPreempt.currentOffset), sb)
					workerToPreempt.cancel()
					removeWorkerLocked(workerToPreempt.id)
					state.WorkersLock.Unlock()

					state.Lock.Lock()
					for clientID, starveOff := range state.Starving {
						if starveOff == sb {
							state.StarvingSince[clientID] = time.Now()
						}
					}
					state.Lock.Unlock()

					if view := SnapshotUpstreamCapacity(state.URL); view.Known && view.MaxSlots > 0 {
						effectiveAvail := view.Available
						if !view.FromDispatcharr {
							effectiveAvail--
						}
						if effectiveAvail <= 0 {
							WaitForWorkerDone(workerToPreempt, parentCtx, arbiterPreemptWaitTime)
						}
					}
					if sb < state.GetRingFloorOffset() {
						state.LowerRingFloorOffset(sb)
					}
					_, isHealTarget := state.Gaps.Contains(sb)
					spawnWorkerWithOpts(workerSpawnOpts{
						startOffset:  sb,
						isHealingGap: isHealTarget,
					})
				} else {
					state.WorkersLock.Unlock()
				}
			}
		}

		// Proactive stall sweep across all remaining workers (even when reader still has buffer!).
		type stalledWorkerAction struct {
			worker    *Worker
			offset    int64
			duration  time.Duration
			threshold time.Duration
			isHealing bool
		}
		var proactiveStalled []stalledWorkerAction

		state.WorkersLock.Lock()
		for _, w := range state.ActiveWorkers {
			if handledWorkerIDs[w.id] {
				continue
			}
			isHealing := atomic.LoadInt32(&w.isHealingGap) == 1
			threshold := prehydrateStallTimeout
			if isHealing && !(isPrehydrating && !hasClients && !hasLiveHold) {
				threshold = baseStallTimeout
			} else if hasClients && (!hasUnfinishedReader || minReadAhead < gapProximityHealBytes) {
				threshold = baseStallTimeout
			} else if hasClients || hasLiveHold {
				threshold = proactiveStallTimeout
			}
			if threshold <= 0 {
				continue
			}
			dur := w.stallDuration()
			if dur >= threshold {
				proactiveStalled = append(proactiveStalled, stalledWorkerAction{
					worker:    w,
					offset:    atomic.LoadInt64(&w.currentOffset),
					duration:  dur,
					threshold: threshold,
					isHealing: isHealing,
				})
			}
		}
		for _, act := range proactiveStalled {
			act.worker.cancel()
			removeWorkerLocked(act.worker.id)
		}
		state.WorkersLock.Unlock()

		for _, act := range proactiveStalled {
			if parentCtx.Err() != nil {
				return
			}
			if act.isHealing {
				if state.Gaps != nil {
					if state.IsBackgroundPrehydrating() {
						b, found := state.Gaps.MarkAttemptFailedWithBackoff(act.offset, time.Now(), gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval)
						state.SetPrehydrateHealCooldown(gaptracker.PrehydrateHealFailCooldown)
						if found {
							log.Printf("[Coord] Prehydrate healing worker %d stalled at %d for %s; backing off %s (file cooldown %s)",
								act.worker.id, act.offset, act.duration.Round(time.Millisecond), b, gaptracker.PrehydrateHealFailCooldown)
						}
					} else {
						b, found := state.Gaps.MarkAttemptFailed(act.offset, time.Now())
						if found {
							log.Printf("[Coord] Healing worker %d stalled at %d for %s; backing off %s",
								act.worker.id, act.offset, act.duration.Round(time.Millisecond), b)
						}
					}
				}
				continue
			}

			S := act.offset
			if state.RangeSet.Contains(S) {
				continue
			}

			if _, alreadyTried := stallReconnectTried[S]; !alreadyTried {
				stallReconnectTried[S] = time.Now()
				log.Printf("[Coord] Proactive stall detected on worker %d at offset %d (%s >= %s). Quick reconnect...",
					act.worker.id, S, act.duration.Round(time.Millisecond), act.threshold)

				if act.threshold >= proactiveStallTimeout {
					pause := GlobalConfig.GetStallTeardownCooldown()
					if pause > 2*time.Second {
						pause = 2 * time.Second
					}
					if !sleepCoordinator(parentCtx, pause) {
						return
					}
				}

				if view := SnapshotUpstreamCapacity(state.URL); view.Known && view.MaxSlots > 0 {
					effectiveAvail := view.Available
					if !view.FromDispatcharr {
						effectiveAvail--
					}
					if effectiveAvail <= 0 {
						WaitForWorkerDone(act.worker, parentCtx, arbiterPreemptWaitTime)
					}
				}

				state.Lock.Lock()
				active := state.WriterActive
				isYielding := state.IsYielding
				state.Lock.Unlock()
				if active && !isYielding && parentCtx.Err() == nil {
					spawnWorker(S)
				}
				continue
			}

			log.Printf("[Coord] Worker %d stalled again at offset %d (%s >= %s). Probing forward for quarantine bypass...",
				act.worker.id, S, act.duration.Round(time.Millisecond), act.threshold)

			if state.IsBackgroundPrehydrating() && !CanContinuePrehydrationSlot(state.URL) {
				if GlobalPrehydrationManager != nil {
					GlobalPrehydrationManager.YieldState(state, "Insufficient capacity for prehydration dead-zone probe")
				}
				return
			}
			goodOffset, perr := probeNextReadableOffsetWithStateFn(parentCtx, state, S)
			if perr == nil && goodOffset > S {
				delete(stallReconnectTried, S)
				consecutiveStallBreakouts = 0

				starvingHere := false
				state.Lock.Lock()
				for _, sbOff := range state.Starving {
					if sbOff >= S && sbOff < goodOffset {
						starvingHere = true
						break
					}
				}
				state.Lock.Unlock()

				if starvingHere {
					state.RecordStalledGap(S, goodOffset)
					getDeadZoneTelemetry().RecordGapPromotedDead(state.URL)
					state.Lock.Lock()
					for _, ch := range state.Clients {
						safeSignal(ch)
					}
					state.Lock.Unlock()
				} else {
					if created := state.RecordQuarantinedGap(S, goodOffset); created {
						getDeadZoneTelemetry().RecordGapQuarantined(state.URL)
					}
					log.Printf("[Coord] Quarantined gap [%d, %d); jumping worker ahead to %d for post-gap runway.", S, goodOffset, goodOffset)
				}

				spawnPostGapWorker(goodOffset)
				continue
			}

			// Probe failed (full outage or >16MB unreadable): backoff teardown before retrying S
			stallCooldown := 2 * time.Second
			if GlobalConfig != nil {
				stallCooldown = GlobalConfig.GetStallTeardownCooldown()
			}
			consecutiveStallBreakouts++
			multiplier := consecutiveStallBreakouts
			if multiplier > 4 {
				multiplier = 4
			}
			actualCooldown := stallCooldown * time.Duration(multiplier)
			if actualCooldown > 15*time.Second {
				actualCooldown = 15 * time.Second
			}
			log.Printf("[Coord] Proactive stall probe failed at %d (%s cooldown, consecutive #%d) for %s",
				S, actualCooldown, consecutiveStallBreakouts, state.Key)
			if !sleepCoordinator(parentCtx, actualCooldown) {
				return
			}
			state.Lock.Lock()
			active := state.WriterActive
			isYielding := state.IsYielding
			state.Lock.Unlock()
			if active && !isYielding && parentCtx.Err() == nil {
				spawnWorker(S)
			}
		}

		// Proactive gap healing & single-worker return clamping when no starving seek is pending.
		if len(starvingOffsets) == 0 && state.Gaps != nil && state.Gaps.HasAny() && !state.RangeSet.IsComplete(state.TotalSize) {
			nowHeal := time.Now()
			bgPrehydrate := state.IsBackgroundPrehydrating()
			if !bgPrehydrate || (!state.IsPrehydrateHealCoolingDown(nowHeal) && CanContinuePrehydrationSlot(state.URL)) {
				_, _, readerOffsets, _ := state.GetReaderOffsetBounds()

				state.WorkersLock.Lock()
				type wfSpan struct{ s, e int64 }
				var inFlightSpans []wfSpan
				activeCnt := len(state.ActiveWorkers)
				var soleWorker *Worker
				if activeCnt == 1 {
					soleWorker = state.ActiveWorkers[0]
				}
				for _, aw := range state.ActiveWorkers {
					c := atomic.LoadInt64(&aw.currentOffset)
					e := atomic.LoadInt64(&aw.targetEndOffset)
					if e <= 0 || e > state.TotalSize {
						e = state.TotalSize
					}
					if c < e {
						inFlightSpans = append(inFlightSpans, wfSpan{s: c, e: e})
					}
				}
				state.WorkersLock.Unlock()

				isSpanClaimed := func(gs, ge int64) bool {
					for _, sp := range inFlightSpans {
						if gs < sp.e && ge > sp.s {
							return true
						}
					}
					return false
				}

				gStart, gEnd, foundHeal := state.Gaps.NextApproachingQuarantinedGap(readerOffsets, gapProximityHealBytes, nowHeal, gapApproachingMinSpacing)
				isQuarantinedTarget := foundHeal
				if foundHeal && isSpanClaimed(gStart, gEnd) {
					foundHeal = false
					isQuarantinedTarget = false
				}
				if !foundHeal {
					gStart, gEnd, foundHeal = state.Gaps.NextDueGap(nowHeal, GapQuarantined, isSpanClaimed)
					isQuarantinedTarget = foundHeal
				}
				maxWorkers := GlobalConfig.GetMaxUpstreamWorkers()
				if !foundHeal && activeCnt < maxWorkers {
					gStart, gEnd, foundHeal = state.Gaps.NextDueGap(nowHeal, GapDeadZeroFill, isSpanClaimed)
				}

				if foundHeal {
					floor := state.GetRingFloorOffset()
					if gStart < floor {
						gStart = floor
					}
					if gEnd > gStart {
						gapS, gapE, ok := state.RangeSet.FindNextGap(gStart, gEnd)
						if ok && !isSpanClaimed(gapS, gapE) {
							canSpawnHeal := activeCnt < maxWorkers && ((!bgPrehydrate && (activeCnt == 0 || CanAcquireUpstreamSlot(SlotPriorityBoost, state.URL))) || (bgPrehydrate && activeCnt == 0 && CanContinuePrehydrationSlot(state.URL)))
							if canSpawnHeal {
								if activeCnt == 0 && !isPrehydrating {
									PrepareForLiveUpstreamRequest(parentCtx, state.URL, state.Key)
								}
								log.Printf("[Coord] Spawning gap-healing worker for [%d, %d) (Active: %d/%d)", gapS, gapE, activeCnt+1, maxWorkers)
								spawnWorkerWithOpts(workerSpawnOpts{
									startOffset:       gapS,
									targetEndOverride: gapE,
									isHealingGap:      true,
								})
							} else if isQuarantinedTarget && soleWorker != nil && atomic.LoadInt32(&soleWorker.isHealingGap) == 0 &&
								(!hasClients || !hasUnfinishedReader || minReadAhead >= readerSafetyRunwayBytes || state.RangeSet.AvailableFrom(gapE) >= readerSafetyRunwayBytes) {
								wCur := atomic.LoadInt64(&soleWorker.currentOffset)
								wTarget := atomic.LoadInt64(&soleWorker.targetEndOffset)
								if wTarget <= 0 || wTarget > state.TotalSize {
									wTarget = state.TotalSize
								}
								clampAt := wCur + 4*1024*1024
								if clampAt > state.TotalSize {
									clampAt = state.TotalSize
								}
								if wCur > gapE && wTarget > clampAt {
									if atomic.CompareAndSwapInt64(&soleWorker.targetEndOffset, wTarget, clampAt) {
										log.Printf("[Coord] Clamping forward worker %d at %d to circle back for due gap [%d, %d)",
											soleWorker.id, clampAt, gapS, gapE)
									}
								}
							}
						}
					}
				}
			}
		}

		// Handle explicit manual +Worker request when under MaxUpstreamWorkers and no skip is pending.
		manualRequested := false
		if state.ManualAddWorkerChan != nil {
			select {
			case <-state.ManualAddWorkerChan:
				manualRequested = true
			default:
			}
		}
		if manualRequested && len(starvingOffsets) == 0 && !state.RangeSet.IsComplete(state.TotalSize) {
			maxWorkers := GlobalConfig.GetMaxUpstreamWorkers()
			if maxWorkers > 1 {
				state.WorkersLock.Lock()
				curWorkers := len(state.ActiveWorkers)
				state.WorkersLock.Unlock()
				if curWorkers < maxWorkers && CanAcquireUpstreamSlot(SlotPriorityBoost, state.URL) {
					if mid, gs, ge, ok := findLargestGapMidpoint(state); ok {
						log.Printf("[Coord] Manual +Worker spawning at midpoint %d of largest remaining gap [%d, %d) (Active: %d/%d)",
							mid, gs, ge, curWorkers+1, maxWorkers)
						spawnWorkerAt(mid, true)
					}
				}
			}
		}
	}
}

func hasUncoveredStarvingLocked(state *FileCacheState) bool {
	if state == nil || state.RangeSet == nil {
		return false
	}
	for _, sb := range state.Starving {
		if !state.RangeSet.Contains(sb) {
			return true
		}
	}
	return false
}

// findLargestGapMidpoint returns the midpoint of the largest un-downloaded gap starting at
// ringFloorOffset, splitting gaps around active workers' current offsets so a manually added
// worker never lands on top of an already-advancing worker.
func findLargestGapMidpoint(state *FileCacheState) (mid int64, gapStart int64, gapEnd int64, ok bool) {
	if state == nil || state.TotalSize <= 0 || state.RangeSet == nil {
		return 0, 0, 0, false
	}
	floor := state.GetRingFloorOffset()
	if floor < 0 {
		floor = 0
	}
	if floor >= state.TotalSize {
		return 0, 0, 0, false
	}

	type span struct{ start, end int64 }
	var gaps []span
	cursor := floor
	for cursor < state.TotalSize {
		gs, ge, found := state.RangeSet.FindNextGap(cursor, state.TotalSize)
		if !found || ge <= gs {
			break
		}
		gaps = append(gaps, span{start: gs, end: ge})
		cursor = ge
	}
	if len(gaps) == 0 {
		return 0, 0, 0, false
	}

	state.WorkersLock.Lock()
	cursors := make([]int64, 0, len(state.ActiveWorkers))
	for _, w := range state.ActiveWorkers {
		if w != nil {
			cursors = append(cursors, atomic.LoadInt64(&w.currentOffset))
		}
	}
	state.WorkersLock.Unlock()
	sort.Slice(cursors, func(i, j int) bool { return cursors[i] < cursors[j] })

	var bestStart, bestEnd, bestLen int64
	for _, g := range gaps {
		s := g.start
		for _, c := range cursors {
			if c > s && c < g.end {
				if c-s > bestLen {
					bestLen = c - s
					bestStart, bestEnd = s, c
				}
				s = c
			}
		}
		if g.end-s > bestLen {
			bestLen = g.end - s
			bestStart, bestEnd = s, g.end
		}
	}

	minSplit := int64(2)
	if state.TotalSize >= 4*1024*1024 {
		minSplit = 1024 * 1024
	}
	if bestLen < minSplit {
		return 0, 0, 0, false
	}
	mid = bestStart + bestLen/2
	if cm := state.GetChunkManager(); cm != nil {
		if chunkSize := cm.ChunkSize(); chunkSize > 0 {
			aligned := ((mid + chunkSize/2) / chunkSize) * chunkSize
			if aligned <= bestStart {
				aligned = ((bestStart / chunkSize) + 1) * chunkSize
			} else if aligned >= bestEnd {
				aligned = ((bestEnd - 1) / chunkSize) * chunkSize
			}
			if aligned > bestStart && aligned < bestEnd {
				mid = aligned
			}
		}
	}
	return mid, bestStart, bestEnd, true
}

func runDownloadWorker(
	ctx context.Context,
	w *Worker,
	state *FileCacheState,
	initialHeader http.Header,
	file *os.File,
	pipeline StorageSink,
	onExit func(*Worker),
	parentCancel context.CancelFunc,
) {
	defer onExit(w)
	log.Printf("[Worker-%d] Starting background downloader at offset %d", w.id, w.startOffset)

	state.Lock.Lock()
	cm := state.ChunkManager
	state.Lock.Unlock()

	consecutiveFailures := 0
	backoff := 2 * time.Second
	currentOffset := w.startOffset

	var activeRespBody io.ReadCloser
	var activeReqCancel context.CancelFunc
	var skipPrefix int64
	connID := ""
	hadFailure := false

	closeConnection := func() {
		skipPrefix = 0
		if activeRespBody != nil {
			_ = activeRespBody.Close()
			activeRespBody = nil
			log.Printf("[Worker-%d] Closed active upstream connection", w.id)
			if connID != "" {
				state.RecordConnEnd(connID)
				connID = ""
			}
		}
		if activeReqCancel != nil {
			activeReqCancel()
			activeReqCancel = nil
		}
	}
	defer closeConnection()

	assignGap := func(gapStart, gapEnd int64, isHeal bool) {
		currentOffset = gapStart
		atomic.StoreInt64(&w.currentOffset, currentOffset)
		atomic.StoreInt64(&w.targetEndOffset, gapEnd)
		if isHeal {
			atomic.StoreInt32(&w.isHealingGap, 1)
			if state.Gaps != nil {
				state.Gaps.MarkAttemptStarted(currentOffset, time.Now())
			}
		} else {
			atomic.StoreInt32(&w.isHealingGap, 0)
		}
		nowNano := time.Now().UnixNano()
		atomic.StoreInt64(&w.lastByteTimeNano, nowNano)
		atomic.StoreInt64(&w.lastPayloadByteNano, nowNano)
		consecutiveFailures = 0
		backoff = 2 * time.Second
	}

	finishHealingAttemptFailure := func(reason string) bool {
		closeConnection()
		if state.IsBackgroundPrehydrating() {
			if state.Gaps != nil {
				if b, found := state.Gaps.MarkAttemptFailedWithBackoff(currentOffset, time.Now(), gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval); found {
					log.Printf("[Worker-%d] Prehydrate gap heal attempt at %d failed (%s); scheduled cooldown %s (file cooldown %s)",
						w.id, currentOffset, reason, b, gaptracker.PrehydrateHealFailCooldown)
				}
			}
			state.SetPrehydrateHealCooldown(gaptracker.PrehydrateHealFailCooldown)
			atomic.StoreInt32(&w.isHealingGap, 0)
			log.Printf("[Worker-%d] Releasing background prehydrate healing worker after failure.", w.id)
			return true
		}
		if state.Gaps != nil {
			if b, found := state.Gaps.MarkAttemptFailed(currentOffset, time.Now()); found {
				log.Printf("[Worker-%d] Gap heal attempt at %d failed (%s); scheduled cooldown %s",
					w.id, currentOffset, reason, b)
			}
		}
		atomic.StoreInt32(&w.isHealingGap, 0)
		gapStart, gapEnd, nextIsHeal, found := state.findNextUnclaimedGap(w.id, currentOffset)
		if !found {
			log.Printf("[Worker-%d] No remaining immediately-actionable gaps; releasing healing worker.", w.id)
			return true
		}
		assignGap(gapStart, gapEnd, nextIsHeal)
		return false
	}

	handleFailure := func(isPermanent bool, errFormat string, args ...interface{}) bool {
		if ctx.Err() != nil {
			log.Printf("[Worker-%d] Context canceled. Exiting worker.", w.id)
			return true
		}
		log.Printf(errFormat, args...)
		if isPermanent {
			log.Printf("[Worker-%d] Permanent failure. Exiting worker.", w.id)
			parentCancel()
			return true
		}

		select {
		case <-ctx.Done():
			return true
		default:
		}

		if atomic.LoadInt32(&w.isHealingGap) == 1 {
			return finishHealingAttemptFailure("upstream error")
		}

		consecutiveFailures++

		// Dead-Zone Skip: After 3 consecutive failures at the exact same offset without payload bytes,
		// probe forward to bypass the dead sector and establish post-gap runway!
		if consecutiveFailures >= 3 && currentOffset < state.TotalSize {
			if state.IsBackgroundPrehydrating() && !CanContinuePrehydrationSlot(state.URL) {
				if GlobalPrehydrationManager != nil {
					GlobalPrehydrationManager.YieldState(state, "Insufficient capacity for prehydration dead-zone probe")
				}
				return true
			}
			log.Printf("[Worker-%d] Worker reached %d consecutive failures at offset %d. Probing forward for dead zone...",
				w.id, consecutiveFailures, currentOffset)
			goodOffset, err := probeNextReadableOffsetWithStateFn(ctx, state, currentOffset)
			if err == nil && goodOffset > currentOffset {
				log.Printf("[Worker-%d] Dead zone bypassed [%d, %d). Leapfrogging worker to %d.",
					w.id, currentOffset, goodOffset, goodOffset)
				starvingHere := false
				state.Lock.Lock()
				for _, sbOff := range state.Starving {
					if sbOff >= currentOffset && sbOff < goodOffset {
						starvingHere = true
						break
					}
				}
				state.Lock.Unlock()

				if starvingHere {
					state.RecordStalledGap(currentOffset, goodOffset)
					getDeadZoneTelemetry().RecordGapPromotedDead(state.URL)
					state.Lock.Lock()
					for _, ch := range state.Clients {
						safeSignal(ch)
					}
					state.Lock.Unlock()
				} else {
					if created := state.RecordQuarantinedGap(currentOffset, goodOffset); created {
						getDeadZoneTelemetry().RecordGapQuarantined(state.URL)
					}
				}

				newTarget := state.TotalSize
				if gs, ge, ok := state.RangeSet.FindNextGap(goodOffset, state.TotalSize); ok && gs == goodOffset && ge > goodOffset {
					newTarget = ge
				}
				if GlobalConfig != nil && GlobalConfig.GetMaxUpstreamWorkers() <= 1 {
					runway := calcPostGapRunwayEnd(state, goodOffset)
					if runway > goodOffset && runway < newTarget {
						newTarget = runway
					}
				}
				assignGap(goodOffset, newTarget, false)
				return false
			}
		}

		maxRetries := GlobalConfig.GetMaxUpstreamRetries()
		if maxRetries > 0 && consecutiveFailures >= maxRetries {
			log.Printf("[Worker-%d] Maximum consecutive failures reached (%d/%d). Exiting worker.", w.id, consecutiveFailures, maxRetries)

			state.WorkersLock.Lock()
			activeCount := len(state.ActiveWorkers)
			state.WorkersLock.Unlock()

			if activeCount <= 1 {
				parentCancel()
			}
			return true
		}

		if maxRetries > 0 {
			log.Printf("[Worker-%d] Retry %d/%d. Sleeping %s before retrying...", w.id, consecutiveFailures, maxRetries, backoff)
		} else {
			log.Printf("[Worker-%d] Retry %d (unlimited retries). Sleeping %s before retrying...", w.id, consecutiveFailures, backoff)
		}

		atomic.StoreInt32(&w.state, workerStateRetrying)
		state.SetUpstreamStatus("Retrying")

		if !sleepCoordinator(ctx, backoff) {
			log.Printf("[Worker-%d] Context canceled during retry backoff. Exiting worker.", w.id)
			return true
		}

		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
		return false
	}

	// Pre-flight check: if the assigned start offset is already satisfied on disk, find next unclaimed gap
	if state.RangeSet.Contains(currentOffset) {
		gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(w.id, currentOffset)
		if !found {
			log.Printf("[Worker-%d] Start offset %d already satisfied and no unclaimed gaps remain. Exiting.", w.id, currentOffset)
			return
		}
		assignGap(gapStart, gapEnd, isHeal)
	}

	buf := make([]byte, 128*1024)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Check if current offset is already covered or past target end
		targetEnd := atomic.LoadInt64(&w.targetEndOffset)
		if targetEnd <= currentOffset || state.RangeSet.Contains(currentOffset) {
			gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(w.id, currentOffset)
			if !found {
				log.Printf("[Worker-%d] All remaining gaps completed or in-flight. Worker coalescing and exiting.", w.id)
				closeConnection()
				return
			}
			log.Printf("[Worker-%d] Reached completed range or boundary at %d. Leapfrogging to next unclaimed gap at [%d, %d)", w.id, currentOffset, gapStart, gapEnd)
			closeConnection()
			assignGap(gapStart, gapEnd, isHeal)
		}

		if currentOffset >= state.TotalSize {
			closeConnection()
			return
		}

		if activeRespBody == nil {
			otherWorkersActive := false
			state.WorkersLock.Lock()
			for _, other := range state.ActiveWorkers {
				if other.id != w.id {
					otherWorkersActive = true
					break
				}
			}
			state.WorkersLock.Unlock()

			reqURL := state.URL
			usingSessionURL := false
			reqCtx := ctx
			if !otherWorkersActive {
				if sessURL := state.GetUpstreamSessionURL(); sessURL != "" {
					reqURL = sessURL
					usingSessionURL = true
				}
				reqCtx = withSessionRedirectObserver(ctx, func(sessURL string, ttl time.Duration) {
					state.SetUpstreamSessionURL(sessURL, ttl)
				})
			}

			reqCtx, reqCancel := context.WithCancel(reqCtx)
			req, err := http.NewRequestWithContext(reqCtx, "GET", reqURL, nil)
			if err != nil {
				reqCancel()
				if handleFailure(false, "[Worker-%d] Error creating request: %v", w.id, err) {
					return
				}
				continue
			}

			reqEnd := atomic.LoadInt64(&w.targetEndOffset)
			if reqEnd <= currentOffset || reqEnd > state.TotalSize {
				reqEnd = state.TotalSize
			}

			rangeHeader := fmt.Sprintf("bytes=%d-%d", currentOffset, reqEnd-1)
			req.Header.Set("Range", rangeHeader)

			CopySafeHeaders(initialHeader, req.Header)
			if ua := req.Header.Get("User-Agent"); ua != "" {
				state.Lock.Lock()
				state.UpstreamUserAgent = ua
				state.Lock.Unlock()
			}

			atomic.StoreInt32(&w.state, workerStateConnecting)
			state.SetUpstreamStatus("Connecting")

			log.Printf("[Worker-%d] Connecting upstream for offset %d (Range: %s)", w.id, currentOffset, rangeHeader)
			resp, err := UpstreamHTTPClient.Do(req)
			if err != nil {
				reqCancel()
				if usingSessionURL && ctx.Err() == nil {
					state.ClearUpstreamSessionURL(reqURL)
				}
				hadFailure = true
				if handleFailure(false, "[Worker-%d] Upstream connection failed: %v", w.id, err) {
					return
				}
				continue
			}

			if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
				if usingSessionURL && shouldInvalidateSessionURLStatus(resp.StatusCode) {
					state.ClearUpstreamSessionURL(reqURL)
				}
				hadFailure = true
				_ = resp.Body.Close()
				reqCancel()
				state.Lock.Lock()
				isPrehydrating := state.IsPrehydrating
				isMaterialized := state.DiskMaterialized
				state.Lock.Unlock()
				if isPrehydrating && (resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusForbidden) {
					if GlobalPrehydrationManager != nil {
						GlobalPrehydrationManager.YieldState(state, fmt.Sprintf("HTTP %d upstream backpressure", resp.StatusCode))
					}
					return
				}

				if atomic.LoadInt32(&w.isHealingGap) == 1 {
					if finishHealingAttemptFailure(fmt.Sprintf("HTTP %d", resp.StatusCode)) {
						return
					}
					continue
				}

				if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden {
					preempted := PreemptLowerPrioritySlot(ctx, SlotPriorityLivePrimary, state.Key, fmt.Sprintf("Preempted on live HTTP %d", resp.StatusCode))
					if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests {
						if preempted {
							log.Printf("[Worker-%d] Upstream returned HTTP %d; preempted lower-priority slot and retrying shortly", w.id, resp.StatusCode)
							select {
							case <-ctx.Done():
								return
							case <-time.After(500 * time.Millisecond):
							}
							continue
						}
						if handleFailure(false, "[Worker-%d] Upstream returned error status %d", w.id, resp.StatusCode) {
							return
						}
						continue
					}

					// HTTP 403 handling: permanent on unmaterialized files unless we just preempted a lower-priority slot
					// or we are operating in a known 1-2 slot capacity profile (bounded to 2 short retries).
					view := SnapshotUpstreamCapacity(state.URL)
					constrainedProfile := view.Known && view.MaxSlots > 0 && view.MaxSlots <= 2
					if (preempted || (!isMaterialized && constrainedProfile)) && consecutiveFailures < 2 {
						consecutiveFailures++
						log.Printf("[Worker-%d] Upstream returned HTTP 403 (preempted=%v, constrained=%v, attempt=%d/2); retrying shortly",
							w.id, preempted, constrainedProfile, consecutiveFailures)
						select {
						case <-ctx.Done():
							return
						case <-time.After(500 * time.Millisecond):
						}
						continue
					}
				}

				isPermanent := !isMaterialized && (resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone)
				if handleFailure(isPermanent, "[Worker-%d] Upstream returned error status %d", w.id, resp.StatusCode) {
					return
				}
				continue
			}

			skipPrefix = 0
			if resp.StatusCode == http.StatusOK && currentOffset > 0 {
				otherWorkersActive := false
				state.WorkersLock.Lock()
				for _, other := range state.ActiveWorkers {
					if other.id != w.id {
						otherWorkersActive = true
						break
					}
				}
				state.WorkersLock.Unlock()
				if otherWorkersActive {
					_ = resp.Body.Close()
					reqCancel()
					log.Printf("[Worker-%d] Upstream ignored Range request at offset %d (HTTP 200) while another worker is active; aborting redundant worker cleanly.", w.id, currentOffset)
					return
				}
				log.Printf("[Worker-%d] Upstream returned HTTP 200 for Range offset %d (ignoring Range); discarding %d prefix bytes to align stream.", w.id, currentOffset, currentOffset)
				skipPrefix = currentOffset
			}

			// Pre-flight check after connection: did another worker finish this range while we handshook?
			if state.RangeSet.Contains(currentOffset) {
				log.Printf("[Worker-%d] Offset %d satisfied during connect handshake. Cleanly aborting connection.", w.id, currentOffset)
				skipPrefix = 0
				_ = resp.Body.Close()
				reqCancel()
				gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(w.id, currentOffset)
				if !found {
					log.Printf("[Worker-%d] All remaining gaps completed or in-flight. Worker coalescing and exiting.", w.id)
					return
				}
				assignGap(gapStart, gapEnd, isHeal)
				continue
			}

			activeRespBody = resp.Body
			activeReqCancel = reqCancel
			atomic.StoreInt32(&w.state, workerStateDownloading)
			state.SetUpstreamStatus("Downloading")

			// Never reset consecutiveFailures, backoff, or lastPayloadByteNano on headers alone:
			// payload-less 206 hangs/EOFs must still accumulate failures and stall time.
			atomic.StoreInt64(&w.connStartTimeNano, time.Now().UnixNano())
			atomic.StoreInt64(&w.connBytesWritten, 0)
			atomic.StoreInt32(&w.hadPayloadOnConn, 0)

			connID = fmt.Sprintf("worker-%d-%d", w.id, time.Now().UnixNano())
			state.RecordConnStart(connID)

			if hadFailure {
				state.Lock.Lock()
				var lastClosed time.Time
				for _, c := range state.RecentConnections {
					if !c.Closed.IsZero() {
						if lastClosed.IsZero() || c.Closed.After(lastClosed) {
							lastClosed = c.Closed
						}
					}
				}
				if !lastClosed.IsZero() {
					elapsed := time.Since(lastClosed).Seconds()
					state.ObservedCooldown = elapsed
					log.Printf("[Coord] Observed cooldown from last closed connection: %.2fs", elapsed)
				}
				state.Lock.Unlock()
				hadFailure = false
			}
		}

		// Wait if scratch disk budget is exceeded or disk free space is low (TCP socket backpressure)
		if cm != nil {
			if berr := cm.WaitScratchBudget(ctx); berr != nil {
				closeConnection()
				return
			}
		}

		// Read streaming chunk from upstream HTTP body
		readStartTime := time.Now()
		n, err := readWithIdleTimeout(ctx, activeRespBody, buf, GlobalConfig.GetUpstreamReadTimeout(), activeReqCancel)
		if n > 0 {
			chunk := buf[:n]
			if skipPrefix > 0 {
				nowNano := time.Now().UnixNano()
				atomic.StoreInt64(&w.lastByteTimeNano, nowNano)
				atomic.StoreInt64(&w.lastPayloadByteNano, nowNano)
				if int64(len(chunk)) <= skipPrefix {
					skipPrefix -= int64(len(chunk))
					chunk = nil
				} else {
					chunk = chunk[skipPrefix:]
					skipPrefix = 0
				}
			}

			if len(chunk) > 0 {
				// Materialize to disk BEFORE WriteChunk if buffered bytes or LiveBuffer capacity exceed threshold
				// so LiveBuffer eviction never discards unpersisted chunks while wp.file == nil.
				if !state.IsDiskMaterialized() {
					matThreshold := int64(32 * 1024 * 1024)
					if cm != nil && cm.maxInFlightBytes > 0 && cm.maxInFlightBytes/2 < matThreshold {
						matThreshold = cm.maxInFlightBytes / 2
					}
					state.Lock.Lock()
					lb := state.LiveBuffer
					state.Lock.Unlock()
					liveBufFull := lb != nil && lb.maxBytes > 0 && lb.GetCurBytes()+int64(len(chunk)) > lb.maxBytes
					if state.RangeSet.TotalBytes()+int64(len(chunk)) >= matThreshold || liveBufFull {
						if GlobalRegistry != nil && state.TotalSize > 0 && state.GetTargetTier() == TierDisk {
							GlobalRegistry.PreEvict(state.TotalSize)
						}
						if mErr := state.MaterializeDiskFile(); mErr != nil {
							log.Printf("[Worker-%d] Disk materialization failed at %d: %v", w.id, currentOffset, mErr)
							closeConnection()
							if handleFailure(true, "[Worker-%d] Disk materialization failed at %d: %v", w.id, currentOffset, mErr) {
								return
							}
							continue
						}
						state.Lock.Lock()
						if state.File != nil {
							file = state.File
						}
						state.Lock.Unlock()
					}
				}

				var werr error
				if pipeline != nil {
					werr = pipeline.WriteChunkContext(ctx, currentOffset, chunk)
				} else if file != nil {
					state.partIOMu.RLock()
					_, werr = file.WriteAt(chunk, currentOffset)
					if werr == nil && state.DiskRangeSet != nil {
						state.DiskRangeSet.Add(currentOffset, currentOffset+int64(len(chunk)))
					}
					state.partIOMu.RUnlock()
				}
				if werr != nil {
					log.Printf("[Worker-%d] File write error at %d: %v", w.id, currentOffset, werr)
					closeConnection()
					isPermanent := ctx.Err() != nil || errors.Is(werr, os.ErrClosed)
					if handleFailure(isPermanent, "[Worker-%d] File write error at %d: %v", w.id, currentOffset, werr) {
						return
					}
					continue
				}

				if atomic.CompareAndSwapInt32(&w.hadPayloadOnConn, 0, 1) {
					consecutiveFailures = 0
					backoff = 2 * time.Second
				}

				// Add to RangeSet, reconcile tracked gaps, and wake waiting readers immediately!
				newMediaBytes := state.RangeSet.AddAndCount(currentOffset, currentOffset+int64(len(chunk)))
				if newMediaBytes > 0 {
					atomic.StoreInt64(&state.LastProgressTimeNano, time.Now().UnixNano())
					if state.Gaps != nil && state.Gaps.HasAny() {
						healedEvents := state.Gaps.ReconcileWithRangeSet(state.RangeSet, time.Now())
						for _, ev := range healedEvents {
							getDeadZoneTelemetry().RecordGapHealed(state.URL, ev)
							log.Printf("[Worker-%d] Healed tracked gap [%d, %d) (was_dead=%v, time_to_heal=%s)",
								w.id, ev.Start, ev.End, ev.WasDead, ev.TimeToHeal.Round(time.Millisecond))
						}
					}
				}
				if cm != nil {
					if newMediaBytes > 0 {
						cm.AddInFlightBytes(newMediaBytes)
					}
					cm.CheckAndTriggerUploads()
				}

				state.Lock.Lock()
				for _, ch := range state.Clients {
					safeSignal(ch)
				}
				sniffed := state.Sniffed
				state.Lock.Unlock()

				if !sniffed {
					sniffAndSchedulePrefetch(state, file)
				}

				chunkLen := int64(len(chunk))
				currentOffset += chunkLen
				atomic.StoreInt64(&w.currentOffset, currentOffset)
				atomic.AddInt64(&w.connBytesWritten, chunkLen)
				nowNano := time.Now().UnixNano()
				atomic.StoreInt64(&w.lastByteTimeNano, nowNano)
				atomic.StoreInt64(&w.lastPayloadByteNano, nowNano)
				atomic.StoreInt32(&w.state, workerStateDownloading)

				recordDownloadedBytes(state, chunkLen)

				readElapsed := time.Since(readStartTime).Seconds()
				if readElapsed > 0 {
					instantSpeed := int64(float64(chunkLen) / readElapsed)
					atomic.StoreInt64(&w.speed, instantSpeed)
				}

				// In-flight collision & boundary check: check if worker reached target end or cached range
				targetEnd := atomic.LoadInt64(&w.targetEndOffset)
				if currentOffset >= targetEnd || state.RangeSet.Contains(currentOffset) {
					log.Printf("[Worker-%d] Reached target boundary %d at offset %d. Leapfrogging to next unclaimed gap...", w.id, targetEnd, currentOffset)
					closeConnection()
					gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(w.id, currentOffset)
					if !found {
						log.Printf("[Worker-%d] All remaining gaps completed or in-flight. Worker coalescing and exiting.", w.id)
						return
					}
					assignGap(gapStart, gapEnd, isHeal)
					continue
				}
			}
		}

		if err != nil {
			if err != io.EOF {
				log.Printf("[Worker-%d] Upstream read error at %d: %v", w.id, currentOffset, err)
			}
			closeConnection()

			if currentOffset >= state.TotalSize || state.RangeSet.IsComplete(state.TotalSize) {
				log.Printf("[Worker-%d] Completed full download to EOF (%d bytes). Exiting.", w.id, currentOffset)
				return
			}

			// Clean bounded range completion check on EOF
			if err == io.EOF {
				targetEnd := atomic.LoadInt64(&w.targetEndOffset)
				if currentOffset >= targetEnd || state.RangeSet.Contains(currentOffset) {
					log.Printf("[Worker-%d] Bounded upstream stream completed cleanly to %d. Leapfrogging to next unclaimed gap...", w.id, currentOffset)
					gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(w.id, currentOffset)
					if !found {
						log.Printf("[Worker-%d] All remaining gaps completed or in-flight. Worker coalescing and exiting.", w.id)
						return
					}
					assignGap(gapStart, gapEnd, isHeal)
					continue
				}
			}

			if handleFailure(false, "[Worker-%d] Upstream read error at %d: %v", w.id, currentOffset, err) {
				return
			}
			continue
		}
	}
}

// FindNextUnclaimedGap searches for the next un-downloaded byte gap that is NOT currently
// being downloaded in-flight by any other active worker.
func (s *FileCacheState) FindNextUnclaimedGap(workerID int, fromOffset int64) (start, end int64, found bool) {
	start, end, _, found = s.findNextUnclaimedGap(workerID, fromOffset)
	return start, end, found
}

// findNextUnclaimedGap selects the highest-priority unclaimed gap using a 5-level priority order:
//  1. Uncovered starving offset (not marked GapDeadZeroFill).
//  2. Reader-ahead safety runway (< 64MB ahead of any active reader).
//  3. Due or reader-approaching GapQuarantined gap.
//  4. Normal forward uncached gaps (skipping tracked gaps).
//  5. Due GapDeadZeroFill gap (EOF backfill until healed or abandoned).
func (s *FileCacheState) findNextUnclaimedGap(workerID int, fromOffset int64) (start, end int64, isHealing bool, found bool) {
	if s == nil || s.TotalSize <= 0 {
		return 0, 0, false, false
	}

	type inFlightRange struct {
		start int64
		end   int64
	}
	var inFlight []inFlightRange
	s.WorkersLock.Lock()
	for _, other := range s.ActiveWorkers {
		if other.id != workerID {
			cur := atomic.LoadInt64(&other.currentOffset)
			targetEnd := atomic.LoadInt64(&other.targetEndOffset)
			if targetEnd <= 0 || targetEnd > s.TotalSize {
				targetEnd = s.TotalSize
			}
			if cur < targetEnd {
				inFlight = append(inFlight, inFlightRange{start: cur, end: targetEnd})
			}
		}
	}
	s.WorkersLock.Unlock()

	sort.Slice(inFlight, func(i, j int) bool {
		return inFlight[i].start < inFlight[j].start
	})

	isClaimed := func(gStart, gEnd int64) (bool, int64, int64) {
		for _, ifr := range inFlight {
			if gStart < ifr.end && gEnd > ifr.start {
				if gStart < ifr.start {
					return false, gStart, ifr.start
				}
				return true, gStart, ifr.end
			}
		}
		return false, gStart, gEnd
	}
	isAnyClaimed := func(gStart, gEnd int64) bool {
		for _, ifr := range inFlight {
			if gStart < ifr.end && gEnd > ifr.start {
				return true
			}
		}
		return false
	}

	floor := s.GetRingFloorOffset()
	gt := s.Gaps
	now := time.Now()
	bgPrehydrateHealBlocked := s.IsBackgroundPrehydrating() && s.IsPrehydrateHealCoolingDown(now)

	scanUncooled := func(scanStart, scanEnd int64) (int64, int64, bool) {
		curr := scanStart
		for curr < scanEnd {
			gStart, gEnd, ok := s.RangeSet.FindNextGap(curr, scanEnd)
			if !ok {
				break
			}
			if gt != nil && gt.HasAny() {
				if tg, hasTG := gt.NextGapIntersecting(gStart, gEnd); hasTG {
					if tg.Start > gStart {
						gEnd = tg.Start
					} else {
						next := tg.End
						if next <= curr {
							next = gEnd
						}
						curr = next
						continue
					}
				}
			}
			claimed, freeStart, freeEnd := isClaimed(gStart, gEnd)
			if !claimed && freeEnd > freeStart {
				return freeStart, freeEnd, true
			}
			if freeEnd > curr {
				curr = freeEnd
			} else {
				curr = gEnd
			}
		}
		return 0, 0, false
	}

	s.Lock.Lock()
	starvingCopy := make([]int64, 0, len(s.Starving))
	for _, sb := range s.Starving {
		starvingCopy = append(starvingCopy, sb)
	}
	s.Lock.Unlock()
	sort.Slice(starvingCopy, func(i, j int) bool { return starvingCopy[i] < starvingCopy[j] })

	// Level 1: Uncovered starving offset (skipping dead gaps where reader zero-fills).
	for _, sb := range starvingCopy {
		if sb < 0 || sb >= s.TotalSize || s.RangeSet.Contains(sb) {
			continue
		}
		if gt != nil {
			if tg, inGap := gt.Contains(sb); inGap {
				if tg.Status == GapDeadZeroFill {
					continue
				}
				gs := tg.Start
				if gs < floor {
					gs = floor
				}
				if gs < tg.End {
					if gapS, gapE, ok := s.RangeSet.FindNextGap(gs, tg.End); ok && !isAnyClaimed(gapS, gapE) {
						if now.Sub(tg.LastAttemptAt) >= gapApproachingMinSpacing || !now.Before(tg.RetryAfter) {
							return gapS, gapE, true, true
						}
					}
				}
				continue
			}
		}
		if gs, ge, ok := scanUncooled(sb, s.TotalSize); ok && gs == sb {
			return gs, ge, false, true
		}
	}

	// Level 2: Reader-ahead safety runway (< 64MB contiguous buffer ahead of any live reader).
	_, _, readerOffsets, hasReaders := s.GetReaderOffsetBounds()
	if hasReaders {
		for _, rOff := range readerOffsets {
			if rOff < floor {
				rOff = floor
			}
			if rOff >= s.TotalSize {
				continue
			}
			avail := s.RangeSet.AvailableFrom(rOff)
			if avail >= readerSafetyRunwayBytes {
				continue
			}
			scanFrom := rOff + avail
			if gt != nil {
				for scanFrom < s.TotalSize {
					tg, inGap := gt.Contains(scanFrom)
					if !inGap || tg.Status != GapDeadZeroFill {
						break
					}
					scanFrom = tg.End
					scanFrom += s.RangeSet.AvailableFrom(scanFrom)
				}
			}
			windowEnd := rOff + readerSafetyRunwayBytes
			if windowEnd > s.TotalSize {
				windowEnd = s.TotalSize
			}
			if scanFrom < windowEnd {
				if _, _, ok := scanUncooled(scanFrom, windowEnd); ok {
					if gs, ge, fullOK := scanUncooled(scanFrom, s.TotalSize); fullOK {
						return gs, ge, false, true
					}
				}
			}
		}
	}

	// Level 3: Due or reader-approaching GapQuarantined gap.
	if !bgPrehydrateHealBlocked && gt != nil && gt.HasAny() {
		if gStart, gEnd, ok := gt.NextApproachingQuarantinedGap(readerOffsets, gapProximityHealBytes, now, gapApproachingMinSpacing); ok {
			if gStart < floor {
				gStart = floor
			}
			if gStart < gEnd {
				if gapS, gapE, gapOK := s.RangeSet.FindNextGap(gStart, gEnd); gapOK && !isAnyClaimed(gapS, gapE) {
					return gapS, gapE, true, true
				}
			}
		}
		if gStart, gEnd, ok := gt.NextDueGap(now, GapQuarantined, isAnyClaimed); ok {
			if gStart < floor {
				gStart = floor
			}
			if gStart < gEnd {
				if gapS, gapE, gapOK := s.RangeSet.FindNextGap(gStart, gEnd); gapOK && !isAnyClaimed(gapS, gapE) {
					return gapS, gapE, true, true
				}
			}
		}
	}

	// Level 4: Normal forward uncached gaps from max(fromOffset, floor) to TotalSize, then wrap [floor, fromOffset).
	startFrom := fromOffset
	if startFrom < floor {
		startFrom = floor
	}
	if startFrom < s.TotalSize {
		if gs, ge, ok := scanUncooled(startFrom, s.TotalSize); ok {
			return gs, ge, false, true
		}
	}
	if fromOffset > floor {
		if gs, ge, ok := scanUncooled(floor, fromOffset); ok {
			return gs, ge, false, true
		}
	}

	// Level 5: Due GapDeadZeroFill gap (EOF backfill until healed or abandoned).
	if !bgPrehydrateHealBlocked && gt != nil && gt.HasAny() {
		if gStart, gEnd, ok := gt.NextDueGap(now, GapDeadZeroFill, isAnyClaimed); ok {
			if gStart < floor {
				gStart = floor
			}
			if gStart < gEnd {
				if gapS, gapE, gapOK := s.RangeSet.FindNextGap(gStart, gEnd); gapOK && !isAnyClaimed(gapS, gapE) {
					return gapS, gapE, true, true
				}
			}
		}
	}

	return 0, 0, false, false
}

func safeSignal(ch chan struct{}) {
	defer func() {
		_ = recover()
	}()
	select {
	case ch <- struct{}{}:
	default:
	}
}

func parseContainerHeader(data []byte) (contentType string, tailStartOffset int64, isFastStart bool) {
	n := len(data)
	tailStartOffset = -1
	if n >= 4 && binary.BigEndian.Uint32(data[0:4]) == 0x1A45DFA3 {
		hasCues, cuesOffset := GetMkvCuesOffset(data)
		if hasCues && cuesOffset > 0 {
			tailStartOffset = cuesOffset
		}
		return "video/x-matroska", tailStartOffset, false
	}
	if n >= 8 {
		firstBoxType := string(data[4:8])
		if firstBoxType == "ftyp" || firstBoxType == "free" || firstBoxType == "wide" || firstBoxType == "skip" || firstBoxType == "moov" || firstBoxType == "mdat" {
			fastStart, moovOffset, hasMdatSize := IsMp4FastStart(data)
			if !fastStart && hasMdatSize && moovOffset > 0 {
				tailStartOffset = moovOffset
			}
			return "video/mp4", tailStartOffset, fastStart || moovOffset == 0
		}
	}
	return "", -1, false
}

func readHeaderPrefix(state *FileCacheState, file *os.File) []byte {
	if state == nil {
		return nil
	}
	avail := state.RangeSet.AvailableFrom(0)
	isHeaderReady := avail >= 128*1024 || (state.TotalSize > 0 && avail >= state.TotalSize)
	if !isHeaderReady {
		return nil
	}
	state.Lock.Lock()
	lb := state.LiveBuffer
	partPath := state.PartPath
	finalPath := state.Path
	state.Lock.Unlock()

	buf := make([]byte, 128*1024)
	n := 0
	if lb != nil {
		n, _ = lb.ReadAt(buf, 0)
	}
	if n == 0 && file != nil {
		n, _ = file.ReadAt(buf, 0)
	}
	if n == 0 {
		for _, p := range []string{partPath, finalPath} {
			if p == "" {
				continue
			}
			if f, err := os.Open(p); err == nil {
				n, _ = f.ReadAt(buf, 0)
				_ = f.Close()
				if n > 0 {
					break
				}
			}
		}
	}
	if n <= 0 {
		return nil
	}
	return buf[:n]
}

func sniffStateTailMetaOffset(state *FileCacheState, file *os.File) int64 {
	if state == nil {
		return 0
	}
	data := readHeaderPrefix(state, file)
	if len(data) == 0 {
		return 0
	}
	contentType, tailStartOffset, _ := parseContainerHeader(data)
	if contentType != "" {
		state.Lock.Lock()
		if state.ContentType == "" || state.ContentType == "application/octet-stream" {
			state.ContentType = contentType
		}
		state.Lock.Unlock()
	}
	return validTailMetaOffset(state.TotalSize, tailStartOffset)
}

func sniffAndSchedulePrefetch(state *FileCacheState, file *os.File) {
	state.Lock.Lock()
	if state.Sniffed || state.IsPrehydrating {
		state.Lock.Unlock()
		return
	}
	state.Lock.Unlock()

	avail := state.RangeSet.AvailableFrom(0)
	data := readHeaderPrefix(state, file)
	if len(data) > 0 {
		state.Lock.Lock()
		state.Sniffed = true
		state.Lock.Unlock()
		log.Printf("[Coord] Initial header bytes available. Sniffing media container...")

		contentType, tailStartOffset, isFastStart := parseContainerHeader(data)
		if contentType != "" {
			state.Lock.Lock()
			state.ContentType = contentType
			state.Lock.Unlock()
		}

		if validTail := validTailMetaOffset(state.TotalSize, tailStartOffset); validTail > 0 {
			state.SetTailMetaOffset(validTail)
			if GlobalRegistry != nil {
				GlobalRegistry.SetKeyTailMetaOffset(state.Key, validTail)
			}
		}

		if tailStartOffset > 0 && tailStartOffset < state.TotalSize && tailStartOffset > avail {
			if !GlobalConfig.GetEnableTailPrefetch() || GlobalConfig.GetMaxUpstreamWorkers() < 2 {
				return
			}
			tailBytes := state.TotalSize - tailStartOffset
			if tailBytes > 0 {
				if !state.RangeSet.Contains(tailStartOffset) {
					state.Lock.Lock()
					state.PendingTailPrefetchOffset = tailStartOffset
					state.Lock.Unlock()
					safeSignal(state.NotifyChan)
					log.Printf("[Coord] Non-faststart container detected. Scheduled exact tail prefetch from byte offset %d (%d bytes)", tailStartOffset, tailBytes)
				} else {
					log.Printf("[Coord] Metadata tail bytes already cached. Skipping pre-fetch.")
				}
			}
		} else if isFastStart {
			log.Printf("[Coord] Fast-start container detected. Metadata localized in header.")
		}
	}
}

func recordDownloadedBytes(state *FileCacheState, n int64) {
	if state == nil || n <= 0 {
		return
	}
	atomic.AddInt64(&state.BytesDownloadedSec, n)
	atomic.AddInt64(&state.TotalBytesDownloaded, n)
	if state.GetTargetTier() == TierDisk && GlobalRegistry != nil {
		atomic.AddInt64(&state.AccountedCacheBytes, n)
		GlobalRegistry.UpdateSize(n)
	}
}

func releaseAccountedCacheBytes(state *FileCacheState) {
	if state == nil || GlobalRegistry == nil {
		return
	}
	accounted := atomic.SwapInt64(&state.AccountedCacheBytes, 0)
	if accounted > 0 {
		GlobalRegistry.UpdateSize(-accounted)
	}
}

func triggerAsyncTargetCleanup(cm *ScratchChunkManager, storage StorageBackend, key string, logPrefix string) {
	if key == "" {
		return
	}
	if cm != nil {
		go func() {
			delCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := cm.Cleanup(delCtx); err != nil && !errors.Is(err, ErrStorageCircuitOpen) {
				log.Printf("%s Async target cleanup (%s) failed for %s: %v", logPrefix, cm.TargetName(), key, err)
			}
		}()
		return
	}
	triggerAsyncChunkCleanup(storage, key, logPrefix)
}

func triggerAsyncChunkCleanup(storage StorageBackend, key string, logPrefix string) {
	cleaner, ok := storage.(ChunkCleanupBackend)
	if !ok || key == "" {
		return
	}
	go func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := cleaner.DeleteChunks(delCtx, key); err != nil {
			log.Printf("%s Async DeleteChunks failed for %s: %v", logPrefix, key, err)
		}
	}()
}

func finalizeAndCommitCache(state *FileCacheState, fileToClose *os.File, pipeline StorageSink) {
	commitCompletedFile(state, fileToClose, pipeline, true, "[Coord]")
}

func commitCompletedFile(state *FileCacheState, fileToClose *os.File, pipeline StorageSink, earlyPrehydrateRelease bool, logPrefix string) {
	if state == nil {
		return
	}
	defer func() {
		state.Lock.Lock()
		state.WriterActive = false
		state.IsCommitting = false
		state.Lock.Unlock()
	}()

	if state.GetTailMetaOffset() == 0 {
		if off := sniffStateTailMetaOffset(state, fileToClose); off > 0 {
			state.SetTailMetaOffset(off)
			if GlobalRegistry != nil {
				GlobalRegistry.SetKeyTailMetaOffset(state.Key, off)
			}
		}
	}

	state.Lock.Lock()
	wasInHold := !state.LiveHoldUntil.IsZero()
	if wasInHold {
		state.LiveHoldUntil = time.Time{}
		state.LiveHoldStartedAt = time.Time{}
	}
	if fileToClose == nil && state.File != nil {
		fileToClose = state.File
		state.File = nil
	}
	if pipeline == nil && state.Pipeline != nil {
		pipeline = state.Pipeline
		state.Pipeline = nil
	}
	if state.LiveBuffer != nil {
		state.LiveBuffer.Clear()
		state.LiveBuffer = nil
	}
	state.Lock.Unlock()
	if wasInHold {
		getGraceTelemetry().RecordLiveHydrationCompletedDuringHold()
	}

	if pipeline != nil {
		if err := pipeline.FlushAndClose(); err != nil {
			log.Printf("%s Error flushing writeback pipeline during commit: %v", logPrefix, err)
		}
	}

	if fileToClose != nil {
		FadviseDontNeed(fileToClose.Fd(), 0, 0)
		if err := fileToClose.Close(); err != nil {
			log.Printf("%s Error closing part file during commit: %v", logPrefix, err)
		}
	}

	state.Lock.Lock()
	meta := FileMeta{
		URL:           state.URL,
		TotalSize:     state.TotalSize,
		ContentType:   state.ContentType,
		ETag:          state.ETag,
		LastModified:  state.LastModified,
		LastValidated: time.Now().Unix(),
		Completed:     true,
	}
	state.Lock.Unlock()
	meta.TailMetaOffset = state.GetTailMetaOffset()

	tier := state.GetTargetTier()

	if tier == TierTmp {
		state.Lock.Lock()
		state.WriterActive = false
		state.IsCommitting = false
		state.UpstreamStatus = "Completed"
		hasClients := len(state.Clients) > 0
		var cmToClose *ScratchChunkManager
		if !hasClients {
			cmToClose = state.ChunkManager
			state.ChunkManager = nil
		}
		state.Lock.Unlock()

		if GlobalLogBroker != nil {
			go GlobalLogBroker.BroadcastStateUpdate()
		}

		if !hasClients {
			if cmToClose != nil {
				cmToClose.Close()
			}
			_ = os.Remove(state.PartPath)
			if state.MetaPath != "" {
				_ = os.Remove(state.MetaPath)
			}
			releaseAccountedCacheBytes(state)
			if GlobalRegistry != nil {
				GlobalRegistry.Lock.Lock()
				if cur, exists := GlobalRegistry.Files[state.Key]; exists && cur == state {
					delete(GlobalRegistry.Files, state.Key)
				}
				GlobalRegistry.Lock.Unlock()
			}
			log.Printf("%s Ephemeral TierTmp stream finalized and cleaned up: %s", logPrefix, state.Key)
		} else {
			log.Printf("%s Ephemeral TierTmp stream completed (%s); keeping temp file until active clients finish", logPrefix, state.Key)
		}
		return
	}

	if tier == TierS3 {
		// Release the prehydration chain before S3 recomposition when called from coordinator completion
		// so the next queued episode can start downloading immediately instead of waiting for Recompose.
		if earlyPrehydrateRelease && GlobalPrehydrationManager != nil {
			GlobalPrehydrationManager.OnHydrationCompleted(state)
		}

		commitTimeout := 30 * time.Minute
		if GlobalConfig != nil {
			if rt := GlobalConfig.GetS3Config().RecomposeTimeout; rt > 0 {
				commitTimeout = rt
			}
		}
		commitCtx, commitCancel := context.WithTimeout(context.Background(), commitTimeout)
		defer commitCancel()

		var commitErr error
		cm := state.GetChunkManager()
		if cm != nil {
			commitErr = cm.WaitAndRecompose(commitCtx)
		} else if GlobalStorage != nil {
			commitErr = GlobalStorage.CommitLocalFile(commitCtx, state.Key, state.PartPath, meta)
		}

		_ = os.Remove(state.PartPath)
		if state.MetaPath != "" {
			_ = os.Remove(state.MetaPath)
		}
		releaseAccountedCacheBytes(state)

		if GlobalRegistry != nil {
			GlobalRegistry.MarkConnectionsAsInCache(state.Key)
		}
		if commitErr != nil {
			log.Printf("%s S3 commit/recomposition FAILED for %s: %v", logPrefix, state.Key, commitErr)
			canPreserveChunks := cm != nil && cm.IsMultipart() && cm.AllChunksUploaded()
			if canPreserveChunks {
				if idx := getGlobalCacheIndex(); idx != nil {
					idx.RecordPendingRecompose(state.Key, meta, cm.ChunkSize(), cm.TotalParts(), true)
					state.FlushTransferToIndex(idx)
				}
				state.Lock.Lock()
				hasClients := len(state.Clients) > 0
				state.UpstreamStatus = "Pending Recompose"
				if hasClients {
					state.IsCommitting = false
					state.WriterActive = false
				}
				state.Lock.Unlock()
				if GlobalLogBroker != nil {
					go GlobalLogBroker.BroadcastStateUpdate()
				}
				if hasClients {
					log.Printf("%s Preserving S3 chunks and active reader access for %s while recompose awaits retry", logPrefix, state.Key)
					return
				}
				cm.Close()
			} else {
				if cm != nil {
					cm.Close()
					if IsS3Healthy() {
						cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
						_ = cm.Cleanup(cleanCtx)
						cleanCancel()
					}
				}
				state.SetUpstreamStatus("Error")
			}
		} else {
			state.SetUpstreamStatus("Completed")
			log.Printf("%s Cached file finalized and committed to S3: %s", logPrefix, state.Key)
			state.Lock.Lock()
			originSrc := state.OriginSource
			metaHint := state.MetaHint
			pendingPlays := state.PendingPlaybackCount
			pendingViewers := append([]string(nil), state.PendingViewers...)
			state.PendingPlaybackCount = 0
			state.PendingViewers = nil
			state.Lock.Unlock()
			if idx := getGlobalCacheIndex(); idx != nil {
				idx.RecordCommitWithContext(state.Key, meta, IndexTierS3, originSrc, metaHint, pendingPlays, pendingViewers)
				state.FlushTransferToIndex(idx)
			}
			if ca := getCacheAnalytics(); ca != nil {
				ca.RecordCommit(state.Key, meta, IndexTierS3, originSrc, metaHint)
			}
		}

		if !earlyPrehydrateRelease && commitErr == nil && GlobalPrehydrationManager != nil {
			GlobalPrehydrationManager.OnHydrationCompleted(state)
		}
		if GlobalLogBroker != nil {
			go GlobalLogBroker.BroadcastStateUpdate()
		}

		if GlobalRegistry != nil {
			GlobalRegistry.Lock.Lock()
			if cur, exists := GlobalRegistry.Files[state.Key]; exists && cur == state {
				delete(GlobalRegistry.Files, state.Key)
			}
			GlobalRegistry.Lock.Unlock()
		}
		return
	}

	// Cross-FS NAS staging path (TierDisk + ScratchChunkManager)
	if cm := state.GetChunkManager(); cm != nil {
		recomposeTimeout := 30 * time.Minute
		if GlobalConfig != nil {
			if rt := GlobalConfig.GetS3Config().RecomposeTimeout; rt > 0 {
				recomposeTimeout = rt
			}
		}
		recomposeCtx, cancelRecompose := context.WithTimeout(context.Background(), recomposeTimeout)
		commitErr := cm.WaitAndRecompose(recomposeCtx)
		cancelRecompose()
		cm.Close()
		_ = os.Remove(state.PartPath)

		if commitErr != nil {
			log.Printf("%s NAS staging commit FAILED for %s: %v", logPrefix, state.Key, commitErr)
			cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 30*time.Second)
			_ = cm.Cleanup(cleanupCtx)
			cancelCleanup()
			releaseAccountedCacheBytes(state)
			state.SetUpstreamStatus("Error")
		} else {
			if GlobalRegistry != nil {
				GlobalRegistry.MarkConnectionsAsInCache(state.Key)
			}
			state.SetUpstreamStatus("Completed")
			log.Printf("%s Cached file finalized and committed to NAS cache: %s", logPrefix, state.Key)
		}

		if commitErr == nil && GlobalPrehydrationManager != nil {
			GlobalPrehydrationManager.OnHydrationCompleted(state)
		}
		if GlobalLogBroker != nil {
			go GlobalLogBroker.BroadcastStateUpdate()
		}

		if GlobalRegistry != nil {
			GlobalRegistry.Lock.Lock()
			if cur, exists := GlobalRegistry.Files[state.Key]; exists && cur == state {
				delete(GlobalRegistry.Files, state.Key)
			}
			GlobalRegistry.Lock.Unlock()
		}

		if commitErr == nil {
			recordLocalCommitToIndexAndDemoter(state, meta)
		}
		return
	}

	renameOK := false
	if !FileExists(state.Path) {
		err := moveFileCrossFS(state.PartPath, state.Path)
		if err == nil {
			renameOK = true
			if cf, ferr := os.Open(state.Path); ferr == nil {
				FadviseDontNeed(cf.Fd(), 0, 0)
				_ = cf.Close()
			}

			metaPath := state.Path + ".json"
			if newBytes, merr := json.Marshal(meta); merr == nil {
				_ = writeMetaFileAtomic(metaPath, newBytes)
			}
			if GlobalRegistry != nil {
				GlobalRegistry.MarkConnectionsAsInCache(state.Key)
			}
			state.SetUpstreamStatus("Completed")

			if GlobalRegistry != nil {
				GlobalRegistry.Lock.Lock()
				if cur, exists := GlobalRegistry.Files[state.Key]; exists && cur == state {
					delete(GlobalRegistry.Files, state.Key)
				}
				GlobalRegistry.Lock.Unlock()
			}

			recordLocalCommitToIndexAndDemoter(state, meta)

			if GlobalLogBroker != nil {
				go GlobalLogBroker.BroadcastStateUpdate()
			}
			log.Printf("%s Cached file finalized and committed to disk: %s", logPrefix, state.Key)
		} else {
			log.Printf("%s Commit rename failed (deferring finalization): %v", logPrefix, err)
			if !earlyPrehydrateRelease {
				return
			}
			if GlobalRegistry != nil {
				GlobalRegistry.MarkConnectionsAsInCache(state.Key)
			}
			state.SetUpstreamStatus("Completed")
		}
	} else {
		if cf, ferr := os.Open(state.Path); ferr == nil {
			FadviseDontNeed(cf.Fd(), 0, 0)
			_ = cf.Close()
		}
		if GlobalRegistry != nil {
			GlobalRegistry.MarkConnectionsAsInCache(state.Key)
		}
		state.SetUpstreamStatus("Completed")
		if GlobalRegistry != nil {
			GlobalRegistry.Lock.Lock()
			if cur, exists := GlobalRegistry.Files[state.Key]; exists && cur == state {
				delete(GlobalRegistry.Files, state.Key)
			}
			GlobalRegistry.Lock.Unlock()
		}
		recordLocalCommitToIndexAndDemoter(state, meta)
		if GlobalLogBroker != nil {
			go GlobalLogBroker.BroadcastStateUpdate()
		}
	}

	if (renameOK || earlyPrehydrateRelease || FileExists(state.Path)) && GlobalPrehydrationManager != nil {
		GlobalPrehydrationManager.OnHydrationCompleted(state)
	}
}

func recordLocalCommitToIndexAndDemoter(state *FileCacheState, meta FileMeta) {
	if state == nil {
		return
	}
	state.Lock.Lock()
	originSrc := state.OriginSource
	metaHint := state.MetaHint
	pendingPlays := state.PendingPlaybackCount
	pendingViewers := append([]string(nil), state.PendingViewers...)
	state.PendingPlaybackCount = 0
	state.PendingViewers = nil
	state.Lock.Unlock()
	if idx := getGlobalCacheIndex(); idx != nil {
		idx.RecordCommitWithContext(state.Key, meta, IndexTierDisk, originSrc, metaHint, pendingPlays, pendingViewers)
		state.FlushTransferToIndex(idx)
	}
	if ca := getCacheAnalytics(); ca != nil {
		ca.RecordCommit(state.Key, meta, IndexTierDisk, originSrc, metaHint)
	}
	if demoter := getGlobalHybridDemoter(); demoter != nil {
		demoter.EnqueueEagerBackup(state.Key)
		demoter.TriggerWatermarkDemotion()
	}
}

