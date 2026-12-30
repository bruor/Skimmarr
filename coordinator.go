package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"skimmarr/internal/gaptracker"
)

const (
	workerStateConnecting  int32 = 0
	workerStateDownloading int32 = 1
	workerStateRetrying    int32 = 2
	workerStateBudgetWait  int32 = 3

	defaultPostGapRunwayBytes int64 = 64 * 1024 * 1024
	readerSafetyRunwayBytes   int64 = 64 * 1024 * 1024
	gapProximityHealBytes     int64 = 32 * 1024 * 1024
	gapApproachingMinSpacing        = 10 * time.Second
	hedgeOriginFailCooldown         = 15 * time.Second
)

var (
	coordinatorSleepMu sync.RWMutex
	coordinatorSleepFn func(time.Duration)

	probeNextReadableOffsetFn          func(ctx context.Context, targetURL string, stallOffset int64, totalSize int64, userAgent string) (int64, error)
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
		32 * 1024 * 1024,
		64 * 1024 * 1024,
		128 * 1024 * 1024,
		256 * 1024 * 1024,
	}
	prehydrateDeadZoneProbeHops = []int64{
		1 * 1024 * 1024,
		4 * 1024 * 1024,
		16 * 1024 * 1024,
		32 * 1024 * 1024,
		64 * 1024 * 1024,
		128 * 1024 * 1024,
		256 * 1024 * 1024,
	}
)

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

	state.runtimeApp().notifyStateUpdate()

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

	app := state.runtimeApp()
	reg := app.runtimeRegistry()
	if reg != nil {
		reg.UnregisterProbeBuffer(key)
	}

	if pm := app.runtimePrehydration(); pm != nil {
		pm.OnCancelled(key)
	}

	app.notifyStateUpdate()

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
		cleaned, _ := cleanupIncompleteState(state, incompleteCleanupOpts{
			Key:                  key,
			PartPath:             partPath,
			MetaPath:             metaPath,
			ChunkManager:         chunkManager,
			AbandonOrigin:        abandonOrigin,
			AbandonMeta:          abandonMeta,
			RecordAbandon:        !alreadyCommitted,
			PurgeIdleSessions:    !alreadyCommitted,
			TriggerTargetCleanup: true,
			RequireRegistryMatch: true,
			LogPrefix:            "[Coord]",
		})
		if cleaned {
			log.Printf("[Coord] Manually cancelled hydration and removed partial cache files: %s", key)
		}
	} else {
		log.Printf("[Coord] Manually cancelled hydration for %s (%d active clients remain)", key, clientsCount)
		if !alreadyCommitted && reg != nil {
			reg.PurgeIdleSessionsForKey(key)
		}
	}

	if reg != nil {
		reg.ClearFailedProbe(key)
	}

	app.notifyStateUpdate()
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
	hadPayloadOnConn         int32 // 1 once current connection wrote >= 1 payload byte, guarded atomically
	isHealingGap             int32 // 1 when worker is specifically attempting to heal a tracked gap, guarded atomically
	isHedgeScout             int32 // 1 when worker was spawned as a speculative hedge scout ahead of a stalled worker
	consecutiveFailures      int32 // mirrored atomic count of consecutive upstream failures without payload bytes
	gracefulStop             int32 // 1 when coordinator asked this worker to wrap up cleanly after current chunk, guarded atomically
	state                    int32 // workerState* guarded atomically
	upstreamProfileID        int64   // Dispatcharr M3U profile ID serving this worker (0=unknown), guarded atomically
	initialExcludeProfileID  int64   // Profile ID to exclude on initial connect after a stall rotation
	initialExcludeProfileIDs []int64 // Profile IDs that failed during initial probe to avoid on initial connect
}

type workerSpawnOpts struct {
	startOffset          int64
	targetEndOverride    int64
	allowPrehydrateMulti bool
	isHealingGap         bool
	isHedgeScout         bool
	excludeProfileID     int64
	excludeProfileIDs    []int64
}

func calcStallBreakoutCooldown(state *FileCacheState, consecutive int) time.Duration {
	stallCooldown := 2 * time.Second
	if cfg := state.runtimeApp().runtimeConfig(); cfg != nil {
		stallCooldown = cfg.GetStallTeardownCooldown()
	}
	multiplier := consecutive
	if multiplier < 1 {
		multiplier = 1
	}
	if multiplier > 4 {
		multiplier = 4
	}
	if state != nil && isDispatcharrVODURL(state.URL) && !state.IsStatelessDispatcharrProxy() {
		if stallCooldown < 15*time.Second {
			stallCooldown = 15 * time.Second
		}
		actualCooldown := stallCooldown * time.Duration(multiplier)
		if actualCooldown > 30*time.Second {
			actualCooldown = 30 * time.Second
		}
		return actualCooldown
	}
	actualCooldown := stallCooldown * time.Duration(multiplier)
	if actualCooldown > 15*time.Second {
		actualCooldown = 15 * time.Second
	}
	return actualCooldown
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

// RequestGracefulStop asks a worker to exit cleanly at the next chunk boundary (if actively
// downloading), or cancels it immediately if it is connecting, retrying, paused, or stalled.
// Returns true on the first transition from active to graceful-stop requested.
func (w *Worker) RequestGracefulStop() bool {
	if w == nil {
		return false
	}
	first := atomic.CompareAndSwapInt32(&w.gracefulStop, 0, 1)
	st := atomic.LoadInt32(&w.state)
	if st != workerStateDownloading || w.stallDuration() >= time.Second {
		if w.cancel != nil {
			w.cancel()
		}
	}
	return first
}

func (w *Worker) stallDuration() time.Duration {
	if w == nil {
		return 0
	}
	if atomic.LoadInt32(&w.state) == workerStateBudgetWait {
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

// StatusString returns the worker's live state: connecting, downloading, retrying, paused, or stalled.
func (w *Worker) StatusString(stallTimeout time.Duration) string {
	if w == nil {
		return "connecting"
	}
	switch atomic.LoadInt32(&w.state) {
	case workerStateBudgetWait:
		return "paused"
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

func waitForSlotBeforeRespawn(state *FileCacheState, prevWorker *Worker, ctx context.Context) {
	if state == nil || prevWorker == nil {
		return
	}
	if view := SnapshotUpstreamCapacityForApp(state.runtimeApp(), state.URL); view.Known && view.MaxSlots > 0 {
		effectiveAvail := view.Available
		if !view.FromDispatcharr {
			effectiveAvail--
		}
		if effectiveAvail <= 0 {
			WaitForWorkerDone(prevWorker, ctx, arbiterPreemptWaitTime)
		}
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

	app := state.runtimeApp()
	cfg := app.runtimeConfig()

	if pipeline == nil {
		bufSize := int64(64 * 1024 * 1024)
		if cfg != nil {
			bufSize = cfg.GetWritebackBufferSize()
		}
		pipeline = NewWritebackPipeline(file, state, bufSize)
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
	probeRunner := newAsyncProbeRunner(parentCtx, state)
	var lastHedgeOriginFailNano atomic.Int64

	defer func() {
		parentCancel()
		probeRunner.Wait()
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

			app.notifyStateUpdate()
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
			pm := app.runtimePrehydration()
			liveHoldActive := !state.LiveHoldUntil.IsZero() && time.Now().Before(state.LiveHoldUntil)
			abandoned := state.UpstreamStatus == "Abandoned"
			canSuspendToYield := !abandoned && tier != TierTmp && state.DiskMaterialized && state.UpstreamStatus != "Cancelled" && pm != nil && (cfg == nil || (cfg.GetEnableEpisodePrehydration() && !cfg.GetEvictYieldedParts()))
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
				cleaned, purgedCount := cleanupIncompleteState(state, incompleteCleanupOpts{
					Key:                  state.Key,
					PartPath:             state.PartPath,
					MetaPath:             state.MetaPath,
					ChunkManager:         cmToClose,
					AbandonOrigin:        abandonOrigin,
					AbandonMeta:          abandonMeta,
					RecordAbandon:        true,
					PurgeIdleSessions:    true,
					TriggerTargetCleanup: true,
					RequireRegistryMatch: true,
					LogPrefix:            "[Coord]",
				})
				if purgedCount > 0 {
					app.notifyStateUpdate()
				}
				if cleaned {
					log.Printf("[Coord] Removed incomplete cache file from registry and disk: %s", state.Key)
				}
			}
		}

		log.Printf("[Coord] Exiting background coordinator for cache: %s", state.Key)
	}()

	removeWorker := func(w *Worker) {
		if atomic.LoadInt32(&w.isHedgeScout) == 1 && atomic.LoadInt32(&w.hadPayloadOnConn) == 0 {
			lastHedgeOriginFailNano.Store(time.Now().UnixNano())
		}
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

		preMaxWorkers := 1
		if cfg != nil {
			preMaxWorkers = cfg.GetPrehydrateMaxWorkers()
		}
		if !opts.allowPrehydrateMulti && isPrehydrating && !hasStarving && len(state.ActiveWorkers) >= preMaxWorkers {
			return
		}

		startOffset := opts.startOffset
		nowNano := time.Now().UnixNano()
		workerIdGen++
		wCtx, wCancel := context.WithCancel(parentCtx)
		w := &Worker{
			id:                      workerIdGen,
			startOffset:             startOffset,
			cancel:                  wCancel,
			done:                    make(chan struct{}),
			currentOffset:           startOffset,
			targetEndOffset:         state.TotalSize,
			spawnTimeNano:           nowNano,
			lastByteTimeNano:        nowNano,
			lastPayloadByteNano:     nowNano,
			state:                    workerStateConnecting,
			initialExcludeProfileID:  opts.excludeProfileID,
			initialExcludeProfileIDs: append([]int64(nil), opts.excludeProfileIDs...),
		}
		if opts.isHealingGap {
			atomic.StoreInt32(&w.isHealingGap, 1)
			if state.Gaps != nil {
				state.Gaps.MarkAttemptStarted(startOffset, time.Now())
			}
		}
		if opts.isHedgeScout {
			atomic.StoreInt32(&w.isHedgeScout, 1)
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

	initialExcludeIDs := state.TakeProbeFailedProfileIDs()
	if initialTargetOffset != -1 {
		if !initialIsPrehydrating {
			PrepareForLiveUpstreamRequestForApp(app, parentCtx, state.URL, state.Key)
		}
		if initialTargetOffset < state.GetRingFloorOffset() {
			state.LowerRingFloorOffset(initialTargetOffset)
		}
		spawnWorkerWithOpts(workerSpawnOpts{
			startOffset:       initialTargetOffset,
			excludeProfileIDs: initialExcludeIDs,
		})
	} else {
		gapStart, gapEnd, isHeal, found := state.findNextUnclaimedGap(0, state.GetRingFloorOffset())
		if found {
			if !initialIsPrehydrating {
				PrepareForLiveUpstreamRequestForApp(app, parentCtx, state.URL, state.Key)
			}
			spawnWorkerWithOpts(workerSpawnOpts{
				startOffset:       gapStart,
				targetEndOverride: gapEnd,
				isHealingGap:      isHeal,
				excludeProfileIDs: initialExcludeIDs,
			})
		}
	}

	consecutiveStallBreakouts := 0
	lastTotalBytesDownloaded := atomic.LoadInt64(&state.TotalBytesDownloaded)
	prehydrateTailChecked := false
	stallReconnectTried := make(map[int64]time.Time)
	hedgedOffsets := make(map[int64]time.Time)
	hedgedGoodOffset := make(map[int64]int64)

	isGoodOffsetAlreadyTargeted := func(stallOffset, goodOffset int64) bool {
		if state.RangeSet.Contains(goodOffset) {
			return true
		}
		state.WorkersLock.Lock()
		defer state.WorkersLock.Unlock()
		for _, aw := range state.ActiveWorkers {
			if aw == nil {
				continue
			}
			if aw.startOffset == goodOffset {
				return true
			}
			wCur := atomic.LoadInt64(&aw.currentOffset)
			wTarget := atomic.LoadInt64(&aw.targetEndOffset)
			if wTarget <= 0 || wTarget > state.TotalSize {
				wTarget = state.TotalSize
			}
			if wCur > stallOffset && wCur <= goodOffset && goodOffset < wTarget {
				return true
			}
		}
		return false
	}

	hasUnconfirmedHedgeScout := func() bool {
		state.WorkersLock.Lock()
		defer state.WorkersLock.Unlock()
		for _, aw := range state.ActiveWorkers {
			if aw != nil && atomic.LoadInt32(&aw.isHedgeScout) == 1 && atomic.LoadInt32(&aw.hadPayloadOnConn) == 0 {
				return true
			}
		}
		return false
	}

	canHedgeDeadZone := func(hasClients, isPrehydrating bool) bool {
		if probeRunner.HasActive() || hasUnconfirmedHedgeScout() {
			return false
		}
		// Gate parallel hedging strictly on stateless Dispatcharr proxy or direct HTTP origins.
		if isDispatcharrVODURL(state.URL) && !state.IsStatelessDispatcharrProxy() {
			return false
		}
		if lastFail := lastHedgeOriginFailNano.Load(); lastFail > 0 && time.Since(time.Unix(0, lastFail)) < hedgeOriginFailCooldown {
			return false
		}
		bgPrehydrate := isPrehydrating && !hasClients
		// Never hedge on 0-client P3 live grace holds.
		if !hasClients && !bgPrehydrate {
			return false
		}
		effMax := cfg.GetMaxUpstreamWorkers()
		if bgPrehydrate {
			effMax = cfg.GetPrehydrateMaxWorkers()
		}
		if effMax < 2 {
			return false
		}
		state.WorkersLock.Lock()
		curActive := len(state.ActiveWorkers)
		state.WorkersLock.Unlock()
		if curActive >= effMax {
			return false
		}
		if bgPrehydrate {
			return CanContinuePrehydrationSlotForApp(app, state.URL)
		}
		return CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, state.URL)
	}

	// Main Coordinator Orchestration Loop
	for {
		currentTotalBytes := atomic.LoadInt64(&state.TotalBytesDownloaded)
		if currentTotalBytes > lastTotalBytesDownloaded {
			consecutiveStallBreakouts = 0
			lastTotalBytesDownloaded = currentTotalBytes
			lastHedgeOriginFailNano.Store(0)
		}
		if len(stallReconnectTried) > 0 || len(hedgedOffsets) > 0 {
			maxTriedAge := 2 * cfg.GetPrehydrateStallTimeout()
			if maxTriedAge < time.Minute {
				maxTriedAge = time.Minute
			}
			nowClean := time.Now()
			for off, triedAt := range stallReconnectTried {
				if state.RangeSet.Contains(off) || nowClean.Sub(triedAt) > maxTriedAge {
					delete(stallReconnectTried, off)
				}
			}
			for off, hedgedAt := range hedgedOffsets {
				if state.RangeSet.Contains(off) || nowClean.Sub(hedgedAt) > maxTriedAge {
					delete(hedgedOffsets, off)
					delete(hedgedGoodOffset, off)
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
					if reg := app.runtimeRegistry(); reg != nil {
						reg.SetKeyTailMetaOffset(state.Key, off)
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

		if activeCount == 0 && !probeRunner.HasActive() {
			if state.IsBackgroundPrehydrating() && !CanContinuePrehydrationSlotForApp(app, state.URL) {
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
						PrepareForLiveUpstreamRequestForApp(app, parentCtx, state.URL, state.Key)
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

		var pendingProbeRes *asyncProbeResult
		select {
		case res := <-probeRunner.ResultCh():
			consumed := probeRunner.Consume(res)
			pendingProbeRes = &consumed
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
		if pendingTail > 0 && (!cfg.GetEnableTailPrefetch() || cfg.GetMaxUpstreamWorkers() <= 1) {
			state.PendingTailPrefetchOffset = -1
			pendingTail = -1
		}
		if pendingTail > 0 && !isPrehydrating {
			state.Lock.Unlock()
			state.WorkersLock.Lock()
			activeWorkerCount := len(state.ActiveWorkers)
			state.WorkersLock.Unlock()

			slotAvailable := activeWorkerCount < cfg.GetMaxUpstreamWorkers() &&
				CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, state.URL)

			state.Lock.Lock()
			if !slotAvailable && state.PendingTailPrefetchOffset == pendingTail {
				state.PendingTailPrefetchOffset = -1
			} else if slotAvailable && state.PendingTailPrefetchOffset == pendingTail && !state.IsPrehydrating && cfg.GetEnableTailPrefetch() && cfg.GetMaxUpstreamWorkers() > 1 {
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

		baseStallTimeout := cfg.GetUpstreamStallTimeout()
		proactiveStallTimeout := cfg.GetProactiveStallTimeout()
		prehydrateStallTimeout := cfg.GetPrehydrateStallTimeout()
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

		spawnPostGapWorker := func(goodOffset int64, excludeProfileID int64) {
			state.Lock.Lock()
			active := state.WriterActive
			isYielding := state.IsYielding
			state.Lock.Unlock()
			if !active || isYielding || parentCtx.Err() != nil {
				return
			}
			// Background prehydrations run clean-first: always stream unclamped G -> EOF
			// so a single worker finishes healthy segments in one pass and heals gaps at EOF.
			if state.IsBackgroundPrehydrating() {
				spawnWorkerWithOpts(workerSpawnOpts{
					startOffset:      goodOffset,
					excludeProfileID: excludeProfileID,
				})
				return
			}
			maxWorkers := cfg.GetMaxUpstreamWorkers()
			state.WorkersLock.Lock()
			curActive := len(state.ActiveWorkers)
			state.WorkersLock.Unlock()
			useMultiScout := maxWorkers >= 2 && curActive < maxWorkers && CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, state.URL)
			if useMultiScout {
				spawnWorkerWithOpts(workerSpawnOpts{
					startOffset:      goodOffset,
					excludeProfileID: excludeProfileID,
				})
			} else {
				runwayEnd := calcPostGapRunwayEnd(state, goodOffset)
				spawnWorkerWithOpts(workerSpawnOpts{
					startOffset:       goodOffset,
					targetEndOverride: runwayEnd,
					excludeProfileID:  excludeProfileID,
				})
			}
		}

		cancelWorkersAtOffset := func(offset int64) {
			state.WorkersLock.Lock()
			var toCancel []*Worker
			for _, aw := range state.ActiveWorkers {
				if aw != nil && atomic.LoadInt64(&aw.currentOffset) == offset && atomic.LoadInt32(&aw.hadPayloadOnConn) == 0 {
					toCancel = append(toCancel, aw)
				}
			}
			for _, sw := range toCancel {
				sw.cancel()
				removeWorkerLocked(sw.id)
			}
			state.WorkersLock.Unlock()
		}

		applyConfirmedDeadZone := func(stallOff, goodOff, excludePID int64, isStarving bool) {
			delete(stallReconnectTried, stallOff)
			delete(hedgedOffsets, stallOff)
			delete(hedgedGoodOffset, stallOff)
			consecutiveStallBreakouts = 0

			promoteDead := false
			if isStarving {
				promoteDead = (goodOff - stallOff) <= MaxDeadZoneSkip
			} else if (goodOff - stallOff) <= MaxDeadZoneSkip {
				state.Lock.Lock()
				for _, sbOff := range state.Starving {
					if sbOff >= stallOff && sbOff < goodOff {
						promoteDead = true
						break
					}
				}
				state.Lock.Unlock()
			}

			if promoteDead {
				log.Printf("[Coord] Live dead zone detected [%d, %d). Authorizing zero-fill and advancing past dead zone to %d.",
					stallOff, goodOff, goodOff)
				state.RecordStalledGap(stallOff, goodOff)
				if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
					dt.RecordGapPromotedDead(state.URL)
				}
			} else {
				if created := state.RecordQuarantinedGap(stallOff, goodOff); created {
					if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
						dt.RecordGapQuarantined(state.URL)
					}
				}
				log.Printf("[Coord] Quarantined gap [%d, %d); advancing past dead zone to %d.", stallOff, goodOff, goodOff)
			}

			state.Lock.Lock()
			if isStarving {
				for clientID, starveOff := range state.Starving {
					if starveOff == stallOff {
						state.StarvingSince[clientID] = time.Now()
					}
				}
			}
			if promoteDead || isStarving {
				for _, ch := range state.Clients {
					safeSignal(ch)
				}
			}
			state.Lock.Unlock()

			// Release any stalled worker still parked at stallOff (e.g. after hedge->starving upgrade).
			cancelWorkersAtOffset(stallOff)

			// Only spawn a post-gap worker if no Scout is already streaming past goodOff.
			if !isGoodOffsetAlreadyTargeted(stallOff, goodOff) {
				spawnPostGapWorker(goodOff, excludePID)
			}
		}

		// Process any completed non-blocking dead-zone probe result before running tick decisions.
		if pendingProbeRes != nil {
			res := *pendingProbeRes
			state.Lock.Lock()
			active := state.WriterActive
			isYielding := state.IsYielding
			state.Lock.Unlock()

			if active && !isYielding && parentCtx.Err() == nil {
				if state.RangeSet.Contains(res.stallOffset) {
					delete(hedgedOffsets, res.stallOffset)
					delete(hedgedGoodOffset, res.stallOffset)
					delete(stallReconnectTried, res.stallOffset)
				} else {
					switch res.kind {
					case probeKindHedge:
						if res.err != nil || res.goodOffset <= res.stallOffset {
							lastHedgeOriginFailNano.Store(time.Now().UnixNano())
							log.Printf("[Coord] Hedged dead-zone probe at %d found no readable offset (%v); suppressing re-hedge for %s",
								res.stallOffset, res.err, hedgeOriginFailCooldown)
						} else {
							hedgedGoodOffset[res.stallOffset] = res.goodOffset
							if !isGoodOffsetAlreadyTargeted(res.stallOffset, res.goodOffset) {
								bgPre := state.IsBackgroundPrehydrating()
								effMax := cfg.GetMaxUpstreamWorkers()
								if bgPre {
									effMax = cfg.GetPrehydrateMaxWorkers()
								}
								state.WorkersLock.Lock()
								curActive := len(state.ActiveWorkers)
								state.WorkersLock.Unlock()
								slotOK := curActive < effMax && !hasUnconfirmedHedgeScout()
								if slotOK {
									if bgPre {
										slotOK = CanContinuePrehydrationSlotForApp(app, state.URL)
									} else {
										slotOK = CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, state.URL)
									}
								}
								if slotOK {
									log.Printf("[Coord] Hedged rapid probe bypassed stall at %d -> spawning Scout at %d (Active: %d/%d)",
										res.stallOffset, res.goodOffset, curActive+1, effMax)
									spawnWorkerWithOpts(workerSpawnOpts{
										startOffset:          res.goodOffset,
										allowPrehydrateMulti: bgPre && effMax >= 2,
										isHedgeScout:         true,
										excludeProfileID:     res.excludeProfileID,
									})
								}
							}
						}

					case probeKindStarving, probeKindBreakout:
						isStarvingKind := res.kind == probeKindStarving
						if res.err == nil && res.goodOffset > res.stallOffset {
							applyConfirmedDeadZone(res.stallOffset, res.goodOffset, res.excludeProfileID, isStarvingKind)
						} else {
							if isStarvingKind {
								state.Lock.Lock()
								for clientID, starveOff := range state.Starving {
									if starveOff == res.stallOffset {
										state.StarvingSince[clientID] = time.Now()
									}
								}
								for _, ch := range state.Clients {
									safeSignal(ch)
								}
								state.Lock.Unlock()
							}
							consecutiveStallBreakouts++
							actualCooldown := calcStallBreakoutCooldown(state, consecutiveStallBreakouts)
							log.Printf("[Coord] Async stall probe failed at %d (%s cooldown, consecutive #%d) for %s",
								res.stallOffset, actualCooldown, consecutiveStallBreakouts, state.Key)
							if !sleepCoordinator(parentCtx, actualCooldown) {
								return
							}
							state.Lock.Lock()
							stillActive := state.WriterActive
							stillYielding := state.IsYielding
							state.Lock.Unlock()
							if stillActive && !stillYielding && parentCtx.Err() == nil && !state.RangeSet.Contains(res.stallOffset) {
								spawnWorkerWithOpts(workerSpawnOpts{
									startOffset:      res.stallOffset,
									excludeProfileID: res.excludeProfileID,
								})
							}
						}
					}
				}
			}
		}

		if len(starvingOffsets) > 0 {
			for _, sb := range starvingOffsets {
				if state.RangeSet.Contains(sb) {
					continue
				}
				if probeRunner.IsProbingOffset(sb) {
					probeRunner.UpgradeKind(sb, probeKindStarving)
					continue
				}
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
								if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
									dt.RecordGapPromotedDead(state.URL)
								}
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
				if state.RangeSet.Contains(sb) {
					state.WorkersLock.Unlock()
					continue
				}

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
								hydrationWait := cfg.GetClientHydrationWait()
								bytesRemaining := sb - wCurrent
								eta := time.Duration((float64(bytesRemaining) / float64(wSpeed)) * float64(time.Second))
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
					if cfg.GetLogVerbose() {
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
					stalledPID := atomic.LoadInt64(&primaryStalled.upstreamProfileID)

					for _, sw := range stalledWorkers {
						sw.cancel()
						removeWorkerLocked(sw.id)
					}
					state.WorkersLock.Unlock()

					if wasHealing && state.Gaps != nil {
						if _, inGap := state.Gaps.Contains(sb); inGap {
							_, _ = state.Gaps.MarkAttemptFailed(sb, now)
							if _, promoted := state.PromoteGapToDead(sb); promoted {
								if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
									dt.RecordGapPromotedDead(state.URL)
								}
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

						waitForSlotBeforeRespawn(state, primaryStalled, parentCtx)

						state.Lock.Lock()
						active := state.WriterActive
						isYielding := state.IsYielding
						state.Lock.Unlock()
						if !active || isYielding || parentCtx.Err() != nil {
							continue
						}
						spawnWorkerWithOpts(workerSpawnOpts{
							startOffset:      sb,
							excludeProfileID: stalledPID,
						})
						if hedgedOffsets[sb].IsZero() && canHedgeDeadZone(hasClients, isPrehydrating) {
							hedgedOffsets[sb] = now
							if probeRunner.Start(sb, stalledPID, probeKindHedge, false) {
								log.Printf("[Coord] Launching parallel hedged probe for starving stall at %d alongside quick reconnect", sb)
							}
						}
						continue
					}

					// Step 2: Quick reconnect at sb also stalled -> reuse hedged goodOffset if already known,
					// upgrade an in-flight probe, or launch an async dead-zone probe.
					if goodOff, hasHedged := hedgedGoodOffset[sb]; hasHedged && goodOff > sb {
						log.Printf("[Coord] Worker %d stalled again at starving offset %d; reusing hedged good offset %d without re-probing",
							primaryStalled.id, sb, goodOff)
						applyConfirmedDeadZone(sb, goodOff, stalledPID, true)
						continue
					}
					if probeRunner.UpgradeKind(sb, probeKindStarving) {
						log.Printf("[Coord] Worker %d stalled again at starving offset %d; upgraded in-flight probe to starving breakout",
							primaryStalled.id, sb)
						continue
					}
					log.Printf("[Coord] Worker %d stalled again at starving offset %d for %s (>= %s threshold). Launching async probe for dead-zone bypass...",
						primaryStalled.id, sb, stallDuration.Round(time.Millisecond), baseStallTimeout)
					if !probeRunner.Start(sb, stalledPID, probeKindStarving, false) {
						// Another offset is currently being probed; fall back to synchronous probe for urgent starvation.
						probeCtx := withExcludeProfileID(parentCtx, stalledPID)
						goodOff, perr := probeNextReadableOffsetWithStateFn(probeCtx, state, sb)
						if perr == nil && goodOff > sb {
							applyConfirmedDeadZone(sb, goodOff, stalledPID, true)
						} else {
							consecutiveStallBreakouts++
							actualCooldown := calcStallBreakoutCooldown(state, consecutiveStallBreakouts)
							if !sleepCoordinator(parentCtx, actualCooldown) {
								return
							}
							state.Lock.Lock()
							active := state.WriterActive
							isYielding := state.IsYielding
							state.Lock.Unlock()
							if active && !isYielding && parentCtx.Err() == nil && !state.RangeSet.Contains(sb) {
								spawnWorkerWithOpts(workerSpawnOpts{
									startOffset:      sb,
									excludeProfileID: stalledPID,
								})
							}
						}
					}
					continue
				}

				// Case 3: No worker covers sb (player seek or uncovered gap)
				if state.RangeSet.Contains(sb) {
					state.WorkersLock.Unlock()
					continue
				}
				activeCount = len(state.ActiveWorkers)
				maxWorkers := cfg.GetMaxUpstreamWorkers()
				if activeCount < maxWorkers {
					state.WorkersLock.Unlock()
					canSpawn := activeCount == 0
					if !canSpawn {
						canSpawn = CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, state.URL)
					} else {
						state.Lock.Lock()
						coordIsPrehydrating := state.IsPrehydrating
						state.Lock.Unlock()
						if !coordIsPrehydrating {
							PrepareForLiveUpstreamRequestForApp(app, parentCtx, state.URL, state.Key)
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
					minTime := cfg.GetSchedulerMinTime()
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

					waitForSlotBeforeRespawn(state, workerToPreempt, parentCtx)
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
		type hedgeCandidateInfo struct {
			offset           int64
			excludeProfileID int64
			workerID         int
			reason           string
		}
		var proactiveStalled []stalledWorkerAction
		var earlyHedge *hedgeCandidateInfo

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
			wOff := atomic.LoadInt64(&w.currentOffset)
			if dur >= threshold {
				proactiveStalled = append(proactiveStalled, stalledWorkerAction{
					worker:    w,
					offset:    wOff,
					duration:  dur,
					threshold: threshold,
					isHealing: isHealing,
				})
				continue
			}
			// Early hedge trigger (multi-worker stateless/direct HTTP): detect 1x stall or >=2 fast retries
			// before waiting for the full 2x/3x proactive teardown threshold.
			if !isHealing && earlyHedge == nil && !state.RangeSet.Contains(wOff) && hedgedOffsets[wOff].IsZero() {
				if baseStallTimeout > 0 && dur >= baseStallTimeout {
					earlyHedge = &hedgeCandidateInfo{
						offset:           wOff,
						excludeProfileID: atomic.LoadInt64(&w.upstreamProfileID),
						workerID:         w.id,
						reason:           fmt.Sprintf("stall %s >= %s", dur.Round(time.Millisecond), baseStallTimeout),
					}
				} else if atomic.LoadInt32(&w.state) == workerStateRetrying && atomic.LoadInt32(&w.consecutiveFailures) >= 2 {
					earlyHedge = &hedgeCandidateInfo{
						offset:           wOff,
						excludeProfileID: atomic.LoadInt64(&w.upstreamProfileID),
						workerID:         w.id,
						reason:           fmt.Sprintf("retrying (%d consecutive failures)", atomic.LoadInt32(&w.consecutiveFailures)),
					}
				}
			}
		}
		for _, act := range proactiveStalled {
			act.worker.cancel()
			removeWorkerLocked(act.worker.id)
		}
		state.WorkersLock.Unlock()

		if earlyHedge != nil && canHedgeDeadZone(hasClients, isPrehydrating) {
			hedgedOffsets[earlyHedge.offset] = time.Now()
			bgPre := isPrehydrating && !hasClients
			if probeRunner.Start(earlyHedge.offset, earlyHedge.excludeProfileID, probeKindHedge, bgPre) {
				log.Printf("[Coord] Early hedge triggered on worker %d at offset %d (%s); launching non-blocking forward probe",
					earlyHedge.workerID, earlyHedge.offset, earlyHedge.reason)
			}
		}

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
			stalledPID := atomic.LoadInt64(&act.worker.upstreamProfileID)

			// If a live reader is approaching an earlier quarantined gap (< 32MB) while this worker
			// stalled further downstream, abandon retrying/probing S and let the proactive healing
			// pass below recall this slot to heal the approaching gap immediately.
			if !state.IsBackgroundPrehydrating() && state.Gaps != nil && state.Gaps.HasAny() {
				if _, _, rOffs, hasR := state.GetReaderOffsetBounds(); hasR {
					if gS, gE, approaching := state.Gaps.NextApproachingQuarantinedGap(rOffs, gapProximityHealBytes, time.Now(), gapApproachingMinSpacing); approaching && gE < S {
						log.Printf("[Coord] Downstream worker %d stalled at %d while reader approaches earlier gap [%d, %d); recalling slot to heal approaching gap",
							act.worker.id, S, gS, gE)
						continue
					}
				}
			}

			if _, alreadyTried := stallReconnectTried[S]; !alreadyTried {
				stallReconnectTried[S] = time.Now()
				log.Printf("[Coord] Proactive stall detected on worker %d at offset %d (%s >= %s). Quick reconnect...",
					act.worker.id, S, act.duration.Round(time.Millisecond), act.threshold)

				if act.threshold >= proactiveStallTimeout {
					pause := cfg.GetStallTeardownCooldown()
					if pause > 2*time.Second {
						pause = 2 * time.Second
					}
					if !sleepCoordinator(parentCtx, pause) {
						return
					}
				}

				waitForSlotBeforeRespawn(state, act.worker, parentCtx)

				state.Lock.Lock()
				active := state.WriterActive
				isYielding := state.IsYielding
				state.Lock.Unlock()
				if active && !isYielding && parentCtx.Err() == nil {
					spawnWorkerWithOpts(workerSpawnOpts{
						startOffset:      S,
						excludeProfileID: stalledPID,
					})
					if hedgedOffsets[S].IsZero() && canHedgeDeadZone(hasClients, isPrehydrating) {
						hedgedOffsets[S] = time.Now()
						bgPre := isPrehydrating && !hasClients
						if probeRunner.Start(S, stalledPID, probeKindHedge, bgPre) {
							log.Printf("[Coord] Launching parallel hedged probe for stall at %d alongside quick reconnect", S)
						}
					}
				}
				continue
			}

			// Confirmed repeated stall at S: reuse already-hedged goodOffset if available (releasing stalled worker),
			// upgrade an in-flight hedge probe, or launch a non-blocking breakout probe.
			if goodOff, hasHedged := hedgedGoodOffset[S]; hasHedged && goodOff > S {
				log.Printf("[Coord] Worker %d stalled again at offset %d; quarantining [%d, %d) using hedged probe result and releasing worker",
					act.worker.id, S, S, goodOff)
				applyConfirmedDeadZone(S, goodOff, stalledPID, false)
				continue
			}
			if probeRunner.UpgradeKind(S, probeKindBreakout) {
				log.Printf("[Coord] Worker %d stalled again at offset %d; upgraded in-flight probe to breakout",
					act.worker.id, S)
				continue
			}

			log.Printf("[Coord] Worker %d stalled again at offset %d (%s >= %s). Launching async probe for quarantine bypass...",
				act.worker.id, S, act.duration.Round(time.Millisecond), act.threshold)

			if state.IsBackgroundPrehydrating() && !CanContinuePrehydrationSlotForApp(app, state.URL) {
				if pm := app.runtimePrehydration(); pm != nil {
					pm.YieldState(state, "Insufficient capacity for prehydration dead-zone probe")
				}
				return
			}
			if !probeRunner.Start(S, stalledPID, probeKindBreakout, state.IsBackgroundPrehydrating()) {
				// Another offset probe is already running; respawn once the current probe completes.
				log.Printf("[Coord] Deferring breakout probe at %d while another probe is already active", S)
			}
		}

		// Proactive gap healing & single-worker graceful recall when no starving seek is pending.
		if len(starvingOffsets) == 0 && state.Gaps != nil && state.Gaps.HasAny() && !state.RangeSet.IsComplete(state.TotalSize) {
			nowHeal := time.Now()
			bgPrehydrate := state.IsBackgroundPrehydrating()
			if !bgPrehydrate || (!state.IsPrehydrateHealCoolingDown(nowHeal) && CanContinuePrehydrationSlotForApp(app, state.URL)) {
				_, _, readerOffsets, _ := state.GetReaderOffsetBounds()

				state.WorkersLock.Lock()
				type wfSpan struct{ s, e int64 }
				var inFlightSpans []wfSpan
				activeCnt := len(state.ActiveWorkers)
				var soleWorker *Worker
				allBudgetWaiting := activeCnt > 0
				var pausedWorkers []*Worker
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
					if atomic.LoadInt32(&aw.state) != workerStateBudgetWait {
						allBudgetWaiting = false
					} else {
						pausedWorkers = append(pausedWorkers, aw)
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

				// Sequential NAS safety valve: if all active workers are paused in scratch budget wait
				// behind an earlier quarantined gap, release a paused worker to heal that blocking chunk.
				seqBudgetBlocked := false
				if allBudgetWaiting {
					if cm := state.GetChunkManager(); cm != nil && cm.target != nil && cm.target.IsSequential() {
						seqBudgetBlocked = true
					}
				}

				gStart, gEnd, isApproaching := state.Gaps.NextApproachingQuarantinedGap(readerOffsets, gapProximityHealBytes, nowHeal, gapApproachingMinSpacing)
				foundHeal := isApproaching
				isQuarantinedTarget := isApproaching
				if foundHeal && isSpanClaimed(gStart, gEnd) {
					foundHeal = false
					isApproaching = false
					isQuarantinedTarget = false
				}
				if !foundHeal {
					gStart, gEnd, foundHeal = state.Gaps.NextDueGapForReaders(nowHeal, GapQuarantined, readerOffsets, isSpanClaimed)
					isQuarantinedTarget = foundHeal
				}
				maxWorkers := cfg.GetMaxUpstreamWorkers()
				if bgPrehydrate {
					maxWorkers = cfg.GetPrehydrateMaxWorkers()
				}
				if !foundHeal && activeCnt < maxWorkers {
					gStart, gEnd, foundHeal = state.Gaps.NextDueGapForReaders(nowHeal, GapDeadZeroFill, readerOffsets, isSpanClaimed)
				}

				if foundHeal {
					floor := state.GetRingFloorOffset()
					if gStart < floor {
						gStart = floor
					}
					if gEnd > gStart {
						gapS, gapE, ok := state.RangeSet.FindNextGap(gStart, gEnd)
						if ok && !isSpanClaimed(gapS, gapE) {
							if seqBudgetBlocked && len(pausedWorkers) > 0 {
								for _, pw := range pausedWorkers {
									if atomic.LoadInt64(&pw.currentOffset) > gapE {
										if pw.RequestGracefulStop() {
											log.Printf("[Coord] Releasing budget-paused worker %d to heal blocking sequential-NAS gap [%d, %d)",
												pw.id, gapS, gapE)
										}
										break
									}
								}
							} else if bgPrehydrate {
								// Clean-first prehydration: only spawn a single rotating cleanup worker once
								// no forward worker is running and no untouched clean forward range remains.
								if activeCnt == 0 && CanContinuePrehydrationSlotForApp(app, state.URL) {
									if nextS, nextE, nextIsHeal, nextFound := state.findNextUnclaimedGap(0, state.GetRingFloorOffset()); nextFound && nextIsHeal {
										log.Printf("[Coord] Spawning prehydrate cleanup worker for [%d, %d)", nextS, nextE)
										spawnWorkerWithOpts(workerSpawnOpts{
											startOffset:       nextS,
											targetEndOverride: nextE,
											isHealingGap:      true,
										})
									}
								}
							} else {
								canSpawnHeal := activeCnt < maxWorkers && (activeCnt == 0 || CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, state.URL))
								if canSpawnHeal {
									if activeCnt == 0 && !isPrehydrating {
										PrepareForLiveUpstreamRequestForApp(app, parentCtx, state.URL, state.Key)
									}
									log.Printf("[Coord] Spawning gap-healing worker for [%d, %d) (Active: %d/%d)", gapS, gapE, activeCnt+1, maxWorkers)
									spawnWorkerWithOpts(workerSpawnOpts{
										startOffset:       gapS,
										targetEndOverride: gapE,
										isHealingGap:      true,
									})
								} else if isQuarantinedTarget && soleWorker != nil && atomic.LoadInt32(&soleWorker.isHealingGap) == 0 {
									wCur := atomic.LoadInt64(&soleWorker.currentOffset)
									wState := atomic.LoadInt32(&soleWorker.state)
									soleUnhealthy := wState == workerStateRetrying || wState == workerStateBudgetWait ||
										(baseStallTimeout > 0 && soleWorker.stallDuration() >= baseStallTimeout)
									hasSafeRunway := !hasClients || !hasUnfinishedReader ||
										minReadAhead >= readerSafetyRunwayBytes ||
										state.RangeSet.AvailableFrom(gapE) >= readerSafetyRunwayBytes ||
										(isApproaching && (soleUnhealthy || state.RangeSet.AvailableFrom(gapE) >= 16*1024*1024))
									if wCur > gapE && hasSafeRunway {
										if soleWorker.RequestGracefulStop() {
											log.Printf("[Coord] Requesting graceful stop on forward worker %d at %d to circle back for gap [%d, %d) (approaching=%v, unhealthy=%v)",
												soleWorker.id, wCur, gapS, gapE, isApproaching, soleUnhealthy)
										}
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
		if manualRequested && !hasActivePlayerSkip(state) && !state.RangeSet.IsComplete(state.TotalSize) {
			maxWorkers := cfg.GetMaxUpstreamWorkers()
			if maxWorkers > 1 {
				state.WorkersLock.Lock()
				curWorkers := len(state.ActiveWorkers)
				state.WorkersLock.Unlock()
				if curWorkers < maxWorkers && CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, state.URL) {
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

func liveEdgeProximityWindow(totalSize int64) int64 {
	const defaultWindow int64 = 512 * 1024
	if totalSize > 0 && totalSize/4 < defaultWindow {
		if w := totalSize / 4; w > 0 {
			return w
		}
		return 1
	}
	return defaultWindow
}

// hasActivePlayerSkip reports whether any uncovered, non-dead starving offset lacks an active
// worker at its leading edge (distinguishing genuine distant seeks from live-edge waits).
// Must be called WITHOUT holding state.WorkersLock or state.Lock.
func hasActivePlayerSkip(state *FileCacheState) bool {
	if state == nil || state.RangeSet == nil {
		return false
	}

	state.WorkersLock.Lock()
	workerCursors := make([]int64, 0, len(state.ActiveWorkers))
	for _, w := range state.ActiveWorkers {
		if w != nil {
			workerCursors = append(workerCursors, atomic.LoadInt64(&w.currentOffset))
		}
	}
	state.WorkersLock.Unlock()

	state.Lock.Lock()
	totalSize := state.TotalSize
	gt := state.Gaps
	var uncovered []int64
	for _, sb := range state.Starving {
		if state.RangeSet.Contains(sb) {
			continue
		}
		if gt != nil {
			if tg, inGap := gt.Contains(sb); inGap && tg.Status == GapDeadZeroFill {
				continue
			}
		}
		uncovered = append(uncovered, sb)
	}
	state.Lock.Unlock()

	if len(uncovered) == 0 {
		return false
	}

	window := liveEdgeProximityWindow(totalSize)
	for _, sb := range uncovered {
		covered := false
		for _, wCur := range workerCursors {
			if wCur <= sb && sb-wCur <= window {
				covered = true
				break
			}
		}
		if !covered {
			return true
		}
	}
	return false
}

// evaluateAddWorkerEligibility checks whether a manual +Worker request is allowed and
// returns a user-facing block reason plus the target midpoint when allowed.
// Must be called WITHOUT holding state.WorkersLock or state.Lock.
func evaluateAddWorkerEligibility(state *FileCacheState) (canAdd bool, reason string, midpoint int64) {
	if state == nil {
		return false, "Hydration not active", 0
	}
	maxWorkers := 2
	if cfg := state.runtimeApp().runtimeConfig(); cfg != nil {
		maxWorkers = cfg.GetMaxUpstreamWorkers()
	}
	if maxWorkers <= 1 {
		return false, "MAX_UPSTREAM_WORKERS must be > 1 to add an additional worker", 0
	}

	state.WorkersLock.Lock()
	activeWorkers := len(state.ActiveWorkers)
	state.WorkersLock.Unlock()

	state.Lock.Lock()
	writerActive := state.WriterActive
	isCommitting := state.IsCommitting
	isYielding := state.IsYielding
	isProbe := state.IsProbe
	isComplete := state.RangeSet != nil && state.RangeSet.IsComplete(state.TotalSize)
	fileURL := state.URL
	state.Lock.Unlock()

	if !writerActive || isCommitting || isYielding || isProbe || isComplete {
		return false, "Hydration is not in an active downloadable state", 0
	}
	if hasActivePlayerSkip(state) {
		return false, "Cannot manually add worker while a player skip event is active", 0
	}
	if activeWorkers >= maxWorkers {
		return false, fmt.Sprintf("Maximum upstream workers already active (%d/%d)", activeWorkers, maxWorkers), 0
	}
	if !CanAcquireUpstreamSlotForApp(state.runtimeApp(), SlotPriorityBoost, fileURL) {
		return false, "No spare upstream provider slot available for an additional worker", 0
	}
	mid, _, _, ok := findLargestGapMidpoint(state)
	if !ok {
		return false, "No remaining gap large enough for an additional worker", 0
	}
	return true, "", mid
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

func safeSignal(ch chan struct{}) {
	defer func() {
		_ = recover()
	}()
	select {
	case ch <- struct{}{}:
	default:
	}
}
