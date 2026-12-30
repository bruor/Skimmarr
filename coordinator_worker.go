package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"sync/atomic"
	"time"

	"skimmarr/internal/gaptracker"
)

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
	excludeProfileID := w.initialExcludeProfileID
	excludeProfileIDs := append([]int64(nil), w.initialExcludeProfileIDs...)
	if excludeProfileID > 0 {
		excludeProfileIDs = append(excludeProfileIDs, excludeProfileID)
	}
	addExcludeProfile := func(pid int64) {
		if pid <= 0 {
			return
		}
		excludeProfileID = pid
		for _, existing := range excludeProfileIDs {
			if existing == pid {
				return
			}
		}
		excludeProfileIDs = append(excludeProfileIDs, pid)
	}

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
		atomic.StoreInt32(&w.consecutiveFailures, 0)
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

		if lastPID := atomic.LoadInt64(&w.upstreamProfileID); lastPID > 0 {
			addExcludeProfile(lastPID)
		}
		consecutiveFailures++
		atomic.StoreInt32(&w.consecutiveFailures, int32(consecutiveFailures))

		// Dead-Zone Skip: After 3 consecutive failures at the exact same offset without payload bytes,
		// probe forward to bypass the dead sector and establish post-gap runway!
		app := state.runtimeApp()
		if consecutiveFailures >= 3 && currentOffset < state.TotalSize {
			if state.IsBackgroundPrehydrating() && !CanContinuePrehydrationSlotForApp(app, state.URL) {
				if pm := app.runtimePrehydration(); pm != nil {
					pm.YieldState(state, "Insufficient capacity for prehydration dead-zone probe")
				}
				return true
			}
			log.Printf("[Worker-%d] Worker reached %d consecutive failures at offset %d. Probing forward for dead zone...",
				w.id, consecutiveFailures, currentOffset)
			probeCtx := withExcludeProfileID(ctx, excludeProfileID)
			goodOffset, err := probeNextReadableOffsetWithStateFn(probeCtx, state, currentOffset)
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

				if starvingHere && (goodOffset-currentOffset) <= MaxDeadZoneSkip {
					state.RecordStalledGap(currentOffset, goodOffset)
					if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
						dt.RecordGapPromotedDead(state.URL)
					}
					state.Lock.Lock()
					for _, ch := range state.Clients {
						safeSignal(ch)
					}
					state.Lock.Unlock()
				} else {
					if created := state.RecordQuarantinedGap(currentOffset, goodOffset); created {
						if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
							dt.RecordGapQuarantined(state.URL)
						}
					}
				}

				newTarget := state.TotalSize
				if gs, ge, ok := state.RangeSet.FindNextGap(goodOffset, state.TotalSize); ok && gs == goodOffset && ge > goodOffset {
					newTarget = ge
				}
				if !state.IsBackgroundPrehydrating() {
					if cfg := app.runtimeConfig(); cfg != nil && cfg.GetMaxUpstreamWorkers() <= 1 {
						runway := calcPostGapRunwayEnd(state, goodOffset)
						if runway > goodOffset && runway < newTarget {
							newTarget = runway
						}
					}
				}
				assignGap(goodOffset, newTarget, false)
				return false
			}
		}

		maxRetries := 0
		if cfg := app.runtimeConfig(); cfg != nil {
			maxRetries = cfg.GetMaxUpstreamRetries()
		}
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

	waitForScratchBudget := func(resumeState int32) bool {
		if cm == nil {
			return true
		}
		isHeal := atomic.LoadInt32(&w.isHealingGap) == 1
		if cm.HasScratchBudgetForOffset(currentOffset, isHeal) {
			return true
		}
		atomic.StoreInt32(&w.state, workerStateBudgetWait)
		berr := cm.WaitScratchBudgetForOffset(ctx, currentOffset, isHeal)
		if berr != nil {
			closeConnection()
			if errors.Is(berr, errScratchDeadZoneSaturated) {
				go abandonAndPassBaton(state.runtimeApp().runtimePrehydration(), state, "Scratch budget saturated by unhealable dead-zone chunks")
			}
			return false
		}
		nowNano := time.Now().UnixNano()
		atomic.StoreInt64(&w.lastByteTimeNano, nowNano)
		atomic.StoreInt64(&w.lastPayloadByteNano, nowNano)
		atomic.StoreInt32(&w.state, resumeState)
		return true
	}

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if atomic.LoadInt32(&w.gracefulStop) == 1 {
			log.Printf("[Worker-%d] Graceful stop requested at offset %d. Closing cleanly.", w.id, currentOffset)
			closeConnection()
			return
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
			if !waitForScratchBudget(workerStateConnecting) {
				return
			}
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
			if !otherWorkersActive && !state.IsStatelessDispatcharrProxy() {
				if sessURL := state.GetUpstreamSessionURL(); sessURL != "" {
					reqURL = sessURL
					usingSessionURL = true
				}
				reqCtx = withSessionRedirectObserver(ctx, func(sessURL string, ttl time.Duration) {
					if state.IsStatelessDispatcharrProxy() {
						return
					}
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

			CopySafeHeadersForConfig(state.runtimeApp().runtimeConfig(), initialHeader, req.Header)
			if ua := req.Header.Get("User-Agent"); ua != "" {
				state.Lock.Lock()
				state.UpstreamUserAgent = ua
				state.Lock.Unlock()
			}
			app := state.runtimeApp()
			cfg := app.runtimeConfig()
			workerReadTimeout := 10 * time.Second
			if cfg != nil {
				workerReadTimeout = cfg.GetUpstreamStallTimeout()
				if state.IsBackgroundPrehydrating() {
					workerReadTimeout = cfg.GetPrehydrateStallTimeout()
				}
				if rt := cfg.GetUpstreamReadTimeout(); rt > 0 && rt < workerReadTimeout {
					workerReadTimeout = rt
				}
			}
			const maxStatelessWorkerReadTimeout = 25 * time.Second
			if workerReadTimeout > maxStatelessWorkerReadTimeout {
				workerReadTimeout = maxStatelessWorkerReadTimeout
			}
			applySkimmarrUpstreamHeadersEx(req, state.URL, "worker", workerReadTimeout, excludeProfileIDs)

			atomic.StoreInt32(&w.state, workerStateConnecting)
			state.SetUpstreamStatus("Connecting")

			log.Printf("[Worker-%d] Connecting upstream for offset %d (Range: %s)", w.id, currentOffset, rangeHeader)
			resp, err := app.runtimeHTTPClient().Do(req)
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

			isStateless, respProfileID := parseResponseStatelessHeaders(resp)
			if isStateless {
				state.MarkStatelessDispatcharrProxy()
				usingSessionURL = false
			}
			if respProfileID > 0 {
				atomic.StoreInt64(&w.upstreamProfileID, respProfileID)
			}

			if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
				if usingSessionURL && shouldInvalidateSessionURLStatus(resp.StatusCode) {
					state.ClearUpstreamSessionURL(reqURL)
				}
				if respProfileID > 0 {
					addExcludeProfile(respProfileID)
				}
				hadFailure = true
				_ = resp.Body.Close()
				reqCancel()
				state.Lock.Lock()
				isPrehydrating := state.IsPrehydrating
				isMaterialized := state.DiskMaterialized
				state.Lock.Unlock()
				if isPrehydrating && (resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusForbidden) {
					if pm := app.runtimePrehydration(); pm != nil {
						pm.YieldState(state, fmt.Sprintf("HTTP %d upstream backpressure", resp.StatusCode))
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
					preempted := PreemptLowerPrioritySlotForApp(app, ctx, SlotPriorityLivePrimary, state.Key, fmt.Sprintf("Preempted on live HTTP %d", resp.StatusCode))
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
					view := SnapshotUpstreamCapacityForApp(app, state.URL)
					constrainedProfile := view.Known && view.MaxSlots > 0 && view.MaxSlots <= 2
					if (preempted || (!isMaterialized && constrainedProfile)) && consecutiveFailures < 2 {
						consecutiveFailures++
						atomic.StoreInt32(&w.consecutiveFailures, int32(consecutiveFailures))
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
		if !waitForScratchBudget(workerStateDownloading) {
			return
		}

		// Read streaming chunk from upstream HTTP body
		readStartTime := time.Now()
		app := state.runtimeApp()
		readTimeout := time.Duration(0)
		if cfg := app.runtimeConfig(); cfg != nil {
			readTimeout = cfg.GetUpstreamReadTimeout()
		}
		n, err := readWithIdleTimeout(ctx, activeRespBody, buf, readTimeout, activeReqCancel)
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
						if reg := app.runtimeRegistry(); reg != nil && state.TotalSize > 0 && state.GetTargetTier() == TierDisk {
							reg.PreEvict(state.TotalSize)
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
					atomic.StoreInt32(&w.consecutiveFailures, 0)
					backoff = 2 * time.Second
					excludeProfileID = 0
					excludeProfileIDs = nil
				}

				// Add to RangeSet, reconcile tracked gaps, and wake waiting readers immediately!
				newMediaBytes := state.RangeSet.AddAndCount(currentOffset, currentOffset+int64(len(chunk)))
				if newMediaBytes > 0 {
					atomic.StoreInt64(&state.LastProgressTimeNano, time.Now().UnixNano())
					if state.Gaps != nil && state.Gaps.HasAny() {
						healedEvents := state.Gaps.ReconcileWithRangeSet(state.RangeSet, time.Now())
						for _, ev := range healedEvents {
							if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
								dt.RecordGapHealed(state.URL, ev)
							}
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

				recordDownloadedBytesWithUnique(state, chunkLen, newMediaBytes)

				readElapsed := time.Since(readStartTime).Seconds()
				if readElapsed > 0 {
					instantSpeed := int64(float64(chunkLen) / readElapsed)
					atomic.StoreInt64(&w.speed, instantSpeed)
				}

				// Graceful stop check: finish current 128KB chunk cleanly, then yield to coordinator.
				if atomic.LoadInt32(&w.gracefulStop) == 1 {
					log.Printf("[Worker-%d] Graceful stop honored cleanly at offset %d. Exiting.", w.id, currentOffset)
					closeConnection()
					return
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
	bgPrehydrate := s.IsBackgroundPrehydrating()
	bgPrehydrateHealBlocked := bgPrehydrate && s.IsPrehydrateHealCoolingDown(now)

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

	// Level 2.5: Under high scratch pressure (>= 75%), finish nearly-complete non-gapped partial
	// chunks so they upload and free a full chunk before opening fresh chunks.
	if cm := s.GetChunkManager(); cm != nil && !cm.IsRingBufferMode() && cm.isMultipart && cm.chunkSize > 0 {
		maxInFlight := cm.GetMaxInFlightBytes()
		if maxInFlight > 0 && cm.GetInFlightBytes() >= (maxInFlight*3)/4 {
			cm.mu.RLock()
			uploaded := make([]bool, cm.totalParts)
			for i := 0; i < cm.totalParts; i++ {
				uploaded[i] = cm.uploaded[i]
			}
			cm.mu.RUnlock()
			sequential := cm.target != nil && cm.target.IsSequential()
			var bestS, bestE, bestMissing int64
			bestFound := false
			for i := 0; i < cm.totalParts; i++ {
				if uploaded[i] {
					continue
				}
				cStart, cEnd := cm.chunkBounds(i)
				if cEnd <= floor {
					if sequential {
						break
					}
					continue
				}
				if cStart < floor {
					cStart = floor
				}
				cLen := cEnd - cStart
				if cLen <= 0 {
					if sequential {
						break
					}
					continue
				}
				existing := s.RangeSet.CoveredBytesIn(cStart, cEnd)
				if existing > 0 && existing < cLen {
					if hasGap, _ := gt.InspectRange(cStart, cEnd, deadZoneBudgetExhaustAttempts); !hasGap {
						if gs, ge, ok := s.RangeSet.FindNextGap(cStart, cEnd); ok {
							if claimed, freeS, freeE := isClaimed(gs, ge); !claimed && freeE > freeS {
								missing := cLen - existing
								if !bestFound || missing < bestMissing {
									bestFound = true
									bestMissing = missing
									bestS, bestE = freeS, freeE
								}
							}
						}
					}
				}
				if sequential {
					break
				}
			}
			if bestFound {
				return bestS, bestE, false, true
			}
		}
	}

	findDueQuarantinedGap := func() (int64, int64, bool) {
		if bgPrehydrateHealBlocked || gt == nil || !gt.HasAny() {
			return 0, 0, false
		}
		if gStart, gEnd, ok := gt.NextApproachingQuarantinedGap(readerOffsets, gapProximityHealBytes, now, gapApproachingMinSpacing); ok {
			if gStart < floor {
				gStart = floor
			}
			if gStart < gEnd {
				if gapS, gapE, gapOK := s.RangeSet.FindNextGap(gStart, gEnd); gapOK && !isAnyClaimed(gapS, gapE) {
					return gapS, gapE, true
				}
			}
		}
		if gStart, gEnd, ok := gt.NextDueGapForReaders(now, GapQuarantined, readerOffsets, isAnyClaimed); ok {
			if gStart < floor {
				gStart = floor
			}
			if gStart < gEnd {
				if gapS, gapE, gapOK := s.RangeSet.FindNextGap(gStart, gEnd); gapOK && !isAnyClaimed(gapS, gapE) {
					return gapS, gapE, true
				}
			}
		}
		return 0, 0, false
	}

	findNormalForwardGap := func() (int64, int64, bool) {
		startFrom := fromOffset
		if startFrom < floor {
			startFrom = floor
		}
		if startFrom < s.TotalSize {
			if gs, ge, ok := scanUncooled(startFrom, s.TotalSize); ok {
				return gs, ge, true
			}
		}
		if fromOffset > floor {
			if gs, ge, ok := scanUncooled(floor, fromOffset); ok {
				return gs, ge, true
			}
		}
		return 0, 0, false
	}

	if bgPrehydrate {
		// Clean-first prehydration: finish untouched clean forward spans before retrying quarantined gaps.
		if gs, ge, ok := findNormalForwardGap(); ok {
			return gs, ge, false, true
		}
		if gapS, gapE, ok := findDueQuarantinedGap(); ok {
			return gapS, gapE, true, true
		}
	} else {
		// Level 3: Due or reader-approaching GapQuarantined gap (closest ahead of playback first).
		if gapS, gapE, ok := findDueQuarantinedGap(); ok {
			return gapS, gapE, true, true
		}
		// Level 4: Normal forward uncached gaps from max(fromOffset, floor) to TotalSize, then wrap [floor, fromOffset).
		if gs, ge, ok := findNormalForwardGap(); ok {
			return gs, ge, false, true
		}
	}

	// Level 5: Due GapDeadZeroFill gap (EOF backfill until healed or abandoned).
	if !bgPrehydrateHealBlocked && gt != nil && gt.HasAny() {
		if gStart, gEnd, ok := gt.NextDueGapForReaders(now, GapDeadZeroFill, readerOffsets, isAnyClaimed); ok {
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
