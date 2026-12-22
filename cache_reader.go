package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const cacheReaderTransferSyncBytes int64 = 1 * 1024 * 1024

var globalClientIDSeq uint64

type CacheReader struct {
	state             *FileCacheState
	offset            int64
	clientID          string
	ctx               context.Context
	file              *os.File
	fileFromPart      bool
	fileMu            sync.Mutex
	lastEvictedOffset int64
	s3Reader   StorageReadSeeker
	s3ReaderMu sync.Mutex

	s3ChunkBuf         *s3SlidingBuffer
	chunkBufMu         sync.Mutex
	s3MonolithicActive atomic.Bool

	clientIP         string
	userAgent        string
	username         string
	totalBytesRead   int64
	maxReadOffset    int64
	chainTouchedOnce sync.Once
	graduatedOnce    sync.Once
	graduated        atomic.Bool
}

func NewCacheReader(ctx context.Context, state *FileCacheState, req *http.Request) *CacheReader {
	var startOffset int64
	if req != nil {
		startOffset = parseRangeStart(req.Header.Get("Range"))
	}

	state.Lock.Lock()

	// Generate a unique client ID using atomic counter
	clientID := fmt.Sprintf("client-%d", atomic.AddUint64(&globalClientIDSeq, 1))
	state.Clients[clientID] = make(chan struct{}, 1)
	if state.ClientOffsets == nil {
		state.ClientOffsets = make(map[string]int64)
	}
	state.ClientOffsets[clientID] = startOffset

	var remoteAddr, userAgent, username string
	if req != nil {
		remoteAddr = getClientAddr(req)
		userAgent = req.Header.Get("User-Agent")
		username = req.URL.Query().Get("user")
		if username == "" {
			username = req.URL.Query().Get("username")
		}
	}
	if userAgent == "" {
		userAgent = "Unknown"
	}
	if remoteAddr == "" {
		remoteAddr = "Internal"
	}

	var hadLiveHold bool
	var liveHoldGap time.Duration
	if !state.LiveHoldUntil.IsZero() && !state.IsPrehydrating && !state.IsYielding {
		hadLiveHold = true
		if !state.LiveHoldStartedAt.IsZero() {
			liveHoldGap = time.Since(state.LiveHoldStartedAt)
		}
		state.LiveHoldUntil = time.Time{}
		state.LiveHoldStartedAt = time.Time{}
	}

	isCompleted := state.RangeSet.IsComplete(state.TotalSize)
	pendingProbe := !isCompleted && !state.DiskMaterialized

	// Copy necessary state fields and release state.Lock before invoking GlobalRegistry.RegisterConnection
	// to avoid a deadlock due to lock inversion with GlobalRegistry.Lock.
	totalSize := state.TotalSize
	key := state.Key
	url := state.URL
	tailMetaOffset := state.GetTailMetaOffset()
	state.Lock.Unlock()

	if hadLiveHold {
		getGraceTelemetry().RecordLiveHydrationReconnect(liveHoldGap)
	}

	cacheSource := ""
	if isCompleted {
		if state.GetTargetTier() == TierS3 {
			cacheSource = string(TierS3)
		} else {
			cacheSource = string(TierDisk)
		}
	}

	conn := &ClientConnection{
		ID:             clientID,
		Key:            key,
		URL:            url,
		RemoteAddr:     remoteAddr,
		UserAgent:      userAgent,
		Username:       username,
		Offset:         startOffset,
		StartOffset:    startOffset,
		TotalSize:      totalSize,
		StartTime:      time.Now().Unix(),
		InCache:        isCompleted,
		CacheSource:    cacheSource,
		StarvingOffset: -1,
		PendingProbe:   pendingProbe,
		TailMetaOffset: tailMetaOffset,
	}
	GlobalRegistry.RegisterConnection(clientID, conn)

	r := &CacheReader{
		state:             state,
		clientID:          clientID,
		ctx:               ctx,
		lastEvictedOffset: startOffset,
		clientIP:          remoteAddr,
		userAgent:         userAgent,
		username:          username,
	}

	if !isCompleted && !state.IsDiskMaterialized() && GlobalRegistry != nil {
		GlobalRegistry.RecordProbeActivity()
	}

	log.Printf("[Reader] Registered client %s (%s, UA: %s) for media %s", clientID, remoteAddr, userAgent, key)
	return r
}

func (r *CacheReader) getFile() (*os.File, error) {
	f, _, err := r.getFileWithOrigin()
	return f, err
}

func finalCachePathExists(path string) bool {
	return path != "" && IsNASHealthy() && FileExists(path)
}

func (r *CacheReader) getFileWithOrigin() (*os.File, bool, error) {
	r.fileMu.Lock()
	defer r.fileMu.Unlock()

	tier := r.state.GetTargetTier()
	canUseFinal := tier == TierDisk && finalCachePathExists(r.state.Path)
	if r.file != nil {
		if r.fileFromPart && canUseFinal {
			if f, err := os.Open(r.state.Path); err == nil {
				_ = r.file.Close()
				r.file = f
				r.fileFromPart = false
				return r.file, false, nil
			}
		}
		return r.file, r.fileFromPart, nil
	}

	if canUseFinal {
		if f, err := os.Open(r.state.Path); err == nil {
			r.file = f
			r.fileFromPart = false
			return r.file, false, nil
		}
	}

	if !r.state.IsDiskMaterialized() && !canUseFinal {
		_ = r.state.MaterializeDiskFile()
	}

	f, err := os.Open(r.state.PartPath)
	if err == nil {
		r.file = f
		r.fileFromPart = true
		return r.file, true, nil
	}

	if tier == TierDisk && r.state.Path != "" && IsNASHealthy() {
		f, err = os.Open(r.state.Path)
		if err == nil {
			r.file = f
			r.fileFromPart = false
			return r.file, false, nil
		}
	}
	return nil, false, err
}

func (r *CacheReader) clientReadContext(off int64) context.Context {
	if off < 0 {
		off = 0
	}
	return WithS3ReadClientInfo(r.ctx, S3ReadClientInfo{
		ClientIP:   r.clientIP,
		UserAgent:  r.userAgent,
		Username:   r.username,
		RangeStart: off,
	})
}

func (r *CacheReader) getOrInitS3ChunkBuf(cm *ScratchChunkManager, startOff int64) *s3SlidingBuffer {
	r.chunkBufMu.Lock()
	defer r.chunkBufMu.Unlock()
	if r.s3ChunkBuf != nil {
		return r.s3ChunkBuf
	}
	if cm == nil || r.state == nil {
		return nil
	}
	chunkSize := cm.ChunkSize()
	if chunkSize <= 0 {
		return nil
	}
	r.state.Lock.Lock()
	totalSize := r.state.TotalSize
	key := r.state.Key
	r.state.Lock.Unlock()

	var mgr *s3ReadBufferManager
	if s3b := extractS3Backend(GlobalStorage); s3b != nil {
		mgr = s3b.readBuffers
	}
	opener := func(opCtx context.Context, off, length int64) (io.ReadCloser, error) {
		cIdx := int(off / chunkSize)
		if !cm.IsChunkUploaded(cIdx) {
			return nil, errS3SpanUnavailable
		}
		offInChunk := off - int64(cIdx)*chunkSize
		return openS3ChunkRangeRaw(opCtx, GlobalStorage, key, cIdx, offInChunk, length)
	}
	cb := mgr.Acquire(r.ctx, key, totalSize, chunkSize, S3ReadClientInfo{
		ClientIP:   r.clientIP,
		UserAgent:  r.userAgent,
		Username:   r.username,
		RangeStart: startOff,
	}, opener)
	r.s3ChunkBuf = cb
	return cb
}

func (r *CacheReader) getS3Reader() (StorageReadSeeker, error) {
	r.s3ReaderMu.Lock()
	defer r.s3ReaderMu.Unlock()
	if r.s3Reader != nil {
		return r.s3Reader, nil
	}
	if GlobalStorage == nil {
		return nil, errors.New("storage backend not initialized")
	}
	var curOff int64
	if r.state != nil {
		r.state.Lock.Lock()
		if r.state.ClientOffsets != nil {
			curOff = r.state.ClientOffsets[r.clientID]
		}
		r.state.Lock.Unlock()
	}
	readCtx := r.clientReadContext(curOff)
	var s3r StorageReadSeeker
	var err error
	if omb, ok := GlobalStorage.(OpenWithMetaBackend); ok && r.state != nil && r.state.TotalSize > 0 {
		s3r, err = omb.OpenWithMeta(readCtx, r.state.Key, &FileMeta{TotalSize: r.state.TotalSize}, TierS3)
	} else {
		s3r, err = GlobalStorage.Open(readCtx, r.state.Key)
	}
	if err != nil {
		return nil, err
	}
	r.s3Reader = s3r
	return r.s3Reader, nil
}

func (r *CacheReader) discardS3ChunkBuf() {
	r.chunkBufMu.Lock()
	cb := r.s3ChunkBuf
	r.s3ChunkBuf = nil
	r.chunkBufMu.Unlock()
	if cb != nil {
		cb.manager.Discard(cb)
	}
}

func (r *CacheReader) closeS3Reader() {
	r.s3ReaderMu.Lock()
	s3r := r.s3Reader
	r.s3Reader = nil
	r.s3ReaderMu.Unlock()
	if s3r != nil {
		_ = s3r.Close()
	}
}

func (r *CacheReader) activateMonolithicS3() {
	r.s3MonolithicActive.Store(true)
	r.discardS3ChunkBuf()
}

func (r *CacheReader) recordRead(off int64, n int) {
	if n <= 0 {
		return
	}
	atomic.AddInt64(&r.totalBytesRead, int64(n))
	newEnd := off + int64(n)
	for {
		oldMax := atomic.LoadInt64(&r.maxReadOffset)
		if newEnd <= oldMax || atomic.CompareAndSwapInt64(&r.maxReadOffset, oldMax, newEnd) {
			break
		}
	}

	minThreshold := int64(5 * 1024 * 1024)
	if GlobalConfig != nil {
		minThreshold = GlobalConfig.GetMinReadThresholdBytes()
	}

	totalRead := atomic.LoadInt64(&r.totalBytesRead)
	isTailSeek := r.state != nil && isInTailZone(off, r.state.TotalSize, r.state.GetTailMetaOffset())
	isWholeFile := r.state != nil && r.state.TotalSize > 0 && totalRead >= r.state.TotalSize
	if totalRead >= minThreshold || (off >= minThreshold && !isTailSeek) || isWholeFile {
		r.graduatedOnce.Do(func() {
			r.graduated.Store(true)
			if GlobalRegistry != nil {
				GlobalRegistry.MarkConnectionGraduated(r.clientID)
			}
		})
		if r.state != nil && !r.state.IsDiskMaterialized() && !r.state.RangeSet.IsComplete(r.state.TotalSize) {
			cm := r.state.GetChunkManager()
			if cm == nil || !cm.IsRecomposed() {
				if GlobalRegistry != nil && r.state.TotalSize > 0 && r.state.GetTargetTier() == TierDisk {
					GlobalRegistry.PreEvict(r.state.TotalSize)
				}
				_ = r.state.MaterializeDiskFile()
			}
		}
		if r.state != nil {
			r.state.PromoteToLivePlayback(false)
			r.chainTouchedOnce.Do(func() {
				r.state.Lock.Lock()
				fileURL := r.state.URL
				next := append([]string(nil), r.state.NextURLs...)
				r.state.Lock.Unlock()
				if idx := getGlobalCacheIndex(); idx != nil && len(next) > 0 {
					idx.TouchChain(next)
				}
				if GlobalPrehydrationManager != nil {
					GlobalPrehydrationManager.OnPlayerPlayback(fileURL, next)
				}
			})
		}
	} else if r.state != nil && !r.state.IsDiskMaterialized() && GlobalRegistry != nil {
		GlobalRegistry.RecordProbeActivity()
	}
}

func (r *CacheReader) Close() error {
	r.fileMu.Lock()
	if r.file != nil {
		FadviseDontNeed(r.file.Fd(), 0, 0)
		_ = r.file.Close()
		r.file = nil
		r.fileFromPart = false
	}
	r.fileMu.Unlock()

	r.s3ReaderMu.Lock()
	if r.s3Reader != nil {
		_ = r.s3Reader.Close()
		r.s3Reader = nil
	}
	r.s3ReaderMu.Unlock()

	r.chunkBufMu.Lock()
	cb := r.s3ChunkBuf
	r.s3ChunkBuf = nil
	r.chunkBufMu.Unlock()
	if cb != nil {
		cb.manager.Release(cb)
	}

	r.state.Lock.Lock()

	// Clean up client channels
	if ch, ok := r.state.Clients[r.clientID]; ok {
		close(ch)
		delete(r.state.Clients, r.clientID)
	}
	delete(r.state.Starving, r.clientID)
	delete(r.state.StarvingSince, r.clientID)
	if r.state.ClientOffsets != nil {
		delete(r.state.ClientOffsets, r.clientID)
	}

	log.Printf("[Reader] Unregistered client %s from media %s", r.clientID, r.state.Key)

	isCompleted := r.state.RangeSet.IsComplete(r.state.TotalSize)
	remainingClients := len(r.state.Clients)

	minThreshold := int64(5 * 1024 * 1024)
	if GlobalConfig != nil {
		minThreshold = GlobalConfig.GetMinReadThresholdBytes()
	}
	totalRead := atomic.LoadInt64(&r.totalBytesRead)
	isCancelled := r.state.UpstreamStatus == "Cancelled"
	isPrehydrating := r.state.IsPrehydrating || r.state.IsYielding
	isDiskMat := r.state.DiskMaterialized || FileExists(r.state.PartPath)
	isProbe := !isCompleted && !isDiskMat && !r.graduated.Load() && totalRead < minThreshold && !isCancelled

	tier := r.state.targetTierLocked()
	cm := r.state.ChunkManager
	liveHoldActive := !r.state.LiveHoldUntil.IsZero() && time.Now().Before(r.state.LiveHoldUntil)
	preserveGappedGrace := r.state.Gaps != nil && r.state.Gaps.HasAny() && HasHealthyPersistentTier(GlobalConfig, GlobalStorage) && GlobalConfig != nil && GlobalConfig.GetLiveSessionGrace() > 0 && GlobalPrehydrationManager != nil
	alreadyCommitted := (cm != nil && cm.IsRecomposed()) || (tier == TierDisk && finalCachePathExists(r.state.Path))
	pendingRecomposeExit := tier == TierS3 && remainingClients == 0 && isCompleted && !r.state.WriterActive && !r.state.IsCommitting && !alreadyCommitted && r.state.UpstreamStatus == "Pending Recompose" && !IsS3Healthy()
	shouldFinalize := tier != TierTmp && remainingClients == 0 && isCompleted && !r.state.WriterActive && !r.state.IsCommitting && !alreadyCommitted && !pendingRecomposeExit && !isCancelled
	shouldCleanUpTmp := tier == TierTmp && remainingClients == 0 && !isProbe && !r.state.IsCommitting
	shouldCleanUpIncomplete := tier != TierTmp && remainingClients == 0 && !r.state.WriterActive && !r.state.IsCommitting &&
		((isCancelled && !alreadyCommitted) || (!isCompleted && !isPrehydrating && !liveHoldActive && !preserveGappedGrace && (!HasHealthyPersistentTier(GlobalConfig, GlobalStorage) || (GlobalConfig != nil && GlobalConfig.GetEvictYieldedParts()))))
	abandonOrigin := r.state.OriginSource
	abandonMeta := r.state.MetaHint

	if shouldFinalize {
		r.state.IsCommitting = true
		r.state.UpstreamStatus = "Committing"
	}

	var fileToClose *os.File
	var pipelineToClose StorageSink
	var cmToClose *ScratchChunkManager
	var cleanupCM *ScratchChunkManager
	var cancelFunc context.CancelFunc

	if isProbe && remainingClients == 0 {
		if GlobalRegistry != nil {
			GlobalRegistry.RecordProbeActivity()
		}
		cancelFunc = r.state.Cancel
		r.state.Cancel = nil
		r.state.WriterActive = false
		r.state.IsProbe = true
		r.state.IsYielding = true
		r.state.IsPrehydrating = true
		r.state.UpstreamStatus = "Probed (Idle)"
		atomic.StoreInt64(&r.state.LastProgressTimeNano, time.Now().UnixNano())

		fileToClose = r.state.File
		r.state.File = nil
		pipelineToClose = r.state.Pipeline
		r.state.Pipeline = nil
	} else if shouldCleanUpTmp {
		if r.state.WriterActive {
			cancelFunc = r.state.Cancel
			r.state.Cancel = nil
		} else {
			fileToClose = r.state.File
			r.state.File = nil
			pipelineToClose = r.state.Pipeline
			r.state.Pipeline = nil
			cmToClose = r.state.ChunkManager
			r.state.ChunkManager = nil
			cleanupCM = cmToClose
			if cleanupCM == nil && r.state.cancelledChunkManager != nil {
				cleanupCM = r.state.cancelledChunkManager
				r.state.cancelledChunkManager = nil
			}
		}
	} else if pendingRecomposeExit || (remainingClients == 0 && !r.state.WriterActive && !shouldFinalize && shouldCleanUpIncomplete) {
		fileToClose = r.state.File
		r.state.File = nil
		pipelineToClose = r.state.Pipeline
		r.state.Pipeline = nil
		cmToClose = r.state.ChunkManager
		r.state.ChunkManager = nil
		cleanupCM = cmToClose
		if cleanupCM == nil && r.state.cancelledChunkManager != nil {
			cleanupCM = r.state.cancelledChunkManager
			r.state.cancelledChunkManager = nil
		}
	}
	dropIdleSession := shouldCleanUpTmp || shouldCleanUpIncomplete || (remainingClients == 0 && isCancelled && !alreadyCommitted)
	r.state.Lock.Unlock()

	GlobalRegistry.UpdateConnectionStarvation(r.clientID, -1)
	GlobalRegistry.UnregisterConnectionWithOptions(r.clientID, isProbe, dropIdleSession)

	if isProbe && remainingClients == 0 {
		log.Printf("[Reader] Client %s closed probe (%d bytes read). Retaining in-memory probe buffer for %s (status: Probed (Idle))", r.clientID, totalRead, r.state.Key)
		if cancelFunc != nil {
			cancelFunc()
		}
		if pipelineToClose != nil {
			_ = pipelineToClose.FlushAndClose()
		}
		if fileToClose != nil {
			_ = fileToClose.Close()
		}
		if GlobalRegistry != nil {
			GlobalRegistry.RegisterProbeBuffer(r.state.Key)
		}
		if GlobalLogBroker != nil {
			go GlobalLogBroker.BroadcastStateUpdate()
		}
		return nil
	}

	if shouldFinalize {
		r.finalizeCache()
	} else if shouldCleanUpTmp {
		if cancelFunc != nil {
			cancelFunc()
		} else {
			if pipelineToClose != nil {
				_ = pipelineToClose.FlushAndClose()
			}
			if cmToClose != nil {
				cmToClose.Close()
			}
			if fileToClose != nil {
				FadviseDontNeed(fileToClose.Fd(), 0, 0)
				_ = fileToClose.Close()
			}
			if r.state.cleanupDone.CompareAndSwap(false, true) {
				if isCancelled && !alreadyCommitted {
					r.state.recordAbandonOnce(abandonOrigin, r.state.abandonedBytes(), abandonMeta)
				}
				_ = os.Remove(r.state.PartPath)
				if r.state.MetaPath != "" {
					_ = os.Remove(r.state.MetaPath)
				}
				releaseAccountedCacheBytes(r.state)
				if GlobalRegistry != nil {
					var purgedPlaybackEnds []*playbackEndEvent
					GlobalRegistry.Lock.Lock()
					if existingState, exists := GlobalRegistry.Files[r.state.Key]; exists && existingState == r.state {
						delete(GlobalRegistry.Files, r.state.Key)
						purgedPlaybackEnds = GlobalRegistry.purgeIdleSessionsForKeyLocked(r.state.Key)
					}
					GlobalRegistry.Lock.Unlock()
					for _, pe := range purgedPlaybackEnds {
						recordPlaybackEndEvent(pe)
					}
				}
				if GlobalLogBroker != nil {
					go GlobalLogBroker.BroadcastStateUpdate()
				}
				log.Printf("[Reader] Cleaned up ephemeral TierTmp stream on last client exit: %s", r.state.Key)
			}
		}
	} else {
		if pipelineToClose != nil {
			_ = pipelineToClose.FlushAndClose()
		}
		if cmToClose != nil {
			cmToClose.Close()
		}
		if fileToClose != nil {
			FadviseDontNeed(fileToClose.Fd(), 0, 0)
			_ = fileToClose.Close()
		}
		if shouldCleanUpIncomplete {
			canClean := true
			var purgedPlaybackEnds []*playbackEndEvent
			if GlobalRegistry != nil {
				GlobalRegistry.Lock.Lock()
				if existingState, exists := GlobalRegistry.Files[r.state.Key]; exists {
					if existingState == r.state || existingState == nil {
						delete(GlobalRegistry.Files, r.state.Key)
						if !alreadyCommitted {
							purgedPlaybackEnds = GlobalRegistry.purgeIdleSessionsForKeyLocked(r.state.Key)
						}
					} else {
						canClean = false
					}
				}
				GlobalRegistry.Lock.Unlock()
			}
			for _, pe := range purgedPlaybackEnds {
				recordPlaybackEndEvent(pe)
			}
			if canClean && r.state.cleanupDone.CompareAndSwap(false, true) {
				if !alreadyCommitted {
					r.state.recordAbandonOnce(abandonOrigin, r.state.abandonedBytes(), abandonMeta)
				}
				_ = os.Remove(r.state.PartPath)
				if r.state.MetaPath != "" {
					_ = os.Remove(r.state.MetaPath)
				}
				releaseAccountedCacheBytes(r.state)
				if cleanupCM == nil || !cleanupCM.IsRecomposed() {
					triggerAsyncTargetCleanup(cleanupCM, GlobalStorage, r.state.Key, "[Reader]")
				}
				log.Printf("[Reader] Removed incomplete cache file on last client exit: %s", r.state.Key)
			}
			if GlobalLogBroker != nil {
				go GlobalLogBroker.BroadcastStateUpdate()
			}
		} else if pendingRecomposeExit {
			GlobalRegistry.Lock.Lock()
			if existingState, exists := GlobalRegistry.Files[r.state.Key]; exists && existingState == r.state {
				delete(GlobalRegistry.Files, r.state.Key)
			}
			GlobalRegistry.Lock.Unlock()
			log.Printf("[Reader] Released active pending-recompose state on last client exit (chunks retained in S3): %s", r.state.Key)
		} else if remainingClients == 0 && !isCompleted && !isPrehydrating && tier != TierTmp {
			var configuredGrace, grace time.Duration
			if GlobalConfig != nil {
				configuredGrace = GlobalConfig.GetLiveSessionGrace()
				grace = EffectiveLiveSessionGrace(r.state.URL, configuredGrace)
				if grace < configuredGrace {
					log.Printf("[Prehydration] Capacity tight for %s; capping LIVE_SESSION_GRACE from %s to %s", r.state.Key, configuredGrace, grace)
				}
			}
			if GlobalPrehydrationManager != nil {
				if grace > 0 {
					nowHold := time.Now()
					r.state.Lock.Lock()
					cancelledAfterUnlock := r.state.UpstreamStatus == "Cancelled"
					shouldHold := !cancelledAfterUnlock && len(r.state.Clients) == 0 && !r.state.IsPrehydrating && !r.state.IsYielding && !r.state.IsCommitting && !r.state.IsProbe && !r.state.RangeSet.IsComplete(r.state.TotalSize)
					if shouldHold {
						r.state.LiveHoldStartedAt = nowHold
						r.state.LiveHoldUntil = nowHold.Add(grace)
					}
					r.state.Lock.Unlock()
					if cancelledAfterUnlock && !alreadyCommitted && GlobalRegistry != nil {
						if GlobalRegistry.PurgeIdleSessionsForKey(r.state.Key) > 0 && GlobalLogBroker != nil {
							go GlobalLogBroker.BroadcastStateUpdate()
						}
					} else if shouldHold {
						getGraceTelemetry().RecordLiveHydrationHoldStarted(grace < configuredGrace)
						log.Printf("[Prehydration] Last live client disconnected from %s. Holding live session door open for %s before downshifting.", r.state.Key, grace)
						if GlobalLogBroker != nil {
							go GlobalLogBroker.BroadcastStateUpdate()
						}
					}
				} else {
					GlobalPrehydrationManager.OnDownshift(r.state)
				}
			}
		}
	}

	if idx := getGlobalCacheIndex(); idx != nil && r.state != nil {
		r.state.FlushTransferToIndex(idx)
	}

	return nil
}

func (r *CacheReader) finalizeCache() {
	commitCompletedFile(r.state, nil, nil, false, "[Reader]")
}

type readAttemptResult struct {
	n          int
	retry      bool
	synthetic  bool // true for dead-zone zero-fill synthesis
	inCache    bool // true when served from sealed/recomposed persistent cache object
	readSource string
	err        error
}

func (r *CacheReader) ReadAt(p []byte, off int64) (int, error) {
	if off >= r.state.TotalSize {
		return 0, io.EOF
	}

	// Ensure we don't read past the file boundary
	if off+int64(len(p)) > r.state.TotalSize {
		p = p[:r.state.TotalSize-off]
	}

	for {
		res := r.readAtAttempt(p, off)
		if !res.retry {
			if res.n > 0 {
				var newSV int64
				if r.state != nil {
					newSV = atomic.AddInt64(&r.state.TotalBytesServed, int64(res.n))
				}
				r.state.SetClientOffset(r.clientID, off+int64(res.n))
				if !res.synthetic {
					GlobalRegistry.UpdateConnectionOffset(r.clientID, off+int64(res.n))
					GlobalRegistry.AddConnectionBytesServed(r.clientID, int64(res.n))
					r.recordRead(off, res.n)
					if res.readSource != "" {
						GlobalRegistry.UpdateConnectionReadSource(r.clientID, res.readSource)
					}
					if res.inCache || (r.state != nil && r.state.RangeSet.IsComplete(r.state.TotalSize)) {
						GlobalRegistry.SetConnectionInCache(r.clientID, true)
					}
				}
				if r.state != nil && (res.inCache || (r.state.RangeSet != nil && r.state.RangeSet.IsComplete(r.state.TotalSize))) &&
					newSV-atomic.LoadInt64(&r.state.syncedBytesServed) >= cacheReaderTransferSyncBytes {
					if idx := getGlobalCacheIndex(); idx != nil {
						r.state.syncTransferToIndex(idx, false)
					}
				}
				if cm := r.state.GetChunkManager(); cm != nil && cm.IsRingBufferMode() {
					cm.SignalBudget()
				}
			}
			return res.n, res.err
		}
		if cerr := r.ctx.Err(); cerr != nil {
			return 0, cerr
		}
	}
}

func (r *CacheReader) readAtAttempt(p []byte, off int64) readAttemptResult {
	if r.ctx != nil {
		if cerr := r.ctx.Err(); cerr != nil {
			return readAttemptResult{err: cerr}
		}
	}
	r.state.Lock.Lock()
	_, registered := r.state.Clients[r.clientID]
	r.state.Lock.Unlock()
	if !registered {
		return readAttemptResult{err: errors.New("client unregistered")}
	}

	r.state.SetClientOffset(r.clientID, off)

	// Wait until at least some bytes are available from `off`
	for {
		avail := r.state.RangeSet.AvailableFrom(off)
		if avail > 0 || r.state.RangeSet.IsComplete(r.state.TotalSize) {
			r.state.Lock.Lock()
			delete(r.state.Starving, r.clientID)
			delete(r.state.StarvingSince, r.clientID)
			r.state.Lock.Unlock()
			GlobalRegistry.UpdateConnectionStarvation(r.clientID, -1)
			break
		}

		// Check if off falls within a zero-fillable dead zone (GapDeadZeroFill, capped at MaxDeadZoneSkip = 16MB); if so, synthesize zeroes immediately!
		if gapEnd := r.state.CheckStalledGap(off); gapEnd > off && (gapEnd-off) <= MaxDeadZoneSkip {
			toZero := int64(len(p))
			if toZero > (gapEnd - off) {
				toZero = gapEnd - off
			}
			for i := int64(0); i < toZero; i++ {
				p[i] = 0
			}
			getDeadZoneTelemetry().RecordReaderZeroFill(r.state.URL, toZero)
			r.state.Lock.Lock()
			delete(r.state.Starving, r.clientID)
			delete(r.state.StarvingSince, r.clientID)
			r.state.Lock.Unlock()
			GlobalRegistry.UpdateConnectionStarvation(r.clientID, -1)
			return readAttemptResult{n: int(toZero), synthetic: true}
		}

		select {
		case <-r.ctx.Done():
			r.state.Lock.Lock()
			delete(r.state.Starving, r.clientID)
			delete(r.state.StarvingSince, r.clientID)
			r.state.Lock.Unlock()
			GlobalRegistry.UpdateConnectionStarvation(r.clientID, -1)
			return readAttemptResult{err: r.ctx.Err()}
		default:
		}

		minThreshold := int64(5 * 1024 * 1024)
		if GlobalConfig != nil {
			minThreshold = GlobalConfig.GetMinReadThresholdBytes()
		}

		r.state.Lock.Lock()
		if _, exists := r.state.StarvingSince[r.clientID]; !exists {
			if r.state.StarvingSince == nil {
				r.state.StarvingSince = make(map[string]time.Time)
			}
			r.state.StarvingSince[r.clientID] = time.Now()
		}
		r.state.Starving[r.clientID] = off
		if r.state.ClientOffsets == nil {
			r.state.ClientOffsets = make(map[string]int64)
		}
		r.state.ClientOffsets[r.clientID] = off

		isTailSeek := isInTailZone(off, r.state.TotalSize, r.state.GetTailMetaOffset())
		isMidSeek := off >= minThreshold && !isTailSeek
		needsResuscitation := !r.state.WriterActive
		shouldUpgrade := (needsResuscitation || isMidSeek) && (r.state.IsYielding || r.state.IsPrehydrating || r.state.IsProbe)
		cmStarve := r.state.ChunkManager

		if needsResuscitation || shouldUpgrade {
			key := r.state.Key
			r.state.Lock.Unlock()

			upgraded := false
			if shouldUpgrade {
				upgraded = r.state.PromoteToLivePlayback(isMidSeek)
			}
			if needsResuscitation && !upgraded {
				log.Printf("[Reader] Upstream coordinator inactive for %s while offset %d is required. Resuscitation triggered.", key, off)
				StartCoordinator(r.state, nil)
			}
			r.state.Lock.Lock()
		}

		clientChan := r.state.Clients[r.clientID]
		r.state.Lock.Unlock()

		GlobalRegistry.UpdateConnectionStarvation(r.clientID, off)
		if cmStarve != nil && cmStarve.IsRingBufferMode() {
			cmStarve.SignalBudget()
		}

		select {
		case r.state.NotifyChan <- struct{}{}:
		default:
		}

		if clientChan == nil {
			return readAttemptResult{err: errors.New("client unregistered")}
		}

		select {
		case _, ok := <-clientChan:
			if !ok {
				return readAttemptResult{err: errors.New("client channel closed")}
			}
		case <-r.ctx.Done():
			r.state.Lock.Lock()
			delete(r.state.Starving, r.clientID)
			delete(r.state.StarvingSince, r.clientID)
			r.state.Lock.Unlock()
			GlobalRegistry.UpdateConnectionStarvation(r.clientID, -1)
			return readAttemptResult{err: r.ctx.Err()}
		}
	}

	avail := r.state.RangeSet.AvailableFrom(off)
	toRead := int64(len(p))
	if avail > 0 && toRead > avail {
		toRead = avail
	}

	r.state.Lock.Lock()
	lb := r.state.LiveBuffer
	cm := r.state.ChunkManager
	tier := r.state.targetTierLocked()
	r.state.Lock.Unlock()

	// 1. LiveBuffer Fast-Path: check in-memory buffer first for zero-copy playback
	if lb != nil {
		if memN, ok := lb.ReadAt(p[:toRead], off); ok && memN > 0 {
			isS3Chunked := r.state.UsesScratchManager() && cm != nil
			if memN < int(toRead) && !isS3Chunked && (r.state.IsDiskMaterialized() || FileExists(r.state.PartPath) || (tier == TierDisk && finalCachePathExists(r.state.Path))) {
				if f, fromPart, ferr := r.getFileWithOrigin(); ferr == nil {
					if fromPart && r.state != nil {
						r.state.partIOMu.RLock()
					}
					diskOff := off + int64(memN)
					diskRem := toRead - int64(memN)
					canReadDisk := true
					if fromPart {
						if r.state == nil || r.state.DiskRangeSet == nil {
							canReadDisk = false
						} else if availDisk := r.state.DiskRangeSet.AvailableFrom(diskOff); availDisk <= 0 {
							canReadDisk = false
						} else if diskRem > availDisk {
							diskRem = availDisk
						}
					}
					if canReadDisk && diskRem > 0 {
						diskN, rerr := f.ReadAt(p[memN:memN+int(diskRem)], diskOff)
						if diskN > 0 && (rerr == nil || errors.Is(rerr, io.EOF)) && (!fromPart || r.state.DiskRangeSet.HasAvailable(diskOff, int64(diskN))) {
							memN += diskN
						}
					}
					if fromPart && r.state != nil {
						r.state.partIOMu.RUnlock()
					}
				}
			}
			return readAttemptResult{n: memN, readSource: "ram"}
		}
	}

	// 2. S3 Storage Tier
	if tier == TierS3 {
		// A. Recomposed Monolithic Object: If all parts have been stitched and sealed, read via s3ReadSeeker
		isRecomposed := r.s3MonolithicActive.Load()
		if !isRecomposed {
			if cm != nil {
				isRecomposed = cm.IsRecomposed()
			} else if !FileExists(r.state.PartPath) && r.state.RangeSet.IsComplete(r.state.TotalSize) {
				if idx := getGlobalCacheIndex(); idx == nil || !idx.IsPendingRecompose(r.state.Key) {
					isRecomposed = true
				}
			}
		}

		if isRecomposed {
			s3Reader, err := r.getS3Reader()
			if err == nil {
				s3N, rerr := s3Reader.ReadAt(p[:toRead], off)
				if s3N > 0 {
					r.activateMonolithicS3()
					return readAttemptResult{n: s3N, inCache: true, readSource: "s3"}
				}
				if rerr != nil {
					return readAttemptResult{err: rerr}
				}
			}
		}

		// B. In-flight Chunks: If chunk is in S3 prior to recomposition, read using sliding chunk buffer
		if cm != nil && cm.ChunkSize() > 0 {
			chunkSize := cm.ChunkSize()
			chunkIdx := int(off / chunkSize)
			if cm.IsChunkUploaded(chunkIdx) {
				chunkStart := int64(chunkIdx) * chunkSize
				offsetInChunk := off - chunkStart
				chunkRemaining := chunkSize - offsetInChunk
				readLen := toRead
				if readLen > chunkRemaining {
					readLen = chunkRemaining
				}

				var err error
				if cb := r.getOrInitS3ChunkBuf(cm, off); cb != nil {
					var n int
					n, err = cb.ReadFullAt(r.ctx, p[:readLen], off, 0)
					if n > 0 {
						return readAttemptResult{n: n, readSource: "s3"}
					}
				} else {
					err = errS3SpanUnavailable
				}

				// Chunk was already uploaded to S3 and hole-punched locally: NEVER fall back to reading zeroes from .part!
				// If OpenChunkRange failed (e.g. DeleteObjects ran milliseconds before m.recomposed=true),
				// immediately try opening the sealed monolithic S3 object.
				s3Reader, s3Err := r.getS3Reader()
				if s3Err == nil {
					s3N, rerr := s3Reader.ReadAt(p[:toRead], off)
					if s3N > 0 {
						r.activateMonolithicS3()
						return readAttemptResult{n: s3N, inCache: true, readSource: "s3"}
					}
					if rerr != nil {
						s3Err = rerr
					}
				}
				if !r.s3MonolithicActive.Load() && (cm == nil || !cm.IsRecomposed()) {
					r.closeS3Reader()
				}
				if r.ctx.Err() == nil {
					if shouldRecordS3ReadHealthFailure(err) {
						RecordS3Failure(err)
					}
					if shouldRecordS3ReadHealthFailure(s3Err) {
						RecordS3Failure(s3Err)
					}
					cm.InvalidateUploadedChunk(chunkIdx)
					return readAttemptResult{retry: true}
				}
				if err != nil {
					return readAttemptResult{err: err}
				}
				return readAttemptResult{err: s3Err}
			}
		}
	}

	// 2b. Cross-FS NAS Staged Chunks: read committed chunks from CACHE_DIR/<key>.staging before reading finalPath
	if tier == TierDisk && cm != nil && IsNASHealthy() {
		alreadyFinal := finalCachePathExists(r.state.Path)
		if !cm.IsRecomposed() && !alreadyFinal {
			chunkSize := cm.ChunkSize()
			if chunkSize > 0 {
				chunkIdx := int(off / chunkSize)
				if cm.IsChunkUploaded(chunkIdx) {
					chunkStart := int64(chunkIdx) * chunkSize
					offsetInChunk := off - chunkStart
					readLen := toRead
					if rem := chunkSize - offsetInChunk; readLen > rem {
						readLen = rem
					}
					rc, cerr := cm.ReadCommittedChunk(r.ctx, chunkIdx, offsetInChunk, readLen)
					if cerr == nil {
						readN, rerr := io.ReadFull(rc, p[:readLen])
						_ = rc.Close()
						if (rerr == nil || rerr == io.EOF || rerr == io.ErrUnexpectedEOF) && readN > 0 {
							return readAttemptResult{n: readN, readSource: "disk"}
						}
						if !finalCachePathExists(r.state.Path) {
							if r.ctx.Err() == nil {
								RecordNASFailure(rerr)
								cm.InvalidateUploadedChunk(chunkIdx)
								return readAttemptResult{retry: true}
							}
							if rerr != nil {
								return readAttemptResult{err: rerr}
							}
							return readAttemptResult{err: io.EOF}
						}
					} else if !finalCachePathExists(r.state.Path) {
						// Never fall back to hole-punched PartPath when chunk is committed to NAS staging
						if r.ctx.Err() == nil {
							RecordNASFailure(cerr)
							cm.InvalidateUploadedChunk(chunkIdx)
							return readAttemptResult{retry: true}
						}
						return readAttemptResult{err: cerr}
					}
				}
			}
		}
	}

	// 3. Fall back to reading from disk
	file, fromPart, err := r.getFileWithOrigin()
	if err != nil {
		return readAttemptResult{err: err}
	}

	var needRingRetry bool
	var needFlushRetry bool
	var startChunk int
	var anyUploaded bool
	if fromPart && r.state != nil {
		r.state.partIOMu.RLock()
	}
	n, err := file.ReadAt(p[:toRead], off)
	if cm != nil && fromPart && cm.IsRingBufferMode() && n > 0 && !r.state.RangeSet.HasAvailable(off, int64(n)) {
		needRingRetry = true
	}
	if !needRingRetry && cm != nil && fromPart && cm.ChunkSize() > 0 {
		chunkSize := cm.ChunkSize()
		startChunk = int(off / chunkSize)
		endChunk := startChunk
		if n > 0 {
			endChunk = int((off + int64(n) - 1) / chunkSize)
		}
		for c := startChunk; c <= endChunk; c++ {
			if cm.IsChunkUploaded(c) {
				anyUploaded = true
				break
			}
		}
	}
	if !needRingRetry && !anyUploaded && fromPart && n > 0 && r.state != nil && r.state.DiskRangeSet != nil {
		diskTracked := r.state.DiskRangeSet.TotalBytes() > 0 || (cm != nil && cm.IsRingBufferMode())
		if diskTracked && !r.state.DiskRangeSet.HasAvailable(off, int64(n)) {
			needFlushRetry = true
		}
	}
	if fromPart && r.state != nil {
		r.state.partIOMu.RUnlock()
	}
	if needRingRetry {
		return readAttemptResult{retry: true}
	}
	if needFlushRetry {
		select {
		case <-time.After(1 * time.Millisecond):
			return readAttemptResult{retry: true}
		case <-r.ctx.Done():
			return readAttemptResult{err: r.ctx.Err()}
		}
	}
	servedInCache := false
	readSource := "disk"
	if fromPart && (cm != nil || tier != TierDisk) {
		readSource = "tmp"
	}
	if cm != nil && fromPart && cm.ChunkSize() > 0 && anyUploaded {
		chunkSize := cm.ChunkSize()
		chunkStart := int64(startChunk) * chunkSize
		offsetInChunk := off - chunkStart
		readLen := toRead
		if rem := chunkSize - offsetInChunk; readLen > rem {
			readLen = rem
		}
		if rc, cerr := cm.ReadCommittedChunk(r.ctx, startChunk, offsetInChunk, readLen); cerr == nil {
			readN, rerr := io.ReadFull(rc, p[:readLen])
			_ = rc.Close()
			if (rerr == nil || rerr == io.EOF || rerr == io.ErrUnexpectedEOF) && readN > 0 {
				n, err = readN, nil
				if tier == TierS3 {
					readSource = "s3"
				} else {
					readSource = "disk"
				}
			} else if rerr != nil {
				if r.ctx.Err() == nil {
					if tier == TierS3 {
						RecordS3Failure(rerr)
					} else {
						RecordNASFailure(rerr)
					}
					cm.InvalidateUploadedChunk(startChunk)
					return readAttemptResult{retry: true}
				}
				n, err = 0, rerr
			}
		} else if r.state.GetTargetTier() == TierS3 {
			if s3Reader, s3Err := r.getS3Reader(); s3Err == nil {
				n, err = s3Reader.ReadAt(p[:readLen], off)
				if n > 0 {
					r.activateMonolithicS3()
					servedInCache = true
					readSource = "s3"
				} else if !r.s3MonolithicActive.Load() && (cm == nil || !cm.IsRecomposed()) {
					r.closeS3Reader()
				}
			} else if r.ctx.Err() == nil {
				RecordS3Failure(cerr)
				RecordS3Failure(s3Err)
				cm.InvalidateUploadedChunk(startChunk)
				return readAttemptResult{retry: true}
			} else {
				n, err = 0, cerr
			}
		} else if f2, stillFromPart, fErr := r.getFileWithOrigin(); fErr == nil && !stillFromPart {
			n, err = f2.ReadAt(p[:readLen], off)
			readSource = "disk"
		} else if r.ctx.Err() == nil {
			RecordNASFailure(cerr)
			cm.InvalidateUploadedChunk(startChunk)
			return readAttemptResult{retry: true}
		} else {
			n, err = 0, cerr
		}
	}
	if n > 0 {
		curReadEnd := off + int64(n)
		lastEvict := atomic.LoadInt64(&r.lastEvictedOffset)
		if curReadEnd-lastEvict >= 16*1024*1024 {
			evictLen := curReadEnd - lastEvict - 8*1024*1024
			if evictLen > 0 {
				FadviseDontNeed(file.Fd(), lastEvict, evictLen)
				atomic.AddInt64(&r.lastEvictedOffset, evictLen)
			}
		}
	}
	return readAttemptResult{n: n, inCache: servedInCache, readSource: readSource, err: err}
}

func (r *CacheReader) Read(p []byte) (int, error) {
	n, err := r.ReadAt(p, r.offset)
	r.offset += int64(n)
	return n, err
}

func (r *CacheReader) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.offset + offset
	case io.SeekEnd:
		next = r.state.TotalSize + offset
	default:
		return 0, errors.New("invalid whence")
	}
	if next < 0 {
		return 0, errors.New("negative position")
	}
	r.offset = next
	atomic.StoreInt64(&r.lastEvictedOffset, next)
	return next, nil
}

func FileExists(path string) bool {
	_, err := os.Stat(path)
	return !os.IsNotExist(err)
}
