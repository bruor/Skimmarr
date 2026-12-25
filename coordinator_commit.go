package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

var finalizeCommitWg sync.WaitGroup

// WaitForPendingCommits blocks until all asynchronous finalizeAndCommitCache goroutines exit.
func WaitForPendingCommits() {
	finalizeCommitWg.Wait()
}

func recordDownloadedBytes(state *FileCacheState, n int64) {
	recordDownloadedBytesWithUnique(state, n, n)
}

func recordDownloadedBytesWithUnique(state *FileCacheState, wireBytes, uniqueMediaBytes int64) {
	if state == nil {
		return
	}
	if wireBytes > 0 {
		atomic.AddInt64(&state.BytesDownloadedSec, wireBytes)
		atomic.AddInt64(&state.TotalBytesDownloaded, wireBytes)
	}
	if uniqueMediaBytes > 0 && state.GetTargetTier() == TierDisk {
		if reg := state.runtimeApp().runtimeRegistry(); reg != nil {
			reg.AddAccountedDownloadBytes(state, uniqueMediaBytes)
		}
	}
}

func releaseAccountedCacheBytes(state *FileCacheState) {
	if state == nil {
		return
	}
	if reg := state.runtimeApp().runtimeRegistry(); reg != nil {
		reg.ReleaseAccountedDownloadBytes(state)
	}
}

type incompleteCleanupOpts struct {
	Key                  string
	PartPath             string
	MetaPath             string
	ChunkManager         *ScratchChunkManager
	AbandonOrigin        string
	AbandonMeta          VODMetadata
	RecordAbandon        bool
	PurgeIdleSessions    bool
	TriggerTargetCleanup bool
	RequireRegistryMatch bool
	LogPrefix            string
}

// cleanupIncompleteState consolidates incomplete/abandoned/ephemeral FileCacheState
// teardown across CancelCoordinator, runCoordinator, CacheReader.Close, and AbandonStalledState.
// It deletes matching registry entries, purges idle grace sessions (emitting playback-end events),
// runs cleanupDone-gated abandon analytics, releases accounted L1 bytes, unlinks partial files,
// and optionally schedules async target chunk cleanup.
func cleanupIncompleteState(state *FileCacheState, opts incompleteCleanupOpts) (cleaned bool, purgedSessions int) {
	if state == nil {
		return false, 0
	}
	key := opts.Key
	if key == "" {
		key = state.Key
	}

	app := state.runtimeApp()
	reg := app.runtimeRegistry()

	// Verify ownership BEFORE unlinking while keeping state in registry Files
	// so a concurrent reconnect for the same key cannot recreate and share PartPath/MetaPath
	// until after our old partial files have been removed.
	canClean := true
	if reg != nil {
		reg.Lock.RLock()
		existingState, exists := reg.Files[key]
		if exists {
			if existingState != state && existingState != nil {
				canClean = false
			}
		} else if opts.RequireRegistryMatch {
			canClean = false
		}
		reg.Lock.RUnlock()
	}

	if canClean && state.cleanupDone.CompareAndSwap(false, true) {
		cleaned = true
		if opts.RecordAbandon {
			state.recordAbandonOnce(opts.AbandonOrigin, state.abandonedBytes(), opts.AbandonMeta)
		}
		releaseAccountedCacheBytes(state)
		if opts.PartPath != "" {
			_ = os.Remove(opts.PartPath)
		}
		if opts.MetaPath != "" {
			_ = os.Remove(opts.MetaPath)
		}
	}

	var purgedPlaybackEnds []*playbackEndEvent
	if reg != nil {
		reg.Lock.Lock()
		existingState, exists := reg.Files[key]
		if exists && (existingState == state || existingState == nil) {
			delete(reg.Files, key)
			if opts.PurgeIdleSessions {
				purgedPlaybackEnds = reg.purgeIdleSessionsForKeyLocked(key)
			}
		}
		reg.Lock.Unlock()
	}

	for _, pe := range purgedPlaybackEnds {
		recordPlaybackEndEventFor(app, pe)
	}
	purgedSessions = len(purgedPlaybackEnds)

	if cleaned && opts.TriggerTargetCleanup && (opts.ChunkManager == nil || !opts.ChunkManager.IsRecomposed()) {
		triggerAsyncTargetCleanup(opts.ChunkManager, app.runtimeStorage(), key, opts.LogPrefix)
	}
	return cleaned, purgedSessions
}

func committedDiskFileSize(path string, fallback int64) int64 {
	if path != "" {
		if info, err := os.Stat(path); err == nil && info.Size() > 0 {
			return info.Size()
		}
	}
	return fallback
}

const asyncChunkCleanupTimeout = 3 * time.Minute

func triggerAsyncTargetCleanup(cm *ScratchChunkManager, storage StorageBackend, key string, logPrefix string) {
	if key == "" {
		return
	}
	if cm != nil {
		go func() {
			delCtx, cancel := context.WithTimeout(context.Background(), asyncChunkCleanupTimeout)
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
		delCtx, cancel := context.WithTimeout(context.Background(), asyncChunkCleanupTimeout)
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

	app := state.runtimeApp()
	reg := app.runtimeRegistry()

	if state.GetTailMetaOffset() == 0 {
		if off := sniffStateTailMetaOffset(state, fileToClose); off > 0 {
			state.SetTailMetaOffset(off)
			if reg != nil {
				reg.SetKeyTailMetaOffset(state.Key, off)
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
		if gt := app.runtimeGraceTelemetry(); gt != nil {
			gt.RecordLiveHydrationCompletedDuringHold()
		}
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

		app.notifyStateUpdate()

		if !hasClients {
			if cmToClose != nil {
				cmToClose.Close()
			}
			_ = os.Remove(state.PartPath)
			if state.MetaPath != "" {
				_ = os.Remove(state.MetaPath)
			}
			releaseAccountedCacheBytes(state)
			if reg != nil {
				var purgedPlaybackEnds []*playbackEndEvent
				reg.Lock.Lock()
				if cur, exists := reg.Files[state.Key]; exists && cur == state {
					delete(reg.Files, state.Key)
					purgedPlaybackEnds = reg.purgeIdleSessionsForKeyLocked(state.Key)
				}
				reg.Lock.Unlock()
				for _, pe := range purgedPlaybackEnds {
					recordPlaybackEndEventFor(app, pe)
				}
			}
			log.Printf("%s Ephemeral TierTmp stream finalized and cleaned up: %s", logPrefix, state.Key)
		} else {
			log.Printf("%s Ephemeral TierTmp stream completed (%s); keeping temp file until active clients finish", logPrefix, state.Key)
		}
		return
	}

	if tier == TierS3 {
		cfg := app.runtimeConfig()
		storage := app.runtimeStorage()
		pm := app.runtimePrehydration()
		// Release the prehydration chain before S3 recomposition when called from coordinator completion
		// so the next queued episode can start downloading immediately instead of waiting for Recompose.
		if earlyPrehydrateRelease && pm != nil {
			pm.OnHydrationCompleted(state)
		}

		commitTimeout := 30 * time.Minute
		if cfg != nil {
			if rt := cfg.GetS3Config().RecomposeTimeout; rt > 0 {
				commitTimeout = rt
			}
		}
		commitCtx, commitCancel := context.WithTimeout(context.Background(), commitTimeout)
		defer commitCancel()

		var commitErr error
		cm := state.GetChunkManager()
		if cm != nil {
			commitErr = cm.WaitAndRecompose(commitCtx)
		} else if storage != nil {
			commitErr = storage.CommitLocalFile(commitCtx, state.Key, state.PartPath, meta)
		}

		_ = os.Remove(state.PartPath)
		if state.MetaPath != "" {
			_ = os.Remove(state.MetaPath)
		}
		releaseAccountedCacheBytes(state)

		if commitErr != nil {
			log.Printf("%s S3 commit/recomposition FAILED for %s: %v", logPrefix, state.Key, commitErr)
			canPreserveChunks := cm != nil && cm.IsMultipart() && cm.AllChunksUploaded()
			if canPreserveChunks {
				if idx := app.runtimeCacheIndex(); idx != nil {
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
				app.notifyStateUpdate()
				if hasClients {
					log.Printf("%s Preserving S3 chunks and active reader access for %s while recompose awaits retry", logPrefix, state.Key)
					return
				}
				cm.Close()
			} else {
				if cm != nil {
					cm.Close()
					if app.isS3Healthy() {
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
			if idx := app.runtimeCacheIndex(); idx != nil {
				idx.RecordCommitWithContext(state.Key, meta, IndexTierS3, originSrc, metaHint, pendingPlays, pendingViewers)
				state.FlushTransferToIndex(idx)
			}
			if ca := app.runtimeCacheAnalytics(); ca != nil {
				ca.RecordCommit(state.Key, meta, IndexTierS3, originSrc, metaHint)
			}
		}

		if !earlyPrehydrateRelease && commitErr == nil && pm != nil {
			pm.OnHydrationCompleted(state)
		}
		app.notifyStateUpdate()

		if reg != nil {
			reg.Lock.Lock()
			if cur, exists := reg.Files[state.Key]; exists && cur == state {
				delete(reg.Files, state.Key)
			}
			reg.Lock.Unlock()
		}
		return
	}

	// Cross-FS NAS staging path (TierDisk + ScratchChunkManager)
	cfg := app.runtimeConfig()
	pm := app.runtimePrehydration()
	if cm := state.GetChunkManager(); cm != nil {
		recomposeTimeout := 30 * time.Minute
		if cfg != nil {
			if rt := cfg.GetS3Config().RecomposeTimeout; rt > 0 {
				recomposeTimeout = rt
			}
		}
		if reg != nil {
			reg.BeginDiskCommit()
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
			state.SetUpstreamStatus("Completed")
			log.Printf("%s Cached file finalized and committed to NAS cache: %s", logPrefix, state.Key)
		}

		if commitErr == nil && pm != nil {
			pm.OnHydrationCompleted(state)
		}
		app.notifyStateUpdate()

		if reg != nil {
			var committedSize int64
			if commitErr == nil {
				committedSize = committedDiskFileSize(state.Path, meta.TotalSize)
			}
			reg.Lock.Lock()
			if commitErr == nil {
				reg.SettleAccountedDownloadBytes(state, committedSize, false)
			}
			if cur, exists := reg.Files[state.Key]; exists && cur == state {
				delete(reg.Files, state.Key)
			}
			reg.Lock.Unlock()
			reg.EndDiskCommit()
		}

		if commitErr == nil {
			recordLocalCommitToIndexAndDemoter(state, meta)
		}
		return
	}

	renameOK := false
	if !FileExists(state.Path) {
		if reg != nil {
			reg.BeginDiskCommit()
		}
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
			state.SetUpstreamStatus("Completed")

			if reg != nil {
				committedSize := committedDiskFileSize(state.Path, meta.TotalSize)
				reg.Lock.Lock()
				reg.SettleAccountedDownloadBytes(state, committedSize, false)
				if cur, exists := reg.Files[state.Key]; exists && cur == state {
					delete(reg.Files, state.Key)
				}
				reg.Lock.Unlock()
				reg.EndDiskCommit()
			}

			recordLocalCommitToIndexAndDemoter(state, meta)

			app.notifyStateUpdate()
			log.Printf("%s Cached file finalized and committed to disk: %s", logPrefix, state.Key)
		} else {
			if reg != nil {
				reg.EndDiskCommit()
			}
			log.Printf("%s Commit rename failed (deferring finalization): %v", logPrefix, err)
			if !earlyPrehydrateRelease {
				return
			}
			state.SetUpstreamStatus("Completed")
		}
	} else {
		if cf, ferr := os.Open(state.Path); ferr == nil {
			FadviseDontNeed(cf.Fd(), 0, 0)
			_ = cf.Close()
		}
		state.SetUpstreamStatus("Completed")
		if reg != nil {
			reg.Lock.Lock()
			reg.SettleAccountedDownloadBytes(state, 0, true)
			if cur, exists := reg.Files[state.Key]; exists && cur == state {
				delete(reg.Files, state.Key)
			}
			reg.Lock.Unlock()
		}
		recordLocalCommitToIndexAndDemoter(state, meta)
		app.notifyStateUpdate()
	}

	if (renameOK || earlyPrehydrateRelease || FileExists(state.Path)) && pm != nil {
		pm.OnHydrationCompleted(state)
	}
}

func recordLocalCommitToIndexAndDemoter(state *FileCacheState, meta FileMeta) {
	if state == nil {
		return
	}
	app := state.runtimeApp()
	state.Lock.Lock()
	originSrc := state.OriginSource
	metaHint := state.MetaHint
	pendingPlays := state.PendingPlaybackCount
	pendingViewers := append([]string(nil), state.PendingViewers...)
	state.PendingPlaybackCount = 0
	state.PendingViewers = nil
	state.Lock.Unlock()
	if idx := app.runtimeCacheIndex(); idx != nil {
		idx.RecordCommitWithContext(state.Key, meta, IndexTierDisk, originSrc, metaHint, pendingPlays, pendingViewers)
		state.FlushTransferToIndex(idx)
	}
	if ca := app.runtimeCacheAnalytics(); ca != nil {
		ca.RecordCommit(state.Key, meta, IndexTierDisk, originSrc, metaHint)
	}
	if demoter := app.runtimeHybridDemoter(); demoter != nil {
		demoter.TriggerLifecycleScan()
	}
}
