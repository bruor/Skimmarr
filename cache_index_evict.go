package main

import (
	"context"
	"log"
	"sort"
	"time"
)

// SweepExpired evicts objects whose LastAccessed exceeds maxIdleAge across whichever tier(s) hold them,
// skipping actively used keys.
func (idx *CacheIndex) SweepExpired(ctx context.Context, storage StorageBackend, registry *CacheRegistry, maxIdleAge time.Duration) (int, int64) {
	if idx == nil || storage == nil || maxIdleAge <= 0 {
		return 0, 0
	}

	if err := idx.ReconcileWithRegistry(ctx, storage, registry); err != nil {
		log.Printf("[IdleEvictor] Skipping sweep: reconcile failed: %v", err)
		return 0, 0
	}

	now := idx.now()

	idx.mu.Lock()
	var candidates []CacheIndexEntry
	var poolCands []EvictionCandidate
	for _, e := range idx.entries {
		if e.PendingRecompose {
			continue
		}
		poolCands = append(poolCands, NewEvictionCandidateFromIndex(*e, false))
		idle := now.Sub(time.Unix(e.LastAccessed, 0))
		if idle >= maxIdleAge {
			candidates = append(candidates, *e)
		}
	}
	idx.mu.Unlock()

	if len(candidates) == 0 {
		return 0, 0
	}

	EnrichCandidatesWithScoringContext(poolCands, idx.SnapshotScoringContext(), DefaultS3ScoringWeights().TrailingAheadWindowHours, now)
	shadowPcts := ComputeShadowPercentiles(EvictCtxS3Evict, poolCands, nil, now)

	// Evict oldest-accessed objects first for deterministic logs
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].LastAccessed == candidates[j].LastAccessed {
			return candidates[i].Key < candidates[j].Key
		}
		return candidates[i].LastAccessed < candidates[j].LastAccessed
	})

	evicted := 0
	var freedBytes int64

	for _, cand := range candidates {
		if ctx.Err() != nil {
			break
		}
		if registry != nil && registry.IsKeyInUse(cand.Key) {
			continue
		}

		// Re-check under idx.mu so a concurrent playback touch isn't overwritten by delete
		idx.mu.Lock()
		cur, stillTracked := idx.entries[cand.Key]
		stillExpired := stillTracked && idx.now().Sub(time.Unix(cur.LastAccessed, 0)) >= maxIdleAge
		curTier := ""
		if cur != nil {
			curTier = cur.Tier
		}
		idx.mu.Unlock()
		if !stillExpired {
			continue
		}

		var localRemoved bool
		var delErr error
		switch b := storage.(type) {
		case *TieredStorageBackend:
			localRemoved, delErr = b.DeleteLocalIfPresent(ctx, cand.Key)
			if localRemoved && registry != nil && cand.Size > 0 {
				registry.UpdateSize(-cand.Size)
			}
			if delErr == nil {
				delErr = b.DeleteS3(ctx, cand.Key)
			}
		case *LocalStorageBackend:
			localRemoved, delErr = b.DeleteIfPresent(ctx, cand.Key)
			if localRemoved && registry != nil && cand.Size > 0 {
				registry.UpdateSize(-cand.Size)
			}
		default:
			delErr = storage.Delete(ctx, cand.Key)
			if delErr == nil && registry != nil && cand.Size > 0 && (curTier == IndexTierDisk || curTier == IndexTierBoth || storage.Type() == "disk") {
				registry.UpdateSize(-cand.Size)
			}
		}
		if delErr != nil {
			log.Printf("[IdleEvictor] Failed to delete %s (%s): %v", cand.Key, curTier, delErr)
			continue
		}

		idx.mu.Lock()
		var evictedEntry CacheIndexEntry
		hasEvictedEntry := false
		if cur, stillExists := idx.entries[cand.Key]; stillExists && cur != nil {
			evictedEntry = cloneIndexEntry(cur)
			hasEvictedEntry = true
		} else {
			evictedEntry = cand
			hasEvictedEntry = true
		}
		delete(idx.entries, cand.Key)
		idx.dirty = true
		idx.lifecycle.EvictedTTL++
		if cand.Size > 0 {
			idx.lifecycle.EvictedTTLBytes += cand.Size
		}
		idx.statsDirty = true
		idx.mu.Unlock()

		if hasEvictedEntry {
			if ca := idx.runtimeApp().runtimeCacheAnalytics(); ca != nil {
				ca.RecordEviction(evictedEntry, "idle_ttl", shadowPcts[cand.Key])
			}
		}

		idle := idx.now().Sub(time.Unix(cand.LastAccessed, 0)).Round(time.Second)
		evicted++
		freedBytes += cand.Size
		log.Printf("[IdleEvictor] Evicted idle object: %s (Tier: %s, Size: %.2f MB, Idle: %s)",
			cand.Key, curTier, float64(cand.Size)/(1024*1024), idle)
	}

	if evicted > 0 {
		_ = idx.Flush()
		log.Printf("[IdleEvictor] Sweep complete. Evicted %d objects, freed %.2f MB",
			evicted, float64(freedBytes)/(1024*1024))
	}

	return evicted, freedBytes
}

// SweepS3OverCapacity evicts least-recently-used S3 objects whenever total S3 usage exceeds maxBytes,
// preserving warm L1 disk files in hybrid mode and skipping in-use or pending-recompose keys.
func (idx *CacheIndex) SweepS3OverCapacity(ctx context.Context, storage StorageBackend, registry *CacheRegistry, maxBytes int64, skipReconcile bool) (int, int64) {
	app := idx.runtimeApp()
	if idx == nil || storage == nil || maxBytes <= 0 || !app.isS3Healthy() {
		return 0, 0
	}
	s3b := extractS3Backend(storage)
	if s3b == nil {
		return 0, 0
	}

	if !skipReconcile {
		if err := idx.ReconcileWithRegistry(ctx, storage, registry); err != nil {
			log.Printf("[S3SizeEvictor] Skipping sweep: reconcile failed: %v", err)
			return 0, 0
		}
	}

	idx.mu.Lock()
	var totalS3Bytes int64
	var candidates []CacheIndexEntry
	storageType := storage.Type()
	for _, e := range idx.entries {
		if e == nil || e.PendingRecompose {
			continue
		}
		isS3 := e.Tier == IndexTierS3 || e.Tier == IndexTierBoth || (e.Tier == "" && storageType == "s3")
		if !isS3 {
			continue
		}
		totalS3Bytes += e.Size
		candidates = append(candidates, *e)
	}
	idx.mu.Unlock()

	if totalS3Bytes <= maxBytes || len(candidates) == 0 {
		return 0, 0
	}

	nowUTC := idx.now()
	policy := activeEvictionPolicy(app.runtimeConfig())
	evCands := make([]EvictionCandidate, 0, len(candidates))
	candByKey := make(map[string]CacheIndexEntry, len(candidates))
	for _, c := range candidates {
		candByKey[c.Key] = c
		evCands = append(evCands, NewEvictionCandidateFromIndex(c, false))
	}
	EnrichCandidatesWithScoringContext(evCands, idx.SnapshotScoringContext(), DefaultS3ScoringWeights().TrailingAheadWindowHours, nowUTC)
	ranked := RankCandidates(EvictCtxS3Evict, evCands, policy, nil, nowUTC)
	if len(ranked) == len(candidates) {
		reordered := make([]CacheIndexEntry, 0, len(ranked))
		for _, sc := range ranked {
			if orig, ok := candByKey[sc.Key]; ok {
				reordered = append(reordered, orig)
			}
		}
		if len(reordered) == len(candidates) {
			candidates = reordered
		}
	}
	shadowPcts := ComputeShadowPercentiles(EvictCtxS3Evict, evCands, nil, nowUTC)

	evicted := 0
	var freedBytes int64

	for _, cand := range candidates {
		if totalS3Bytes <= maxBytes || ctx.Err() != nil || !app.isS3Healthy() {
			break
		}
		if registry != nil && registry.IsKeyInUse(cand.Key) {
			continue
		}

		idx.mu.Lock()
		cur, stillTracked := idx.entries[cand.Key]
		stillEligible := stillTracked && cur != nil && !cur.PendingRecompose &&
			(cur.Tier == IndexTierS3 || cur.Tier == IndexTierBoth || (cur.Tier == "" && storageType == "s3")) &&
			cur.LastAccessed == cand.LastAccessed
		curTier := ""
		if cur != nil {
			curTier = cur.Tier
		}
		idx.mu.Unlock()
		if !stillEligible {
			continue
		}

		if err := s3b.Delete(ctx, cand.Key); err != nil {
			app.recordS3Failure(err)
			log.Printf("[S3SizeEvictor] Failed to delete %s (%s) from S3: %v", cand.Key, curTier, err)
			if !app.isS3Healthy() {
				break
			}
			continue
		}
		app.recordS3Success()

		idx.mu.Lock()
		var evictedEntry CacheIndexEntry
		hasFullEvict := false
		if cur, stillExists := idx.entries[cand.Key]; stillExists && cur != nil {
			if cur.Tier == IndexTierBoth {
				cur.Tier = IndexTierDisk
				cur.PendingRecompose = false
			} else {
				evictedEntry = cloneIndexEntry(cur)
				hasFullEvict = true
				delete(idx.entries, cand.Key)
				idx.lifecycle.EvictedCapacity++
				if cand.Size > 0 {
					idx.lifecycle.EvictedCapacityBytes += cand.Size
				}
				idx.statsDirty = true
			}
			idx.dirty = true
		}
		idx.mu.Unlock()

		if hasFullEvict {
			if ca := app.runtimeCacheAnalytics(); ca != nil {
				ca.RecordEviction(evictedEntry, "s3_capacity", shadowPcts[cand.Key])
			}
		}

		totalS3Bytes -= cand.Size
		evicted++
		freedBytes += cand.Size
		log.Printf("[S3SizeEvictor] Evicted S3 object (%s): %s (TierWas: %s, Size: %.2f MB, RemainingS3: %.2f GB / Limit: %.2f GB)",
			policy, cand.Key, curTier, float64(cand.Size)/(1024*1024),
			float64(totalS3Bytes)/(1024*1024*1024), float64(maxBytes)/(1024*1024*1024))
	}

	if evicted > 0 {
		_ = idx.Flush()
		log.Printf("[S3SizeEvictor] Sweep complete. Evicted %d S3 objects, freed %.2f MB (RemainingS3: %.2f GB / Limit: %.2f GB)",
			evicted, float64(freedBytes)/(1024*1024),
			float64(totalS3Bytes)/(1024*1024*1024), float64(maxBytes)/(1024*1024*1024))
	}

	return evicted, freedBytes
}

// ProcessPendingRecomposes retries sealing any PendingRecompose entries whose chunks remain in S3.
// If bypassBackoff is true (e.g. on S3 recovery or startup), eligible entries are retried immediately.
func (idx *CacheIndex) ProcessPendingRecomposes(ctx context.Context, storage StorageBackend, registry *CacheRegistry, bypassBackoff bool) int {
	app := idx.runtimeApp()
	if idx == nil || storage == nil || !app.isS3Healthy() {
		return 0
	}
	s3b := extractS3Backend(storage)
	if s3b == nil {
		return 0
	}

	now := idx.now()
	idx.mu.Lock()
	var due []CacheIndexEntry
	for _, e := range idx.entries {
		if e == nil || !e.PendingRecompose || e.TotalParts <= 0 || e.ChunkSize <= 0 {
			continue
		}
		if idx.recomposeInFlight != nil && idx.recomposeInFlight[e.Key] {
			continue
		}
		if !bypassBackoff && e.LastRecomposeAttempt > 0 {
			shift := e.RecomposeAttempts - 1
			if shift < 0 {
				shift = 0
			}
			if shift > 4 {
				shift = 4
			}
			backoff := time.Minute << shift // 1m, 2m, 4m, 8m, 16m
			if backoff > 15*time.Minute {
				backoff = 15 * time.Minute
			}
			if now.Sub(time.Unix(e.LastRecomposeAttempt, 0)) < backoff {
				continue
			}
		}
		due = append(due, *e)
	}
	idx.mu.Unlock()

	if len(due) == 0 {
		return 0
	}

	sealed := 0
	for _, entry := range due {
		if ctx.Err() != nil || !app.isS3Healthy() {
			break
		}
		if registry != nil {
			registry.Lock.RLock()
			fs, exists := registry.Files[entry.Key]
			registry.Lock.RUnlock()
			if exists && fs != nil {
				fs.Lock.Lock()
				committing := fs.IsCommitting
				writerActive := fs.WriterActive
				fs.Lock.Unlock()
				if committing || writerActive {
					continue
				}
			}
		}

		idx.mu.Lock()
		if idx.recomposeInFlight == nil {
			idx.recomposeInFlight = make(map[string]bool)
		}
		if idx.recomposeInFlight[entry.Key] {
			idx.mu.Unlock()
			continue
		}
		idx.recomposeInFlight[entry.Key] = true
		idx.mu.Unlock()

		meta := FileMeta{
			URL:           entry.URL,
			TotalSize:     entry.Size,
			ContentType:   entry.ContentType,
			ETag:          entry.ETag,
			LastModified:  entry.LastModified,
			LastValidated: entry.LastValidated,
			Completed:     true,
		}
		if meta.LastValidated == 0 {
			meta.LastValidated = idx.now().Unix()
		}

		// 1. Check if vod/<key> was already sealed by a previous attempt that timed out late.
		if existsMono, err := s3b.HasMonolithic(ctx, entry.Key); err == nil && existsMono {
			idx.RecordCommitForTier(entry.Key, meta, IndexTierS3)
			delCtx, delCancel := context.WithTimeout(ctx, 30*time.Second)
			_ = s3b.DeleteChunks(delCtx, entry.Key)
			delCancel()
			sealed++
			log.Printf("[PendingRecompose] Monolithic vod/%s already existed; cleared pending state and cleaned up staging chunks", entry.Key)
			idx.mu.Lock()
			delete(idx.recomposeInFlight, entry.Key)
			idx.mu.Unlock()
			continue
		}

		// 2. Retry server-side Recompose from existing S3 chunks.
		log.Printf("[PendingRecompose] Retrying S3 recomposition for %s (%d parts, attempt #%d)...", entry.Key, entry.TotalParts, entry.RecomposeAttempts+1)
		recompErr := s3b.Recompose(ctx, entry.Key, entry.TotalParts, meta)

		idx.mu.Lock()
		delete(idx.recomposeInFlight, entry.Key)
		idx.mu.Unlock()

		if recompErr == nil {
			idx.RecordCommitForTier(entry.Key, meta, IndexTierS3)
			sealed++
			log.Printf("[PendingRecompose] Successfully sealed vod/%s on retry", entry.Key)
			app.notifyStateUpdate()
			continue
		}

		if isS3NotFoundError(recompErr) {
			log.Printf("[PendingRecompose] Permanent missing chunk for %s (%v); clearing pending entry and cleaning up remaining chunks", entry.Key, recompErr)
			idx.ClearPendingRecompose(entry.Key)
			delCtx, delCancel := context.WithTimeout(ctx, 30*time.Second)
			_ = s3b.DeleteChunks(delCtx, entry.Key)
			delCancel()
			continue
		}

		log.Printf("[PendingRecompose] Retry failed for %s: %v (will retry with backoff)", entry.Key, recompErr)
		idx.RecordPendingRecompose(entry.Key, meta, entry.ChunkSize, entry.TotalParts, true)
	}
	return sealed
}

// StartBackgroundLoops starts periodic flushing, idle-age S3 sweeping, and pending-recompose retries.
func (idx *CacheIndex) StartBackgroundLoops(storage StorageBackend, registry *CacheRegistry) {
	if idx == nil || storage == nil {
		return
	}

	// Capture config reference and parameters on the caller goroutine so background
	// loops never race on GlobalConfig pointer reassignment in tests.
	cfg := idx.runtimeApp().runtimeConfig()
	maxIdle := 720 * time.Hour
	interval := 6 * time.Hour
	if cfg != nil {
		maxIdle = cfg.GetCacheMaxIdleAge()
		interval = cfg.GetCacheEvictInterval()
	}

	loopCtx, loopCancel := context.WithCancel(context.Background())
	idx.mu.Lock()
	idx.loopCancel = loopCancel
	idx.mu.Unlock()

	sweepStale := func(ctx context.Context) {
		if cleaner, ok := storage.(ChunkCleanupBackend); ok {
			if deleted, err := cleaner.SweepStaleChunks(ctx, 24*time.Hour); err != nil {
				if loopCtx.Err() == nil {
					log.Printf("[S3Index] Stale chunk sweep failed: %v", err)
				}
			} else if deleted > 0 {
				log.Printf("[S3Index] Swept %d stale S3 staging item(s) (>24h old)", deleted)
			}
		}
	}

	// Initial startup reconcile + sweep
	idx.wg.Add(1)
	go func() {
		defer idx.wg.Done()
		ctx, cancel := context.WithTimeout(loopCtx, 2*time.Minute)
		defer cancel()

		reconciled := false
		if maxIdle > 0 {
			idx.SweepExpired(ctx, storage, registry, maxIdle)
			reconciled = true
		} else if err := idx.ReconcileWithRegistry(ctx, storage, registry); err != nil && loopCtx.Err() == nil {
			log.Printf("[S3Index] Initial reconcile failed: %v", err)
		} else {
			reconciled = true
		}
		if cfg != nil {
			if s3MaxBytes := cfg.GetS3MaxBytes(); s3MaxBytes > 0 {
				idx.SweepS3OverCapacity(ctx, storage, registry, s3MaxBytes, reconciled)
			}
		}
		sweepStale(ctx)
		idx.TriggerPendingRecompose()
		idx.BackfillMetadata(ctx, storage, false)
	}()

	// Periodic & recovery-triggered pending-recompose retry worker
	if extractS3Backend(storage) != nil {
		idx.wg.Add(1)
		go func() {
			defer idx.wg.Done()
			retryTicker := time.NewTicker(60 * time.Second)
			defer retryTicker.Stop()
			for {
				select {
				case <-idx.stopCh:
					return
				case <-idx.recomposeTrigger:
					recompTimeout := 30 * time.Minute
					if cfg != nil && cfg.GetS3Config().RecomposeTimeout > 0 {
						recompTimeout = cfg.GetS3Config().RecomposeTimeout
					}
					ctx, cancel := context.WithTimeout(loopCtx, recompTimeout)
					idx.ProcessPendingRecomposes(ctx, storage, registry, true)
					cancel()
				case <-retryTicker.C:
					recompTimeout := 30 * time.Minute
					if cfg != nil && cfg.GetS3Config().RecomposeTimeout > 0 {
						recompTimeout = cfg.GetS3Config().RecomposeTimeout
					}
					ctx, cancel := context.WithTimeout(loopCtx, recompTimeout)
					idx.ProcessPendingRecomposes(ctx, storage, registry, false)
					cancel()
				}
			}
		}()
	}

	// Periodic metadata flush for playback touches and background Dispatcharr metadata backfill
	idx.wg.Add(1)
	go func() {
		defer idx.wg.Done()
		flushTicker := time.NewTicker(60 * time.Second)
		backfillTicker := time.NewTicker(5 * time.Minute)
		defer flushTicker.Stop()
		defer backfillTicker.Stop()
		for {
			select {
			case <-idx.stopCh:
				_ = idx.Flush()
				return
			case <-flushTicker.C:
				_ = idx.Flush()
			case <-backfillTicker.C:
				ctx, cancel := context.WithTimeout(loopCtx, 45*time.Second)
				idx.BackfillMetadata(ctx, storage, false)
				cancel()
			}
		}
	}()

	// Periodic idle-age sweep + S3_MAX_BYTES LRU capacity enforcement
	idx.wg.Add(1)
	go func() {
		defer idx.wg.Done()
		evictTicker := time.NewTicker(interval)
		defer evictTicker.Stop()
		for {
			select {
			case <-idx.stopCh:
				return
			case <-idx.sizeEvictTrigger:
				var curS3MaxBytes int64
				if cfg != nil {
					curS3MaxBytes = cfg.GetS3MaxBytes()
				}
				if curS3MaxBytes > 0 {
					_, _, _, s3Bytes, _ := idx.StatsByTier()
					if s3Bytes > curS3MaxBytes {
						ctx, cancel := context.WithTimeout(loopCtx, 5*time.Minute)
						idx.SweepS3OverCapacity(ctx, storage, registry, curS3MaxBytes, true)
						cancel()
					}
				}
			case <-evictTicker.C:
				curMaxIdle := 720 * time.Hour
				var curS3MaxBytes int64
				if cfg != nil {
					curMaxIdle = cfg.GetCacheMaxIdleAge()
					curS3MaxBytes = cfg.GetS3MaxBytes()
				}
				ctx, cancel := context.WithTimeout(loopCtx, 5*time.Minute)
				if curMaxIdle > 0 {
					idx.SweepExpired(ctx, storage, registry, curMaxIdle)
				}
				if curS3MaxBytes > 0 {
					idx.SweepS3OverCapacity(ctx, storage, registry, curS3MaxBytes, curMaxIdle > 0)
				}
				sweepStale(ctx)
				cancel()
			}
		}
	}()
}

// Stop terminates background loops and flushes pending index updates.
func (idx *CacheIndex) Stop() {
	if idx == nil {
		return
	}
	idx.stopOnce.Do(func() {
		idx.mu.Lock()
		cancel := idx.loopCancel
		idx.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		close(idx.stopCh)
	})
	idx.wg.Wait()
}
