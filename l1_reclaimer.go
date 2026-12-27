package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"time"
)

type l1ReclaimUrgency int

const (
	l1ReclaimSpeculative l1ReclaimUrgency = iota
	l1ReclaimHardDeficit
)

type l1Candidate struct {
	Key            string
	Path           string
	Size           int64
	LastModified   time.Time
	LastAccessed   time.Time
	AlreadyOnS3    bool
	IsBeingWatched bool
	EvCand         EvictionCandidate
	PrestageReason string
}

type l1ReclaimOptions struct {
	Storage         StorageBackend
	Index           *CacheIndex
	Registry        *CacheRegistry
	Config          *Config
	Demoter         *HybridDemoter
	EvictContext    EvictionContext
	Urgency         l1ReclaimUrgency
	BytesToFree     int64
	HardTargetBytes int64
	HasHardTarget   bool
	SpecTargetBytes int64
	HasSpecTarget   bool
	LogPrefix       string
	AnalyticsReason string
}

type l1ReclaimResult struct {
	Candidates          []l1Candidate
	RemainingLocalBytes int64
	EffectiveCap        int64
	HasCap              bool
	RemovedCount        int
	FreedBytes          int64
	RemovedKeys         map[string]bool
	HasHardShortfall    bool
}

// unlinkBackedL1Asset atomically removes an inactive local L1 file that is already
// safely backed on S3 (Tier=="both"), updating TotalCacheSize, CacheIndex, and CacheAnalytics.
// Returns (removed=true, nil) when this caller performed the unlink, (false, nil) when
// the file was already removed concurrently, or (false, err) on unlink error.
func unlinkBackedL1Asset(
	ctx context.Context,
	tieredStorage *TieredStorageBackend,
	localStorage *LocalStorageBackend,
	reg *CacheRegistry,
	idx *CacheIndex,
	key string,
	path string,
	size int64,
	lastAccessed time.Time,
	analyticsReason string,
) (bool, error) {
	var removed bool
	var delErr error
	dir := filepath.Dir(path)
	if tieredStorage != nil && resolveLocalBackendForDir(tieredStorage, dir) != nil {
		removed, delErr = tieredStorage.DeleteLocalIfPresent(ctx, key)
	} else if localStorage != nil && resolveLocalBackendForDir(localStorage, dir) != nil {
		removed, delErr = localStorage.DeleteIfPresent(ctx, key)
	} else {
		removed, delErr = removeLocalCacheFile(path)
	}
	if delErr != nil || !removed {
		return removed, delErr
	}

	if reg != nil {
		reg.UpdateSize(-size)
	}

	if idx != nil {
		var entrySnap CacheIndexEntry
		if ent, ok := idx.Get(key); ok && ent != nil {
			entrySnap = cloneIndexEntry(ent)
		} else {
			entrySnap = CacheIndexEntry{
				Key:          key,
				Size:         size,
				Tier:         IndexTierDisk,
				CreatedAt:    lastAccessed.Unix(),
				LastAccessed: lastAccessed.Unix(),
			}
		}
		idx.MarkAddedToTier(key, IndexTierS3)
		idx.MarkRemovedFromTier(key, IndexTierDisk)
		idx.RecordDemotionDiskToS3(1, size)
		idx.MarkDemoted(key)
		app := idx.runtimeApp()
		if app == nil && reg != nil {
			app = reg.runtimeApp()
		}
		if app == nil && tieredStorage != nil {
			app = tieredStorage.runtimeApp()
		}
		if app == nil && localStorage != nil {
			app = localStorage.runtimeApp()
		}
		if ca := app.runtimeCacheAnalytics(); ca != nil {
			demCopy := entrySnap
			demCopy.Tier = IndexTierS3
			ca.RecordDemotion(demCopy, IndexTierDisk, IndexTierS3, analyticsReason)
		}
	}

	return true, nil
}

func resolveLocalBackendForDir(storage StorageBackend, cacheDir string) *LocalStorageBackend {
	var lb *LocalStorageBackend
	switch b := storage.(type) {
	case *TieredStorageBackend:
		lb = b.Local()
	case *LocalStorageBackend:
		lb = b
	}
	if lb == nil {
		return nil
	}
	if cacheDir != "" && lb.cacheDir != "" && filepath.Clean(lb.cacheDir) != filepath.Clean(cacheDir) {
		return nil
	}
	return lb
}

func scanL1Candidates(ctx context.Context, storage StorageBackend, cacheDir string, idx *CacheIndex, reg *CacheRegistry, cfg *Config, reconcileSize bool) ([]l1Candidate, int64, int64, bool, error) {
	localBackend := resolveLocalBackendForDir(storage, cacheDir)
	if cacheDir == "" && localBackend != nil {
		cacheDir = localBackend.cacheDir
	}

	var genBefore uint64
	if reconcileSize && reg != nil {
		genBefore = reg.DiskMutationGen()
	}

	var objs []StorageObjectInfo
	var err error
	if localBackend != nil {
		objs, err = localBackend.List(ctx)
		if err != nil {
			return nil, 0, 0, false, err
		}
	} else if cacheDir != "" {
		entries, rerr := os.ReadDir(cacheDir)
		if rerr != nil {
			if os.IsNotExist(rerr) {
				return nil, 0, 0, false, nil
			}
			return nil, 0, 0, false, rerr
		}
		objs = make([]StorageObjectInfo, 0, len(entries))
		for _, entry := range entries {
			if entry.IsDir() || isAuxiliaryCacheFile(entry.Name()) {
				continue
			}
			info, ierr := entry.Info()
			if ierr != nil {
				continue
			}
			objs = append(objs, StorageObjectInfo{
				Key:          entry.Name(),
				Size:         info.Size(),
				LastModified: info.ModTime(),
			})
		}
	} else {
		return nil, 0, 0, false, nil
	}

	var localTotalBytes int64
	committedKeys := make(map[string]bool, len(objs))
	for _, obj := range objs {
		localTotalBytes += obj.Size
		committedKeys[obj.Key] = true
	}
	if reconcileSize && reg != nil {
		reg.ReconcileCommittedDiskSizeIfUnchanged(genBefore, localTotalBytes, committedKeys)
	}

	var freeSpace uint64
	hasFreeSpace := false
	if cacheDir != "" {
		if fsSpace, fsErr := queryDiskFreeSpace(cacheDir); fsErr == nil {
			freeSpace = fsSpace
			hasFreeSpace = true
		}
	}
	var maxBytes int64
	if cfg != nil {
		maxBytes = cfg.GetCacheMaxBytes()
	}
	var scanApp *App
	if reg != nil {
		scanApp = reg.runtimeApp()
	}
	if scanApp == nil && idx != nil {
		scanApp = idx.runtimeApp()
	}
	if scanApp == nil && localBackend != nil {
		scanApp = localBackend.runtimeApp()
	}
	if scanApp == nil {
		if tb, ok := storage.(*TieredStorageBackend); ok {
			scanApp = tb.runtimeApp()
		}
	}
	minDiskFree := EffectiveCacheMinDiskFreeBytes(cfg, scanApp.runtimeStorageTopology())
	effectiveCap, hasCap := computeEffectiveL1CapBytes(maxBytes, minDiskFree, localTotalBytes, freeSpace, hasFreeSpace)

	now := time.Now().UTC()
	var capForWeights int64
	if hasCap {
		capForWeights = effectiveCap
	}
	l1Weights := DefaultL1ScoringWeightsForCapacity(capForWeights)
	var scoringCtx *ScoringContext
	if idx != nil {
		scoringCtx = idx.SnapshotScoringContext()
	}

	cands := make([]l1Candidate, 0, len(objs))
	for _, obj := range objs {
		fullPath := ""
		if localBackend != nil {
			fullPath = localBackend.FilePath(obj.Key)
		}
		if fullPath == "" && cacheDir != "" {
			fullPath = filepath.Join(cacheDir, obj.Key)
		}

		inUse := reg != nil && reg.IsKeyInUse(obj.Key)
		var alreadyOnS3 bool
		var lastAccessed time.Time
		var ec EvictionCandidate
		if idx != nil {
			if entry, ok := idx.Get(obj.Key); ok && entry != nil {
				alreadyOnS3 = entry.Tier == IndexTierBoth || entry.Tier == IndexTierS3
				ec = NewEvictionCandidateFromIndex(*entry, alreadyOnS3)
				if entry.LastAccessed > 0 {
					lastAccessed = time.Unix(entry.LastAccessed, 0)
				}
			}
		}
		if ec.Key == "" {
			ec = EvictionCandidate{Key: obj.Key, Size: obj.Size, Tier: IndexTierDisk, AlreadyOnS3: alreadyOnS3}
		}
		if lastAccessed.IsZero() {
			if localBackend != nil {
				if meta, exists, statErr := localBackend.Stat(ctx, obj.Key); statErr == nil && exists && meta != nil && meta.LastValidated > 0 {
					lastAccessed = time.Unix(meta.LastValidated, 0)
				}
			} else if fullPath != "" {
				if metaBytes, merr := os.ReadFile(fullPath + ".json"); merr == nil {
					var meta FileMeta
					if json.Unmarshal(metaBytes, &meta) == nil && meta.LastValidated > 0 {
						lastAccessed = time.Unix(meta.LastValidated, 0)
					}
				}
			}
		}
		if lastAccessed.IsZero() {
			lastAccessed = obj.LastModified
		}
		if ec.CreatedAt == 0 && !lastAccessed.IsZero() {
			ec.CreatedAt = lastAccessed.Unix()
		}
		ec.Size = obj.Size
		ec.LastAccessed = lastAccessed.Unix()
		ec.LastAccessedNano = lastAccessed.UnixNano()
		ec.AlreadyOnS3 = alreadyOnS3
		if hasCap && effectiveCap > 0 {
			ec.L1CapBytes = effectiveCap
		}

		cands = append(cands, l1Candidate{
			Key:            obj.Key,
			Path:           fullPath,
			Size:           obj.Size,
			LastModified:   obj.LastModified,
			LastAccessed:   lastAccessed,
			AlreadyOnS3:    alreadyOnS3,
			IsBeingWatched: inUse,
			EvCand:         ec,
		})
	}

	if len(cands) > 0 && scoringCtx != nil {
		evSlice := make([]EvictionCandidate, len(cands))
		for i := range cands {
			evSlice[i] = cands[i].EvCand
		}
		EnrichCandidatesWithScoringContext(evSlice, scoringCtx, l1Weights.TrailingAheadWindowHours, now)
		for i := range cands {
			cands[i].EvCand = evSlice[i]
		}
	}

	return cands, localTotalBytes, effectiveCap, hasCap, nil
}

func rankL1Candidates(evictCtx EvictionContext, list []l1Candidate, cfg *Config, weights *ScoringWeights, now time.Time) []l1Candidate {
	if len(list) <= 1 {
		return list
	}
	evCands := make([]EvictionCandidate, len(list))
	byKey := make(map[string]l1Candidate, len(list))
	for i, c := range list {
		evCands[i] = c.EvCand
		byKey[c.Key] = c
	}
	ranked := RankCandidates(evictCtx, evCands, activeEvictionPolicy(cfg), weights, now)
	out := make([]l1Candidate, 0, len(ranked))
	for _, sc := range ranked {
		if orig, ok := byKey[sc.Key]; ok {
			out = append(out, orig)
		}
	}
	if len(out) == len(list) {
		return out
	}
	return list
}

func reclaimLocalL1(ctx context.Context, opts l1ReclaimOptions, allCands []l1Candidate, localTotalBytes, effectiveCap int64, hasCap bool) (l1ReclaimResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	logPrefix := opts.LogPrefix
	if logPrefix == "" {
		logPrefix = "[L1Reclaim]"
	}
	analyticsReason := opts.AnalyticsReason
	if analyticsReason == "" {
		analyticsReason = "hybrid_demote"
	}

	now := time.Now().UTC()
	var capForWeights int64
	if hasCap {
		capForWeights = effectiveCap
	}
	l1Weights := DefaultL1ScoringWeightsForCapacity(capForWeights)

	inactive := make([]l1Candidate, 0, len(allCands))
	for _, c := range allCands {
		if !c.IsBeingWatched {
			inactive = append(inactive, c)
		}
	}
	inactive = rankL1Candidates(opts.EvictContext, inactive, opts.Config, &l1Weights, now)

	evCands := make([]EvictionCandidate, len(inactive))
	for i := range inactive {
		evCands[i] = inactive[i].EvCand
	}
	shadowPcts := ComputeShadowPercentiles(opts.EvictContext, evCands, &l1Weights, now)

	tieredStorage, _ := opts.Storage.(*TieredStorageBackend)
	localStorage, _ := opts.Storage.(*LocalStorageBackend)

	var observedFreed int64
	var freedBytes int64
	removedCount := 0
	removedKeys := make(map[string]bool)

	filterRemaining := func() []l1Candidate {
		if len(removedKeys) == 0 {
			return allCands
		}
		out := make([]l1Candidate, 0, len(allCands)-len(removedKeys))
		for _, c := range allCands {
			if !removedKeys[c.Key] {
				out = append(out, c)
			}
		}
		return out
	}

	buildResult := func() l1ReclaimResult {
		hasShortfall := (opts.BytesToFree > 0 && observedFreed < opts.BytesToFree) ||
			(opts.HasHardTarget && localTotalBytes > opts.HardTargetBytes)
		return l1ReclaimResult{
			Candidates:          filterRemaining(),
			RemainingLocalBytes: localTotalBytes,
			EffectiveCap:        effectiveCap,
			HasCap:              hasCap,
			RemovedCount:        removedCount,
			FreedBytes:          freedBytes,
			RemovedKeys:         removedKeys,
			HasHardShortfall:    hasShortfall,
		}
	}

	defer func() {
		if removedCount > 0 && opts.Index != nil {
			_ = opts.Index.Flush()
		}
	}()

	for _, cand := range inactive {
		inHardZone := (opts.BytesToFree > 0 && observedFreed < opts.BytesToFree) ||
			(opts.HasHardTarget && localTotalBytes > opts.HardTargetBytes)
		inSpecZone := !inHardZone && opts.HasSpecTarget && localTotalBytes > opts.SpecTargetBytes
		if !inHardZone && !inSpecZone {
			break
		}
		if err := ctx.Err(); err != nil {
			return buildResult(), err
		}
		if opts.Registry != nil && opts.Registry.IsKeyInUse(cand.Key) {
			continue
		}

		allowLocalFallback := inHardZone && opts.Urgency == l1ReclaimHardDeficit
		backedOnS3 := cand.AlreadyOnS3
		var localMeta FileMeta
		hasMeta := false

		var reclaimApp *App
		if opts.Registry != nil {
			reclaimApp = opts.Registry.runtimeApp()
		}
		if reclaimApp == nil && opts.Index != nil {
			reclaimApp = opts.Index.runtimeApp()
		}
		if reclaimApp == nil && opts.Demoter != nil {
			reclaimApp = opts.Demoter.runtimeApp()
		}
		if reclaimApp == nil && tieredStorage != nil {
			reclaimApp = tieredStorage.runtimeApp()
		}
		if reclaimApp == nil && localStorage != nil {
			reclaimApp = localStorage.runtimeApp()
		}
		if !backedOnS3 && tieredStorage != nil && tieredStorage.S3() != nil {
			if !reclaimApp.isS3Healthy() {
				if !allowLocalFallback {
					return buildResult(), ErrStorageCircuitOpen
				}
				log.Printf("%s S3 circuit open during hard L1 reclaim; evicting local un-backed %s (%.2f MB) without S3 upload",
					logPrefix, cand.Key, float64(cand.Size)/(1024*1024))
			} else {
				if _, existsInS3, s3StatErr := tieredStorage.S3().Stat(ctx, cand.Key); s3StatErr == nil && existsInS3 {
					backedOnS3 = true
					if opts.Index != nil {
						opts.Index.MarkAddedToTier(cand.Key, IndexTierS3)
					}
				} else {
					if tieredStorage.Local() != nil && filepath.Clean(tieredStorage.Local().cacheDir) == filepath.Clean(filepath.Dir(cand.Path)) {
						if m, exists, statErr := tieredStorage.Local().Stat(ctx, cand.Key); statErr == nil && exists && m != nil {
							localMeta = *m
							hasMeta = true
						}
					}
					if !hasMeta && cand.Path != "" {
						if metaBytes, merr := os.ReadFile(cand.Path + ".json"); merr == nil {
							if json.Unmarshal(metaBytes, &localMeta) == nil {
								hasMeta = true
							}
						}
					}
					if !hasMeta {
						if allowLocalFallback {
							localMeta = FileMeta{TotalSize: cand.Size, Completed: true}
							hasMeta = true
						} else {
							continue
						}
					}
					if cand.Path == "" || !FileExists(cand.Path) {
						if !FileExists(cand.Path) {
							localTotalBytes -= cand.Size
							if localTotalBytes < 0 {
								localTotalBytes = 0
							}
							observedFreed += cand.Size
							removedKeys[cand.Key] = true
						}
						continue
					}

					var uerr error
					if opts.Demoter != nil {
						opts.Demoter.startActiveTransfer(cand.Key, localMeta.URL, cand.Size, "demote")
						log.Printf("%s Demoting %s (%.2f MB, lastAccessed=%s) from L1 disk to S3...",
							logPrefix, cand.Key, float64(cand.Size)/(1024*1024), cand.LastAccessed.Format(time.RFC3339))
						uerr = tieredStorage.S3().UploadFromFileWithProgress(
							WithS3TransferLabel(ctx, "Demote"),
							cand.Key,
							cand.Path,
							localMeta,
							func(stage string, done, total int) {
								opts.Demoter.updateActiveTransfer(cand.Key, stage, done, total)
							},
						)
						opts.Demoter.finishActiveTransfer(cand.Key)
					} else {
						opCtx, opCancel := context.WithTimeout(ctx, 10*time.Minute)
						log.Printf("%s Demoting %s (%.2f MB, lastAccessed=%s) from L1 disk to S3...",
							logPrefix, cand.Key, float64(cand.Size)/(1024*1024), cand.LastAccessed.Format(time.RFC3339))
						uerr = tieredStorage.S3().UploadFromFile(
							WithS3TransferLabel(opCtx, "Demote"),
							cand.Key,
							cand.Path,
							localMeta,
						)
						opCancel()
					}

					if uerr != nil {
						if ctx.Err() != nil {
							return buildResult(), ctx.Err()
						}
						if !allowLocalFallback {
							log.Printf("%s S3 upload failed for %s during demotion; preserving local L1 copy: %v",
								logPrefix, cand.Key, uerr)
							return buildResult(), uerr
						}
						log.Printf("%s Warning: S3 demotion failed for %s during hard L1 reclaim (%v); evicting local copy anyway to reclaim disk space",
							logPrefix, cand.Key, uerr)
					} else {
						backedOnS3 = true
						if opts.Index != nil {
							if _, exists := opts.Index.Get(cand.Key); !exists {
								opts.Index.RecordCommitForTier(cand.Key, localMeta, IndexTierBoth)
							} else {
								opts.Index.MarkAddedToTier(cand.Key, IndexTierS3)
							}
						}
					}
				}

				if opts.Registry != nil && opts.Registry.IsKeyInUse(cand.Key) {
					log.Printf("%s Keeping local L1 copy of %s after S3 check/upload (active reader opened mid-upload)", logPrefix, cand.Key)
					continue
				}
			}
		} else if backedOnS3 {
			log.Printf("%s Evicting local L1 copy of %s (%.2f MB, lastAccessed=%s, already backed on S3)",
				logPrefix, cand.Key, float64(cand.Size)/(1024*1024), cand.LastAccessed.Format(time.RFC3339))
		}

		// Atomic local unlink gated so concurrent removers never double-decrement TotalCacheSize or metrics.
		var removed bool
		var delErr error
		if backedOnS3 {
			removed, delErr = unlinkBackedL1Asset(
				ctx, tieredStorage, localStorage, opts.Registry, opts.Index,
				cand.Key, cand.Path, cand.Size, cand.LastAccessed, analyticsReason,
			)
		} else {
			if tieredStorage != nil && resolveLocalBackendForDir(tieredStorage, filepath.Dir(cand.Path)) != nil {
				removed, delErr = tieredStorage.DeleteLocalIfPresent(ctx, cand.Key)
			} else if localStorage != nil && resolveLocalBackendForDir(localStorage, filepath.Dir(cand.Path)) != nil {
				removed, delErr = localStorage.DeleteIfPresent(ctx, cand.Key)
			} else {
				removed, delErr = removeLocalCacheFile(cand.Path)
			}
		}
		if delErr != nil {
			log.Printf("%s Failed to remove local L1 file %s: %v", logPrefix, cand.Key, delErr)
			continue
		}
		if !removed {
			localTotalBytes -= cand.Size
			if localTotalBytes < 0 {
				localTotalBytes = 0
			}
			observedFreed += cand.Size
			removedKeys[cand.Key] = true
			continue
		}

		if !backedOnS3 {
			if opts.Registry != nil {
				opts.Registry.UpdateSize(-cand.Size)
			}

			if opts.Index != nil {
				var entrySnap CacheIndexEntry
				if ent, ok := opts.Index.Get(cand.Key); ok && ent != nil {
					entrySnap = cloneIndexEntry(ent)
				} else {
					entrySnap = CacheIndexEntry{
						Key:          cand.Key,
						Size:         cand.Size,
						Tier:         IndexTierDisk,
						CreatedAt:    cand.LastAccessed.Unix(),
						LastAccessed: cand.LastAccessed.Unix(),
					}
				}
				opts.Index.MarkRemovedFromTier(cand.Key, IndexTierDisk)
				opts.Index.RecordCapacityEviction(1, cand.Size)
				if ca := reclaimApp.runtimeCacheAnalytics(); ca != nil {
					ca.RecordEviction(entrySnap, "l1_capacity", shadowPcts[cand.Key])
				}
			} else if ca := reclaimApp.runtimeCacheAnalytics(); ca != nil {
				ca.RecordEviction(CacheIndexEntry{
					Key:          cand.Key,
					Size:         cand.Size,
					Tier:         IndexTierDisk,
					CreatedAt:    cand.LastAccessed.Unix(),
					LastAccessed: cand.LastAccessed.Unix(),
				}, "l1_capacity", shadowPcts[cand.Key])
			}
		}

		localTotalBytes -= cand.Size
		if localTotalBytes < 0 {
			localTotalBytes = 0
		}
		observedFreed += cand.Size
		freedBytes += cand.Size
		removedCount++
		removedKeys[cand.Key] = true

		log.Printf("%s Removed local L1 copy of %s (freed %.2f MB, remaining L1=%.2f GB)",
			logPrefix, cand.Key, float64(cand.Size)/(1024*1024), float64(localTotalBytes)/(1024*1024*1024))
	}

	return buildResult(), nil
}
