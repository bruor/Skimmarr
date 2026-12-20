package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

// CanAdmitToDiskL1 decides whether an incoming item of totalSize bytes can be admitted to the persistent
// CACHE_DIR (TierDisk) in disk mode without violating CACHE_MAX_ITEM_PCT, evicting active/pinned files,
// or breaching CACHE_MAX_BYTES / EffectiveCacheMinDiskFreeBytes. Otherwise callers route to TierTmp.
func (r *CacheRegistry) CanAdmitToDiskL1(totalSize int64) (bool, string) {
	return r.canAdmitToL1(totalSize, true)
}

// CanAdmitToHybridL1 decides whether an incoming item can be admitted to CACHE_DIR in hybrid mode
// using only unallocated L1 headroom (without forcing eviction of warm L1 items or active viewers).
// Items not admitted bypass cleanly to TierS3.
func (r *CacheRegistry) CanAdmitToHybridL1(totalSize int64) (bool, string) {
	return r.canAdmitToL1(totalSize, false)
}

func (r *CacheRegistry) canAdmitToL1(totalSize int64, allowEviction bool) (bool, string) {
	if GlobalConfig == nil {
		return true, ""
	}
	if !GlobalConfig.UsesCacheDir() {
		return false, "cache_dir_disabled"
	}
	if !IsNASHealthy() {
		return false, "nas_circuit_open"
	}
	if totalSize <= 0 {
		if !allowEviction {
			return false, "unknown_size_bypass"
		}
		return true, ""
	}

	cacheDir := GlobalConfig.GetCacheDir()
	snap := r.snapshotL1DiskState(cacheDir, nil)
	minDiskFree := EffectiveCacheMinDiskFreeBytes(GlobalConfig, GetStorageTopology())
	freeSpace, spaceErr := queryDiskFreeSpace(cacheDir)
	hasSpaceInfo := spaceErr == nil

	maxBytes := GlobalConfig.GetCacheMaxBytes()
	maxItemPct := GlobalConfig.GetCacheMaxItemPct()
	effectiveCap, hasCap := computeEffectiveL1CapBytes(maxBytes, minDiskFree, snap.onDiskL1Bytes(), freeSpace, hasSpaceInfo)
	if hasCap && effectiveCap > 0 && maxItemPct > 0 {
		maxItemBytes := int64(math.Round(float64(effectiveCap) * float64(maxItemPct) / 100.0))
		if totalSize > maxItemBytes {
			return false, fmt.Sprintf("item %d bytes exceeds CACHE_MAX_ITEM_PCT limit (%d%% of %d = %d bytes)",
				totalSize, maxItemPct, effectiveCap, maxItemBytes)
		}
	}

	if maxBytes > 0 {
		committedL1 := snap.PinnedL1Bytes
		if !allowEviction {
			committedL1 += snap.InactiveEvictableBytes
		}
		if committedL1+totalSize > maxBytes {
			return false, fmt.Sprintf("L1 occupancy (%d) + item (%d) exceeds CACHE_MAX_BYTES (%d) (allowEviction=%v, inactive=%d)",
				committedL1, totalSize, maxBytes, allowEviction, snap.InactiveEvictableBytes)
		}
	}

	if hasSpaceInfo {
		var required uint64
		if totalSize > 0 {
			required += uint64(totalSize)
		}
		if snap.UnwrittenActiveL1Bytes > 0 {
			required += uint64(snap.UnwrittenActiveL1Bytes)
		}
		if minDiskFree > 0 {
			required += uint64(minDiskFree)
		}
		maxAvailable := freeSpace
		if allowEviction && snap.InactiveEvictableBytes > 0 {
			if freeSpace > math.MaxUint64-uint64(snap.InactiveEvictableBytes) {
				maxAvailable = math.MaxUint64
			} else {
				maxAvailable += uint64(snap.InactiveEvictableBytes)
			}
		}
		if maxAvailable < required {
			return false, fmt.Sprintf("insufficient L1 disk space (available %d < required %d, allowEviction=%v)",
				maxAvailable, required, allowEviction)
		}
	}

	return true, ""
}

type backedL1Candidate struct {
	Name         string
	Path         string
	Size         int64
	LastAccessed time.Time
	AlreadyOnS3  bool
}

type l1DiskSnapshot struct {
	PinnedL1Bytes          int64
	InactiveEvictableBytes int64
	UnwrittenActiveL1Bytes int64
	InactiveBackedBytes    int64
	BackedCandidates       []backedL1Candidate
	InactiveCandidates     []backedL1Candidate
}

func (s l1DiskSnapshot) onDiskL1Bytes() int64 {
	writtenPinned := s.PinnedL1Bytes - s.UnwrittenActiveL1Bytes
	if writtenPinned < 0 {
		writtenPinned = 0
	}
	return writtenPinned + s.InactiveEvictableBytes
}

func (r *CacheRegistry) snapshotL1DiskState(cacheDir string, idx *CacheIndex) l1DiskSnapshot {
	var snap l1DiskSnapshot
	activeKeys := make(map[string]bool)
	var activeFiles []*FileCacheState
	if r != nil {
		r.Lock.RLock()
		activeFiles = make([]*FileCacheState, 0, len(r.Files))
		for k, f := range r.Files {
			activeKeys[k] = true
			if f != nil {
				activeFiles = append(activeFiles, f)
			}
		}
		for _, conn := range r.Connections {
			if conn != nil && conn.Key != "" {
				activeKeys[conn.Key] = true
			}
		}
		r.Lock.RUnlock()
	}

	pinnedHandled := make(map[string]bool)
	stagedBytes := make(map[string]int64)

	if entries, err := os.ReadDir(cacheDir); err == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if isAuxiliaryCacheFile(name) {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				continue
			}
			if filepath.Ext(name) == ".staging" {
				baseKey := strings.TrimSuffix(name, ".staging")
				stagedBytes[baseKey] = info.Size()
				continue
			}
			if activeKeys[name] {
				snap.PinnedL1Bytes += info.Size()
				pinnedHandled[name] = true
				continue
			}

			sz := info.Size()
			snap.InactiveEvictableBytes += sz
			fullPath := filepath.Join(cacheDir, name)
			var lastAccessed time.Time
			alreadyOnS3 := false
			if idx != nil {
				if idxEntry, ok := idx.Get(name); ok && idxEntry != nil {
					if idxEntry.Tier == IndexTierBoth || idxEntry.Tier == IndexTierS3 {
						alreadyOnS3 = true
					}
					if idxEntry.LastAccessed > 0 {
						lastAccessed = time.Unix(idxEntry.LastAccessed, 0)
					}
				}
			}
			if lastAccessed.IsZero() {
				if metaBytes, merr := os.ReadFile(fullPath + ".json"); merr == nil {
					var meta FileMeta
					if json.Unmarshal(metaBytes, &meta) == nil && meta.LastValidated > 0 {
						lastAccessed = time.Unix(meta.LastValidated, 0)
					}
				}
			}
			if lastAccessed.IsZero() {
				lastAccessed = info.ModTime()
			}
			cand := backedL1Candidate{
				Name:         name,
				Path:         fullPath,
				Size:         sz,
				LastAccessed: lastAccessed,
				AlreadyOnS3:  alreadyOnS3,
			}
			snap.InactiveCandidates = append(snap.InactiveCandidates, cand)
			if alreadyOnS3 {
				snap.InactiveBackedBytes += sz
				snap.BackedCandidates = append(snap.BackedCandidates, cand)
			}
		}
	}

	for _, f := range activeFiles {
		f.Lock.Lock()
		key := f.Key
		isMat := f.DiskMaterialized
		isYield := f.IsYielding
		totalSz := f.TotalSize
		tier := f.targetTierLocked()
		cm := f.ChunkManager
		f.Lock.Unlock()

		if isYield || tier != TierDisk || totalSz <= 0 || pinnedHandled[key] {
			continue
		}
		snap.PinnedL1Bytes += totalSz
		if cm != nil && cm.TargetName() == "nas" {
			rem := totalSz - stagedBytes[key]
			if rem > 0 {
				snap.UnwrittenActiveL1Bytes += rem
			}
		} else if isMat {
			downloaded := atomic.LoadInt64(&f.TotalBytesDownloaded)
			if rem := totalSz - downloaded; rem > 0 {
				snap.UnwrittenActiveL1Bytes += rem
			}
		} else {
			snap.UnwrittenActiveL1Bytes += totalSz
		}
	}

	return snap
}

// AdmitToHybridL1 decides whether an incoming item can enter persistent CACHE_DIR in hybrid mode.
// When L1 headroom is tight, inactive local copies already safely backed on S3 (Tier=="both")
// are instantly unlinked so the incoming item lands on Disk without S3 wait. If pure Disk-only
// files still block admission of an L1-eligible item, the current stream bypasses cleanly to
// TierS3 while HybridDemoter is nudged asynchronously to clear one item's worth of headroom.
func (r *CacheRegistry) AdmitToHybridL1(totalSize int64) (bool, string) {
	return r.AdmitToHybridL1WithContext(totalSize, "", "", "", VODMetadata{})
}

// AdmitToHybridL1WithContext evaluates hard physical bounds, optional Unified v2 L1 admission
// scoring (when origin, media type, or Dispatcharr VOD URL context is supplied), and instant
// <1ms reclaim of pre-staged Tier=="both" local copies up to 100% of effectiveCap.
func (r *CacheRegistry) AdmitToHybridL1WithContext(totalSize int64, key, targetURL, origin string, meta VODMetadata) (bool, string) {
	if r == nil {
		return (*CacheRegistry)(nil).CanAdmitToHybridL1(totalSize)
	}

	idx := getGlobalCacheIndex()
	admit, shouldNudge, flushedNeeded, reason := r.tryAdmitHybridL1Locked(totalSize, key, targetURL, origin, meta, idx)
	if flushedNeeded && idx != nil {
		_ = idx.Flush()
	}
	if demoter := getGlobalHybridDemoter(); demoter != nil && (demoter.registry == nil || demoter.registry == r) {
		if !admit && shouldNudge {
			log.Printf("[Admission] Nudging HybridDemoter for %.2f MB L1 headroom (%s)", float64(totalSize)/(1024*1024), reason)
			demoter.RequestHeadroom(totalSize)
		} else if flushedNeeded {
			demoter.TriggerLifecycleScan()
		}
	}
	return admit, reason
}

func (r *CacheRegistry) tryAdmitHybridL1Locked(totalSize int64, key, targetURL, origin string, meta VODMetadata, idx *CacheIndex) (admit bool, shouldNudge bool, flushIndex bool, reason string) {
	r.hybridAdmitMu.Lock()
	defer r.hybridAdmitMu.Unlock()

	if GlobalConfig == nil {
		return true, false, false, ""
	}
	if !GlobalConfig.UsesCacheDir() {
		return false, false, false, "cache_dir_disabled"
	}
	if !IsNASHealthy() {
		return false, false, false, "nas_circuit_open"
	}
	if totalSize <= 0 {
		return false, false, false, "unknown_size_bypass"
	}

	cacheDir := GlobalConfig.GetCacheDir()
	snap := r.snapshotL1DiskState(cacheDir, idx)
	minDiskFree := EffectiveCacheMinDiskFreeBytes(GlobalConfig, GetStorageTopology())
	freeSpace, spaceErr := queryDiskFreeSpace(cacheDir)
	hasSpaceInfo := spaceErr == nil

	maxBytes := GlobalConfig.GetCacheMaxBytes()
	maxItemPct := GlobalConfig.GetCacheMaxItemPct()
	effectiveCap, hasCap := computeEffectiveL1CapBytes(maxBytes, minDiskFree, snap.onDiskL1Bytes(), freeSpace, hasSpaceInfo)
	if hasCap && effectiveCap > 0 && maxItemPct > 0 {
		maxItemBytes := int64(math.Round(float64(effectiveCap) * float64(maxItemPct) / 100.0))
		if totalSize > maxItemBytes {
			return false, false, false, fmt.Sprintf("item %d bytes exceeds CACHE_MAX_ITEM_PCT limit (%d%% of %d = %d bytes)",
				totalSize, maxItemPct, effectiveCap, maxItemBytes)
		}
	}
	if hasCap && effectiveCap > 0 && totalSize > effectiveCap {
		if maxBytes > 0 && effectiveCap == maxBytes {
			return false, false, false, fmt.Sprintf("item %d bytes exceeds CACHE_MAX_BYTES (%d)", totalSize, maxBytes)
		}
		return false, false, false, fmt.Sprintf("item %d bytes exceeds effective L1 capacity (%d)", totalSize, effectiveCap)
	}

	var needForMaxBytes int64
	if maxBytes > 0 {
		committedL1 := snap.PinnedL1Bytes + snap.InactiveEvictableBytes
		if committedL1+totalSize > maxBytes {
			needForMaxBytes = (committedL1 + totalSize) - maxBytes
		}
	}

	var needForDiskFree int64
	var required uint64
	if hasSpaceInfo {
		if totalSize > 0 {
			required += uint64(totalSize)
		}
		if snap.UnwrittenActiveL1Bytes > 0 {
			required += uint64(snap.UnwrittenActiveL1Bytes)
		}
		if minDiskFree > 0 {
			required += uint64(minDiskFree)
		}
		if freeSpace < required {
			needForDiskFree = int64(required - freeSpace)
		}
	}

	bytesNeeded := needForMaxBytes
	if needForDiskFree > bytesNeeded {
		bytesNeeded = needForDiskFree
	}
	if bytesNeeded <= 0 {
		return true, false, false, ""
	}

	// Free-space + marginal victim scoring gate (only evaluated when L1 must displace residents).
	nowUTC := time.Now().UTC()
	l1Weights := DefaultL1ScoringWeights()
	policy := activeEvictionPolicy(GlobalConfig)
	useAdmissionGate := policy == "scored" && hasCap && effectiveCap > 0 &&
		(origin != "" || meta.MediaType != "" || strings.Contains(targetURL, "/proxy/vod/"))
	var scoringCtx *ScoringContext
	if idx != nil {
		scoringCtx = idx.SnapshotScoringContext()
	}
	var admitScore float64
	if useAdmissionGate {
		mt := normalizeMediaType(meta.MediaType)
		if mt == "" {
			mt = inferFallbackMediaType(targetURL)
		}
		cand := EvictionCandidate{
			Key:            key,
			Size:           totalSize,
			OriginSource:   origin,
			MediaType:      mt,
			Title:          meta.Title,
			ReleaseYear:    meta.Year,
			AirDate:        meta.AirDate,
			CatalogAddedAt: meta.CatalogAddedAt,
			SeriesID:       meta.SeriesID,
			SeriesName:     meta.SeriesName,
			SeasonNumber:   meta.SeasonNumber,
			EpisodeNumber:  meta.EpisodeNumber,
			L1CapBytes:     effectiveCap,
		}
		cands := []EvictionCandidate{cand}
		EnrichCandidatesWithScoringContext(cands, scoringCtx, l1Weights.TrailingAheadWindowHours, nowUTC)
		admitScore = ScoreL1Admission(cands[0], effectiveCap, l1Weights, nowUTC)
	}

	rankInactiveCandidates := func(cands []backedL1Candidate, evictCtx EvictionContext) ([]backedL1Candidate, []ScoredCandidate) {
		evCands := make([]EvictionCandidate, 0, len(cands))
		byName := make(map[string]backedL1Candidate, len(cands))
		for _, bc := range cands {
			byName[bc.Name] = bc
			var ec EvictionCandidate
			if idx != nil {
				if ent, ok := idx.Get(bc.Name); ok && ent != nil {
					ec = NewEvictionCandidateFromIndex(*ent, bc.AlreadyOnS3)
				}
			}
			if ec.Key == "" {
				tier := IndexTierDisk
				if bc.AlreadyOnS3 {
					tier = IndexTierBoth
				}
				ec = EvictionCandidate{Key: bc.Name, Size: bc.Size, Tier: tier, AlreadyOnS3: bc.AlreadyOnS3}
			}
			ec.Size = bc.Size
			ec.LastAccessed = bc.LastAccessed.Unix()
			ec.LastAccessedNano = bc.LastAccessed.UnixNano()
			ec.AlreadyOnS3 = bc.AlreadyOnS3
			if hasCap && effectiveCap > 0 {
				ec.L1CapBytes = effectiveCap
			}
			evCands = append(evCands, ec)
		}
		EnrichCandidatesWithScoringContext(evCands, scoringCtx, l1Weights.TrailingAheadWindowHours, nowUTC)
		ranked := RankCandidates(evictCtx, evCands, policy, &l1Weights, nowUTC)
		reordered := make([]backedL1Candidate, 0, len(ranked))
		for _, sc := range ranked {
			if orig, ok := byName[sc.Key]; ok {
				reordered = append(reordered, orig)
			}
		}
		if len(reordered) == len(cands) {
			return reordered, ranked
		}
		return cands, ranked
	}

	// Instant synchronous reclaim of inactive local copies already safely backed on S3.
	var reclaimed int64
	reclaimedCount := 0
	var reclaimedKeys map[string]bool
	if idx != nil && IsS3Healthy() && snap.InactiveBackedBytes >= bytesNeeded && len(snap.BackedCandidates) > 0 {
		if len(snap.BackedCandidates) > 1 || useAdmissionGate {
			reordered, rankedBacked := rankInactiveCandidates(snap.BackedCandidates, EvictCtxL1Reclaim)
			snap.BackedCandidates = reordered
			if useAdmissionGate {
				if ok, _, gateReason := ShouldAdmitToL1AgainstVictims(admitScore, bytesNeeded, rankedBacked, l1Weights.L1AdmissionMargin); !ok {
					return false, false, false, gateReason
				}
			}
		}
		tieredStorage, _ := GlobalStorage.(*TieredStorageBackend)
		for _, cand := range snap.BackedCandidates {
			if reclaimed >= bytesNeeded {
				break
			}
			if r.IsKeyInUse(cand.Name) {
				continue
			}
			curEntry, ok := idx.Get(cand.Name)
			if !ok || (curEntry.Tier != IndexTierBoth && curEntry.Tier != IndexTierS3) {
				continue
			}
			var delErr error
			if tieredStorage != nil && tieredStorage.Local() != nil {
				delErr = tieredStorage.DeleteLocal(context.Background(), cand.Name)
			} else {
				delErr = os.Remove(cand.Path)
				_ = os.Remove(cand.Path + ".json")
			}
			if delErr != nil && !os.IsNotExist(delErr) {
				log.Printf("[Admission] Failed instant Tier=both reclaim of %s: %v", cand.Name, delErr)
				continue
			}
			r.UpdateSize(-cand.Size)
			idx.MarkAddedToTier(cand.Name, IndexTierS3)
			idx.MarkRemovedFromTier(cand.Name, IndexTierDisk)
			idx.RecordDemotionDiskToS3(1, cand.Size)
			idx.MarkDemoted(cand.Name)
			if ca := getCacheAnalytics(); ca != nil {
				demEntry := *curEntry
				demEntry.Tier = IndexTierS3
				ca.RecordDemotion(demEntry, IndexTierDisk, IndexTierS3, "l1_reclaim")
			}
			if reclaimedKeys == nil {
				reclaimedKeys = make(map[string]bool)
			}
			reclaimedKeys[cand.Name] = true
			reclaimed += cand.Size
			reclaimedCount++
			log.Printf("[Admission] Instant Tier=both reclaim of %s (%.2f MB)", cand.Name, float64(cand.Size)/(1024*1024))
		}
		if reclaimed >= bytesNeeded {
			diskOK := true
			if needForDiskFree > 0 {
				if fsSpace, spaceErr := queryDiskFreeSpace(cacheDir); spaceErr == nil && fsSpace < required {
					diskOK = false
					freeSpace = fsSpace
				}
			}
			if diskOK {
				log.Printf("[Admission] Instantly reclaimed %d Tier=both local file(s) (%d bytes) for incoming %d-byte hybrid L1 item",
					reclaimedCount, reclaimed, totalSize)
				return true, false, reclaimedCount > 0, ""
			}
		}
	}

	remainingInactive := snap.InactiveEvictableBytes - reclaimed
	if remainingInactive < 0 {
		remainingInactive = 0
	}
	if useAdmissionGate && hasCap && remainingInactive > 0 && len(snap.InactiveCandidates) > 0 {
		remCands := snap.InactiveCandidates
		if len(reclaimedKeys) > 0 {
			remCands = make([]backedL1Candidate, 0, len(snap.InactiveCandidates))
			for _, c := range snap.InactiveCandidates {
				if !reclaimedKeys[c.Name] {
					remCands = append(remCands, c)
				}
			}
		}
		remNeed := bytesNeeded - reclaimed
		if remNeed > 0 && len(remCands) > 0 {
			_, rankedAll := rankInactiveCandidates(remCands, EvictCtxL1Demote)
			if ok, _, gateReason := ShouldAdmitToL1AgainstVictims(admitScore, remNeed, rankedAll, l1Weights.L1AdmissionMargin); !ok {
				return false, false, reclaimedCount > 0, gateReason
			}
		}
	}

	committedL1 := snap.PinnedL1Bytes + remainingInactive
	if maxBytes > 0 && committedL1+totalSize > maxBytes {
		reason = fmt.Sprintf("L1 occupancy (%d) + item (%d) exceeds CACHE_MAX_BYTES (%d) (allowEviction=false, inactive=%d)",
			committedL1, totalSize, maxBytes, remainingInactive)
	} else if hasSpaceInfo {
		reason = fmt.Sprintf("insufficient L1 disk space (available %d < required %d, allowEviction=false)",
			freeSpace, required)
	} else {
		reason = "L1 capacity unavailable"
	}

	shouldNudge = hasCap && remainingInactive > 0
	return false, shouldNudge, reclaimedCount > 0, reason
}

func isAuxiliaryCacheFile(name string) bool {
	if strings.HasPrefix(name, "s3_index.json") || strings.HasPrefix(name, "cache_index.json") {
		return true
	}
	ext := filepath.Ext(name)
	return ext == ".json" || ext == ".part" || ext == ".staging"
}

func (r *CacheRegistry) UpdateSize(delta int64) {
	for {
		cur := atomic.LoadInt64(&r.TotalCacheSize)
		next := cur + delta
		if next < 0 {
			next = 0
		}
		if atomic.CompareAndSwapInt64(&r.TotalCacheSize, cur, next) {
			return
		}
	}
}

func (r *CacheRegistry) GetTotalCacheSize() int64 {
	return atomic.LoadInt64(&r.TotalCacheSize)
}

func (r *CacheRegistry) PreEvict(incomingSizeBytes int64) {
	if (GlobalConfig != nil && !GlobalConfig.UsesCacheDir()) || !IsNASHealthy() {
		return
	}
	r.Lock.Lock()
	if r.Evicting {
		r.pendingEvict = true
		r.Lock.Unlock()
		return
	}

	r.Evicting = true
	r.pendingEvict = false
	files := make([]*FileCacheState, 0, len(r.Files))
	activeKeys := make(map[string]bool, len(r.Files)+len(r.Connections))
	for k, f := range r.Files {
		activeKeys[k] = true
		if f != nil {
			files = append(files, f)
		}
	}
	for _, conn := range r.Connections {
		if conn != nil && conn.Key != "" {
			activeKeys[conn.Key] = true
		}
	}
	r.Lock.Unlock()

	var unwrittenActiveBytes int64
	for _, f := range files {
		f.Lock.Lock()
		isMat := f.DiskMaterialized
		isYield := f.IsYielding
		totalSz := f.TotalSize
		tier := f.targetTierLocked()
		f.Lock.Unlock()
		if isMat && !isYield && tier == TierDisk && totalSz > 0 {
			downloaded := atomic.LoadInt64(&f.TotalBytesDownloaded)
			if rem := totalSz - downloaded; rem > 0 {
				unwrittenActiveBytes += rem
			}
		}
	}

	totalPending := incomingSizeBytes + unwrittenActiveBytes
	currentSize := atomic.LoadInt64(&r.TotalCacheSize)
	cacheDir := GlobalConfig.GetCacheDir()

	// Calculate how much space we need to free based on cache limit if incoming + unwritten active bytes are added
	var cacheBytesToFree int64
	maxBytes := GlobalConfig.GetCacheMaxBytes()
	minDiskFree := EffectiveCacheMinDiskFreeBytes(GlobalConfig, GetStorageTopology())
	if maxBytes > 0 && (currentSize+totalPending) > maxBytes {
		cacheBytesToFree = (currentSize + totalPending) - maxBytes
	}

	// Calculate how much space we need to free based on disk space limit
	var diskBytesToFree int64
	var freeSpace uint64
	if minDiskFree > 0 {
		var spaceErr error
		freeSpace, spaceErr = GetDiskFreeSpace(cacheDir)
		if spaceErr == nil {
			requiredFree := uint64(totalPending) + uint64(minDiskFree)
			if freeSpace < requiredFree {
				diskBytesToFree = int64(requiredFree - freeSpace)
			}
		}
	}

	bytesToFree := cacheBytesToFree
	if diskBytesToFree > bytesToFree {
		bytesToFree = diskBytesToFree
	}

	if bytesToFree <= 0 {
		r.Lock.Lock()
		reRun := r.pendingEvict
		r.pendingEvict = false
		r.Evicting = false
		r.Lock.Unlock()
		if reRun {
			r.PreEvict(0)
		}
		return
	}

	// Fast in-memory pre-flight estimate via CacheIndex (avoids synchronous os.ReadDir on playback hot path)
	var availableFreeable int64
	if idx := getGlobalCacheIndex(); idx != nil {
		for _, e := range idx.SnapshotEntries() {
			if (e.Tier == IndexTierDisk || e.Tier == IndexTierBoth) && !activeKeys[e.Key] && e.Size > 0 {
				availableFreeable += e.Size
			}
		}
	} else {
		availableFreeable = currentSize
	}

	if availableFreeable < bytesToFree {
		log.Printf("[Evictor] WARNING: Cache pre-flight check required %.2f MB, but only %.2f MB of inactive files are available.",
			float64(bytesToFree)/(1024*1024), float64(availableFreeable)/(1024*1024))
	}

	log.Printf("[Evictor] Fast pre-flight check passed. Spawning background evictor for incoming file (%.2f MB, active unwritten: %.2f MB). Cache size: %.2f GB (limit: %.2f GB), Free Disk Space: %.2f GB (min: %.2f GB). Need to free %.2f MB.",
		float64(incomingSizeBytes)/(1024*1024),
		float64(unwrittenActiveBytes)/(1024*1024),
		float64(currentSize)/(1024*1024*1024), float64(maxBytes)/(1024*1024*1024),
		float64(freeSpace)/(1024*1024*1024), float64(minDiskFree)/(1024*1024*1024),
		float64(bytesToFree)/(1024*1024))

	// Launch file deletions asynchronously in a background thread to prevent blocking HTTP handler/stream start
	go func() {
		r.evictInactiveFiles(bytesToFree)
		r.Lock.Lock()
		reRun := r.pendingEvict
		r.pendingEvict = false
		r.Evicting = false
		r.Lock.Unlock()
		if reRun {
			r.PreEvict(0)
		}
	}()
}

func (r *CacheRegistry) evictInactiveFiles(bytesToFree int64) {
	if GlobalConfig == nil {
		return
	}
	cacheDir := GlobalConfig.GetCacheDir()
	if cacheDir == "" {
		return
	}

	// Collect completed files in cache directory
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		log.Printf("[Evictor] Error reading cache directory: %v", err)
		return
	}

	idx := getGlobalCacheIndex()

	type fileInfo struct {
		Name        string
		Path        string
		Size        int64
		AccessTime  time.Time
		AlreadyOnS3 bool
	}

	var files []fileInfo
	var evCands []EvictionCandidate
	candByFile := make(map[string]fileInfo)

	for _, entry := range entries {
		if entry.IsDir() || isAuxiliaryCacheFile(entry.Name()) {
			continue
		}
		path := filepath.Join(cacheDir, entry.Name())
		info, err := entry.Info()
		if err != nil {
			continue
		}

		var lastAccess time.Time
		var alreadyOnS3 bool
		var idxEnt CacheIndexEntry
		hasIdxEnt := false
		if idx != nil {
			if indexEntry, ok := idx.Get(entry.Name()); ok && indexEntry != nil {
				idxEnt = *indexEntry
				hasIdxEnt = true
				alreadyOnS3 = indexEntry.Tier == IndexTierBoth || indexEntry.Tier == IndexTierS3
				if indexEntry.LastAccessed > 0 {
					lastAccess = time.Unix(indexEntry.LastAccessed, 0)
				}
			}
		}

		// Fall back to sidecar metadata JSON LastValidated, then filesystem ModTime.
		if lastAccess.IsZero() {
			metaPath := path + ".json"
			if metaBytes, merr := os.ReadFile(metaPath); merr == nil {
				var meta FileMeta
				if json.Unmarshal(metaBytes, &meta) == nil && meta.LastValidated > 0 {
					lastAccess = time.Unix(meta.LastValidated, 0)
				}
			}
		}
		if lastAccess.IsZero() {
			lastAccess = info.ModTime()
		}

		fi := fileInfo{
			Name:        entry.Name(),
			Path:        path,
			Size:        info.Size(),
			AccessTime:  lastAccess,
			AlreadyOnS3: alreadyOnS3,
		}
		files = append(files, fi)
		candByFile[fi.Name] = fi

		var ec EvictionCandidate
		if hasIdxEnt {
			ec = NewEvictionCandidateFromIndex(idxEnt, alreadyOnS3)
			ec.Size = fi.Size
		} else {
			ec = EvictionCandidate{
				Key:         fi.Name,
				Size:        fi.Size,
				Tier:        IndexTierDisk,
				AlreadyOnS3: alreadyOnS3,
				CreatedAt:   fi.AccessTime.Unix(),
			}
		}
		ec.LastAccessed = fi.AccessTime.Unix()
		ec.LastAccessedNano = fi.AccessTime.UnixNano()
		evCands = append(evCands, ec)
	}

	// Rank eviction candidates using the active eviction policy ("scored" v2 default, or "lru").
	nowUTC := time.Now().UTC()
	var totalLocalBytes int64
	for _, fi := range files {
		totalLocalBytes += fi.Size
	}
	fsSpace, fsErr := queryDiskFreeSpace(cacheDir)
	minDiskFree := EffectiveCacheMinDiskFreeBytes(GlobalConfig, GetStorageTopology())
	if effCap, hasCap := computeEffectiveL1CapBytes(GlobalConfig.GetCacheMaxBytes(), minDiskFree, totalLocalBytes, fsSpace, fsErr == nil); hasCap && effCap > 0 {
		for i := range evCands {
			evCands[i].L1CapBytes = effCap
		}
	}
	if idx != nil {
		EnrichCandidatesWithScoringContext(evCands, idx.SnapshotScoringContext(), DefaultL1ScoringWeights().TrailingAheadWindowHours, nowUTC)
	}
	ranked := RankCandidates(EvictCtxL1Evict, evCands, activeEvictionPolicy(GlobalConfig), nil, nowUTC)
	if len(ranked) == len(files) {
		reordered := make([]fileInfo, 0, len(ranked))
		for _, sc := range ranked {
			if orig, ok := candByFile[sc.Key]; ok {
				reordered = append(reordered, orig)
			}
		}
		if len(reordered) == len(files) {
			files = reordered
		}
	}
	shadowPcts := ComputeShadowPercentiles(EvictCtxL1Evict, evCands, nil, nowUTC)

	ctx := context.Background()
	tieredStorage, _ := GlobalStorage.(*TieredStorageBackend)

	var freedBytes int64
	evictedCount := 0

	for _, file := range files {
		if freedBytes >= bytesToFree {
			break
		}

		// Prevent evicting files that are actively being downloaded or streamed (including disk cache HITs)
		baseKey := strings.TrimSuffix(file.Name, ".part")
		if r.IsKeyInUse(baseKey) {
			continue // skip active files
		}

		// In hybrid mode, attempt to preserve un-backed L1 assets by uploading to S3 before deleting locally.
		// If S3 is unreachable (or circuit already open) during emergency PreEvict, log and STILL remove local file to prevent disk deadlock.
		backedOnS3 := file.AlreadyOnS3
		if !file.AlreadyOnS3 && tieredStorage != nil && tieredStorage.S3() != nil && IsS3Healthy() {
			if _, existsInS3, s3Err := tieredStorage.S3().Stat(ctx, baseKey); s3Err == nil && existsInS3 {
				backedOnS3 = true
				if idx != nil {
					idx.MarkAddedToTier(baseKey, IndexTierS3)
				}
			} else {
				var uploadMeta FileMeta
				metaLoaded := false
				if tieredStorage.Local() != nil {
					if m, exists, serr := tieredStorage.Local().Stat(ctx, baseKey); serr == nil && exists && m != nil {
						uploadMeta = *m
						metaLoaded = true
					}
				}
				if !metaLoaded {
					if metaBytes, merr := os.ReadFile(file.Path + ".json"); merr == nil {
						if json.Unmarshal(metaBytes, &uploadMeta) == nil {
							metaLoaded = true
						}
					}
				}
				if !metaLoaded {
					uploadMeta = FileMeta{TotalSize: file.Size, Completed: true}
				}

				opCtx, opCancel := context.WithTimeout(ctx, 10*time.Minute)
				uploadErr := tieredStorage.S3().UploadFromFile(opCtx, baseKey, file.Path, uploadMeta)
				opCancel()
				if uploadErr != nil {
					log.Printf("[Evictor] Warning: S3 demotion failed for %s during emergency PreEvict (%v); evicting local copy anyway to reclaim disk space", baseKey, uploadErr)
				} else {
					backedOnS3 = true
					if idx != nil {
						if _, exists := idx.Get(baseKey); !exists {
							idx.RecordCommitForTier(baseKey, uploadMeta, IndexTierBoth)
						} else {
							idx.MarkAddedToTier(baseKey, IndexTierS3)
						}
					}
				}
			}

			// Re-check active usage in case a client opened the file while S3 upload was running.
			if r.IsKeyInUse(baseKey) {
				continue
			}
		}

		// Delete video and metadata JSON
		_ = os.Remove(file.Path)
		_ = os.Remove(file.Path + ".json")

		r.UpdateSize(-file.Size)
		if idx != nil {
			var evictedEntry CacheIndexEntry
			if ent, hasEntry := idx.Get(baseKey); hasEntry && ent != nil {
				evictedEntry = cloneIndexEntry(ent)
			} else {
				evictedEntry = CacheIndexEntry{
					Key:          baseKey,
					Size:         file.Size,
					Tier:         IndexTierDisk,
					CreatedAt:    file.AccessTime.Unix(),
					LastAccessed: file.AccessTime.Unix(),
				}
			}
			idx.MarkRemovedFromTier(baseKey, IndexTierDisk)
			if backedOnS3 {
				idx.RecordDemotionDiskToS3(1, file.Size)
				idx.MarkDemoted(baseKey)
				if ca := getCacheAnalytics(); ca != nil {
					demCopy := evictedEntry
					demCopy.Tier = IndexTierS3
					ca.RecordDemotion(demCopy, IndexTierDisk, IndexTierS3, "l1_reclaim")
				}
			} else {
				idx.RecordCapacityEviction(1, file.Size)
				if ca := getCacheAnalytics(); ca != nil {
					ca.RecordEviction(evictedEntry, "l1_capacity", shadowPcts[baseKey])
				}
			}
		} else if ca := getCacheAnalytics(); ca != nil && !backedOnS3 {
			ca.RecordEviction(CacheIndexEntry{
				Key:          baseKey,
				Size:         file.Size,
				Tier:         IndexTierDisk,
				CreatedAt:    file.AccessTime.Unix(),
				LastAccessed: file.AccessTime.Unix(),
			}, "l1_capacity", shadowPcts[baseKey])
		}

		freedBytes += file.Size
		evictedCount++

		log.Printf("[Evictor] Evicted cache file: %s (Size: %.2f MB, Last Access: %s)",
			file.Name, float64(file.Size)/(1024*1024), file.AccessTime.Format(time.RFC3339))
	}

	if evictedCount > 0 && idx != nil {
		_ = idx.Flush()
	}
	log.Printf("[Evictor] Eviction complete. Evicted %d objects, freed %.2f MB. New Cache Size: %.2f GB",
		evictedCount, float64(freedBytes)/(1024*1024), float64(r.getTotalSize())/(1024*1024*1024))
}

func (r *CacheRegistry) GetTotalSize() int64 {
	return atomic.LoadInt64(&r.TotalCacheSize)
}

func (r *CacheRegistry) getTotalSize() int64 {
	return r.GetTotalSize()
}
