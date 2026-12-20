package main

import (
	"context"
	"log"
	"math"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// GlobalHybridDemoter manages watermark-free lifecycle S3 pre-staging (Tier="both")
// and emergency headroom demotion in hybrid storage mode.
var GlobalHybridDemoter *HybridDemoter

var hybridLifecycleSweepInterval = 60 * time.Second

var globalDemoterMu sync.RWMutex

func getGlobalHybridDemoter() *HybridDemoter {
	globalDemoterMu.RLock()
	defer globalDemoterMu.RUnlock()
	return GlobalHybridDemoter
}

func setGlobalHybridDemoter(d *HybridDemoter) {
	globalDemoterMu.Lock()
	defer globalDemoterMu.Unlock()
	GlobalHybridDemoter = d
}

// ActiveDemotionTransfer tracks an in-flight L1->L2 S3 demotion or eager backup upload
// for live dashboard projection without mutating GlobalRegistry.Files.
type ActiveDemotionTransfer struct {
	Key           string
	URL           string
	TotalSize     int64
	Kind          string // "demote" or "backup"
	Stage         string // "uploading" or "finalizing"
	Completed     int
	Total         int
	UploadedParts int
	TotalParts    int
	StartedAt     time.Time
	BytesUploaded int64
	Speed         int64
}

// HybridDemoter handles lifecycle-readiness S3 pre-staging (keeping local SSD copies warm
// as Tier="both") and on-demand headroom demotion in hybrid storage mode.
type HybridDemoter struct {
	storage  *TieredStorageBackend
	index    *CacheIndex
	registry *CacheRegistry
	cfg      *Config

	triggerCh            chan struct{}
	activeTransfers      map[string]*ActiveDemotionTransfer
	pendingHeadroomBytes int64

	mu       sync.Mutex
	passMu   sync.Mutex
	stopOnce sync.Once
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// NewHybridDemoter creates and starts the background lifecycle pre-staging and headroom worker.
func NewHybridDemoter(storage *TieredStorageBackend, index *CacheIndex, registry *CacheRegistry, cfg *Config) *HybridDemoter {
	ctx, cancel := context.WithCancel(context.Background())
	d := &HybridDemoter{
		storage:         storage,
		index:           index,
		registry:        registry,
		cfg:             cfg,
		triggerCh:       make(chan struct{}, 1),
		activeTransfers: make(map[string]*ActiveDemotionTransfer),
		ctx:             ctx,
		cancel:          cancel,
	}
	d.wg.Add(1)
	go d.lifecycleWorker()
	return d
}

func (d *HybridDemoter) startActiveTransfer(key, url string, totalSize int64, kind string) {
	if d == nil || key == "" {
		return
	}
	d.mu.Lock()
	if d.activeTransfers == nil {
		d.activeTransfers = make(map[string]*ActiveDemotionTransfer)
	}
	d.activeTransfers[key] = &ActiveDemotionTransfer{
		Key:       key,
		URL:       url,
		TotalSize: totalSize,
		Kind:      kind,
		Stage:     "uploading",
		StartedAt: time.Now(),
	}
	d.mu.Unlock()
	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

func (d *HybridDemoter) updateActiveTransfer(key, stage string, completed, total int) {
	if d == nil || key == "" {
		return
	}
	d.mu.Lock()
	tr := d.activeTransfers[key]
	if tr != nil {
		if stage != "" {
			tr.Stage = stage
		}
		tr.Completed = completed
		tr.Total = total
		effectiveStage := stage
		if effectiveStage == "" {
			effectiveStage = tr.Stage
		}
		if effectiveStage == "finalizing" {
			if tr.TotalSize > 0 {
				tr.BytesUploaded = tr.TotalSize
			}
			if tr.TotalParts > 0 {
				tr.UploadedParts = tr.TotalParts
			} else if total > 0 {
				tr.TotalParts = total
				if completed >= total {
					tr.UploadedParts = total
				} else {
					tr.UploadedParts = completed
				}
			}
		} else {
			tr.UploadedParts = completed
			tr.TotalParts = total
			if total > 0 && tr.TotalSize > 0 {
				uploaded := int64(float64(completed) / float64(total) * float64(tr.TotalSize))
				if uploaded < 0 {
					uploaded = 0
				} else if uploaded > tr.TotalSize {
					uploaded = tr.TotalSize
				}
				tr.BytesUploaded = uploaded
			}
		}
		if elapsed := time.Since(tr.StartedAt).Seconds(); elapsed >= 0.05 && tr.BytesUploaded > 0 {
			tr.Speed = int64(float64(tr.BytesUploaded) / elapsed)
		}
	}
	d.mu.Unlock()
	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

func (d *HybridDemoter) finishActiveTransfer(key string) {
	if d == nil || key == "" {
		return
	}
	d.mu.Lock()
	if d.activeTransfers != nil {
		delete(d.activeTransfers, key)
	}
	d.mu.Unlock()
	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

// HasActiveTransfers reports whether any Disk/NAS -> S3 demotion or backup upload is running.
func (d *HybridDemoter) HasActiveTransfers() bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.activeTransfers) > 0
}

// SnapshotActiveTransfers returns a sorted snapshot of in-flight S3 demotion and backup uploads.
func (d *HybridDemoter) SnapshotActiveTransfers() []ActiveDemotionTransfer {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	if len(d.activeTransfers) == 0 {
		d.mu.Unlock()
		return nil
	}
	out := make([]ActiveDemotionTransfer, 0, len(d.activeTransfers))
	for _, tr := range d.activeTransfers {
		if tr != nil {
			out = append(out, *tr)
		}
	}
	d.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartedAt.Equal(out[j].StartedAt) {
			return out[i].StartedAt.Before(out[j].StartedAt)
		}
		return out[i].Key < out[j].Key
	})
	return out
}

// Stop signals the demoter workers to exit and waits for them to finish.
func (d *HybridDemoter) Stop() {
	if d == nil {
		return
	}
	d.stopOnce.Do(func() {
		d.cancel()
	})
	d.wg.Wait()
}

// TriggerLifecycleScan schedules an asynchronous lifecycle S3 pre-staging and headroom check.
func (d *HybridDemoter) TriggerLifecycleScan() {
	if d == nil {
		return
	}
	select {
	case <-d.ctx.Done():
		return
	default:
	}
	select {
	case d.triggerCh <- struct{}{}:
	default:
	}
}

// TriggerWatermarkDemotion aliases TriggerLifecycleScan for compatibility.
func (d *HybridDemoter) TriggerWatermarkDemotion() {
	d.TriggerLifecycleScan()
}

// RequestHeadroom records a one-shot L1 free headroom target (in bytes) and triggers
// asynchronous emergency demotion when Tier="both" instant reclaim is exhausted.
// Concurrent requests retain the max rather than summing so Disk is never over-evicted.
func (d *HybridDemoter) RequestHeadroom(bytes int64) {
	if d == nil || bytes <= 0 {
		return
	}
	select {
	case <-d.ctx.Done():
		return
	default:
	}
	d.mu.Lock()
	if bytes > d.pendingHeadroomBytes {
		d.pendingHeadroomBytes = bytes
	}
	d.mu.Unlock()
	d.TriggerLifecycleScan()
}

func (d *HybridDemoter) lifecycleWorker() {
	defer d.wg.Done()
	interval := hybridLifecycleSweepInterval
	if interval <= 0 {
		interval = 60 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-d.ctx.Done():
			return
		case <-d.triggerCh:
			if _, _, err := d.RunDemotionPass(d.ctx); err != nil && d.ctx.Err() == nil {
				log.Printf("[HybridDemoter] Lifecycle pass interrupted: %v", err)
			}
		case <-ticker.C:
			if _, _, err := d.RunDemotionPass(d.ctx); err != nil && d.ctx.Err() == nil {
				log.Printf("[HybridDemoter] Periodic lifecycle pass interrupted: %v", err)
			}
		}
	}
}

func (d *HybridDemoter) localFilePath(key string) string {
	if key == "" {
		return ""
	}
	if d.storage != nil && d.storage.Local() != nil {
		if p := d.storage.Local().FilePath(key); p != "" && FileExists(p) {
			return p
		}
	}
	if d.cfg != nil {
		if cacheDir := d.cfg.GetCacheDir(); cacheDir != "" {
			candidate := filepath.Join(cacheDir, key)
			if FileExists(candidate) {
				return candidate
			}
		}
	}
	return ""
}

type demoteCandidate struct {
	Key            string
	Size           int64
	AlreadyOnS3    bool
	LastAccessed   time.Time
	IsBeingWatched bool
	EvCand         EvictionCandidate
	PrestageReason string
}

// RunDemotionPass executes two watermark-free hybrid lifecycle phases:
//  1. Emergency headroom reclaim (only when RequestHeadroom requested bytes): deletes
//     inactive local L1 copies (preferring already-backed Tier="both" items first, then
//     lowest-scored Disk-only items after uploading to S3).
//  2. Lifecycle-readiness S3 pre-staging: uploads committed lifecycle-ready Disk-only L1
//     assets (active watch, committed movies, finished/behind-frontier, cooling/abandoned)
//     to S3 as Tier="both" while retaining their local SSD copies for fast L1 reads.
//
// Returns the count and bytes of local L1 copies freed during Phase 1.
func (d *HybridDemoter) RunDemotionPass(ctx context.Context) (int, int64, error) {
	if d == nil || d.storage == nil || d.storage.Local() == nil || d.storage.S3() == nil || d.cfg == nil {
		return 0, 0, nil
	}
	if !IsNASHealthy() || !IsS3Healthy() {
		return 0, 0, ErrStorageCircuitOpen
	}
	if ctx == nil {
		ctx = context.Background()
	}

	d.passMu.Lock()
	defer d.passMu.Unlock()

	localObjs, err := d.storage.Local().List(ctx)
	if err != nil {
		return 0, 0, err
	}

	var localTotalBytes int64
	for _, obj := range localObjs {
		localTotalBytes += obj.Size
	}

	var freeSpace uint64
	hasFreeSpace := false
	if cacheDir := d.cfg.GetCacheDir(); cacheDir != "" {
		if fsSpace, fsErr := queryDiskFreeSpace(cacheDir); fsErr == nil {
			freeSpace = fsSpace
			hasFreeSpace = true
		}
	}
	minDiskFree := EffectiveCacheMinDiskFreeBytes(d.cfg, GetStorageTopology())
	effectiveCap, hasCap := computeEffectiveL1CapBytes(d.cfg.GetCacheMaxBytes(), minDiskFree, localTotalBytes, freeSpace, hasFreeSpace)

	d.mu.Lock()
	reqHeadroom := d.pendingHeadroomBytes
	d.pendingHeadroomBytes = 0
	d.mu.Unlock()

	now := time.Now().UTC()
	l1Weights := DefaultL1ScoringWeights()
	var scoringCtx *ScoringContext
	if d.index != nil {
		scoringCtx = d.index.SnapshotScoringContext()
	}

	allCands := make([]demoteCandidate, 0, len(localObjs))
	for _, obj := range localObjs {
		inUse := d.registry != nil && d.registry.IsKeyInUse(obj.Key)
		var alreadyOnS3 bool
		var lastAccessed time.Time
		var ec EvictionCandidate
		if d.index != nil {
			if entry, ok := d.index.Get(obj.Key); ok && entry != nil {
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
			if meta, exists, statErr := d.storage.Local().Stat(ctx, obj.Key); statErr == nil && exists && meta != nil && meta.LastValidated > 0 {
				lastAccessed = time.Unix(meta.LastValidated, 0)
			}
		}
		if lastAccessed.IsZero() {
			lastAccessed = obj.LastModified
		}
		ec.Size = obj.Size
		ec.LastAccessed = lastAccessed.Unix()
		ec.LastAccessedNano = lastAccessed.UnixNano()
		ec.AlreadyOnS3 = alreadyOnS3
		if hasCap && effectiveCap > 0 {
			ec.L1CapBytes = effectiveCap
		}
		allCands = append(allCands, demoteCandidate{
			Key:            obj.Key,
			Size:           obj.Size,
			AlreadyOnS3:    alreadyOnS3,
			LastAccessed:   lastAccessed,
			IsBeingWatched: inUse,
			EvCand:         ec,
		})
	}

	if len(allCands) > 0 && scoringCtx != nil {
		evSlice := make([]EvictionCandidate, len(allCands))
		for i := range allCands {
			evSlice[i] = allCands[i].EvCand
		}
		EnrichCandidatesWithScoringContext(evSlice, scoringCtx, l1Weights.TrailingAheadWindowHours, now)
		for i := range allCands {
			allCands[i].EvCand = evSlice[i]
		}
	}

	rankCands := func(list []demoteCandidate) []demoteCandidate {
		if len(list) <= 1 {
			return list
		}
		evCands := make([]EvictionCandidate, len(list))
		byKey := make(map[string]demoteCandidate, len(list))
		for i, c := range list {
			evCands[i] = c.EvCand
			byKey[c.Key] = c
		}
		ranked := RankCandidates(EvictCtxL1Demote, evCands, activeEvictionPolicy(d.cfg), &l1Weights, now)
		out := make([]demoteCandidate, 0, len(ranked))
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

	restorePendingHeadroom := func() {
		if reqHeadroom > 0 {
			d.mu.Lock()
			if reqHeadroom > d.pendingHeadroomBytes {
				d.pendingHeadroomBytes = reqHeadroom
			}
			d.mu.Unlock()
		}
	}

	// Phase 1: Emergency headroom reclaim (only when RequestHeadroom requested space
	// or physical L1 usage exceeds effectiveCap due to external disk-space pressure).
	demoted := 0
	var freed int64
	if hasCap && (reqHeadroom > 0 || localTotalBytes > effectiveCap) {
		cappedHeadroom := reqHeadroom
		if maxItemPct := d.cfg.GetCacheMaxItemPct(); maxItemPct > 0 {
			maxItemBytes := int64(math.Round(float64(effectiveCap) * float64(maxItemPct) / 100.0))
			if cappedHeadroom > maxItemBytes {
				cappedHeadroom = maxItemBytes
			}
		}
		if maxNudgeBytes := effectiveCap / 2; maxNudgeBytes > 0 && cappedHeadroom > maxNudgeBytes {
			cappedHeadroom = maxNudgeBytes
		}
		if cappedHeadroom > effectiveCap {
			cappedHeadroom = effectiveCap
		}
		targetBytes := effectiveCap - cappedHeadroom
		if targetBytes < 0 {
			targetBytes = 0
		}

		if localTotalBytes > targetBytes {
			inactive := make([]demoteCandidate, 0, len(allCands))
			for _, c := range allCands {
				if !c.IsBeingWatched {
					inactive = append(inactive, c)
				}
			}
			inactive = rankCands(inactive)
			log.Printf("[HybridDemoter] Headroom demotion pass: L1=%.2f GB > target=%.2f GB (cap=%.2f GB, headroomReq=%.2f MB, candidates=%d)",
				float64(localTotalBytes)/(1024*1024*1024),
				float64(targetBytes)/(1024*1024*1024),
				float64(effectiveCap)/(1024*1024*1024),
				float64(cappedHeadroom)/(1024*1024),
				len(inactive))

			removedKeys := make(map[string]bool)
			for _, cand := range inactive {
				if localTotalBytes <= targetBytes {
					break
				}
				if err := ctx.Err(); err != nil {
					restorePendingHeadroom()
					return demoted, freed, err
				}
				if d.registry != nil && d.registry.IsKeyInUse(cand.Key) {
					continue
				}

				alreadyOnS3 := cand.AlreadyOnS3
				var localMeta *FileMeta
				if !alreadyOnS3 {
					meta, exists, statErr := d.storage.Local().Stat(ctx, cand.Key)
					if statErr != nil || !exists || meta == nil {
						continue
					}
					localMeta = meta
					if _, existsInS3, s3StatErr := d.storage.S3().Stat(ctx, cand.Key); s3StatErr == nil && existsInS3 {
						alreadyOnS3 = true
						if d.index != nil {
							d.index.MarkAddedToTier(cand.Key, IndexTierS3)
						}
					}
				}

				uploadErr := func() error {
					if !alreadyOnS3 {
						localPath := d.localFilePath(cand.Key)
						if localPath == "" {
							return nil
						}
						d.startActiveTransfer(cand.Key, localMeta.URL, cand.Size, "demote")
						defer d.finishActiveTransfer(cand.Key)
						log.Printf("[HybridDemoter] Demoting %s (%.2f MB, lastAccessed=%s) from L1 disk to S3...",
							cand.Key, float64(cand.Size)/(1024*1024), cand.LastAccessed.Format(time.RFC3339))
						if uerr := d.storage.S3().UploadFromFileWithProgress(
							WithS3TransferLabel(ctx, "Demote"),
							cand.Key,
							localPath,
							*localMeta,
							func(stage string, done, total int) {
								d.updateActiveTransfer(cand.Key, stage, done, total)
							},
						); uerr != nil {
							RecordS3Failure(uerr)
							log.Printf("[HybridDemoter] S3 upload failed for %s during demotion; preserving local L1 copy: %v", cand.Key, uerr)
							restorePendingHeadroom()
							return uerr
						}
						RecordS3Success()
						if d.index != nil {
							if _, exists := d.index.Get(cand.Key); !exists {
								d.index.RecordCommitForTier(cand.Key, *localMeta, IndexTierBoth)
							} else {
								d.index.MarkAddedToTier(cand.Key, IndexTierS3)
							}
						}
					} else {
						log.Printf("[HybridDemoter] Evicting local L1 copy of %s (%.2f MB, lastAccessed=%s, already backed on S3)",
							cand.Key, float64(cand.Size)/(1024*1024), cand.LastAccessed.Format(time.RFC3339))
					}

					if d.registry != nil && d.registry.IsKeyInUse(cand.Key) {
						log.Printf("[HybridDemoter] Keeping local L1 copy of %s after S3 upload (active reader opened mid-upload; now Tier=both)", cand.Key)
						return nil
					}
					if delErr := d.storage.DeleteLocal(ctx, cand.Key); delErr != nil {
						log.Printf("[HybridDemoter] Failed to remove demoted local L1 file %s: %v", cand.Key, delErr)
						return nil
					}
					if d.registry != nil {
						d.registry.UpdateSize(-cand.Size)
					}
					if d.index != nil {
						d.index.MarkAddedToTier(cand.Key, IndexTierS3)
						d.index.MarkRemovedFromTier(cand.Key, IndexTierDisk)
						d.index.RecordDemotionDiskToS3(1, cand.Size)
						d.index.MarkDemoted(cand.Key)
					}
					if ca := getCacheAnalytics(); ca != nil {
						var demotedEntry CacheIndexEntry
						if d.index != nil {
							if ent, ok := d.index.Get(cand.Key); ok && ent != nil {
								demotedEntry = *ent
							}
						}
						if demotedEntry.Key == "" {
							demotedEntry = CacheIndexEntry{
								Key:          cand.Key,
								Size:         cand.Size,
								Tier:         IndexTierS3,
								LastAccessed: cand.LastAccessed.Unix(),
							}
						}
						ca.RecordDemotion(demotedEntry, IndexTierDisk, IndexTierS3, "hybrid_demote")
					}
					localTotalBytes -= cand.Size
					demoted++
					freed += cand.Size
					removedKeys[cand.Key] = true
					log.Printf("[HybridDemoter] Removed local L1 copy of %s (freed %.2f MB, remaining L1=%.2f GB)",
						cand.Key, float64(cand.Size)/(1024*1024), float64(localTotalBytes)/(1024*1024*1024))
					return nil
				}()
				if uploadErr != nil {
					return demoted, freed, uploadErr
				}
			}
			if demoted > 0 {
				if d.index != nil {
					_ = d.index.Flush()
				}
				log.Printf("[HybridDemoter] Demoted %d asset(s) (%d bytes) from L1 to L2 S3 (remaining L1: %d bytes, target <= %d bytes, headroomReq=%d)", demoted, freed, localTotalBytes, targetBytes, reqHeadroom)
			}
			if len(removedKeys) > 0 {
				filtered := allCands[:0]
				for _, c := range allCands {
					if !removedKeys[c.Key] {
						filtered = append(filtered, c)
					}
				}
				allCands = filtered
			}
		}
	}

	// Phase 2: Watermark-free lifecycle S3 pre-staging (keep local SSD copy warm as Tier="both").
	prestageList := make([]demoteCandidate, 0, len(allCands))
	for _, c := range allCands {
		if c.AlreadyOnS3 {
			continue
		}
		inUse := d.registry != nil && d.registry.IsKeyInUse(c.Key)
		if ready, reason := IsLifecycleReadyForS3Prestage(c.EvCand, inUse, l1Weights, now); ready {
			c.IsBeingWatched = inUse
			c.PrestageReason = reason
			prestageList = append(prestageList, c)
		}
	}
	prestageList = rankCands(prestageList)

	prestaged := 0
	for _, cand := range prestageList {
		if err := ctx.Err(); err != nil {
			return demoted, freed, err
		}
		if !IsNASHealthy() || !IsS3Healthy() {
			return demoted, freed, ErrStorageCircuitOpen
		}
		localMeta, exists, statErr := d.storage.Local().Stat(ctx, cand.Key)
		if statErr != nil || !exists || localMeta == nil {
			continue
		}
		if _, existsInS3, s3StatErr := d.storage.S3().Stat(ctx, cand.Key); s3StatErr == nil && existsInS3 {
			if d.index != nil {
				d.index.MarkAddedToTier(cand.Key, IndexTierS3)
			}
			continue
		}
		localPath := d.localFilePath(cand.Key)
		if localPath == "" {
			continue
		}
		if err := func() error {
			d.startActiveTransfer(cand.Key, localMeta.URL, cand.Size, "backup")
			defer d.finishActiveTransfer(cand.Key)
			log.Printf("[HybridDemoter] Pre-staging lifecycle-ready %s (%.2f MB, reason=%s) to S3 (keeping L1 warm)",
				cand.Key, float64(cand.Size)/(1024*1024), cand.PrestageReason)
			if uerr := d.storage.S3().UploadFromFileWithProgress(
				WithS3TransferLabel(ctx, "Prestage"),
				cand.Key,
				localPath,
				*localMeta,
				func(stage string, done, total int) {
					d.updateActiveTransfer(cand.Key, stage, done, total)
				},
			); uerr != nil {
				RecordS3Failure(uerr)
				log.Printf("[HybridDemoter] S3 pre-stage failed for %s (L1 retained): %v", cand.Key, uerr)
				return uerr
			}
			RecordS3Success()
			if d.index != nil {
				if _, exists := d.index.Get(cand.Key); !exists {
					d.index.RecordCommitForTier(cand.Key, *localMeta, IndexTierBoth)
				} else {
					d.index.MarkAddedToTier(cand.Key, IndexTierS3)
				}
			}
			prestaged++
			return nil
		}(); err != nil {
			return demoted, freed, err
		}
	}
	if prestaged > 0 && d.index != nil {
		_ = d.index.Flush()
		log.Printf("[HybridDemoter] Lifecycle pre-staged %d asset(s) to S3 (local L1 copies retained as Tier=both)", prestaged)
	}
	return demoted, freed, nil
}
