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

// GlobalHybridDemoter manages asynchronous watermark-based L1->L2 demotion
// and optional eager L2 backup in hybrid storage mode.
var GlobalHybridDemoter *HybridDemoter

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

// HybridDemoter handles L1 (local disk) -> L2 (S3) watermark demotion
// and optional eager background S3 backup for freshly committed assets.
type HybridDemoter struct {
	storage  *TieredStorageBackend
	index    *CacheIndex
	registry *CacheRegistry
	cfg      *Config

	triggerCh            chan struct{}
	backupCh             chan string
	backupPending        map[string]struct{}
	activeTransfers      map[string]*ActiveDemotionTransfer
	pendingHeadroomBytes int64

	mu       sync.Mutex
	passMu   sync.Mutex
	stopOnce sync.Once
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// NewHybridDemoter creates and starts background workers for hybrid tier demotion and eager S3 backup.
func NewHybridDemoter(storage *TieredStorageBackend, index *CacheIndex, registry *CacheRegistry, cfg *Config) *HybridDemoter {
	ctx, cancel := context.WithCancel(context.Background())
	d := &HybridDemoter{
		storage:         storage,
		index:           index,
		registry:        registry,
		cfg:             cfg,
		triggerCh:       make(chan struct{}, 1),
		backupCh:        make(chan string, 256),
		backupPending:   make(map[string]struct{}),
		activeTransfers: make(map[string]*ActiveDemotionTransfer),
		ctx:             ctx,
		cancel:          cancel,
	}
	d.wg.Add(2)
	go d.watermarkWorker()
	go d.backupWorker()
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

// TriggerWatermarkDemotion schedules an asynchronous watermark demotion check if one is not already queued.
func (d *HybridDemoter) TriggerWatermarkDemotion() {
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

// RequestHeadroom records a one-shot L1 free headroom target (in bytes) and triggers
// asynchronous demotion so subsequent L1-eligible items are not wedged out when
// HYBRID_DEMOTE_THRESHOLD is high. Concurrent requests retain the max rather than
// summing so Disk is never over-evicted.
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
	d.TriggerWatermarkDemotion()
}

// EnqueueEagerBackup queues a freshly committed L1 asset for asynchronous S3 backup when enabled.
func (d *HybridDemoter) EnqueueEagerBackup(key string) {
	if d == nil || key == "" {
		return
	}
	if d.cfg == nil || !d.cfg.GetHybridEagerS3Backup() {
		return
	}
	select {
	case <-d.ctx.Done():
		return
	default:
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if _, exists := d.backupPending[key]; exists {
		return
	}
	select {
	case d.backupCh <- key:
		d.backupPending[key] = struct{}{}
	default:
		log.Printf("[HybridDemoter] Eager S3 backup queue full; skipping %s", key)
	}
}

func (d *HybridDemoter) watermarkWorker() {
	defer d.wg.Done()
	for {
		select {
		case <-d.ctx.Done():
			return
		case <-d.triggerCh:
			if _, _, err := d.RunDemotionPass(d.ctx); err != nil && d.ctx.Err() == nil {
				log.Printf("[HybridDemoter] Watermark demotion pass interrupted: %v", err)
			}
		}
	}
}

func (d *HybridDemoter) backupWorker() {
	defer d.wg.Done()
	for {
		select {
		case <-d.ctx.Done():
			return
		case key := <-d.backupCh:
			d.mu.Lock()
			delete(d.backupPending, key)
			d.mu.Unlock()

			d.runEagerBackupKey(d.ctx, key)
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

func (d *HybridDemoter) runEagerBackupKey(ctx context.Context, key string) {
	if key == "" || d.storage == nil || d.storage.Local() == nil || d.storage.S3() == nil {
		return
	}
	if !IsNASHealthy() || !IsS3Healthy() {
		return
	}
	if d.index != nil {
		if tier := d.index.GetTier(key); tier == IndexTierBoth || tier == IndexTierS3 {
			return
		}
	}

	localMeta, exists, err := d.storage.Local().Stat(ctx, key)
	if err != nil || !exists || localMeta == nil {
		return
	}
	localPath := d.localFilePath(key)
	if localPath == "" {
		return
	}

	d.startActiveTransfer(key, localMeta.URL, localMeta.TotalSize, "backup")
	defer d.finishActiveTransfer(key)
	log.Printf("[HybridDemoter] Starting eager S3 backup for %s (%.2f MB)", key, float64(localMeta.TotalSize)/(1024*1024))
	if err := d.storage.S3().UploadFromFileWithProgress(
		WithS3TransferLabel(ctx, "EagerBackup"),
		key,
		localPath,
		*localMeta,
		func(stage string, done, total int) {
			d.updateActiveTransfer(key, stage, done, total)
		},
	); err != nil {
		RecordS3Failure(err)
		log.Printf("[HybridDemoter] Eager S3 backup failed for %s (L1 retained): %v", key, err)
		return
	}
	RecordS3Success()

	if d.index != nil {
		if _, exists := d.index.Get(key); !exists {
			d.index.RecordCommitForTier(key, *localMeta, IndexTierBoth)
		} else {
			d.index.MarkAddedToTier(key, IndexTierS3)
		}
	}
	log.Printf("[HybridDemoter] Eager S3 backup complete for %s (Tier=both, %d bytes)", key, localMeta.TotalSize)
}

type demoteCandidate struct {
	Key          string
	Size         int64
	AlreadyOnS3  bool
	LastAccessed time.Time
}

// RunDemotionPass checks L1 local cache occupancy against HYBRID_DEMOTE_THRESHOLD
// and demotes least-recently-accessed inactive entries to L2 S3 until occupancy drops
// to or below HYBRID_DEMOTE_THRESHOLD. If an S3 upload fails, the local file is
// preserved and the pass aborts so L1 never loses unbacked data.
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

	thresholdPct := d.cfg.GetHybridDemoteThreshold()
	if thresholdPct <= 0 {
		return 0, 0, nil
	}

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
	if !hasCap {
		return 0, 0, nil
	}

	thresholdBytes := int64(float64(effectiveCap) * float64(thresholdPct) / 100.0)

	d.mu.Lock()
	reqHeadroom := d.pendingHeadroomBytes
	d.pendingHeadroomBytes = 0
	d.mu.Unlock()

	if reqHeadroom > 0 {
		if maxItemPct := d.cfg.GetCacheMaxItemPct(); maxItemPct > 0 {
			maxItemBytes := int64(math.Round(float64(effectiveCap) * float64(maxItemPct) / 100.0))
			if reqHeadroom > maxItemBytes {
				reqHeadroom = maxItemBytes
			}
		}
		if maxNudgeBytes := effectiveCap / 2; maxNudgeBytes > 0 && reqHeadroom > maxNudgeBytes {
			reqHeadroom = maxNudgeBytes
		}
		if reqHeadroom > effectiveCap {
			reqHeadroom = effectiveCap
		}
	}

	targetBytes := thresholdBytes
	if reqHeadroom > 0 {
		headroomTarget := effectiveCap - reqHeadroom
		if headroomTarget < 0 {
			headroomTarget = 0
		}
		if headroomTarget < targetBytes {
			targetBytes = headroomTarget
		}
	}

	if localTotalBytes <= targetBytes {
		return 0, 0, nil
	}

	candidates := make([]demoteCandidate, 0, len(localObjs))
	for _, obj := range localObjs {
		if d.registry != nil && d.registry.IsKeyInUse(obj.Key) {
			continue
		}

		var alreadyOnS3 bool
		var lastAccessed time.Time
		if d.index != nil {
			if entry, ok := d.index.Get(obj.Key); ok {
				alreadyOnS3 = entry.Tier == IndexTierBoth || entry.Tier == IndexTierS3
				if entry.LastAccessed > 0 {
					lastAccessed = time.Unix(entry.LastAccessed, 0)
				}
			}
		}
		if lastAccessed.IsZero() {
			if meta, exists, statErr := d.storage.Local().Stat(ctx, obj.Key); statErr == nil && exists && meta != nil && meta.LastValidated > 0 {
				lastAccessed = time.Unix(meta.LastValidated, 0)
			}
		}
		if lastAccessed.IsZero() {
			lastAccessed = obj.LastModified
		}

		candidates = append(candidates, demoteCandidate{
			Key:          obj.Key,
			Size:         obj.Size,
			AlreadyOnS3:  alreadyOnS3,
			LastAccessed: lastAccessed,
		})
	}

	// Free already-backed Tier=="both" local copies first (zero S3 upload cost),
	// then oldest LastAccessed first via unified EvictionScorer ("lru" policy).
	if len(candidates) > 1 {
		now := time.Now().UTC()
		evCands := make([]EvictionCandidate, 0, len(candidates))
		candByKey := make(map[string]demoteCandidate, len(candidates))
		for _, c := range candidates {
			candByKey[c.Key] = c
			var ec EvictionCandidate
			if d.index != nil {
				if ent, ok := d.index.Get(c.Key); ok && ent != nil {
					ec = NewEvictionCandidateFromIndex(*ent, c.AlreadyOnS3)
				}
			}
			if ec.Key == "" {
				ec = EvictionCandidate{Key: c.Key, Size: c.Size, Tier: IndexTierDisk, AlreadyOnS3: c.AlreadyOnS3}
			}
			ec.LastAccessed = c.LastAccessed.Unix()
			ec.LastAccessedNano = c.LastAccessed.UnixNano()
			ec.AlreadyOnS3 = c.AlreadyOnS3
			evCands = append(evCands, ec)
		}
		if d.index != nil {
			EnrichCandidatesWithScoringContext(evCands, d.index.SnapshotScoringContext(), DefaultL1ScoringWeights().TrailingAheadWindowHours, now)
		}
		ranked := RankCandidates(EvictCtxL1Demote, evCands, activeEvictionPolicy(d.cfg), nil, now)
		reordered := make([]demoteCandidate, 0, len(ranked))
		for _, sc := range ranked {
			if orig, ok := candByKey[sc.Key]; ok {
				reordered = append(reordered, orig)
			}
		}
		if len(reordered) == len(candidates) {
			candidates = reordered
		}
	}

	log.Printf("[HybridDemoter] Starting demotion pass: L1=%.2f GB > target=%.2f GB (cap=%.2f GB, threshold=%d%%, headroomReq=%.2f MB, candidates=%d)",
		float64(localTotalBytes)/(1024*1024*1024),
		float64(targetBytes)/(1024*1024*1024),
		float64(effectiveCap)/(1024*1024*1024),
		thresholdPct,
		float64(reqHeadroom)/(1024*1024),
		len(candidates))

	restorePendingHeadroom := func() {
		if reqHeadroom > 0 {
			d.mu.Lock()
			if reqHeadroom > d.pendingHeadroomBytes {
				d.pendingHeadroomBytes = reqHeadroom
			}
			d.mu.Unlock()
		}
	}

	demoted := 0
	var freed int64
	for _, cand := range candidates {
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

		err := func() error {
			if !alreadyOnS3 {
				localPath := d.localFilePath(cand.Key)
				if localPath == "" {
					return nil
				}
				d.startActiveTransfer(cand.Key, localMeta.URL, cand.Size, "demote")
				defer d.finishActiveTransfer(cand.Key)
				log.Printf("[HybridDemoter] Demoting %s (%.2f MB, lastAccessed=%s) from L1 disk to S3...",
					cand.Key, float64(cand.Size)/(1024*1024), cand.LastAccessed.Format(time.RFC3339))
				if uploadErr := d.storage.S3().UploadFromFileWithProgress(
					WithS3TransferLabel(ctx, "Demote"),
					cand.Key,
					localPath,
					*localMeta,
					func(stage string, done, total int) {
						d.updateActiveTransfer(cand.Key, stage, done, total)
					},
				); uploadErr != nil {
					RecordS3Failure(uploadErr)
					log.Printf("[HybridDemoter] S3 upload failed for %s during demotion; preserving local L1 copy: %v", cand.Key, uploadErr)
					restorePendingHeadroom()
					return uploadErr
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

			// Re-check active usage after upload in case a reader opened the file mid-upload.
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
			log.Printf("[HybridDemoter] Removed local L1 copy of %s (freed %.2f MB, remaining L1=%.2f GB)",
				cand.Key, float64(cand.Size)/(1024*1024), float64(localTotalBytes)/(1024*1024*1024))
			return nil
		}()
		if err != nil {
			return demoted, freed, err
		}
	}

	if demoted > 0 {
		if d.index != nil {
			_ = d.index.Flush()
		}
		if reqHeadroom > 0 {
			log.Printf("[HybridDemoter] Demoted %d asset(s) (%d bytes) from L1 to L2 S3 (remaining L1: %d bytes, target <= %d bytes, headroomReq=%d)", demoted, freed, localTotalBytes, targetBytes, reqHeadroom)
		} else {
			log.Printf("[HybridDemoter] Demoted %d asset(s) (%d bytes) from L1 to L2 S3 (remaining L1: %d bytes, target <= %d bytes)", demoted, freed, localTotalBytes, targetBytes)
		}
	}
	return demoted, freed, nil
}
