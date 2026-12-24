package main

import (
	"context"
	"errors"
	"log"
	"math"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var errPrestagePreempted = errors.New("prestage preempted by hard L1 deficit")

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
	pendingDeficitBytes  int64

	prestageMu           sync.Mutex // strict leaf lock guarding activePrestageCancel
	activePrestageCancel context.CancelFunc
	prestagePreempted    atomic.Bool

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

// HasActiveTransfer reports whether key currently has an active S3 demotion or pre-stage upload.
func (d *HybridDemoter) HasActiveTransfer(key string) bool {
	if d == nil || key == "" {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.activeTransfers[key] != nil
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

// RequestHardDeficit records an urgent L1 space deficit (from CACHE_MAX_BYTES, reserve breach,
// or active download materialization), cancels any in-flight Phase 2 background pre-stage upload,
// and triggers immediate Phase 1 reclamation (falling back to local eviction if S3 is unavailable).
func (d *HybridDemoter) RequestHardDeficit(bytes int64) {
	if d == nil || bytes <= 0 {
		return
	}
	select {
	case <-d.ctx.Done():
		return
	default:
	}
	d.mu.Lock()
	if bytes > d.pendingDeficitBytes {
		d.pendingDeficitBytes = bytes
	}
	d.mu.Unlock()
	d.cancelActivePrestage()
	d.TriggerLifecycleScan()
}

func (d *HybridDemoter) cancelActivePrestage() {
	if d == nil {
		return
	}
	d.prestageMu.Lock()
	cancel := d.activePrestageCancel
	if cancel != nil {
		d.prestagePreempted.Store(true)
	}
	d.prestageMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (d *HybridDemoter) hasPendingDeficit() bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pendingDeficitBytes > 0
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

func (d *HybridDemoter) hasUrgentHeadroomPressure() bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	pending := d.pendingHeadroomBytes
	deficit := d.pendingDeficitBytes
	d.mu.Unlock()
	if pending > 0 || deficit > 0 {
		return true
	}
	if d.cfg != nil {
		if cacheDir := d.cfg.GetCacheDir(); cacheDir != "" {
			minFree := EffectiveCacheMinDiskFreeBytes(d.cfg, GetStorageTopology())
			if minFree > 0 {
				if fsSpace, fsErr := queryDiskFreeSpace(cacheDir); fsErr == nil && fsSpace < uint64(minFree) {
					return true
				}
			}
		}
	}
	return false
}

// RunDemotionPass executes the unified adaptive L1 reclamation engine in two phases:
//  1. Headroom / hard-deficit reclaim: speculative RequestHeadroom nudges require healthy S3;
//     hard deficits (RequestHardDeficit or localTotalBytes > effectiveCap) fall back to local
//     soft-protection eviction when S3 is unavailable or fails mid-pass.
//  2. Lifecycle-readiness S3 pre-staging (healthy S3 only): uploads committed lifecycle-ready
//     Disk-only L1 assets to S3 as Tier="both" while retaining their local SSD copies, preempting
//     immediately on incoming hard deficits.
//
// Returns the count and bytes of local L1 copies freed during Phase 1.
func (d *HybridDemoter) RunDemotionPass(ctx context.Context) (int, int64, error) {
	if d == nil || d.storage == nil || d.storage.Local() == nil || d.storage.S3() == nil || d.cfg == nil {
		return 0, 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	d.passMu.Lock()
	defer d.passMu.Unlock()

	d.mu.Lock()
	reqDeficit := d.pendingDeficitBytes
	reqHeadroom := d.pendingHeadroomBytes
	d.pendingDeficitBytes = 0
	d.pendingHeadroomBytes = 0
	d.mu.Unlock()

	restorePending := func(restoreDeficit bool) {
		d.mu.Lock()
		if reqHeadroom > d.pendingHeadroomBytes {
			d.pendingHeadroomBytes = reqHeadroom
		}
		if restoreDeficit && reqDeficit > d.pendingDeficitBytes {
			d.pendingDeficitBytes = reqDeficit
		}
		d.mu.Unlock()
	}

	if !IsNASHealthy() {
		restorePending(true)
		return 0, 0, ErrStorageCircuitOpen
	}

	allCands, localTotalBytes, effectiveCap, hasCap, err := scanL1Candidates(ctx, d.storage, d.cfg.GetCacheDir(), d.index, d.registry, d.cfg, true)
	if err != nil {
		restorePending(true)
		return 0, 0, err
	}

	hasHardTarget := hasCap && localTotalBytes > effectiveCap
	if !IsS3Healthy() && reqDeficit == 0 && !hasHardTarget {
		restorePending(false)
		return 0, 0, ErrStorageCircuitOpen
	}
	hardTarget := effectiveCap

	hasSpecTarget := hasCap && reqHeadroom > 0
	var specTarget int64
	if hasSpecTarget {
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
		specTarget = effectiveCap - cappedHeadroom
		if specTarget < 0 {
			specTarget = 0
		}
	}

	urgency := l1ReclaimSpeculative
	if reqDeficit > 0 || hasHardTarget {
		urgency = l1ReclaimHardDeficit
	}

	demoted := 0
	var freed int64
	hadUnreclaimedShortfall := false
	remainingCands := allCands

	if reqDeficit > 0 || hasHardTarget || hasSpecTarget {
		inactiveCount := 0
		for _, c := range allCands {
			if !c.IsBeingWatched {
				inactiveCount++
			}
		}
		targetDisplay := specTarget
		if !hasSpecTarget {
			targetDisplay = hardTarget
		}
		log.Printf("[HybridDemoter] Headroom demotion pass: L1=%.2f GB, target=%.2f GB (cap=%.2f GB, deficitReq=%.2f MB, headroomReq=%.2f MB, candidates=%d)",
			float64(localTotalBytes)/(1024*1024*1024),
			float64(targetDisplay)/(1024*1024*1024),
			float64(effectiveCap)/(1024*1024*1024),
			float64(reqDeficit)/(1024*1024),
			float64(reqHeadroom)/(1024*1024),
			inactiveCount)
		res, rerr := reclaimLocalL1(ctx, l1ReclaimOptions{
			Storage:         d.storage,
			Index:           d.index,
			Registry:        d.registry,
			Config:          d.cfg,
			Demoter:         d,
			EvictContext:    EvictCtxL1Demote,
			Urgency:         urgency,
			BytesToFree:     reqDeficit,
			HardTargetBytes: hardTarget,
			HasHardTarget:   hasHardTarget,
			SpecTargetBytes: specTarget,
			HasSpecTarget:   hasSpecTarget,
			LogPrefix:       "[HybridDemoter]",
			AnalyticsReason: "hybrid_demote",
		}, allCands, localTotalBytes, effectiveCap, hasCap)
		demoted = res.RemovedCount
		freed = res.FreedBytes
		remainingCands = res.Candidates
		localTotalBytes = res.RemainingLocalBytes
		if rerr != nil {
			restorePending(ctx.Err() != nil)
			return demoted, freed, rerr
		}
		if demoted > 0 {
			log.Printf("[HybridDemoter] Reclaimed %d asset(s) (%d bytes) from L1 (remaining L1: %d bytes, cap=%d bytes, deficitReq=%d, headroomReq=%d)",
				demoted, freed, localTotalBytes, effectiveCap, reqDeficit, reqHeadroom)
		}
		hadUnreclaimedShortfall = res.HasHardShortfall || (hasCap && (reqHeadroom > 0 || localTotalBytes > effectiveCap))
	}

	if !IsS3Healthy() {
		return demoted, freed, nil
	}

	now := time.Now().UTC()
	l1Weights := DefaultL1ScoringWeights()

	// Phase 2: Watermark-free lifecycle S3 pre-staging (keep local SSD copy warm as Tier="both").
	prestageList := make([]l1Candidate, 0, len(remainingCands))
	for _, c := range remainingCands {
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
	prestageList = rankL1Candidates(EvictCtxL1Demote, prestageList, d.cfg, &l1Weights, now)

	prestaged := 0
	for _, cand := range prestageList {
		if !hadUnreclaimedShortfall && d.hasUrgentHeadroomPressure() {
			d.TriggerLifecycleScan()
			break
		}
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
			uploadCtx, cancelUpload := context.WithCancel(ctx)
			d.prestageMu.Lock()
			d.prestagePreempted.Store(false)
			d.activePrestageCancel = cancelUpload
			d.prestageMu.Unlock()
			if d.hasPendingDeficit() {
				d.cancelActivePrestage()
			}
			defer func() {
				d.prestageMu.Lock()
				d.activePrestageCancel = nil
				d.prestageMu.Unlock()
				cancelUpload()
			}()

			d.startActiveTransfer(cand.Key, localMeta.URL, cand.Size, "backup")
			defer d.finishActiveTransfer(cand.Key)
			log.Printf("[HybridDemoter] Pre-staging lifecycle-ready %s (%.2f MB, reason=%s) to S3 (keeping L1 warm)",
				cand.Key, float64(cand.Size)/(1024*1024), cand.PrestageReason)
			if uerr := d.storage.S3().UploadFromFileWithProgress(
				WithS3TransferLabel(uploadCtx, "Prestage"),
				cand.Key,
				localPath,
				*localMeta,
				func(stage string, done, total int) {
					d.updateActiveTransfer(cand.Key, stage, done, total)
				},
			); uerr != nil {
				if d.prestagePreempted.Load() && ctx.Err() == nil {
					log.Printf("[HybridDemoter] Pre-stage upload for %s preempted by hard L1 deficit (L1 retained)", cand.Key)
					d.TriggerLifecycleScan()
					return errPrestagePreempted
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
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
			if errors.Is(err, errPrestagePreempted) {
				break
			}
			return demoted, freed, err
		}
	}
	if prestaged > 0 && d.index != nil {
		_ = d.index.Flush()
		log.Printf("[HybridDemoter] Lifecycle pre-staged %d asset(s) to S3 (local L1 copies retained as Tier=both)", prestaged)
	}
	return demoted, freed, nil
}
