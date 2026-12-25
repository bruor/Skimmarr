package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ChunkTarget abstracts the progressive chunk destination for ScratchChunkManager
// (S3 multipart chunks or cross-filesystem NAS staging files).
type ChunkTarget interface {
	Name() string
	IsSequential() bool
	Concurrency() int
	SupportsMultipart(totalSize, configuredChunkSize int64) (chunkSize int64, isMultipart bool)
	PushChunk(ctx context.Context, key string, chunkIndex int, chunkStart int64, r io.Reader, size int64) error
	Commit(ctx context.Context, key string, isMultipart bool, totalParts int, localPartPath string, meta FileMeta, onProgress CommitProgressFunc) error
	ReadCommittedChunk(ctx context.Context, key string, chunkIndex int, chunkStart, offsetInChunk, length int64) (io.ReadCloser, error)
	Cleanup(ctx context.Context, key string) error
}

// S3ChunkTarget adapts a remote StorageBackend (e.g. S3StorageBackend) to ChunkTarget.
type S3ChunkTarget struct {
	storage StorageBackend
}

// NewS3ChunkTarget wraps storage as a ChunkTarget for remote multipart uploads.
func NewS3ChunkTarget(storage StorageBackend) *S3ChunkTarget {
	return &S3ChunkTarget{storage: storage}
}

func (t *S3ChunkTarget) Name() string       { return "s3" }
func (t *S3ChunkTarget) IsSequential() bool { return false }

func (t *S3ChunkTarget) Concurrency() int {
	conc := 4
	var app *App
	if s3b := extractS3Backend(t.storage); s3b != nil {
		app = s3b.runtimeApp()
		if s3b.UploadConcurrency() > 0 {
			return clampConcurrency(s3b.UploadConcurrency(), 4)
		}
	}
	if cfg := app.runtimeConfig(); cfg != nil {
		if sc := cfg.GetS3Config().UploadConcurrency; sc > 0 {
			conc = sc
		}
	}
	return clampConcurrency(conc, 4)
}

func (t *S3ChunkTarget) SupportsMultipart(totalSize, configuredChunkSize int64) (int64, bool) {
	return CalculateDynamicChunkConfig(totalSize, configuredChunkSize)
}

func (t *S3ChunkTarget) PushChunk(ctx context.Context, key string, chunkIndex int, _ int64, r io.Reader, size int64) error {
	return t.storage.UploadChunk(ctx, key, chunkIndex, r, size)
}

func (t *S3ChunkTarget) Commit(ctx context.Context, key string, isMultipart bool, totalParts int, localPartPath string, meta FileMeta, onProgress CommitProgressFunc) error {
	if !isMultipart {
		err := t.storage.CommitLocalFile(ctx, key, localPartPath, meta)
		if err == nil && onProgress != nil {
			onProgress("finalizing", 1, 1)
		}
		return err
	}
	commitCtx := WithCommitProgress(ctx, onProgress)
	return t.storage.Recompose(commitCtx, key, totalParts, meta)
}

func (t *S3ChunkTarget) ReadCommittedChunk(ctx context.Context, key string, chunkIndex int, _ int64, offsetInChunk, length int64) (io.ReadCloser, error) {
	return t.storage.OpenChunkRange(ctx, key, chunkIndex, offsetInChunk, length)
}

func (t *S3ChunkTarget) Cleanup(ctx context.Context, key string) error {
	if cleaner, ok := t.storage.(ChunkCleanupBackend); ok {
		return cleaner.DeleteChunks(ctx, key)
	}
	return nil
}

// ScratchChunkManager manages progressive chunk uploads or NAS staging, enforces TMP_DIR scratch backpressure, and coordinates final commit.
type ScratchChunkManager struct {
	key         string
	state       *FileCacheState
	target      ChunkTarget
	chunkSize   int64
	totalSize   int64
	totalParts  int
	isMultipart bool

	mu              sync.RWMutex
	uploaded        map[int]bool
	uploading       map[int]bool
	recomposing     bool
	recomposed      bool
	recomposeErr    error
	permanentErr    error
	commitStage     string
	commitCompleted int
	commitTotal     int

	// In-flight scratch budget & socket backpressure
	maxInFlightBytes        int64
	minFreeDiskBytes        int64
	defaultMinFreeDiskBytes int64
	inFlightBytes           int64
	budgetMu                sync.Mutex
	budgetChan              chan struct{}

	uploadSem        chan struct{}
	trackDiskFlushes atomic.Bool
	activeUploads    int32
	ringBufferMode   atomic.Bool
	uploadsPaused    atomic.Bool
	degradedErr      error
	ringPunchedCount   atomic.Int64
	ringPunchedBytes   atomic.Int64
	starveYieldDelay   time.Duration
	starveDegradeDelay time.Duration
	ctx                context.Context
	cancel             context.CancelFunc
	uploadCtx          context.Context
	uploadCancel       context.CancelFunc
	wg                 sync.WaitGroup // tracks chunk upload workers
	recomposeWg        sync.WaitGroup // tracks server-side recomposition / commit
}

// CalculateDynamicChunkConfig calculates the optimal chunk size and determines
// whether multipart upload or single-object upload should be used.
func CalculateDynamicChunkConfig(totalSize int64, configuredChunkSize int64) (chunkSize int64, isMultipart bool) {
	const minPartSize = 5 * 1024 * 1024 // 5 MB S3 minimum part limit
	const maxParts = 10000              // S3 maximum multipart limit

	if totalSize <= 0 {
		if configuredChunkSize <= 0 {
			configuredChunkSize = 64 * 1024 * 1024
		}
		return configuredChunkSize, true
	}

	// If configuredChunkSize is explicitly set smaller than 5 MB (e.g. in test suites / mocks),
	// honor the explicit chunk size and enable multipart testing.
	if configuredChunkSize > 0 && configuredChunkSize < minPartSize {
		return configuredChunkSize, true
	}

	// Rule 1: Files <= 5 MB cannot use S3 multipart upload in production (must use single PutObject)
	if totalSize <= minPartSize {
		return totalSize, false
	}

	// Default to configured chunk size
	chunkSize = configuredChunkSize
	if chunkSize < minPartSize {
		chunkSize = minPartSize
	}

	// Rule 2: Ensure total parts never exceed 10,000 (auto-scaled for large files > 640 GB)
	requiredMinPartSize := (totalSize + maxParts - 1) / maxParts
	if chunkSize < requiredMinPartSize {
		// Round up to nearest 1 MB boundary
		chunkSize = ((requiredMinPartSize + 1024*1024 - 1) / (1024 * 1024)) * (1024 * 1024)
	}

	return chunkSize, true
}

// NewScratchChunkManager creates a new chunk manager targeting the given StorageBackend.
func NewScratchChunkManager(state *FileCacheState, storage StorageBackend, chunkSize int64) *ScratchChunkManager {
	var target ChunkTarget
	if storage != nil {
		target = NewS3ChunkTarget(storage)
	}
	return NewScratchChunkManagerWithTarget(state, target, chunkSize)
}

// NewScratchChunkManagerWithTarget creates a chunk manager targeting an explicit ChunkTarget.
func NewScratchChunkManagerWithTarget(state *FileCacheState, target ChunkTarget, chunkSize int64) *ScratchChunkManager {
	totalSize := state.TotalSize
	var dynChunkSize int64
	var isMultipart bool
	if target != nil {
		dynChunkSize, isMultipart = target.SupportsMultipart(totalSize, chunkSize)
	} else {
		dynChunkSize, isMultipart = CalculateDynamicChunkConfig(totalSize, chunkSize)
	}
	if dynChunkSize <= 0 {
		dynChunkSize = totalSize
		if dynChunkSize <= 0 {
			dynChunkSize = 1
		}
	}

	totalParts := int((totalSize + dynChunkSize - 1) / dynChunkSize)
	if totalParts <= 0 || !isMultipart {
		totalParts = 1
	}

	maxInFlight := int64(512 * 1024 * 1024)    // 512MB default (TMP_FILE_MAX_BYTES)
	minFreeDisk := int64(2 * 1024 * 1024 * 1024) // 2GB default (TMP_MIN_DISK_FREE_BYTES)
	if app := state.runtimeApp(); app.runtimeConfig() != nil {
		cfg := app.runtimeConfig()
		maxInFlight = cfg.GetTmpFileMaxBytes()
		minFreeDisk = EffectiveTmpMinDiskFreeBytes(cfg, app.runtimeStorageTopology())
	}

	uploadConc := 4
	if target != nil {
		uploadConc = target.Concurrency()
	}
	uploadConc = clampConcurrency(uploadConc, 4)
	if target != nil && target.IsSequential() {
		uploadConc = 1
	}
	if dynChunkSize > 0 && maxInFlight < 2*dynChunkSize {
		maxInFlight = 2 * dynChunkSize
	}

	ctx, cancel := context.WithCancel(context.Background())
	uploadCtx, uploadCancel := context.WithCancel(ctx)

	return &ScratchChunkManager{
		key:                     state.Key,
		state:                   state,
		target:                  target,
		chunkSize:               dynChunkSize,
		totalSize:               totalSize,
		totalParts:              totalParts,
		isMultipart:             isMultipart,
		maxInFlightBytes:        maxInFlight,
		minFreeDiskBytes:        minFreeDisk,
		defaultMinFreeDiskBytes: minFreeDisk,
		budgetChan:              make(chan struct{}, 1),
		uploadSem:               make(chan struct{}, uploadConc),
		uploaded:                make(map[int]bool),
		uploading:               make(map[int]bool),
		starveYieldDelay:        2 * time.Second,
		starveDegradeDelay:      5 * time.Second,
		ctx:                     ctx,
		cancel:                  cancel,
		uploadCtx:               uploadCtx,
		uploadCancel:            uploadCancel,
	}
}

// NewRingBufferScratchChunkManager creates a targetless sliding ring-buffer ScratchChunkManager
// bounded by TMP_FILE_MAX_BYTES and EffectiveTmpMinDiskFreeBytes.
func NewRingBufferScratchChunkManager(state *FileCacheState) *ScratchChunkManager {
	maxInFlight := int64(512 * 1024 * 1024)
	minFreeDisk := int64(2 * 1024 * 1024 * 1024)
	chunkSize := int64(16 * 1024 * 1024)
	if cfg := state.runtimeApp().runtimeConfig(); cfg != nil {
		if tmpMax := cfg.GetTmpFileMaxBytes(); tmpMax > 0 {
			maxInFlight = tmpMax
		}
		minFreeDisk = EffectiveTmpMinDiskFreeBytes(cfg, state.runtimeApp().runtimeStorageTopology())
		if sc := cfg.GetS3Config().ChunkSize; sc > 0 && sc < chunkSize {
			chunkSize = sc
		}
	}
	if maxInFlight > 0 && chunkSize > maxInFlight/4 {
		chunkSize = maxInFlight / 4
	}
	chunkSize = (chunkSize / 4096) * 4096
	if chunkSize < 4096 {
		chunkSize = 4096
	}
	if maxInFlight < 2*chunkSize {
		maxInFlight = 2 * chunkSize
	}

	var totalSize int64
	var key string
	if state != nil {
		totalSize = state.TotalSize
		key = state.Key
	}
	totalParts := int((totalSize + chunkSize - 1) / chunkSize)
	if totalParts <= 0 {
		totalParts = 1
	}

	ctx, cancel := context.WithCancel(context.Background())
	uploadCtx, uploadCancel := context.WithCancel(ctx)
	m := &ScratchChunkManager{
		key:                     key,
		state:                   state,
		chunkSize:               chunkSize,
		totalSize:               totalSize,
		totalParts:              totalParts,
		isMultipart:             false,
		maxInFlightBytes:        maxInFlight,
		minFreeDiskBytes:        minFreeDisk,
		defaultMinFreeDiskBytes: minFreeDisk,
		budgetChan:              make(chan struct{}, 1),
		uploadSem:               make(chan struct{}, 1),
		uploaded:                make(map[int]bool),
		uploading:               make(map[int]bool),
		starveYieldDelay:        2 * time.Second,
		starveDegradeDelay:      5 * time.Second,
		ctx:                     ctx,
		cancel:                  cancel,
		uploadCtx:               uploadCtx,
		uploadCancel:            uploadCancel,
	}
	m.ringBufferMode.Store(true)
	return m
}

// IsRingBufferMode reports whether this manager is operating as an ephemeral ring buffer.
func (m *ScratchChunkManager) IsRingBufferMode() bool {
	return m != nil && m.ringBufferMode.Load()
}

// RingPunchedCount returns the number of ring-buffer chunks punched to reclaim scratch space.
func (m *ScratchChunkManager) RingPunchedCount() int64 {
	if m == nil {
		return 0
	}
	return m.ringPunchedCount.Load()
}

// RingPunchedBytes returns total bytes freed by ring-buffer hole-punching.
func (m *ScratchChunkManager) RingPunchedBytes() int64 {
	if m == nil {
		return 0
	}
	return m.ringPunchedBytes.Load()
}

// SignalBudget wakes any download workers blocked in WaitScratchBudget.
func (m *ScratchChunkManager) SignalBudget() {
	if m == nil || m.budgetChan == nil {
		return
	}
	select {
	case m.budgetChan <- struct{}{}:
	default:
	}
}

// PauseUploads cancels in-flight chunk uploads without entering ring-buffer mode,
// preserving completed chunk records and local scratch so uploads can resume later.
func (m *ScratchChunkManager) PauseUploads() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.uploadsPaused.Store(true)
	cancel := m.uploadCancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// ResumeUploads re-enables chunk uploads after PauseUploads and triggers any ready chunks.
func (m *ScratchChunkManager) ResumeUploads() {
	if m == nil || m.IsRingBufferMode() {
		return
	}
	m.mu.Lock()
	if !m.uploadsPaused.Load() || m.ctx.Err() != nil {
		m.mu.Unlock()
		return
	}
	m.uploadCtx, m.uploadCancel = context.WithCancel(m.ctx)
	m.uploadsPaused.Store(false)
	m.mu.Unlock()
	m.CheckAndTriggerUploads()
}

// TargetName returns the active ChunkTarget identifier ("s3", "nas", or "").
func (m *ScratchChunkManager) TargetName() string {
	if m == nil || m.target == nil {
		return ""
	}
	return m.target.Name()
}

// ReadCommittedChunk reads a byte range from a chunk committed to the target.
func (m *ScratchChunkManager) ReadCommittedChunk(ctx context.Context, chunkIndex int, offsetInChunk, length int64) (io.ReadCloser, error) {
	if m == nil || m.target == nil {
		return nil, fmt.Errorf("no chunk target configured")
	}
	chunkStart := int64(chunkIndex) * m.chunkSize
	return m.target.ReadCommittedChunk(ctx, m.key, chunkIndex, chunkStart, offsetInChunk, length)
}

// Cleanup removes any staged/remote chunks owned by this chunk manager's target.
func (m *ScratchChunkManager) Cleanup(ctx context.Context) error {
	if m == nil || m.target == nil {
		return nil
	}
	return m.target.Cleanup(ctx, m.key)
}

// IsMultipart returns whether this hydration uses multipart chunked upload.
func (m *ScratchChunkManager) IsMultipart() bool {
	if m == nil {
		return false
	}
	return m.isMultipart
}

var errScratchDeadZoneSaturated = errors.New("scratch budget saturated by unhealable dead-zone chunks")

const deadZoneBudgetExhaustAttempts = 3

// WaitScratchBudget pauses the caller if in-flight un-uploaded bytes exceed budget or disk free space is low.
// In ring-buffer mode (or when sequential NAS staging is blocked on an out-of-order seek), it punches the
// oldest safe chunk behind readers before waiting.
func (m *ScratchChunkManager) WaitScratchBudget(ctx context.Context) error {
	return m.WaitScratchBudgetForOffset(ctx, -1, false)
}

func (m *ScratchChunkManager) runtimeApp() *App {
	if m == nil || m.state == nil {
		return nil
	}
	return m.state.runtimeApp()
}

func (m *ScratchChunkManager) isDiskFreeOK() bool {
	if m == nil {
		return true
	}
	minFree := m.minFreeDiskBytes
	if app := m.runtimeApp(); minFree == m.defaultMinFreeDiskBytes {
		if cfg := app.runtimeConfig(); cfg != nil {
			minFree = EffectiveTmpMinDiskFreeBytes(cfg, app.runtimeStorageTopology())
		}
	}
	diskPath := ""
	if m.state != nil {
		diskPath = m.state.PartPath
	}
	if dir := filepath.Dir(diskPath); dir != "" && dir != "." {
		diskPath = dir
	}
	if diskPath != "" && minFree > 0 {
		diskFree, err := queryDiskFreeSpace(diskPath)
		return err != nil || diskFree >= uint64(minFree)
	}
	return true
}

func (m *ScratchChunkManager) maybeReclaimSharedL1ForTmp(urgent bool) bool {
	if m == nil {
		return false
	}
	app := m.runtimeApp()
	reg := app.runtimeRegistry()
	cfg := app.runtimeConfig()
	if reg == nil || cfg == nil || !app.isNASHealthy() {
		return false
	}
	topo := app.runtimeStorageTopology()
	if topo == nil || !topo.SameFilesystem || !topo.UsesCacheDir {
		return false
	}
	diskPath := ""
	if m.state != nil {
		diskPath = m.state.PartPath
	}
	if dir := filepath.Dir(diskPath); dir != "" && dir != "." {
		diskPath = dir
	} else {
		diskPath = cfg.GetTmpDir()
	}
	if diskPath == "" {
		return false
	}
	l1Floor := EffectiveCacheMinDiskFreeBytes(cfg, topo)
	if l1Floor <= 0 {
		return false
	}
	diskFree, err := queryDiskFreeSpace(diskPath)
	if err != nil || diskFree >= uint64(l1Floor) {
		return false
	}
	return reg.ReclaimL1ForTmpPressure(int64(uint64(l1Floor)-diskFree), urgent) > 0
}

func (m *ScratchChunkManager) canBypassSoftBudget(offset int64, isHealing bool, inFlight int64) bool {
	if m == nil || offset < 0 || m.IsRingBufferMode() || m.target == nil || !m.isMultipart || m.chunkSize <= 0 || m.state == nil || m.state.RangeSet == nil {
		return false
	}
	softCap := m.maxInFlightBytes + 2*m.chunkSize
	if inFlight >= softCap {
		return false
	}
	chunkIdx := int(offset / m.chunkSize)
	if chunkIdx < 0 || chunkIdx >= m.totalParts {
		return false
	}
	m.mu.RLock()
	alreadyUploaded := m.uploaded[chunkIdx]
	seqBlocked := false
	if m.target.IsSequential() {
		for j := 0; j < chunkIdx; j++ {
			if !m.uploaded[j] {
				seqBlocked = true
				break
			}
		}
	}
	m.mu.RUnlock()
	if alreadyUploaded || seqBlocked {
		return false
	}
	cStart, cEnd := m.chunkBounds(chunkIdx)
	chunkLen := cEnd - cStart
	if chunkLen <= 0 {
		return false
	}
	existing := m.state.RangeSet.CoveredBytesIn(cStart, cEnd)
	if existing <= 0 || existing >= chunkLen {
		return false
	}
	if isHealing {
		return true
	}
	if existing >= chunkLen/2 {
		hasGap, _ := m.state.Gaps.InspectRange(cStart, cEnd, deadZoneBudgetExhaustAttempts)
		return !hasGap
	}
	return false
}

func (m *ScratchChunkManager) isSaturatedByUnhealableGaps() bool {
	if m == nil || m.IsRingBufferMode() || m.target == nil || !m.isMultipart || m.chunkSize <= 0 || m.uploadsPaused.Load() || m.state == nil || m.state.RangeSet == nil || m.state.Gaps == nil || !m.state.Gaps.HasAny() {
		return false
	}
	if atomic.LoadInt32(&m.activeUploads) > 0 {
		return false
	}
	m.mu.RLock()
	for _, inProg := range m.uploading {
		if inProg {
			m.mu.RUnlock()
			return false
		}
	}
	uploaded := make([]bool, m.totalParts)
	for i := 0; i < m.totalParts; i++ {
		uploaded[i] = m.uploaded[i]
	}
	m.mu.RUnlock()

	var pinnedByExhausted int64
	for i := 0; i < m.totalParts; i++ {
		if uploaded[i] {
			continue
		}
		cStart, cEnd := m.chunkBounds(i)
		cLen := cEnd - cStart
		if cLen <= 0 {
			continue
		}
		covered := m.state.RangeSet.CoveredBytesIn(cStart, cEnd)
		if covered <= 0 {
			continue
		}
		if covered >= cLen {
			m.CheckAndTriggerUploads()
			return false
		}
		_, hasExhausted := m.state.Gaps.InspectRange(cStart, cEnd, deadZoneBudgetExhaustAttempts)
		if hasExhausted {
			pinnedByExhausted += covered
		}
	}
	return pinnedByExhausted > 0 && (m.maxInFlightBytes-pinnedByExhausted) < m.chunkSize
}

// HasScratchBudgetForOffset performs a non-blocking check of whether a worker at offset
// may proceed immediately without waiting in WaitScratchBudgetForOffset.
func (m *ScratchChunkManager) HasScratchBudgetForOffset(offset int64, isHealing bool) bool {
	if m == nil {
		return true
	}
	m.budgetMu.Lock()
	inFlight := m.inFlightBytes
	m.budgetMu.Unlock()
	if !m.isDiskFreeOK() {
		return false
	}
	if inFlight < m.maxInFlightBytes || m.canBypassSoftBudget(offset, isHealing, inFlight) {
		if reg := m.runtimeApp().runtimeRegistry(); reg != nil && reg.CanProbeTmpPressure() {
			m.maybeReclaimSharedL1ForTmp(false)
		}
		return true
	}
	return false
}

// WaitScratchBudgetForOffset pauses the caller when scratch budget or disk free space is exhausted,
// while allowing healers and >=50%-complete non-gapped chunks to bypass the soft cap (still honoring
// minFreeDiskBytes) so partial chunks can finish, upload, and reclaim scratch.
func (m *ScratchChunkManager) WaitScratchBudgetForOffset(ctx context.Context, offset int64, isHealing bool) error {
	if m == nil {
		return nil
	}

	var blockedSince time.Time
	yieldedForContention := false

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.ctx.Done():
			return m.ctx.Err()
		default:
		}

		m.budgetMu.Lock()
		inFlight := m.inFlightBytes
		m.budgetMu.Unlock()

		diskOK := m.isDiskFreeOK()
		budgetOK := inFlight < m.maxInFlightBytes || m.canBypassSoftBudget(offset, isHealing, inFlight)

		if budgetOK && diskOK {
			if reg := m.runtimeApp().runtimeRegistry(); reg != nil && reg.CanProbeTmpPressure() {
				m.maybeReclaimSharedL1ForTmp(false)
			}
			return nil
		}

		if blockedSince.IsZero() {
			blockedSince = time.Now()
		}
		if !diskOK && m.maybeReclaimSharedL1ForTmp(true) {
			continue
		}

		if diskOK && !budgetOK && !m.IsRingBufferMode() && m.target != nil && m.state != nil {
			if m.isSaturatedByUnhealableGaps() {
				if m.state.HasActiveClients() {
					log.Printf("[ScratchChunkManager] Scratch budget for %s saturated by unhealable dead-zone chunks; degrading active stream to TMP_DIR ring buffer", m.key)
					m.enterRingBufferMode(errScratchDeadZoneSaturated)
					continue
				}
				if m.state.IsBackgroundPrehydrating() {
					log.Printf("[ScratchChunkManager] Background prehydration %s scratch budget saturated by unhealable dead-zone chunks; aborting uncommittable prehydration", m.key)
					return errScratchDeadZoneSaturated
				}
				// Live grace hold with 0 active clients: wait quietly until a client reconnects or grace expires.
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-m.ctx.Done():
					return m.ctx.Err()
				case <-m.budgetChan:
				case <-time.After(100 * time.Millisecond):
				}
				continue
			}
		}

		if !m.IsRingBufferMode() && m.target != nil && m.state != nil {
			starveAge, hasStarving := m.state.OldestStarvationDuration()
			minReadAhead, hasUnfinishedReader := m.state.MinReaderReadAhead()
			blockAge := time.Since(blockedSince)
			yieldDelay := m.starveYieldDelay
			if yieldDelay <= 0 {
				yieldDelay = 2 * time.Second
			}
			degradeDelay := m.starveDegradeDelay
			if degradeDelay <= 0 {
				degradeDelay = 5 * time.Second
			}
			lowReadAhead := int64(64 * 1024 * 1024)
			if m.maxInFlightBytes > 0 && m.maxInFlightBytes/4 < lowReadAhead {
				lowReadAhead = m.maxInFlightBytes / 4
			}

			lowBufferOrDisk := (!diskOK && m.state.HasActiveClients()) || (hasUnfinishedReader && minReadAhead < lowReadAhead) || hasStarving
			if !yieldedForContention && blockAge >= yieldDelay && lowBufferOrDisk {
				yieldedForContention = true
				if pm := m.runtimeApp().runtimePrehydration(); pm != nil {
					contendedTier := m.target.Name()
					if !diskOK {
						contendedTier = ""
					}
					pm.YieldForTierContention(contendedTier, fmt.Sprintf("Live playback %s upload contention", m.target.Name()))
				}
			}

			if hasStarving && blockAge >= degradeDelay && starveAge >= degradeDelay {
				log.Printf("[ScratchChunkManager] %s upload for %s too slow for live playback (blocked=%s, starving=%s); unpairing to TMP_DIR ring buffer",
					m.target.Name(), m.key, blockAge.Round(time.Millisecond), starveAge.Round(time.Millisecond))
				m.enterRingBufferMode(fmt.Errorf("%s target upload too slow for live playback", m.target.Name()))
				continue
			}
		}

		allowPunch := m.IsRingBufferMode() || (m.target != nil && m.target.IsSequential() && atomic.LoadInt32(&m.activeUploads) == 0)
		if allowPunch && m.tryPunchBackRingBuffer() {
			continue
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.ctx.Done():
			return m.ctx.Err()
		case <-m.budgetChan:
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// AddInFlightBytes increments the recorded un-uploaded scratch bytes.
func (m *ScratchChunkManager) AddInFlightBytes(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.budgetMu.Lock()
	m.inFlightBytes += n
	m.budgetMu.Unlock()
}

// SubInFlightBytes decrements the un-uploaded scratch bytes and signals waiting workers.
func (m *ScratchChunkManager) SubInFlightBytes(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.budgetMu.Lock()
	m.inFlightBytes -= n
	if m.inFlightBytes < 0 {
		m.inFlightBytes = 0
	}
	m.budgetMu.Unlock()

	select {
	case m.budgetChan <- struct{}{}:
	default:
	}
}

// GetInFlightBytes returns the current un-uploaded scratch bytes tracked for this file.
func (m *ScratchChunkManager) GetInFlightBytes() int64 {
	if m == nil {
		return 0
	}
	m.budgetMu.Lock()
	val := m.inFlightBytes
	m.budgetMu.Unlock()
	return val
}

// GetMaxInFlightBytes returns the configured scratch disk budget for this manager.
func (m *ScratchChunkManager) GetMaxInFlightBytes() int64 {
	if m == nil {
		return 0
	}
	return m.maxInFlightBytes
}

// TotalParts returns the total calculated chunk count.
func (m *ScratchChunkManager) TotalParts() int {
	return m.totalParts
}

// ChunkSize returns the chunk size.
func (m *ScratchChunkManager) ChunkSize() int64 {
	return m.chunkSize
}

// IsChunkUploaded returns true if the specified chunk is safely stored remotely.
func (m *ScratchChunkManager) IsChunkUploaded(chunkIndex int) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.uploaded[chunkIndex]
}

// GetUploadedChunkCount returns the number of chunks currently committed to the staging target.
func (m *ScratchChunkManager) GetUploadedChunkCount() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.uploaded)
}

// GetUploadedRanges returns sorted, merged [start, end) intervals for chunks committed to the staging target.
func (m *ScratchChunkManager) GetUploadedRanges() [][]int64 {
	if m == nil || m.chunkSize <= 0 {
		return nil
	}
	m.mu.RLock()
	if len(m.uploaded) == 0 {
		m.mu.RUnlock()
		return nil
	}
	indices := make([]int, 0, len(m.uploaded))
	for idx, done := range m.uploaded {
		if done {
			indices = append(indices, idx)
		}
	}
	m.mu.RUnlock()

	if len(indices) == 0 {
		return nil
	}
	sort.Ints(indices)

	merged := make([][]int64, 0, len(indices))
	for _, idx := range indices {
		start, end := m.chunkBounds(idx)
		if end <= start {
			continue
		}
		if n := len(merged); n > 0 && merged[n-1][1] >= start {
			if end > merged[n-1][1] {
				merged[n-1][1] = end
			}
			continue
		}
		merged = append(merged, []int64{start, end})
	}
	return merged
}

// AllChunksUploaded returns true when all expected multipart chunks have been pushed to the target.
func (m *ScratchChunkManager) AllChunksUploaded() bool {
	if m == nil || !m.isMultipart || m.totalParts <= 0 {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.uploaded) >= m.totalParts
}

// SetTrackDiskFlushes controls whether CheckAndTriggerUploads gates on DiskRangeSet
// (bytes flushed to disk by WritebackPipeline) vs RangeSet.
func (m *ScratchChunkManager) SetTrackDiskFlushes(enabled bool) {
	if m == nil {
		return
	}
	m.trackDiskFlushes.Store(enabled)
}

func (m *ScratchChunkManager) activeRangeSet() *RangeSet {
	if m.trackDiskFlushes.Load() && m.state.DiskRangeSet != nil {
		return m.state.DiskRangeSet
	}
	return m.state.RangeSet
}

// CheckAndTriggerUploads inspects RangeSet (or DiskRangeSet when pipelined) to see if any new chunks can be queued to the target.
func (m *ScratchChunkManager) CheckAndTriggerUploads() {
	if m == nil || m.target == nil || m.IsRingBufferMode() || m.uploadsPaused.Load() {
		return
	}

	rs := m.activeRangeSet()
	sequential := m.target.IsSequential()

	m.mu.Lock()
	if m.IsRingBufferMode() || m.uploadsPaused.Load() || m.recomposed || m.permanentErr != nil {
		m.mu.Unlock()
		return
	}

	if !m.isMultipart {
		m.mu.Unlock()
		if rs.HasAvailable(0, m.totalSize) {
			m.AttemptRecompose()
		}
		return
	}

	var candidates []int
	for i := 0; i < m.totalParts; i++ {
		if m.uploaded[i] {
			continue
		}
		if m.uploading[i] {
			if sequential {
				break
			}
			continue
		}
		chunkStart := int64(i) * m.chunkSize
		chunkLen := m.chunkSize
		if chunkStart+chunkLen > m.totalSize {
			chunkLen = m.totalSize - chunkStart
		}

		if rs.HasAvailable(chunkStart, chunkLen) {
			m.uploading[i] = true
			candidates = append(candidates, i)
			if sequential {
				break
			}
		} else if sequential {
			break
		}
	}
	m.mu.Unlock()

	for _, idx := range candidates {
		m.wg.Add(1)
		atomic.AddInt32(&m.activeUploads, 1)
		go m.uploadWorker(idx)
	}
}

func (m *ScratchChunkManager) uploadWorker(chunkIndex int) {
	defer m.wg.Done()
	defer atomic.AddInt32(&m.activeUploads, -1)

	select {
	case m.uploadSem <- struct{}{}:
	case <-m.ctx.Done():
		m.mu.Lock()
		m.uploading[chunkIndex] = false
		m.mu.Unlock()
		return
	}
	defer func() { <-m.uploadSem }()

	if m.IsRingBufferMode() || m.uploadsPaused.Load() {
		m.mu.Lock()
		m.uploading[chunkIndex] = false
		m.mu.Unlock()
		return
	}

	chunkStart := int64(chunkIndex) * m.chunkSize
	chunkLen := m.chunkSize
	if chunkStart+chunkLen > m.totalSize {
		chunkLen = m.totalSize - chunkStart
	}

	// Open read-write handle so fallocate(FALLOC_FL_PUNCH_HOLE) succeeds (O_RDONLY fails with EBADF)
	f, err := os.OpenFile(m.state.PartPath, os.O_RDWR, 0644)
	if err != nil {
		log.Printf("[ScratchChunkManager] Failed to open local scratch for chunk %d of %s: %v", chunkIndex, m.key, err)
		m.mu.Lock()
		m.uploading[chunkIndex] = false
		m.mu.Unlock()
		return
	}
	defer f.Close()

	// Retry up to 3 times with exponential backoff
	targetName := m.target.Name()
	m.mu.RLock()
	upCtx := m.uploadCtx
	m.mu.RUnlock()
	if upCtx == nil {
		upCtx = m.ctx
	}
	var uploadErr error
	for attempt := 1; attempt <= 3; attempt++ {
		if m.IsRingBufferMode() || m.uploadsPaused.Load() || m.ctx.Err() != nil || upCtx.Err() != nil {
			m.mu.Lock()
			m.uploading[chunkIndex] = false
			m.mu.Unlock()
			return
		}
		sectionReader := io.NewSectionReader(f, chunkStart, chunkLen)
		uploadErr = m.target.PushChunk(upCtx, m.key, chunkIndex, chunkStart, sectionReader, chunkLen)
		if uploadErr == nil || m.ctx.Err() != nil || upCtx.Err() != nil || m.IsRingBufferMode() || m.uploadsPaused.Load() {
			break
		}
		backoff := time.Duration(1<<(attempt-1)) * 500 * time.Millisecond
		log.Printf("[ScratchChunkManager] PushChunk (%s) failed for %s chunk %d (attempt %d/3): %v. Retrying in %s...",
			targetName, m.key, chunkIndex, attempt, uploadErr, backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-m.ctx.Done():
			timer.Stop()
			m.mu.Lock()
			m.uploading[chunkIndex] = false
			m.mu.Unlock()
			return
		case <-upCtx.Done():
			timer.Stop()
			m.mu.Lock()
			m.uploading[chunkIndex] = false
			m.mu.Unlock()
			return
		}
	}

	if m.IsRingBufferMode() || m.uploadsPaused.Load() || upCtx.Err() != nil {
		m.mu.Lock()
		m.uploading[chunkIndex] = false
		m.mu.Unlock()
		return
	}

	if uploadErr != nil {
		if m.ctx.Err() != nil {
			m.mu.Lock()
			m.uploading[chunkIndex] = false
			m.mu.Unlock()
			return
		}
		app := m.runtimeApp()
		if targetName == "s3" {
			app.recordS3Failure(uploadErr)
		} else if targetName == "nas" {
			app.recordNASFailure(uploadErr)
		}
		if m.state != nil && m.state.HasActiveClients() {
			log.Printf("[ScratchChunkManager] PushChunk (%s) failed for %s chunk %d (%v); degrading active stream to TMP_DIR ring buffer",
				targetName, m.key, chunkIndex, uploadErr)
			m.enterRingBufferMode(uploadErr)
			return
		}

		log.Printf("[ScratchChunkManager] PushChunk (%s) permanently failed for %s chunk %d after 3 attempts: %v",
			targetName, m.key, chunkIndex, uploadErr)
		m.mu.Lock()
		m.uploading[chunkIndex] = false
		if m.permanentErr == nil {
			m.permanentErr = uploadErr
		}
		m.mu.Unlock()
		m.cancel()
		m.SignalBudget()
		target := m.target
		key := m.key
		go func() {
			delCtx, cancel := context.WithTimeout(context.Background(), asyncChunkCleanupTimeout)
			defer cancel()
			if err := target.Cleanup(delCtx, key); err != nil {
				log.Printf("[ScratchChunkManager] Async Cleanup (%s) failed for %s: %v", targetName, key, err)
			}
		}()
		return
	}

	m.mu.Lock()
	if m.IsRingBufferMode() {
		m.uploading[chunkIndex] = false
		m.mu.Unlock()
		return
	}
	m.uploaded[chunkIndex] = true
	m.uploading[chunkIndex] = false
	completedCount := len(m.uploaded)
	m.mu.Unlock()

	app := m.runtimeApp()
	if targetName == "s3" {
		app.recordS3Success()
	} else if targetName == "nas" {
		app.recordNASSuccess()
	}

	// 1. Deallocate physical disk blocks (Linux hole punching)
	if m.state != nil {
		m.state.partIOMu.Lock()
	}
	if punchErr := PunchHole(f.Fd(), chunkStart, chunkLen); punchErr != nil {
		log.Printf("[ScratchChunkManager] WARNING: PunchHole failed for %s chunk %d [%d, %d): %v",
			m.key, chunkIndex, chunkStart, chunkStart+chunkLen, punchErr)
	}

	// 2. Evict clean pages from host OS cache for this uploaded chunk
	FadviseDontNeed(f.Fd(), chunkStart, chunkLen)
	if m.state != nil {
		m.state.partIOMu.Unlock()
	}

	// 3. Release scratch budget and signal download workers
	m.SubInFlightBytes(chunkLen)

	log.Printf("[ScratchChunkManager] Successfully pushed chunk %d/%d (%.2f MB) to %s for %s",
		chunkIndex+1, m.totalParts, float64(chunkLen)/(1024*1024), targetName, m.key)

	// If all chunks pushed, attempt final commit/recomposition; otherwise pipeline next sequential chunk if applicable.
	if completedCount == m.totalParts {
		m.AttemptRecompose()
	} else if m.target.IsSequential() {
		m.CheckAndTriggerUploads()
	}
}

func (m *ScratchChunkManager) chunkBounds(chunkIndex int) (int64, int64) {
	cStart := int64(chunkIndex) * m.chunkSize
	cEnd := cStart + m.chunkSize
	if m.totalSize > 0 && cEnd > m.totalSize {
		cEnd = m.totalSize
	}
	return cStart, cEnd
}

func (m *ScratchChunkManager) clearStateRange(cStart, cEnd int64) int64 {
	if m.state == nil || cStart >= cEnd {
		return 0
	}
	var removed int64
	if m.state.RangeSet != nil {
		removed = m.state.RangeSet.Remove(cStart, cEnd)
	}
	if m.state.DiskRangeSet != nil {
		m.state.DiskRangeSet.Remove(cStart, cEnd)
	}
	if m.state.LiveBuffer != nil {
		m.state.LiveBuffer.RemoveRange(cStart, cEnd)
	}
	return removed
}

// enterRingBufferMode transitions an active target upload mid-stream into an ephemeral TMP_DIR ring buffer
// so active playback completes smoothly despite S3 or NAS outages.
func (m *ScratchChunkManager) enterRingBufferMode(err error) {
	if m == nil {
		return
	}

	m.mu.Lock()
	if m.ringBufferMode.Load() {
		m.mu.Unlock()
		return
	}
	m.ringBufferMode.Store(true)
	if m.degradedErr == nil {
		m.degradedErr = err
	}
	var uploadedIndices []int
	for idx, ok := range m.uploaded {
		if ok {
			uploadedIndices = append(uploadedIndices, idx)
		}
	}
	m.uploaded = make(map[int]bool)
	m.uploading = make(map[int]bool)
	target := m.target
	key := m.key
	uploadCancel := m.uploadCancel
	m.mu.Unlock()

	if uploadCancel != nil {
		uploadCancel()
	}

	if m.state != nil {
		minOff, _, _, hasReaders := m.state.GetReaderOffsetBounds()
		for _, idx := range uploadedIndices {
			cStart, cEnd := m.chunkBounds(idx)
			m.clearStateRange(cStart, cEnd)
			if hasReaders && cEnd <= minOff {
				m.state.AdvanceRingFloorOffset(cEnd)
			}
		}
		m.state.SetTargetTier(TierTmp)
		releaseAccountedCacheBytes(m.state)

		m.state.Lock.Lock()
		for _, ch := range m.state.Clients {
			safeSignal(ch)
		}
		m.state.Lock.Unlock()
		select {
		case m.state.NotifyChan <- struct{}{}:
		default:
		}
	}

	m.SignalBudget()

	if target != nil {
		app := m.runtimeApp()
		targetName := target.Name()
		skipCleanup := (targetName == "s3" && !app.isS3Healthy()) || (targetName == "nas" && !app.isNASHealthy())
		if !skipCleanup {
			go func() {
				delCtx, cancel := context.WithTimeout(context.Background(), asyncChunkCleanupTimeout)
				defer cancel()
				if cerr := target.Cleanup(delCtx, key); cerr != nil && !errors.Is(cerr, ErrStorageCircuitOpen) {
					log.Printf("[ScratchChunkManager] Async Cleanup (%s) after ring degradation failed for %s: %v", targetName, key, cerr)
				}
			}()
		}
	}
}

// InvalidateUploadedChunk marks chunkIndex un-uploaded and removes its range so readers can re-fetch from upstream.
func (m *ScratchChunkManager) InvalidateUploadedChunk(chunkIndex int) {
	if m == nil || chunkIndex < 0 {
		return
	}
	m.mu.Lock()
	delete(m.uploaded, chunkIndex)
	delete(m.uploading, chunkIndex)
	m.mu.Unlock()

	cStart, cEnd := m.chunkBounds(chunkIndex)
	m.clearStateRange(cStart, cEnd)

	if m.state != nil {
		m.state.LowerRingFloorOffset(cStart)
		m.state.Lock.Lock()
		for _, ch := range m.state.Clients {
			safeSignal(ch)
		}
		m.state.Lock.Unlock()
		select {
		case m.state.NotifyChan <- struct{}{}:
		default:
		}
	}
	m.SignalBudget()
}

func (m *ScratchChunkManager) tryPunchBackRingBuffer() bool {
	if m == nil || m.state == nil || m.chunkSize <= 0 {
		return false
	}

	minOff, maxOff, protectedOffsets, hasReaders := m.state.GetReaderOffsetBounds()
	if !hasReaders {
		return false
	}

	protectedChunks := make(map[int]bool, len(protectedOffsets))
	for _, off := range protectedOffsets {
		if off < 0 {
			off = 0
		}
		protectedChunks[int(off/m.chunkSize)] = true
	}

	m.mu.RLock()
	uploadedSnap := make(map[int]bool, len(m.uploaded))
	for k, v := range m.uploaded {
		uploadedSnap[k] = v
	}
	uploadingSnap := make(map[int]bool, len(m.uploading))
	for k, v := range m.uploading {
		uploadingSnap[k] = v
	}
	m.mu.RUnlock()

	isDiskMat := m.state.IsDiskMaterialized()
	diskRS := m.state.DiskRangeSet
	rs := m.state.RangeSet
	if rs == nil {
		return false
	}

	lookback := m.chunkSize
	if m.maxInFlightBytes > 0 && m.maxInFlightBytes/4 < lookback {
		lookback = m.maxInFlightBytes / 4
	}

	type punchCand struct {
		start int64
		end   int64
	}
	var p1, p2, p3 *punchCand
	isRing := m.IsRingBufferMode()
	seen := make(map[int]bool)

	for _, r := range rs.Clone() {
		if r.End <= r.Start {
			continue
		}
		startIdx := int(r.Start / m.chunkSize)
		endIdx := int((r.End - 1) / m.chunkSize)
		for idx := startIdx; idx <= endIdx; idx++ {
			if seen[idx] || protectedChunks[idx] || uploadedSnap[idx] || uploadingSnap[idx] {
				continue
			}
			seen[idx] = true
			cStart, cEnd := m.chunkBounds(idx)
			if cEnd <= cStart {
				continue
			}
			if isRing {
				rsCovered := rs.CoveredBytesIn(cStart, cEnd)
				if rsCovered <= 0 {
					continue
				}
				if isDiskMat && diskRS != nil && diskRS.CoveredBytesIn(cStart, cEnd) < rsCovered {
					continue
				}
			} else {
				if cStart < r.Start || cEnd > r.End {
					continue
				}
				if isDiskMat && diskRS != nil && !diskRS.HasAvailable(cStart, cEnd-cStart) {
					continue
				}
			}

			if cEnd <= minOff-lookback {
				if p1 == nil || cStart < p1.start {
					p1 = &punchCand{start: cStart, end: cEnd}
				}
			} else if cEnd <= minOff {
				if p2 == nil || cStart < p2.start {
					p2 = &punchCand{start: cStart, end: cEnd}
				}
			} else if isRing && cStart >= maxOff+m.chunkSize {
				if p3 == nil || cStart > p3.start {
					p3 = &punchCand{start: cStart, end: cEnd}
				}
			}
		}
	}

	var chosen *punchCand
	advanceFloor := false
	switch {
	case p1 != nil:
		chosen = p1
		advanceFloor = true
	case p2 != nil:
		chosen = p2
		advanceFloor = true
	case p3 != nil:
		chosen = p3
		advanceFloor = false
	default:
		return false
	}

	m.state.partIOMu.Lock()
	curMinOff, curMaxOff, curProtected, curHasReaders := m.state.GetReaderOffsetBounds()
	if !curHasReaders {
		m.state.partIOMu.Unlock()
		return false
	}
	chosenIdx := int(chosen.start / m.chunkSize)
	readerProtected := false
	for _, off := range curProtected {
		if off < 0 {
			off = 0
		}
		if int(off/m.chunkSize) == chosenIdx {
			readerProtected = true
			break
		}
	}
	if readerProtected || (advanceFloor && chosen.end > curMinOff) || (!advanceFloor && (!m.IsRingBufferMode() || chosen.start < curMaxOff+m.chunkSize)) {
		m.state.partIOMu.Unlock()
		return false
	}

	removed := m.clearStateRange(chosen.start, chosen.end)

	if m.state.PartPath != "" && FileExists(m.state.PartPath) {
		if f, err := os.OpenFile(m.state.PartPath, os.O_RDWR, 0644); err == nil {
			_ = PunchHole(f.Fd(), chosen.start, chosen.end-chosen.start)
			FadviseDontNeed(f.Fd(), chosen.start, chosen.end-chosen.start)
			_ = f.Close()
		}
	}
	m.state.partIOMu.Unlock()

	if advanceFloor {
		m.state.AdvanceRingFloorOffset(chosen.end)
	}

	m.ringPunchedCount.Add(1)
	freedLen := chosen.end - chosen.start
	if removed > 0 {
		m.ringPunchedBytes.Add(removed)
		m.SubInFlightBytes(removed)
	} else {
		m.ringPunchedBytes.Add(freedLen)
		m.SubInFlightBytes(freedLen)
	}
	return true
}

// IsRecomposed returns true if the monolithic S3 object has been sealed.
func (m *ScratchChunkManager) IsRecomposed() bool {
	if m == nil || m.IsRingBufferMode() {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.recomposed
}

// setCommitProgress records the active commit stage and item progress under lock.
func (m *ScratchChunkManager) setCommitProgress(stage string, completed, total int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.commitStage = stage
	m.commitCompleted = completed
	m.commitTotal = total
	m.mu.Unlock()
}

// GetCommitProgress returns the current S3 commit/recomposition stage and phase counts.
func (m *ScratchChunkManager) GetCommitProgress() *CommitProgress {
	if m == nil || m.IsRingBufferMode() {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.recomposed {
		total := m.commitTotal
		if total <= 0 {
			total = 1
		}
		return &CommitProgress{Stage: "finalizing", Completed: total, Total: total}
	}

	if m.commitStage == "staging" || m.commitStage == "recomposing" || m.commitStage == "finalizing" {
		return &CommitProgress{
			Stage:     m.commitStage,
			Completed: m.commitCompleted,
			Total:     m.commitTotal,
		}
	}

	isNAS := m.target != nil && m.target.Name() == "nas"
	if m.isMultipart && m.totalParts > 0 {
		uploaded := len(m.uploaded)
		if uploaded < m.totalParts {
			stage := "uploading"
			if isNAS {
				stage = "staging"
			}
			return &CommitProgress{
				Stage:     stage,
				Completed: uploaded,
				Total:     m.totalParts,
			}
		}
		stage := "recomposing"
		if isNAS {
			stage = "finalizing"
		}
		return &CommitProgress{
			Stage:     stage,
			Completed: 0,
			Total:     m.totalParts,
		}
	}

	return &CommitProgress{
		Stage:     "finalizing",
		Completed: 0,
		Total:     1,
	}
}

// AttemptRecompose commits uploaded chunks or staged files to the target destination.
func (m *ScratchChunkManager) AttemptRecompose() {
	if m == nil || m.target == nil || m.IsRingBufferMode() {
		return
	}
	isNAS := m.target.Name() == "nas"

	m.mu.Lock()
	if m.IsRingBufferMode() || m.recomposing || m.recomposed || m.permanentErr != nil {
		m.mu.Unlock()
		return
	}
	if m.isMultipart && len(m.uploaded) < m.totalParts {
		m.mu.Unlock()
		return
	}
	m.recomposing = true
	m.recomposeErr = nil
	if m.isMultipart && !isNAS {
		m.commitStage = "recomposing"
		m.commitCompleted = 0
		m.commitTotal = m.totalParts
	} else {
		m.commitStage = "finalizing"
		m.commitCompleted = 0
		m.commitTotal = 1
	}
	m.mu.Unlock()

	m.recomposeWg.Add(1)
	go func() {
		defer m.recomposeWg.Done()

		app := m.runtimeApp()
		if m.state.GetTailMetaOffset() == 0 {
			if off := sniffStateTailMetaOffset(m.state, nil); off > 0 {
				m.state.SetTailMetaOffset(off)
				if reg := app.runtimeRegistry(); reg != nil {
					reg.SetKeyTailMetaOffset(m.state.Key, off)
				}
			}
		}

		m.state.Lock.Lock()
		meta := FileMeta{
			URL:           m.state.URL,
			TotalSize:     m.state.TotalSize,
			ContentType:   m.state.ContentType,
			ETag:          m.state.ETag,
			LastModified:  m.state.LastModified,
			LastValidated: m.state.LastValidated,
			Completed:     true,
		}
		m.state.Lock.Unlock()
		meta.TailMetaOffset = m.state.GetTailMetaOffset()

		targetName := m.target.Name()
		if !m.isMultipart {
			log.Printf("[ScratchChunkManager] Non-multipart asset (%.2f MB). Committing direct to %s for %s...",
				float64(m.totalSize)/(1024*1024), targetName, m.key)
		} else {
			log.Printf("[ScratchChunkManager] All %d chunks pushed to %s. Starting final commit for %s...", m.totalParts, targetName, m.key)
			if targetName == "s3" && m.AllChunksUploaded() {
				if idx := app.runtimeCacheIndex(); idx != nil {
					idx.RecordPendingRecompose(m.key, meta, m.chunkSize, m.totalParts, false)
				}
			}
		}

		err := m.target.Commit(m.ctx, m.key, m.isMultipart, m.totalParts, m.state.PartPath, meta, m.setCommitProgress)
		if err == nil {
			m.mu.RLock()
			stage := m.commitStage
			total := m.commitTotal
			m.mu.RUnlock()
			if stage != "finalizing" {
				if total <= 0 {
					total = 1
				}
				m.setCommitProgress("finalizing", total, total)
			}
		}

		if err != nil {
			log.Printf("[ScratchChunkManager] Server-side recomposition/commit failed for %s: %v", m.key, err)
			m.mu.Lock()
			m.recomposing = false
			m.recomposeErr = err
			m.mu.Unlock()
			return
		}

		m.mu.Lock()
		m.recomposed = true
		m.recomposing = false
		m.recomposeErr = nil
		m.mu.Unlock()

		log.Printf("[ScratchChunkManager] Server-side recomposition SUCCESS for %s. Monolithic object sealed.", m.key)

		// Wake up any waiting client readers
		m.state.Lock.Lock()
		for _, ch := range m.state.Clients {
			safeSignal(ch)
		}
		m.state.Lock.Unlock()
	}()
}

// WaitAndRecompose triggers any remaining chunk uploads, waits for all uploads to finish,
// and waits for server-side recomposition (or direct CommitLocalFile) to seal the S3 object.
func (m *ScratchChunkManager) WaitAndRecompose(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if m.IsRingBufferMode() {
		m.mu.RLock()
		dErr := m.degradedErr
		m.mu.RUnlock()
		return dErr
	}
	if m.IsRecomposed() {
		return nil
	}

	waitWG := func(wg *sync.WaitGroup) error {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-m.ctx.Done():
			m.mu.RLock()
			permErr := m.permanentErr
			m.mu.RUnlock()
			if permErr != nil {
				return permErr
			}
			return m.ctx.Err()
		}
	}

	// Ensure any remaining completed chunks (e.g. final chunk after pipeline flush) are uploaded
	m.CheckAndTriggerUploads()
	if err := waitWG(&m.wg); err != nil {
		if ctx.Err() != nil {
			m.cancel()
		}
		return err
	}

	m.mu.RLock()
	permErr := m.permanentErr
	m.mu.RUnlock()
	if permErr != nil {
		return permErr
	}

	// If any multipart chunk failed transiently and isn't uploaded yet, trigger one retry pass
	if m.isMultipart {
		m.mu.RLock()
		uploadedCount := len(m.uploaded)
		m.mu.RUnlock()
		if uploadedCount < m.totalParts {
			m.CheckAndTriggerUploads()
			if err := waitWG(&m.wg); err != nil {
				if ctx.Err() != nil {
					m.cancel()
				}
				return err
			}
			m.mu.RLock()
			uploadedCount = len(m.uploaded)
			permErr = m.permanentErr
			m.mu.RUnlock()
			if permErr != nil {
				return permErr
			}
			if uploadedCount < m.totalParts {
				return fmt.Errorf("incomplete S3 chunk uploads (%d/%d) for %s", uploadedCount, m.totalParts, m.key)
			}
		}
	}

	m.AttemptRecompose()
	if err := waitWG(&m.recomposeWg); err != nil {
		if ctx.Err() != nil {
			// Cancel m.ctx so the background AttemptRecompose/Commit goroutine unwinds instead of leaking.
			m.cancel()
		}
		return err
	}

	m.mu.RLock()
	recomposed := m.recomposed
	err := m.recomposeErr
	m.mu.RUnlock()

	if !recomposed {
		if err != nil {
			return err
		}
		return fmt.Errorf("S3 recomposition did not complete for %s", m.key)
	}
	return nil
}

// Close cancels in-flight chunk uploads and waits for workers to exit.
func (m *ScratchChunkManager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	uploadCancel := m.uploadCancel
	m.mu.Unlock()
	if uploadCancel != nil {
		uploadCancel()
	}
	m.cancel()
	select {
	case m.budgetChan <- struct{}{}:
	default:
	}
	m.wg.Wait()
	m.recomposeWg.Wait()
}
