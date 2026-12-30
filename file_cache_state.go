package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"skimmarr/internal/gaptracker"
)

type FileMeta struct {
	URL            string `json:"url"`
	TotalSize      int64  `json:"total_size"`
	ContentType    string `json:"content_type,omitempty"`
	ETag           string `json:"etag"`
	LastModified   string `json:"last_modified"`
	LastValidated  int64  `json:"last_validated"` // Unix timestamp
	Completed      bool   `json:"completed"`
	TailMetaOffset int64  `json:"tail_meta_offset,omitempty"`
}

type ClientConnection struct {
	ID             string    `json:"id"`
	Key            string    `json:"key"`
	URL            string    `json:"url"`
	RemoteAddr     string    `json:"remote_addr"`
	UserAgent      string    `json:"user_agent"`
	Username       string    `json:"username,omitempty"`
	Offset         int64     `json:"offset"`
	StartOffset    int64     `json:"start_offset"`
	TotalSize      int64     `json:"total_size"`
	StartTime      int64     `json:"start_time"` // Unix timestamp
	InCache        bool      `json:"in_cache"`
	CacheSource    string    `json:"cache_source,omitempty"`
	ReadSource     string    `json:"read_source,omitempty"`
	StarvingOffset int64     `json:"starving_offset"` // -1 if not starving
	StarvingSince  time.Time `json:"-"`
	PendingProbe   bool      `json:"-"`
	TailMetaOffset int64     `json:"-"`
	BytesServed    int64     `json:"-"`
}

type ClientSession struct {
	ID               string                      `json:"id"`
	Key              string                      `json:"key"`
	URL              string                      `json:"url"`
	RemoteAddr       string                      `json:"remote_addr"`
	UserAgent        string                      `json:"user_agent"`
	Username         string                      `json:"username,omitempty"`
	Offset           int64                       `json:"offset"`
	MaxOffset        int64                       `json:"max_offset"`
	TotalSize        int64                       `json:"total_size"`
	StartTime        int64                       `json:"start_time"` // Unix timestamp
	LastActive       time.Time                   `json:"last_active"`
	InCache          bool                        `json:"in_cache"`
	CacheSource      string                      `json:"cache_source,omitempty"`
	ReadSource       string                      `json:"read_source,omitempty"`
	StarvingOffset   int64                       `json:"starving_offset"` // -1 if not starving
	StarvingSince    time.Time                   `json:"-"`
	ActiveConns      int                         `json:"active_conns"`
	PendingProbe     bool                        `json:"-"`
	TailMetaOffset   int64                       `json:"-"`
	IdleSince        time.Time                   `json:"-"`
	PlaybackRecorded bool                        `json:"-"`
	HasReuseGap      bool                        `json:"-"`
	ReuseGapSecs     int64                       `json:"-"`
	BytesServed      int64                       `json:"-"`
	Conns            map[string]*SessionConnInfo `json:"-"`
}

type SessionConnInfo struct {
	Opened             time.Time
	PendingIdleGap     time.Duration
	HasPendingIdleGap  bool
	CheckLateReconnect bool
}

type FileCacheState struct {
	Key           string
	URL           string
	Path          string
	PartPath      string
	MetaPath      string
	TotalSize     int64
	RangeSet      *RangeSet
	DiskRangeSet  *RangeSet
	ContentType   string
	ETag          string
	LastModified  string
	LastValidated int64

	Lock                        sync.Mutex
	Cancel                      context.CancelFunc
	WriterActive                bool
	IsCommitting                bool
	Clients                     map[string]chan struct{}
	Starving                    map[string]int64     // Map of clientID -> starving byte offset
	StarvingSince               map[string]time.Time // Map of clientID -> when starvation began
	File                        *os.File             // Open handle to writing file
	NotifyChan                  chan struct{}        // Channel to wake coordinator on client starvation
	ManualAddWorkerChan         chan struct{}        // Channel to request an explicit manual worker spawn
	BytesDownloadedSec          int64
	TotalBytesDownloaded        int64
	TotalBytesServed            int64
	syncedBytesDownloaded       int64
	syncedBytesServed           int64
	HydrationStartTime          int64
	DownloadSpeed               int64
	AvgDownloadSpeed            int64
	SmoothDownloadSpeed         float64
	speedWindow                 [3]int64
	speedWindowIdx              int
	speedWindowCount            int
	ZeroSpeedSec                int
	upstreamStalled             atomic.Bool
	UpstreamStatus              string
	UpstreamUserAgent           string
	RecentConnections           map[string]*ConnectionInfo
	ObservedCooldown            float64
	ActiveWorkers               []*Worker
	WorkersLock                 sync.Mutex
	PendingTailPrefetchOffset   int64 // -1 if none
	TailMetaOffset              int64 // Sniffed trailing container metadata offset (atomic)
	Sniffed                     bool
	LiveBuffer                  *LiveBuffer
	Pipeline                    StorageSink
	ChunkManager                *ScratchChunkManager
	TargetTier                  StorageTier // Explicit storage tier routing ("disk", "s3", "probe")
	UseScratchManager           bool        // True when staged chunks use ScratchChunkManager hole-punching
	AccountedCacheBytes         int64       // Bytes contributed to GlobalRegistry.TotalCacheSize (TierDisk only)
	IsPrehydrating              bool
	IsYielding                  bool
	IsProbe                     bool
	LiveHoldUntil               time.Time
	LiveHoldStartedAt           time.Time
	YieldCooldownUntil          time.Time
	YieldCount                  int
	LastYieldTime               time.Time
	NextURLs                    []string
	OriginSource                string               // "live" or "prehydrate"
	MetaHint                    VODMetadata          // Inline or resolved VOD metadata
	NextMetaHints               []VODMetadata        // Metadata aligned with NextURLs
	PendingPlaybackCount        int64                // Graduated playbacks buffered before commit
	PendingViewers              []string             // Distinct viewer hashes buffered before commit
	remissChecked               atomic.Bool          // Ensures live non-probe miss triggers Ghost Cache check at most once
	abandonRecorded             atomic.Bool          // Ensures CacheAnalytics.RecordAbandon fires at most once per FileCacheState
	cleanupDone                 atomic.Bool          // Ensures incomplete/cancelled disk + chunk cleanup runs at most once
	cancelledChunkManager       *ScratchChunkManager // Detached un-recomposed chunk manager retained across forced cancel until last client exits
	DiskMaterialized            bool
	LastProgressTimeNano        int64            // Unix nano timestamp of last net-new unique byte added to RangeSet (atomic)
	ringFloorOffset             int64            // Lowest un-punched byte offset for forward workers (atomic)
	Gaps                        *GapTracker      // Tracked stalled/quarantined/dead gaps awaiting backfill
	ClientOffsets               map[string]int64 // Per-client current/requested byte offsets guarded by Lock
	coordMu                     sync.Mutex
	coordGen                    uint64
	upstreamSessionURL          string
	upstreamSessionURLExpiry    time.Time
	statelessDispatcharrProxy   atomic.Bool
	probeFailedProfileIDs       []int64
	prehydrateHealCooldownUntil time.Time
	// partIOMu coordinates PartPath disk I/O with range state/hole-punching.
	// Lock ordering: MUST always be acquired outermost with no other locks held
	// (above Lock, WorkersLock, RangeSet, DiskRangeSet, LiveBuffer, cm.mu, and GlobalRegistry.Lock),
	// and never held across network I/O or blocking waits.
	partIOMu sync.RWMutex
	app      atomic.Pointer[App]
}

// BindApp wires this FileCacheState to an owning App runtime.
func (s *FileCacheState) BindApp(app *App) {
	if s == nil {
		return
	}
	s.app.Store(app)
}

func (s *FileCacheState) runtimeApp() *App {
	if s == nil {
		return nil
	}
	return s.app.Load()
}

const (
	tailProbeMaxZoneBytes    int64 = 10 * 1024 * 1024
	tailProbeMinFileBytes    int64 = 15 * 1024 * 1024
	completedDataEndMaxSlack int64 = 2 * 1024 * 1024
)

const starvationDisplayDelay = 2 * time.Second

func isDisplayStarving(starvingOffset int64, starvingSince time.Time, upstreamStalled bool, now time.Time) bool {
	if starvingOffset < 0 {
		return false
	}
	if upstreamStalled || starvingSince.IsZero() {
		return true
	}
	return now.Sub(starvingSince) >= starvationDisplayDelay
}

func (s *FileCacheState) GetTailMetaOffset() int64 {
	if s == nil {
		return 0
	}
	return atomic.LoadInt64(&s.TailMetaOffset)
}

func (s *FileCacheState) SetTailMetaOffset(off int64) {
	if s == nil || off <= 0 {
		return
	}
	atomic.StoreInt64(&s.TailMetaOffset, off)
}

func minReadThresholdBytesFor(cfg *Config) int64 {
	if cfg != nil {
		return cfg.GetMinReadThresholdBytes()
	}
	return 5 * 1024 * 1024
}

func fallbackTailMargin(totalSize int64) int64 {
	if totalSize <= tailProbeMinFileBytes {
		return 0
	}
	margin := totalSize / 10
	if margin > tailProbeMaxZoneBytes {
		margin = tailProbeMaxZoneBytes
	}
	return margin
}

func validTailMetaOffset(totalSize, tailMetaOffset int64) int64 {
	if totalSize <= 0 || tailMetaOffset <= 0 || tailMetaOffset >= totalSize {
		return 0
	}
	if tailMetaOffset < totalSize-(totalSize/5) {
		return 0
	}
	return tailMetaOffset
}

func tailZoneStart(totalSize, tailMetaOffset int64) int64 {
	if totalSize <= 0 {
		return 0
	}
	start := totalSize - fallbackTailMargin(totalSize)
	if valid := validTailMetaOffset(totalSize, tailMetaOffset); valid > 0 && valid < start {
		start = valid
	}
	return start
}

func isInTailZone(offset, totalSize, tailMetaOffset int64) bool {
	if totalSize <= 0 {
		return false
	}
	start := tailZoneStart(totalSize, tailMetaOffset)
	return start < totalSize && offset >= start
}

func isSessionCompleted(offset, totalSize, tailMetaOffset int64) bool {
	if totalSize <= 0 || offset <= 0 {
		return false
	}
	if offset >= totalSize {
		return true
	}
	if dataEnd := validTailMetaOffset(totalSize, tailMetaOffset); dataEnd > 0 {
		slack := totalSize / 50
		if slack > completedDataEndMaxSlack {
			slack = completedDataEndMaxSlack
		}
		return offset >= dataEnd-slack
	}
	return isInTailZone(offset, totalSize, 0)
}

func effectiveConnTailMeta(conn *ClientConnection, session *ClientSession) int64 {
	if conn != nil && conn.TailMetaOffset > 0 {
		return conn.TailMetaOffset
	}
	if session != nil && session.TailMetaOffset > 0 {
		return session.TailMetaOffset
	}
	return 0
}

func isTailProbeConnFor(cfg *Config, conn *ClientConnection, session *ClientSession, currentOffset int64) bool {
	if conn == nil {
		return false
	}
	tailMeta := effectiveConnTailMeta(conn, session)
	if !isInTailZone(currentOffset, conn.TotalSize, tailMeta) {
		return false
	}
	if session != nil && isInTailZone(session.MaxOffset, conn.TotalSize, tailMeta) {
		return false
	}
	return (currentOffset - conn.StartOffset) < minReadThresholdBytesFor(cfg)
}

// NewFileCacheState constructs a FileCacheState wired to a.
// Callers must NOT hold registry.Lock when calling this function.
func (a *App) NewFileCacheState(key, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod string, totalSize int64) *FileCacheState {
	return NewFileCacheStateForApp(a, key, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod, totalSize, "", VODMetadata{})
}

// NewFileCacheStateWithMeta constructs a FileCacheState wired to a with explicit origin and VOD metadata.
// Callers must NOT hold registry.Lock when calling this function.
func (a *App) NewFileCacheStateWithMeta(key, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod string, totalSize int64, origin string, meta VODMetadata) *FileCacheState {
	return NewFileCacheStateForApp(a, key, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod, totalSize, origin, meta)
}

// NewFileCacheStateForApp constructs a FileCacheState wired to app.
// Callers must NOT hold registry.Lock when calling this function.
func NewFileCacheStateForApp(app *App, key, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod string, totalSize int64, origin string, meta VODMetadata) *FileCacheState {
	cfg := app.runtimeConfig()
	storage := app.runtimeStorage()
	reg := app.runtimeRegistry()

	bufSize := int64(64 * 1024 * 1024)
	if cfg != nil {
		bufSize = cfg.GetWritebackBufferSize()
	}

	originSource := origin
	if originSource == "" {
		originSource = "live"
	}

	s := &FileCacheState{
		Key:                       key,
		URL:                       targetURL,
		Path:                      cacheFilePath,
		PartPath:                  partPath,
		MetaPath:                  metaPath,
		TotalSize:                 totalSize,
		RangeSet:                  NewRangeSet(),
		DiskRangeSet:              NewRangeSet(),
		ContentType:               contentType,
		ETag:                      etag,
		LastModified:              lastMod,
		LastValidated:             time.Now().Unix(),
		Clients:                   make(map[string]chan struct{}),
		Starving:                  make(map[string]int64),
		StarvingSince:             make(map[string]time.Time),
		ClientOffsets:             make(map[string]int64),
		NotifyChan:                make(chan struct{}, 20),
		ManualAddWorkerChan:       make(chan struct{}, 1),
		UpstreamStatus:            "Idle",
		PendingTailPrefetchOffset: -1,
		OriginSource:              originSource,
		MetaHint:                  meta,
		LiveBuffer:                NewLiveBuffer(bufSize),
		LastProgressTimeNano:      time.Now().UnixNano(),
		Gaps:                      NewGapTracker(),
	}
	if app != nil {
		s.app.Store(app)
	}
	targetTier := TierDisk
	useScratch := false

	mode := "disk"
	if storage != nil && (storage.Type() == "s3" || storage.Type() == "hybrid") {
		mode = storage.Type()
	} else if cfg != nil {
		mode = cfg.EffectiveStorageBackend()
	} else if storage != nil && storage.Type() == "tmp" {
		mode = "tmp"
	}

	switch mode {
	case "s3":
		if !app.isS3Healthy() {
			targetTier = TierTmp
			useScratch = true
			s.ChunkManager = NewRingBufferScratchChunkManager(s)
			log.Printf("[Admission] S3 circuit breaker open; routing %s (%d bytes) to TierTmp ring buffer", key, totalSize)
		} else {
			targetTier = TierS3
			useScratch = true
			s3Target, chunkSize := resolveS3TargetBackendFor(app)
			s.ChunkManager = NewScratchChunkManager(s, s3Target, chunkSize)
		}
	case "tmp":
		targetTier = TierTmp
		useScratch = true
		s.ChunkManager = NewRingBufferScratchChunkManager(s)
	case "hybrid":
		nasOK := app.isNASHealthy() && (cfg == nil || cfg.UsesCacheDir())
		s3OK := app.isS3Healthy()
		s3Target, chunkSize := resolveS3TargetBackendFor(app)
		if s3Target == nil {
			s3OK = false
		}
		switch {
		case !nasOK && !s3OK:
			targetTier = TierTmp
			useScratch = true
			s.ChunkManager = NewRingBufferScratchChunkManager(s)
			log.Printf("[Admission] Both NAS and S3 unavailable; routing %s (%d bytes) to TierTmp ring buffer", key, totalSize)
		case !nasOK && s3OK:
			targetTier = TierS3
			useScratch = true
			s.ChunkManager = NewScratchChunkManager(s, s3Target, chunkSize)
			log.Printf("[Admission] NAS circuit breaker open; bypassing L1 for %s (%d bytes -> TierS3)", key, totalSize)
		case nasOK && !s3OK:
			admit := true
			reason := ""
			if reg != nil {
				admit, reason = reg.CanAdmitToDiskL1(totalSize)
			}
			if admit {
				targetTier = TierDisk
				s.TargetTier = targetTier
				s.configureNASStagingTarget()
				useScratch = s.UseScratchManager
				log.Printf("[Admission] S3 circuit breaker open; caching %s (%d bytes) to L1 TierDisk", key, totalSize)
			} else {
				targetTier = TierTmp
				useScratch = true
				s.ChunkManager = NewRingBufferScratchChunkManager(s)
				log.Printf("[Admission] S3 circuit open and L1 declined %s (%s); routing to TierTmp ring buffer", key, reason)
			}
		default:
			admit := true
			reason := ""
			if reg != nil {
				admit, reason = reg.AdmitToHybridL1WithContext(totalSize, key, targetURL, origin, meta)
			}
			if admit {
				targetTier = TierDisk
				s.TargetTier = targetTier
				s.configureNASStagingTarget()
				useScratch = s.UseScratchManager
			} else if s3Target != nil {
				targetTier = TierS3
				useScratch = true
				s.ChunkManager = NewScratchChunkManager(s, s3Target, chunkSize)
				log.Printf("[Admission] Bypassing hybrid L1 for %s (%d bytes -> %s): %s", key, totalSize, targetTier, reason)
			} else {
				targetTier = TierTmp
				useScratch = true
				s.ChunkManager = NewRingBufferScratchChunkManager(s)
				log.Printf("[Admission] Bypassing hybrid L1 for %s (%d bytes -> TierTmp): %s", key, totalSize, reason)
			}
		}
	default:
		admit := true
		reason := ""
		if reg != nil {
			admit, reason = reg.CanAdmitToDiskL1(totalSize)
		}
		if !admit {
			targetTier = TierTmp
			useScratch = true
			s.ChunkManager = NewRingBufferScratchChunkManager(s)
			log.Printf("[Admission] Bypassing L1 disk cache for %s (%d bytes -> TierTmp): %s", key, totalSize, reason)
		} else {
			targetTier = TierDisk
			s.TargetTier = targetTier
			s.configureNASStagingTarget()
			useScratch = s.UseScratchManager
		}
	}

	if targetTier == TierDisk && !useScratch && cacheFilePath != "" {
		s.PartPath = cacheFilePath + ".part"
	}

	s.TargetTier = targetTier
	s.UseScratchManager = useScratch
	return s
}

// GetRingFloorOffset returns the lowest byte offset that forward workers should still fill.
func (s *FileCacheState) GetRingFloorOffset() int64 {
	if s == nil {
		return 0
	}
	return atomic.LoadInt64(&s.ringFloorOffset)
}

// AdvanceRingFloorOffset atomically raises ringFloorOffset to at least floor.
func (s *FileCacheState) AdvanceRingFloorOffset(floor int64) {
	if s == nil || floor <= 0 {
		return
	}
	for {
		cur := atomic.LoadInt64(&s.ringFloorOffset)
		if floor <= cur {
			return
		}
		if atomic.CompareAndSwapInt64(&s.ringFloorOffset, cur, floor) {
			return
		}
	}
}

// LowerRingFloorOffset atomically lowers ringFloorOffset (e.g. on backward seek) to at most floor.
func (s *FileCacheState) LowerRingFloorOffset(floor int64) {
	if s == nil {
		return
	}
	if floor < 0 {
		floor = 0
	}
	for {
		cur := atomic.LoadInt64(&s.ringFloorOffset)
		if floor >= cur {
			return
		}
		if atomic.CompareAndSwapInt64(&s.ringFloorOffset, cur, floor) {
			return
		}
	}
}

// FlushTransferToIndex atomically flushes any unsynced downloaded/served bytes for s.Key
// into idx once s.Key is present in idx, preventing double-counting and pre-commit loss.
func (s *FileCacheState) FlushTransferToIndex(idx *CacheIndex) {
	s.syncTransferToIndex(idx, true)
}

func (s *FileCacheState) syncTransferToIndex(idx *CacheIndex, flushDisk bool) {
	if s == nil || idx == nil || s.Key == "" {
		return
	}
	if _, ok := idx.Get(s.Key); !ok {
		return
	}

	var deltaDL, deltaSV int64
	for {
		curDL := atomic.LoadInt64(&s.TotalBytesDownloaded)
		syncedDL := atomic.LoadInt64(&s.syncedBytesDownloaded)
		if curDL <= syncedDL {
			deltaDL = 0
			break
		}
		if atomic.CompareAndSwapInt64(&s.syncedBytesDownloaded, syncedDL, curDL) {
			deltaDL = curDL - syncedDL
			break
		}
	}
	for {
		curSV := atomic.LoadInt64(&s.TotalBytesServed)
		syncedSV := atomic.LoadInt64(&s.syncedBytesServed)
		if curSV <= syncedSV {
			deltaSV = 0
			break
		}
		if atomic.CompareAndSwapInt64(&s.syncedBytesServed, syncedSV, curSV) {
			deltaSV = curSV - syncedSV
			break
		}
	}

	if deltaDL > 0 || deltaSV > 0 {
		tier := string(s.GetTargetTier())
		idx.RecordTransferBytesForTier(s.Key, tier, deltaDL, deltaSV)
		if flushDisk {
			_ = idx.Flush()
		}
	}
}

// UnsyncedTransferBytes returns downloaded and served bytes recorded on s that have not yet been flushed to CacheIndex.
func (s *FileCacheState) UnsyncedTransferBytes() (downloaded, served int64) {
	if s == nil {
		return 0, 0
	}
	downloaded = atomic.LoadInt64(&s.TotalBytesDownloaded) - atomic.LoadInt64(&s.syncedBytesDownloaded)
	if downloaded < 0 {
		downloaded = 0
	}
	served = atomic.LoadInt64(&s.TotalBytesServed) - atomic.LoadInt64(&s.syncedBytesServed)
	if served < 0 {
		served = 0
	}
	return downloaded, served
}

func (s *FileCacheState) abandonedBytes() int64 {
	if s == nil {
		return 0
	}
	downloaded := atomic.LoadInt64(&s.TotalBytesDownloaded)
	var rangeBytes int64
	if s.RangeSet != nil {
		rangeBytes = s.RangeSet.TotalBytes()
	}
	if rangeBytes > downloaded {
		return rangeBytes
	}
	return downloaded
}

func (s *FileCacheState) recordAbandonOnce(origin string, bytes int64, meta VODMetadata) {
	if s == nil || s.Key == "" || bytes <= 0 {
		return
	}
	if !s.abandonRecorded.CompareAndSwap(false, true) {
		return
	}
	if ca := s.runtimeApp().runtimeCacheAnalytics(); ca != nil {
		ca.RecordAbandon(s.Key, origin, bytes, meta)
	}
}

// SetTargetTier safely updates the active storage tier for this state.
func (s *FileCacheState) SetTargetTier(tier StorageTier) {
	if s == nil {
		return
	}
	s.Lock.Lock()
	s.TargetTier = tier
	s.Lock.Unlock()
}

// SetClientOffset records a connected reader's active offset for ring-buffer punch protection.
func (s *FileCacheState) SetClientOffset(clientID string, off int64) {
	if s == nil || clientID == "" {
		return
	}
	if off < 0 {
		off = 0
	}
	s.Lock.Lock()
	if s.ClientOffsets == nil {
		s.ClientOffsets = make(map[string]int64)
	}
	s.ClientOffsets[clientID] = off
	s.Lock.Unlock()
}

// RemoveClientOffset removes clientID's tracked read offset when the reader closes.
func (s *FileCacheState) RemoveClientOffset(clientID string) {
	if s == nil || clientID == "" {
		return
	}
	s.Lock.Lock()
	if s.ClientOffsets != nil {
		delete(s.ClientOffsets, clientID)
	}
	s.Lock.Unlock()
}

// HasActiveClients reports whether at least one client reader or connection is currently attached.
func (s *FileCacheState) HasActiveClients() bool {
	if s == nil {
		return false
	}
	s.Lock.Lock()
	hasClients := len(s.Clients) > 0
	key := s.Key
	s.Lock.Unlock()
	if hasClients {
		return true
	}
	if reg := s.runtimeApp().runtimeRegistry(); reg != nil && key != "" {
		reg.Lock.RLock()
		for _, conn := range reg.Connections {
			if conn != nil && conn.Key == key {
				reg.Lock.RUnlock()
				return true
			}
		}
		reg.Lock.RUnlock()
	}
	return false
}

// GetReaderOffsetBounds returns the min/max and full slice of active reader offsets without nested locks.
func (s *FileCacheState) GetReaderOffsetBounds() (minOff int64, maxOff int64, protectedOffsets []int64, hasReaders bool) {
	if s == nil {
		return 0, 0, nil, false
	}
	s.Lock.Lock()
	key := s.Key
	clientOffsetsCopy := make(map[string]int64, len(s.ClientOffsets))
	for id, off := range s.ClientOffsets {
		clientOffsetsCopy[id] = off
		if !hasReaders || off < minOff {
			minOff = off
		}
		if !hasReaders || off > maxOff {
			maxOff = off
		}
		protectedOffsets = append(protectedOffsets, off)
		hasReaders = true
	}
	for _, off := range s.Starving {
		if !hasReaders || off < minOff {
			minOff = off
		}
		if !hasReaders || off > maxOff {
			maxOff = off
		}
		protectedOffsets = append(protectedOffsets, off)
		hasReaders = true
	}
	s.Lock.Unlock()

	if reg := s.runtimeApp().runtimeRegistry(); reg != nil && key != "" {
		reg.Lock.RLock()
		for _, conn := range reg.Connections {
			if conn != nil && conn.Key == key {
				if _, tracked := clientOffsetsCopy[conn.ID]; tracked {
					continue
				}
				off := atomic.LoadInt64(&conn.Offset)
				if !hasReaders || off < minOff {
					minOff = off
				}
				if !hasReaders || off > maxOff {
					maxOff = off
				}
				protectedOffsets = append(protectedOffsets, off)
				hasReaders = true
			}
		}
		reg.Lock.RUnlock()
	}
	return minOff, maxOff, protectedOffsets, hasReaders
}

// OldestStarvationDuration reports how long the longest-waiting active starving client
// has been continuously stalled waiting for data.
func (s *FileCacheState) OldestStarvationDuration() (time.Duration, bool) {
	if s == nil {
		return 0, false
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	if len(s.Starving) == 0 || len(s.StarvingSince) == 0 {
		return 0, false
	}
	var oldest time.Time
	for clientID := range s.Starving {
		if since, ok := s.StarvingSince[clientID]; ok && !since.IsZero() {
			if oldest.IsZero() || since.Before(oldest) {
				oldest = since
			}
		}
	}
	if oldest.IsZero() {
		return 0, false
	}
	return time.Since(oldest), true
}

// MinReaderReadAhead returns the smallest contiguous buffered read-ahead (in bytes)
// across active readers that have not yet buffered through EOF.
func (s *FileCacheState) MinReaderReadAhead() (int64, bool) {
	if s == nil || s.RangeSet == nil {
		return 0, false
	}
	_, _, offsets, hasReaders := s.GetReaderOffsetBounds()
	if !hasReaders {
		return 0, false
	}
	s.Lock.Lock()
	totalSize := s.TotalSize
	s.Lock.Unlock()

	var minAvail int64
	found := false
	for _, off := range offsets {
		if off < 0 {
			off = 0
		}
		avail := s.RangeSet.AvailableFrom(off)
		if totalSize > 0 && off+avail >= totalSize {
			continue
		}
		if !found || avail < minAvail {
			minAvail = avail
			found = true
		}
	}
	return minAvail, found
}

func resolveS3TargetBackend() (StorageBackend, int64) {
	return resolveS3TargetBackendFor(nil)
}

func resolveS3TargetBackendFor(app *App) (StorageBackend, int64) {
	storage := app.runtimeStorage()
	cfg := app.runtimeConfig()
	s3Target := storage
	if tb, ok := storage.(*TieredStorageBackend); ok && tb.S3() != nil {
		s3Target = tb.S3()
	}
	chunkSize := int64(64 * 1024 * 1024)
	if s3b, ok := s3Target.(*S3StorageBackend); ok && s3b.ChunkSize() > 0 {
		chunkSize = s3b.ChunkSize()
	} else if cfg != nil {
		chunkSize = cfg.GetS3Config().ChunkSize
	}
	return s3Target, chunkSize
}

func (s *FileCacheState) configureNASStagingTarget() {
	app := s.runtimeApp()
	cfg := app.runtimeConfig()
	topo := app.runtimeStorageTopology()
	cacheDir := ""
	if cfg != nil {
		cacheDir = cfg.GetCacheDir()
	}
	if topo == nil || !topo.CrossFSStaging || cacheDir == "" {
		return
	}
	s.UseScratchManager = true
	chunkSize := int64(16 * 1024 * 1024)
	if cfg != nil {
		if s3cs := cfg.GetS3Config().ChunkSize; s3cs > 0 && s3cs < chunkSize {
			chunkSize = s3cs
		}
		if maxTmp := cfg.GetTmpFileMaxBytes(); maxTmp > 0 && chunkSize > maxTmp/2 {
			if half := maxTmp / 2; half > 0 {
				chunkSize = half
			}
		}
	}
	nasTarget := NewNASStagingTarget(cacheDir, s.Key, topo.SequentialNASStage)
	nasTarget.BindApp(app)
	s.ChunkManager = NewScratchChunkManagerWithTarget(s, nasTarget, chunkSize)
	log.Printf("[Admission] Admitted %s (%d bytes) to TierDisk with cross-FS NAS staging (sequential=%v, punchHole=%v)",
		s.Key, s.TotalSize, topo.SequentialNASStage, topo.TmpPunchHoleSupported)
}

func (s *FileCacheState) targetTierLocked() StorageTier {
	if s.TargetTier != "" {
		return s.TargetTier
	}
	if s.ChunkManager != nil {
		if s.ChunkManager.TargetName() == "nas" {
			return TierDisk
		}
		return TierS3
	}
	if storage := s.runtimeApp().runtimeStorage(); storage != nil {
		switch storage.Type() {
		case "s3":
			return TierS3
		case "tmp":
			return TierTmp
		}
	}
	return TierDisk
}

// GetTargetTier safely returns the explicit target storage tier for this state.
func (s *FileCacheState) GetTargetTier() StorageTier {
	if s == nil {
		return TierDisk
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	return s.targetTierLocked()
}

// UsesScratchManager safely reports whether this state uses ScratchChunkManager staging.
func (s *FileCacheState) UsesScratchManager() bool {
	if s == nil {
		return false
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	return s.UseScratchManager || s.ChunkManager != nil
}

// MaxDeadZoneSkip is the absolute maximum byte span the reader is allowed to zero-fill (16MB).
// Any unreadable or missing span larger than 16MB is treated as an error, never synthesized as zeroes.
const MaxDeadZoneSkip = gaptracker.MaxDeadZoneSkip

// MaxQuarantineGapSpan is the maximum byte span workers may quarantine and skip ahead past (64MB).
const MaxQuarantineGapSpan = gaptracker.MaxQuarantineGapSpan

// CheckStalledGap checks if offset falls within any recorded dead (zero-fillable) zone [gapStart, gapEnd).
// Returns the gapEnd offset if true, or 0 if not dead/zero-fillable or if the gap exceeds MaxDeadZoneSkip.
func (s *FileCacheState) CheckStalledGap(offset int64) int64 {
	if s == nil {
		return 0
	}
	gt := s.getGapTracker()
	if gt == nil {
		return 0
	}
	gapEnd, ok := gt.CheckZeroFill(offset)
	if !ok {
		return 0
	}
	return gapEnd
}

// RecordStalledGap records an unreadable sector [start, end) as immediately zero-fillable (GapDeadZeroFill),
// strictly capped at MaxDeadZoneSkip.
func (s *FileCacheState) RecordStalledGap(start, end int64) {
	if s == nil {
		return
	}
	gt := s.getGapTracker()
	if gt == nil {
		return
	}
	gt.Record(start, end, GapDeadZeroFill, time.Now())
}

// RecordQuarantinedGap records a stalled sector [start, end) as quarantined (skipped by workers,
// retried on cooldown/proximity, NOT zero-filled for readers yet). Spans larger than
// MaxQuarantineGapSpan (64MB) are segmented into adjacent <=64MB intervals (aligned to chunk
// boundaries when a chunk manager is active) so GapTracker invariants and chunk-level healing stay intact.
func (s *FileCacheState) RecordQuarantinedGap(start, end int64) (created bool) {
	if s == nil || start < 0 || start >= end {
		return false
	}
	gt := s.getGapTracker()
	if gt == nil {
		return false
	}
	now := time.Now()
	bgPrehydrate := s.IsBackgroundPrehydrating()
	recordSeg := func(segStart, segEnd int64) bool {
		if bgPrehydrate {
			c, _ := gt.RecordWithBackoff(segStart, segEnd, GapQuarantined, now, gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval)
			return c
		}
		c, _ := gt.Record(segStart, segEnd, GapQuarantined, now)
		return c
	}

	if (end - start) <= MaxQuarantineGapSpan {
		return recordSeg(start, end)
	}

	var alignSize int64
	if cm := s.GetChunkManager(); cm != nil && cm.ChunkSize() > 0 && cm.ChunkSize() <= MaxQuarantineGapSpan {
		alignSize = cm.ChunkSize()
	}

	cur := start
	for cur < end {
		next := cur + MaxQuarantineGapSpan
		if alignSize > 0 {
			alignedNext := ((cur / alignSize) + 1) * alignSize
			if alignedNext > cur && alignedNext < next {
				next = alignedNext
			}
		}
		if next > end {
			next = end
		}
		if recordSeg(cur, next) {
			created = true
		}
		cur = next
	}
	return created
}

func (s *FileCacheState) GetUpstreamSessionURL() string {
	if s == nil {
		return ""
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	if s.upstreamSessionURL == "" {
		return ""
	}
	if !s.upstreamSessionURLExpiry.IsZero() && !time.Now().Before(s.upstreamSessionURLExpiry) {
		s.upstreamSessionURL = ""
		s.upstreamSessionURLExpiry = time.Time{}
		return ""
	}
	return s.upstreamSessionURL
}

func (s *FileCacheState) SetUpstreamSessionURL(sessionURL string, ttl time.Duration) {
	if s == nil {
		return
	}
	sessionURL = strings.TrimSpace(sessionURL)
	if sessionURL == "" {
		return
	}
	if ttl <= 0 {
		ttl = upstreamSessionURLDefaultTTL
	} else if ttl > upstreamSessionURLMaxTTL {
		ttl = upstreamSessionURLMaxTTL
	}
	s.Lock.Lock()
	s.upstreamSessionURL = sessionURL
	s.upstreamSessionURLExpiry = time.Now().Add(ttl)
	s.Lock.Unlock()
}

func (s *FileCacheState) ClearUpstreamSessionURL(expectedURL string) {
	if s == nil {
		return
	}
	s.Lock.Lock()
	if expectedURL == "" || s.upstreamSessionURL == expectedURL {
		s.upstreamSessionURL = ""
		s.upstreamSessionURLExpiry = time.Time{}
	}
	s.Lock.Unlock()
}

func (s *FileCacheState) MarkStatelessDispatcharrProxy() {
	if s == nil {
		return
	}
	s.statelessDispatcharrProxy.Store(true)
	s.ClearUpstreamSessionURL("")
}

func (s *FileCacheState) SetProbeFailedProfileIDs(ids []int64) {
	if s == nil || len(ids) == 0 {
		return
	}
	cp := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id > 0 {
			cp = append(cp, id)
		}
	}
	if len(cp) == 0 {
		return
	}
	s.Lock.Lock()
	s.probeFailedProfileIDs = cp
	s.Lock.Unlock()
}

func (s *FileCacheState) TakeProbeFailedProfileIDs() []int64 {
	if s == nil {
		return nil
	}
	s.Lock.Lock()
	ids := s.probeFailedProfileIDs
	s.probeFailedProfileIDs = nil
	s.Lock.Unlock()
	return ids
}

func (s *FileCacheState) IsStatelessDispatcharrProxy() bool {
	return s != nil && s.statelessDispatcharrProxy.Load()
}

func (s *FileCacheState) IsBackgroundPrehydrating() bool {
	if s == nil {
		return false
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	return s.IsPrehydrating && len(s.Clients) == 0 && (s.LiveHoldUntil.IsZero() || !time.Now().Before(s.LiveHoldUntil))
}

func (s *FileCacheState) SetPrehydrateHealCooldown(d time.Duration) {
	if s == nil || d <= 0 {
		return
	}
	until := time.Now().Add(d)
	s.Lock.Lock()
	if until.After(s.prehydrateHealCooldownUntil) {
		s.prehydrateHealCooldownUntil = until
	}
	s.Lock.Unlock()
}

func (s *FileCacheState) IsPrehydrateHealCoolingDown(now time.Time) bool {
	if s == nil {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	return !s.prehydrateHealCooldownUntil.IsZero() && now.Before(s.prehydrateHealCooldownUntil)
}

// PromoteGapToDead upgrades an existing quarantined gap containing offset to GapDeadZeroFill.
func (s *FileCacheState) PromoteGapToDead(offset int64) (int64, bool) {
	if s == nil {
		return 0, false
	}
	gt := s.getGapTracker()
	if gt == nil {
		return 0, false
	}
	return gt.PromoteToDead(offset)
}

func (s *FileCacheState) getGapTracker() *GapTracker {
	if s == nil {
		return nil
	}
	s.Lock.Lock()
	if s.Gaps == nil {
		s.Gaps = NewGapTracker()
	}
	gt := s.Gaps
	s.Lock.Unlock()
	return gt
}

type ConnectionInfo struct {
	ID     string
	Opened time.Time
	Closed time.Time // IsZero if still active
}

// GetChunkManager safely reads s.ChunkManager under s.Lock.
func (s *FileCacheState) GetChunkManager() *ScratchChunkManager {
	if s == nil {
		return nil
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	return s.ChunkManager
}

func (s *FileCacheState) SetUpstreamStatus(status string) {
	targetStatus := status
	if status == "Connecting" || status == "Retrying" {
		s.WorkersLock.Lock()
		for _, w := range s.ActiveWorkers {
			if atomic.LoadInt64(&w.connBytesWritten) > 0 || atomic.LoadInt64(&w.speed) > 0 {
				targetStatus = "Downloading"
				break
			}
		}
		s.WorkersLock.Unlock()
	}

	s.Lock.Lock()
	defer s.Lock.Unlock()

	// Terminal states cannot be overridden by worker transitions
	if s.UpstreamStatus == "Committing" || s.UpstreamStatus == "Completed" || s.UpstreamStatus == "Cancelled" {
		if status == "Committing" || status == "Completed" || status == "Cancelled" {
			s.UpstreamStatus = status
			s.runtimeApp().notifyStateUpdate()
		}
		return
	}

	if s.IsProbe && len(s.Clients) == 0 {
		targetStatus = "Probed (Idle)"
	} else if s.IsYielding && status != "Committing" && status != "Completed" && status != "Cancelled" {
		targetStatus = "Yielding"
	} else if s.IsPrehydrating && targetStatus == "Downloading" && len(s.Clients) == 0 {
		targetStatus = "Prehydrating"
	}

	if s.UpstreamStatus != targetStatus {
		s.UpstreamStatus = targetStatus
		s.runtimeApp().notifyStateUpdate()
	}
}

// PromoteToLivePlayback transitions an active prehydration, yielded, or idle-probe
// FileCacheState into live playback priority, or clears any pending LiveHoldUntil.
// Returns true if the state actually upgraded from prehydration, yielding, or probe mode.
func (s *FileCacheState) PromoteToLivePlayback(materialize bool) bool {
	if s == nil {
		return false
	}

	s.Lock.Lock()
	wasPrehydrating := s.IsPrehydrating || s.IsYielding
	wasYielding := s.IsYielding
	wasProbe := s.IsProbe
	hadHold := !s.LiveHoldUntil.IsZero()
	var holdReconnectGap time.Duration
	if hadHold && !s.LiveHoldStartedAt.IsZero() {
		holdReconnectGap = time.Since(s.LiveHoldStartedAt)
	}
	s.LiveHoldUntil = time.Time{}
	s.LiveHoldStartedAt = time.Time{}

	app := s.runtimeApp()
	if !wasPrehydrating && !wasProbe {
		s.Lock.Unlock()
		if hadHold {
			if gt := app.runtimeGraceTelemetry(); gt != nil {
				gt.RecordLiveHydrationReconnect(holdReconnectGap)
			}
			app.notifyStateUpdate()
		}
		return false
	}

	s.IsPrehydrating = false
	s.IsYielding = false
	s.IsProbe = false
	s.prehydrateHealCooldownUntil = time.Time{}
	gt := s.Gaps
	notifyCh := s.NotifyChan
	key := s.Key
	isWriterActive := s.WriterActive
	totalSize := s.TotalSize
	isDiskMat := s.DiskMaterialized
	tier := s.targetTierLocked()
	cm := s.ChunkManager
	prevStatus := s.UpstreamStatus
	s.Lock.Unlock()

	if wasPrehydrating && gt != nil {
		gt.ClampRetryAfter(time.Now().Add(gaptracker.RetryBaseInterval))
		safeSignal(notifyCh)
	}

	if hadHold {
		if grace := app.runtimeGraceTelemetry(); grace != nil {
			grace.RecordLiveHydrationReconnect(holdReconnectGap)
		}
	}

	reg := app.runtimeRegistry()
	if wasProbe && reg != nil {
		reg.UnregisterProbeBuffer(key)
	}
	if materialize && !isDiskMat && !s.RangeSet.IsComplete(totalSize) && (cm == nil || !cm.IsRecomposed()) {
		if reg != nil && totalSize > 0 && tier == TierDisk {
			reg.PreEvict(totalSize)
		}
		_ = s.MaterializeDiskFile()
	}

	log.Printf("[Server] Priority Upgrade: File %s upgraded from prehydration/yielding to Live Playback!", key)
	if pm := app.runtimePrehydration(); pm != nil {
		pm.OnPriorityUpgrade(key)
	}
	if wasYielding && cm != nil {
		cm.ResumeUploads()
	}

	if !isWriterActive && !s.RangeSet.IsComplete(totalSize) {
		s.SetUpstreamStatus("Connecting")
		StartCoordinator(s, nil)
	} else if isWriterActive {
		s.SetUpstreamStatus("Downloading")
	}

	if prevStatus == "Downloading" {
		app.notifyStateUpdate()
	}
	return true
}

func (s *FileCacheState) pruneRecentConnectionsLocked(now time.Time) {
	if len(s.RecentConnections) <= 32 {
		return
	}
	cutoff := now.Add(-5 * time.Minute)
	var newestClosedID string
	var newestClosedAt time.Time
	for id, conn := range s.RecentConnections {
		if conn == nil {
			delete(s.RecentConnections, id)
			continue
		}
		if !conn.Closed.IsZero() && conn.Closed.After(newestClosedAt) {
			newestClosedAt = conn.Closed
			newestClosedID = id
		}
	}
	for id, conn := range s.RecentConnections {
		if conn.Closed.IsZero() {
			continue
		}
		if id == newestClosedID || conn.Closed.After(cutoff) {
			continue
		}
		delete(s.RecentConnections, id)
	}
}

func (s *FileCacheState) RecordConnStart(connID string) {
	now := time.Now()
	s.Lock.Lock()
	if s.RecentConnections == nil {
		s.RecentConnections = make(map[string]*ConnectionInfo)
	}
	s.RecentConnections[connID] = &ConnectionInfo{ID: connID, Opened: now}
	s.pruneRecentConnectionsLocked(now)
	s.Lock.Unlock()

	app := s.runtimeApp()
	app.notifyStateUpdate()
	if pm := app.runtimePrehydration(); pm != nil {
		pm.TriggerCapacityPoll()
	}
}

func (s *FileCacheState) RecordConnEnd(connID string) {
	now := time.Now()
	s.Lock.Lock()
	if s.RecentConnections != nil {
		if conn, exists := s.RecentConnections[connID]; exists && conn != nil {
			conn.Closed = now
		}
		s.pruneRecentConnectionsLocked(now)
	}
	s.Lock.Unlock()

	app := s.runtimeApp()
	app.notifyStateUpdate()
	if pm := app.runtimePrehydration(); pm != nil {
		pm.TriggerCapacityPoll()
	}
}

func (s *FileCacheState) IsDiskMaterialized() bool {
	if s == nil {
		return false
	}
	s.Lock.Lock()
	defer s.Lock.Unlock()
	return s.DiskMaterialized
}

// MaterializeDiskFile creates and truncates the .part file on disk, saves metadata .json,
// and flushes any chunks currently held in memory in LiveBuffer to disk.
func (s *FileCacheState) MaterializeDiskFile() error {
	if s == nil {
		return nil
	}

	var triggerCM *ScratchChunkManager
	defer func() {
		if triggerCM != nil {
			triggerCM.CheckAndTriggerUploads()
		}
	}()

	s.Lock.Lock()
	defer s.Lock.Unlock()

	if (s.DiskMaterialized && s.File != nil) || (s.targetTierLocked() == TierDisk && s.Path != "" && FileExists(s.Path)) {
		return nil
	}

	totalSize := s.TotalSize
	partPath := s.PartPath
	metaPath := s.MetaPath
	url := s.URL
	contentType := s.ContentType
	etag := s.ETag
	lastMod := s.LastModified
	key := s.Key

	if dir := filepath.Dir(partPath); dir != "" && dir != "." {
		_ = os.MkdirAll(dir, 0755)
	}

	var file *os.File
	var err error
	if FileExists(partPath) {
		file, err = os.OpenFile(partPath, os.O_RDWR, 0644)
	} else {
		file, err = os.OpenFile(partPath, os.O_CREATE|os.O_RDWR, 0644)
	}
	if err != nil {
		log.Printf("[State] Error opening part file %s: %v", partPath, err)
		return err
	}
	if totalSize > 0 {
		_ = file.Truncate(totalSize)
	}

	// Save initial sparse metadata atomically only for healthy persistent TierDisk entries.
	app := s.runtimeApp()
	cfg := app.runtimeConfig()
	if s.targetTierLocked() == TierDisk && app.isNASHealthy() && metaPath != "" && (cfg == nil || cfg.UsesCacheDir()) {
		meta := FileMeta{
			URL:            url,
			TotalSize:      totalSize,
			ContentType:    contentType,
			ETag:           etag,
			LastModified:   lastMod,
			LastValidated:  time.Now().Unix(),
			Completed:      false,
			TailMetaOffset: s.GetTailMetaOffset(),
		}
		if metaBytes, merr := json.Marshal(meta); merr == nil {
			_ = writeMetaFileAtomic(metaPath, metaBytes)
		}
	}

	if s.Pipeline != nil {
		if wp, ok := s.Pipeline.(*WritebackPipeline); ok && wp != nil {
			if err := wp.AttachFile(file); err != nil {
				log.Printf("[State] Error attaching file to pipeline for %s: %v", key, err)
			}
		}
	} else if s.LiveBuffer != nil {
		_ = s.LiveBuffer.FlushToFileAndTrack(file, s.DiskRangeSet)
	}

	if s.File != nil && s.File != file {
		_ = s.File.Close()
	}
	s.File = file
	s.DiskMaterialized = true
	triggerCM = s.ChunkManager
	log.Printf("[State] Materialized part file on disk for %s (size: %d bytes)", key, totalSize)
	return nil
}

func (s *FileCacheState) recordSpeedTickLocked(instantBytes int64) int64 {
	if !s.WriterActive {
		s.speedWindow = [3]int64{}
		s.speedWindowIdx = 0
		s.speedWindowCount = 0
		s.SmoothDownloadSpeed = 0
		s.DownloadSpeed = 0
		return 0
	}

	s.speedWindow[s.speedWindowIdx] = instantBytes
	s.speedWindowIdx = (s.speedWindowIdx + 1) % len(s.speedWindow)
	if s.speedWindowCount < len(s.speedWindow) {
		s.speedWindowCount++
	}

	var sum int64
	for i := 0; i < s.speedWindowCount; i++ {
		sum += s.speedWindow[i]
	}
	if sum == 0 {
		s.SmoothDownloadSpeed = 0
		s.DownloadSpeed = 0
		return 0
	}

	avg := float64(sum) / float64(s.speedWindowCount)
	s.SmoothDownloadSpeed = avg
	s.DownloadSpeed = int64(avg)
	return s.DownloadSpeed
}
