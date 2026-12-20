package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"math"
	"net/http"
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
	ID             string `json:"id"`
	Key            string `json:"key"`
	URL            string `json:"url"`
	RemoteAddr     string `json:"remote_addr"`
	UserAgent      string `json:"user_agent"`
	Username       string `json:"username,omitempty"`
	Offset         int64  `json:"offset"`
	StartOffset    int64  `json:"start_offset"`
	TotalSize      int64  `json:"total_size"`
	StartTime      int64  `json:"start_time"` // Unix timestamp
	InCache        bool   `json:"in_cache"`
	CacheSource    string `json:"cache_source,omitempty"`
	ReadSource     string    `json:"read_source,omitempty"`
	StarvingOffset int64     `json:"starving_offset"` // -1 if not starving
	StarvingSince  time.Time `json:"-"`
	PendingProbe   bool      `json:"-"`
	TailMetaOffset int64  `json:"-"`
	BytesServed    int64  `json:"-"`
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
	Cond          *sync.Cond
	ContentType   string
	ETag          string
	LastModified  string
	LastValidated int64

	Lock               sync.Mutex
	Cancel             context.CancelFunc
	WriterActive       bool
	IsCommitting       bool
	Clients            map[string]chan struct{}
	Starving           map[string]int64 // Map of clientID -> starving byte offset
	StarvingSince      map[string]time.Time // Map of clientID -> when starvation began
	File                *os.File         // Open handle to writing file
	NotifyChan          chan struct{}    // Channel to wake coordinator on client starvation
	ManualAddWorkerChan chan struct{}    // Channel to request an explicit manual worker spawn
	BytesDownloadedSec   int64
	TotalBytesDownloaded int64
	TotalBytesServed     int64
	syncedBytesDownloaded int64
	syncedBytesServed     int64
	HydrationStartTime   int64
	DownloadSpeed        int64
	AvgDownloadSpeed     int64
	SmoothDownloadSpeed  float64
	speedWindow          [3]int64
	speedWindowIdx       int
	speedWindowCount     int
	ZeroSpeedSec         int
	upstreamStalled      atomic.Bool
	UpstreamStatus       string
	UpstreamUserAgent    string
	RecentConnections    map[string]*ConnectionInfo
	ObservedCooldown     float64
	ActiveWorkers        []*Worker
	WorkersLock          sync.Mutex
	PendingTailPrefetchOffset int64 // -1 if none
	TailMetaOffset            int64 // Sniffed trailing container metadata offset (atomic)
	Sniffed                   bool
	LiveBuffer           *LiveBuffer
	Pipeline             StorageSink
	ChunkManager         *ScratchChunkManager
	TargetTier           StorageTier // Explicit storage tier routing ("disk", "s3", "probe")
	UseScratchManager    bool        // True when staged chunks use ScratchChunkManager hole-punching
	AccountedCacheBytes  int64       // Bytes contributed to GlobalRegistry.TotalCacheSize (TierDisk only)
	IsPrehydrating       bool
	IsYielding           bool
	IsProbe              bool
	LiveHoldUntil        time.Time
	LiveHoldStartedAt    time.Time
	YieldCooldownUntil   time.Time
	YieldCount           int
	LastYieldTime        time.Time
	NextURLs             []string
	OriginSource         string        // "live" or "prehydrate"
	MetaHint             VODMetadata   // Inline or resolved VOD metadata
	NextMetaHints        []VODMetadata // Metadata aligned with NextURLs
	PendingPlaybackCount int64         // Graduated playbacks buffered before commit
	PendingViewers       []string             // Distinct viewer hashes buffered before commit
	remissChecked        atomic.Bool          // Ensures live non-probe miss triggers Ghost Cache check at most once
	abandonRecorded      atomic.Bool          // Ensures CacheAnalytics.RecordAbandon fires at most once per FileCacheState
	cleanupDone          atomic.Bool          // Ensures incomplete/cancelled disk + chunk cleanup runs at most once
	cancelledChunkManager *ScratchChunkManager // Detached un-recomposed chunk manager retained across forced cancel until last client exits
	DiskMaterialized     bool
	LastProgressTimeNano int64            // Unix nano timestamp of last net-new unique byte added to RangeSet (atomic)
	ringFloorOffset      int64            // Lowest un-punched byte offset for forward workers (atomic)
	Gaps                 *GapTracker      // Tracked stalled/quarantined/dead gaps awaiting backfill
	ClientOffsets        map[string]int64 // Per-client current/requested byte offsets guarded by Lock
	coordMu              sync.Mutex
	coordGen             uint64
	upstreamSessionURL          string
	upstreamSessionURLExpiry    time.Time
	prehydrateHealCooldownUntil time.Time
	// partIOMu coordinates PartPath disk I/O with range state/hole-punching.
	// Lock ordering: MUST always be acquired outermost with no other locks held
	// (above Lock, WorkersLock, RangeSet, DiskRangeSet, LiveBuffer, cm.mu, and GlobalRegistry.Lock),
	// and never held across network I/O or blocking waits.
	partIOMu             sync.RWMutex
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

func minReadThresholdBytes() int64 {
	if GlobalConfig != nil {
		return GlobalConfig.GetMinReadThresholdBytes()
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

func isTailProbeConn(conn *ClientConnection, session *ClientSession, currentOffset int64) bool {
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
	return (currentOffset - conn.StartOffset) < minReadThresholdBytes()
}

// NewFileCacheState constructs a FileCacheState and evaluates L1 disk admission via GlobalRegistry.
// Callers must NOT hold GlobalRegistry.Lock when calling this function.
func NewFileCacheState(key, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod string, totalSize int64) *FileCacheState {
	bufSize := int64(64 * 1024 * 1024)
	if GlobalConfig != nil {
		bufSize = GlobalConfig.GetWritebackBufferSize()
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
		OriginSource:              "live",
		LiveBuffer:                NewLiveBuffer(bufSize),
		LastProgressTimeNano:      time.Now().UnixNano(),
		Gaps:                      NewGapTracker(),
	}
	targetTier := TierDisk
	useScratch := false

	mode := "disk"
	if GlobalStorage != nil && (GlobalStorage.Type() == "s3" || GlobalStorage.Type() == "hybrid") {
		mode = GlobalStorage.Type()
	} else if GlobalConfig != nil {
		mode = GlobalConfig.EffectiveStorageBackend()
	} else if GlobalStorage != nil && GlobalStorage.Type() == "tmp" {
		mode = "tmp"
	}

	switch mode {
	case "s3":
		if !IsS3Healthy() {
			targetTier = TierTmp
			useScratch = true
			s.ChunkManager = NewRingBufferScratchChunkManager(s)
			log.Printf("[Admission] S3 circuit breaker open; routing %s (%d bytes) to TierTmp ring buffer", key, totalSize)
		} else {
			targetTier = TierS3
			useScratch = true
			s3Target, chunkSize := resolveS3TargetBackend()
			s.ChunkManager = NewScratchChunkManager(s, s3Target, chunkSize)
		}
	case "tmp":
		targetTier = TierTmp
		useScratch = true
		s.ChunkManager = NewRingBufferScratchChunkManager(s)
	case "hybrid":
		nasOK := IsNASHealthy() && (GlobalConfig == nil || GlobalConfig.UsesCacheDir())
		s3OK := IsS3Healthy()
		s3Target, chunkSize := resolveS3TargetBackend()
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
			if GlobalRegistry != nil {
				admit, reason = GlobalRegistry.CanAdmitToDiskL1(totalSize)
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
			if GlobalRegistry != nil {
				admit, reason = GlobalRegistry.AdmitToHybridL1(totalSize)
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
		if GlobalRegistry != nil {
			admit, reason = GlobalRegistry.CanAdmitToDiskL1(totalSize)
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
	s.Cond = sync.NewCond(&s.Lock)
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
	if ca := getCacheAnalytics(); ca != nil {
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
	if reg := GlobalRegistry; reg != nil && key != "" {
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

	if reg := GlobalRegistry; reg != nil && key != "" {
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
	s3Target := GlobalStorage
	if tb, ok := GlobalStorage.(*TieredStorageBackend); ok && tb.S3() != nil {
		s3Target = tb.S3()
	}
	chunkSize := int64(64 * 1024 * 1024)
	if s3b, ok := s3Target.(*S3StorageBackend); ok && s3b.ChunkSize() > 0 {
		chunkSize = s3b.ChunkSize()
	} else if GlobalConfig != nil {
		chunkSize = GlobalConfig.GetS3Config().ChunkSize
	}
	return s3Target, chunkSize
}

func (s *FileCacheState) configureNASStagingTarget() {
	topo := GetStorageTopology()
	cacheDir := ""
	if GlobalConfig != nil {
		cacheDir = GlobalConfig.GetCacheDir()
	}
	if topo == nil || !topo.CrossFSStaging || cacheDir == "" {
		return
	}
	s.UseScratchManager = true
	chunkSize := int64(16 * 1024 * 1024)
	if GlobalConfig != nil {
		if s3cs := GlobalConfig.GetS3Config().ChunkSize; s3cs > 0 && s3cs < chunkSize {
			chunkSize = s3cs
		}
		if maxTmp := GlobalConfig.GetTmpFileMaxBytes(); maxTmp > 0 && chunkSize > maxTmp/2 {
			if half := maxTmp / 2; half > 0 {
				chunkSize = half
			}
		}
	}
	nasTarget := NewNASStagingTarget(cacheDir, s.Key, topo.SequentialNASStage)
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
	if GlobalStorage != nil {
		switch GlobalStorage.Type() {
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
// retried on cooldown/proximity, NOT zero-filled for readers yet).
func (s *FileCacheState) RecordQuarantinedGap(start, end int64) (created bool) {
	if s == nil {
		return false
	}
	gt := s.getGapTracker()
	if gt == nil {
		return false
	}
	if s.IsBackgroundPrehydrating() {
		created, _ = gt.RecordWithBackoff(start, end, GapQuarantined, time.Now(), gaptracker.PrehydrateRetryBaseInterval, gaptracker.PrehydrateRetryMaxInterval)
		return created
	}
	created, _ = gt.Record(start, end, GapQuarantined, time.Now())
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

func (s *FileCacheState) ClearPrehydrateHealCooldown() {
	if s == nil {
		return
	}
	s.Lock.Lock()
	s.prehydrateHealCooldownUntil = time.Time{}
	s.Lock.Unlock()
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
			if GlobalLogBroker != nil {
				go GlobalLogBroker.BroadcastStateUpdate()
			}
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
		if GlobalLogBroker != nil {
			go GlobalLogBroker.BroadcastStateUpdate()
		}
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

	if !wasPrehydrating && !wasProbe {
		s.Lock.Unlock()
		if hadHold {
			getGraceTelemetry().RecordLiveHydrationReconnect(holdReconnectGap)
			if GlobalLogBroker != nil {
				go GlobalLogBroker.BroadcastStateUpdate()
			}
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
		getGraceTelemetry().RecordLiveHydrationReconnect(holdReconnectGap)
	}

	if wasProbe && GlobalRegistry != nil {
		GlobalRegistry.UnregisterProbeBuffer(key)
	}
	if materialize && !isDiskMat && !s.RangeSet.IsComplete(totalSize) && (cm == nil || !cm.IsRecomposed()) {
		if GlobalRegistry != nil && totalSize > 0 && tier == TierDisk {
			GlobalRegistry.PreEvict(totalSize)
		}
		_ = s.MaterializeDiskFile()
	}

	log.Printf("[Server] Priority Upgrade: File %s upgraded from prehydration/yielding to Live Playback!", key)
	if GlobalPrehydrationManager != nil {
		GlobalPrehydrationManager.OnPriorityUpgrade(key)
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

	if prevStatus == "Downloading" && GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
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

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
	if GlobalPrehydrationManager != nil {
		GlobalPrehydrationManager.TriggerCapacityPoll()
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

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
	if GlobalPrehydrationManager != nil {
		GlobalPrehydrationManager.TriggerCapacityPoll()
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
	if s.targetTierLocked() == TierDisk && IsNASHealthy() && metaPath != "" && (GlobalConfig == nil || GlobalConfig.UsesCacheDir()) {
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

type failedProbeEntry struct {
	StatusCode int
	ExpiresAt  time.Time
	MaxUntil   time.Time
}

func probeFailureMaxDuration(cooldown time.Duration) time.Duration {
	if cooldown <= 0 {
		return 0
	}
	maxDur := cooldown * 12
	if maxDur < 60*time.Second {
		maxDur = 60 * time.Second
	}
	return maxDur
}

type CacheRegistry struct {
	Lock             sync.RWMutex
	hybridAdmitMu    sync.Mutex
	Files            map[string]*FileCacheState
	Connections      map[string]*ClientConnection
	Sessions         map[string]*ClientSession
	FailedProbes     map[string]failedProbeEntry
	probeLRU         []string
	TotalCacheSize   int64
	MaxObservedSpeed int64
	Evicting         bool
	pendingEvict     bool
	lastProbeTime        int64
	deferredCacheDirScan atomic.Bool
	cfg                  *Config
	stopCh               chan struct{}
	stopOnce             sync.Once
	wg                   sync.WaitGroup
}

// Stop terminates background monitor goroutines owned by this CacheRegistry instance.
func (r *CacheRegistry) Stop() {
	if r == nil {
		return
	}
	r.stopOnce.Do(func() {
		if r.stopCh != nil {
			close(r.stopCh)
		}
	})
	r.wg.Wait()
}

var GlobalRegistry *CacheRegistry
var GlobalDiskFreeBytes uint64
var GlobalTmpDiskFreeBytes uint64

func (r *CacheRegistry) RecordProbeActivity() {
	if r == nil {
		return
	}
	atomic.StoreInt64(&r.lastProbeTime, time.Now().UnixNano())
}

func (r *CacheRegistry) IsProbeActive() bool {
	if GlobalInFlightProbes.Load() > 0 {
		return true
	}
	if r == nil {
		return false
	}

	// 1. Check if any file in memory is currently in unmaterialized probe stage
	r.Lock.RLock()
	files := make([]*FileCacheState, 0, len(r.Files))
	for _, f := range r.Files {
		files = append(files, f)
	}
	r.Lock.RUnlock()

	for _, f := range files {
		f.Lock.Lock()
		isMat := f.DiskMaterialized
		isPre := f.IsPrehydrating || f.IsYielding
		f.Lock.Unlock()
		if !isMat && !isPre {
			return true
		}
	}

	// 2. Also check if a probe occurred within the last 4 seconds so the UI indicator has time to flash visibly
	last := atomic.LoadInt64(&r.lastProbeTime)
	if last > 0 && time.Since(time.Unix(0, last)) < 4*time.Second {
		return true
	}
	return false
}

func InitRegistry() {
	initRegistryWithHealthMonitor(GlobalConfig, nil)
}

func initRegistryWithHealthMonitor(cfg *Config, customHM *StorageHealthMonitor) {
	if GlobalRegistry != nil {
		GlobalRegistry.Stop()
	}

	if h := getGlobalStorageHealth(); h != nil && h != customHM {
		h.Stop()
		setGlobalStorageHealth(nil)
	}

	if d := getGlobalHybridDemoter(); d != nil {
		d.Stop()
		setGlobalHybridDemoter(nil)
	}

	if GlobalCacheIndex != nil {
		GlobalCacheIndex.Stop()
		if GlobalS3Index == GlobalCacheIndex {
			GlobalS3Index = nil
		}
		GlobalCacheIndex = nil
	}
	if GlobalS3Index != nil {
		GlobalS3Index.Stop()
		GlobalS3Index = nil
	}

	if GlobalStorage == nil {
		_ = InitStorage()
	}

	// Start StorageHealthMonitor and run a bounded bootstrap probe BEFORE
	// InitStorageTopology and LoadExistingCache so a hung/offline NAS cannot stall boot.
	if cfg != nil {
		hm := customHM
		if hm == nil {
			hm = NewStorageHealthMonitor(cfg, GlobalStorage)
		}
		setGlobalStorageHealth(hm)
		_ = hm.ProbeNASBootstrap(context.Background())
		hm.Start()
	}

	if cfg != nil {
		InitStorageTopology(cfg)
	}

	GlobalRegistry = &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
		probeLRU:     make([]string, 0, 128),
		cfg:          cfg,
		stopCh:       make(chan struct{}),
	}

	GlobalRegistry.LoadExistingCache()

	// Initial population of disk free space
	if cfg != nil {
		if tmpSpace, err := GetDiskFreeSpace(cfg.GetTmpDir()); err == nil {
			atomic.StoreUint64(&GlobalTmpDiskFreeBytes, tmpSpace)
		}
		if cfg.UsesCacheDir() {
			if IsNASHealthy() {
				space, _ := GetDiskFreeSpace(cfg.GetCacheDir())
				atomic.StoreUint64(&GlobalDiskFreeBytes, space)
			}
		} else {
			space, _ := GetDiskFreeSpace(cfg.GetTmpDir())
			atomic.StoreUint64(&GlobalDiskFreeBytes, space)
		}
	}

	GlobalRegistry.wg.Add(2)
	go GlobalRegistry.startDiskFreeMonitor(cfg)
	go GlobalRegistry.startSpeedMonitor()

	if GlobalStorage != nil && GlobalStorage.Type() != "tmp" {
		stateDir := ""
		legacyCacheDir := ""
		if cfg != nil {
			stateDir = cfg.GetStateDir()
			if stateDir == "" {
				stateDir = filepath.Join(cfg.GetTmpDir(), "state")
			}
			legacyCacheDir = cfg.GetCacheDir()
		}
		if stateDir != "" {
			_ = os.MkdirAll(stateDir, 0755)
		}
		indexPath := filepath.Join(stateDir, "cache_index.json")

		// Seamless upgrade migration: prefer STATE_DIR/s3_index.json (Phase 1/2), then legacy CACHE_DIR/s3_index.json.
		if !FileExists(indexPath) {
			var candidateSrcs []string
			if stateDir != "" {
				candidateSrcs = append(candidateSrcs, filepath.Join(stateDir, "s3_index.json"))
			}
			normLegacy := strings.ToLower(strings.TrimSpace(legacyCacheDir))
			if normLegacy != "" && normLegacy != "none" && normLegacy != "off" && normLegacy != "disabled" && IsNASHealthy() {
				candidateSrcs = append(candidateSrcs, filepath.Join(legacyCacheDir, "s3_index.json"))
			}
			for _, srcPath := range candidateSrcs {
				if srcPath != indexPath && FileExists(srcPath) {
					if err := moveFileCrossFS(srcPath, indexPath); err != nil {
						log.Printf("[CacheIndex] Warning: Failed to migrate legacy %s to %s: %v", srcPath, indexPath, err)
					} else {
						log.Printf("[CacheIndex] Migrated legacy index %s -> %s", srcPath, indexPath)
					}
					break
				}
			}
		}

		idx := NewCacheIndex(indexPath)
		if err := idx.Load(); err != nil {
			log.Printf("[CacheIndex] Warning: Failed to load %s: %v", indexPath, err)
		}
		GlobalCacheIndex = idx
		GlobalS3Index = idx
		idx.StartBackgroundLoops(GlobalStorage, GlobalRegistry)

		if tb, ok := GlobalStorage.(*TieredStorageBackend); ok {
			setGlobalHybridDemoter(NewHybridDemoter(tb, idx, GlobalRegistry, cfg))
		}
	}
}

// IsKeyInUse reports whether key has an active FileCacheState or open client connection.
func (r *CacheRegistry) IsKeyInUse(key string) bool {
	if r == nil || key == "" {
		return false
	}
	r.Lock.RLock()
	defer r.Lock.RUnlock()
	if _, ok := r.Files[key]; ok {
		return true
	}
	for _, conn := range r.Connections {
		if conn != nil && conn.Key == key {
			return true
		}
	}
	return false
}

func (r *CacheRegistry) RegisterProbeBuffer(key string) {
	if r == nil || key == "" {
		return
	}
	maxProbes := 128
	if GlobalConfig != nil {
		maxProbes = GlobalConfig.GetMaxProbeBuffers()
	}

	r.Lock.Lock()
	for i, k := range r.probeLRU {
		if k == key {
			r.probeLRU = append(r.probeLRU[:i], r.probeLRU[i+1:]...)
			break
		}
	}
	r.probeLRU = append(r.probeLRU, key)

	var toEvict []*FileCacheState
	var evictKeys []string

	for len(r.probeLRU) > maxProbes {
		oldestKey := r.probeLRU[0]
		r.probeLRU = r.probeLRU[1:]
		if state, exists := r.Files[oldestKey]; exists && state != nil {
			delete(r.Files, oldestKey)
			toEvict = append(toEvict, state)
			evictKeys = append(evictKeys, oldestKey)
		}
	}
	r.Lock.Unlock()

	for i, state := range toEvict {
		state.Lock.Lock()
		state.NextURLs = nil
		cancel := state.Cancel
		state.Cancel = nil
		state.WriterActive = false
		if state.LiveBuffer != nil {
			state.LiveBuffer.Clear()
			state.LiveBuffer = nil
		}
		partPath := state.PartPath
		metaPath := state.MetaPath
		state.Lock.Unlock()

		if cancel != nil {
			cancel()
		}
		_ = os.Remove(partPath)
		_ = os.Remove(metaPath)
		log.Printf("[Probe] Evicted oldest probe buffer %s (capacity %d exceeded)", evictKeys[i], maxProbes)
	}

	if len(toEvict) > 0 && GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

func (r *CacheRegistry) UnregisterProbeBuffer(key string) {
	if r == nil || key == "" {
		return
	}
	r.Lock.Lock()
	defer r.Lock.Unlock()
	for i, k := range r.probeLRU {
		if k == key {
			r.probeLRU = append(r.probeLRU[:i], r.probeLRU[i+1:]...)
			break
		}
	}
}

func (r *CacheRegistry) HasActiveActivity() bool {
	if r == nil {
		return false
	}
	r.Lock.RLock()
	defer r.Lock.RUnlock()
	return len(r.Files) > 0 || len(r.Sessions) > 0
}

func (r *CacheRegistry) GetMaxObservedSpeed() int64 {
	if r == nil {
		return 0
	}
	r.Lock.RLock()
	defer r.Lock.RUnlock()
	return r.MaxObservedSpeed
}

// RecordFailedProbe stores a refreshable probe failure cooldown entry capped by
// probeFailureMaxDuration(duration).
func (r *CacheRegistry) RecordFailedProbe(key string, statusCode int, duration time.Duration) {
	r.RecordFailedProbeWithCap(key, statusCode, duration, probeFailureMaxDuration(duration))
}

// RecordFailedProbeWithCap stores a probe failure cooldown entry with an explicit
// absolute ceiling so repeated storm hits cannot pin a key indefinitely.
func (r *CacheRegistry) RecordFailedProbeWithCap(key string, statusCode int, cooldown, maxDuration time.Duration) {
	if r == nil || cooldown <= 0 {
		return
	}
	if statusCode < 400 {
		statusCode = http.StatusBadGateway
	}
	if maxDuration < cooldown {
		maxDuration = cooldown
	}
	now := time.Now()
	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.FailedProbes == nil {
		r.FailedProbes = make(map[string]failedProbeEntry)
	}
	r.FailedProbes[key] = failedProbeEntry{
		StatusCode: statusCode,
		ExpiresAt:  now.Add(cooldown),
		MaxUntil:   now.Add(maxDuration),
	}
}

// CheckAndRefreshFailedProbe checks whether key has an active failure cooldown; if active,
// it refreshes ExpiresAt by refreshWindow (clamped at MaxUntil) and returns its HTTP status.
func (r *CacheRegistry) CheckAndRefreshFailedProbe(key string, refreshWindow time.Duration) (int, bool) {
	if r == nil {
		return 0, false
	}
	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.FailedProbes == nil {
		return 0, false
	}
	entry, exists := r.FailedProbes[key]
	if !exists {
		return 0, false
	}
	now := time.Now()
	if !now.Before(entry.ExpiresAt) || (!entry.MaxUntil.IsZero() && !now.Before(entry.MaxUntil)) {
		delete(r.FailedProbes, key)
		return 0, false
	}
	if refreshWindow > 0 {
		nextExpiry := now.Add(refreshWindow)
		if !entry.MaxUntil.IsZero() && nextExpiry.After(entry.MaxUntil) {
			nextExpiry = entry.MaxUntil
		}
		entry.ExpiresAt = nextExpiry
		r.FailedProbes[key] = entry
	}
	return entry.StatusCode, true
}

func (r *CacheRegistry) ClearFailedProbe(key string) {
	if r == nil {
		return
	}
	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.FailedProbes != nil {
		delete(r.FailedProbes, key)
	}
}

func (r *CacheRegistry) IsProbeFailed(key string) bool {
	if r == nil {
		return false
	}
	r.Lock.RLock()
	defer r.Lock.RUnlock()
	if r.FailedProbes == nil {
		return false
	}
	entry, exists := r.FailedProbes[key]
	if !exists {
		return false
	}
	now := time.Now()
	return now.Before(entry.ExpiresAt) && (entry.MaxUntil.IsZero() || now.Before(entry.MaxUntil))
}

func (r *CacheRegistry) SweepExpiredProbes() {
	if r == nil {
		return
	}
	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.FailedProbes == nil {
		return
	}
	now := time.Now()
	for key, entry := range r.FailedProbes {
		if !now.Before(entry.ExpiresAt) || (!entry.MaxUntil.IsZero() && !now.Before(entry.MaxUntil)) {
			delete(r.FailedProbes, key)
		}
	}
}

func (r *CacheRegistry) startDiskFreeMonitor(cfg *Config) {
	defer r.wg.Done()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	stopCh := r.stopCh
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			if cfg == nil {
				continue
			}
			usesCacheDir := cfg.UsesCacheDir()
			if tmpSpace, terr := GetDiskFreeSpace(cfg.GetTmpDir()); terr == nil {
				atomic.StoreUint64(&GlobalTmpDiskFreeBytes, tmpSpace)
			}
			diskDir := cfg.GetTmpDir()
			if usesCacheDir {
				diskDir = cfg.GetCacheDir()
			}
			var cacheSpace uint64
			hasCacheSpace := false
			if !(usesCacheDir && !IsNASHealthy()) {
				space, err := queryDiskFreeSpace(diskDir)
				if err == nil {
					atomic.StoreUint64(&GlobalDiskFreeBytes, space)
					if usesCacheDir {
						cacheSpace = space
						hasCacheSpace = true
						minFree := EffectiveCacheMinDiskFreeBytes(cfg, GetStorageTopology())
						if minFree > 0 && space < uint64(minFree) {
							r.PreEvict(0)
						}
					}
				}
			}
			if cfg.EffectiveStorageBackend() == "hybrid" {
				if demoter := getGlobalHybridDemoter(); demoter != nil && demoter.registry == r {
					if thresholdPct := cfg.GetHybridDemoteThreshold(); thresholdPct > 0 {
						totalCache := r.GetTotalCacheSize()
						minFree := EffectiveCacheMinDiskFreeBytes(cfg, GetStorageTopology())
						if effectiveCap, hasCap := computeEffectiveL1CapBytes(cfg.GetCacheMaxBytes(), minFree, totalCache, cacheSpace, hasCacheSpace); hasCap {
							thresholdBytes := int64(float64(effectiveCap) * float64(thresholdPct) / 100.0)
							if totalCache > thresholdBytes {
								demoter.TriggerWatermarkDemotion()
							}
						}
					}
				}
			}
			r.SweepExpiredProbes()
		}
	}
}

func (r *CacheRegistry) startSpeedMonitor() {
	defer r.wg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	stopCh := r.stopCh
	ticks := 0
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			r.tickSpeedMonitor()
			ticks++
			if ticks%30 == 0 {
				r.SweepExpiredSessions()
			}
		}
	}
}

func (r *CacheRegistry) tickSpeedMonitor() {
		now := time.Now().Unix()
		shouldBroadcast := false
		r.Lock.RLock()
		files := make([]*FileCacheState, 0, len(r.Files))
		for _, fileState := range r.Files {
			files = append(files, fileState)
		}
		r.Lock.RUnlock()

		// Check if any file is currently committing to prevent false-positive throttling during disk operations
		isAnyCommitting := false
		for _, fs := range files {
			fs.Lock.Lock()
			if fs.UpstreamStatus == "Committing" {
				isAnyCommitting = true
			}
			fs.Lock.Unlock()
		}

		var maxSpeedCandidate int64
		for _, fileState := range files {
			fileState.Lock.Lock()
			instantBytes := atomic.SwapInt64(&fileState.BytesDownloadedSec, 0)
			instantSpeed := float64(instantBytes)

			fileState.recordSpeedTickLocked(instantBytes)

			if fileState.DownloadSpeed > maxSpeedCandidate {
				maxSpeedCandidate = fileState.DownloadSpeed
			}

			// Calculate overall average download speed
			if fileState.HydrationStartTime > 0 {
				elapsed := now - fileState.HydrationStartTime
				if elapsed < 1 {
					elapsed = 1
				}
				fileState.AvgDownloadSpeed = atomic.LoadInt64(&fileState.TotalBytesDownloaded) / elapsed
			}

			// Zero-speed stall tracking
			if fileState.WriterActive && !isAnyCommitting && fileState.UpstreamStatus != "Committing" {
				if instantSpeed == 0 {
					fileState.ZeroSpeedSec++
					fileState.upstreamStalled.Store(fileState.ZeroSpeedSec >= 3)
					if fileState.ZeroSpeedSec == 3 {
						shouldBroadcast = true
					}
				} else {
					wasStalled := fileState.ZeroSpeedSec >= 3
					fileState.ZeroSpeedSec = 0
					fileState.upstreamStalled.Store(false)
					if wasStalled {
						shouldBroadcast = true
					}
				}
			} else {
				fileState.ZeroSpeedSec = 0
				fileState.upstreamStalled.Store(false)
			}

			fileState.Lock.Unlock()
		}

		if maxSpeedCandidate > 0 {
			r.Lock.Lock()
			if maxSpeedCandidate > r.MaxObservedSpeed {
				r.MaxObservedSpeed = maxSpeedCandidate
			}
			r.Lock.Unlock()
		}

	if shouldBroadcast && GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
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

func getIPOnly(addr string) string {
	ip := addr
	if idx := strings.LastIndex(addr, ":"); idx != -1 {
		if bracketIdx := strings.LastIndex(addr, "]"); bracketIdx != -1 {
			if idx > bracketIdx {
				ip = addr[:idx]
			}
		} else if !strings.Contains(addr, "]") && strings.Count(addr, ":") == 1 {
			ip = addr[:idx]
		}
	}
	return strings.Trim(ip, "[]")
}

func isGenericUA(ua string) bool {
	uaLower := strings.ToLower(ua)
	generics := []string{"ffmpeg", "lavf", "vlc", "mpv", "curl", "wget", "libcurl", "stagefright", "unknown", "internal"}
	for _, g := range generics {
		if strings.Contains(uaLower, g) {
			return true
		}
	}
	return false
}

func userAgentsMatch(ua1, ua2 string) bool {
	if ua1 == ua2 {
		return true
	}
	return isGenericUA(ua1) && isGenericUA(ua2)
}

func parseRangeStart(rangeHeader string) int64 {
	if rangeHeader == "" {
		return 0
	}
	prefix := "bytes="
	if !strings.HasPrefix(rangeHeader, prefix) {
		return 0
	}
	s := rangeHeader[len(prefix):]
	if idx := strings.Index(s, "-"); idx != -1 {
		s = s[:idx]
	}
	s = strings.TrimSpace(s)
	var val int64
	_, err := fmt.Sscanf(s, "%d", &val)
	if err != nil {
		return 0
	}
	return val
}

func (r *CacheRegistry) SetKeyTailMetaOffset(key string, offset int64) {
	if r == nil || key == "" || offset <= 0 {
		return
	}
	r.Lock.Lock()
	defer r.Lock.Unlock()
	for _, conn := range r.Connections {
		if conn != nil && conn.Key == key && conn.TailMetaOffset <= 0 {
			conn.TailMetaOffset = offset
		}
	}
	for _, sess := range r.Sessions {
		if sess != nil && sess.Key == key && sess.TailMetaOffset <= 0 {
			sess.TailMetaOffset = offset
		}
	}
}

func (r *CacheRegistry) recomputeSessionActiveConnsLocked(session *ClientSession) (int, int64) {
	if session == nil {
		return 0, -1
	}
	var oldestNonProbeOffset int64 = -1
	var oldestNonProbeTime time.Time
	var oldestNonProbeConn *ClientConnection
	nonProbeCount := 0
	for id, info := range session.Conns {
		cc, ok := r.Connections[id]
		if !ok {
			continue
		}
		ccOffset := atomic.LoadInt64(&cc.Offset)
		if cc.PendingProbe || isTailProbeConn(cc, session, ccOffset) {
			continue
		}
		nonProbeCount++
		if oldestNonProbeTime.IsZero() || info.Opened.Before(oldestNonProbeTime) {
			oldestNonProbeTime = info.Opened
			oldestNonProbeOffset = ccOffset
			oldestNonProbeConn = cc
		}
	}
	session.ActiveConns = nonProbeCount
	if oldestNonProbeConn != nil && oldestNonProbeConn.UserAgent != "" {
		session.UserAgent = oldestNonProbeConn.UserAgent
	}
	return nonProbeCount, oldestNonProbeOffset
}

type sessionTelemetryRef struct {
	ua       string
	username string
}

type sessionReconnectTelemetry struct {
	ua       string
	username string
	gap      time.Duration
}

type lateReconnectTelemetry struct {
	key        string
	remoteAddr string
	ua         string
	username   string
	openedAt   time.Time
}

type playbackEndEvent struct {
	key           string
	url           string
	tier          string
	size          int64
	servedBytes   int64
	completionPct float64
	isHit         bool
	hasReuseGap   bool
	reuseGapSecs  int64
}

type expiredSessionRecord struct {
	graceExpired bool
	key          string
	remoteAddr   string
	userAgent    string
	username     string
	idleSince    time.Time
	playbackEnd  *playbackEndEvent
}

func computeSessionCompletionPct(session *ClientSession, completed bool) float64 {
	if session == nil {
		return 0
	}
	if completed {
		return 100
	}
	if session.TotalSize <= 0 || session.MaxOffset <= 0 {
		return 0
	}
	pct := (float64(session.MaxOffset) / float64(session.TotalSize)) * 100
	if pct > 100 {
		pct = 100
	}
	if pct < 0 {
		pct = 0
	}
	return pct
}

func recordPlaybackEndEvent(pe *playbackEndEvent) {
	if pe == nil || pe.key == "" {
		return
	}
	var metaHint VODMetadata
	if GlobalVODMetadataCache != nil {
		if m, ok := GlobalVODMetadataCache.LookupByKeyOrURL(pe.key, pe.url); ok {
			metaHint = m
		}
	}
	if idx := getGlobalCacheIndex(); idx != nil {
		idx.RecordPlaybackCompletion(pe.key, pe.completionPct)
	}
	if ca := getCacheAnalytics(); ca != nil {
		reuseSecs := int64(0)
		if pe.hasReuseGap && pe.reuseGapSecs > 0 {
			reuseSecs = pe.reuseGapSecs
		}
		ca.RecordPlaybackEndWithReuse(pe.key, pe.tier, pe.size, pe.servedBytes, pe.completionPct, metaHint, pe.isHit, reuseSecs)
	}
}

func effectiveSessionIdleTTLFor(cfg *Config) time.Duration {
	sessionIdleTTL := 120 * time.Second
	if cfg == nil {
		cfg = GlobalConfig
	}
	if cfg != nil {
		if g := cfg.GetLiveSessionGrace(); g > 0 {
			sessionIdleTTL = g
		}
	}
	return sessionIdleTTL
}

func effectiveSessionIdleTTL() time.Duration {
	return effectiveSessionIdleTTLFor(GlobalConfig)
}

func (r *CacheRegistry) sweepExpiredSessionsLocked(now time.Time) []expiredSessionRecord {
	if r == nil || r.Sessions == nil {
		return nil
	}
	sessionIdleTTL := effectiveSessionIdleTTLFor(r.cfg)
	var expired []expiredSessionRecord
	for id, session := range r.Sessions {
		if len(session.Conns) != 0 {
			continue
		}
		completed := isSessionCompleted(session.Offset, session.TotalSize, session.TailMetaOffset)
		idleExpired := !session.LastActive.IsZero() && now.Sub(session.LastActive) > sessionIdleTTL
		if session.PendingProbe || completed || idleExpired {
			if !session.PendingProbe {
				isGraceExpired := !completed && idleExpired && !session.IdleSince.IsZero()
				rec := expiredSessionRecord{
					graceExpired: isGraceExpired,
					key:          session.Key,
					remoteAddr:   session.RemoteAddr,
					userAgent:    session.UserAgent,
					username:     session.Username,
					idleSince:    session.IdleSince,
					playbackEnd: &playbackEndEvent{
						key:           session.Key,
						url:           session.URL,
						tier:          session.CacheSource,
						size:          session.TotalSize,
						servedBytes:   session.BytesServed,
						completionPct: computeSessionCompletionPct(session, completed),
						isHit:         session.InCache,
						hasReuseGap:   session.HasReuseGap,
						reuseGapSecs:  session.ReuseGapSecs,
					},
				}
				expired = append(expired, rec)
			}
			delete(r.Sessions, id)
		}
	}
	return expired
}

func recordExpiredSessionTelemetry(records []expiredSessionRecord) {
	if len(records) == 0 {
		return
	}
	gt := getGraceTelemetry()
	for _, rec := range records {
		if rec.graceExpired {
			gt.RecordSessionExpired(rec.key, rec.remoteAddr, rec.userAgent, rec.username, rec.idleSince)
		}
		if rec.playbackEnd != nil {
			recordPlaybackEndEvent(rec.playbackEnd)
		}
	}
}

// SweepExpiredSessions prunes idle sessions past LIVE_SESSION_GRACE and records expiry telemetry.
func (r *CacheRegistry) SweepExpiredSessions() {
	if r == nil {
		return
	}
	r.Lock.Lock()
	expired := r.sweepExpiredSessionsLocked(time.Now())
	r.Lock.Unlock()
	recordExpiredSessionTelemetry(expired)
}

type graduatedPlaybackEvent struct {
	sessionID  string
	key        string
	url        string
	size       int64
	tier       string
	viewerHash string
	isHit      bool
}

func (r *CacheRegistry) recordGraduatedPlayback(ev *graduatedPlaybackEvent) {
	if ev == nil || ev.key == "" {
		return
	}
	var metaHint VODMetadata
	if GlobalVODMetadataCache != nil {
		if m, ok := GlobalVODMetadataCache.LookupByKeyOrURL(ev.key, ev.url); ok {
			metaHint = m
		}
	}

	var fs *FileCacheState
	if r != nil {
		r.Lock.RLock()
		fs = r.Files[ev.key]
		r.Lock.RUnlock()
	}
	if fs != nil && fs.GetTargetTier() == TierTmp {
		return
	}

	if !ev.isHit {
		if fs == nil || fs.remissChecked.CompareAndSwap(false, true) {
			if ca := getCacheAnalytics(); ca != nil {
				if ca.CheckAndRecordRemiss(ev.key, metaHint.Title, metaHint.MediaType, ev.size) {
					if idx := getGlobalCacheIndex(); idx != nil {
						idx.RecordGhostReentry(ev.key)
					}
				}
			}
		}
	}

	if idx := getGlobalCacheIndex(); idx != nil {
		res := idx.RecordPlaybackSessionDetailed(ev.key, ev.url, ev.size, ev.tier, ev.viewerHash, metaHint, ev.isHit)
		if res.Recorded {
			if ev.isHit && res.ReuseGapSecs >= 0 {
				if ca := getCacheAnalytics(); ca != nil {
					ca.RecordHitReuse(res.ResolvedTier, res.OriginSource, res.MediaType, res.Size, res.ReuseGapSecs)
				}
				if r != nil && ev.sessionID != "" {
					r.Lock.Lock()
					if sess, ok := r.Sessions[ev.sessionID]; ok && sess != nil {
						sess.HasReuseGap = true
						sess.ReuseGapSecs = res.ReuseGapSecs
					}
					r.Lock.Unlock()
				}
			}
			return
		}
	}

	if fs != nil {
		fs.Lock.Lock()
		fs.PendingPlaybackCount++
		if ev.viewerHash != "" {
			seen := false
			for _, vh := range fs.PendingViewers {
				if vh == ev.viewerHash {
					seen = true
					break
				}
			}
			if !seen && len(fs.PendingViewers) < maxDistinctViewersPerItem {
				fs.PendingViewers = append(fs.PendingViewers, ev.viewerHash)
			}
		}
		if HasAnyMetadata(metaHint) {
			fs.MetaHint = MergeVODMetadata(fs.MetaHint, metaHint)
		}
		fs.Lock.Unlock()
	}
}

func (r *CacheRegistry) RegisterConnection(connID string, conn *ClientConnection) {
	now := time.Now()
	var expired []expiredSessionRecord
	var reconnectEvent *sessionReconnectTelemetry
	var lateCheck *lateReconnectTelemetry
	var gradEvent *graduatedPlaybackEvent

	r.Lock.Lock()
	if r.Connections == nil {
		r.Connections = make(map[string]*ClientConnection)
	}
	r.Connections[connID] = conn

	expired = r.sweepExpiredSessionsLocked(now)

	// Find a matching session
	var matchedSession *ClientSession
	if r.Sessions != nil {
		var bestSession *ClientSession
		var bestDiff int64 = -1

		for _, session := range r.Sessions {
			if session.Key != conn.Key {
				continue
			}
			if getIPOnly(session.RemoteAddr) != getIPOnly(conn.RemoteAddr) {
				continue
			}
			if !userAgentsMatch(session.UserAgent, conn.UserAgent) {
				continue
			}
			if session.Username != "" && conn.Username != "" && !strings.EqualFold(session.Username, conn.Username) {
				continue
			}

			// If the session is idle (0 active conns), it is a match candidate for player resume/seek
			if session.ActiveConns == 0 {
				bestSession = session
				break
			}

			// Check if connection is an initial startup probe (within 5s of session start, or tail probe before main stream)
			tailMeta := effectiveConnTailMeta(conn, session)
			isNearEOF := isInTailZone(conn.Offset, conn.TotalSize, tailMeta)
			isStartupProbe := (now.Unix()-session.StartTime <= 5) || (isNearEOF && !isInTailZone(session.MaxOffset, conn.TotalSize, tailMeta))

			diff := conn.Offset - session.Offset
			if diff < 0 {
				diff = -diff
			}

			// Match to this session if it is an initial startup probe OR playback offset is close (within 15MB)
			if isStartupProbe || diff <= 15*1024*1024 {
				if bestDiff == -1 || diff < bestDiff {
					bestDiff = diff
					bestSession = session
				}
			}
		}
		matchedSession = bestSession
	}

	if matchedSession != nil {
		if matchedSession.Conns == nil {
			matchedSession.Conns = make(map[string]*SessionConnInfo)
		}
		isProbe := isTailProbeConn(conn, matchedSession, conn.Offset)
		isImmediateGraduated := !conn.PendingProbe && !isProbe
		wasIdle := !matchedSession.IdleSince.IsZero()
		var idleGap time.Duration
		if wasIdle {
			idleGap = now.Sub(matchedSession.IdleSince)
			if idleGap < 0 {
				idleGap = 0
			}
		}
		matchedSession.Conns[connID] = &SessionConnInfo{
			Opened:            now,
			PendingIdleGap:    idleGap,
			HasPendingIdleGap: wasIdle && !isImmediateGraduated && !isProbe,
		}
		if conn.TailMetaOffset > 0 && matchedSession.TailMetaOffset <= 0 {
			matchedSession.TailMetaOffset = conn.TailMetaOffset
		}

		if isImmediateGraduated {
			matchedSession.PendingProbe = false
			matchedSession.LastActive = now
			if conn.Username != "" {
				matchedSession.Username = conn.Username
			}
			if conn.ReadSource != "" {
				matchedSession.ReadSource = conn.ReadSource
			}
			matchedSession.Offset = conn.Offset
			if conn.Offset > matchedSession.MaxOffset {
				matchedSession.MaxOffset = conn.Offset
			}
			// Keep InCache = false if ANY connection in this session required CDN download
			if !conn.InCache {
				matchedSession.InCache = false
			}
			if conn.CacheSource != "" {
				matchedSession.CacheSource = conn.CacheSource
			}
			matchedSession.StarvingOffset = conn.StarvingOffset
			matchedSession.StarvingSince = conn.StarvingSince
			if wasIdle {
				matchedSession.IdleSince = time.Time{}
				reconnectEvent = &sessionReconnectTelemetry{
					ua:       matchedSession.UserAgent,
					username: matchedSession.Username,
					gap:      idleGap,
				}
			}
			if !matchedSession.PlaybackRecorded {
				matchedSession.PlaybackRecorded = true
				gradEvent = &graduatedPlaybackEvent{
					sessionID:  matchedSession.ID,
					key:        matchedSession.Key,
					url:        matchedSession.URL,
					size:       matchedSession.TotalSize,
					tier:       matchedSession.CacheSource,
					viewerHash: ComputeViewerHash(matchedSession.Username, matchedSession.RemoteAddr),
					isHit:      matchedSession.InCache,
				}
			}
		}
		r.recomputeSessionActiveConnsLocked(matchedSession)
	} else {
		if r.Sessions == nil {
			r.Sessions = make(map[string]*ClientSession)
		}
		isProbe := isTailProbeConn(conn, nil, conn.Offset)
		isPending := conn.PendingProbe || isProbe

		var initialMaxOffset int64
		if !isProbe {
			initialMaxOffset = conn.Offset
		}
		activeConns := 0
		if !isPending {
			activeConns = 1
			lateCheck = &lateReconnectTelemetry{
				key:        conn.Key,
				remoteAddr: conn.RemoteAddr,
				ua:         conn.UserAgent,
				username:   conn.Username,
				openedAt:   now,
			}
		}

		newSession := &ClientSession{
			ID:               connID,
			Key:              conn.Key,
			URL:              conn.URL,
			RemoteAddr:       conn.RemoteAddr,
			UserAgent:        conn.UserAgent,
			Username:         conn.Username,
			Offset:           conn.Offset,
			MaxOffset:        initialMaxOffset,
			TotalSize:        conn.TotalSize,
			StartTime:        now.Unix(),
			LastActive:       now,
			InCache:          conn.InCache,
			CacheSource:      conn.CacheSource,
			ReadSource:       conn.ReadSource,
			StarvingOffset:   conn.StarvingOffset,
			StarvingSince:    conn.StarvingSince,
			ActiveConns:      activeConns,
			PendingProbe:     isPending,
			TailMetaOffset:   conn.TailMetaOffset,
			PlaybackRecorded: !isPending,
			Conns: map[string]*SessionConnInfo{
				connID: {
					Opened:             now,
					CheckLateReconnect: isPending && !isProbe,
				},
			},
		}
		r.Sessions[connID] = newSession
		if !isPending {
			gradEvent = &graduatedPlaybackEvent{
				sessionID:  newSession.ID,
				key:        newSession.Key,
				url:        newSession.URL,
				size:       newSession.TotalSize,
				tier:       newSession.CacheSource,
				viewerHash: ComputeViewerHash(newSession.Username, newSession.RemoteAddr),
				isHit:      newSession.InCache,
			}
		}
	}
	r.Lock.Unlock()

	recordExpiredSessionTelemetry(expired)
	if reconnectEvent != nil {
		getGraceTelemetry().RecordSessionReconnect(reconnectEvent.ua, reconnectEvent.username, reconnectEvent.gap)
	}
	if lateCheck != nil {
		getGraceTelemetry().CheckAndRecordLateReconnect(lateCheck.key, lateCheck.remoteAddr, lateCheck.ua, lateCheck.username, lateCheck.openedAt)
	}
	if gradEvent != nil {
		r.recordGraduatedPlayback(gradEvent)
	}
}

// MarkConnectionGraduated promotes a connection and its parent session out of
// pending-probe status once cumulative client reads cross probe thresholds.
func (r *CacheRegistry) MarkConnectionGraduated(connID string) {
	if r == nil || connID == "" {
		return
	}
	changed := false
	var reconnectEvent *sessionReconnectTelemetry
	var lateCheck *lateReconnectTelemetry
	var gradEvent *graduatedPlaybackEvent

	r.Lock.Lock()
	var cc *ClientConnection
	if r.Connections != nil {
		if c, ok := r.Connections[connID]; ok {
			cc = c
			if c.PendingProbe {
				c.PendingProbe = false
				changed = true
			}
		}
	}
	if r.Sessions != nil {
		now := time.Now()
		for _, session := range r.Sessions {
			if info, exists := session.Conns[connID]; exists {
				if session.PendingProbe {
					session.PendingProbe = false
					changed = true
				}
				session.LastActive = now
				if cc != nil {
					if cc.TailMetaOffset > 0 && session.TailMetaOffset <= 0 {
						session.TailMetaOffset = cc.TailMetaOffset
					}
					if cc.Username != "" {
						session.Username = cc.Username
					}
					if cc.ReadSource != "" {
						session.ReadSource = cc.ReadSource
					}
					if cc.CacheSource != "" {
						session.CacheSource = cc.CacheSource
					}
					if !cc.InCache {
						session.InCache = false
					}
					session.StarvingOffset = cc.StarvingOffset
					session.StarvingSince = cc.StarvingSince
					ccOffset := atomic.LoadInt64(&cc.Offset)
					if !isTailProbeConn(cc, session, ccOffset) {
						session.Offset = ccOffset
						if ccOffset > session.MaxOffset {
							session.MaxOffset = ccOffset
						}
					}
				}
				if info != nil && info.HasPendingIdleGap && !session.IdleSince.IsZero() {
					session.IdleSince = time.Time{}
					info.HasPendingIdleGap = false
					info.CheckLateReconnect = false
					reconnectEvent = &sessionReconnectTelemetry{
						ua:       session.UserAgent,
						username: session.Username,
						gap:      info.PendingIdleGap,
					}
				} else if info != nil && info.CheckLateReconnect {
					info.CheckLateReconnect = false
					lateCheck = &lateReconnectTelemetry{
						key:        session.Key,
						remoteAddr: session.RemoteAddr,
						ua:         session.UserAgent,
						username:   session.Username,
						openedAt:   info.Opened,
					}
				}
				r.recomputeSessionActiveConnsLocked(session)
				if !session.PendingProbe && !session.PlaybackRecorded {
					session.PlaybackRecorded = true
					gradEvent = &graduatedPlaybackEvent{
						sessionID:  session.ID,
						key:        session.Key,
						url:        session.URL,
						size:       session.TotalSize,
						tier:       session.CacheSource,
						viewerHash: ComputeViewerHash(session.Username, session.RemoteAddr),
						isHit:      session.InCache,
					}
				}
				break
			}
		}
	}
	r.Lock.Unlock()

	if reconnectEvent != nil {
		getGraceTelemetry().RecordSessionReconnect(reconnectEvent.ua, reconnectEvent.username, reconnectEvent.gap)
	}
	if lateCheck != nil {
		getGraceTelemetry().CheckAndRecordLateReconnect(lateCheck.key, lateCheck.remoteAddr, lateCheck.ua, lateCheck.username, lateCheck.openedAt)
	}
	if gradEvent != nil {
		r.recordGraduatedPlayback(gradEvent)
	}
	if changed && GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

func (r *CacheRegistry) UnregisterConnection(connID string) {
	r.UnregisterConnectionWithProbe(connID, false)
}

func (r *CacheRegistry) UnregisterConnectionWithProbe(connID string, isProbe bool) {
	purgedCompleted := false
	var holdEvent *sessionTelemetryRef
	var completedEvent *sessionTelemetryRef
	var playbackEnd *playbackEndEvent
	now := time.Now()

	r.Lock.Lock()
	var cc *ClientConnection
	var finalOffset int64 = -1
	var connTotalSize int64
	if r.Connections != nil {
		if c, ok := r.Connections[connID]; ok {
			cc = c
			finalOffset = atomic.LoadInt64(&c.Offset)
			connTotalSize = c.TotalSize
		}
		delete(r.Connections, connID)
	}
	if r.Sessions != nil {
		for sessID, session := range r.Sessions {
			if _, exists := session.Conns[connID]; exists {
				if cc != nil {
					session.BytesServed += atomic.LoadInt64(&cc.BytesServed)
				}
				delete(session.Conns, connID)
				r.recomputeSessionActiveConnsLocked(session)
				tailMeta := effectiveConnTailMeta(cc, session)
				effectiveProbe := isProbe || (cc != nil && isTailProbeConn(cc, session, finalOffset))
				if effectiveProbe {
					if len(session.Conns) == 0 && (session.PendingProbe || isSessionCompleted(session.Offset, session.TotalSize, tailMeta)) {
						if !session.PendingProbe {
							purgedCompleted = true
							if session.IdleSince.IsZero() {
								completedEvent = &sessionTelemetryRef{ua: session.UserAgent, username: session.Username}
							}
							playbackEnd = &playbackEndEvent{
								key:           session.Key,
								url:           session.URL,
								tier:          session.CacheSource,
								size:          session.TotalSize,
								servedBytes:   session.BytesServed,
								completionPct: computeSessionCompletionPct(session, isSessionCompleted(session.Offset, session.TotalSize, tailMeta)),
								isHit:         session.InCache,
								hasReuseGap:   session.HasReuseGap,
								reuseGapSecs:  session.ReuseGapSecs,
							}
						}
						delete(r.Sessions, sessID)
					}
					break
				}
				if finalOffset >= 0 {
					isNearEOF := isInTailZone(finalOffset, connTotalSize, tailMeta)
					sessionIsNearEOF := isInTailZone(session.Offset, session.TotalSize, tailMeta)
					if len(session.Conns) == 0 || !isNearEOF || sessionIsNearEOF {
						session.Offset = finalOffset
						if (!isNearEOF || sessionIsNearEOF) && finalOffset > session.MaxOffset {
							session.MaxOffset = finalOffset
						}
					}
				}
				if len(session.Conns) == 0 && isSessionCompleted(session.Offset, session.TotalSize, tailMeta) {
					if !session.PendingProbe {
						if session.IdleSince.IsZero() {
							completedEvent = &sessionTelemetryRef{ua: session.UserAgent, username: session.Username}
						}
						playbackEnd = &playbackEndEvent{
							key:           session.Key,
							url:           session.URL,
							tier:          session.CacheSource,
							size:          session.TotalSize,
							servedBytes:   session.BytesServed,
							completionPct: 100,
							isHit:         session.InCache,
							hasReuseGap:   session.HasReuseGap,
							reuseGapSecs:  session.ReuseGapSecs,
						}
					}
					delete(r.Sessions, sessID)
					purgedCompleted = true
				} else {
					session.LastActive = now
					if session.ActiveConns == 0 && !session.PendingProbe && session.MaxOffset > 0 && session.IdleSince.IsZero() {
						session.IdleSince = now
						holdEvent = &sessionTelemetryRef{ua: session.UserAgent, username: session.Username}
					}
				}
				break
			}
		}
	}
	r.Lock.Unlock()

	if completedEvent != nil {
		getGraceTelemetry().RecordSessionCompletedImmediately(completedEvent.ua, completedEvent.username)
	}
	if holdEvent != nil {
		getGraceTelemetry().RecordSessionHoldStarted(holdEvent.ua, holdEvent.username)
	}
	if playbackEnd != nil {
		recordPlaybackEndEvent(playbackEnd)
	}
	if purgedCompleted && GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

func (r *CacheRegistry) UpdateConnectionOffset(connID string, offset int64) {
	r.Lock.RLock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			atomic.StoreInt64(&conn.Offset, offset)
		}
	}
	r.Lock.RUnlock()
}

func (r *CacheRegistry) AddConnectionBytesServed(connID string, delta int64) {
	if r == nil || connID == "" || delta <= 0 {
		return
	}
	r.Lock.RLock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok && conn != nil {
			atomic.AddInt64(&conn.BytesServed, delta)
		}
	}
	r.Lock.RUnlock()
}

func (r *CacheRegistry) SetConnectionInCache(connID string, inCache bool) {
	var fs *FileCacheState
	r.Lock.RLock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok && conn.InCache == inCache {
			r.Lock.RUnlock()
			return
		} else if ok && inCache && conn.CacheSource == "" {
			fs = r.Files[conn.Key]
		}
	}
	r.Lock.RUnlock()

	resolvedSource := ""
	if inCache {
		if fs != nil {
			resolvedSource = string(fs.GetTargetTier())
		} else if GlobalStorage != nil && GlobalStorage.Type() != "" && GlobalStorage.Type() != "hybrid" {
			resolvedSource = GlobalStorage.Type()
		} else {
			resolvedSource = string(TierDisk)
		}
	}

	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			conn.InCache = inCache
			if inCache && conn.CacheSource == "" {
				conn.CacheSource = resolvedSource
			}
			if r.Sessions != nil {
				for _, session := range r.Sessions {
					if _, exists := session.Conns[connID]; exists {
						if !conn.PendingProbe && !isTailProbeConn(conn, session, atomic.LoadInt64(&conn.Offset)) {
							if !inCache {
								session.InCache = false
							}
							if conn.CacheSource != "" {
								session.CacheSource = conn.CacheSource
							}
							session.LastActive = time.Now()
						}
						break
					}
				}
			}
		}
	}
}

func (r *CacheRegistry) UpdateConnectionStarvation(connID string, starvingOffset int64) {
	now := time.Now()
	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			conn.StarvingOffset = starvingOffset
			if starvingOffset >= 0 {
				if conn.StarvingSince.IsZero() {
					conn.StarvingSince = now
				}
			} else {
				conn.StarvingSince = time.Time{}
			}
			if r.Sessions != nil {
				for _, session := range r.Sessions {
					if _, exists := session.Conns[connID]; exists {
						if !conn.PendingProbe && !isTailProbeConn(conn, session, atomic.LoadInt64(&conn.Offset)) {
							session.StarvingOffset = starvingOffset
							session.StarvingSince = conn.StarvingSince
							session.LastActive = now
						}
						break
					}
				}
			}
		}
	}
}

func (r *CacheRegistry) UpdateConnectionReadSource(connID, source string) {
	if r == nil || connID == "" || source == "" {
		return
	}
	r.Lock.RLock()
	if r.Connections == nil {
		r.Lock.RUnlock()
		return
	}
	conn, ok := r.Connections[connID]
	if !ok || conn.ReadSource == source {
		r.Lock.RUnlock()
		return
	}
	r.Lock.RUnlock()

	r.Lock.Lock()
	defer r.Lock.Unlock()
	if r.Connections != nil {
		if conn, ok := r.Connections[connID]; ok {
			conn.ReadSource = source
			if r.Sessions != nil {
				for _, session := range r.Sessions {
					if _, exists := session.Conns[connID]; exists {
						if !conn.PendingProbe && !isTailProbeConn(conn, session, atomic.LoadInt64(&conn.Offset)) {
							session.ReadSource = source
							session.LastActive = time.Now()
						}
						break
					}
				}
			}
		}
	}
}

func (r *CacheRegistry) MarkConnectionsAsInCache(key string) {
	r.Lock.Lock()
	defer r.Lock.Unlock()
	// Do not mutate InCache for active connections/sessions so ongoing CDN playback sessions retain their [ CDN ] origin badge!
}

func (r *CacheRegistry) GetActiveSessions() []ClientSession {
	r.Lock.Lock()

	now := time.Now()
	sessionIdleTTL := effectiveSessionIdleTTL()
	var expired []expiredSessionRecord

	if r.Sessions != nil {
		for _, session := range r.Sessions {
			if len(session.Conns) > 1 {
				var oldestID string
				var oldestTime time.Time
				for id, info := range session.Conns {
					if oldestTime.IsZero() || info.Opened.Before(oldestTime) {
						oldestTime = info.Opened
						oldestID = id
					}
				}

				for id, info := range session.Conns {
					if id == oldestID {
						continue
					}
					if now.Sub(info.Opened) > 2*time.Second {
						if cc, ok := r.Connections[id]; ok {
							ccOffset := atomic.LoadInt64(&cc.Offset)
							isProbe := isTailProbeConn(cc, nil, ccOffset)
							isPending := cc.PendingProbe || isProbe
							var initialMaxOffset int64
							if !isProbe {
								initialMaxOffset = ccOffset
							}
							activeConns := 0
							if !isPending {
								activeConns = 1
							}
							if info != nil {
								info.HasPendingIdleGap = false
							}

							newSession := &ClientSession{
								ID:             cc.ID,
								Key:            cc.Key,
								URL:            cc.URL,
								RemoteAddr:     cc.RemoteAddr,
								UserAgent:      cc.UserAgent,
								Username:       cc.Username,
								Offset:         ccOffset,
								MaxOffset:      initialMaxOffset,
								TotalSize:      cc.TotalSize,
								StartTime:      cc.StartTime,
								LastActive:     now,
								InCache:        cc.InCache,
								CacheSource:    cc.CacheSource,
								ReadSource:     cc.ReadSource,
								StarvingOffset: cc.StarvingOffset,
								StarvingSince:  cc.StarvingSince,
								ActiveConns:    activeConns,
								PendingProbe:   isPending,
								TailMetaOffset: cc.TailMetaOffset,
								Conns: map[string]*SessionConnInfo{
									id: info,
								},
							}
							r.Sessions[id] = newSession
							delete(session.Conns, id)
						}
					}
				}
			}
		}

		// Calculate non-probe active connections count and set session offset/active conns
		for _, session := range r.Sessions {
			nonProbeCount, oldestNonProbeOffset := r.recomputeSessionActiveConnsLocked(session)
			if oldestNonProbeOffset != -1 {
				session.Offset = oldestNonProbeOffset
				if oldestNonProbeOffset > session.MaxOffset {
					session.MaxOffset = oldestNonProbeOffset
				}
			}
			if nonProbeCount > 0 && session.PendingProbe {
				session.PendingProbe = false
			}
		}

		expired = r.sweepExpiredSessionsLocked(now)
	}

	var list []ClientSession
	if r.Sessions != nil {
		for _, session := range r.Sessions {
			if !session.PendingProbe && (session.ActiveConns > 0 || (!isSessionCompleted(session.Offset, session.TotalSize, session.TailMetaOffset) && now.Sub(session.LastActive) < sessionIdleTTL && session.MaxOffset > 0)) {
				sessCopy := *session
				fileStalled := false
				if r.Files != nil {
					if fs := r.Files[sessCopy.Key]; fs != nil {
						fileStalled = fs.upstreamStalled.Load()
					}
				}
				if !isDisplayStarving(sessCopy.StarvingOffset, sessCopy.StarvingSince, fileStalled, now) {
					sessCopy.StarvingOffset = -1
				}
				list = append(list, sessCopy)
			}
		}
	}
	r.Lock.Unlock()

	recordExpiredSessionTelemetry(expired)
	return list
}

func (r *CacheRegistry) scanCacheDirLocked(cacheDir string) int64 {
	if cacheDir == "" {
		return 0
	}
	_ = os.MkdirAll(cacheDir, 0755)
	var totalSize int64
	_ = filepath.WalkDir(cacheDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() {
			base := filepath.Base(path)
			if base == "s3_index.json" || base == "cache_index.json" {
				return nil
			}
			if strings.Contains(base, ".json.tmp.") {
				_ = os.Remove(path)
				return nil
			}
			ext := filepath.Ext(path)
			if ext == ".staging" || ext == ".part" {
				_ = os.Remove(path)
				return nil
			}
			if ext == ".json" {
				// Check if the corresponding media file exists
				mediaPath := strings.TrimSuffix(path, ".json")
				if _, err := os.Stat(mediaPath); os.IsNotExist(err) {
					_ = os.Remove(path)
				}
			} else {
				info, err := d.Info()
				if err == nil {
					totalSize += info.Size()
				}
			}
		}
		return nil
	})
	return totalSize
}

// ScanCacheDirOnRecovery runs the deferred CACHE_DIR scan and cleanup after the NAS circuit closes.
func (r *CacheRegistry) ScanCacheDirOnRecovery() {
	if r == nil {
		return
	}
	cfg := r.cfg
	if cfg == nil {
		cfg = GlobalConfig
	}
	if cfg == nil || !cfg.UsesCacheDir() || !IsNASHealthy() {
		return
	}
	r.Lock.Lock()
	totalSize := r.scanCacheDirLocked(cfg.GetCacheDir())
	atomic.StoreInt64(&r.TotalCacheSize, totalSize)
	r.Lock.Unlock()
	log.Printf("[Registry] Deferred CACHE_DIR scan complete after NAS recovery. Cache Size: %.2f GB",
		float64(totalSize)/(1024*1024*1024))
}

// LoadExistingCache runs once at startup to calculate initial cache size
// and delete any dangling scratch/staging files from previous runs.
func (r *CacheRegistry) LoadExistingCache() {
	r.Lock.Lock()
	defer r.Lock.Unlock()

	cfg := r.cfg
	if cfg == nil {
		cfg = GlobalConfig
	}
	usesCacheDir := cfg == nil || cfg.UsesCacheDir()
	cacheDir := ""
	tmpDir := ""
	stateDir := ""
	if cfg != nil {
		cacheDir = cfg.GetCacheDir()
		tmpDir = cfg.GetTmpDir()
		stateDir = cfg.GetStateDir()
	}

	if tmpDir != "" {
		_ = os.MkdirAll(tmpDir, 0755)
	}
	if stateDir != "" {
		_ = os.MkdirAll(stateDir, 0755)
	}

	var totalSize int64

	// 1. Scan completed cache files and clean up orphaned metadata/staging files (only when CACHE_DIR is enabled & healthy)
	if usesCacheDir && cacheDir != "" {
		if IsNASHealthy() {
			totalSize = r.scanCacheDirLocked(cacheDir)
			r.deferredCacheDirScan.Store(false)
		} else {
			r.deferredCacheDirScan.Store(true)
			log.Printf("[Registry] Skipping CACHE_DIR scan at startup because NAS circuit breaker is open; deferring scan until recovery")
		}
	}

	// 2. Clean up temporary directory on boot, preserving subdirectories such as STATE_DIR (e.g. TMP_DIR/state).
	if tmpDir != "" {
		files, err := os.ReadDir(tmpDir)
		if err == nil {
			for _, f := range files {
				if f.IsDir() {
					continue
				}
				_ = os.Remove(filepath.Join(tmpDir, f.Name()))
			}
		}
	}

	atomic.StoreInt64(&r.TotalCacheSize, totalSize)
	log.Printf("[Registry] Scan complete. Initial Cache Size: %.2f GB (UsesCacheDir=%v)",
		float64(totalSize)/(1024*1024*1024), usesCacheDir)
}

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
}

type l1DiskSnapshot struct {
	PinnedL1Bytes          int64
	InactiveEvictableBytes int64
	UnwrittenActiveL1Bytes int64
	InactiveBackedBytes    int64
	BackedCandidates       []backedL1Candidate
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
			if idx != nil {
				if idxEntry, ok := idx.Get(name); ok && (idxEntry.Tier == IndexTierBoth || idxEntry.Tier == IndexTierS3) {
					var lastAccessed time.Time
					if idxEntry.LastAccessed > 0 {
						lastAccessed = time.Unix(idxEntry.LastAccessed, 0)
					}
					fullPath := filepath.Join(cacheDir, name)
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
					snap.InactiveBackedBytes += sz
					snap.BackedCandidates = append(snap.BackedCandidates, backedL1Candidate{
						Name:         name,
						Path:         fullPath,
						Size:         sz,
						LastAccessed: lastAccessed,
					})
				}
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
	if r == nil {
		return (*CacheRegistry)(nil).CanAdmitToHybridL1(totalSize)
	}

	idx := getGlobalCacheIndex()
	admit, shouldNudge, flushedNeeded, reason := r.tryAdmitHybridL1Locked(totalSize, idx)
	if flushedNeeded && idx != nil {
		_ = idx.Flush()
	}
	if !admit && shouldNudge {
		if demoter := getGlobalHybridDemoter(); demoter != nil && (demoter.registry == nil || demoter.registry == r) {
			log.Printf("[Admission] Nudging HybridDemoter for %.2f MB L1 headroom (%s)", float64(totalSize)/(1024*1024), reason)
			demoter.RequestHeadroom(totalSize)
		}
	}
	return admit, reason
}

func (r *CacheRegistry) tryAdmitHybridL1Locked(totalSize int64, idx *CacheIndex) (admit bool, shouldNudge bool, flushIndex bool, reason string) {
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

	// Instant synchronous reclaim of inactive local copies already safely backed on S3.
	var reclaimed int64
	reclaimedCount := 0
	if idx != nil && IsS3Healthy() && snap.InactiveBackedBytes >= bytesNeeded && len(snap.BackedCandidates) > 0 {
		if len(snap.BackedCandidates) > 1 {
			evCands := make([]EvictionCandidate, 0, len(snap.BackedCandidates))
			byName := make(map[string]backedL1Candidate, len(snap.BackedCandidates))
			for _, bc := range snap.BackedCandidates {
				byName[bc.Name] = bc
				var ec EvictionCandidate
				if ent, ok := idx.Get(bc.Name); ok && ent != nil {
					ec = NewEvictionCandidateFromIndex(*ent, true)
				} else {
					ec = EvictionCandidate{Key: bc.Name, Size: bc.Size, Tier: IndexTierBoth, AlreadyOnS3: true}
				}
				ec.LastAccessed = bc.LastAccessed.Unix()
				ec.LastAccessedNano = bc.LastAccessed.UnixNano()
				evCands = append(evCands, ec)
			}
			nowUTC := time.Now().UTC()
			EnrichCandidatesWithScoringContext(evCands, idx.SnapshotScoringContext(), DefaultL1ScoringWeights().TrailingAheadWindowHours, nowUTC)
			ranked := RankCandidates(EvictCtxL1Reclaim, evCands, activeEvictionPolicy(GlobalConfig), nil, nowUTC)
			reordered := make([]backedL1Candidate, 0, len(ranked))
			for _, sc := range ranked {
				if orig, ok := byName[sc.Key]; ok {
					reordered = append(reordered, orig)
				}
			}
			if len(reordered) == len(snap.BackedCandidates) {
				snap.BackedCandidates = reordered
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
