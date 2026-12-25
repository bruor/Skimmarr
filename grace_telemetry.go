package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	graceTelemetrySchemaVersion = 1
	graceTelemetryFlushInterval = 60 * time.Second
	maxGapRecentSamples         = 256
	maxTelemetryGroups          = 64
	expiredSessionRetentionTTL  = 15 * time.Minute
	maxExpiredSessionLRU        = 256
)

var graceGapBucketLabels = [10]string{
	"<=5s",
	"5-15s",
	"15-30s",
	"30-45s",
	"45-60s",
	"60-90s",
	"90-120s",
	"120-180s",
	"180-300s",
	">300s",
}

func graceGapBucketIndex(sec float64) int {
	switch {
	case sec <= 5.0:
		return 0
	case sec <= 15.0:
		return 1
	case sec <= 30.0:
		return 2
	case sec <= 45.0:
		return 3
	case sec <= 60.0:
		return 4
	case sec <= 90.0:
		return 5
	case sec <= 120.0:
		return 6
	case sec <= 180.0:
		return 7
	case sec <= 300.0:
		return 8
	default:
		return 9
	}
}

func roundTelemetryFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return math.Round(v*1000) / 1000
}

func nearestRankPercentile(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return roundTelemetryFloat(sorted[idx])
}

type gapHistogram struct {
	Count     int64     `json:"count"`
	SumSec    float64   `json:"sum_sec"`
	MaxSec    float64   `json:"max_sec"`
	Buckets   [10]int64 `json:"buckets"`
	Recent    []float64 `json:"recent,omitempty"`
	RecentIdx int       `json:"recent_idx,omitempty"`
}

// GapStatsSnapshot is the JSON-serializable summary of a gap histogram.
type GapStatsSnapshot struct {
	Count   int64            `json:"count"`
	AvgSec  float64          `json:"avg_sec"`
	P50Sec  float64          `json:"p50_sec"`
	P90Sec  float64          `json:"p90_sec"`
	P95Sec  float64          `json:"p95_sec"`
	P99Sec  float64          `json:"p99_sec"`
	MaxSec  float64          `json:"max_sec"`
	Buckets map[string]int64 `json:"buckets"`
}

func (h *gapHistogram) add(d time.Duration) {
	sec := d.Seconds()
	if sec < 0 {
		sec = 0
	}
	h.Count++
	h.SumSec += sec
	if sec > h.MaxSec {
		h.MaxSec = sec
	}
	h.Buckets[graceGapBucketIndex(sec)]++
	if len(h.Recent) < maxGapRecentSamples {
		h.Recent = append(h.Recent, sec)
	} else {
		idx := h.RecentIdx % maxGapRecentSamples
		h.Recent[idx] = sec
		h.RecentIdx = (idx + 1) % maxGapRecentSamples
	}
}

func (h *gapHistogram) clone() gapHistogram {
	out := *h
	if len(h.Recent) > 0 {
		out.Recent = make([]float64, len(h.Recent))
		copy(out.Recent, h.Recent)
	}
	return out
}

func (h *gapHistogram) normalize() {
	if h.Count < 0 {
		h.Count = 0
	}
	if h.SumSec < 0 {
		h.SumSec = 0
	}
	if h.MaxSec < 0 {
		h.MaxSec = 0
	}
	if len(h.Recent) > maxGapRecentSamples {
		trimmed := make([]float64, maxGapRecentSamples)
		copy(trimmed, h.Recent[len(h.Recent)-maxGapRecentSamples:])
		h.Recent = trimmed
		h.RecentIdx = 0
	}
	if h.RecentIdx < 0 || h.RecentIdx >= maxGapRecentSamples {
		h.RecentIdx = 0
	}
}

func (h *gapHistogram) snapshot() GapStatsSnapshot {
	buckets := make(map[string]int64, len(graceGapBucketLabels))
	for i, lbl := range graceGapBucketLabels {
		buckets[lbl] = h.Buckets[i]
	}
	var avgSec float64
	if h.Count > 0 {
		avgSec = roundTelemetryFloat(h.SumSec / float64(h.Count))
	}
	var p50, p90, p95, p99 float64
	if len(h.Recent) > 0 {
		sorted := make([]float64, len(h.Recent))
		copy(sorted, h.Recent)
		sort.Float64s(sorted)
		p50 = nearestRankPercentile(sorted, 0.50)
		p90 = nearestRankPercentile(sorted, 0.90)
		p95 = nearestRankPercentile(sorted, 0.95)
		p99 = nearestRankPercentile(sorted, 0.99)
	}
	return GapStatsSnapshot{
		Count:   h.Count,
		AvgSec:  avgSec,
		P50Sec:  p50,
		P90Sec:  p90,
		P95Sec:  p95,
		P99Sec:  p99,
		MaxSec:  roundTelemetryFloat(h.MaxSec),
		Buckets: buckets,
	}
}

type sessionGraceStats struct {
	HoldsStarted             int64        `json:"holds_started"`
	Reconnected              int64        `json:"reconnected"`
	ExpiredUnused            int64        `json:"expired_unused"`
	CompletedImmediately     int64        `json:"completed_immediately"`
	LateReconnectAfterExpiry int64        `json:"late_reconnect_after_expiry"`
	ReconnectGap             gapHistogram `json:"reconnect_gap"`
	LateReconnectGap         gapHistogram `json:"late_reconnect_gap"`
}

func (s *sessionGraceStats) clone() *sessionGraceStats {
	return &sessionGraceStats{
		HoldsStarted:             s.HoldsStarted,
		Reconnected:              s.Reconnected,
		ExpiredUnused:            s.ExpiredUnused,
		CompletedImmediately:     s.CompletedImmediately,
		LateReconnectAfterExpiry: s.LateReconnectAfterExpiry,
		ReconnectGap:             s.ReconnectGap.clone(),
		LateReconnectGap:         s.LateReconnectGap.clone(),
	}
}

func (s *sessionGraceStats) normalize() {
	s.ReconnectGap.normalize()
	s.LateReconnectGap.normalize()
}

// SessionGraceStatsSnapshot represents client session grace metrics in JSON.
type SessionGraceStatsSnapshot struct {
	HoldsStarted             int64            `json:"holds_started"`
	Reconnected              int64            `json:"reconnected"`
	ExpiredUnused            int64            `json:"expired_unused"`
	CompletedImmediately     int64            `json:"completed_immediately"`
	LateReconnectAfterExpiry int64            `json:"late_reconnect_after_expiry"`
	ReconnectGap             GapStatsSnapshot `json:"reconnect_gap"`
	LateReconnectGap         GapStatsSnapshot `json:"late_reconnect_gap"`
}

func (s *sessionGraceStats) snapshot() SessionGraceStatsSnapshot {
	return SessionGraceStatsSnapshot{
		HoldsStarted:             s.HoldsStarted,
		Reconnected:              s.Reconnected,
		ExpiredUnused:            s.ExpiredUnused,
		CompletedImmediately:     s.CompletedImmediately,
		LateReconnectAfterExpiry: s.LateReconnectAfterExpiry,
		ReconnectGap:             s.ReconnectGap.snapshot(),
		LateReconnectGap:         s.LateReconnectGap.snapshot(),
	}
}

type s3BufferGraceStats struct {
	HoldsStarted     int64        `json:"holds_started"`
	Reattached       int64        `json:"reattached"`
	ReattachedRAMHit int64        `json:"reattached_ram_hit"`
	ExpiredUnused    int64        `json:"expired_unused"`
	EvictedCap       int64        `json:"evicted_cap"`
	ReattachGap      gapHistogram `json:"reattach_gap"`
}

func (s *s3BufferGraceStats) clone() *s3BufferGraceStats {
	return &s3BufferGraceStats{
		HoldsStarted:     s.HoldsStarted,
		Reattached:       s.Reattached,
		ReattachedRAMHit: s.ReattachedRAMHit,
		ExpiredUnused:    s.ExpiredUnused,
		EvictedCap:       s.EvictedCap,
		ReattachGap:      s.ReattachGap.clone(),
	}
}

func (s *s3BufferGraceStats) normalize() {
	s.ReattachGap.normalize()
}

// S3BufferGraceStatsSnapshot represents S3 sliding buffer grace metrics in JSON.
type S3BufferGraceStatsSnapshot struct {
	HoldsStarted     int64            `json:"holds_started"`
	Reattached       int64            `json:"reattached"`
	ReattachedRAMHit int64            `json:"reattached_ram_hit"`
	ExpiredUnused    int64            `json:"expired_unused"`
	EvictedCap       int64            `json:"evicted_cap"`
	ReattachGap      GapStatsSnapshot `json:"reattach_gap"`
}

func (s *s3BufferGraceStats) snapshot() S3BufferGraceStatsSnapshot {
	return S3BufferGraceStatsSnapshot{
		HoldsStarted:     s.HoldsStarted,
		Reattached:       s.Reattached,
		ReattachedRAMHit: s.ReattachedRAMHit,
		ExpiredUnused:    s.ExpiredUnused,
		EvictedCap:       s.EvictedCap,
		ReattachGap:      s.ReattachGap.snapshot(),
	}
}

type liveHydrationGraceStats struct {
	HoldsStarted        int64        `json:"holds_started"`
	CappedTo3s          int64        `json:"capped_to_3s"`
	Reconnected         int64        `json:"reconnected"`
	ExpiredDownshifted  int64        `json:"expired_downshifted"`
	PreemptedCapacity   int64        `json:"preempted_capacity"`
	CompletedDuringHold int64        `json:"completed_during_hold"`
	ReconnectGap        gapHistogram `json:"reconnect_gap"`
}

func (s *liveHydrationGraceStats) clone() liveHydrationGraceStats {
	return liveHydrationGraceStats{
		HoldsStarted:        s.HoldsStarted,
		CappedTo3s:          s.CappedTo3s,
		Reconnected:         s.Reconnected,
		ExpiredDownshifted:  s.ExpiredDownshifted,
		PreemptedCapacity:   s.PreemptedCapacity,
		CompletedDuringHold: s.CompletedDuringHold,
		ReconnectGap:        s.ReconnectGap.clone(),
	}
}

func (s *liveHydrationGraceStats) normalize() {
	s.ReconnectGap.normalize()
}

// LiveHydrationGraceStatsSnapshot represents Cache-MISS P3 hold metrics in JSON.
type LiveHydrationGraceStatsSnapshot struct {
	HoldsStarted        int64            `json:"holds_started"`
	CappedTo3s          int64            `json:"capped_to_3s"`
	Reconnected         int64            `json:"reconnected"`
	ExpiredDownshifted  int64            `json:"expired_downshifted"`
	PreemptedCapacity   int64            `json:"preempted_capacity"`
	CompletedDuringHold int64            `json:"completed_during_hold"`
	ReconnectGap        GapStatsSnapshot `json:"reconnect_gap"`
}

func (s *liveHydrationGraceStats) snapshot() LiveHydrationGraceStatsSnapshot {
	return LiveHydrationGraceStatsSnapshot{
		HoldsStarted:        s.HoldsStarted,
		CappedTo3s:          s.CappedTo3s,
		Reconnected:         s.Reconnected,
		ExpiredDownshifted:  s.ExpiredDownshifted,
		PreemptedCapacity:   s.PreemptedCapacity,
		CompletedDuringHold: s.CompletedDuringHold,
		ReconnectGap:        s.ReconnectGap.snapshot(),
	}
}

// S3ReadBufferLiveStats summarizes live S3 sliding read buffer head counts and bytes.
type S3ReadBufferLiveStats struct {
	ActiveHeads        int   `json:"active_heads"`
	IdleGraceHeads     int   `json:"idle_grace_heads"`
	TotalBufferedBytes int64 `json:"total_buffered_bytes"`
	IdleGraceBytes     int64 `json:"idle_grace_bytes"`
}

type SessionsTelemetrySnapshot struct {
	Overall    SessionGraceStatsSnapshot            `json:"overall"`
	ByUAFamily map[string]SessionGraceStatsSnapshot `json:"by_ua_family"`
	ByClient   map[string]SessionGraceStatsSnapshot `json:"by_client"`
}

type S3BuffersTelemetrySnapshot struct {
	ActiveHeads        int                                   `json:"active_heads"`
	IdleGraceHeads     int                                   `json:"idle_grace_heads"`
	TotalBufferedBytes int64                                 `json:"total_buffered_bytes"`
	IdleGraceBytes     int64                                 `json:"idle_grace_bytes"`
	Overall            S3BufferGraceStatsSnapshot            `json:"overall"`
	ByUAFamily         map[string]S3BufferGraceStatsSnapshot `json:"by_ua_family"`
}

type GraceTelemetrySnapshot struct {
	TrackingSince                 time.Time                       `json:"tracking_since"`
	ProcessStartedAt              time.Time                       `json:"process_started_at"`
	ProcessUptimeSec              int64                           `json:"process_uptime_seconds"`
	ConfiguredLiveSessionGraceSec int64                           `json:"configured_live_session_grace_sec"`
	EffectiveSessionIdleTTLSec    int64                           `json:"effective_session_idle_ttl_sec"`
	PersistedPath                 string                          `json:"persisted_path,omitempty"`
	Sessions                      SessionsTelemetrySnapshot       `json:"sessions"`
	S3ReadBuffers                 S3BuffersTelemetrySnapshot      `json:"s3_read_buffers"`
	LiveHydrations                LiveHydrationGraceStatsSnapshot `json:"live_hydrations"`
}

type graceTelemetryDiskState struct {
	SchemaVersion  int                             `json:"schema_version"`
	TrackingSince  time.Time                       `json:"tracking_since"`
	Sessions       graceTelemetrySessionsDiskState `json:"sessions"`
	S3ReadBuffers  graceTelemetryS3DiskState       `json:"s3_read_buffers"`
	LiveHydrations liveHydrationGraceStats         `json:"live_hydrations"`
}

type graceTelemetrySessionsDiskState struct {
	Overall    sessionGraceStats             `json:"overall"`
	ByUAFamily map[string]*sessionGraceStats `json:"by_ua_family"`
	ByClient   map[string]*sessionGraceStats `json:"by_client"`
}

type graceTelemetryS3DiskState struct {
	Overall    s3BufferGraceStats             `json:"overall"`
	ByUAFamily map[string]*s3BufferGraceStats `json:"by_ua_family"`
}

type expiredSessionKey struct {
	Key      string
	ClientIP string
	UAFamily string
	Username string
}

type expiredSessionEntry struct {
	IdleSince time.Time
	ExpiredAt time.Time
}

type expiredGraceLRU struct {
	entries map[expiredSessionKey]expiredSessionEntry
	order   []expiredSessionKey
}

func newExpiredGraceLRU() *expiredGraceLRU {
	return &expiredGraceLRU{
		entries: make(map[expiredSessionKey]expiredSessionEntry),
	}
}

func (l *expiredGraceLRU) pruneLocked(now time.Time) {
	if l == nil || len(l.order) == 0 {
		return
	}
	kept := l.order[:0]
	for _, k := range l.order {
		entry, ok := l.entries[k]
		if !ok {
			continue
		}
		if now.Sub(entry.ExpiredAt) > expiredSessionRetentionTTL {
			delete(l.entries, k)
			continue
		}
		kept = append(kept, k)
	}
	l.order = kept
}

func (l *expiredGraceLRU) removeFromOrderLocked(target expiredSessionKey) {
	for i, k := range l.order {
		if k == target {
			l.order = append(l.order[:i], l.order[i+1:]...)
			break
		}
	}
}

func (l *expiredGraceLRU) put(k expiredSessionKey, idleSince, expiredAt time.Time) {
	if l == nil {
		return
	}
	l.pruneLocked(expiredAt)
	if _, exists := l.entries[k]; exists {
		l.removeFromOrderLocked(k)
	}
	l.entries[k] = expiredSessionEntry{
		IdleSince: idleSince,
		ExpiredAt: expiredAt,
	}
	l.order = append(l.order, k)
	for len(l.order) > maxExpiredSessionLRU {
		oldest := l.order[0]
		l.order = l.order[1:]
		delete(l.entries, oldest)
	}
}

func (l *expiredGraceLRU) popMatch(k expiredSessionKey, now time.Time) (expiredSessionEntry, bool) {
	if l == nil {
		return expiredSessionEntry{}, false
	}
	l.pruneLocked(now)
	entry, ok := l.entries[k]
	if !ok {
		return expiredSessionEntry{}, false
	}
	delete(l.entries, k)
	l.removeFromOrderLocked(k)
	return entry, true
}

func (l *expiredGraceLRU) clear() {
	if l == nil {
		return
	}
	l.entries = make(map[expiredSessionKey]expiredSessionEntry)
	l.order = nil
}

// GraceTelemetry aggregates reconnect gaps and expiry metrics across client sessions,
// S3 sliding read buffers, and live Cache-MISS hydration holds.
// Lock ordering invariant: GraceTelemetry.mu is a strict leaf lock (never acquires
// GlobalRegistry.Lock, FileCacheState.Lock, or s3ReadBufferManager.mu).
type GraceTelemetry struct {
	flushMu sync.Mutex
	mu      sync.Mutex

	persistPath      string
	trackingSince    time.Time
	processStartedAt time.Time
	dirty            bool

	sessionOverall    sessionGraceStats
	sessionByUAFamily map[string]*sessionGraceStats
	sessionByClient   map[string]*sessionGraceStats
	expiredLRU        *expiredGraceLRU

	s3Overall    s3BufferGraceStats
	s3ByUAFamily map[string]*s3BufferGraceStats

	liveHydrations liveHydrationGraceStats

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	app      atomic.Pointer[App]
}

// BindApp wires this GraceTelemetry collector to an owning App runtime.
func (gt *GraceTelemetry) BindApp(app *App) {
	if gt == nil {
		return
	}
	gt.app.Store(app)
}

func (gt *GraceTelemetry) runtimeApp() *App {
	if gt == nil {
		return nil
	}
	return gt.app.Load()
}

var (
	globalGraceTelemetryMu sync.Mutex
	GlobalGraceTelemetry   *GraceTelemetry
)

// NewGraceTelemetryForConfig constructs a GraceTelemetry collector backed by
// <STATE_DIR>/grace_telemetry.json when configured in cfg, without mutating globals.
func NewGraceTelemetryForConfig(cfg *Config) *GraceTelemetry {
	stateDir := ""
	if cfg != nil {
		stateDir = strings.TrimSpace(cfg.GetStateDir())
		if stateDir == "" {
			if tmpDir := strings.TrimSpace(cfg.GetTmpDir()); tmpDir != "" {
				stateDir = filepath.Join(tmpDir, "state")
			}
		}
	}
	persistPath := ""
	if stateDir != "" {
		persistPath = filepath.Join(stateDir, "grace_telemetry.json")
	}
	return NewGraceTelemetry(persistPath)
}

// InitGraceTelemetry initializes the global GraceTelemetry collector, loading persisted
// metrics from <STATE_DIR>/grace_telemetry.json when a state directory is configured.
func InitGraceTelemetry() {
	globalGraceTelemetryMu.Lock()
	old := GlobalGraceTelemetry
	GlobalGraceTelemetry = nil
	globalGraceTelemetryMu.Unlock()

	if old != nil {
		old.Stop()
	}

	gt := NewGraceTelemetryForConfig(GlobalConfig)

	globalGraceTelemetryMu.Lock()
	GlobalGraceTelemetry = gt
	globalGraceTelemetryMu.Unlock()
}

func getGraceTelemetry() *GraceTelemetry {
	globalGraceTelemetryMu.Lock()
	defer globalGraceTelemetryMu.Unlock()
	if GlobalGraceTelemetry == nil {
		GlobalGraceTelemetry = NewGraceTelemetry("")
	}
	return GlobalGraceTelemetry
}

// NewGraceTelemetry constructs a GraceTelemetry collector optionally backed by persistPath.
func NewGraceTelemetry(persistPath string) *GraceTelemetry {
	now := time.Now().UTC()
	gt := &GraceTelemetry{
		persistPath:       strings.TrimSpace(persistPath),
		trackingSince:     now,
		processStartedAt:  now,
		sessionByUAFamily: make(map[string]*sessionGraceStats),
		sessionByClient:   make(map[string]*sessionGraceStats),
		expiredLRU:        newExpiredGraceLRU(),
		s3ByUAFamily:      make(map[string]*s3BufferGraceStats),
		stopCh:            make(chan struct{}),
	}

	if gt.persistPath != "" {
		gt.loadFromDisk()
		gt.wg.Add(1)
		go gt.flushLoop()
	}
	return gt
}

func (gt *GraceTelemetry) loadFromDisk() {
	raw, err := os.ReadFile(gt.persistPath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[GraceTelemetry] Warning: failed to read %s (%v); starting fresh", gt.persistPath, err)
		}
		return
	}
	var disk graceTelemetryDiskState
	if err := json.Unmarshal(raw, &disk); err != nil {
		log.Printf("[GraceTelemetry] Warning: corrupt JSON in %s (%v); starting fresh", gt.persistPath, err)
		return
	}
	if disk.SchemaVersion != graceTelemetrySchemaVersion {
		log.Printf("[GraceTelemetry] Warning: unsupported schema version %d in %s; starting fresh", disk.SchemaVersion, gt.persistPath)
		return
	}

	if !disk.TrackingSince.IsZero() {
		gt.trackingSince = disk.TrackingSince.UTC()
	}
	gt.sessionOverall = disk.Sessions.Overall
	gt.sessionOverall.normalize()

	for k, v := range disk.Sessions.ByUAFamily {
		if v == nil || k == "" {
			continue
		}
		v.normalize()
		dest := getOrCreateSessionGroup(gt.sessionByUAFamily, k)
		*dest = *v
	}
	for k, v := range disk.Sessions.ByClient {
		if v == nil || k == "" {
			continue
		}
		v.normalize()
		dest := getOrCreateSessionGroup(gt.sessionByClient, k)
		*dest = *v
	}

	gt.s3Overall = disk.S3ReadBuffers.Overall
	gt.s3Overall.normalize()
	for k, v := range disk.S3ReadBuffers.ByUAFamily {
		if v == nil || k == "" {
			continue
		}
		v.normalize()
		dest := getOrCreateS3Group(gt.s3ByUAFamily, k)
		*dest = *v
	}

	gt.liveHydrations = disk.LiveHydrations
	gt.liveHydrations.normalize()
}

func (gt *GraceTelemetry) flushLoop() {
	defer gt.wg.Done()
	ticker := time.NewTicker(graceTelemetryFlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-gt.stopCh:
			return
		case <-ticker.C:
			if err := gt.Flush(); err != nil {
				log.Printf("[GraceTelemetry] Warning: periodic flush failed: %v", err)
			}
		}
	}
}

func (gt *GraceTelemetry) buildDiskStateLocked() graceTelemetryDiskState {
	uaCopy := make(map[string]*sessionGraceStats, len(gt.sessionByUAFamily))
	for k, v := range gt.sessionByUAFamily {
		uaCopy[k] = v.clone()
	}
	clientCopy := make(map[string]*sessionGraceStats, len(gt.sessionByClient))
	for k, v := range gt.sessionByClient {
		clientCopy[k] = v.clone()
	}
	s3UACopy := make(map[string]*s3BufferGraceStats, len(gt.s3ByUAFamily))
	for k, v := range gt.s3ByUAFamily {
		s3UACopy[k] = v.clone()
	}
	return graceTelemetryDiskState{
		SchemaVersion: graceTelemetrySchemaVersion,
		TrackingSince: gt.trackingSince,
		Sessions: graceTelemetrySessionsDiskState{
			Overall:    *gt.sessionOverall.clone(),
			ByUAFamily: uaCopy,
			ByClient:   clientCopy,
		},
		S3ReadBuffers: graceTelemetryS3DiskState{
			Overall:    *gt.s3Overall.clone(),
			ByUAFamily: s3UACopy,
		},
		LiveHydrations: gt.liveHydrations.clone(),
	}
}

// Flush atomically writes telemetry state to disk if dirty.
func (gt *GraceTelemetry) Flush() error {
	if gt == nil {
		return nil
	}
	gt.flushMu.Lock()
	defer gt.flushMu.Unlock()

	gt.mu.Lock()
	if gt.persistPath == "" || !gt.dirty {
		gt.mu.Unlock()
		return nil
	}
	persistPath := gt.persistPath
	diskState := gt.buildDiskStateLocked()
	gt.dirty = false
	gt.mu.Unlock()

	data, err := json.MarshalIndent(diskState, "", "  ")
	if err != nil {
		gt.mu.Lock()
		gt.dirty = true
		gt.mu.Unlock()
		return err
	}
	if err := writeFileAtomic(persistPath, data); err != nil {
		gt.mu.Lock()
		gt.dirty = true
		gt.mu.Unlock()
		return err
	}
	return nil
}

// Stop terminates background flushing and writes any pending telemetry changes.
func (gt *GraceTelemetry) Stop() {
	if gt == nil {
		return
	}
	gt.stopOnce.Do(func() {
		if gt.stopCh != nil {
			close(gt.stopCh)
		}
	})
	gt.wg.Wait()
	if err := gt.Flush(); err != nil {
		log.Printf("[GraceTelemetry] Warning: final flush failed: %v", err)
	}
}

// Reset clears all counters, histograms, rolling rings, and recent expiry history,
// flushing the reset baseline immediately when persistence is enabled.
func (gt *GraceTelemetry) Reset() error {
	if gt == nil {
		return nil
	}
	now := time.Now().UTC()
	gt.mu.Lock()
	gt.trackingSince = now
	gt.sessionOverall = sessionGraceStats{}
	gt.sessionByUAFamily = make(map[string]*sessionGraceStats)
	gt.sessionByClient = make(map[string]*sessionGraceStats)
	if gt.expiredLRU != nil {
		gt.expiredLRU.clear()
	}
	gt.s3Overall = s3BufferGraceStats{}
	gt.s3ByUAFamily = make(map[string]*s3BufferGraceStats)
	gt.liveHydrations = liveHydrationGraceStats{}
	gt.dirty = gt.persistPath != ""
	gt.mu.Unlock()

	return gt.Flush()
}

func classifyUAFamily(ua string) string {
	trimmed := strings.TrimSpace(ua)
	if trimmed == "" {
		return "Unknown"
	}
	lower := strings.ToLower(trimmed)
	if lower == "unknown" || lower == "internal" {
		return "Unknown"
	}
	switch {
	case strings.Contains(lower, "roku"):
		return "Roku"
	case strings.Contains(lower, "lavf") || strings.Contains(lower, "ffmpeg"):
		return "Lavf/FFmpeg"
	case strings.Contains(lower, "exoplayer") || strings.Contains(lower, "androidx.media3") || strings.Contains(lower, "media3"):
		return "ExoPlayer"
	case strings.Contains(lower, "vlc"):
		return "VLC"
	case strings.Contains(lower, "mpv"):
		return "MPV"
	case strings.Contains(lower, "emby"):
		return "Emby"
	case strings.Contains(lower, "tivimate"):
		return "TiviMate"
	case strings.Contains(lower, "iptv-deck") || strings.Contains(lower, "iptvdeck"):
		return "IPTV-Deck"
	case strings.Contains(lower, "iptv"):
		return "IPTV-Deck"
	case strings.Contains(lower, "mozilla") || strings.Contains(lower, "chrome") || strings.Contains(lower, "safari") || strings.Contains(lower, "firefox") || strings.Contains(lower, "edge"):
		return "Browser"
	}

	token := trimmed
	if idx := strings.IndexAny(token, "/ \t"); idx >= 0 {
		token = token[:idx]
	}
	var b strings.Builder
	for _, r := range token {
		if r >= 0x20 && r <= 0x7e {
			b.WriteRune(r)
		}
		if b.Len() >= 32 {
			break
		}
	}
	clean := strings.TrimSpace(b.String())
	if clean == "" {
		return "Unknown"
	}
	return clean
}

func clientGroupKey(username, uaFamily string) string {
	u := strings.TrimSpace(username)
	if u == "" {
		u = "anonymous"
	}
	if uaFamily == "" {
		uaFamily = "Unknown"
	}
	return fmt.Sprintf("%s | %s", u, uaFamily)
}

func resolveGroupKey[T any](m map[string]*T, key string) string {
	if _, ok := m[key]; ok {
		return key
	}
	_, hasOther := m["other"]
	limit := maxTelemetryGroups
	if !hasOther {
		limit = maxTelemetryGroups - 1
	}
	if key != "other" && len(m) >= limit {
		return "other"
	}
	return key
}

func getOrCreateSessionGroup(m map[string]*sessionGraceStats, key string) *sessionGraceStats {
	resolved := resolveGroupKey(m, key)
	if g, ok := m[resolved]; ok {
		return g
	}
	g := &sessionGraceStats{}
	m[resolved] = g
	return g
}

func getOrCreateS3Group(m map[string]*s3BufferGraceStats, key string) *s3BufferGraceStats {
	resolved := resolveGroupKey(m, key)
	if g, ok := m[resolved]; ok {
		return g
	}
	g := &s3BufferGraceStats{}
	m[resolved] = g
	return g
}

func (gt *GraceTelemetry) sessionTargetsLocked(ua, username string) (string, *sessionGraceStats, *sessionGraceStats) {
	uaFamily := classifyUAFamily(ua)
	cKey := clientGroupKey(username, uaFamily)
	uaStats := getOrCreateSessionGroup(gt.sessionByUAFamily, uaFamily)
	clientStats := getOrCreateSessionGroup(gt.sessionByClient, cKey)
	return uaFamily, uaStats, clientStats
}

// RecordSessionHoldStarted records an active session dropping to 0 sockets into grace hold.
func (gt *GraceTelemetry) RecordSessionHoldStarted(ua, username string) {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	_, uaStats, clientStats := gt.sessionTargetsLocked(ua, username)
	gt.sessionOverall.HoldsStarted++
	uaStats.HoldsStarted++
	clientStats.HoldsStarted++
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordSessionReconnect records a returning client reattaching to an idle grace-held session.
func (gt *GraceTelemetry) RecordSessionReconnect(ua, username string, gap time.Duration) {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	_, uaStats, clientStats := gt.sessionTargetsLocked(ua, username)
	gt.sessionOverall.Reconnected++
	gt.sessionOverall.ReconnectGap.add(gap)
	uaStats.Reconnected++
	uaStats.ReconnectGap.add(gap)
	clientStats.Reconnected++
	clientStats.ReconnectGap.add(gap)
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordSessionCompletedImmediately records a session purged at EOF without waiting in grace.
func (gt *GraceTelemetry) RecordSessionCompletedImmediately(ua, username string) {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	_, uaStats, clientStats := gt.sessionTargetsLocked(ua, username)
	gt.sessionOverall.CompletedImmediately++
	uaStats.CompletedImmediately++
	clientStats.CompletedImmediately++
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordSessionExpired records an idle grace-held session aging out unused and caches
// its fingerprint for 15 minutes to catch subsequent late reconnects.
func (gt *GraceTelemetry) RecordSessionExpired(key, remoteAddr, ua, username string, idleSince time.Time) {
	if gt == nil {
		return
	}
	now := time.Now()
	gt.mu.Lock()
	uaFamily, uaStats, clientStats := gt.sessionTargetsLocked(ua, username)
	gt.sessionOverall.ExpiredUnused++
	uaStats.ExpiredUnused++
	clientStats.ExpiredUnused++
	if key != "" && !idleSince.IsZero() && gt.expiredLRU != nil {
		gt.expiredLRU.put(expiredSessionKey{
			Key:      key,
			ClientIP: getIPOnly(remoteAddr),
			UAFamily: uaFamily,
			Username: strings.ToLower(strings.TrimSpace(username)),
		}, idleSince, now)
	}
	gt.dirty = true
	gt.mu.Unlock()
}

// CheckAndRecordLateReconnect checks whether a fresh non-probe session matches a recently
// expired idle session (within 15 minutes) and records the missed-window reconnect gap.
func (gt *GraceTelemetry) CheckAndRecordLateReconnect(key, remoteAddr, ua, username string, openedAt time.Time) bool {
	if gt == nil || key == "" || gt.expiredLRU == nil {
		return false
	}
	if openedAt.IsZero() {
		openedAt = time.Now()
	}
	uaFamily := classifyUAFamily(ua)
	lookup := expiredSessionKey{
		Key:      key,
		ClientIP: getIPOnly(remoteAddr),
		UAFamily: uaFamily,
		Username: strings.ToLower(strings.TrimSpace(username)),
	}
	gt.mu.Lock()
	entry, ok := gt.expiredLRU.popMatch(lookup, time.Now())
	if !ok {
		gt.mu.Unlock()
		return false
	}
	gap := openedAt.Sub(entry.IdleSince)
	if gap < 0 {
		gap = 0
	}
	_, uaStats, clientStats := gt.sessionTargetsLocked(ua, username)
	gt.sessionOverall.LateReconnectAfterExpiry++
	gt.sessionOverall.LateReconnectGap.add(gap)
	uaStats.LateReconnectAfterExpiry++
	uaStats.LateReconnectGap.add(gap)
	clientStats.LateReconnectAfterExpiry++
	clientStats.LateReconnectGap.add(gap)
	gt.dirty = true
	gt.mu.Unlock()
	return true
}

// RecordS3HoldStarted records an S3 sliding read buffer head entering grace retention.
func (gt *GraceTelemetry) RecordS3HoldStarted(ua string) {
	if gt == nil {
		return
	}
	uaFamily := classifyUAFamily(ua)
	gt.mu.Lock()
	uaStats := getOrCreateS3Group(gt.s3ByUAFamily, uaFamily)
	gt.s3Overall.HoldsStarted++
	uaStats.HoldsStarted++
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordS3Reattach records a client reattaching to an idle grace-held S3 buffer head.
func (gt *GraceTelemetry) RecordS3Reattach(ua string, gap time.Duration, ramHit bool) {
	if gt == nil {
		return
	}
	uaFamily := classifyUAFamily(ua)
	gt.mu.Lock()
	uaStats := getOrCreateS3Group(gt.s3ByUAFamily, uaFamily)
	gt.s3Overall.Reattached++
	gt.s3Overall.ReattachGap.add(gap)
	uaStats.Reattached++
	uaStats.ReattachGap.add(gap)
	if ramHit {
		gt.s3Overall.ReattachedRAMHit++
		uaStats.ReattachedRAMHit++
	}
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordS3Expired records an idle S3 buffer head expiring after grace TTL.
func (gt *GraceTelemetry) RecordS3Expired(ua string) {
	if gt == nil {
		return
	}
	uaFamily := classifyUAFamily(ua)
	gt.mu.Lock()
	uaStats := getOrCreateS3Group(gt.s3ByUAFamily, uaFamily)
	gt.s3Overall.ExpiredUnused++
	uaStats.ExpiredUnused++
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordS3EvictedCap records an idle S3 buffer head evicted early by the global RAM cap.
func (gt *GraceTelemetry) RecordS3EvictedCap(ua string) {
	if gt == nil {
		return
	}
	uaFamily := classifyUAFamily(ua)
	gt.mu.Lock()
	uaStats := getOrCreateS3Group(gt.s3ByUAFamily, uaFamily)
	gt.s3Overall.EvictedCap++
	uaStats.EvictedCap++
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordLiveHydrationHoldStarted records an incomplete live download entering P3 grace hold.
func (gt *GraceTelemetry) RecordLiveHydrationHoldStarted(cappedTo3s bool) {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	gt.liveHydrations.HoldsStarted++
	if cappedTo3s {
		gt.liveHydrations.CappedTo3s++
	}
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordLiveHydrationReconnect records a client returning while a file was in P3 grace hold.
func (gt *GraceTelemetry) RecordLiveHydrationReconnect(gap time.Duration) {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	gt.liveHydrations.Reconnected++
	gt.liveHydrations.ReconnectGap.add(gap)
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordLiveHydrationExpired records a P3 live hydration hold expiring and downshifting.
func (gt *GraceTelemetry) RecordLiveHydrationExpired() {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	gt.liveHydrations.ExpiredDownshifted++
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordLiveHydrationPreempted records a P3 live hydration hold yielded by capacity/arbiter.
func (gt *GraceTelemetry) RecordLiveHydrationPreempted() {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	gt.liveHydrations.PreemptedCapacity++
	gt.dirty = true
	gt.mu.Unlock()
}

// RecordLiveHydrationCompletedDuringHold records an incomplete download finishing before its P3 grace expired.
func (gt *GraceTelemetry) RecordLiveHydrationCompletedDuringHold() {
	if gt == nil {
		return
	}
	gt.mu.Lock()
	gt.liveHydrations.CompletedDuringHold++
	gt.dirty = true
	gt.mu.Unlock()
}

// Snapshot returns a point-in-time GraceTelemetrySnapshot combining persisted counters
// with instantaneous live S3 buffer head metrics.
func (gt *GraceTelemetry) Snapshot(s3Live S3ReadBufferLiveStats) GraceTelemetrySnapshot {
	if gt == nil {
		return GraceTelemetrySnapshot{}
	}

	var configuredGrace time.Duration = 5 * time.Minute
	if cfg := gt.runtimeApp().runtimeConfig(); cfg != nil {
		configuredGrace = cfg.GetLiveSessionGrace()
	}
	effectiveTTL := 120 * time.Second
	if configuredGrace > 0 {
		effectiveTTL = configuredGrace
	}

	gt.mu.Lock()
	trackingSince := gt.trackingSince
	processStartedAt := gt.processStartedAt
	persistPath := gt.persistPath

	sessOverall := gt.sessionOverall.snapshot()
	sessByUA := make(map[string]SessionGraceStatsSnapshot, len(gt.sessionByUAFamily))
	for k, v := range gt.sessionByUAFamily {
		sessByUA[k] = v.snapshot()
	}
	sessByClient := make(map[string]SessionGraceStatsSnapshot, len(gt.sessionByClient))
	for k, v := range gt.sessionByClient {
		sessByClient[k] = v.snapshot()
	}

	s3Overall := gt.s3Overall.snapshot()
	s3ByUA := make(map[string]S3BufferGraceStatsSnapshot, len(gt.s3ByUAFamily))
	for k, v := range gt.s3ByUAFamily {
		s3ByUA[k] = v.snapshot()
	}

	liveHyd := gt.liveHydrations.snapshot()
	gt.mu.Unlock()

	uptimeSec := int64(time.Since(processStartedAt).Seconds())
	if uptimeSec < 0 {
		uptimeSec = 0
	}

	return GraceTelemetrySnapshot{
		TrackingSince:                 trackingSince,
		ProcessStartedAt:              processStartedAt,
		ProcessUptimeSec:              uptimeSec,
		ConfiguredLiveSessionGraceSec: int64(configuredGrace.Seconds()),
		EffectiveSessionIdleTTLSec:    int64(effectiveTTL.Seconds()),
		PersistedPath:                 persistPath,
		Sessions: SessionsTelemetrySnapshot{
			Overall:    sessOverall,
			ByUAFamily: sessByUA,
			ByClient:   sessByClient,
		},
		S3ReadBuffers: S3BuffersTelemetrySnapshot{
			ActiveHeads:        s3Live.ActiveHeads,
			IdleGraceHeads:     s3Live.IdleGraceHeads,
			TotalBufferedBytes: s3Live.TotalBufferedBytes,
			IdleGraceBytes:     s3Live.IdleGraceBytes,
			Overall:            s3Overall,
			ByUAFamily:         s3ByUA,
		},
		LiveHydrations: liveHyd,
	}
}

func (a *App) handleDebugGraceTelemetryReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	gt := a.GraceTelemetry
	if gt == nil && (a == nil || a.isGlobalView) {
		gt = getGraceTelemetry()
	}
	if gt != nil {
		if err := gt.Reset(); err != nil {
			http.Error(w, fmt.Sprintf("Failed to reset grace telemetry: %v", err), http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status":   "ok",
		"reset_at": time.Now().UTC().Format(time.RFC3339),
	})
}

func handleDebugGraceTelemetryReset(w http.ResponseWriter, r *http.Request) {
	globalAppView().handleDebugGraceTelemetryReset(w, r)
}
