package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	deadZoneTelemetrySchemaVersion = 2
	maxDeadZoneTelemetryHosts      = 32
)

var coarseHopBucketLabels = [9]string{
	"<=256KB",
	"256KB-1MB",
	"1-2MB",
	"2-4MB",
	"4-8MB",
	"8-16MB",
	"16-32MB",
	"32-64MB",
	">64MB_not_found",
}

func coarseHopBucketIndex(hopBytes int64, found bool) int {
	if !found || hopBytes > 64*1024*1024 {
		return 8
	}
	switch {
	case hopBytes <= 256*1024:
		return 0
	case hopBytes <= 1*1024*1024:
		return 1
	case hopBytes <= 2*1024*1024:
		return 2
	case hopBytes <= 4*1024*1024:
		return 3
	case hopBytes <= 8*1024*1024:
		return 4
	case hopBytes <= 16*1024*1024:
		return 5
	case hopBytes <= 32*1024*1024:
		return 6
	default:
		return 7
	}
}

var refinedSizeKBBucketLabels = [9]string{
	"<=256KB",
	"256-512KB",
	"512KB-1MB",
	"1-2MB",
	"2-4MB",
	"4-8MB",
	"8-16MB",
	"16-32MB",
	"32-64MB",
}

func refinedSizeKBBucketIndex(kb float64) int {
	switch {
	case kb <= 256.0:
		return 0
	case kb <= 512.0:
		return 1
	case kb <= 1024.0:
		return 2
	case kb <= 2048.0:
		return 3
	case kb <= 4096.0:
		return 4
	case kb <= 8192.0:
		return 5
	case kb <= 16384.0:
		return 6
	case kb <= 32768.0:
		return 7
	default:
		return 8
	}
}

type sizeKBHistogram struct {
	Count     int64     `json:"count"`
	SumKB     float64   `json:"sum_kb"`
	MaxKB     float64   `json:"max_kb"`
	Buckets   [9]int64  `json:"buckets"`
	Recent    []float64 `json:"recent,omitempty"`
	RecentIdx int       `json:"recent_idx,omitempty"`
}

// GapSizeKBSnapshot is the JSON-serializable summary of refined dead-zone sizes in KB.
type GapSizeKBSnapshot struct {
	Count   int64            `json:"count"`
	AvgKB   float64          `json:"avg_kb"`
	P50KB   float64          `json:"p50_kb"`
	P90KB   float64          `json:"p90_kb"`
	P95KB   float64          `json:"p95_kb"`
	P99KB   float64          `json:"p99_kb"`
	MaxKB   float64          `json:"max_kb"`
	Buckets map[string]int64 `json:"buckets"`
}

func (h *sizeKBHistogram) addBytes(bytes int64) {
	if bytes <= 0 {
		return
	}
	kb := float64(bytes) / 1024.0
	h.Count++
	h.SumKB += kb
	if kb > h.MaxKB {
		h.MaxKB = kb
	}
	h.Buckets[refinedSizeKBBucketIndex(kb)]++
	if len(h.Recent) < maxGapRecentSamples {
		h.Recent = append(h.Recent, kb)
	} else {
		idx := h.RecentIdx % maxGapRecentSamples
		h.Recent[idx] = kb
		h.RecentIdx = (idx + 1) % maxGapRecentSamples
	}
}

func (h *sizeKBHistogram) clone() sizeKBHistogram {
	out := *h
	if len(h.Recent) > 0 {
		out.Recent = make([]float64, len(h.Recent))
		copy(out.Recent, h.Recent)
	}
	return out
}

func (h *sizeKBHistogram) normalize() {
	if h.Count < 0 {
		h.Count = 0
	}
	if h.SumKB < 0 {
		h.SumKB = 0
	}
	if h.MaxKB < 0 {
		h.MaxKB = 0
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

func (h *sizeKBHistogram) snapshot() GapSizeKBSnapshot {
	buckets := make(map[string]int64, len(refinedSizeKBBucketLabels))
	for i, lbl := range refinedSizeKBBucketLabels {
		buckets[lbl] = h.Buckets[i]
	}
	var avgKB float64
	if h.Count > 0 {
		avgKB = roundTelemetryFloat(h.SumKB / float64(h.Count))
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
	return GapSizeKBSnapshot{
		Count:   h.Count,
		AvgKB:   avgKB,
		P50KB:   p50,
		P90KB:   p90,
		P95KB:   p95,
		P99KB:   p99,
		MaxKB:   roundTelemetryFloat(h.MaxKB),
		Buckets: buckets,
	}
}

type deadZoneStats struct {
	ProbesTotal                int64           `json:"probes_total"`
	ProbesFound                int64           `json:"probes_found"`
	ProbesNotFound             int64           `json:"probes_not_found"`
	ProbesCanceled             int64           `json:"probes_canceled"`
	ProbeRequestsTotal         int64           `json:"probe_requests_total"`
	ProbeTimeoutsTotal         int64           `json:"probe_timeouts_total"`
	BytesSavedByRefinement     int64           `json:"bytes_saved_by_refinement_total"`
	CoarseHopHits              [9]int64        `json:"coarse_hop_hits"`
	RefinedGapSizeKB           sizeKBHistogram `json:"refined_gap_size_kb"`
	ProbeDurationSec           gapHistogram    `json:"probe_duration_sec"`
	GapsQuarantined            int64           `json:"gaps_quarantined"`
	GapsPromotedDead           int64           `json:"gaps_promoted_dead"`
	GapsHealedBeforeReader     int64           `json:"gaps_healed_before_reader"`
	GapsHealedAfterZeroFill    int64           `json:"gaps_healed_after_zerofill"`
	GapsAbandonedCleanup       int64           `json:"gaps_abandoned_cleanup"`
	ReaderZeroFillEvents       int64           `json:"reader_zerofill_events"`
	ReaderZeroFillBytesTotal   int64           `json:"reader_zerofill_bytes_total"`
	TimeToHealSec              gapHistogram    `json:"time_to_heal_sec"`
}

func (s *deadZoneStats) clone() *deadZoneStats {
	cp := *s
	cp.RefinedGapSizeKB = s.RefinedGapSizeKB.clone()
	cp.ProbeDurationSec = s.ProbeDurationSec.clone()
	cp.TimeToHealSec = s.TimeToHealSec.clone()
	return &cp
}

func (s *deadZoneStats) normalize() {
	s.RefinedGapSizeKB.normalize()
	s.ProbeDurationSec.normalize()
	s.TimeToHealSec.normalize()
}

// DeadZoneStatsSnapshot is the JSON-serializable summary of dead-zone probe & heal telemetry.
type DeadZoneStatsSnapshot struct {
	ProbesTotal              int64             `json:"probes_total"`
	ProbesFound              int64             `json:"probes_found"`
	ProbesNotFound           int64             `json:"probes_not_found"`
	ProbesCanceled           int64             `json:"probes_canceled"`
	ProbeRequestsTotal       int64             `json:"probe_requests_total"`
	ProbeTimeoutsTotal       int64             `json:"probe_timeouts_total"`
	BytesSavedByRefinement   int64             `json:"bytes_saved_by_refinement_total"`
	CoarseHopHits            map[string]int64  `json:"coarse_hop_hits"`
	RefinedGapSizeKB         GapSizeKBSnapshot `json:"refined_gap_size_kb"`
	ProbeDurationSec         GapStatsSnapshot  `json:"probe_duration_sec"`
	GapsQuarantined          int64             `json:"gaps_quarantined"`
	GapsPromotedDead         int64             `json:"gaps_promoted_dead"`
	GapsHealedBeforeReader   int64             `json:"gaps_healed_before_reader"`
	GapsHealedAfterZeroFill  int64             `json:"gaps_healed_after_zerofill"`
	GapsAbandonedCleanup     int64             `json:"gaps_abandoned_cleanup"`
	ReaderZeroFillEvents     int64             `json:"reader_zerofill_events"`
	ReaderZeroFillBytesTotal int64             `json:"reader_zerofill_bytes_total"`
	TimeToHealSec            GapStatsSnapshot  `json:"time_to_heal_sec"`
}

func (s *deadZoneStats) snapshot() DeadZoneStatsSnapshot {
	hops := make(map[string]int64, len(coarseHopBucketLabels))
	for i, lbl := range coarseHopBucketLabels {
		hops[lbl] = s.CoarseHopHits[i]
	}
	return DeadZoneStatsSnapshot{
		ProbesTotal:              s.ProbesTotal,
		ProbesFound:              s.ProbesFound,
		ProbesNotFound:           s.ProbesNotFound,
		ProbesCanceled:           s.ProbesCanceled,
		ProbeRequestsTotal:       s.ProbeRequestsTotal,
		ProbeTimeoutsTotal:       s.ProbeTimeoutsTotal,
		BytesSavedByRefinement:   s.BytesSavedByRefinement,
		CoarseHopHits:            hops,
		RefinedGapSizeKB:         s.RefinedGapSizeKB.snapshot(),
		ProbeDurationSec:         s.ProbeDurationSec.snapshot(),
		GapsQuarantined:          s.GapsQuarantined,
		GapsPromotedDead:         s.GapsPromotedDead,
		GapsHealedBeforeReader:   s.GapsHealedBeforeReader,
		GapsHealedAfterZeroFill:  s.GapsHealedAfterZeroFill,
		GapsAbandonedCleanup:     s.GapsAbandonedCleanup,
		ReaderZeroFillEvents:     s.ReaderZeroFillEvents,
		ReaderZeroFillBytesTotal: s.ReaderZeroFillBytesTotal,
		TimeToHealSec:            s.TimeToHealSec.snapshot(),
	}
}

// DeadZoneTelemetrySnapshot is the top-level JSON payload returned under /debug/state["dead_zone_telemetry"].
type DeadZoneTelemetrySnapshot struct {
	TrackingSince    time.Time                        `json:"tracking_since"`
	ProcessStartedAt time.Time                        `json:"process_started_at"`
	PersistedPath    string                           `json:"persisted_path,omitempty"`
	Overall          DeadZoneStatsSnapshot            `json:"overall"`
	ByHost           map[string]DeadZoneStatsSnapshot `json:"by_host"`
}

type deadZoneTelemetryDiskState struct {
	SchemaVersion int                       `json:"schema_version"`
	TrackingSince time.Time                 `json:"tracking_since"`
	Overall       deadZoneStats             `json:"overall"`
	ByHost        map[string]*deadZoneStats `json:"by_host"`
}

// DeadZoneTelemetry aggregates dead-zone probe hop distribution, size refinement,
// heal timings, and reader zero-fill statistics across restarts.
// Lock ordering invariant: DeadZoneTelemetry.mu is a strict leaf lock (never acquires
// GlobalRegistry.Lock, FileCacheState.Lock, or GapTracker.mu).
type DeadZoneTelemetry struct {
	flushMu sync.Mutex
	mu      sync.Mutex

	persistPath      string
	trackingSince    time.Time
	processStartedAt time.Time
	dirty            bool

	overall deadZoneStats
	byHost  map[string]*deadZoneStats

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

var (
	globalDeadZoneTelemetryMu sync.Mutex
	GlobalDeadZoneTelemetry   *DeadZoneTelemetry
)

// NewDeadZoneTelemetryForConfig constructs a DeadZoneTelemetry collector backed by
// <STATE_DIR>/dead_zone_telemetry.json when configured in cfg, without mutating globals.
func NewDeadZoneTelemetryForConfig(cfg *Config) *DeadZoneTelemetry {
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
		persistPath = filepath.Join(stateDir, "dead_zone_telemetry.json")
	}
	return NewDeadZoneTelemetry(persistPath)
}

// InitDeadZoneTelemetry initializes the global DeadZoneTelemetry collector, loading persisted
// metrics from <STATE_DIR>/dead_zone_telemetry.json when a state directory is configured.
func InitDeadZoneTelemetry() {
	globalDeadZoneTelemetryMu.Lock()
	old := GlobalDeadZoneTelemetry
	GlobalDeadZoneTelemetry = nil
	globalDeadZoneTelemetryMu.Unlock()

	if old != nil {
		old.Stop()
	}

	dt := NewDeadZoneTelemetryForConfig(GlobalConfig)

	globalDeadZoneTelemetryMu.Lock()
	GlobalDeadZoneTelemetry = dt
	globalDeadZoneTelemetryMu.Unlock()
}

func getDeadZoneTelemetry() *DeadZoneTelemetry {
	globalDeadZoneTelemetryMu.Lock()
	defer globalDeadZoneTelemetryMu.Unlock()
	if GlobalDeadZoneTelemetry == nil {
		GlobalDeadZoneTelemetry = NewDeadZoneTelemetry("")
	}
	return GlobalDeadZoneTelemetry
}

// NewDeadZoneTelemetry constructs a DeadZoneTelemetry collector optionally backed by persistPath.
func NewDeadZoneTelemetry(persistPath string) *DeadZoneTelemetry {
	now := time.Now().UTC()
	dt := &DeadZoneTelemetry{
		persistPath:      strings.TrimSpace(persistPath),
		trackingSince:    now,
		processStartedAt: now,
		byHost:           make(map[string]*deadZoneStats),
		stopCh:           make(chan struct{}),
	}
	if dt.persistPath != "" {
		dt.loadFromDisk()
		dt.wg.Add(1)
		go dt.flushLoop()
	}
	return dt
}

func (dt *DeadZoneTelemetry) loadFromDisk() {
	raw, err := os.ReadFile(dt.persistPath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[DeadZoneTelemetry] Warning: failed to read %s (%v); starting fresh", dt.persistPath, err)
		}
		return
	}
	var disk deadZoneTelemetryDiskState
	if err := json.Unmarshal(raw, &disk); err != nil {
		log.Printf("[DeadZoneTelemetry] Warning: corrupt JSON in %s (%v); starting fresh", dt.persistPath, err)
		return
	}
	if disk.SchemaVersion == 1 {
		migrateStatsV1ToV2 := func(s *deadZoneStats) {
			s.CoarseHopHits[8] = s.CoarseHopHits[6]
			s.CoarseHopHits[6] = 0
		}
		migrateStatsV1ToV2(&disk.Overall)
		for _, v := range disk.ByHost {
			if v != nil {
				migrateStatsV1ToV2(v)
			}
		}
		dt.dirty = true
		log.Printf("[DeadZoneTelemetry] Migrated %s from schema v1 to v2 (preserving >16MB_not_found history)", dt.persistPath)
	} else if disk.SchemaVersion != deadZoneTelemetrySchemaVersion {
		log.Printf("[DeadZoneTelemetry] Warning: unsupported schema version %d in %s; starting fresh", disk.SchemaVersion, dt.persistPath)
		return
	}
	if !disk.TrackingSince.IsZero() {
		dt.trackingSince = disk.TrackingSince.UTC()
	}
	dt.overall = disk.Overall
	dt.overall.normalize()
	for k, v := range disk.ByHost {
		if v == nil || k == "" {
			continue
		}
		v.normalize()
		dest := dt.getOrCreateHostLocked(k)
		if dest != nil {
			*dest = *v
		}
	}
}

func (dt *DeadZoneTelemetry) getOrCreateHostLocked(host string) *deadZoneStats {
	if host == "" {
		return nil
	}
	if s, ok := dt.byHost[host]; ok {
		return s
	}
	if len(dt.byHost) >= maxDeadZoneTelemetryHosts {
		return nil
	}
	s := &deadZoneStats{}
	dt.byHost[host] = s
	return s
}

func (dt *DeadZoneTelemetry) flushLoop() {
	defer dt.wg.Done()
	ticker := time.NewTicker(graceTelemetryFlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-dt.stopCh:
			return
		case <-ticker.C:
			if err := dt.Flush(); err != nil {
				log.Printf("[DeadZoneTelemetry] Warning: periodic flush failed: %v", err)
			}
		}
	}
}

func (dt *DeadZoneTelemetry) buildDiskStateLocked() deadZoneTelemetryDiskState {
	hostCopy := make(map[string]*deadZoneStats, len(dt.byHost))
	for k, v := range dt.byHost {
		hostCopy[k] = v.clone()
	}
	return deadZoneTelemetryDiskState{
		SchemaVersion: deadZoneTelemetrySchemaVersion,
		TrackingSince: dt.trackingSince,
		Overall:       *dt.overall.clone(),
		ByHost:        hostCopy,
	}
}

// Flush atomically writes dead-zone telemetry state to disk if dirty.
func (dt *DeadZoneTelemetry) Flush() error {
	if dt == nil {
		return nil
	}
	dt.flushMu.Lock()
	defer dt.flushMu.Unlock()

	dt.mu.Lock()
	if dt.persistPath == "" || !dt.dirty {
		dt.mu.Unlock()
		return nil
	}
	persistPath := dt.persistPath
	diskState := dt.buildDiskStateLocked()
	dt.dirty = false
	dt.mu.Unlock()

	data, err := json.MarshalIndent(diskState, "", "  ")
	if err != nil {
		dt.mu.Lock()
		dt.dirty = true
		dt.mu.Unlock()
		return err
	}
	if err := writeFileAtomic(persistPath, data); err != nil {
		dt.mu.Lock()
		dt.dirty = true
		dt.mu.Unlock()
		return err
	}
	return nil
}

// Stop terminates background flushing and writes any pending telemetry changes.
func (dt *DeadZoneTelemetry) Stop() {
	if dt == nil {
		return
	}
	dt.stopOnce.Do(func() {
		if dt.stopCh != nil {
			close(dt.stopCh)
		}
	})
	dt.wg.Wait()
	if err := dt.Flush(); err != nil {
		log.Printf("[DeadZoneTelemetry] Warning: final flush failed: %v", err)
	}
}

// Reset clears all dead-zone probe & heal counters and flushes the reset baseline if persisted.
func (dt *DeadZoneTelemetry) Reset() error {
	if dt == nil {
		return nil
	}
	now := time.Now().UTC()
	dt.mu.Lock()
	dt.trackingSince = now
	dt.overall = deadZoneStats{}
	dt.byHost = make(map[string]*deadZoneStats)
	dt.dirty = dt.persistPath != ""
	dt.mu.Unlock()

	return dt.Flush()
}

type deadZoneProbeRecord struct {
	TargetURL     string
	Found         bool
	Canceled      bool
	CoarseHopSize int64
	RefinedSize   int64
	BytesSaved    int64
	ProbeRequests int64
	ProbeTimeouts int64
	Duration      time.Duration
}

func (dt *DeadZoneTelemetry) applyToTargetsLocked(targetURL string, fn func(*deadZoneStats)) {
	fn(&dt.overall)
	host := GetCleanHost(targetURL)
	if hs := dt.getOrCreateHostLocked(host); hs != nil {
		fn(hs)
	}
	dt.dirty = true
}

// RecordProbe records the outcome, hop distribution, refinement savings, and latency of a dead-zone probe.
func (dt *DeadZoneTelemetry) RecordProbe(rec deadZoneProbeRecord) {
	if dt == nil {
		return
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.applyToTargetsLocked(rec.TargetURL, func(s *deadZoneStats) {
		s.ProbesTotal++
		s.ProbeRequestsTotal += rec.ProbeRequests
		s.ProbeTimeoutsTotal += rec.ProbeTimeouts
		if rec.Duration > 0 {
			s.ProbeDurationSec.add(rec.Duration)
		}
		if rec.Canceled {
			s.ProbesCanceled++
			return
		}
		if rec.Found {
			s.ProbesFound++
			s.CoarseHopHits[coarseHopBucketIndex(rec.CoarseHopSize, true)]++
			if rec.RefinedSize > 0 {
				s.RefinedGapSizeKB.addBytes(rec.RefinedSize)
			}
			if rec.BytesSaved > 0 {
				s.BytesSavedByRefinement += rec.BytesSaved
			}
		} else {
			s.ProbesNotFound++
			s.CoarseHopHits[coarseHopBucketIndex(rec.CoarseHopSize, false)]++
		}
	})
}

// RecordGapQuarantined increments the quarantined gap counter.
func (dt *DeadZoneTelemetry) RecordGapQuarantined(targetURL string) {
	if dt == nil {
		return
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.applyToTargetsLocked(targetURL, func(s *deadZoneStats) {
		s.GapsQuarantined++
	})
}

// RecordGapPromotedDead increments the promoted-to-dead gap counter.
func (dt *DeadZoneTelemetry) RecordGapPromotedDead(targetURL string) {
	if dt == nil {
		return
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.applyToTargetsLocked(targetURL, func(s *deadZoneStats) {
		s.GapsPromotedDead++
	})
}

// RecordGapHealed records a gap that was successfully backfilled by real upstream bytes.
func (dt *DeadZoneTelemetry) RecordGapHealed(targetURL string, ev HealedGapEvent) {
	if dt == nil {
		return
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.applyToTargetsLocked(targetURL, func(s *deadZoneStats) {
		if ev.WasDead || ev.HadZeroFill {
			s.GapsHealedAfterZeroFill++
		} else {
			s.GapsHealedBeforeReader++
		}
		if ev.TimeToHeal > 0 {
			s.TimeToHealSec.add(ev.TimeToHeal)
		}
	})
}

// RecordGapAbandoned records unhealed gaps cleaned up when a stalled file is abandoned.
func (dt *DeadZoneTelemetry) RecordGapAbandoned(targetURL string, count int) {
	if dt == nil || count <= 0 {
		return
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.applyToTargetsLocked(targetURL, func(s *deadZoneStats) {
		s.GapsAbandonedCleanup += int64(count)
	})
}

// RecordReaderZeroFill records a reader zero-fill synthesis event and byte count.
func (dt *DeadZoneTelemetry) RecordReaderZeroFill(targetURL string, bytes int64) {
	if dt == nil || bytes <= 0 {
		return
	}
	dt.mu.Lock()
	defer dt.mu.Unlock()
	dt.applyToTargetsLocked(targetURL, func(s *deadZoneStats) {
		s.ReaderZeroFillEvents++
		s.ReaderZeroFillBytesTotal += bytes
	})
}

// Snapshot returns a point-in-time DeadZoneTelemetrySnapshot for /debug/state.
func (dt *DeadZoneTelemetry) Snapshot() DeadZoneTelemetrySnapshot {
	if dt == nil {
		return DeadZoneTelemetrySnapshot{}
	}
	dt.mu.Lock()
	trackingSince := dt.trackingSince
	processStartedAt := dt.processStartedAt
	persistPath := dt.persistPath
	overall := dt.overall.snapshot()
	byHost := make(map[string]DeadZoneStatsSnapshot, len(dt.byHost))
	for k, v := range dt.byHost {
		byHost[k] = v.snapshot()
	}
	dt.mu.Unlock()

	return DeadZoneTelemetrySnapshot{
		TrackingSince:    trackingSince,
		ProcessStartedAt: processStartedAt,
		PersistedPath:    persistPath,
		Overall:          overall,
		ByHost:           byHost,
	}
}

func (a *App) handleDebugDeadZoneTelemetryReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	dt := a.DeadZoneTelemetry
	if dt == nil && (a == nil || a.isGlobalView) {
		dt = getDeadZoneTelemetry()
	}
	if dt != nil {
		if err := dt.Reset(); err != nil {
			http.Error(w, fmt.Sprintf("Failed to reset dead-zone telemetry: %v", err), http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status":   "ok",
		"reset_at": time.Now().UTC().Format(time.RFC3339),
	})
}

func handleDebugDeadZoneTelemetryReset(w http.ResponseWriter, r *http.Request) {
	globalAppView().handleDebugDeadZoneTelemetryReset(w, r)
}
