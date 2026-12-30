package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const defaultProbeIdleEvictionTimeout = 5 * time.Minute

var zeroProgressSuspensionTimeout = defaultStallAbandonTimeout
var probeIdleEvictionTimeout = defaultProbeIdleEvictionTimeout

type ProviderProfileDetail struct {
	ProfileID        int    `json:"profile_id"`
	Name             string `json:"name"`
	MaxStreams       int    `json:"max_streams"`
	ActiveStreams    int    `json:"active_streams"`
	AvailableStreams int    `json:"available_streams"`
}

type ProviderDetail struct {
	AccountID        int                     `json:"account_id"`
	AccountName      string                  `json:"account_name"`
	MaxStreams       int                     `json:"max_streams"`
	ActiveStreams    int                     `json:"active_streams"`
	AvailableStreams int                     `json:"available_streams"`
	Profiles         []ProviderProfileDetail `json:"profiles"`
}

type ProviderCapacityReport struct {
	Status                 string           `json:"status"`
	Timestamp              int64            `json:"timestamp"`
	TotalMaxStreams        int              `json:"total_max_streams"`
	TotalActiveStreams     int              `json:"total_active_streams"`
	TotalAvailableStreams  int              `json:"total_available_streams"`
	TargetAvailableStreams int              `json:"target_available_streams"`
	LiveClients            int              `json:"live_clients"`
	LiveStreams            *int             `json:"live_streams,omitempty"`
	VODStreams             *int             `json:"vod_streams,omitempty"`
	VODClients             *int             `json:"vod_clients,omitempty"`
	Providers              []ProviderDetail `json:"providers"`
	Error                  string           `json:"error,omitempty"`
}

type PrehydrationTask struct {
	TargetURL     string
	NextURLs      []string
	MetaHint      VODMetadata
	NextMetaHints []VODMetadata
	EnqueuedAt    time.Time
	NotBefore     time.Time
	ProbeAttempts int
}

type PrehydrationManager struct {
	mu                                sync.RWMutex
	latestCapacity                    *ProviderCapacityReport
	discoveredDispatcharrURL          string
	queue                             []*PrehydrationTask
	activePrehydrations               map[string]bool      // Set of canonical cacheFileNames actively running prehydration
	tierContentionUntil               map[string]time.Time // Backoff cooldown per contended tier ("disk", "s3", or "" for all)
	prehydrationsStartedSinceLastPoll int                  // Tracks prehydrations started/resumed since the last capacity poll
	activeLocalAtLastPoll             int                  // Local active upstream slots observed when latestCapacity was polled
	hasPollBaseline                   bool                 // True once pollCapacityOnce recorded a valid activeLocalAtLastPoll baseline
	stopCh                            chan struct{}
	notifyCh                          chan struct{}
	pollCh                            chan struct{}
	startOnce                         sync.Once
	bgWg                              sync.WaitGroup
	app                               atomic.Pointer[App]
}

// BindApp wires this PrehydrationManager to an owning App runtime.
func (pm *PrehydrationManager) BindApp(app *App) {
	if pm == nil {
		return
	}
	pm.app.Store(app)
}

func (pm *PrehydrationManager) runtimeApp() *App {
	if pm == nil {
		return nil
	}
	return pm.app.Load()
}

func (pm *PrehydrationManager) snapshotCapacityState() (*ProviderCapacityReport, int) {
	report, started, _, _ := pm.snapshotCapacityStateWithBaseline()
	return report, started
}

func (pm *PrehydrationManager) snapshotCapacityStateWithBaseline() (*ProviderCapacityReport, int, int, bool) {
	if pm == nil {
		return nil, 0, 0, false
	}
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.latestCapacity, pm.prehydrationsStartedSinceLastPoll, pm.activeLocalAtLastPoll, pm.hasPollBaseline
}

func (pm *PrehydrationManager) activePrehydrationCount() int {
	if pm == nil {
		return 0
	}
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return len(pm.activePrehydrations)
}

func newPrehydrationManagerUnstarted(app *App) *PrehydrationManager {
	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		tierContentionUntil: make(map[string]time.Time),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 10),
		pollCh:              make(chan struct{}, 1),
	}
	if app != nil {
		pm.app.Store(app)
	}
	return pm
}

// Start launches the capacity poll and prehydration scheduler goroutines at most once.
func (pm *PrehydrationManager) Start() {
	if pm == nil {
		return
	}
	pm.startOnce.Do(func() {
		pm.bgWg.Add(2)
		go func() {
			defer pm.bgWg.Done()
			pm.pollLoop()
		}()
		go func() {
			defer pm.bgWg.Done()
			pm.schedulerLoop()
		}()
	})
}

// NewPrehydrationManager constructs and starts an independent PrehydrationManager
// optionally bound to app.
func NewPrehydrationManager(app *App) *PrehydrationManager {
	pm := newPrehydrationManagerUnstarted(app)
	pm.Start()
	return pm
}

func (pm *PrehydrationManager) TriggerCapacityPoll() {
	if pm == nil || pm.pollCh == nil {
		return
	}
	select {
	case pm.pollCh <- struct{}{}:
	default:
	}
}

func (pm *PrehydrationManager) Stop() {
	if pm == nil {
		return
	}
	pm.mu.Lock()
	if pm.stopCh != nil {
		select {
		case <-pm.stopCh:
		default:
			close(pm.stopCh)
		}
	}
	pm.mu.Unlock()
	pm.bgWg.Wait()
}

func (pm *PrehydrationManager) SnapshotQueue() []PrehydrationTask {
	if pm == nil {
		return nil
	}
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	if len(pm.queue) == 0 {
		return nil
	}
	out := make([]PrehydrationTask, 0, len(pm.queue))
	for _, t := range pm.queue {
		if t == nil {
			continue
		}
		cp := *t
		if len(t.NextURLs) > 0 {
			cp.NextURLs = append([]string(nil), t.NextURLs...)
		}
		if len(t.NextMetaHints) > 0 {
			cp.NextMetaHints = append([]VODMetadata(nil), t.NextMetaHints...)
		}
		out = append(out, cp)
	}
	return out
}

func (pm *PrehydrationManager) GetLatestCapacity() *ProviderCapacityReport {
	if pm == nil {
		return nil
	}
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.latestCapacity
}

// AutoDiscoverDispatcharrURL extracts Dispatcharr's base URL from incoming /proxy/vod/... paths.
// If an explicit DISPATCHARR_URL is already configured, auto-discovery is skipped.
func (pm *PrehydrationManager) AutoDiscoverDispatcharrURL(targetURL string) {
	if pm == nil || targetURL == "" {
		return
	}
	app := pm.runtimeApp()
	if cfg := app.runtimeConfig(); cfg != nil && strings.TrimSpace(cfg.GetDispatcharrURL()) != "" {
		return
	}
	u, err := url.Parse(targetURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return
	}
	idx := strings.Index(u.Path, "/proxy/vod/")
	if idx == -1 {
		return
	}
	basePath := strings.TrimRight(u.Path[:idx], "/")
	baseURL := fmt.Sprintf("%s://%s%s", u.Scheme, u.Host, basePath)
	pm.mu.Lock()
	newlyDiscovered := pm.discoveredDispatcharrURL == ""
	if newlyDiscovered {
		pm.discoveredDispatcharrURL = baseURL
		log.Printf("[Prehydration] Auto-discovered Dispatcharr base URL: %s", redactUpstreamURL(baseURL))
	}
	pm.mu.Unlock()
	if newlyDiscovered {
		if idx := app.runtimeCacheIndex(); idx != nil {
			storage := app.runtimeStorage()
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				idx.BackfillMetadata(ctx, storage, false)
			}()
		}
	}
}

func (pm *PrehydrationManager) getEffectiveDispatcharrURL() string {
	if cfg := pm.runtimeApp().runtimeConfig(); cfg != nil {
		explicit := strings.TrimRight(strings.TrimSpace(cfg.GetDispatcharrURL()), "/")
		if explicit != "" {
			return explicit
		}
	}
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.discoveredDispatcharrURL
}

const maxDispatcharrCapacityBodyBytes int64 = 4 << 20

func (pm *PrehydrationManager) pollCapacityOnce() {
	baseURL := pm.getEffectiveDispatcharrURL()
	if baseURL == "" {
		return
	}

	pollURL := fmt.Sprintf("%s/plugins/skimmarr/provider-capacity", baseURL)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pollURL, nil)
	if err != nil {
		return
	}

	client := http.DefaultClient
	if app := pm.runtimeApp(); app != nil && app.HTTPClient != nil && app.HTTPClient.Transport != nil {
		client = &http.Client{Transport: app.HTTPClient.Transport}
	}
	resp, err := client.Do(req)
	if err != nil {
		pm.mu.Lock()
		pm.latestCapacity = &ProviderCapacityReport{
			Status:    "unavailable",
			Timestamp: time.Now().Unix(),
			Error:     err.Error(),
		}
		pm.mu.Unlock()
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		pm.mu.Lock()
		pm.latestCapacity = &ProviderCapacityReport{
			Status:    "unavailable",
			Timestamp: time.Now().Unix(),
			Error:     fmt.Sprintf("HTTP %d from Skimmarr", resp.StatusCode),
		}
		pm.mu.Unlock()
		return
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxDispatcharrCapacityBodyBytes+1))
	if err != nil {
		return
	}
	if int64(len(body)) > maxDispatcharrCapacityBodyBytes {
		pm.mu.Lock()
		pm.latestCapacity = &ProviderCapacityReport{
			Status:    "unavailable",
			Timestamp: time.Now().Unix(),
			Error:     fmt.Sprintf("capacity response exceeded %d bytes", maxDispatcharrCapacityBodyBytes),
		}
		pm.mu.Unlock()
		return
	}

	var report ProviderCapacityReport
	if err := json.Unmarshal(body, &report); err != nil {
		return
	}

	activeLocal := countActiveLocalUpstreamSlotsForApp(pm.runtimeApp())

	pm.mu.Lock()
	pm.latestCapacity = &report
	pm.prehydrationsStartedSinceLastPoll = 0
	pm.activeLocalAtLastPoll = activeLocal
	pm.hasPollBaseline = true
	pm.mu.Unlock()

	// Check if active prehydrations need to yield due to live streams taking reserved slots
	pm.checkYieldConditions()

	pm.runtimeApp().notifyStateUpdate()
}

func (pm *PrehydrationManager) pollLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	// Initial check on boot
	pm.pollCapacityOnce()

	for {
		interval := 5 * time.Second
		if cfg := pm.runtimeApp().runtimeConfig(); cfg != nil {
			interval = cfg.GetDispatcharrPollInterval()
		}

		select {
		case <-pm.stopCh:
			return
		case <-pm.pollCh:
			select {
			case <-pm.stopCh:
				return
			case <-time.After(150 * time.Millisecond):
			}
			select {
			case <-pm.pollCh:
			default:
			}
			pm.pollCapacityOnce()
		case <-ticker.C:
			ticker.Reset(interval)
			pm.pollCapacityOnce()
		}
	}
}

// NotifyStorageRecovered wakes the prehydration scheduler when an offline storage tier recovers.
func (pm *PrehydrationManager) NotifyStorageRecovered() {
	if pm == nil || pm.notifyCh == nil {
		return
	}
	select {
	case pm.notifyCh <- struct{}{}:
	default:
	}
}

// PauseForStorageOutage yields any active background prehydrations when no persistent tier is healthy.
func (pm *PrehydrationManager) PauseForStorageOutage() {
	app := pm.runtimeApp()
	pm.PauseForStorageOutageWith(app.runtimeConfig(), app.runtimeStorage(), app.runtimeRegistry())
}

// PauseForStorageOutageWith yields active background prehydrations using caller-captured references.
func (pm *PrehydrationManager) PauseForStorageOutageWith(cfg *Config, storage StorageBackend, reg *CacheRegistry) {
	if pm == nil {
		return
	}
	if pm.runtimeApp().hasHealthyPersistentTierWith(cfg, storage) {
		return
	}
	pm.mu.RLock()
	activeKeys := make([]string, 0, len(pm.activePrehydrations))
	for k := range pm.activePrehydrations {
		activeKeys = append(activeKeys, k)
	}
	pm.mu.RUnlock()

	if len(activeKeys) == 0 || reg == nil {
		return
	}

	var states []*FileCacheState
	reg.Lock.RLock()
	for _, k := range activeKeys {
		if fs, ok := reg.Files[k]; ok && fs != nil {
			states = append(states, fs)
		}
	}
	reg.Lock.RUnlock()

	for _, fs := range states {
		fs.Lock.Lock()
		isPre := fs.IsPrehydrating && !fs.IsYielding && len(fs.Clients) == 0
		fs.Lock.Unlock()
		if isPre {
			pm.YieldState(fs, "Storage outage circuit breaker open")
		}
	}
}

func normalizeContentionTier(target string) string {
	switch strings.ToLower(strings.TrimSpace(target)) {
	case "s3":
		return "s3"
	case "nas", "disk":
		return "disk"
	default:
		return ""
	}
}

// IsTierUnderContention returns whether prehydrations targeting tier ("disk", "s3", or "")
// are currently paused due to live playback write/upload contention.
func (pm *PrehydrationManager) IsTierUnderContention(target string) bool {
	if pm == nil {
		return false
	}
	now := time.Now()
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	if until, ok := pm.tierContentionUntil[""]; ok && now.Before(until) {
		return true
	}
	if norm := normalizeContentionTier(target); norm != "" {
		if until, ok := pm.tierContentionUntil[norm]; ok && now.Before(until) {
			return true
		}
	}
	return false
}

// ClearTierContention removes any active contention backoff for tier (or all tiers if tier == "").
func (pm *PrehydrationManager) ClearTierContention(tier string) {
	if pm == nil {
		return
	}
	pm.mu.Lock()
	if tier == "" {
		clear(pm.tierContentionUntil)
	} else if norm := normalizeContentionTier(tier); norm != "" {
		delete(pm.tierContentionUntil, norm)
	}
	delete(pm.tierContentionUntil, "")
	pm.mu.Unlock()
}

// YieldForTierContention temporarily yields active background prehydrations targeting the contended
// storage tier (or all tiers when targetName is "") so live viewers have uncontested I/O headroom.
func (pm *PrehydrationManager) YieldForTierContention(targetName, reason string) int {
	if pm == nil {
		return 0
	}
	norm := normalizeContentionTier(targetName)
	app := pm.runtimeApp()
	backoff := 30 * time.Second
	if cfg := app.runtimeConfig(); cfg != nil {
		backoff = cfg.GetPrehydrateYieldBackoff()
	}

	pm.mu.Lock()
	if pm.tierContentionUntil == nil {
		pm.tierContentionUntil = make(map[string]time.Time)
	}
	pm.tierContentionUntil[norm] = time.Now().Add(backoff)
	pm.mu.Unlock()

	reg := app.runtimeRegistry()
	if reg == nil {
		return 0
	}
	reg.Lock.RLock()
	files := make([]*FileCacheState, 0, len(reg.Files))
	for _, fs := range reg.Files {
		if fs != nil {
			files = append(files, fs)
		}
	}
	reg.Lock.RUnlock()

	yielded := 0
	for _, fs := range files {
		fs.Lock.Lock()
		isEligible := !fs.IsProbe && fs.IsPrehydrating && !fs.IsYielding && !fs.IsCommitting && fs.WriterActive && len(fs.Clients) == 0
		tier := fs.targetTierLocked()
		cmTarget := ""
		if fs.ChunkManager != nil {
			cmTarget = fs.ChunkManager.TargetName()
		}
		fs.Lock.Unlock()
		if !isEligible {
			continue
		}
		matches := false
		switch norm {
		case "":
			matches = true
		case "s3":
			matches = tier == TierS3 || cmTarget == "s3"
		case "disk":
			matches = tier == TierDisk
		}
		if matches {
			pm.YieldState(fs, reason)
			yielded++
		}
	}
	return yielded
}

// CanStartPrehydration determines if spare capacity exists to launch a new prehydration worker.
// Requires effective available streams >= PREHYDRATE_CAPACITY_RESERVATION + 1 so that after claiming 1 slot,
// at least PREHYDRATE_CAPACITY_RESERVATION slots remain free for live viewers.
func (pm *PrehydrationManager) CanStartPrehydration(targetURL string) bool {
	app := pm.runtimeApp()
	cfg := app.runtimeConfig()
	if cfg != nil && !cfg.GetEnableEpisodePrehydration() {
		return false
	}
	if !app.hasHealthyPersistentTier() {
		return false
	}
	if pm.IsTierUnderContention("") {
		return false
	}
	if cfg != nil {
		switch cfg.EffectiveStorageBackend() {
		case "s3":
			if pm.IsTierUnderContention("s3") {
				return false
			}
		case "disk":
			if pm.IsTierUnderContention("disk") {
				return false
			}
		case "hybrid":
			if pm.IsTierUnderContention("disk") && pm.IsTierUnderContention("s3") {
				return false
			}
		}
	}

	return canAcquireUpstreamSlotForAppWithPM(pm.runtimeApp(), SlotPriorityPrehydration, targetURL, pm)
}

// ShouldYieldPrehydration checks if live streams have encroached on the capacity reservation.
// Because the running prehydration worker is already counted in active_streams, available represents
// the remaining live headroom. Yield when available < reservation AND active human playback exists.
func (pm *PrehydrationManager) ShouldYieldPrehydration(targetURL string) bool {
	view := snapshotUpstreamCapacityForAppWithPM(pm.runtimeApp(), targetURL, pm)
	if !view.Known || view.MaxSlots == 0 || view.Available >= view.Reservation {
		return false
	}

	if !view.FromDispatcharr {
		return true
	}

	pm.mu.RLock()
	report := pm.latestCapacity
	pm.mu.RUnlock()

	if report == nil || report.Status != "ok" {
		return false
	}

	// Check if active playback sessions exist (Live TV/Timeshift in Dispatcharr or active VOD clients in Skimmarr)
	hasActivePlayback := false
	if report.LiveStreams == nil {
		// Legacy / mock report where live stream breakdown was not provided
		hasActivePlayback = true
	} else if *report.LiveStreams > 0 || report.LiveClients > 0 {
		hasActivePlayback = true
	}

	if reg := pm.runtimeApp().runtimeRegistry(); !hasActivePlayback && reg != nil {
		reg.Lock.RLock()
		for _, fs := range reg.Files {
			fs.Lock.Lock()
			if len(fs.Clients) > 0 {
				hasActivePlayback = true
			}
			fs.Lock.Unlock()
			if hasActivePlayback {
				break
			}
		}
		reg.Lock.RUnlock()
	}

	return hasActivePlayback
}

// checkYieldConditions is called on every capacity poll to yield active prehydration workers if live streams started.
func (pm *PrehydrationManager) checkYieldConditions() {
	view := snapshotUpstreamCapacityForAppWithPM(pm.runtimeApp(), "", pm)
	if !view.Known || view.MaxSlots == 0 || view.Available >= view.Reservation {
		return
	}

	available := view.Available
	reservation := view.Reservation
	liveStreams := 0
	hasExplicitLiveStreams := false
	liveClients := 0

	if view.FromDispatcharr {
		pm.mu.RLock()
		report := pm.latestCapacity
		if report != nil && report.Status == "ok" {
			if report.LiveStreams != nil {
				liveStreams = *report.LiveStreams
				hasExplicitLiveStreams = true
			}
			liveClients = report.LiveClients
		}
		pm.mu.RUnlock()
	}

	// Capacity tight: check for active playback sessions (Live TV or active VOD clients)
	reg := pm.runtimeApp().runtimeRegistry()
	if reg == nil {
		return
	}
	reg.Lock.RLock()
	files := make([]*FileCacheState, 0, len(reg.Files))
	for _, fs := range reg.Files {
		files = append(files, fs)
	}
	reg.Lock.RUnlock()

	hasActiveVODPlayback := false
	var prehydratingFiles []*FileCacheState
	var graceHeldFiles []graceCandidate
	for _, fs := range files {
		fs.Lock.Lock()
		if len(fs.Clients) > 0 {
			hasActiveVODPlayback = true
		} else if fs.IsPrehydrating && len(fs.Clients) == 0 && !fs.IsYielding && !fs.IsCommitting && fs.WriterActive {
			prehydratingFiles = append(prehydratingFiles, fs)
		} else if !fs.IsPrehydrating && !fs.IsProbe && len(fs.Clients) == 0 && !fs.IsYielding && !fs.IsCommitting && fs.WriterActive && !fs.LiveHoldUntil.IsZero() {
			graceHeldFiles = append(graceHeldFiles, graceCandidate{fs: fs, holdUntil: fs.LiveHoldUntil})
		}
		fs.Lock.Unlock()
	}

	// Only yield if real human playback is competing for capacity:
	// If live streams/clients are active, or an active VOD client is playing in Skimmarr,
	// if the capacity report does not specify live breakdown (legacy/fallback),
	// or in standalone capped mode where excess background leases encroach on reserved headroom.
	hasActivePlayback := (!view.FromDispatcharr) || (!hasExplicitLiveStreams) || liveStreams > 0 || liveClients > 0 || hasActiveVODPlayback
	if !hasActivePlayback {
		// All active streams belong to background prehydrations or retrying workers.
		// Never yield prehydrations to themselves!
		return
	}

	// Yield Prioritization:
	// Tier 1: Regular active prehydrations (oldest progress first, then lowest completion %)
	sortPreemptionP4Candidates(prehydratingFiles)

	neededToYield := reservation - available
	yieldedCount := 0
	for _, fs := range prehydratingFiles {
		if yieldedCount >= neededToYield {
			break
		}
		log.Printf("[Prehydration] Provider capacity tight (Available: %d, Reserved: %d, LiveStreams: %d, ActiveVOD: %v). Yielding prehydration: %s",
			available, reservation, liveStreams, hasActiveVODPlayback, fs.Key)
		pm.YieldState(fs, "Live stream capacity reservation")
		yieldedCount++
	}

	// Tier 2 fallback: If provider slots are still tight after yielding regular prehydrations,
	// yield 0-socket grace-held live hydrations (earliest-expiring / oldest-idle first).
	if yieldedCount < neededToYield && len(graceHeldFiles) > 0 {
		sortPreemptionP3Candidates(graceHeldFiles)
		for _, cand := range graceHeldFiles {
			if yieldedCount >= neededToYield {
				break
			}
			log.Printf("[Prehydration] Provider capacity tight (Available: %d, Reserved: %d, LiveStreams: %d, ActiveVOD: %v). Yielding idle grace-held hydration (tier-2 fallback): %s",
				available, reservation, liveStreams, hasActiveVODPlayback, cand.fs.Key)
			pm.YieldState(cand.fs, "Live stream capacity reservation (idle session grace fallback)")
			yieldedCount++
		}
	}
}

// checkExpiredLiveHolds inspects 0-socket live hydrations whose LIVE_SESSION_GRACE timer has expired
// and downshifts them into regular prehydration mode.
func (pm *PrehydrationManager) checkExpiredLiveHolds() {
	app := pm.runtimeApp()
	reg := app.runtimeRegistry()
	if pm == nil || reg == nil {
		return
	}

	reg.Lock.RLock()
	files := make([]*FileCacheState, 0, len(reg.Files))
	for _, fs := range reg.Files {
		files = append(files, fs)
	}
	reg.Lock.RUnlock()

	now := time.Now()
	for _, fs := range files {
		if fs == nil {
			continue
		}
		fs.Lock.Lock()
		expired := len(fs.Clients) == 0 && !fs.IsPrehydrating && !fs.IsYielding && !fs.IsCommitting && !fs.IsProbe &&
			!fs.LiveHoldUntil.IsZero() && !now.Before(fs.LiveHoldUntil) &&
			fs.targetTierLocked() != TierTmp && !fs.RangeSet.IsComplete(fs.TotalSize)
		key := fs.Key
		if expired {
			fs.LiveHoldUntil = time.Time{}
			fs.LiveHoldStartedAt = time.Time{}
		}
		fs.Lock.Unlock()

		if expired {
			if gt := app.runtimeGraceTelemetry(); gt != nil {
				gt.RecordLiveHydrationExpired()
			}
			log.Printf("[Prehydration] Live session grace expired for %s. Downshifting to prehydration mode.", key)
			pm.OnDownshift(fs)
		}
	}
}

// checkZeroProgressSuspension inspects active prehydrations that have 0 connected clients
// and no active live grace hold.
// If an active prehydration has made 0 net-new media bytes progress for >= STALL_ABANDON_TIMEOUT (default 30m):
// 1. Abandon upstream coordinator/workers and purge incomplete .part + staged S3/NAS chunks (Option 2).
// 2. Pass the chaining baton: if state.NextURLs has queued episodes, pop NextURLs[0],
//    enqueue it for prehydration, and clear state.NextURLs so bingewatching continues!
// Idle probe buffers ("Probed (Idle)") use an independent 5m eviction timeout (probeIdleEvictionTimeout).
func (pm *PrehydrationManager) checkZeroProgressSuspension() {
	app := pm.runtimeApp()
	reg := app.runtimeRegistry()
	if reg == nil {
		return
	}
	reg.Lock.RLock()
	files := make([]*FileCacheState, 0, len(reg.Files))
	for _, fs := range reg.Files {
		files = append(files, fs)
	}
	reg.Lock.RUnlock()

	timeout := zeroProgressSuspensionTimeout
	if cfg := app.runtimeConfig(); timeout == defaultStallAbandonTimeout && cfg != nil {
		timeout = cfg.GetStallAbandonTimeout()
	}
	probeTimeout := probeIdleEvictionTimeout
	nowNano := time.Now().UnixNano()

	for _, fs := range files {
		fs.Lock.Lock()
		if fs.IsProbe {
			if len(fs.Clients) > 0 {
				fs.Lock.Unlock()
				continue
			}
			lastProg := atomic.LoadInt64(&fs.LastProgressTimeNano)
			if lastProg == 0 {
				atomic.StoreInt64(&fs.LastProgressTimeNano, nowNano)
				fs.Lock.Unlock()
				continue
			}
			stallDuration := time.Duration(nowNano - lastProg)
			if stallDuration < probeTimeout {
				fs.Lock.Unlock()
				continue
			}

			// Probe buffer expired without playback!
			log.Printf("[Probe] Probe buffer %s made ZERO progress for %s (>= %s). Evicting probe and cancelling chain.",
				fs.Key, stallDuration.Round(time.Second), probeTimeout)

			fs.NextURLs = nil
			key := fs.Key
			cancel := fs.Cancel
			fs.Cancel = nil
			fs.WriterActive = false
			if fs.LiveBuffer != nil {
				fs.LiveBuffer.Clear()
				fs.LiveBuffer = nil
			}
			partPath := fs.PartPath
			metaPath := fs.MetaPath
			fs.Lock.Unlock()

			if cancel != nil {
				cancel()
			}
			releaseAccountedCacheBytes(fs)
			_ = os.Remove(partPath)
			_ = os.Remove(metaPath)

			if reg != nil {
				reg.UnregisterProbeBuffer(key)
				reg.Lock.Lock()
				if existingState, exists := reg.Files[key]; exists && existingState == fs {
					delete(reg.Files, key)
				}
				reg.Lock.Unlock()
			}

			app.notifyStateUpdate()
			continue
		}

		if !fs.IsPrehydrating || len(fs.Clients) > 0 || !fs.LiveHoldUntil.IsZero() || fs.IsYielding || fs.IsCommitting || !fs.WriterActive {
			fs.Lock.Unlock()
			continue
		}

		lastProg := atomic.LoadInt64(&fs.LastProgressTimeNano)
		if lastProg == 0 {
			atomic.StoreInt64(&fs.LastProgressTimeNano, nowNano)
			fs.Lock.Unlock()
			continue
		}

		stallDuration := time.Duration(nowNano - lastProg)
		if stallDuration < timeout {
			fs.Lock.Unlock()
			continue
		}

		log.Printf("[Prehydration] Prehydration %s made ZERO net-new byte progress for %s (>= %s). Abandoning stalled download and purging incomplete cache.",
			fs.Key, stallDuration.Round(time.Second), timeout)
		fs.Lock.Unlock()

		abandonAndPassBaton(pm, fs, fmt.Sprintf("%s zero progress inactivity abandonment", timeout))
	}
}

func abandonAndPassBaton(pm *PrehydrationManager, state *FileCacheState, reason string) {
	if state == nil {
		return
	}

	var nextURL string
	var remainingNextURLs []string
	var nextMeta VODMetadata
	var remainingNextMeta []VODMetadata

	state.Lock.Lock()
	if state.IsPrehydrating && len(state.Clients) == 0 && (state.LiveHoldUntil.IsZero() || !time.Now().Before(state.LiveHoldUntil)) &&
		!state.IsCommitting && !state.RangeSet.IsComplete(state.TotalSize) {
		if len(state.NextURLs) > 0 {
			nextURL = state.NextURLs[0]
			if len(state.NextURLs) > 1 {
				remainingNextURLs = append([]string{}, state.NextURLs[1:]...)
			}
			state.NextURLs = nil
		}
		if len(state.NextMetaHints) > 0 {
			nextMeta = state.NextMetaHints[0]
			if len(state.NextMetaHints) > 1 {
				remainingNextMeta = append([]VODMetadata{}, state.NextMetaHints[1:]...)
			}
			state.NextMetaHints = nil
		}
	}
	key := state.Key
	state.Lock.Unlock()

	pm.AbandonStalledState(state, reason)

	if pm != nil && nextURL != "" {
		log.Printf("[Prehydration] Passing baton from abandoned episode %s to next episode: %s (remaining chain: %d)",
			key, nextURL, len(remainingNextURLs))
		pm.EnqueueWithMeta(nextURL, remainingNextURLs, nextMeta, remainingNextMeta)
	}
}

// AbandonStalledState terminates an unrecoverable background prehydration after zero-progress
// timeout, removing local .part scratch, registry entries, and any staged S3/NAS chunks.
func (pm *PrehydrationManager) AbandonStalledState(state *FileCacheState, reason string) {
	if state == nil {
		return
	}

	state.Lock.Lock()
	if state.IsCommitting || state.UpstreamStatus == "Completed" || state.UpstreamStatus == "Committing" || state.RangeSet.IsComplete(state.TotalSize) {
		state.Lock.Unlock()
		return
	}
	if len(state.Clients) > 0 || (!state.LiveHoldUntil.IsZero() && time.Now().Before(state.LiveHoldUntil)) {
		state.Lock.Unlock()
		return
	}
	cancel := state.Cancel
	state.Cancel = nil
	state.WriterActive = false
	state.IsPrehydrating = false
	state.IsYielding = false
	state.LiveHoldUntil = time.Time{}
	state.LiveHoldStartedAt = time.Time{}
	state.UpstreamStatus = "Abandoned"
	state.coordGen++
	if state.LiveBuffer != nil {
		state.LiveBuffer.Clear()
		state.LiveBuffer = nil
	}
	fileToClose := state.File
	state.File = nil
	pipelineToClose := state.Pipeline
	state.Pipeline = nil
	cmToClose := state.ChunkManager
	state.ChunkManager = nil
	partPath := state.PartPath
	metaPath := state.MetaPath
	key := state.Key
	targetURL := state.URL
	abandonOrigin := state.OriginSource
	abandonMeta := state.MetaHint
	gapCount := 0
	if state.Gaps != nil {
		gapCount = state.Gaps.Count()
	}
	state.Lock.Unlock()

	app := pm.runtimeApp()
	if app == nil {
		app = state.runtimeApp()
	}
	if gapCount > 0 {
		if dt := app.runtimeDeadZoneTelemetry(); dt != nil {
			dt.RecordGapAbandoned(targetURL, gapCount)
		}
	}

	if cancel != nil {
		cancel()
	}
	if pipelineToClose != nil {
		_ = pipelineToClose.FlushAndClose()
	}
	if cmToClose != nil {
		cmToClose.Close()
	}
	if fileToClose != nil {
		FadviseDontNeed(fileToClose.Fd(), 0, 0)
		_ = fileToClose.Close()
	}
	cleanupIncompleteState(state, incompleteCleanupOpts{
		Key:                  key,
		PartPath:             partPath,
		MetaPath:             metaPath,
		ChunkManager:         cmToClose,
		AbandonOrigin:        abandonOrigin,
		AbandonMeta:          abandonMeta,
		RecordAbandon:        true,
		PurgeIdleSessions:    true,
		TriggerTargetCleanup: true,
		LogPrefix:            "[Prehydration]",
	})

	if pm != nil {
		pm.mu.Lock()
		if pm.activePrehydrations[key] {
			delete(pm.activePrehydrations, key)
			if pm.prehydrationsStartedSinceLastPoll > 0 {
				pm.prehydrationsStartedSinceLastPoll--
			}
		}
		pm.mu.Unlock()
	}

	log.Printf("[Prehydration] Abandoned stalled asset %s (%s); purged .part and staged target chunks.", key, reason)

	app.notifyStateUpdate()
}

// YieldState safely suspends an active prehydration, closing its upstream connection while keeping .part data.
func (pm *PrehydrationManager) YieldState(state *FileCacheState, reason string) {
	if state == nil {
		return
	}

	state.Lock.Lock()
	cancel := state.Cancel
	state.Cancel = nil
	state.IsYielding = true
	state.IsPrehydrating = true
	state.upstreamSessionURL = ""
	state.upstreamSessionURLExpiry = time.Time{}
	wasInHold := !state.LiveHoldUntil.IsZero()
	state.LiveHoldUntil = time.Time{}
	state.LiveHoldStartedAt = time.Time{}
	app := pm.runtimeApp()
	backoff := 30 * time.Second
	if cfg := app.runtimeConfig(); cfg != nil {
		backoff = cfg.GetPrehydrateYieldBackoff()
	}

	// Progressive backoff for rapid channel surfing:
	// If re-yielded within 2x base backoff (60s), increase backoff multiplier
	if !state.LastYieldTime.IsZero() && time.Since(state.LastYieldTime) < 2*backoff {
		state.YieldCount++
	} else {
		state.YieldCount = 1
	}
	state.LastYieldTime = time.Now()

	multiplier := 1 << (state.YieldCount - 1)
	if multiplier > 4 {
		multiplier = 4 // Max 4x backoff (e.g. 30s -> 60s -> 120s max)
	}
	actualBackoff := backoff * time.Duration(multiplier)
	state.YieldCooldownUntil = time.Now().Add(actualBackoff)
	state.WriterActive = false
	cm := state.ChunkManager
	state.Lock.Unlock()

	if wasInHold {
		if gt := app.runtimeGraceTelemetry(); gt != nil {
			gt.RecordLiveHydrationPreempted()
		}
	}

	state.SetUpstreamStatus("Yielding")

	if cancel != nil {
		cancel()
	}
	if cm != nil {
		cm.PauseUploads()
	}

	pm.mu.Lock()
	delete(pm.activePrehydrations, state.Key)
	if pm.prehydrationsStartedSinceLastPoll > 0 {
		pm.prehydrationsStartedSinceLastPoll--
	}
	pm.mu.Unlock()

	log.Printf("[Prehydration] File %s transitioned to Yielding (cooldown %s until %s, attempt #%d, %s). Upstream socket closed; .part blocks preserved.",
		state.Key, actualBackoff, state.YieldCooldownUntil.Format(time.RFC3339), state.YieldCount, reason)

	app.notifyStateUpdate()
}

// ResumeState resumes a prehydration that was previously in Yielding state
// (or promotes an idle probe buffer into a full background prehydration).
func (pm *PrehydrationManager) ResumeState(state *FileCacheState) {
	if state == nil {
		return
	}

	state.Lock.Lock()
	if !state.IsYielding || state.RangeSet.IsComplete(state.TotalSize) {
		state.Lock.Unlock()
		return
	}
	wasProbe := state.IsProbe
	tier := state.targetTierLocked()
	if wasProbe && tier == TierTmp {
		state.Lock.Unlock()
		return
	}
	state.IsYielding = false
	state.IsProbe = false
	state.IsPrehydrating = true
	if wasProbe {
		state.UpstreamStatus = "Prehydrating"
	}
	key := state.Key
	totalSize := state.TotalSize
	isDiskMat := state.DiskMaterialized
	cm := state.ChunkManager
	atomic.StoreInt64(&state.LastProgressTimeNano, time.Now().UnixNano())
	state.Lock.Unlock()

	app := pm.runtimeApp()
	reg := app.runtimeRegistry()
	if wasProbe {
		if reg != nil {
			reg.UnregisterProbeBuffer(key)
		}
		if !isDiskMat && (cm == nil || !cm.IsRecomposed()) {
			if reg != nil && totalSize > 0 && tier == TierDisk {
				reg.PreEvict(totalSize)
			}
			_ = state.MaterializeDiskFile()
		}
		// Re-check whether a live client promoted or canceled this state while we were materializing.
		state.Lock.Lock()
		stillPrehydrating := state.IsPrehydrating && !state.IsYielding && !state.RangeSet.IsComplete(state.TotalSize)
		state.Lock.Unlock()
		if !stillPrehydrating {
			return
		}
	}

	pm.mu.Lock()
	pm.activePrehydrations[key] = true
	pm.prehydrationsStartedSinceLastPoll++
	pm.mu.Unlock()

	log.Printf("[Prehydration] Resuming yielded file: %s at offset %d", key, state.RangeSet.TotalBytes())
	if cm := state.GetChunkManager(); cm != nil {
		cm.ResumeUploads()
	}
	header := make(http.Header)
	if cfg := app.runtimeConfig(); cfg != nil {
		header.Set("User-Agent", cfg.GetUpstreamUserAgent())
	}
	StartCoordinator(state, header)
}

// OnPriorityUpgrade removes a file from active prehydrations when upgraded to live playback.
func (pm *PrehydrationManager) OnPriorityUpgrade(key string) {
	if pm == nil || key == "" {
		return
	}
	pm.mu.Lock()
	if pm.activePrehydrations[key] {
		delete(pm.activePrehydrations, key)
		if pm.prehydrationsStartedSinceLastPoll > 0 {
			pm.prehydrationsStartedSinceLastPoll--
		}
	}
	pm.mu.Unlock()
}

// OnCancelled removes a file from active prehydrations and releases its slot if manually cancelled.
func (pm *PrehydrationManager) OnCancelled(key string) {
	if pm == nil || key == "" {
		return
	}
	pm.mu.Lock()
	if pm.activePrehydrations[key] {
		delete(pm.activePrehydrations, key)
		if pm.prehydrationsStartedSinceLastPoll > 0 {
			pm.prehydrationsStartedSinceLastPoll--
		}
	}
	pm.mu.Unlock()
}

// OnPlayerPlayback is called when a human viewer confirms playback of an asset
// (crossing MIN_READ_THRESHOLD_BYTES on HIT or graduating past probe on MISS/active hydration).
// It removes the played asset from the prehydration queue and clears NextURLs only on
// upstream predecessor files whose chain included targetURL (allowing forward chain migration
// without wiping unrelated shows, earlier-episode hits, or start/stop/start of the same episode).
func (pm *PrehydrationManager) OnPlayerPlayback(targetURL string, nextURLs []string) {
	if pm == nil {
		return
	}
	key, ext := getCacheKeyAndExt(targetURL)
	cacheFileName := key + ext

	pm.mu.Lock()
	for activeKey := range pm.activePrehydrations {
		if activeKey == cacheFileName || (key != "" && strings.HasPrefix(activeKey, key+".")) {
			delete(pm.activePrehydrations, activeKey)
			if pm.prehydrationsStartedSinceLastPoll > 0 {
				pm.prehydrationsStartedSinceLastPoll--
			}
		}
	}
	for i := len(pm.queue) - 1; i >= 0; i-- {
		tKey, tExt := getCacheKeyAndExt(pm.queue[i].TargetURL)
		if pm.queue[i].TargetURL == targetURL || (tKey != "" && tKey == key && (tExt == ext || tKey+tExt == cacheFileName)) {
			pm.queue = append(pm.queue[:i], pm.queue[i+1:]...)
		}
	}
	pm.mu.Unlock()

	if reg := pm.runtimeApp().runtimeRegistry(); len(nextURLs) > 0 && reg != nil {
		reg.Lock.RLock()
		files := make([]*FileCacheState, 0, len(reg.Files))
		for _, fs := range reg.Files {
			if fs.URL != targetURL && fs.Key != cacheFileName && !(key != "" && strings.HasPrefix(fs.Key, key+".")) {
				files = append(files, fs)
			}
		}
		reg.Lock.RUnlock()

		for _, fs := range files {
			fs.Lock.Lock()
			isPredecessor := false
			for _, queuedNext := range fs.NextURLs {
				if queuedNext == targetURL {
					isPredecessor = true
					break
				}
				nKey, _ := getCacheKeyAndExt(queuedNext)
				if nKey != "" && nKey == key {
					isPredecessor = true
					break
				}
			}
			if isPredecessor {
				fs.NextURLs = nil
			}
			fs.Lock.Unlock()
		}
	}
}

// OnCacheHit is invoked immediately when a player requests an episode that is already 100% on disk.
func (pm *PrehydrationManager) OnCacheHit(currentURL string, nextURLs []string) {
	pm.OnCacheHitWithMeta(currentURL, nextURLs, nil)
}

// OnCacheHitWithMeta triggers next-episode prehydration while propagating inline episode metadata hints.
func (pm *PrehydrationManager) OnCacheHitWithMeta(currentURL string, nextURLs []string, nextMetaHints []VODMetadata) {
	if pm == nil || len(nextURLs) == 0 {
		return
	}
	app := pm.runtimeApp()
	if cfg := app.runtimeConfig(); cfg != nil && cfg.EffectiveStorageBackend() == "tmp" {
		return
	}
	pm.OnPlayerPlayback(currentURL, nextURLs)
	pm.AutoDiscoverDispatcharrURL(currentURL)
	if idx := app.runtimeCacheIndex(); idx != nil {
		idx.TouchChain(nextURLs)
	}
	var headMeta VODMetadata
	var tailMeta []VODMetadata
	if len(nextMetaHints) > 0 {
		headMeta = nextMetaHints[0]
		if len(nextMetaHints) > 1 {
			tailMeta = nextMetaHints[1:]
		}
	}
	pm.EnqueueWithMeta(nextURLs[0], nextURLs[1:], headMeta, tailMeta)
}

// OnHydrationCompleted is called when an upstream download reaches 100% and commits to disk.
func (pm *PrehydrationManager) OnHydrationCompleted(state *FileCacheState) {
	if pm == nil || state == nil {
		return
	}

	state.Lock.Lock()
	next := state.NextURLs
	nextMeta := state.NextMetaHints
	state.NextURLs = nil
	state.NextMetaHints = nil
	key := state.Key
	state.Lock.Unlock()

	pm.mu.Lock()
	delete(pm.activePrehydrations, key)
	if pm.prehydrationsStartedSinceLastPoll > 0 {
		pm.prehydrationsStartedSinceLastPoll--
	}
	pm.mu.Unlock()

	if len(next) > 0 {
		var headMeta VODMetadata
		var tailMeta []VODMetadata
		if len(nextMeta) > 0 {
			headMeta = nextMeta[0]
			if len(nextMeta) > 1 {
				tailMeta = nextMeta[1:]
			}
		}
		log.Printf("[Prehydration] Hydration completed for %s. Scheduling next episode: %s", key, next[0])
		pm.EnqueueWithMeta(next[0], next[1:], headMeta, tailMeta)
	}
}

// OnDownshift is called when the last client disconnects from an incomplete file.
func (pm *PrehydrationManager) OnDownshift(state *FileCacheState) {
	if pm == nil || state == nil {
		return
	}
	app := pm.runtimeApp()
	cfg := app.runtimeConfig()
	if state.GetTargetTier() == TierTmp || (cfg != nil && cfg.EffectiveStorageBackend() == "tmp") || !app.hasHealthyPersistentTier() {
		return
	}

	if !state.IsDiskMaterialized() {
		if reg := app.runtimeRegistry(); reg != nil && state.TotalSize > 0 && state.GetTargetTier() == TierDisk {
			reg.PreEvict(state.TotalSize)
		}
		_ = state.MaterializeDiskFile()
	}

	state.Lock.Lock()
	state.IsPrehydrating = true
	state.LiveHoldUntil = time.Time{}
	state.LiveHoldStartedAt = time.Time{}
	key := state.Key
	targetURL := state.URL
	state.Lock.Unlock()

	log.Printf("[Prehydration] Client disconnected from %s. Downshifting to prehydration mode.", key)

	if pm.ShouldYieldPrehydration(targetURL) {
		pm.YieldState(state, "Capacity tight on client disconnect")
	} else {
		pm.mu.Lock()
		pm.activePrehydrations[key] = true
		pm.prehydrationsStartedSinceLastPoll++
		pm.mu.Unlock()
		state.SetUpstreamStatus("Prehydrating")
	}
}

// isAssetCached checks whether a completed copy already exists in the configured storage backend (local disk or S3).
func isAssetCached(ctx context.Context, cacheFileName, cacheFilePath string) bool {
	return isAssetCachedFor(nil, ctx, cacheFileName, cacheFilePath)
}

func isAssetCachedFor(app *App, ctx context.Context, cacheFileName, cacheFilePath string) bool {
	if storage := app.runtimeStorage(); storage != nil {
		mode := storage.Type()
		if (mode == "disk" && !app.isNASHealthy()) || (mode == "s3" && !app.isS3Healthy()) || (mode == "hybrid" && !app.isNASHealthy() && !app.isS3Healthy()) {
			return false
		}
		_, exists, err := storage.Stat(ctx, cacheFileName)
		if err != nil {
			log.Printf("[Prehydration] Storage Stat error for %s: %v", cacheFileName, err)
			return false
		}
		return exists
	}
	if !app.isNASHealthy() {
		return false
	}
	return FileExists(cacheFilePath)
}

// Enqueue adds an upcoming episode URL to the prehydration queue.
func (pm *PrehydrationManager) Enqueue(targetURL string, nextURLs []string) {
	pm.EnqueueWithMeta(targetURL, nextURLs, VODMetadata{}, nil)
}

// EnqueueWithMeta adds an upcoming episode URL and its aligned metadata hints to the prehydration queue.
func (pm *PrehydrationManager) EnqueueWithMeta(targetURL string, nextURLs []string, metaHint VODMetadata, nextMetaHints []VODMetadata) {
	if pm == nil || targetURL == "" {
		return
	}
	app := pm.runtimeApp()
	cfg := app.runtimeConfig()
	if cfg != nil && cfg.EffectiveStorageBackend() == "tmp" {
		return
	}

	key, ext := getCacheKeyAndExt(targetURL)
	cacheFileName := key + ext
	cacheFilePath := ""
	if cfg == nil || cfg.UsesCacheDir() {
		cacheFilePath = filepath.Join(cfg.GetCacheDir(), cacheFileName)
	}

	if vm := app.runtimeVODMetadata(); vm != nil {
		if HasAnyMetadata(metaHint) {
			vm.SetByCacheKey(cacheFileName, metaHint)
		} else if cached, ok := vm.LookupByKeyOrURL(cacheFileName, targetURL); ok {
			metaHint = cached
		}
		for i, nu := range nextURLs {
			if i < len(nextMetaHints) && HasAnyMetadata(nextMetaHints[i]) {
				nk, ne := getCacheKeyAndExt(nu)
				vm.SetByCacheKey(nk+ne, nextMetaHints[i])
			}
		}
	}

	// If already completed in storage (local disk or S3), chain immediately to the next one!
	if isAssetCachedFor(app, context.Background(), cacheFileName, cacheFilePath) {
		log.Printf("[Prehydration] Episode %s is already cached (Cache HIT). Chaining to next in sequence.", redactUpstreamURL(targetURL))
		if idx := app.runtimeCacheIndex(); idx != nil {
			if HasAnyMetadata(metaHint) {
				idx.ApplyMetadata(cacheFileName, metaHint, HasRichMetadata(metaHint))
			}
			if storage := app.runtimeStorage(); !idx.TouchIfPresent(cacheFileName) && storage != nil {
				if tsb, ok := storage.(TieredStatBackend); ok {
					if sm, tier, exists, err := tsb.StatWithTier(context.Background(), cacheFileName); err == nil && exists && sm != nil {
						idx.RecordAccessForTier(cacheFileName, targetURL, sm.TotalSize, string(tier))
					}
				} else if sm, exists, err := storage.Stat(context.Background(), cacheFileName); err == nil && exists && sm != nil {
					backendTier := IndexTierDisk
					if storage.Type() == "s3" {
						backendTier = IndexTierS3
					}
					idx.RecordAccessForTier(cacheFileName, targetURL, sm.TotalSize, backendTier)
				}
			}
		}
		if len(nextURLs) > 0 {
			var headMeta VODMetadata
			var tailMeta []VODMetadata
			if len(nextMetaHints) > 0 {
				headMeta = nextMetaHints[0]
				if len(nextMetaHints) > 1 {
					tailMeta = nextMetaHints[1:]
				}
			}
			pm.EnqueueWithMeta(nextURLs[0], nextURLs[1:], headMeta, tailMeta)
		}
		return
	}

	pm.mu.Lock()
	// Deduplicate against currently active prehydrations and queued tasks
	for activeKey := range pm.activePrehydrations {
		if activeKey == cacheFileName || (key != "" && strings.HasPrefix(activeKey, key+".")) {
			pm.mu.Unlock()
			return
		}
	}
	for _, task := range pm.queue {
		if task.TargetURL == targetURL {
			if HasAnyMetadata(metaHint) {
				task.MetaHint = MergeVODMetadata(task.MetaHint, metaHint)
			}
			pm.mu.Unlock()
			return
		}
	}

	task := &PrehydrationTask{
		TargetURL:     targetURL,
		NextURLs:      nextURLs,
		MetaHint:      metaHint,
		NextMetaHints: nextMetaHints,
		EnqueuedAt:    time.Now(),
	}
	pm.queue = append(pm.queue, task)
	log.Printf("[Prehydration] Enqueued prehydration task: %s (Queue length: %d)", redactUpstreamURL(targetURL), len(pm.queue))
	pm.mu.Unlock()

	pm.notify()
}

func (pm *PrehydrationManager) notify() {
	select {
	case pm.notifyCh <- struct{}{}:
	default:
	}
}

func (pm *PrehydrationManager) schedulerLoop() {
	for {
		select {
		case <-pm.stopCh:
			return
		case <-pm.notifyCh:
		case <-time.After(2 * time.Second):
		}

		pm.processNextTask()
	}
}

func (pm *PrehydrationManager) processNextTask() {
	// 0a. Expire any 0-socket live session grace holds into prehydration mode
	pm.checkExpiredLiveHolds()

	// 0b. Check if any active prehydration file has stalled for 15 minutes without net-new bytes
	pm.checkZeroProgressSuspension()

	// 1. First, check if any yielded states are ready to resume
	reg := pm.runtimeApp().runtimeRegistry()
	if reg == nil {
		return
	}
	reg.Lock.RLock()
	files := make([]*FileCacheState, 0, len(reg.Files))
	for _, fs := range reg.Files {
		files = append(files, fs)
	}
	reg.Lock.RUnlock()

	var yieldedCandidates []*FileCacheState
	for _, fs := range files {
		fs.Lock.Lock()
		eligible := !fs.IsProbe && fs.IsYielding && len(fs.Clients) == 0 && time.Now().After(fs.YieldCooldownUntil)
		tier := fs.targetTierLocked()
		fs.Lock.Unlock()
		if eligible && !pm.IsTierUnderContention(string(tier)) {
			yieldedCandidates = append(yieldedCandidates, fs)
		}
	}

	// Sort yielded candidates by completion percentage descending (highest completion resumes first)
	sort.Slice(yieldedCandidates, func(i, j int) bool {
		var pctI, pctJ float64
		if yieldedCandidates[i].TotalSize > 0 {
			pctI = float64(yieldedCandidates[i].RangeSet.TotalBytes()) / float64(yieldedCandidates[i].TotalSize)
		}
		if yieldedCandidates[j].TotalSize > 0 {
			pctJ = float64(yieldedCandidates[j].RangeSet.TotalBytes()) / float64(yieldedCandidates[j].TotalSize)
		}
		return pctI > pctJ
	})

	for _, fs := range yieldedCandidates {
		if !pm.CanStartPrehydration(fs.URL) {
			break
		}
		pm.ResumeState(fs)
	}

	// 2. Pop next queued tasks as long as capacity permits
	for {
		now := time.Now()
		pm.mu.Lock()
		readyIdx := -1
		for i, t := range pm.queue {
			if t.NotBefore.IsZero() || now.After(t.NotBefore) {
				readyIdx = i
				break
			}
		}
		if readyIdx == -1 {
			pm.mu.Unlock()
			break
		}
		task := pm.queue[readyIdx]
		pm.mu.Unlock()

		if !pm.CanStartPrehydration(task.TargetURL) {
			break
		}

		pm.mu.Lock()
		removed := false
		for i, t := range pm.queue {
			if t == task {
				pm.queue = append(pm.queue[:i], pm.queue[i+1:]...)
				removed = true
				break
			}
		}
		pm.mu.Unlock()

		if !removed {
			continue
		}

		pm.executePrehydration(task)
	}
}

func (pm *PrehydrationManager) executePrehydration(task *PrehydrationTask) {
	app := pm.runtimeApp()
	cfg := app.runtimeConfig()
	reg := app.runtimeRegistry()
	if cfg != nil && cfg.EffectiveStorageBackend() == "tmp" {
		return
	}
	if reg == nil {
		return
	}
	targetURL := task.TargetURL
	key, ext := getCacheKeyAndExt(targetURL)
	cacheFileName := key + ext
	cacheFilePath := ""
	if cfg == nil || cfg.UsesCacheDir() {
		cacheFilePath = filepath.Join(cfg.GetCacheDir(), cacheFileName)
	}

	if isAssetCachedFor(app, context.Background(), cacheFileName, cacheFilePath) {
		if len(task.NextURLs) > 0 {
			var headMeta VODMetadata
			var tailMeta []VODMetadata
			if len(task.NextMetaHints) > 0 {
				headMeta = task.NextMetaHints[0]
				if len(task.NextMetaHints) > 1 {
					tailMeta = task.NextMetaHints[1:]
				}
			}
			pm.EnqueueWithMeta(task.NextURLs[0], task.NextURLs[1:], headMeta, tailMeta)
		}
		return
	}

	reg.Lock.Lock()
	state, exists := reg.Files[cacheFileName]
	if exists {
		reg.Lock.Unlock()
		state.Lock.Lock()
		if state.IsYielding {
			if len(state.NextURLs) == 0 && len(task.NextURLs) > 0 {
				state.NextURLs = append([]string(nil), task.NextURLs...)
				state.NextMetaHints = append([]VODMetadata(nil), task.NextMetaHints...)
			}
			if HasAnyMetadata(task.MetaHint) {
				state.MetaHint = MergeVODMetadata(state.MetaHint, task.MetaHint)
			}
			state.Lock.Unlock()
			pm.ResumeState(state)
			return
		}
		state.Lock.Unlock()
		return
	}
	reg.Lock.Unlock()

	// Tentatively record prehydration slot to protect provider capacity during probe
	pm.mu.Lock()
	pm.prehydrationsStartedSinceLastPoll++
	pm.mu.Unlock()

	// Probe upstream for headers (governed by transport response header timeout)
	header := make(http.Header)
	if cfg != nil {
		header.Set("User-Agent", cfg.GetUpstreamUserAgent())
	}

	log.Printf("[Prehydration] Probing upstream for upcoming episode: %s", redactUpstreamURL(targetURL))
	probeRes, err := probeUpstreamDetailedForApp(app, context.Background(), targetURL, header, nil)
	totalSize, contentType, etag, lastMod := probeRes.TotalSize, probeRes.ContentType, probeRes.ETag, probeRes.LastModified
	if err != nil || totalSize <= 0 {
		pm.mu.Lock()
		if pm.prehydrationsStartedSinceLastPoll > 0 {
			pm.prehydrationsStartedSinceLastPoll--
		}
		pm.mu.Unlock()

		log.Printf("[Prehydration] Probe error for %s (size=%d, err=%v). Deferring without registering hydration card or blocking live clients.", redactUpstreamURL(targetURL), totalSize, err)
		// Do NOT record FailedProbe tombstone and do NOT register a TotalSize=0 card in registry Files.
		// Re-queue transient probe failures with backoff so they retry quietly when capacity/upstream recovers.
		if !isPermanentProbeError(err) && task.ProbeAttempts < 5 {
			backoff := 30 * time.Second
			if cfg != nil {
				backoff = cfg.GetPrehydrateYieldBackoff()
			}
			task.ProbeAttempts++
			task.NotBefore = time.Now().Add(backoff)
			pm.mu.Lock()
			alreadyQueued := false
			for _, t := range pm.queue {
				if t.TargetURL == targetURL {
					alreadyQueued = true
					break
				}
			}
			if !alreadyQueued {
				pm.queue = append(pm.queue, task)
			}
			pm.mu.Unlock()
		}
		return
	}

	if contentType == "" || strings.HasPrefix(strings.ToLower(contentType), "text/html") || contentType == "application/octet-stream" {
		contentType = getMimeTypeByExt(ext)
	}

	partPath := filepath.Join(cfg.GetTmpDir(), cacheFileName+".part")
	metaPath := ""
	if cfg == nil || cfg.UsesCacheDir() {
		metaPath = cacheFilePath + ".json"
	}

	state = NewFileCacheStateForApp(app, cacheFileName, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod, totalSize, "prehydrate", task.MetaHint)
	if probeRes.IsStatelessProxy {
		state.MarkStatelessDispatcharrProxy()
	}
	if len(probeRes.FailedProfileIDs) > 0 {
		state.SetProbeFailedProfileIDs(probeRes.FailedProfileIDs)
	}
	if state.GetTargetTier() == TierTmp {
		pm.mu.Lock()
		if pm.prehydrationsStartedSinceLastPoll > 0 {
			pm.prehydrationsStartedSinceLastPoll--
		}
		pm.mu.Unlock()
		log.Printf("[Prehydration] Skipping prehydration for %s: routed to ephemeral TierTmp", cacheFileName)
		return
	}
	if state.GetTargetTier() == TierDisk && reg != nil {
		reg.PreEvict(totalSize)
	}

	reg.Lock.Lock()
	if existing, exists := reg.Files[cacheFileName]; exists && existing != nil {
		reg.Lock.Unlock()
		pm.mu.Lock()
		if pm.prehydrationsStartedSinceLastPoll > 0 {
			pm.prehydrationsStartedSinceLastPoll--
		}
		pm.mu.Unlock()
		return
	}
	state.IsPrehydrating = true
	state.IsYielding = false
	state.OriginSource = "prehydrate"
	state.NextURLs = task.NextURLs
	state.NextMetaHints = task.NextMetaHints
	if HasAnyMetadata(task.MetaHint) {
		state.MetaHint = MergeVODMetadata(state.MetaHint, task.MetaHint)
	}
	reg.Files[cacheFileName] = state
	reg.Lock.Unlock()

	pm.mu.Lock()
	pm.activePrehydrations[cacheFileName] = true
	pm.mu.Unlock()

	log.Printf("[Prehydration] Starting background prehydration worker for %s (dynamic capacity pacing, no TailPrefetch)", cacheFileName)
	StartCoordinator(state, header)
}
