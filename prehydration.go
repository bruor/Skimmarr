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
	stopCh                            chan struct{}
	notifyCh                          chan struct{}
	pollCh                            chan struct{}
	bgWg                              sync.WaitGroup
}

var GlobalPrehydrationManager *PrehydrationManager
var prehydrationOnce sync.Once

func InitPrehydrationManager() {
	prehydrationOnce.Do(func() {
		GlobalPrehydrationManager = &PrehydrationManager{
			activePrehydrations: make(map[string]bool),
			tierContentionUntil: make(map[string]time.Time),
			stopCh:              make(chan struct{}),
			notifyCh:            make(chan struct{}, 10),
			pollCh:              make(chan struct{}, 1),
		}
		GlobalPrehydrationManager.bgWg.Add(2)
		go func() {
			defer GlobalPrehydrationManager.bgWg.Done()
			GlobalPrehydrationManager.pollLoop()
		}()
		go func() {
			defer GlobalPrehydrationManager.bgWg.Done()
			GlobalPrehydrationManager.schedulerLoop()
		}()
	})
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
	select {
	case <-pm.stopCh:
	default:
		close(pm.stopCh)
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
	if GlobalConfig != nil && strings.TrimSpace(GlobalConfig.GetDispatcharrURL()) != "" {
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
		if idx := getGlobalCacheIndex(); idx != nil {
			storage := GlobalStorage
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				idx.BackfillMetadata(ctx, storage, false)
			}()
		}
	}
}

func (pm *PrehydrationManager) getEffectiveDispatcharrURL() string {
	if GlobalConfig != nil {
		explicit := strings.TrimRight(strings.TrimSpace(GlobalConfig.GetDispatcharrURL()), "/")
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

	resp, err := http.DefaultClient.Do(req)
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

	pm.mu.Lock()
	pm.latestCapacity = &report
	pm.prehydrationsStartedSinceLastPoll = 0
	pm.mu.Unlock()

	// Check if active prehydrations need to yield due to live streams taking reserved slots
	pm.checkYieldConditions()

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
}

func (pm *PrehydrationManager) pollLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	// Initial check on boot
	pm.pollCapacityOnce()

	for {
		interval := 5 * time.Second
		if GlobalConfig != nil {
			interval = GlobalConfig.GetDispatcharrPollInterval()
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
	pm.PauseForStorageOutageWith(GlobalConfig, GlobalStorage, GlobalRegistry)
}

// PauseForStorageOutageWith yields active background prehydrations using caller-captured references.
func (pm *PrehydrationManager) PauseForStorageOutageWith(cfg *Config, storage StorageBackend, reg *CacheRegistry) {
	if pm == nil || HasHealthyPersistentTier(cfg, storage) {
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
	backoff := 30 * time.Second
	if GlobalConfig != nil {
		backoff = GlobalConfig.GetPrehydrateYieldBackoff()
	}

	pm.mu.Lock()
	if pm.tierContentionUntil == nil {
		pm.tierContentionUntil = make(map[string]time.Time)
	}
	pm.tierContentionUntil[norm] = time.Now().Add(backoff)
	pm.mu.Unlock()

	reg := GlobalRegistry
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
	if GlobalConfig != nil && !GlobalConfig.GetEnableEpisodePrehydration() {
		return false
	}
	if !HasHealthyPersistentTier(GlobalConfig, GlobalStorage) {
		return false
	}
	if pm.IsTierUnderContention("") {
		return false
	}
	if GlobalConfig != nil {
		switch GlobalConfig.EffectiveStorageBackend() {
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

	return canAcquireUpstreamSlotWithPM(SlotPriorityPrehydration, targetURL, pm)
}

// ShouldYieldPrehydration checks if live streams have encroached on the capacity reservation.
// Because the running prehydration worker is already counted in active_streams, available represents
// the remaining live headroom. Yield when available < reservation AND active human playback exists.
func (pm *PrehydrationManager) ShouldYieldPrehydration(targetURL string) bool {
	view := snapshotUpstreamCapacityFromPM(targetURL, pm)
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

	if !hasActivePlayback && GlobalRegistry != nil {
		GlobalRegistry.Lock.RLock()
		for _, fs := range GlobalRegistry.Files {
			fs.Lock.Lock()
			if len(fs.Clients) > 0 {
				hasActivePlayback = true
			}
			fs.Lock.Unlock()
			if hasActivePlayback {
				break
			}
		}
		GlobalRegistry.Lock.RUnlock()
	}

	return hasActivePlayback
}

// checkYieldConditions is called on every capacity poll to yield active prehydration workers if live streams started.
func (pm *PrehydrationManager) checkYieldConditions() {
	view := snapshotUpstreamCapacityFromPM("", pm)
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
	GlobalRegistry.Lock.RLock()
	files := make([]*FileCacheState, 0, len(GlobalRegistry.Files))
	for _, fs := range GlobalRegistry.Files {
		files = append(files, fs)
	}
	GlobalRegistry.Lock.RUnlock()

	hasActiveVODPlayback := false
	type graceHeldCandidate struct {
		fs        *FileCacheState
		holdUntil time.Time
	}
	var prehydratingFiles []*FileCacheState
	var graceHeldFiles []graceHeldCandidate
	for _, fs := range files {
		fs.Lock.Lock()
		if len(fs.Clients) > 0 {
			hasActiveVODPlayback = true
		} else if fs.IsPrehydrating && len(fs.Clients) == 0 && !fs.IsYielding && !fs.IsCommitting && fs.WriterActive {
			prehydratingFiles = append(prehydratingFiles, fs)
		} else if !fs.IsPrehydrating && !fs.IsProbe && len(fs.Clients) == 0 && !fs.IsYielding && !fs.IsCommitting && fs.WriterActive && !fs.LiveHoldUntil.IsZero() {
			graceHeldFiles = append(graceHeldFiles, graceHeldCandidate{fs: fs, holdUntil: fs.LiveHoldUntil})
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
	sort.Slice(prehydratingFiles, func(i, j int) bool {
		progI := atomic.LoadInt64(&prehydratingFiles[i].LastProgressTimeNano)
		progJ := atomic.LoadInt64(&prehydratingFiles[j].LastProgressTimeNano)

		diff := progI - progJ
		if diff < -int64(3*time.Second) {
			return true // i has older progress -> yields first
		}
		if diff > int64(3*time.Second) {
			return false // j has older progress -> yields first
		}

		var pctI, pctJ float64
		if prehydratingFiles[i].TotalSize > 0 {
			pctI = float64(prehydratingFiles[i].RangeSet.TotalBytes()) / float64(prehydratingFiles[i].TotalSize)
		}
		if prehydratingFiles[j].TotalSize > 0 {
			pctJ = float64(prehydratingFiles[j].RangeSet.TotalBytes()) / float64(prehydratingFiles[j].TotalSize)
		}
		return pctI < pctJ
	})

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
		sort.Slice(graceHeldFiles, func(i, j int) bool {
			if !graceHeldFiles[i].holdUntil.Equal(graceHeldFiles[j].holdUntil) {
				return graceHeldFiles[i].holdUntil.Before(graceHeldFiles[j].holdUntil)
			}
			return graceHeldFiles[i].fs.Key < graceHeldFiles[j].fs.Key
		})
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
	if pm == nil || GlobalRegistry == nil {
		return
	}

	GlobalRegistry.Lock.RLock()
	files := make([]*FileCacheState, 0, len(GlobalRegistry.Files))
	for _, fs := range GlobalRegistry.Files {
		files = append(files, fs)
	}
	GlobalRegistry.Lock.RUnlock()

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
			getGraceTelemetry().RecordLiveHydrationExpired()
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
	GlobalRegistry.Lock.RLock()
	files := make([]*FileCacheState, 0, len(GlobalRegistry.Files))
	for _, fs := range GlobalRegistry.Files {
		files = append(files, fs)
	}
	GlobalRegistry.Lock.RUnlock()

	timeout := zeroProgressSuspensionTimeout
	if timeout == defaultStallAbandonTimeout && GlobalConfig != nil {
		timeout = GlobalConfig.GetStallAbandonTimeout()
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

			if GlobalRegistry != nil {
				GlobalRegistry.UnregisterProbeBuffer(key)
				GlobalRegistry.Lock.Lock()
				if existingState, exists := GlobalRegistry.Files[key]; exists && existingState == fs {
					delete(GlobalRegistry.Files, key)
				}
				GlobalRegistry.Lock.Unlock()
			}

			if GlobalLogBroker != nil {
				go GlobalLogBroker.BroadcastStateUpdate()
			}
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

	if gapCount > 0 {
		getDeadZoneTelemetry().RecordGapAbandoned(targetURL, gapCount)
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
	if state.cleanupDone.CompareAndSwap(false, true) {
		state.recordAbandonOnce(abandonOrigin, state.abandonedBytes(), abandonMeta)
		if partPath != "" {
			_ = os.Remove(partPath)
		}
		if metaPath != "" {
			_ = os.Remove(metaPath)
		}
		releaseAccountedCacheBytes(state)
		triggerAsyncTargetCleanup(cmToClose, GlobalStorage, key, "[Prehydration]")
	}

	if GlobalRegistry != nil {
		var purgedPlaybackEnds []*playbackEndEvent
		GlobalRegistry.Lock.Lock()
		if cur, exists := GlobalRegistry.Files[key]; exists && (cur == state || cur == nil) {
			delete(GlobalRegistry.Files, key)
			purgedPlaybackEnds = GlobalRegistry.purgeIdleSessionsForKeyLocked(key)
		}
		GlobalRegistry.Lock.Unlock()
		for _, pe := range purgedPlaybackEnds {
			recordPlaybackEndEvent(pe)
		}
	}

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

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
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
	backoff := 30 * time.Second
	if GlobalConfig != nil {
		backoff = GlobalConfig.GetPrehydrateYieldBackoff()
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
		getGraceTelemetry().RecordLiveHydrationPreempted()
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

	if GlobalLogBroker != nil {
		go GlobalLogBroker.BroadcastStateUpdate()
	}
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

	if wasProbe {
		if GlobalRegistry != nil {
			GlobalRegistry.UnregisterProbeBuffer(key)
		}
		if !isDiskMat && (cm == nil || !cm.IsRecomposed()) {
			if GlobalRegistry != nil && totalSize > 0 && tier == TierDisk {
				GlobalRegistry.PreEvict(totalSize)
			}
			_ = state.MaterializeDiskFile()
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
	header.Set("User-Agent", GlobalConfig.GetUpstreamUserAgent())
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

	if len(nextURLs) > 0 && GlobalRegistry != nil {
		GlobalRegistry.Lock.RLock()
		files := make([]*FileCacheState, 0, len(GlobalRegistry.Files))
		for _, fs := range GlobalRegistry.Files {
			if fs.URL != targetURL && fs.Key != cacheFileName && !(key != "" && strings.HasPrefix(fs.Key, key+".")) {
				files = append(files, fs)
			}
		}
		GlobalRegistry.Lock.RUnlock()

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
	if GlobalConfig != nil && GlobalConfig.EffectiveStorageBackend() == "tmp" {
		return
	}
	pm.OnPlayerPlayback(currentURL, nextURLs)
	pm.AutoDiscoverDispatcharrURL(currentURL)
	if idx := getGlobalCacheIndex(); idx != nil {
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
	if state.GetTargetTier() == TierTmp || (GlobalConfig != nil && GlobalConfig.EffectiveStorageBackend() == "tmp") || !HasHealthyPersistentTier(GlobalConfig, GlobalStorage) {
		return
	}

	if !state.IsDiskMaterialized() {
		if GlobalRegistry != nil && state.TotalSize > 0 && state.GetTargetTier() == TierDisk {
			GlobalRegistry.PreEvict(state.TotalSize)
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
	if GlobalStorage != nil {
		mode := GlobalStorage.Type()
		if (mode == "disk" && !IsNASHealthy()) || (mode == "s3" && !IsS3Healthy()) || (mode == "hybrid" && !IsNASHealthy() && !IsS3Healthy()) {
			return false
		}
		_, exists, err := GlobalStorage.Stat(ctx, cacheFileName)
		if err != nil {
			log.Printf("[Prehydration] Storage Stat error for %s: %v", cacheFileName, err)
			return false
		}
		return exists
	}
	if !IsNASHealthy() {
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
	if GlobalConfig != nil && GlobalConfig.EffectiveStorageBackend() == "tmp" {
		return
	}

	key, ext := getCacheKeyAndExt(targetURL)
	cacheFileName := key + ext
	cacheFilePath := ""
	if GlobalConfig == nil || GlobalConfig.UsesCacheDir() {
		cacheFilePath = filepath.Join(GlobalConfig.GetCacheDir(), cacheFileName)
	}

	if GlobalVODMetadataCache != nil {
		if HasAnyMetadata(metaHint) {
			GlobalVODMetadataCache.SetByCacheKey(cacheFileName, metaHint)
		} else if cached, ok := GlobalVODMetadataCache.LookupByKeyOrURL(cacheFileName, targetURL); ok {
			metaHint = cached
		}
		for i, nu := range nextURLs {
			if i < len(nextMetaHints) && HasAnyMetadata(nextMetaHints[i]) {
				nk, ne := getCacheKeyAndExt(nu)
				GlobalVODMetadataCache.SetByCacheKey(nk+ne, nextMetaHints[i])
			}
		}
	}

	// If already completed in storage (local disk or S3), chain immediately to the next one!
	if isAssetCached(context.Background(), cacheFileName, cacheFilePath) {
		log.Printf("[Prehydration] Episode %s is already cached (Cache HIT). Chaining to next in sequence.", redactUpstreamURL(targetURL))
		if idx := getGlobalCacheIndex(); idx != nil {
			if HasAnyMetadata(metaHint) {
				idx.ApplyMetadata(cacheFileName, metaHint, HasRichMetadata(metaHint))
			}
			if !idx.TouchIfPresent(cacheFileName) && GlobalStorage != nil {
				if tsb, ok := GlobalStorage.(TieredStatBackend); ok {
					if sm, tier, exists, err := tsb.StatWithTier(context.Background(), cacheFileName); err == nil && exists && sm != nil {
						idx.RecordAccessForTier(cacheFileName, targetURL, sm.TotalSize, string(tier))
					}
				} else if sm, exists, err := GlobalStorage.Stat(context.Background(), cacheFileName); err == nil && exists && sm != nil {
					backendTier := IndexTierDisk
					if GlobalStorage.Type() == "s3" {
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
	GlobalRegistry.Lock.RLock()
	files := make([]*FileCacheState, 0, len(GlobalRegistry.Files))
	for _, fs := range GlobalRegistry.Files {
		files = append(files, fs)
	}
	GlobalRegistry.Lock.RUnlock()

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
	if GlobalConfig != nil && GlobalConfig.EffectiveStorageBackend() == "tmp" {
		return
	}
	targetURL := task.TargetURL
	key, ext := getCacheKeyAndExt(targetURL)
	cacheFileName := key + ext
	cacheFilePath := ""
	if GlobalConfig == nil || GlobalConfig.UsesCacheDir() {
		cacheFilePath = filepath.Join(GlobalConfig.GetCacheDir(), cacheFileName)
	}

	if isAssetCached(context.Background(), cacheFileName, cacheFilePath) {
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

	GlobalRegistry.Lock.Lock()
	state, exists := GlobalRegistry.Files[cacheFileName]
	if exists {
		GlobalRegistry.Lock.Unlock()
		state.Lock.Lock()
		if state.IsYielding {
			state.Lock.Unlock()
			pm.ResumeState(state)
			return
		}
		state.Lock.Unlock()
		return
	}
	GlobalRegistry.Lock.Unlock()

	// Tentatively record prehydration slot to protect provider capacity during probe
	pm.mu.Lock()
	pm.prehydrationsStartedSinceLastPoll++
	pm.mu.Unlock()

	// Probe upstream for headers (governed by transport response header timeout)
	header := make(http.Header)
	header.Set("User-Agent", GlobalConfig.GetUpstreamUserAgent())

	log.Printf("[Prehydration] Probing upstream for upcoming episode: %s", redactUpstreamURL(targetURL))
	probeRes, err := probeUpstreamDetailed(context.Background(), targetURL, header, nil)
	totalSize, contentType, etag, lastMod := probeRes.TotalSize, probeRes.ContentType, probeRes.ETag, probeRes.LastModified
	if err != nil || totalSize <= 0 {
		pm.mu.Lock()
		if pm.prehydrationsStartedSinceLastPoll > 0 {
			pm.prehydrationsStartedSinceLastPoll--
		}
		pm.mu.Unlock()

		log.Printf("[Prehydration] Probe error for %s (size=%d, err=%v). Deferring without registering hydration card or blocking live clients.", redactUpstreamURL(targetURL), totalSize, err)
		// Do NOT record FailedProbe tombstone and do NOT register a TotalSize=0 card in GlobalRegistry.Files.
		// Re-queue transient probe failures with backoff so they retry quietly when capacity/upstream recovers.
		if !isPermanentProbeError(err) && task.ProbeAttempts < 5 {
			backoff := 30 * time.Second
			if GlobalConfig != nil {
				backoff = GlobalConfig.GetPrehydrateYieldBackoff()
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

	partPath := filepath.Join(GlobalConfig.GetTmpDir(), cacheFileName+".part")
	metaPath := ""
	if GlobalConfig == nil || GlobalConfig.UsesCacheDir() {
		metaPath = cacheFilePath + ".json"
	}

	state = NewFileCacheStateWithMeta(cacheFileName, targetURL, cacheFilePath, partPath, metaPath, contentType, etag, lastMod, totalSize, "prehydrate", task.MetaHint)
	if probeRes.IsStatelessProxy {
		state.MarkStatelessDispatcharrProxy()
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
	if state.GetTargetTier() == TierDisk && GlobalRegistry != nil {
		GlobalRegistry.PreEvict(totalSize)
	}

	GlobalRegistry.Lock.Lock()
	if existing, exists := GlobalRegistry.Files[cacheFileName]; exists && existing != nil {
		GlobalRegistry.Lock.Unlock()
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
	GlobalRegistry.Files[cacheFileName] = state
	GlobalRegistry.Lock.Unlock()

	pm.mu.Lock()
	pm.activePrehydrations[cacheFileName] = true
	pm.mu.Unlock()

	log.Printf("[Prehydration] Starting background prehydration worker for %s (dynamic capacity pacing, no TailPrefetch)", cacheFileName)
	StartCoordinator(state, header)
}
