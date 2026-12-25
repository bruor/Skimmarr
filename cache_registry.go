package main

import (
	"context"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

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
	Lock                 sync.RWMutex
	hybridAdmitMu        sync.Mutex
	Files                map[string]*FileCacheState
	Connections          map[string]*ClientConnection
	Sessions             map[string]*ClientSession
	FailedProbes         map[string]failedProbeEntry
	probeLRU             []string
	TotalCacheSize       int64
	sizeMu               sync.Mutex // strict leaf lock guarding TotalCacheSize & AccountedCacheBytes updates
	diskMutationGen      atomic.Uint64
	activeDiskCommits    atomic.Int32
	MaxObservedSpeed     int64
	Evicting             bool
	pendingEvict         bool
	lastProbeTime             int64
	lastTmpProactiveCheckNano atomic.Int64
	lastTmpReclaimNano        atomic.Int64
	deferredCacheDirScan      atomic.Bool
	diskFreeBytes             atomic.Uint64
	tmpDiskFreeBytes          atomic.Uint64
	syncGlobalDiskFree        atomic.Bool
	cfg                       *Config
	boundCfg                  atomic.Pointer[Config]
	app                       atomic.Pointer[App]
	stopCh                    chan struct{}
	stopOnce                  sync.Once
	wg                        sync.WaitGroup
}

// BindApp wires this CacheRegistry to an owning App runtime.
func (r *CacheRegistry) BindApp(app *App) {
	if r == nil {
		return
	}
	r.app.Store(app)
	if app != nil && app.Config != nil {
		r.boundCfg.Store(app.Config)
	}
}

func (r *CacheRegistry) runtimeApp() *App {
	if r == nil {
		return nil
	}
	return r.app.Load()
}

func (r *CacheRegistry) runtimeConfig() *Config {
	if r != nil {
		if r.cfg != nil {
			return r.cfg
		}
		if cfg := r.boundCfg.Load(); cfg != nil {
			return cfg
		}
	}
	return r.runtimeApp().runtimeConfig()
}

func (r *CacheRegistry) DiskFreeBytes() uint64 {
	if r != nil {
		if v := r.diskFreeBytes.Load(); v > 0 || r.app.Load() != nil {
			return v
		}
	}
	return atomic.LoadUint64(&GlobalDiskFreeBytes)
}

func (r *CacheRegistry) TmpDiskFreeBytes() uint64 {
	if r != nil {
		if v := r.tmpDiskFreeBytes.Load(); v > 0 || r.app.Load() != nil {
			return v
		}
	}
	return atomic.LoadUint64(&GlobalTmpDiskFreeBytes)
}

func (r *CacheRegistry) setDiskFreeBytes(v uint64) {
	if r != nil {
		r.diskFreeBytes.Store(v)
		if r.app.Load() == nil || r.syncGlobalDiskFree.Load() {
			atomic.StoreUint64(&GlobalDiskFreeBytes, v)
		}
		return
	}
	atomic.StoreUint64(&GlobalDiskFreeBytes, v)
}

func (r *CacheRegistry) setTmpDiskFreeBytes(v uint64) {
	if r != nil {
		r.tmpDiskFreeBytes.Store(v)
		if r.app.Load() == nil || r.syncGlobalDiskFree.Load() {
			atomic.StoreUint64(&GlobalTmpDiskFreeBytes, v)
		}
		return
	}
	atomic.StoreUint64(&GlobalTmpDiskFreeBytes, v)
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

// CanProbeTmpPressure returns true at most once per second so hot-path scratch
// budget checks perform zero extra disk-free syscalls between ticks.
func (r *CacheRegistry) CanProbeTmpPressure() bool {
	if r == nil {
		return false
	}
	now := time.Now().UnixNano()
	prev := r.lastTmpProactiveCheckNano.Load()
	if prev > 0 && now-prev < int64(time.Second) {
		return false
	}
	return r.lastTmpProactiveCheckNano.CompareAndSwap(prev, now)
}

func (r *CacheRegistry) IsProbeActive() bool {
	if r.runtimeApp().inFlightProbesCount() > 0 {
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

func newCacheRegistryBase(cfg *Config) *CacheRegistry {
	return &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
		probeLRU:     make([]string, 0, 128),
		cfg:          cfg,
		stopCh:       make(chan struct{}),
	}
}

// initRegistryAndIndex initializes StorageHealth, StorageTopology, CacheRegistry,
// CacheIndex, and HybridDemoter directly onto a in exact boot dependency order
// without mutating package-level Global* variables.
func (a *App) initRegistryAndIndex(customHM *StorageHealthMonitor) {
	if a == nil {
		return
	}
	cfg := a.Config

	// Start StorageHealthMonitor and run a bounded bootstrap probe BEFORE
	// topology detection and LoadExistingCache so a hung/offline NAS cannot stall boot.
	if cfg != nil {
		hm := customHM
		if hm == nil {
			hm = NewStorageHealthMonitor(cfg, a.Storage)
		}
		a.StorageHealth = hm
		hm.BindApp(a)
		_ = hm.ProbeNASBootstrap(context.Background())
		hm.Start()
	}

	if cfg != nil {
		a.initStorageTopology()
	}

	reg := newCacheRegistryBase(cfg)
	a.Registry = reg
	// Bind before LoadExistingCache and background monitors so every read resolves through a.
	a.BindSubsystems()

	reg.LoadExistingCache()

	if cfg != nil {
		if tmpSpace, err := GetDiskFreeSpace(cfg.GetTmpDir()); err == nil {
			reg.setTmpDiskFreeBytes(tmpSpace)
		}
		if cfg.UsesCacheDir() {
			if a.isNASHealthy() {
				space, _ := GetDiskFreeSpace(cfg.GetCacheDir())
				reg.setDiskFreeBytes(space)
			}
		} else {
			space, _ := GetDiskFreeSpace(cfg.GetTmpDir())
			reg.setDiskFreeBytes(space)
		}
	}

	reg.wg.Add(2)
	go reg.startDiskFreeMonitor(cfg)
	go reg.startSpeedMonitor()

	if a.Storage != nil && a.Storage.Type() != "tmp" {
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
			if normLegacy != "" && normLegacy != "none" && normLegacy != "off" && normLegacy != "disabled" && a.isNASHealthy() {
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
		idx.BindApp(a)
		if err := idx.Load(); err != nil {
			log.Printf("[CacheIndex] Warning: Failed to load %s: %v", indexPath, err)
		}
		a.CacheIndex = idx
		idx.StartBackgroundLoops(a.Storage, reg)

		if tb, ok := a.Storage.(*TieredStorageBackend); ok {
			demoter := NewHybridDemoter(tb, idx, reg, cfg)
			demoter.BindApp(a)
			a.HybridDemoter = demoter
		}
		a.BindSubsystems()
	}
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
	GlobalRegistry.syncGlobalDiskFree.Store(true)

	GlobalRegistry.LoadExistingCache()

	// Initial population of disk free space
	if cfg != nil {
		if tmpSpace, err := GetDiskFreeSpace(cfg.GetTmpDir()); err == nil {
			GlobalRegistry.setTmpDiskFreeBytes(tmpSpace)
		}
		if cfg.UsesCacheDir() {
			if IsNASHealthy() {
				space, _ := GetDiskFreeSpace(cfg.GetCacheDir())
				GlobalRegistry.setDiskFreeBytes(space)
			}
		} else {
			space, _ := GetDiskFreeSpace(cfg.GetTmpDir())
			GlobalRegistry.setDiskFreeBytes(space)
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
	if cfg := r.runtimeConfig(); cfg != nil {
		maxProbes = cfg.GetMaxProbeBuffers()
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
		releaseAccountedCacheBytes(state)
		_ = os.Remove(partPath)
		_ = os.Remove(metaPath)
		log.Printf("[Probe] Evicted oldest probe buffer %s (capacity %d exceeded)", evictKeys[i], maxProbes)
	}

	if len(toEvict) > 0 {
		r.runtimeApp().notifyStateUpdate()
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
			app := r.runtimeApp()
			usesCacheDir := cfg.UsesCacheDir()
			if tmpSpace, terr := GetDiskFreeSpace(cfg.GetTmpDir()); terr == nil {
				r.setTmpDiskFreeBytes(tmpSpace)
			}
			diskDir := cfg.GetTmpDir()
			if usesCacheDir {
				diskDir = cfg.GetCacheDir()
			}
			if !(usesCacheDir && !app.isNASHealthy()) {
				space, err := queryDiskFreeSpace(diskDir)
				if err == nil {
					r.setDiskFreeBytes(space)
					if usesCacheDir {
						minFree := EffectiveCacheMinDiskFreeBytes(cfg, r.runtimeApp().runtimeStorageTopology())
						if minFree > 0 && space < uint64(minFree) {
							r.PreEvict(0)
						}
					}
				}
			}
			if cfg.EffectiveStorageBackend() == "hybrid" {
				if demoter := app.runtimeHybridDemoter(); demoter != nil && demoter.registry == r {
					demoter.TriggerLifecycleScan()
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

	if shouldBroadcast {
		r.runtimeApp().notifyStateUpdate()
	}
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
	cfg := r.runtimeConfig()
	if cfg == nil || !cfg.UsesCacheDir() || !r.runtimeApp().isNASHealthy() {
		return
	}
	r.Lock.Lock()
	totalSize := r.scanCacheDirLocked(cfg.GetCacheDir())
	r.sizeMu.Lock()
	atomic.StoreInt64(&r.TotalCacheSize, totalSize)
	r.diskMutationGen.Add(1)
	r.sizeMu.Unlock()
	r.Lock.Unlock()
	log.Printf("[Registry] Deferred CACHE_DIR scan complete after NAS recovery. Cache Size: %.2f GB",
		float64(totalSize)/(1024*1024*1024))
}

// LoadExistingCache runs once at startup to calculate initial cache size
// and delete any dangling scratch/staging files from previous runs.
func (r *CacheRegistry) LoadExistingCache() {
	r.Lock.Lock()
	defer r.Lock.Unlock()

	cfg := r.runtimeConfig()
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
		if r.runtimeApp().isNASHealthy() {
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

	r.sizeMu.Lock()
	atomic.StoreInt64(&r.TotalCacheSize, totalSize)
	r.diskMutationGen.Add(1)
	r.sizeMu.Unlock()
	log.Printf("[Registry] Scan complete. Initial Cache Size: %.2f GB (UsesCacheDir=%v)",
		float64(totalSize)/(1024*1024*1024), usesCacheDir)
}

// DiskMutationGen returns the monotonic generation counter bumped on local committed-disk mutations.
func (r *CacheRegistry) DiskMutationGen() uint64 {
	if r == nil {
		return 0
	}
	return r.diskMutationGen.Load()
}

// RecordDiskMutation marks that a local committed cache file may have been added or removed.
func (r *CacheRegistry) RecordDiskMutation() {
	if r == nil {
		return
	}
	r.diskMutationGen.Add(1)
}

// BeginDiskCommit marks the start of a local TierDisk commit so concurrent scans skip reconciliation.
func (r *CacheRegistry) BeginDiskCommit() {
	if r == nil {
		return
	}
	r.activeDiskCommits.Add(1)
	r.diskMutationGen.Add(1)
}

// EndDiskCommit marks the completion of a local TierDisk commit.
func (r *CacheRegistry) EndDiskCommit() {
	if r == nil {
		return
	}
	r.diskMutationGen.Add(1)
	r.activeDiskCommits.Add(-1)
}

// AddAccountedDownloadBytes atomically accounts unique newly downloaded TierDisk bytes
// on both state.AccountedCacheBytes and r.TotalCacheSize.
func (r *CacheRegistry) AddAccountedDownloadBytes(state *FileCacheState, uniqueBytes int64) {
	if r == nil || state == nil || uniqueBytes <= 0 {
		return
	}
	r.sizeMu.Lock()
	atomic.AddInt64(&state.AccountedCacheBytes, uniqueBytes)
	cur := atomic.LoadInt64(&r.TotalCacheSize)
	atomic.StoreInt64(&r.TotalCacheSize, cur+uniqueBytes)
	r.sizeMu.Unlock()
}

// ReleaseAccountedDownloadBytes removes any in-flight TierDisk bytes accounted for state from r.TotalCacheSize.
func (r *CacheRegistry) ReleaseAccountedDownloadBytes(state *FileCacheState) {
	if r == nil || state == nil {
		return
	}
	r.sizeMu.Lock()
	acc := atomic.SwapInt64(&state.AccountedCacheBytes, 0)
	if acc > 0 {
		cur := atomic.LoadInt64(&r.TotalCacheSize)
		next := cur - acc
		if next < 0 {
			next = 0
		}
		atomic.StoreInt64(&r.TotalCacheSize, next)
	}
	r.sizeMu.Unlock()
}

// SettleAccountedDownloadBytes reconciles state's in-flight AccountedCacheBytes against the
// final committed disk file size (or releases them if the target file already existed).
func (r *CacheRegistry) SettleAccountedDownloadBytes(state *FileCacheState, committedSize int64, alreadyExisted bool) {
	if r == nil || state == nil {
		return
	}
	r.sizeMu.Lock()
	acc := atomic.SwapInt64(&state.AccountedCacheBytes, 0)
	cur := atomic.LoadInt64(&r.TotalCacheSize)
	next := cur
	if alreadyExisted {
		if acc > 0 {
			next = cur - acc
		}
	} else if committedSize > 0 {
		next = cur + (committedSize - acc)
	}
	if next < 0 {
		next = 0
	}
	atomic.StoreInt64(&r.TotalCacheSize, next)
	r.diskMutationGen.Add(1)
	r.sizeMu.Unlock()
}

// ReconcileCommittedDiskSizeIfUnchanged updates r.TotalCacheSize to committedBytes plus any
// active in-flight AccountedCacheBytes whose keys are not already in committedKeys, provided
// no disk commit is in flight and diskMutationGen has not changed since genBefore.
func (r *CacheRegistry) ReconcileCommittedDiskSizeIfUnchanged(genBefore uint64, committedBytes int64, committedKeys map[string]bool) bool {
	if r == nil || committedBytes < 0 {
		return false
	}
	r.Lock.RLock()
	r.sizeMu.Lock()
	if r.activeDiskCommits.Load() > 0 || r.diskMutationGen.Load() != genBefore {
		r.sizeMu.Unlock()
		r.Lock.RUnlock()
		return false
	}
	var inFlightAccounted int64
	for k, f := range r.Files {
		if f == nil || committedKeys[k] {
			continue
		}
		if acc := atomic.LoadInt64(&f.AccountedCacheBytes); acc > 0 {
			inFlightAccounted += acc
		}
	}
	target := committedBytes + inFlightAccounted
	prev := atomic.SwapInt64(&r.TotalCacheSize, target)
	r.sizeMu.Unlock()
	r.Lock.RUnlock()

	diff := target - prev
	if diff < 0 {
		diff = -diff
	}
	if diff >= 1024*1024 {
		log.Printf("[Registry] Reconciled TotalCacheSize drift: %.2f GB -> %.2f GB (committed=%.2f GB, inFlight=%.2f MB)",
			float64(prev)/(1024*1024*1024),
			float64(target)/(1024*1024*1024),
			float64(committedBytes)/(1024*1024*1024),
			float64(inFlightAccounted)/(1024*1024))
	}
	return true
}
