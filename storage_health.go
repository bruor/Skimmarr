package main

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"skimmarr/internal/storage/health"
)

// ErrStorageCircuitOpen indicates the requested persistent storage tier circuit breaker is open.
var ErrStorageCircuitOpen = health.ErrCircuitOpen

// GlobalStorageHealth tracks host NAS and S3 tier availability using non-blocking watchdogs.
var GlobalStorageHealth *StorageHealthMonitor

var globalStorageHealthMu sync.RWMutex

func getGlobalStorageHealth() *StorageHealthMonitor {
	globalStorageHealthMu.RLock()
	defer globalStorageHealthMu.RUnlock()
	return GlobalStorageHealth
}

func setGlobalStorageHealth(m *StorageHealthMonitor) {
	globalStorageHealthMu.Lock()
	defer globalStorageHealthMu.Unlock()
	GlobalStorageHealth = m
}

// StorageHealthSnapshot describes current circuit-breaker status for dashboard and diagnostics.
type StorageHealthSnapshot = health.Snapshot

// IsNASHealthy reports whether local/NAS CACHE_DIR storage is currently healthy.
func IsNASHealthy() bool {
	if m := getGlobalStorageHealth(); m != nil {
		return m.IsNASHealthy()
	}
	return true
}

// IsS3Healthy reports whether S3 storage is currently healthy.
func IsS3Healthy() bool {
	if m := getGlobalStorageHealth(); m != nil {
		return m.IsS3Healthy()
	}
	return true
}

// RecordNASFailure marks the NAS circuit open on unexpected I/O errors.
func RecordNASFailure(err error) {
	if m := getGlobalStorageHealth(); m != nil {
		m.RecordNASFailure(err)
	}
}

// RecordNASSuccess clears any open NAS circuit breaker state.
func RecordNASSuccess() {
	if m := getGlobalStorageHealth(); m != nil {
		m.RecordNASSuccess()
	}
}

// RecordS3Failure marks the S3 circuit open on unexpected backend errors.
func RecordS3Failure(err error) {
	if m := getGlobalStorageHealth(); m != nil {
		m.RecordS3Failure(err)
	}
}

// RecordS3Success clears any open S3 circuit breaker state.
func RecordS3Success() {
	if m := getGlobalStorageHealth(); m != nil {
		m.RecordS3Success()
	}
}

// HasHealthyPersistentTier reports whether at least one persistent destination tier can accept data.
func HasHealthyPersistentTier(cfg *Config, storage StorageBackend) bool {
	mode := ""
	if storage != nil {
		mode = storage.Type()
	} else if cfg != nil {
		mode = cfg.EffectiveStorageBackend()
	}

	switch mode {
	case "tmp":
		return false
	case "disk":
		if cfg != nil && !cfg.UsesCacheDir() {
			return false
		}
		return IsNASHealthy()
	case "s3":
		return IsS3Healthy()
	case "hybrid":
		nasOK := IsNASHealthy()
		if cfg != nil && !cfg.UsesCacheDir() {
			nasOK = false
		}
		return nasOK || IsS3Healthy()
	default:
		if cfg != nil && !cfg.UsesCacheDir() {
			return false
		}
		return IsNASHealthy()
	}
}

// StorageHealthMonitor wraps health.Monitor with Skimmarr runtime recovery callbacks.
type StorageHealthMonitor struct {
	*health.Monitor
	cfg           *Config
	storage       StorageBackend
	app           atomic.Pointer[App]
	depsMu        sync.RWMutex
	depsWired     bool
	registry      *CacheRegistry
	prehydration  *PrehydrationManager
	hybridDemoter *HybridDemoter
	cacheIndex    *CacheIndex
	logBroker     *LogBroker
}

// BindApp wires this StorageHealthMonitor to an owning App runtime.
func (m *StorageHealthMonitor) BindApp(app *App) {
	if m == nil {
		return
	}
	m.app.Store(app)
}

// SetRuntimeDeps wires explicit Skimmarr subsystem references used by outage
// and recovery callbacks so StorageHealthMonitor does not rely on package globals.
func (m *StorageHealthMonitor) SetRuntimeDeps(
	reg *CacheRegistry,
	pm *PrehydrationManager,
	demoter *HybridDemoter,
	idx *CacheIndex,
	broker *LogBroker,
) {
	if m == nil {
		return
	}
	m.depsMu.Lock()
	m.depsWired = true
	m.registry = reg
	m.prehydration = pm
	m.hybridDemoter = demoter
	m.cacheIndex = idx
	m.logBroker = broker
	m.depsMu.Unlock()
}

func extractS3Backend(storage StorageBackend) *S3StorageBackend {
	switch s := storage.(type) {
	case *S3StorageBackend:
		return s
	case *TieredStorageBackend:
		return s.S3()
	default:
		return nil
	}
}

// NewStorageHealthMonitor creates a StorageHealthMonitor for the active storage topology.
func NewStorageHealthMonitor(cfg *Config, storage StorageBackend) *StorageHealthMonitor {
	mode := ""
	if storage != nil {
		mode = storage.Type()
	} else if cfg != nil {
		mode = cfg.EffectiveStorageBackend()
	}

	cacheDir := ""
	if cfg != nil && cfg.UsesCacheDir() {
		cacheDir = cfg.GetCacheDir()
	}
	if cacheDir == "" {
		switch b := storage.(type) {
		case *LocalStorageBackend:
			cacheDir = b.cacheDir
		case *TieredStorageBackend:
			if b.Local() != nil {
				cacheDir = b.Local().cacheDir
			}
		}
	}

	nasMonitored := (mode == "disk" || mode == "hybrid" || mode == "") && cacheDir != ""
	s3Backend := extractS3Backend(storage)
	s3Monitored := mode == "s3" || mode == "hybrid" || s3Backend != nil

	hm := &StorageHealthMonitor{
		cfg:     cfg,
		storage: storage,
	}
	hm.Monitor = health.NewMonitor(health.Options{
		CacheDir:         cacheDir,
		NASMonitored:     nasMonitored,
		S3Monitored:      s3Monitored,
		NASProbeTimeout:  3 * time.Second,
		NASProbeInterval: 10 * time.Second,
		DiskFreeFn:       GetDiskFreeSpace,
		S3OpenCooldown:   30 * time.Second,
		S3ProbeTimeout:   5 * time.Second,
		S3ProbeInterval:  10 * time.Second,
		S3ProbeFn: func(probeCtx context.Context) error {
			if s3Backend == nil {
				return nil
			}
			return s3Backend.Ping(probeCtx)
		},
		IgnoreS3Err:     isS3NotFoundError,
		OnRecovery:      hm.notifyRecovery,
		OnOutageTripped: hm.onOutageTripped,
	})
	return hm
}

func (m *StorageHealthMonitor) runtimeDeps() (*CacheRegistry, *PrehydrationManager, *HybridDemoter, *CacheIndex, *LogBroker) {
	m.depsMu.RLock()
	wired := m.depsWired
	reg := m.registry
	pm := m.prehydration
	demoter := m.hybridDemoter
	idx := m.cacheIndex
	broker := m.logBroker
	m.depsMu.RUnlock()

	if wired {
		return reg, pm, demoter, idx, broker
	}
	if reg == nil {
		reg = GlobalRegistry
	}
	if pm == nil {
		pm = GlobalPrehydrationManager
	}
	if demoter == nil {
		demoter = getGlobalHybridDemoter()
	}
	if idx == nil {
		idx = getGlobalCacheIndex()
	}
	if broker == nil {
		broker = GlobalLogBroker
	}
	return reg, pm, demoter, idx, broker
}

func (m *StorageHealthMonitor) hasHealthyPersistentTier() bool {
	mode := ""
	if m.storage != nil {
		mode = m.storage.Type()
	} else if m.cfg != nil {
		mode = m.cfg.EffectiveStorageBackend()
	}
	switch mode {
	case "tmp":
		return false
	case "disk":
		if m.cfg != nil && !m.cfg.UsesCacheDir() {
			return false
		}
		return m.IsNASHealthy()
	case "s3":
		return m.IsS3Healthy()
	case "hybrid":
		nasOK := m.IsNASHealthy()
		if m.cfg != nil && !m.cfg.UsesCacheDir() {
			nasOK = false
		}
		return nasOK || m.IsS3Healthy()
	default:
		if m.cfg != nil && !m.cfg.UsesCacheDir() {
			return false
		}
		return m.IsNASHealthy()
	}
}

func (m *StorageHealthMonitor) notifyRecovery(tier string) {
	reg, pm, demoter, idx, broker := m.runtimeDeps()
	if tier == "nas" {
		if reg != nil && reg.deferredCacheDirScan.CompareAndSwap(true, false) {
			if m.cfg != nil {
				if app := m.app.Load(); app != nil {
					app.initStorageTopology()
				} else {
					InitStorageTopology(m.cfg)
				}
			}
			reg.ScanCacheDirOnRecovery()
		}
	}
	if pm != nil {
		pm.ClearTierContention(tier)
		pm.NotifyStorageRecovered()
	}
	if demoter != nil {
		demoter.TriggerLifecycleScan()
	}
	if tier == "s3" {
		if idx != nil {
			idx.TriggerPendingRecompose()
		}
	}
	if broker != nil {
		go broker.BroadcastStateUpdate()
	}
}

func (m *StorageHealthMonitor) onOutageTripped() {
	reg, pm, _, _, broker := m.runtimeDeps()
	if !m.hasHealthyPersistentTier() {
		if pm != nil {
			pm.PauseForStorageOutageWith(m.cfg, m.storage, reg)
		}
	}
	if broker != nil {
		go broker.BroadcastStateUpdate()
	}
}
