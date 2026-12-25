package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// App holds the wired runtime components of a Skimmarr instance so startup,
// HTTP serving, dashboard snapshots, and graceful shutdown follow an explicit
// dependency lifecycle.
type App struct {
	Config            *Config
	HTTPClient        *http.Client
	LogBroker         *LogBroker
	Storage           StorageBackend
	StorageHealth     *StorageHealthMonitor
	Registry          *CacheRegistry
	CacheIndex        *CacheIndex
	HybridDemoter     *HybridDemoter
	Prehydration      *PrehydrationManager
	GraceTelemetry    *GraceTelemetry
	DeadZoneTelemetry *DeadZoneTelemetry
	CacheAnalytics    *CacheAnalytics
	VODMetadata       *VODMetadataCache

	inFlightProbes atomic.Int32
	isGlobalView   bool
}

type appBindable interface {
	BindApp(*App)
}

// BindSubsystems wires a into every non-nil runtime subsystem owned by a so
// internal paths resolve dependencies from a rather than package globals.
func (a *App) BindSubsystems() {
	if a == nil {
		return
	}
	if a.Registry != nil {
		a.Registry.BindApp(a)
	}
	if a.Prehydration != nil {
		a.Prehydration.BindApp(a)
	}
	if a.CacheIndex != nil {
		a.CacheIndex.BindApp(a)
	}
	if a.HybridDemoter != nil {
		a.HybridDemoter.BindApp(a)
	}
	if a.VODMetadata != nil {
		a.VODMetadata.BindApp(a)
	}
	if a.GraceTelemetry != nil {
		a.GraceTelemetry.BindApp(a)
	}
	if a.Storage != nil {
		if b, ok := a.Storage.(appBindable); ok {
			b.BindApp(a)
		}
	}
	if a.LogBroker != nil {
		a.LogBroker.SetStatePayloadBuilder(a.buildStatePayload)
		a.LogBroker.SetActivityCheck(func() bool {
			if a.Registry != nil && a.Registry.HasActiveActivity() {
				return true
			}
			return a.HybridDemoter != nil && a.HybridDemoter.HasActiveTransfers()
		})
	}
	if a.StorageHealth != nil {
		a.StorageHealth.SetRuntimeDeps(
			a.Registry,
			a.Prehydration,
			a.HybridDemoter,
			a.CacheIndex,
			a.LogBroker,
		)
	}
}

func (a *App) runtimeConfig() *Config {
	if a != nil {
		return a.Config
	}
	return GlobalConfig
}

func (a *App) runtimeHTTPClient() *http.Client {
	if a != nil && a.HTTPClient != nil {
		return a.HTTPClient
	}
	if UpstreamHTTPClient != nil {
		return UpstreamHTTPClient
	}
	return http.DefaultClient
}

func (a *App) runtimeStorage() StorageBackend {
	if a != nil {
		return a.Storage
	}
	return GlobalStorage
}

func (a *App) runtimeRegistry() *CacheRegistry {
	if a != nil {
		return a.Registry
	}
	return GlobalRegistry
}

func (a *App) runtimeCacheIndex() *CacheIndex {
	if a != nil {
		return a.CacheIndex
	}
	return getGlobalCacheIndex()
}

func (a *App) runtimePrehydration() *PrehydrationManager {
	if a != nil {
		return a.Prehydration
	}
	return GlobalPrehydrationManager
}

func (a *App) runtimeHybridDemoter() *HybridDemoter {
	if a != nil {
		return a.HybridDemoter
	}
	return getGlobalHybridDemoter()
}

func (a *App) runtimeStorageHealth() *StorageHealthMonitor {
	if a != nil {
		return a.StorageHealth
	}
	return getGlobalStorageHealth()
}

func (a *App) runtimeLogBroker() *LogBroker {
	if a != nil {
		return a.LogBroker
	}
	return GlobalLogBroker
}

func (a *App) runtimeVODMetadata() *VODMetadataCache {
	if a != nil {
		return a.VODMetadata
	}
	return GlobalVODMetadataCache
}

func (a *App) runtimeGraceTelemetry() *GraceTelemetry {
	if a != nil {
		return a.GraceTelemetry
	}
	return getGraceTelemetry()
}

func (a *App) runtimeDeadZoneTelemetry() *DeadZoneTelemetry {
	if a != nil {
		return a.DeadZoneTelemetry
	}
	return getDeadZoneTelemetry()
}

func (a *App) runtimeCacheAnalytics() *CacheAnalytics {
	if a != nil {
		return a.CacheAnalytics
	}
	return getCacheAnalytics()
}

func (a *App) addInFlightProbe(delta int32) {
	if a != nil && !a.isGlobalView {
		a.inFlightProbes.Add(delta)
		return
	}
	GlobalInFlightProbes.Add(delta)
}

func (a *App) inFlightProbesCount() int32 {
	if a != nil && !a.isGlobalView {
		return a.inFlightProbes.Load()
	}
	return GlobalInFlightProbes.Load()
}

func (a *App) isNASHealthy() bool {
	if m := a.runtimeStorageHealth(); m != nil {
		return m.IsNASHealthy()
	}
	return true
}

func (a *App) isS3Healthy() bool {
	if m := a.runtimeStorageHealth(); m != nil {
		return m.IsS3Healthy()
	}
	return true
}

func (a *App) recordNASFailure(err error) {
	if m := a.runtimeStorageHealth(); m != nil {
		m.RecordNASFailure(err)
	}
}

func (a *App) recordNASSuccess() {
	if m := a.runtimeStorageHealth(); m != nil {
		m.RecordNASSuccess()
	}
}

func (a *App) recordS3Failure(err error) {
	if m := a.runtimeStorageHealth(); m != nil {
		m.RecordS3Failure(err)
	}
}

func (a *App) recordS3Success() {
	if m := a.runtimeStorageHealth(); m != nil {
		m.RecordS3Success()
	}
}

func (a *App) hasHealthyPersistentTier() bool {
	return a.hasHealthyPersistentTierWith(a.runtimeConfig(), a.runtimeStorage())
}

func (a *App) hasHealthyPersistentTierWith(cfg *Config, storage StorageBackend) bool {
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
		return a.isNASHealthy()
	case "s3":
		return a.isS3Healthy()
	case "hybrid":
		nasOK := a.isNASHealthy() && (cfg == nil || cfg.UsesCacheDir())
		return nasOK || a.isS3Healthy()
	default:
		if cfg != nil && !cfg.UsesCacheDir() {
			return false
		}
		return a.isNASHealthy()
	}
}

type appFlightKey struct {
	app *App
	key string
}

func normalizeAppFlightKey(app *App, key string) appFlightKey {
	if app != nil && app.isGlobalView {
		app = nil
	}
	return appFlightKey{app: app, key: key}
}

func (a *App) notifyStateUpdate() {
	if lb := a.runtimeLogBroker(); lb != nil {
		go lb.BroadcastStateUpdate()
	}
}

// globalAppView returns an App view backed by the current package-level runtime
// bindings so legacy package-level helper callers share the same implementation
// path as an explicitly wired App instance.
func globalAppView() *App {
	globalGraceTelemetryMu.Lock()
	gt := GlobalGraceTelemetry
	globalGraceTelemetryMu.Unlock()
	globalDeadZoneTelemetryMu.Lock()
	dt := GlobalDeadZoneTelemetry
	globalDeadZoneTelemetryMu.Unlock()

	return &App{
		Config:            GlobalConfig,
		HTTPClient:        UpstreamHTTPClient,
		LogBroker:         GlobalLogBroker,
		Storage:           GlobalStorage,
		StorageHealth:     getGlobalStorageHealth(),
		Registry:          GlobalRegistry,
		CacheIndex:        getGlobalCacheIndex(),
		HybridDemoter:     getGlobalHybridDemoter(),
		Prehydration:      GlobalPrehydrationManager,
		GraceTelemetry:    gt,
		DeadZoneTelemetry: dt,
		CacheAnalytics:    getCacheAnalytics(),
		VODMetadata:       GlobalVODMetadataCache,
		isGlobalView:      true,
	}
}

// InitApp initializes all Skimmarr subsystems in dependency order and returns
// the wired App container. It also populates the package-level runtime bindings
// used by lower-level streaming internals.
func InitApp() (*App, error) {
	LoadConfig()
	InitHTTPClient()
	InitLogBroker()
	InitGraceTelemetry()
	InitDeadZoneTelemetry()
	ca := InitCacheAnalytics()

	if err := InitStorage(); err != nil {
		return nil, err
	}
	InitRegistry()
	InitPrehydrationManager()

	globalGraceTelemetryMu.Lock()
	gt := GlobalGraceTelemetry
	globalGraceTelemetryMu.Unlock()
	globalDeadZoneTelemetryMu.Lock()
	dt := GlobalDeadZoneTelemetry
	globalDeadZoneTelemetryMu.Unlock()

	app := &App{
		Config:            GlobalConfig,
		HTTPClient:        UpstreamHTTPClient,
		LogBroker:         GlobalLogBroker,
		Storage:           GlobalStorage,
		StorageHealth:     getGlobalStorageHealth(),
		Registry:          GlobalRegistry,
		CacheIndex:        getGlobalCacheIndex(),
		HybridDemoter:     getGlobalHybridDemoter(),
		Prehydration:      GlobalPrehydrationManager,
		GraceTelemetry:    gt,
		DeadZoneTelemetry: dt,
		CacheAnalytics:    ca,
		VODMetadata:       GlobalVODMetadataCache,
	}

	app.BindSubsystems()

	return app, nil
}

// NewHandler constructs the HTTP router for media proxy, dashboard, and debug endpoints.
func (a *App) NewHandler() http.Handler {
	return a.newServerMux()
}

// ServeWithContext listens on the configured port and serves HTTP traffic until
// ctx is canceled or the server exits.
func (a *App) ServeWithContext(ctx context.Context, shutdownTimeout time.Duration) error {
	cfg := a.Config
	if cfg == nil {
		cfg = GlobalConfig
	}
	port := cfg.GetPort()
	log.Printf("[Server] Starting HTTP Proxy Server on port %s", port)
	ln, err := net.Listen("tcp", port)
	if err != nil {
		return err
	}
	return ServeWithContext(ctx, ln, a.NewHandler(), shutdownTimeout)
}

// Shutdown cancels active coordinators, stops background workers, drains in-flight
// commits, flushes persistent stores, and closes the log broker.
func (a *App) Shutdown(commitTimeout time.Duration) {
	if a == nil {
		a = globalAppView()
	}

	// 1. Cancel active coordinator worker contexts without destructive file deletion.
	if a.Registry != nil {
		a.Registry.Lock.RLock()
		files := make([]*FileCacheState, 0, len(a.Registry.Files))
		for _, fs := range a.Registry.Files {
			if fs != nil {
				files = append(files, fs)
			}
		}
		a.Registry.Lock.RUnlock()

		for _, fs := range files {
			fs.Lock.Lock()
			cancel := fs.Cancel
			fs.Lock.Unlock()
			if cancel != nil {
				cancel()
			}
		}
	}

	// 2. Stop background workers & pollers.
	if a.Prehydration != nil {
		a.Prehydration.Stop()
	}
	if a.HybridDemoter != nil {
		a.HybridDemoter.Stop()
	}
	if a.Registry != nil {
		a.Registry.Stop()
	}
	if a.StorageHealth != nil {
		a.StorageHealth.Stop()
	}

	// 3. Wait for in-flight async cache commits.
	if !waitForPendingCommits(commitTimeout) {
		log.Printf("[Main] Warning: timed out waiting for pending cache commits after %s", commitTimeout)
	}

	// 4. Stop & flush persistent index & telemetry stores.
	if a.CacheIndex != nil {
		a.CacheIndex.Stop()
		if err := a.CacheIndex.Flush(); err != nil {
			log.Printf("[Main] Warning: failed to flush cache index during shutdown: %v", err)
		}
	}
	if (a.isGlobalView || (a.CacheIndex != nil && a.CacheIndex == GlobalCacheIndex)) &&
		GlobalS3Index != nil && GlobalS3Index != a.CacheIndex {
		GlobalS3Index.Stop()
		if err := GlobalS3Index.Flush(); err != nil {
			log.Printf("[Main] Warning: failed to flush S3 index during shutdown: %v", err)
		}
	}
	if a.CacheAnalytics != nil {
		a.CacheAnalytics.Stop()
	}
	if a.GraceTelemetry != nil {
		a.GraceTelemetry.Stop()
	}
	if a.DeadZoneTelemetry != nil {
		a.DeadZoneTelemetry.Stop()
	}

	// 5. Flush and stop LogBroker last so shutdown logs are persisted.
	log.Println("[Main] Graceful shutdown complete.")
	if a.LogBroker != nil {
		a.LogBroker.Stop()
	}
}
