package main

import (
	"context"
	"log"
	"net"
	"net/http"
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

	if app.LogBroker != nil {
		app.LogBroker.SetStatePayloadBuilder(app.buildStatePayload)
		app.LogBroker.SetActivityCheck(func() bool {
			if app.Registry != nil && app.Registry.HasActiveActivity() {
				return true
			}
			return app.HybridDemoter != nil && app.HybridDemoter.HasActiveTransfers()
		})
	}
	if app.StorageHealth != nil {
		app.StorageHealth.SetRuntimeDeps(
			app.Registry,
			app.Prehydration,
			app.HybridDemoter,
			app.CacheIndex,
			app.LogBroker,
		)
	}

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
	if a.CacheIndex == GlobalCacheIndex && GlobalS3Index != nil && GlobalS3Index != a.CacheIndex {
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
