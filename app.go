package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"time"
)

// App holds the wired runtime components of a Skimmarr instance so startup,
// HTTP serving, and graceful shutdown follow an explicit dependency lifecycle.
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
}

// InitApp initializes all Skimmarr subsystems in dependency order and returns
// the wired App container. It also populates the package-level runtime bindings
// used by existing handlers until all handlers migrate to App receivers.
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
		GraceTelemetry:    GlobalGraceTelemetry,
		DeadZoneTelemetry: GlobalDeadZoneTelemetry,
		CacheAnalytics:    ca,
	}, nil
}

// NewHandler constructs the HTTP router for media proxy, dashboard, and debug endpoints.
func (a *App) NewHandler() http.Handler {
	return newServerMux()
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
	ShutdownComponents(commitTimeout)
}
