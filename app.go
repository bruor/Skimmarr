package main

import (
	"context"
	"io"
	"log"
	"net"
	"net/http"
	"os"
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

	storageTopology atomic.Pointer[StorageTopology]
	inFlightProbes  atomic.Int32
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
		a.StorageHealth.BindApp(a)
		a.StorageHealth.SetRuntimeDeps(
			a.Registry,
			a.Prehydration,
			a.HybridDemoter,
			a.CacheIndex,
			a.LogBroker,
		)
	}
}

func (a *App) runtimeStorageTopology() *StorageTopology {
	if a == nil {
		return nil
	}
	return a.storageTopology.Load()
}

func (a *App) setStorageTopology(t *StorageTopology) {
	if a == nil {
		return
	}
	if t == nil {
		a.storageTopology.Store(nil)
		return
	}
	cp := *t
	a.storageTopology.Store(&cp)
}

func (a *App) initStorageTopology() *StorageTopology {
	if a == nil {
		return nil
	}
	topo := detectStorageTopology(a.Config, a.isNASHealthy())
	a.setStorageTopology(topo)
	return topo
}

func (a *App) runtimeConfig() *Config {
	if a != nil {
		return a.Config
	}
	return nil
}

func (a *App) runtimeHTTPClient() *http.Client {
	if a != nil && a.HTTPClient != nil {
		return a.HTTPClient
	}
	return http.DefaultClient
}

func (a *App) runtimeStorage() StorageBackend {
	if a != nil {
		return a.Storage
	}
	return nil
}

func (a *App) runtimeRegistry() *CacheRegistry {
	if a != nil {
		return a.Registry
	}
	return nil
}

func (a *App) runtimeCacheIndex() *CacheIndex {
	if a != nil {
		return a.CacheIndex
	}
	return nil
}

func (a *App) runtimePrehydration() *PrehydrationManager {
	if a != nil {
		return a.Prehydration
	}
	return nil
}

func (a *App) runtimeHybridDemoter() *HybridDemoter {
	if a != nil {
		return a.HybridDemoter
	}
	return nil
}

func (a *App) runtimeStorageHealth() *StorageHealthMonitor {
	if a != nil {
		return a.StorageHealth
	}
	return nil
}

func (a *App) runtimeLogBroker() *LogBroker {
	if a != nil {
		return a.LogBroker
	}
	return nil
}

func (a *App) runtimeVODMetadata() *VODMetadataCache {
	if a != nil {
		return a.VODMetadata
	}
	return nil
}

func (a *App) runtimeGraceTelemetry() *GraceTelemetry {
	if a != nil {
		return a.GraceTelemetry
	}
	return nil
}

func (a *App) runtimeDeadZoneTelemetry() *DeadZoneTelemetry {
	if a != nil {
		return a.DeadZoneTelemetry
	}
	return nil
}

func (a *App) runtimeCacheAnalytics() *CacheAnalytics {
	if a != nil {
		return a.CacheAnalytics
	}
	return nil
}

func (a *App) addInFlightProbe(delta int32) {
	if a != nil {
		a.inFlightProbes.Add(delta)
	}
}

func (a *App) inFlightProbesCount() int32 {
	if a != nil {
		return a.inFlightProbes.Load()
	}
	return 0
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
	return appFlightKey{app: app, key: key}
}

func (a *App) notifyStateUpdate() {
	if lb := a.runtimeLogBroker(); lb != nil {
		go lb.BroadcastStateUpdate()
	}
}

type appOptions struct {
	storage             StorageBackend
	storageHealth       *StorageHealthMonitor
	httpClient          *http.Client
	logOut              io.Writer
	attachStdLogger     bool
	disableLogBroker    bool
	disablePrehydration bool
}

// AppOption configures NewAppFromConfig.
type AppOption func(*appOptions)

// WithStorageBackend injects a custom StorageBackend instead of building one from Config.
func WithStorageBackend(storage StorageBackend) AppOption {
	return func(o *appOptions) { o.storage = storage }
}

// WithStorageHealthMonitor injects a custom StorageHealthMonitor instead of creating the default one.
func WithStorageHealthMonitor(hm *StorageHealthMonitor) AppOption {
	return func(o *appOptions) { o.storageHealth = hm }
}

// WithHTTPClient injects a custom upstream *http.Client instead of NewHTTPClientForConfig(cfg).
func WithHTTPClient(client *http.Client) AppOption {
	return func(o *appOptions) { o.httpClient = client }
}

// WithLogOutput directs the App's LogBroker stdout mirror to out (defaults to io.Discard).
func WithLogOutput(out io.Writer) AppOption {
	return func(o *appOptions) { o.logOut = out }
}

// WithAttachStdLogger controls whether Go's package log output is redirected to the App's LogBroker.
func WithAttachStdLogger(attach bool) AppOption {
	return func(o *appOptions) { o.attachStdLogger = attach }
}

// WithoutLogBroker skips creating a LogBroker (useful for lightweight unit tests).
func WithoutLogBroker() AppOption {
	return func(o *appOptions) { o.disableLogBroker = true }
}

// WithoutPrehydration skips starting a PrehydrationManager.
func WithoutPrehydration() AppOption {
	return func(o *appOptions) { o.disablePrehydration = true }
}

// NewAppFromConfig constructs and starts an isolated, fully wired App runtime
// from cfg without reading or mutating any package-level Global* singletons.
func NewAppFromConfig(cfg *Config, opts ...AppOption) (*App, error) {
	if cfg == nil {
		cfg = parseConfigFromEnv()
	}
	var o appOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	httpClient := o.httpClient
	if httpClient == nil {
		httpClient = NewHTTPClientForConfig(cfg)
	}

	storage := o.storage
	if storage == nil {
		var err error
		storage, err = NewStorageBackendForConfig(cfg)
		if err != nil {
			return nil, err
		}
	}

	var lb *LogBroker
	if !o.disableLogBroker {
		out := o.logOut
		if out == nil {
			out = io.Discard
		}
		lb = NewLogBrokerForConfig(cfg, out)
		if o.attachStdLogger {
			log.SetOutput(lb)
		}
	}

	app := &App{
		Config:            cfg,
		HTTPClient:        httpClient,
		LogBroker:         lb,
		Storage:           storage,
		GraceTelemetry:    NewGraceTelemetryForConfig(cfg),
		DeadZoneTelemetry: NewDeadZoneTelemetryForConfig(cfg),
		CacheAnalytics:    NewCacheAnalyticsForConfig(cfg),
		VODMetadata:       NewVODMetadataCache(),
	}

	// Construct and populate all subsystems before wiring callbacks and starting
	// background loops so every goroutine observes immutable App pointers.
	app.prepareRegistryAndIndex(o.storageHealth)
	if !o.disablePrehydration {
		app.Prehydration = newPrehydrationManagerUnstarted(app)
	}
	app.BindSubsystems()
	app.startBackgroundSubsystems()

	return app, nil
}

// InitApp initializes all Skimmarr subsystems from environment variables in
// dependency order and returns an isolated, wired App container without
// mutating package-level Global* variables.
func InitApp() (*App, error) {
	cfg := LoadConfigFromEnv()
	return NewAppFromConfig(cfg, WithLogOutput(os.Stderr), WithAttachStdLogger(true))
}

// NewHandler constructs the HTTP router for media proxy, dashboard, and debug endpoints.
func (a *App) NewHandler() http.Handler {
	return a.newServerMux()
}

// ServeWithContext listens on the configured port and serves HTTP traffic until
// ctx is canceled or the server exits.
func (a *App) ServeWithContext(ctx context.Context, shutdownTimeout time.Duration) error {
	cfg := a.runtimeConfig()
	if cfg == nil {
		cfg = parseConfigFromEnv()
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
		return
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
