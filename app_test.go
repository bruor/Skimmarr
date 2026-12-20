package main

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func TestAppLifecycleInitServeAndShutdown(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	oldHTTPClient := UpstreamHTTPClient
	oldLogBroker := GlobalLogBroker
	oldPrehyd := GlobalPrehydrationManager
	oldGrace := GlobalGraceTelemetry
	oldDZ := GlobalDeadZoneTelemetry
	oldCA := getCacheAnalytics()
	t.Cleanup(func() {
		UpstreamHTTPClient = oldHTTPClient
		GlobalLogBroker = oldLogBroker
		GlobalPrehydrationManager = oldPrehyd
		globalGraceTelemetryMu.Lock()
		GlobalGraceTelemetry = oldGrace
		globalGraceTelemetryMu.Unlock()
		globalDeadZoneTelemetryMu.Lock()
		GlobalDeadZoneTelemetry = oldDZ
		globalDeadZoneTelemetryMu.Unlock()
		setGlobalCacheAnalytics(oldCA)
	})

	base := t.TempDir()
	t.Setenv("STORAGE_BACKEND", "disk")
	t.Setenv("CACHE_DIR", filepath.Join(base, "files"))
	t.Setenv("TMP_DIR", filepath.Join(base, "tmp"))
	t.Setenv("STATE_DIR", filepath.Join(base, "state"))
	t.Setenv("PORT", "127.0.0.1:0")

	app, err := InitApp()
	if err != nil {
		t.Fatalf("InitApp failed: %v", err)
	}
	if app.Config == nil || app.HTTPClient == nil || app.LogBroker == nil ||
		app.Storage == nil || app.StorageHealth == nil || app.Registry == nil ||
		app.Prehydration == nil || app.GraceTelemetry == nil ||
		app.DeadZoneTelemetry == nil || app.CacheAnalytics == nil {
		t.Fatalf("expected core App dependencies to be initialized, got %+v", app)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- ServeWithContext(ctx, ln, app.NewHandler(), 2*time.Second)
	}()

	resp, err := http.Get("http://" + ln.Addr().String() + "/api/version")
	if err != nil {
		cancel()
		<-serveErrCh
		app.Shutdown(2 * time.Second)
		t.Fatalf("GET /api/version failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		cancel()
		<-serveErrCh
		app.Shutdown(2 * time.Second)
		t.Fatalf("expected 200 from /api/version, got %d", resp.StatusCode)
	}

	cancel()
	if err := <-serveErrCh; err != nil {
		app.Shutdown(2 * time.Second)
		t.Fatalf("ServeWithContext returned unexpected error: %v", err)
	}
	app.Shutdown(2 * time.Second)
}
