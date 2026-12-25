package main

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestServeWithContextGracefulShutdownDrainsSSEAndInFlightRequests(t *testing.T) {
	app := newBareTestApp(t)
	app.LogBroker = NewLogBroker(io.Discard, "", 0, 16)
	app.BindSubsystems()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	baseURL := "http://" + ln.Addr().String()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeWithContext(ctx, ln, app.NewHandler(), 3*time.Second)
	}()

	apiClient := &http.Client{
		Timeout:   3 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	resp, err := apiClient.Get(baseURL + "/api/version")
	if err != nil {
		t.Fatalf("GET /api/version failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /api/version, got %d", resp.StatusCode)
	}

	sseTransport := &http.Transport{}
	defer sseTransport.CloseIdleConnections()
	sseClient := &http.Client{Timeout: 0, Transport: sseTransport}
	sseResp, err := sseClient.Get(baseURL + "/dashboard/sse")
	if err != nil {
		t.Fatalf("GET /dashboard/sse failed: %v", err)
	}
	defer func() { _ = sseResp.Body.Close() }()

	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /dashboard/sse, got %d", sseResp.StatusCode)
	}

	scanner := bufio.NewScanner(sseResp.Body)
	sawEvent := false
	sawData := false
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event:") {
			sawEvent = true
		}
		if strings.HasPrefix(line, "data:") {
			sawData = true
		}
		if sawEvent && sawData {
			break
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("error reading initial SSE frame: %v", err)
	}
	if !sawEvent || !sawData {
		t.Fatalf("expected initial SSE event/data frame, sawEvent=%v sawData=%v", sawEvent, sawData)
	}

	start := time.Now()
	cancel()

	select {
	case serveErr := <-serveDone:
		elapsed := time.Since(start)
		if serveErr != nil {
			t.Fatalf("ServeWithContext returned error on shutdown: %v", serveErr)
		}
		if elapsed >= 1500*time.Millisecond {
			t.Fatalf("expected SSE shutdown well under 1.5s via BaseContext cancel, took %s", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeWithContext did not exit within 3s after ctx cancellation")
	}

	_ = sseResp.Body.Close()

	if postResp, err := apiClient.Get(baseURL + "/api/version"); err == nil {
		_ = postResp.Body.Close()
		t.Fatal("expected connection error after shutdown, but /api/version succeeded")
	}
}

func TestShutdownComponentsStopsWorkersDrainsCommitsAndFlushesPersistence(t *testing.T) {
	stateDir := t.TempDir()

	var workerCancelled atomic.Bool
	activeFS := &FileCacheState{
		Key: "active-key",
		Cancel: func() {
			workerCancelled.Store(true)
		},
	}
	reg := &CacheRegistry{
		Files: map[string]*FileCacheState{
			"active-key": activeFS,
		},
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
		probeLRU:     make([]string, 0, 16),
		stopCh:       make(chan struct{}),
	}

	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	idx.RecordCommit("k1", "http://example.invalid/movie.mp4", 12345)

	ca := NewCacheAnalytics(stateDir, 1024*1024)
	ca.RecordTransferDelta(1024, 512, 0)

	gt := NewGraceTelemetry(filepath.Join(stateDir, "grace_telemetry.json"))
	gt.RecordSessionHoldStarted("test-ua", "alice")

	dt := NewDeadZoneTelemetry(filepath.Join(stateDir, "dead_zone_telemetry.json"))
	dt.RecordGapQuarantined("http://example.invalid/video.mp4")

	lb := NewLogBroker(io.Discard, filepath.Join(stateDir, "skimmarr.log"), 1024*1024, 50)
	_, _ = lb.Write([]byte("shutdown-test-log-line\n"))

	app := &App{
		Config:            newTestConfig(t, func(cfg *Config) { cfg.StateDir = stateDir }),
		Registry:          reg,
		CacheIndex:        idx,
		CacheAnalytics:    ca,
		GraceTelemetry:    gt,
		DeadZoneTelemetry: dt,
		LogBroker:         lb,
	}
	activeFS.BindApp(app)
	app.BindSubsystems()
	t.Cleanup(func() {
		app.Shutdown(2 * time.Second)
	})

	var commitFinished atomic.Bool
	finalizeCommitWg.Add(1)
	go func() {
		defer finalizeCommitWg.Done()
		time.Sleep(60 * time.Millisecond)
		commitFinished.Store(true)
	}()

	app.Shutdown(2 * time.Second)

	if !workerCancelled.Load() {
		t.Fatal("expected active coordinator worker cancel func to be invoked")
	}
	if !commitFinished.Load() {
		t.Fatal("expected App.Shutdown to wait for in-flight finalizeCommitWg commit")
	}

	requiredFiles := []string{
		"cache_index.json",
		"cache_analytics.json",
		"grace_telemetry.json",
		"dead_zone_telemetry.json",
		"skimmarr.log",
	}
	for _, name := range requiredFiles {
		path := filepath.Join(stateDir, name)
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("expected %s to exist after shutdown: %v", name, err)
		}
		if info.Size() == 0 {
			t.Fatalf("expected %s to be non-empty after shutdown", name)
		}
	}

	logBytes, err := os.ReadFile(filepath.Join(stateDir, "skimmarr.log"))
	if err != nil {
		t.Fatalf("failed reading skimmarr.log: %v", err)
	}
	if !strings.Contains(string(logBytes), "shutdown-test-log-line") {
		t.Fatalf("expected skimmarr.log to contain test log line, got %q", string(logBytes))
	}

	// Verify second shutdown call is idempotent and does not panic.
	app.Shutdown(2 * time.Second)
}
