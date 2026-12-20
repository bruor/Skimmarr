package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminTokenMiddlewareOpenAndEnforced(t *testing.T) {
	origConfig := GlobalConfig
	origRegistry := GlobalRegistry
	defer func() {
		GlobalConfig = origConfig
		GlobalRegistry = origRegistry
	}()

	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		StorageBackend: "disk",
		CacheDir:       tmpDir,
		TmpDir:         tmpDir,
		StateDir:       tmpDir,
	}
	GlobalRegistry = &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
		stopCh:       make(chan struct{}),
	}

	mux := newServerMux()

	guarded := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/hydration/cancel"},
		{http.MethodPost, "/api/hydration/add-worker"},
		{http.MethodGet, "/api/sessions"},
		{http.MethodGet, "/api/cache/analytics"},
		{http.MethodGet, "/api/cache/simulate"},
		{http.MethodGet, "/api/cache/simulate/sweep"},
		{http.MethodPost, "/api/cache/backfill-metadata"},
		{http.MethodGet, "/debug/state"},
		{http.MethodPost, "/debug/grace-telemetry/reset"},
		{http.MethodPost, "/debug/dead-zone-telemetry/reset"},
		{http.MethodPost, "/debug/cache-analytics/reset"},
		{http.MethodGet, "/debug/pprof/"},
		{http.MethodGet, "/debug/pprof/cmdline"},
		{http.MethodGet, "/debug/pprof/symbol"},
	}

	// 1. Open mode (ADMIN_TOKEN unset) allows guarded endpoints.
	reqOpen := httptest.NewRequest(http.MethodGet, "/api/sessions", nil)
	recOpen := httptest.NewRecorder()
	mux.ServeHTTP(recOpen, reqOpen)
	if recOpen.Code != http.StatusOK {
		t.Fatalf("expected 200 in open mode, got %d", recOpen.Code)
	}

	// 2. Enforced mode rejects missing/wrong token on all guarded routes while /api/version stays open.
	GlobalConfig.SetAdminToken("s3cr3t-token")

	verReq := httptest.NewRequest(http.MethodGet, "/api/version", nil)
	verRec := httptest.NewRecorder()
	mux.ServeHTTP(verRec, verReq)
	if verRec.Code != http.StatusOK {
		t.Fatalf("expected /api/version to stay 200 with ADMIN_TOKEN set, got %d", verRec.Code)
	}

	for _, tc := range guarded {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 without token on %s %s, got %d", tc.method, tc.path, rec.Code)
		}
		if got := rec.Header().Get("WWW-Authenticate"); got == "" {
			t.Fatalf("expected WWW-Authenticate header on 401 for %s %s", tc.method, tc.path)
		}

		badReq := httptest.NewRequest(tc.method, tc.path, nil)
		badReq.Header.Set("X-Admin-Token", "wrong-token")
		badRec := httptest.NewRecorder()
		mux.ServeHTTP(badRec, badReq)
		if badRec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 with wrong token on %s %s, got %d", tc.method, tc.path, badRec.Code)
		}
	}

	// 3. Valid X-Admin-Token and case-insensitive Bearer token succeed.
	hdrReq := httptest.NewRequest(http.MethodGet, "/api/sessions", nil)
	hdrReq.Header.Set("X-Admin-Token", "s3cr3t-token")
	hdrRec := httptest.NewRecorder()
	mux.ServeHTTP(hdrRec, hdrReq)
	if hdrRec.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid X-Admin-Token, got %d", hdrRec.Code)
	}

	bearerReq := httptest.NewRequest(http.MethodGet, "/api/sessions", nil)
	bearerReq.Header.Set("Authorization", "bearer s3cr3t-token")
	bearerRec := httptest.NewRecorder()
	mux.ServeHTTP(bearerRec, bearerReq)
	if bearerRec.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid bearer token, got %d", bearerRec.Code)
	}
}

func TestSSEOmitsWildcardCORSHeader(t *testing.T) {
	origConfig := GlobalConfig
	origRegistry := GlobalRegistry
	origBroker := GlobalLogBroker
	defer func() {
		GlobalConfig = origConfig
		GlobalRegistry = origRegistry
		GlobalLogBroker = origBroker
	}()

	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		StorageBackend: "disk",
		CacheDir:       tmpDir,
		TmpDir:         tmpDir,
		StateDir:       tmpDir,
	}
	GlobalRegistry = &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
		stopCh:       make(chan struct{}),
	}
	GlobalLogBroker = NewLogBroker(io.Discard, "", 0, 16)
	defer GlobalLogBroker.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodGet, "/dashboard/sse", nil).WithContext(ctx)
	rec := httptest.NewRecorder()

	newServerMux().ServeHTTP(rec, req)

	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected empty Access-Control-Allow-Origin header on /dashboard/sse, got %q", got)
	}
}

func TestAdminJSONPostEndpointsRejectOversizedBodies(t *testing.T) {
	origConfig := GlobalConfig
	defer func() { GlobalConfig = origConfig }()
	GlobalConfig = &Config{AdminToken: ""}

	mux := newServerMux()
	oversized := make([]byte, 0, int(maxAdminJSONBodyBytes)+1024)
	oversized = append(oversized, `{"key":"`...)
	oversized = append(oversized, bytes.Repeat([]byte("a"), int(maxAdminJSONBodyBytes)+1000)...)
	oversized = append(oversized, `"}`...)

	paths := []string{
		"/api/cache/simulate",
		"/api/cache/simulate/sweep",
		"/api/hydration/cancel",
		"/api/hydration/add-worker",
	}
	for _, p := range paths {
		req := httptest.NewRequest(http.MethodPost, p, bytes.NewReader(oversized))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 Request Entity Too Large for %s, got %d (%s)", p, rec.Code, rec.Body.String())
		}
	}
}

func TestPollCapacityOnceBoundsOversizedResponseBody(t *testing.T) {
	origConfig := GlobalConfig
	defer func() { GlobalConfig = origConfig }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/plugins/skimmarr/provider-capacity" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bytes.Repeat([]byte(" "), int(maxDispatcharrCapacityBodyBytes)+1024))
	}))
	defer srv.Close()

	GlobalConfig = &Config{DispatcharrURL: srv.URL}
	pm := &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		stopCh:              make(chan struct{}),
		notifyCh:            make(chan struct{}, 1),
		pollCh:              make(chan struct{}, 1),
	}
	pm.pollCapacityOnce()

	capReport := pm.GetLatestCapacity()
	if capReport == nil {
		t.Fatal("expected unavailable capacity report after oversized response")
	}
	if capReport.Status != "unavailable" || !strings.Contains(capReport.Error, "exceeded") {
		t.Fatalf("expected unavailable status with exceeded error, got %+v", capReport)
	}
}
