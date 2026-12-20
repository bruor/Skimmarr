package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestUpstreamCheckRedirectEnforcesAllowedHosts(t *testing.T) {
	origConfig := GlobalConfig
	origClient := UpstreamHTTPClient
	defer func() {
		GlobalConfig = origConfig
		UpstreamHTTPClient = origClient
	}()

	var blockedHits atomic.Int32
	blockedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		blockedHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer blockedSrv.Close()

	allowedDestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer allowedDestSrv.Close()

	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-blocked":
			http.Redirect(w, r, blockedSrv.URL+"/secret", http.StatusFound)
		case "/to-allowed":
			http.Redirect(w, r, allowedDestSrv.URL+"/movie.mp4", http.StatusFound)
		case "/to-file":
			http.Redirect(w, r, "file:///etc/passwd", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer redirectSrv.Close()

	uRedirect, _ := url.Parse(redirectSrv.URL)
	uAllowedDest, _ := url.Parse(allowedDestSrv.URL)

	GlobalConfig = &Config{
		AllowedHosts: []string{uRedirect.Host, uAllowedDest.Host},
	}
	InitHTTPClient()

	// Blocked redirect host must fail before hitting blockedSrv.
	resp, err := UpstreamHTTPClient.Get(redirectSrv.URL + "/to-blocked")
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "unauthorized host") {
		t.Fatalf("expected unauthorized host redirect error, got resp=%v err=%v", resp, err)
	}
	if blockedHits.Load() != 0 {
		t.Fatalf("expected blockedSrv not to be hit, got %d hits", blockedHits.Load())
	}

	// Non-http(s) redirect scheme must be blocked.
	respFile, errFile := UpstreamHTTPClient.Get(redirectSrv.URL + "/to-file")
	if respFile != nil {
		_ = respFile.Body.Close()
	}
	if errFile == nil || !strings.Contains(errFile.Error(), "unauthorized host") {
		t.Fatalf("expected unauthorized error for file:// redirect, got resp=%v err=%v", respFile, errFile)
	}

	// Redirect to an allowed host succeeds.
	respOk, errOk := UpstreamHTTPClient.Get(redirectSrv.URL + "/to-allowed")
	if errOk != nil {
		t.Fatalf("expected redirect to allowed host to succeed, got %v", errOk)
	}
	body, _ := io.ReadAll(respOk.Body)
	_ = respOk.Body.Close()
	if respOk.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("unexpected response from allowed redirect: code=%d body=%q", respOk.StatusCode, string(body))
	}

	// Empty AllowedHosts permits any http(s) redirect.
	GlobalConfig = &Config{}
	respOpen, errOpen := UpstreamHTTPClient.Get(redirectSrv.URL + "/to-blocked")
	if errOpen != nil {
		t.Fatalf("expected redirect to succeed when AllowedHosts empty, got %v", errOpen)
	}
	_ = respOpen.Body.Close()
	if blockedHits.Load() != 1 {
		t.Fatalf("expected 1 hit on blockedSrv with empty AllowedHosts, got %d", blockedHits.Load())
	}
}

func TestUpstreamTLSInsecureSkipVerifyToggle(t *testing.T) {
	origConfig := GlobalConfig
	origClient := UpstreamHTTPClient
	defer func() {
		GlobalConfig = origConfig
		UpstreamHTTPClient = origClient
	}()

	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer tlsSrv.Close()

	// Strict TLS verification fails on self-signed cert.
	GlobalConfig = &Config{}
	GlobalConfig.SetUpstreamTLSInsecureSkipVerify(false)
	InitHTTPClient()
	respStrict, errStrict := UpstreamHTTPClient.Get(tlsSrv.URL)
	if respStrict != nil {
		_ = respStrict.Body.Close()
	}
	if errStrict == nil {
		t.Fatal("expected TLS verification error when UPSTREAM_TLS_INSECURE_SKIP_VERIFY=false")
	}

	// Default unset (legacy compat = true) succeeds.
	GlobalConfig = &Config{}
	InitHTTPClient()
	respDefault, errDefault := UpstreamHTTPClient.Get(tlsSrv.URL)
	if errDefault != nil {
		t.Fatalf("expected default unset TLS skip-verify=true to succeed, got %v", errDefault)
	}
	_ = respDefault.Body.Close()

	// Explicit true succeeds.
	GlobalConfig.SetUpstreamTLSInsecureSkipVerify(true)
	InitHTTPClient()
	respSkip, errSkip := UpstreamHTTPClient.Get(tlsSrv.URL)
	if errSkip != nil {
		t.Fatalf("expected explicit TLS skip-verify=true to succeed, got %v", errSkip)
	}
	_ = respSkip.Body.Close()
}

func TestUpstreamPerRequestCookieIsolationAcrossUsers(t *testing.T) {
	origConfig := GlobalConfig
	origClient := UpstreamHTTPClient
	defer func() {
		GlobalConfig = origConfig
		UpstreamHTTPClient = origClient
	}()

	GlobalConfig = &Config{}
	InitHTTPClient()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/login-redirect":
			http.SetCookie(w, &http.Cookie{
				Name:  "session",
				Value: "userA-secret",
				Path:  "/",
			})
			http.Redirect(w, r, "/target", http.StatusFound)
		case "/target":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(r.Header.Get("Cookie")))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Request 1 propagates Set-Cookie within its own redirect chain.
	resp1, err := UpstreamHTTPClient.Get(srv.URL + "/login-redirect")
	if err != nil {
		t.Fatalf("request 1 failed: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if !strings.Contains(string(body1), "session=userA-secret") {
		t.Fatalf("expected redirect chain to carry session cookie, got %q", string(body1))
	}

	// Request 2 as another user must NOT inherit Request 1's cookie.
	resp2, err := UpstreamHTTPClient.Get(srv.URL + "/target")
	if err != nil {
		t.Fatalf("request 2 failed: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body2) != "" {
		t.Fatalf("expected no leaked Cookie on separate request, got %q", string(body2))
	}
}

func TestRedactUpstreamURLAndExternalBoundaries(t *testing.T) {
	origConfig := GlobalConfig
	origRegistry := GlobalRegistry
	origPM := GlobalPrehydrationManager
	origStorage := GlobalStorage
	defer func() {
		GlobalConfig = origConfig
		GlobalRegistry = origRegistry
		GlobalPrehydrationManager = origPM
		GlobalStorage = origStorage
	}()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "basic_auth",
			in:   "https://alice:hunter2@cdn.example.com/v.mp4",
			want: "https://REDACTED@cdn.example.com/v.mp4",
		},
		{
			name: "xc_typed_movie",
			in:   "http://iptv.host:8080/movie/alice/hunter2/12345.mkv",
			want: "http://iptv.host:8080/movie/REDACTED/REDACTED/12345.mkv",
		},
		{
			name: "sensitive_query_params_preserve_benign",
			in:   "http://cdn.example/v.mp4?token=abc&password=xyz&session_id=vod_1",
			want: "http://cdn.example/v.mp4?password=REDACTED&session_id=vod_1&token=REDACTED",
		},
		{
			name: "dispatcharr_url_unchanged",
			in:   "http://dispatcharr:9191/proxy/vod/movie/11111111-2222-3333-4444-555555555555",
			want: "http://dispatcharr:9191/proxy/vod/movie/11111111-2222-3333-4444-555555555555",
		},
	}
	for _, tc := range cases {
		if got := redactUpstreamURL(tc.in); got != tc.want {
			t.Fatalf("%s: redactUpstreamURL(%q) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
	}

	// Ensure redacted XC URL still preserves metadata parsing for movie ID.
	xcRedacted := redactUpstreamURL("http://iptv.host:8080/movie/alice/hunter2/12345.mkv")
	cType, itemID, itemKey, ok := parseXCVODItem(xcRedacted)
	if !ok || cType != "movie" || itemID != "12345" || itemKey != "xc_movie:12345" {
		t.Fatalf("parseXCVODItem failed on redacted XC URL %q: (%q,%q,%q,%v)", xcRedacted, cType, itemID, itemKey, ok)
	}

	// S3 metadata redacts x-amz-meta-upstream-url.
	s3b := &S3StorageBackend{}
	metaMap := s3b.metaToMap(FileMeta{URL: "http://iptv.host:8080/movie/alice/hunter2/12345.mkv"})
	if got := metaMap["upstream-url"]; got != "http://iptv.host:8080/movie/REDACTED/REDACTED/12345.mkv" {
		t.Fatalf("expected S3 upstream-url metadata to be redacted, got %q", got)
	}

	// Dashboard snapshot & /api/sessions redact active files, probes, sessions, and queued prehydrations.
	tmpDir := t.TempDir()
	GlobalConfig = &Config{
		StorageBackend: "disk",
		CacheDir:       tmpDir,
		TmpDir:         tmpDir,
		StateDir:       tmpDir,
	}
	GlobalStorage = nil
	const rawSecretURL = "http://iptv.host:8080/series/alice/hunter2/98765.mkv"
	const rawNextURL = "http://iptv.host:8080/series/alice/hunter2/98766.mkv"
	const wantSecretRedacted = "http://iptv.host:8080/series/REDACTED/REDACTED/98765.mkv"
	const wantNextRedacted = "http://iptv.host:8080/series/REDACTED/REDACTED/98766.mkv"

	GlobalRegistry = &CacheRegistry{
		Files: map[string]*FileCacheState{
			"active.mkv": {
				Key:              "active.mkv",
				URL:              rawSecretURL,
				NextURLs:         []string{rawNextURL},
				TotalSize:        1024,
				DiskMaterialized: true,
				WriterActive:     true,
				RangeSet:         NewRangeSet(),
				DiskRangeSet:     NewRangeSet(),
				Gaps:             &GapTracker{},
			},
			"probe.mkv": {
				Key:          "probe.mkv",
				URL:          rawSecretURL,
				NextURLs:     []string{rawNextURL},
				TotalSize:    1024,
				IsProbe:      true,
				RangeSet:     NewRangeSet(),
				DiskRangeSet: NewRangeSet(),
				Gaps:         &GapTracker{},
			},
		},
		Connections: map[string]*ClientConnection{
			"c1": {
				ID:        "c1",
				Key:       "active.mkv",
				URL:       rawSecretURL,
				Username:  "bob",
				Offset:    128,
				TotalSize: 1024,
			},
		},
		Sessions: map[string]*ClientSession{
			"s1": {
				ID:          "s1",
				Key:         "active.mkv",
				URL:         rawSecretURL,
				Username:    "bob",
				Offset:      128,
				MaxOffset:   128,
				TotalSize:   1024,
				LastActive:  time.Now(),
				ActiveConns: 1,
				Conns:       map[string]*SessionConnInfo{"c1": {}},
			},
		},
		FailedProbes: make(map[string]failedProbeEntry),
		stopCh:       make(chan struct{}),
	}
	GlobalPrehydrationManager = &PrehydrationManager{
		activePrehydrations: make(map[string]bool),
		queue: []*PrehydrationTask{
			{TargetURL: rawSecretURL, NextURLs: []string{rawNextURL}},
		},
		stopCh: make(chan struct{}),
	}

	snap := collectDashboardSnapshot()
	if len(snap.ActiveFiles) != 1 || snap.ActiveFiles[0].URL != wantSecretRedacted || snap.ActiveFiles[0].NextURLs[0] != wantNextRedacted {
		t.Fatalf("expected active file URLs redacted, got %+v", snap.ActiveFiles)
	}
	if len(snap.ProbeBuffers) != 1 || snap.ProbeBuffers[0].URL != wantSecretRedacted || snap.ProbeBuffers[0].NextURLs[0] != wantNextRedacted {
		t.Fatalf("expected probe buffer URLs redacted, got %+v", snap.ProbeBuffers)
	}
	if len(snap.ActiveSessions) != 1 || snap.ActiveSessions[0].URL != wantSecretRedacted {
		t.Fatalf("expected dashboard session URL redacted, got %+v", snap.ActiveSessions)
	}
	if len(snap.QueuedPrehydrationsList) != 1 || snap.QueuedPrehydrationsList[0].URL != wantSecretRedacted || snap.QueuedPrehydrationsList[0].NextURLs[0] != wantNextRedacted {
		t.Fatalf("expected queued prehydration URLs redacted, got %+v", snap.QueuedPrehydrationsList)
	}
	// Ensure internal state was NOT mutated.
	if GlobalRegistry.Files["active.mkv"].URL != rawSecretURL {
		t.Fatal("internal FileCacheState.URL must not be mutated by dashboard snapshot")
	}

	rec := httptest.NewRecorder()
	handleAPISessions(rec, httptest.NewRequest(http.MethodGet, "/api/sessions", nil))
	var sessionsResp struct {
		Sessions []ClientSession `json:"sessions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sessionsResp); err != nil {
		t.Fatalf("failed decoding /api/sessions: %v", err)
	}
	if len(sessionsResp.Sessions) != 1 || sessionsResp.Sessions[0].URL != wantSecretRedacted {
		t.Fatalf("expected /api/sessions URL redacted, got %+v", sessionsResp.Sessions)
	}
}
