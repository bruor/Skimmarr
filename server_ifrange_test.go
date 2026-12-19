package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHandleMediaStreamIfRangeValidators(t *testing.T) {
	origConfig := GlobalConfig
	origStorage := GlobalStorage
	origRegistry := GlobalRegistry
	origCacheIndex := GlobalCacheIndex
	origS3Index := GlobalS3Index
	origPM := GlobalPrehydrationManager
	origHTTPClient := UpstreamHTTPClient
	defer func() {
		WaitForPendingCommits()
		GlobalConfig = origConfig
		GlobalStorage = origStorage
		GlobalRegistry = origRegistry
		GlobalCacheIndex = origCacheIndex
		GlobalS3Index = origS3Index
		GlobalPrehydrationManager = origPM
		UpstreamHTTPClient = origHTTPClient
	}()

	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = byte((i*31 + 17) % 256)
	}

	setupDiskEnv := func(t *testing.T) (string, string) {
		t.Helper()
		tmpRoot := t.TempDir()
		cacheDir := filepath.Join(tmpRoot, "cache")
		tmpDir := filepath.Join(tmpRoot, "tmp")
		stateDir := filepath.Join(tmpRoot, "state")
		for _, d := range []string{cacheDir, tmpDir, stateDir} {
			if err := os.MkdirAll(d, 0755); err != nil {
				t.Fatal(err)
			}
		}
		GlobalConfig = &Config{
			StorageBackend:        "disk",
			CacheDir:              cacheDir,
			TmpDir:                tmpDir,
			StateDir:              stateDir,
			CacheMaxBytes:         64 * 1024 * 1024,
			CacheMaxItemPct:       100,
			TmpFileMaxBytes:       64 * 1024 * 1024,
			MaxUpstreamWorkers:      2,
			MinReadThresholdBytes:   1024 * 1024,
			CacheRevalidateInterval: 1 * time.Hour,
		}
		GlobalStorage = NewLocalStorageBackend(cacheDir, tmpDir)
		GlobalRegistry = &CacheRegistry{
			Files:        make(map[string]*FileCacheState),
			Connections:  make(map[string]*ClientConnection),
			Sessions:     make(map[string]*ClientSession),
			FailedProbes: make(map[string]failedProbeEntry),
			probeLRU:     make([]string, 0, 16),
			stopCh:       make(chan struct{}),
		}
		GlobalCacheIndex = nil
		GlobalS3Index = nil
		GlobalPrehydrationManager = nil
		UpstreamHTTPClient = &http.Client{Timeout: 10 * time.Second}
		return cacheDir, tmpDir
	}

	t.Run("CacheHIT_IfRangeWithLastModifiedAndETag", func(t *testing.T) {
		cacheDir, _ := setupDiskEnv(t)
		const lastModStr = "Wed, 21 Oct 2015 07:28:00 GMT"
		targetURL := "http://upstream.invalid/hit-validators.mp4"
		key, ext := getCacheKeyAndExt(targetURL)
		cacheFileName := key + ext
		cacheFilePath := filepath.Join(cacheDir, cacheFileName)
		if err := os.WriteFile(cacheFilePath, payload, 0644); err != nil {
			t.Fatal(err)
		}
		metaBytes, err := json.Marshal(FileMeta{
			URL:          targetURL,
			TotalSize:    int64(len(payload)),
			ContentType:  "video/mp4",
			ETag:          "abc123",
			LastModified:  lastModStr,
			LastValidated: time.Now().Unix(),
			Completed:     true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cacheFilePath+".json", metaBytes, 0644); err != nil {
			t.Fatal(err)
		}

		srv := httptest.NewServer(newServerMux())
		defer srv.Close()
		b64 := base64.RawURLEncoding.EncodeToString([]byte(targetURL))

		// Matching If-Range Last-Modified -> 206
		req1, _ := http.NewRequest(http.MethodGet, srv.URL+"/u/"+b64, nil)
		req1.Header.Set("Range", "bytes=64-127")
		req1.Header.Set("If-Range", lastModStr)
		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatal(err)
		}
		body1, _ := io.ReadAll(resp1.Body)
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusPartialContent {
			t.Fatalf("expected 206 for matching Last-Modified If-Range, got %d", resp1.StatusCode)
		}
		if got := resp1.Header.Get("X-Cache"); got != "HIT" {
			t.Fatalf("expected X-Cache HIT, got %q", got)
		}
		if got := resp1.Header.Get("ETag"); got != `"abc123"` {
			t.Fatalf("expected quoted ETag %q, got %q", `"abc123"`, got)
		}
		if !bytes.Equal(body1, payload[64:128]) {
			t.Fatalf("body mismatch for Last-Modified If-Range: got %d bytes", len(body1))
		}

		// Matching If-Range ETag -> 206
		req2, _ := http.NewRequest(http.MethodGet, srv.URL+"/u/"+b64, nil)
		req2.Header.Set("Range", "bytes=128-191")
		req2.Header.Set("If-Range", `"abc123"`)
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatal(err)
		}
		body2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusPartialContent {
			t.Fatalf("expected 206 for matching ETag If-Range, got %d", resp2.StatusCode)
		}
		if !bytes.Equal(body2, payload[128:192]) {
			t.Fatalf("body mismatch for ETag If-Range: got %d bytes", len(body2))
		}

		// Stale If-Range ETag -> 200 full body
		req3, _ := http.NewRequest(http.MethodGet, srv.URL+"/u/"+b64, nil)
		req3.Header.Set("Range", "bytes=128-191")
		req3.Header.Set("If-Range", `"stale-etag"`)
		resp3, err := http.DefaultClient.Do(req3)
		if err != nil {
			t.Fatal(err)
		}
		body3, _ := io.ReadAll(resp3.Body)
		_ = resp3.Body.Close()
		if resp3.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 for stale ETag If-Range, got %d", resp3.StatusCode)
		}
		if !bytes.Equal(body3, payload) {
			t.Fatalf("expected full payload for stale ETag If-Range, got %d bytes", len(body3))
		}
	})

	t.Run("CacheHIT_FallbackToFileModTime", func(t *testing.T) {
		cacheDir, _ := setupDiskEnv(t)
		fixedTime := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
		targetURL := "http://upstream.invalid/hit-modtime.mp4"
		key, ext := getCacheKeyAndExt(targetURL)
		cacheFilePath := filepath.Join(cacheDir, key+ext)
		if err := os.WriteFile(cacheFilePath, payload, 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(cacheFilePath, fixedTime, fixedTime); err != nil {
			t.Fatal(err)
		}
		metaBytes, err := json.Marshal(FileMeta{
			URL:         targetURL,
			TotalSize:   int64(len(payload)),
			ContentType: "video/mp4",
			Completed:   true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cacheFilePath+".json", metaBytes, 0644); err != nil {
			t.Fatal(err)
		}

		srv := httptest.NewServer(newServerMux())
		defer srv.Close()
		b64 := base64.RawURLEncoding.EncodeToString([]byte(targetURL))

		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/u/"+b64, nil)
		req.Header.Set("Range", "bytes=16-31")
		req.Header.Set("If-Range", fixedTime.Format(http.TimeFormat))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("expected 206 using file ModTime fallback, got %d", resp.StatusCode)
		}
		if !bytes.Equal(body, payload[16:32]) {
			t.Fatalf("body mismatch for ModTime fallback: got %d bytes", len(body))
		}
	})

	t.Run("CacheMISS_IfRangeWithLastModifiedAndETag", func(t *testing.T) {
		setupDiskEnv(t)
		fixedModTime := time.Date(2015, 10, 21, 7, 28, 0, 0, time.UTC)
		const lastModStr = "Wed, 21 Oct 2015 07:28:00 GMT"
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "video/mp4")
			w.Header().Set("ETag", `"miss-etag"`)
			w.Header().Set("Accept-Ranges", "bytes")
			http.ServeContent(w, r, "video.mp4", fixedModTime, bytes.NewReader(payload))
		}))
		defer upstream.Close()

		srv := httptest.NewServer(newServerMux())
		defer srv.Close()

		urlA := upstream.URL + "/miss-a.mp4"
		b64A := base64.RawURLEncoding.EncodeToString([]byte(urlA))

		headReq, _ := http.NewRequest(http.MethodHead, srv.URL+"/u/"+b64A, nil)
		headResp, err := http.DefaultClient.Do(headReq)
		if err != nil {
			t.Fatal(err)
		}
		_ = headResp.Body.Close()
		if headResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on HEAD, got %d", headResp.StatusCode)
		}
		if got := headResp.Header.Get("ETag"); got != `"miss-etag"` {
			t.Fatalf("expected HEAD ETag %q, got %q", `"miss-etag"`, got)
		}
		if got := headResp.Header.Get("Last-Modified"); got != lastModStr {
			t.Fatalf("expected HEAD Last-Modified %q, got %q", lastModStr, got)
		}

		req1, _ := http.NewRequest(http.MethodGet, srv.URL+"/u/"+b64A, nil)
		req1.Header.Set("Range", "bytes=64-127")
		req1.Header.Set("If-Range", lastModStr)
		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatal(err)
		}
		body1, _ := io.ReadAll(resp1.Body)
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusPartialContent {
			t.Fatalf("expected 206 on MISS Last-Modified If-Range, got %d", resp1.StatusCode)
		}
		if got := resp1.Header.Get("X-Cache"); got != "MISS" {
			t.Fatalf("expected X-Cache MISS, got %q", got)
		}
		if !bytes.Equal(body1, payload[64:128]) {
			t.Fatalf("MISS Last-Modified body mismatch: got %d bytes", len(body1))
		}

		urlB := upstream.URL + "/miss-b.mp4"
		b64B := base64.RawURLEncoding.EncodeToString([]byte(urlB))
		req2, _ := http.NewRequest(http.MethodGet, srv.URL+"/u/"+b64B, nil)
		req2.Header.Set("Range", "bytes=128-191")
		req2.Header.Set("If-Range", `"miss-etag"`)
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatal(err)
		}
		body2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusPartialContent {
			t.Fatalf("expected 206 on MISS ETag If-Range, got %d", resp2.StatusCode)
		}
		if got := resp2.Header.Get("X-Cache"); got != "MISS" {
			t.Fatalf("expected X-Cache MISS, got %q", got)
		}
		if !bytes.Equal(body2, payload[128:192]) {
			t.Fatalf("MISS ETag body mismatch: got %d bytes", len(body2))
		}
	})
}
