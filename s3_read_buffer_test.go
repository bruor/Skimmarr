package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func saveAndRestoreReadBufferTestGlobals(t *testing.T) {
	t.Helper()
	oldCfg := GlobalConfig
	oldStorage := GlobalStorage
	oldRegistry := GlobalRegistry
	oldHealth := getGlobalStorageHealth()
	t.Cleanup(func() {
		GlobalConfig = oldCfg
		GlobalStorage = oldStorage
		GlobalRegistry = oldRegistry
		setGlobalStorageHealth(oldHealth)
	})
}

func newTestS3BackendWithMock(t *testing.T, modifyCfg func(*S3Config)) (*MockS3Server, *S3StorageBackend) {
	t.Helper()
	mockS3 := NewMockS3Server("test-bucket")
	t.Cleanup(mockS3.Close)

	cfg := S3Config{
		Endpoint:              mockS3.URL(),
		Bucket:                "test-bucket",
		AccessKey:             "test-access",
		SecretKey:             "test-secret",
		Region:                "us-east-1",
		UsePathStyle:          true,
		DisableSSL:            true,
		ChunkSize:             64 * 1024 * 1024,
		UploadConcurrency:     4,
		RecomposeConcurrency:  4,
		RequestTimeout:        5 * time.Second,
		ResponseHeaderTimeout: 2 * time.Second,
		RecomposeTimeout:      30 * time.Second,
		ReadBufferSize:        defaultS3ReadBufferSize,
		ReadBufferMaxBytes:    defaultS3ReadBufferMaxBytes,
		ReadBufferMaxBytesSet: true,
	}
	if modifyCfg != nil {
		modifyCfg(&cfg)
	}

	backend, err := NewS3StorageBackend(cfg)
	if err != nil {
		t.Fatalf("NewS3StorageBackend failed: %v", err)
	}
	t.Cleanup(func() {
		backend.readTransport.CloseIdleConnections()
		backend.writeTransport.CloseIdleConnections()
		backend.controlTransport.CloseIdleConnections()
	})
	return mockS3, backend
}

func putMockObjectFromBytes(t *testing.T, backend *S3StorageBackend, key string, data []byte) {
	t.Helper()
	tmpFile := filepath.Join(t.TempDir(), filepath.Base(key))
	if err := os.WriteFile(tmpFile, data, 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if err := backend.UploadFromFile(context.Background(), key, tmpFile, FileMeta{TotalSize: int64(len(data))}); err != nil {
		t.Fatalf("UploadFromFile failed: %v", err)
	}
}

func parseMockRangeHeader(hdr string, totalSize int64) (int64, int64) {
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, totalSize - 1
	}
	parts := strings.SplitN(strings.TrimPrefix(hdr, "bytes="), "-", 2)
	start, _ := strconv.ParseInt(parts[0], 10, 64)
	end := totalSize - 1
	if parts[1] != "" {
		if parsed, err := strconv.ParseInt(parts[1], 10, 64); err == nil && parsed < end {
			end = parsed
		}
	}
	return start, end
}

func assertNoPrefetchGoroutinesLeaked(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	buf := make([]byte, 256*1024)
	for {
		n := runtime.Stack(buf, true)
		if !bytes.Contains(buf[:n], []byte("prefetchLoop")) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Leaked s3SlidingBuffer prefetchLoop goroutine(s):\n%s", string(buf[:n]))
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestS3SegregatedHTTP11Transports(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)
	mockS3, backend := newTestS3BackendWithMock(t, nil)

	if backend.readTransport == nil || backend.writeTransport == nil || backend.controlTransport == nil {
		t.Fatalf("Expected read/write/control transports to all be non-nil")
	}
	if backend.readTransport == backend.writeTransport ||
		backend.readTransport == backend.controlTransport ||
		backend.writeTransport == backend.controlTransport {
		t.Fatalf("Expected read, write, and control transports to be 3 distinct instances")
	}
	for name, tr := range map[string]*http.Transport{
		"readTransport":    backend.readTransport,
		"writeTransport":   backend.writeTransport,
		"controlTransport": backend.controlTransport,
	} {
		if tr.ForceAttemptHTTP2 {
			t.Errorf("%s: expected ForceAttemptHTTP2 == false", name)
		}
		if tr.TLSNextProto == nil || len(tr.TLSNextProto) != 0 {
			t.Errorf("%s: expected non-nil empty TLSNextProto map, got %v", name, tr.TLSNextProto)
		}
		if tr.IdleConnTimeout != defaultS3IdleConnTimeout {
			t.Errorf("%s: expected IdleConnTimeout %v, got %v", name, defaultS3IdleConnTimeout, tr.IdleConnTimeout)
		}
	}

	fastPayload := makeDeterministicPayload(64 * 1024)
	putMockObjectFromBytes(t, backend, "fast-read.mkv", fastPayload)

	putStarted := make(chan struct{})
	releasePut := make(chan struct{})
	var putOnce sync.Once
	mockS3.RawHook = func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "slow-upload.mkv") {
			putOnce.Do(func() { close(putStarted) })
			select {
			case <-releasePut:
				return false
			case <-r.Context().Done():
				return true
			}
		}
		return false
	}

	uploadDone := make(chan error, 1)
	go func() {
		uploadDone <- backend.UploadChunk(context.Background(), "slow-upload.mkv", 0, bytes.NewReader(make([]byte, 1024)), 1024)
	}()

	select {
	case <-putStarted:
	case <-time.After(3 * time.Second):
		close(releasePut)
		t.Fatalf("Timed out waiting for blocked PutObject to reach server")
	}

	// While writeClient is blocked mid-PutObject, readClient & controlClient must succeed quickly.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, exists, err := backend.Stat(ctx, "fast-read.mkv"); err != nil || !exists {
		close(releasePut)
		t.Fatalf("controlClient Stat blocked by stalled writeClient: exists=%v err=%v", exists, err)
	}

	reader, err := backend.OpenWithMeta(ctx, "fast-read.mkv", &FileMeta{TotalSize: int64(len(fastPayload))}, TierS3)
	if err != nil {
		close(releasePut)
		t.Fatalf("OpenWithMeta failed while PutObject blocked: %v", err)
	}
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || !bytes.Equal(got, fastPayload) {
		close(releasePut)
		t.Fatalf("readClient ReadAll failed while PutObject blocked: len=%d err=%v", len(got), err)
	}

	close(releasePut)
	if err := <-uploadDone; err != nil {
		t.Fatalf("Blocked upload failed after release: %v", err)
	}
	assertNoPrefetchGoroutinesLeaked(t)
}

func TestS3SlidingBufferStreamingDeliveryAndReadAhead(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	totalSize := int64(8 * 1024 * 1024)
	payload := makeDeterministicPayload(int(totalSize))
	mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
		cfg.ReadBufferSize = 16 * 1024 * 1024
		cfg.ReadAheadSize = 4 * 1024 * 1024
		cfg.ReadBufferMaxBytes = 64 * 1024 * 1024
		cfg.ReadBufferMaxBytesSet = true
	})
	putMockObjectFromBytes(t, backend, "stream-ahead.mkv", payload)

	var hookMode atomic.Int32 // 1: stream partial first span & stall tail, 2: stall all new GETs
	releaseFirstTail := make(chan struct{})
	var closeTailOnce sync.Once
	defer closeTailOnce.Do(func() { close(releaseFirstTail) })

	var aheadDelayCalls atomic.Int32
	mockS3.RawHook = func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodGet || !strings.Contains(r.URL.Path, "vod/stream-ahead.mkv") {
			return false
		}
		mode := hookMode.Load()
		start, end := parseMockRangeHeader(r.Header.Get("Range"), totalSize)
		if mode == 1 && start == 0 {
			sliceLen := end - start + 1
			firstBurst := int64(256 * 1024)
			if firstBurst > sliceLen {
				firstBurst = sliceLen
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
			w.Header().Set("Content-Length", strconv.FormatInt(sliceLen, 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start : start+firstBurst])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-releaseFirstTail:
			case <-r.Context().Done():
				return true
			}
			if firstBurst < sliceLen {
				_, _ = w.Write(payload[start+firstBurst : end+1])
			}
			return true
		}
		if mode == 2 {
			aheadDelayCalls.Add(1)
			select {
			case <-time.After(1500 * time.Millisecond):
			case <-r.Context().Done():
				return true
			}
		}
		return false
	}

	hookMode.Store(1)
	ctx := WithS3ReadClientInfo(context.Background(), S3ReadClientInfo{
		ClientIP:  "10.0.0.20",
		UserAgent: "VLC/3.0.21",
		Username:  "viewer1",
	})
	reader, err := backend.OpenWithMeta(ctx, "stream-ahead.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta failed: %v", err)
	}
	defer reader.Close()

	// Verify first 64 KB arrives before the rest of the 2 MB span is even transmitted.
	firstReadDone := make(chan error, 1)
	firstBuf := make([]byte, 64*1024)
	go func() {
		_, rerr := io.ReadFull(reader, firstBuf)
		firstReadDone <- rerr
	}()

	select {
	case rerr := <-firstReadDone:
		if rerr != nil {
			t.Fatalf("Streaming initial Read failed: %v", rerr)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatalf("Initial Read blocked waiting for full span (not streaming)")
	}
	if !bytes.Equal(firstBuf, payload[:64*1024]) {
		t.Fatalf("First streaming bytes mismatch")
	}

	// Let the first span complete and prefetch ahead window [2MB, 4MB).
	closeTailOnce.Do(func() { close(releaseFirstTail) })
	sr := reader.(*s3ReadSeeker)
	deadline := time.Now().Add(3 * time.Second)
	for {
		sr.buf.mu.Lock()
		aheadReady := sr.buf.spanCoversLocked(3*1024*1024) != nil && sr.buf.totalSpanBytesLocked() >= 3*1024*1024
		var spDone bool
		if sp := sr.buf.spanCoversLocked(3 * 1024 * 1024); sp != nil {
			sp.mu.Lock()
			spDone = sp.done && sp.err == nil
			sp.mu.Unlock()
		}
		sr.buf.mu.Unlock()
		if aheadReady && spDone {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Timed out waiting for async ahead prefetch to populate 3MB+")
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Inject latency spike on any new GETs; reading through buffered [64KB, 3MB) must finish quickly.
	hookMode.Store(2)
	readStart := time.Now()
	bufferedRest := make([]byte, 3*1024*1024-64*1024)
	if _, err := io.ReadFull(reader, bufferedRest); err != nil {
		t.Fatalf("ReadFull from prefetched ahead window failed: %v", err)
	}
	if elapsed := time.Since(readStart); elapsed > 500*time.Millisecond {
		t.Fatalf("Reads from buffered ahead window stalled on latency spike (%v)", elapsed)
	}
	if !bytes.Equal(bufferedRest, payload[64*1024:3*1024*1024]) {
		t.Fatalf("Buffered ahead payload mismatch")
	}

	_ = reader.Close()
	assertNoPrefetchGoroutinesLeaked(t)
}

func TestS3SlidingBufferSkipBackLookbackAndAheadRetention(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	totalSize := int64(12 * 1024 * 1024)
	payload := makeDeterministicPayload(int(totalSize))
	mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
		cfg.ReadBufferSize = 12 * 1024 * 1024
		cfg.ReadAheadSize = 3 * 1024 * 1024 // lookback = 9 MB
		cfg.ReadBufferMaxBytes = 64 * 1024 * 1024
		cfg.ReadBufferMaxBytesSet = true
	})
	putMockObjectFromBytes(t, backend, "skip-back.mkv", payload)

	var reqMu sync.Mutex
	type rangeReq struct{ start, end int64 }
	var gets []rangeReq
	mockS3.RequestHook = func(r *http.Request) int {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "vod/skip-back.mkv") {
			s, e := parseMockRangeHeader(r.Header.Get("Range"), totalSize)
			reqMu.Lock()
			gets = append(gets, rangeReq{s, e})
			reqMu.Unlock()
		}
		return 0
	}

	info := S3ReadClientInfo{
		ClientIP:  "198.51.100.12",
		UserAgent: "VLC/3.0.20 LibVLC/3.0.20",
		Username:  "alice",
	}

	// Read 6 MB (> 5 MB MIN_READ_THRESHOLD_BYTES so closing retains buffer in grace).
	r1, err := backend.OpenWithMeta(WithS3ReadClientInfo(context.Background(), info), "skip-back.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta 1 failed: %v", err)
	}
	part1 := make([]byte, 6*1024*1024)
	if _, err := io.ReadFull(r1, part1); err != nil {
		t.Fatalf("ReadFull 1 failed: %v", err)
	}
	if !bytes.Equal(part1, payload[:6*1024*1024]) {
		t.Fatalf("Initial 6 MB payload mismatch")
	}

	// Wait until the full [0, 9 MB) lookback + ahead window is completed before disconnecting.
	sr1 := r1.(*s3ReadSeeker)
	deadline := time.Now().Add(3 * time.Second)
	for {
		sr1.buf.mu.Lock()
		var cursor int64
		allReady := true
		for cursor < 9*1024*1024 {
			sp := sr1.buf.spanCoversLocked(cursor)
			if sp == nil {
				allReady = false
				break
			}
			sp.mu.Lock()
			done := sp.done && sp.err == nil && int64(len(sp.data)) == sp.capacity.Load()
			spEnd := sp.endOffset()
			sp.mu.Unlock()
			if !done || spEnd <= cursor {
				allReady = false
				break
			}
			cursor = spEnd
		}
		sr1.buf.mu.Unlock()
		if allReady {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Timed out waiting for [0, 9 MB) ahead+lookback spans to finish (covered up to %d)", cursor)
		}
		time.Sleep(15 * time.Millisecond)
	}
	if err := r1.Close(); err != nil {
		t.Fatalf("Close 1 failed: %v", err)
	}

	reqMu.Lock()
	getsBeforeSkip := len(gets)
	reqMu.Unlock()

	// Reconnect within grace, skipping back to 2 MB (inside 9 MB lookback) and reading to 8 MB.
	skipInfo := info
	skipInfo.RangeStart = 2 * 1024 * 1024
	r2, err := backend.OpenWithMeta(WithS3ReadClientInfo(context.Background(), skipInfo), "skip-back.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta 2 failed: %v", err)
	}
	rewindRead := make([]byte, 6*1024*1024)
	if _, err := io.ReadFull(io.NewSectionReader(r2, 2*1024*1024, int64(len(rewindRead))), rewindRead); err != nil {
		_ = r2.Close()
		t.Fatalf("Skip-back ReadFull failed: %v", err)
	}
	if !bytes.Equal(rewindRead, payload[2*1024*1024:8*1024*1024]) {
		_ = r2.Close()
		t.Fatalf("Skip-back payload mismatch")
	}

	reqMu.Lock()
	for _, g := range gets[getsBeforeSkip:] {
		if g.start < 9*1024*1024 {
			t.Errorf("Unexpected duplicate S3 GET covering already-buffered skip-back/ahead range: %+v", g)
		}
	}
	reqMu.Unlock()

	_ = r2.Close()
	assertNoPrefetchGoroutinesLeaked(t)
}

func TestS3SlidingBufferProbeGatingScrubbingJumpEvictionAndDisabled(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	t.Run("ProbeGating", func(t *testing.T) {
		totalSize := int64(4 * 1024 * 1024)
		payload := makeDeterministicPayload(int(totalSize))
		mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
			cfg.ReadBufferSize = 8 * 1024 * 1024
			cfg.ReadAheadSize = 2 * 1024 * 1024
		})
		putMockObjectFromBytes(t, backend, "probe.mkv", payload)

		var reqMu sync.Mutex
		var maxReqLen int64
		mockS3.RequestHook = func(r *http.Request) int {
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "vod/probe.mkv") {
				s, e := parseMockRangeHeader(r.Header.Get("Range"), totalSize)
				reqLen := e - s + 1
				reqMu.Lock()
				if reqLen > maxReqLen {
					maxReqLen = reqLen
				}
				reqMu.Unlock()
			}
			return 0
		}

		ctx := WithS3ReadClientInfo(context.Background(), S3ReadClientInfo{
			ClientIP:        "10.0.0.2",
			UserAgent:       "Lavf/60",
			RangeStart:      0,
			RangeEnd:        128*1024 - 1,
			HasBoundedRange: true,
			IsProbe:         true,
		})
		r, err := backend.OpenWithMeta(ctx, "probe.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
		if err != nil {
			t.Fatalf("Probe OpenWithMeta failed: %v", err)
		}
		sr := r.(*s3ReadSeeker)
		if !sr.buf.ephemeral {
			t.Fatalf("Expected bounded <=256KB probe to use ephemeral buffer")
		}
		got := make([]byte, 128*1024)
		if _, err := io.ReadFull(r, got); err != nil {
			t.Fatalf("Probe ReadFull failed: %v", err)
		}
		if !bytes.Equal(got, payload[:128*1024]) {
			t.Fatalf("Probe payload mismatch")
		}
		_ = r.Close()

		reqMu.Lock()
		gotMax := maxReqLen
		reqMu.Unlock()
		if gotMax > s3ProbeMaxBytes {
			t.Fatalf("Expected probe GET length <= %d, got %d", s3ProbeMaxBytes, gotMax)
		}
		backend.readBuffers.mu.Lock()
		bucketCount := len(backend.readBuffers.buckets)
		backend.readBuffers.mu.Unlock()
		if bucketCount != 0 {
			t.Fatalf("Expected 0 retained buckets for probe, got %d", bucketCount)
		}
		assertNoPrefetchGoroutinesLeaked(t)
	})

	t.Run("ScrubBelowThresholdDroppedOnClose", func(t *testing.T) {
		totalSize := int64(8 * 1024 * 1024)
		payload := makeDeterministicPayload(int(totalSize))
		_, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
			cfg.ReadBufferSize = 8 * 1024 * 1024
			cfg.ReadAheadSize = 2 * 1024 * 1024
		})
		putMockObjectFromBytes(t, backend, "scrub.mkv", payload)

		ctx := WithS3ReadClientInfo(context.Background(), S3ReadClientInfo{
			ClientIP:  "10.0.0.3",
			UserAgent: "ExoPlayer",
			Username:  "bob",
		})
		r, err := backend.OpenWithMeta(ctx, "scrub.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
		if err != nil {
			t.Fatalf("OpenWithMeta failed: %v", err)
		}
		buf := make([]byte, 512*1024) // < 5 MB MIN_READ_THRESHOLD_BYTES
		if _, err := io.ReadFull(r, buf); err != nil {
			t.Fatalf("ReadFull failed: %v", err)
		}
		_ = r.Close()

		backend.readBuffers.mu.Lock()
		bucketCount := len(backend.readBuffers.buckets)
		backend.readBuffers.mu.Unlock()
		if bucketCount != 0 {
			t.Fatalf("Expected scrub <MIN_READ_THRESHOLD_BYTES not to enter grace, got %d buckets", bucketCount)
		}
		assertNoPrefetchGoroutinesLeaked(t)
	})

	t.Run("JumpOutsideWindowCancelsAndEvicts", func(t *testing.T) {
		totalSize := int64(24 * 1024 * 1024)
		payload := makeDeterministicPayload(int(totalSize))
		mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
			cfg.ReadBufferSize = 8 * 1024 * 1024
			cfg.ReadAheadSize = 2 * 1024 * 1024 // lookback = 6 MB
			cfg.ReadBufferMaxBytes = 64 * 1024 * 1024
			cfg.ReadBufferMaxBytesSet = true
		})
		putMockObjectFromBytes(t, backend, "jump.mkv", payload)

		inFlightStarted := make(chan struct{})
		inFlightCanceled := make(chan struct{})
		var startOnce, cancelOnce sync.Once
		mockS3.RawHook = func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "vod/jump.mkv") {
				s, _ := parseMockRangeHeader(r.Header.Get("Range"), totalSize)
				if s >= 2*1024*1024 && s < 6*1024*1024 {
					startOnce.Do(func() { close(inFlightStarted) })
					<-r.Context().Done()
					cancelOnce.Do(func() { close(inFlightCanceled) })
					return true
				}
			}
			return false
		}

		ctx := WithS3ReadClientInfo(context.Background(), S3ReadClientInfo{
			ClientIP:  "10.0.0.4",
			UserAgent: "VLC/3.0",
		})
		r, err := backend.OpenWithMeta(ctx, "jump.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
		if err != nil {
			t.Fatalf("OpenWithMeta failed: %v", err)
		}
		defer r.Close()

		headBuf := make([]byte, 256*1024)
		if _, err := io.ReadFull(r, headBuf); err != nil {
			t.Fatalf("Initial ReadFull failed: %v", err)
		}

		select {
		case <-inFlightStarted:
		case <-time.After(3 * time.Second):
			t.Fatalf("Timed out waiting for background prefetch span to start")
		}

		// Jump to offset 18 MB (far outside [0, 2MB] ahead / 6MB lookback).
		jumpBuf := make([]byte, 256*1024)
		if n, err := r.ReadAt(jumpBuf, 18*1024*1024); err != nil || n != len(jumpBuf) {
			t.Fatalf("Jump ReadAt failed: n=%d err=%v", n, err)
		}
		if !bytes.Equal(jumpBuf, payload[18*1024*1024:18*1024*1024+256*1024]) {
			t.Fatalf("Jump ReadAt payload mismatch")
		}

		select {
		case <-inFlightCanceled:
		case <-time.After(2 * time.Second):
			t.Fatalf("Expected out-of-window jump to cancel stalled ahead GET")
		}

		sr := r.(*s3ReadSeeker)
		sr.buf.mu.Lock()
		for _, sp := range sr.buf.spans {
			if sp.start < 10*1024*1024 {
				t.Errorf("Expected stale pre-jump span %d..%d to be evicted", sp.start, sp.endOffset())
			}
		}
		sr.buf.mu.Unlock()

		_ = r.Close()
		assertNoPrefetchGoroutinesLeaked(t)
	})

	t.Run("UncappedGlobalMaxBytesKeepsSlidingBufferActive", func(t *testing.T) {
		totalSize := int64(4 * 1024 * 1024)
		payload := makeDeterministicPayload(int(totalSize))
		_, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
			cfg.ReadBufferMaxBytes = 0
			cfg.ReadBufferMaxBytesSet = true
		})
		putMockObjectFromBytes(t, backend, "uncapped.mkv", payload)

		bufSize, _, _, maxCap := effectiveS3ReadBufferConfig(S3Config{
			ReadBufferMaxBytes:    0,
			ReadBufferMaxBytesSet: true,
		})
		if maxCap != 0 {
			t.Fatalf("Expected effective maxTotalBytes == 0 when uncapped, got %d", maxCap)
		}
		if bufSize <= 0 {
			t.Fatalf("Expected sliding buffer size > 0 when only maxTotalBytes is 0, got %d", bufSize)
		}

		ctx := WithS3ReadClientInfo(context.Background(), S3ReadClientInfo{
			ClientIP:  "10.0.0.5",
			UserAgent: "VLC/3.0",
		})
		r, err := backend.OpenWithMeta(ctx, "uncapped.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
		if err != nil {
			t.Fatalf("OpenWithMeta failed: %v", err)
		}
		sr := r.(*s3ReadSeeker)
		if sr.buf.ephemeral {
			t.Fatalf("Expected active (non-ephemeral) sliding buffer when S3_READ_BUFFER_MAX_BYTES=0")
		}
		got, err := io.ReadAll(r)
		if err != nil || !bytes.Equal(got, payload) {
			_ = r.Close()
			t.Fatalf("ReadAll with global RAM cap disabled failed: len=%d err=%v", len(got), err)
		}
		backend.readBuffers.EnforceGlobalCap()
		backend.readBuffers.mu.Lock()
		bucketCount := len(backend.readBuffers.buckets)
		backend.readBuffers.mu.Unlock()
		if bucketCount != 1 {
			_ = r.Close()
			t.Fatalf("Expected 1 registered bucket when global RAM cap is 0, got %d", bucketCount)
		}
		_ = r.Close()

		zeroSizeMgr := &s3ReadBufferManager{bufSize: 0}
		ephemeralBuf := zeroSizeMgr.Acquire(context.Background(), "zero-buf.mkv", totalSize, 1024*1024, S3ReadClientInfo{
			ClientIP:  "10.0.0.5",
			UserAgent: "VLC/3.0",
		}, nil)
		if !ephemeralBuf.ephemeral {
			t.Fatalf("Expected ephemeral fallback when bufSize <= 0")
		}
		zeroSizeMgr.Release(ephemeralBuf)
		assertNoPrefetchGoroutinesLeaked(t)
	})
}

func TestS3SlidingBufferMultiHeadAndShallowSharing(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	totalSize := int64(24 * 1024 * 1024)
	payload := makeDeterministicPayload(int(totalSize))
	mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
		cfg.ReadBufferSize = 12 * 1024 * 1024
		cfg.ReadAheadSize = 4 * 1024 * 1024
		cfg.ReadBufferMaxBytes = 128 * 1024 * 1024
		cfg.ReadBufferMaxBytesSet = true
	})
	putMockObjectFromBytes(t, backend, "shared.mkv", payload)

	var reqMu sync.Mutex
	var getRanges []string
	mockS3.RequestHook = func(r *http.Request) int {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "vod/shared.mkv") {
			reqMu.Lock()
			getRanges = append(getRanges, r.Header.Get("Range"))
			reqMu.Unlock()
		}
		return 0
	}

	sameInfo := S3ReadClientInfo{
		ClientIP:  "203.0.113.5",
		UserAgent: "EmbyTheater/4.8",
		Username:  "family",
	}

	// 1. Concurrent active head isolation + shallow span sharing.
	r1, err := backend.OpenWithMeta(WithS3ReadClientInfo(context.Background(), sameInfo), "shared.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta r1 failed: %v", err)
	}
	b1Buf := make([]byte, 6*1024*1024)
	if _, err := io.ReadFull(r1, b1Buf); err != nil {
		_ = r1.Close()
		t.Fatalf("r1 ReadFull failed: %v", err)
	}
	sr1 := r1.(*s3ReadSeeker)
	// Ensure span covering [0, 2MB) is completed so r2 can shallow-share it.
	deadline := time.Now().Add(3 * time.Second)
	var firstSpan *s3BufSpan
	for time.Now().Before(deadline) {
		sr1.buf.mu.Lock()
		sp := sr1.buf.spanCoversLocked(0)
		var done bool
		if sp != nil {
			sp.mu.Lock()
			done = sp.done && sp.err == nil && len(sp.data) > 0
			sp.mu.Unlock()
		}
		sr1.buf.mu.Unlock()
		if done {
			firstSpan = sp
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if firstSpan == nil {
		_ = r1.Close()
		t.Fatalf("Expected completed first span on r1")
	}

	reqMu.Lock()
	getsBeforeR2 := len(getRanges)
	reqMu.Unlock()

	r2Info := sameInfo
	r2Info.RangeStart = 512 * 1024 // overlaps [0, 2MB) while r1 is still active
	r2, err := backend.OpenWithMeta(WithS3ReadClientInfo(context.Background(), r2Info), "shared.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		_ = r1.Close()
		t.Fatalf("OpenWithMeta r2 failed: %v", err)
	}
	sr2 := r2.(*s3ReadSeeker)
	if sr2.buf == sr1.buf {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("Active head sr1.buf was hijacked by concurrent r2!")
	}
	if refs := firstSpan.refCount.Load(); refs < 2 {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("Expected shallow-shared span refCount >= 2, got %d", refs)
	}

	sharedRead := make([]byte, 512*1024)
	if n, err := r2.ReadAt(sharedRead, 512*1024); err != nil || n != len(sharedRead) {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("r2 shallow-shared ReadAt failed: n=%d err=%v", n, err)
	}
	if !bytes.Equal(sharedRead, payload[512*1024:1024*1024]) {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("r2 shallow-shared bytes mismatch")
	}

	// Verify no duplicate GET for 512KB..1MB range when served via shallow share.
	reqMu.Lock()
	for _, rng := range getRanges[getsBeforeR2:] {
		if strings.HasPrefix(rng, "bytes=524288-") {
			t.Errorf("Unexpected duplicate S3 GET for shallow-shared offset 512KB: %s", rng)
		}
	}
	reqMu.Unlock()

	// Close r2 (< 5MB scrub) -> only r1 remains; close r1 (> 5MB) -> r1 enters grace.
	_ = r2.Close()
	_ = r1.Close()

	// 2. Distant idle head in grace must not be stolen by a viewer opening at 20 MB.
	farInfo := sameInfo
	farInfo.RangeStart = 20 * 1024 * 1024
	r3, err := backend.OpenWithMeta(WithS3ReadClientInfo(context.Background(), farInfo), "shared.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta r3 failed: %v", err)
	}
	sr3 := r3.(*s3ReadSeeker)
	if sr3.buf == sr1.buf {
		_ = r3.Close()
		t.Fatalf("Expected distant viewer at 20 MB not to steal idle grace head sr1 at 6 MB")
	}

	backend.readBuffers.mu.Lock()
	bKey := makeS3ClientBucketKey("shared.mkv", sameInfo)
	headCount := len(backend.readBuffers.buckets[bKey])
	backend.readBuffers.mu.Unlock()
	if headCount != 2 {
		_ = r3.Close()
		t.Fatalf("Expected 2 distinct heads in bucket (grace sr1 + active sr3), got %d", headCount)
	}

	_ = r3.Close()
	backend.readBuffers.EvictKey("shared.mkv")
	assertNoPrefetchGoroutinesLeaked(t)
}

func TestS3SlidingBufferTransientRetriesAndCircuitBreaker(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	setupHealth := func(cfg *Config, b StorageBackend) *StorageHealthMonitor {
		hm := NewStorageHealthMonitor(cfg, b)
		setGlobalStorageHealth(hm)
		return hm
	}

	t.Run("Transient503RetriesRecoverCleanly", func(t *testing.T) {
		totalSize := int64(512 * 1024)
		payload := makeDeterministicPayload(int(totalSize))
		mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
			cfg.ReadBufferSize = 4 * 1024 * 1024
			cfg.ReadAheadSize = 1 * 1024 * 1024
		})
		putMockObjectFromBytes(t, backend, "retry-503.mkv", payload)
		hm := setupHealth(&Config{StorageBackend: "s3"}, backend)

		var attempts atomic.Int32
		mockS3.RequestHook = func(r *http.Request) int {
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "vod/retry-503.mkv") {
				if attempts.Add(1) <= 2 {
					return http.StatusServiceUnavailable
				}
			}
			return 0
		}

		r, err := backend.OpenWithMeta(context.Background(), "retry-503.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
		if err != nil {
			t.Fatalf("OpenWithMeta failed: %v", err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("Expected transient 503 retries to succeed: len=%d err=%v", len(got), err)
		}
		if attempts.Load() < 3 {
			t.Fatalf("Expected >= 3 attempts (2 retries), got %d", attempts.Load())
		}
		if !hm.IsS3Healthy() {
			t.Fatalf("Expected S3 circuit breaker to remain healthy after transient retry recovery")
		}
		assertNoPrefetchGoroutinesLeaked(t)
	})

	t.Run("MidBodyIdleTimeoutRetryRecovers", func(t *testing.T) {
		totalSize := int64(512 * 1024)
		payload := makeDeterministicPayload(int(totalSize))
		mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
			cfg.RequestTimeout = 120 * time.Millisecond
			cfg.ResponseHeaderTimeout = 120 * time.Millisecond
			cfg.ReadBufferSize = 4 * 1024 * 1024
			cfg.ReadAheadSize = 1 * 1024 * 1024
		})
		putMockObjectFromBytes(t, backend, "stall-body.mkv", payload)
		hm := setupHealth(&Config{StorageBackend: "s3"}, backend)

		var attempts atomic.Int32
		mockS3.RawHook = func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "vod/stall-body.mkv") {
				nAttempt := attempts.Add(1)
				if nAttempt == 1 {
					start, end := parseMockRangeHeader(r.Header.Get("Range"), totalSize)
					sliceLen := end - start + 1
					part := int64(32 * 1024)
					if part > sliceLen {
						part = sliceLen
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
					w.Header().Set("Content-Length", strconv.FormatInt(sliceLen, 10))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(payload[start : start+part])
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
					// Exceed 120ms active idle timeout.
					select {
					case <-time.After(400 * time.Millisecond):
					case <-r.Context().Done():
					}
					return true
				}
			}
			return false
		}

		r, err := backend.OpenWithMeta(context.Background(), "stall-body.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
		if err != nil {
			t.Fatalf("OpenWithMeta failed: %v", err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("Expected stalled mid-body retry to succeed cleanly: len=%d err=%v", len(got), err)
		}
		if attempts.Load() < 2 {
			t.Fatalf("Expected >= 2 attempts after idle timeout, got %d", attempts.Load())
		}
		if !hm.IsS3Healthy() {
			t.Fatalf("Expected S3 circuit breaker to stay healthy after mid-body timeout recovery")
		}
		assertNoPrefetchGoroutinesLeaked(t)
	})

	t.Run("Persistent500OpensCircuitBreaker", func(t *testing.T) {
		totalSize := int64(512 * 1024)
		payload := makeDeterministicPayload(int(totalSize))
		mockS3, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
			cfg.ReadBufferSize = 4 * 1024 * 1024
			cfg.ReadAheadSize = 1 * 1024 * 1024
		})
		putMockObjectFromBytes(t, backend, "fail-500.mkv", payload)
		hm := setupHealth(&Config{StorageBackend: "s3"}, backend)

		mockS3.FailureCodes["/test-bucket/vod/fail-500.mkv"] = http.StatusInternalServerError

		r, err := backend.OpenWithMeta(context.Background(), "fail-500.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
		if err != nil {
			t.Fatalf("OpenWithMeta failed: %v", err)
		}
		buf := make([]byte, 64*1024)
		if _, err := r.ReadAt(buf, 0); err == nil {
			_ = r.Close()
			t.Fatalf("Expected persistent 500 error from ReadAt")
		}
		_ = r.Close()
		if hm.IsS3Healthy() {
			t.Fatalf("Expected S3 circuit breaker to open after exhausted retries on persistent 500")
		}
		assertNoPrefetchGoroutinesLeaked(t)
	})
}

func TestS3SlidingBufferGlobalCapGraceExpiryAndGoroutineLeaks(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	totalSize := int64(12 * 1024 * 1024)
	payload1 := makeDeterministicPayload(int(totalSize))
	payload2 := makeDeterministicPayload(int(totalSize))
	_, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
		cfg.ReadBufferSize = 8 * 1024 * 1024
		cfg.ReadAheadSize = 2 * 1024 * 1024
		cfg.ReadBufferMaxBytes = 9 * 1024 * 1024
		cfg.ReadBufferMaxBytesSet = true
	})
	putMockObjectFromBytes(t, backend, "cap-1.mkv", payload1)
	putMockObjectFromBytes(t, backend, "cap-2.mkv", payload2)

	// Use a long grace TTL during Tier 1 / Tier 2 eviction checks, then shorten under lock before testing expiry.
	backend.readBuffers.graceTTLOverride = 30 * time.Second

	// Reader 1 reads 6 MB -> enters grace holding ~8 MB.
	ctx1 := WithS3ReadClientInfo(context.Background(), S3ReadClientInfo{
		ClientIP:  "10.0.1.1",
		UserAgent: "VLC/3.0",
		Username:  "u1",
	})
	r1, err := backend.OpenWithMeta(ctx1, "cap-1.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta r1 failed: %v", err)
	}
	b1 := make([]byte, 6*1024*1024)
	if _, err := io.ReadFull(r1, b1); err != nil {
		_ = r1.Close()
		t.Fatalf("r1 ReadFull failed: %v", err)
	}
	_ = r1.Close()

	bKey1 := makeS3ClientBucketKey("cap-1.mkv", S3ReadClientInfo{ClientIP: "10.0.1.1", UserAgent: "VLC/3.0", Username: "u1"})
	backend.readBuffers.mu.Lock()
	cap1InGrace := len(backend.readBuffers.buckets[bKey1])
	backend.readBuffers.mu.Unlock()
	if cap1InGrace == 0 {
		t.Fatalf("Expected cap-1 head to be retained in grace")
	}

	ctx2 := WithS3ReadClientInfo(context.Background(), S3ReadClientInfo{
		ClientIP:  "10.0.1.2",
		UserAgent: "VLC/3.0",
		Username:  "u2",
	})
	r2, err := backend.OpenWithMeta(ctx2, "cap-2.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta r2 failed: %v", err)
	}
	b2 := make([]byte, 8*1024*1024)
	if _, err := io.ReadFull(r2, b2); err != nil {
		_ = r2.Close()
		t.Fatalf("r2 ReadFull failed: %v", err)
	}

	// Tier 1 should evict idle cap-1 head cleanly to make room for cap-2 within 9 MB cap.
	backend.readBuffers.mu.Lock()
	cap1Remaining := len(backend.readBuffers.buckets[bKey1])
	totalBytes := backend.readBuffers.totalUniqueBytesLocked()
	backend.readBuffers.mu.Unlock()
	if cap1Remaining != 0 {
		_ = r2.Close()
		t.Fatalf("Expected idle grace head cap-1 to be evicted first under Tier 1 cap enforcement")
	}
	if totalBytes > 9*1024*1024+2*1024*1024 { // small headroom tolerance for active span under fill
		_ = r2.Close()
		t.Fatalf("Expected global buffer bytes to stay bounded near 9 MB cap, got %d", totalBytes)
	}

	// Test Tier 2 trimLookback on active heads while both r2 and r2b stay open past the 9 MB cap.
	r2b, err := backend.OpenWithMeta(ctx1, "cap-1.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		_ = r2.Close()
		t.Fatalf("OpenWithMeta r2b failed: %v", err)
	}
	b2b := make([]byte, 6*1024*1024)
	if _, err := io.ReadFull(r2b, b2b); err != nil {
		_ = r2b.Close()
		_ = r2.Close()
		t.Fatalf("r2b ReadFull failed: %v", err)
	}
	if !bytes.Equal(b2b, payload1[:6*1024*1024]) {
		_ = r2b.Close()
		_ = r2.Close()
		t.Fatalf("r2b payload mismatch")
	}
	// Verify both active heads can continue forward even after Tier 2 lookback trimming.
	nextR2 := make([]byte, 512*1024)
	if _, err := io.ReadFull(r2, nextR2); err != nil {
		_ = r2b.Close()
		_ = r2.Close()
		t.Fatalf("r2 continued read after Tier 2 trim failed: %v", err)
	}
	if !bytes.Equal(nextR2, payload2[8*1024*1024:8*1024*1024+512*1024]) {
		_ = r2b.Close()
		_ = r2.Close()
		t.Fatalf("r2 continued payload mismatch")
	}

	backend.readBuffers.mu.Lock()
	backend.readBuffers.graceTTLOverride = 80 * time.Millisecond
	backend.readBuffers.mu.Unlock()
	_ = r2b.Close()
	_ = r2.Close()

	// Wait until grace expiry sweeps cap-2 down to 0 bytes & 0 buckets.
	deadline := time.Now().Add(2 * time.Second)
	for {
		backend.readBuffers.mu.Lock()
		nBuckets := len(backend.readBuffers.buckets)
		remBytes := backend.readBuffers.totalUniqueBytesLocked()
		backend.readBuffers.mu.Unlock()
		if nBuckets == 0 && remBytes == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Timed out waiting for grace timer expiry (buckets=%d bytes=%d)", nBuckets, remBytes)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Verify Delete calls EvictKey on idle heads immediately.
	backend.readBuffers.mu.Lock()
	backend.readBuffers.graceTTLOverride = 30 * time.Second
	backend.readBuffers.mu.Unlock()
	r3, err := backend.OpenWithMeta(ctx2, "cap-2.mkv", &FileMeta{TotalSize: totalSize}, TierS3)
	if err != nil {
		t.Fatalf("OpenWithMeta r3 failed: %v", err)
	}
	b3 := make([]byte, 6*1024*1024)
	if _, err := io.ReadFull(r3, b3); err != nil {
		_ = r3.Close()
		t.Fatalf("r3 ReadFull failed: %v", err)
	}
	_ = r3.Close()
	if err := backend.Delete(context.Background(), "cap-2.mkv"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	backend.readBuffers.mu.Lock()
	afterDelBuckets := len(backend.readBuffers.buckets)
	backend.readBuffers.mu.Unlock()
	if afterDelBuckets != 0 {
		t.Fatalf("Expected Delete to EvictKey idle buffers, got %d buckets", afterDelBuckets)
	}

	assertNoPrefetchGoroutinesLeaked(t)
}

func TestCacheReaderS3ChunkBufferAndFallback(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	tempDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:      filepath.Join(tempDir, "cache"),
		TmpDir:        filepath.Join(tempDir, "tmp"),
		CacheMaxBytes: 512 * 1024 * 1024,
	}
	_ = os.MkdirAll(GlobalConfig.CacheDir, 0755)
	_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
	GlobalRegistry = &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
	}

	chunkSize := int64(1 * 1024 * 1024)
	totalSize := 4 * chunkSize
	payload := makeDeterministicPayload(int(totalSize))

	_, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
		cfg.ChunkSize = chunkSize
		cfg.ReadBufferSize = 8 * 1024 * 1024
		cfg.ReadAheadSize = 2 * 1024 * 1024
	})
	GlobalStorage = backend
	hm := NewStorageHealthMonitor(&Config{StorageBackend: "s3"}, backend)
	setGlobalStorageHealth(hm)

	key := "inflight_sliding.mkv"
	partPath := filepath.Join(GlobalConfig.TmpDir, key+".part")
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatalf("OpenFile failed: %v", err)
	}
	if _, err := f.WriteAt(payload[:2*chunkSize], 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt failed: %v", err)
	}
	_ = f.Close()

	state := &FileCacheState{
		Key:         key,
		Path:        filepath.Join(GlobalConfig.CacheDir, key),
		PartPath:    partPath,
		MetaPath:    filepath.Join(GlobalConfig.CacheDir, key+".meta"),
		TotalSize:   totalSize,
		RangeSet:    NewRangeSet(),
		Clients:     make(map[string]chan struct{}),
		Starving:    make(map[string]int64),
		NotifyChan:  make(chan struct{}, 10),
		ContentType: "video/x-matroska",
	}
	state.RangeSet.Add(0, 2*chunkSize)
	cm := NewScratchChunkManager(state, backend, chunkSize)
	state.ChunkManager = cm

	cm.CheckAndTriggerUploads()
	cm.wg.Wait()
	if !cm.IsChunkUploaded(0) || !cm.IsChunkUploaded(1) || cm.IsChunkUploaded(2) {
		t.Fatalf("Expected chunks 0,1 uploaded and chunk 2 pending")
	}

	req, _ := http.NewRequest(http.MethodGet, "http://localhost/stream/"+key+"?user=emby_user", nil)
	req.Header.Set("User-Agent", "VLC/3.0.20")
	reader := NewCacheReader(context.Background(), state, req)
	defer reader.Close()

	// Read chunks 0 and 1 via CacheReader sliding S3 chunk buffer.
	// Prefetch trying chunk 2 receives errS3SpanUnavailable and must NOT trip IsS3Healthy().
	out := make([]byte, 2*chunkSize)
	if _, err := io.ReadFull(io.NewSectionReader(reader, 0, int64(len(out))), out); err != nil {
		t.Fatalf("ReadFull chunks 0..1 failed: %v", err)
	}
	if !bytes.Equal(out, payload[:2*chunkSize]) {
		t.Fatalf("Chunks 0..1 data mismatch")
	}

	reader.chunkBufMu.Lock()
	hasBuf := reader.s3ChunkBuf != nil && reader.s3ChunkBuf.HasBufferedChunk(0, chunkSize)
	reader.chunkBufMu.Unlock()
	if !hasBuf {
		t.Fatalf("Expected CacheReader.s3ChunkBuf to buffer chunk 0")
	}
	if !hm.IsS3Healthy() {
		t.Fatalf("Expected errS3SpanUnavailable on un-uploaded chunk 2 not to open S3 circuit breaker")
	}

	// Upload chunks 2..3 and trigger recomposition, then read chunk 3 seamlessly via monolithic fallback.
	f2, err := os.OpenFile(partPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("OpenFile 2 failed: %v", err)
	}
	_, _ = f2.WriteAt(payload[2*chunkSize:], 2*chunkSize)
	_ = f2.Close()
	state.RangeSet.Add(2*chunkSize, totalSize)
	cm.CheckAndTriggerUploads()
	cm.wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for !cm.IsRecomposed() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if !cm.IsRecomposed() {
		t.Fatalf("Timed out waiting for chunk recomposition")
	}
	_ = os.Remove(partPath)

	chunk3Buf := make([]byte, chunkSize)
	if n, err := reader.ReadAt(chunk3Buf, 3*chunkSize); err != nil || n != int(chunkSize) {
		t.Fatalf("ReadAt chunk 3 post-recomposition failed: n=%d err=%v", n, err)
	}
	if !bytes.Equal(chunk3Buf, payload[3*chunkSize:]) {
		t.Fatalf("Chunk 3 post-recomposition payload mismatch")
	}

	reader.chunkBufMu.Lock()
	remChunkBuf := reader.s3ChunkBuf
	reader.chunkBufMu.Unlock()
	if remChunkBuf != nil || !reader.s3MonolithicActive.Load() {
		t.Fatalf("Expected s3ChunkBuf to be discarded and s3MonolithicActive=true, got buf=%v mono=%v",
			remChunkBuf != nil, reader.s3MonolithicActive.Load())
	}
	if stats := backend.readBuffers.StatsSnapshot(); stats.ActiveHeads != 1 || stats.IdleGraceHeads != 0 {
		t.Fatalf("Expected ActiveHeads=1 and IdleGraceHeads=0 after transition, got %+v", stats)
	}

	_ = reader.Close()
	assertNoPrefetchGoroutinesLeaked(t)
}

func TestCacheReaderChunkToMonolithicDiscardsChunkBuffer(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)
	gt := setupIsolatedGraceTelemetry(t, "")

	tempDir := t.TempDir()
	GlobalConfig = &Config{
		CacheDir:              filepath.Join(tempDir, "cache"),
		TmpDir:                filepath.Join(tempDir, "tmp"),
		CacheMaxBytes:         512 * 1024 * 1024,
		MinReadThresholdBytes: 5 * 1024 * 1024,
		LiveSessionGrace:      2 * time.Minute,
	}
	_ = os.MkdirAll(GlobalConfig.CacheDir, 0755)
	_ = os.MkdirAll(GlobalConfig.TmpDir, 0755)
	GlobalRegistry = &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		Sessions:     make(map[string]*ClientSession),
		FailedProbes: make(map[string]failedProbeEntry),
	}

	chunkSize := int64(2 * 1024 * 1024)
	totalChunks := 5 // 10 MB total so initial read > 5 MB MinReadThresholdBytes
	totalSize := int64(totalChunks) * chunkSize
	payload := makeDeterministicPayload(int(totalSize))

	_, backend := newTestS3BackendWithMock(t, func(cfg *S3Config) {
		cfg.ChunkSize = chunkSize
		cfg.ReadBufferSize = 16 * 1024 * 1024
		cfg.ReadAheadSize = 4 * 1024 * 1024
	})
	GlobalStorage = backend
	hm := NewStorageHealthMonitor(&Config{StorageBackend: "s3"}, backend)
	setGlobalStorageHealth(hm)

	key := "chunk_to_mono_discard.mkv"
	partPath := filepath.Join(GlobalConfig.TmpDir, key+".part")
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatalf("OpenFile failed: %v", err)
	}
	if _, err := f.WriteAt(payload[:3*chunkSize], 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt failed: %v", err)
	}
	_ = f.Close()

	state := &FileCacheState{
		Key:              key,
		Path:             filepath.Join(GlobalConfig.CacheDir, key),
		PartPath:         partPath,
		MetaPath:         filepath.Join(GlobalConfig.CacheDir, key+".meta"),
		TotalSize:        totalSize,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
		Clients:          make(map[string]chan struct{}),
		Starving:         make(map[string]int64),
		StarvingSince:    make(map[string]time.Time),
		NotifyChan:       make(chan struct{}, 10),
		ContentType:      "video/x-matroska",
		TargetTier:       TierS3,
		DiskMaterialized: true,
	}
	state.RangeSet.Add(0, 3*chunkSize)
	cm := NewScratchChunkManager(state, backend, chunkSize)
	state.ChunkManager = cm

	cm.CheckAndTriggerUploads()
	cm.wg.Wait()
	if !cm.IsChunkUploaded(0) || !cm.IsChunkUploaded(1) || !cm.IsChunkUploaded(2) || cm.IsChunkUploaded(3) {
		t.Fatalf("Expected chunks 0..2 uploaded and chunk 3 pending")
	}

	req, _ := http.NewRequest(http.MethodGet, "http://localhost/stream/"+key+"?user=emby2", nil)
	req.Header.Set("User-Agent", "Unknown")
	req.RemoteAddr = "172.31.0.12:4444"
	reader := NewCacheReader(context.Background(), state, req)

	// Read 6 MB (> 5 MB minGraceBytes) via in-flight S3 chunks.
	out := make([]byte, 3*chunkSize)
	if _, err := io.ReadFull(io.NewSectionReader(reader, 0, int64(len(out))), out); err != nil {
		_ = reader.Close()
		t.Fatalf("ReadFull chunks 0..2 failed: %v", err)
	}
	if !bytes.Equal(out, payload[:3*chunkSize]) {
		_ = reader.Close()
		t.Fatalf("Chunks 0..2 payload mismatch")
	}

	reader.chunkBufMu.Lock()
	hasChunkBuf := reader.s3ChunkBuf != nil && reader.s3ChunkBuf.HasBufferedChunk(0, chunkSize)
	reader.chunkBufMu.Unlock()
	if !hasChunkBuf {
		_ = reader.Close()
		t.Fatalf("Expected reader.s3ChunkBuf to be active for chunk reads")
	}

	// Upload chunks 3..4 and complete recomposition.
	f2, err := os.OpenFile(partPath, os.O_RDWR, 0644)
	if err != nil {
		_ = reader.Close()
		t.Fatalf("OpenFile 2 failed: %v", err)
	}
	_, _ = f2.WriteAt(payload[3*chunkSize:], 3*chunkSize)
	_ = f2.Close()
	state.RangeSet.Add(3*chunkSize, totalSize)
	cm.CheckAndTriggerUploads()
	cm.wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for !cm.IsRecomposed() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if !cm.IsRecomposed() {
		_ = reader.Close()
		t.Fatalf("Timed out waiting for chunk recomposition")
	}
	_ = os.Remove(partPath)

	// First post-recomposition read triggers monolithic transition & discards s3ChunkBuf.
	chunk3Buf := make([]byte, chunkSize)
	if n, err := reader.ReadAt(chunk3Buf, 3*chunkSize); err != nil || n != int(chunkSize) {
		_ = reader.Close()
		t.Fatalf("ReadAt chunk 3 post-recomposition failed: n=%d err=%v", n, err)
	}
	if !bytes.Equal(chunk3Buf, payload[3*chunkSize:4*chunkSize]) {
		_ = reader.Close()
		t.Fatalf("Chunk 3 post-recomposition payload mismatch")
	}

	// Verify BEFORE reader.Close() that chunk buffer is discarded cleanly with no grace hold.
	reader.chunkBufMu.Lock()
	remChunkBuf := reader.s3ChunkBuf
	reader.chunkBufMu.Unlock()
	if remChunkBuf != nil {
		_ = reader.Close()
		t.Fatalf("Expected reader.s3ChunkBuf == nil after monolithic transition")
	}
	if !reader.s3MonolithicActive.Load() {
		_ = reader.Close()
		t.Fatalf("Expected reader.s3MonolithicActive == true after monolithic transition")
	}

	stats := backend.readBuffers.StatsSnapshot()
	if stats.ActiveHeads != 1 || stats.IdleGraceHeads != 0 {
		_ = reader.Close()
		t.Fatalf("Expected ActiveHeads=1 and IdleGraceHeads=0, got %+v", stats)
	}
	if telSnap := gt.Snapshot(stats); telSnap.S3ReadBuffers.Overall.HoldsStarted != 0 {
		_ = reader.Close()
		t.Fatalf("Expected 0 S3ReadBuffers.Overall.HoldsStarted from internal handoff, got %d", telSnap.S3ReadBuffers.Overall.HoldsStarted)
	}

	// Subsequent read continues smoothly on monolithic S3 reader.
	chunk4Buf := make([]byte, chunkSize)
	if n, err := reader.ReadAt(chunk4Buf, 4*chunkSize); err != nil || n != int(chunkSize) {
		_ = reader.Close()
		t.Fatalf("ReadAt chunk 4 failed: n=%d err=%v", n, err)
	}
	if !bytes.Equal(chunk4Buf, payload[4*chunkSize:]) {
		_ = reader.Close()
		t.Fatalf("Chunk 4 payload mismatch")
	}

	_ = reader.Close()
	assertNoPrefetchGoroutinesLeaked(t)
}

func TestNASStagingTargetFDReuseAndCommitDrain(t *testing.T) {
	saveAndRestoreReadBufferTestGlobals(t)

	hm := NewStorageHealthMonitor(&Config{StorageBackend: "nas", CacheDir: t.TempDir()}, nil)
	setGlobalStorageHealth(hm)

	cacheDir := t.TempDir()
	chunkSize := int64(64 * 1024)
	totalChunks := 4
	payload := makeDeterministicPayload(int(chunkSize) * totalChunks)

	target := NewNASStagingTarget(cacheDir, "nas_movie.mkv", true)
	for i := 0; i < totalChunks; i++ {
		off := int64(i) * chunkSize
		chunk := payload[off : off+chunkSize]
		if err := target.PushChunk(context.Background(), target.key, i, off, bytes.NewReader(chunk), chunkSize); err != nil {
			t.Fatalf("PushChunk %d failed: %v", i, err)
		}
	}

	// Verify active ReadCommittedChunk borrows stagingFile via borrowedSectionReadCloser.
	rc1, err := target.ReadCommittedChunk(context.Background(), target.key, 1, chunkSize, 0, chunkSize)
	if err != nil {
		t.Fatalf("ReadCommittedChunk 1 failed: %v", err)
	}
	if _, ok := rc1.(*borrowedSectionReadCloser); !ok {
		_ = rc1.Close()
		t.Fatalf("Expected borrowedSectionReadCloser while stagingFile is open, got %T", rc1)
	}
	got1, err := io.ReadAll(rc1)
	_ = rc1.Close()
	if err != nil || !bytes.Equal(got1, payload[chunkSize:2*chunkSize]) {
		t.Fatalf("Borrowed ReadCommittedChunk 1 payload mismatch: len=%d err=%v", len(got1), err)
	}

	// Keep a second borrowed reader open while Commit runs: Commit must wait for Close() before closing/renaming.
	rc2, err := target.ReadCommittedChunk(context.Background(), target.key, 2, 2*chunkSize, 0, chunkSize)
	if err != nil {
		t.Fatalf("ReadCommittedChunk 2 failed: %v", err)
	}
	firstHalf := make([]byte, chunkSize/2)
	if _, err := io.ReadFull(rc2, firstHalf); err != nil {
		_ = rc2.Close()
		t.Fatalf("ReadFull firstHalf failed: %v", err)
	}

	commitDone := make(chan error, 1)
	go func() {
		commitDone <- target.Commit(context.Background(), target.key, true, totalChunks, "", FileMeta{TotalSize: int64(len(payload))}, nil)
	}()

	select {
	case cerr := <-commitDone:
		_ = rc2.Close()
		t.Fatalf("Commit returned early while borrowed reader was still open: err=%v", cerr)
	case <-time.After(60 * time.Millisecond):
	}

	secondHalf, err := io.ReadAll(rc2)
	if err != nil {
		_ = rc2.Close()
		t.Fatalf("ReadAll secondHalf failed: %v", err)
	}
	_ = rc2.Close()

	if !bytes.Equal(append(firstHalf, secondHalf...), payload[2*chunkSize:3*chunkSize]) {
		t.Fatalf("Borrowed reader rc2 split-read data mismatch")
	}

	select {
	case cerr := <-commitDone:
		if cerr != nil {
			t.Fatalf("Commit failed after borrowed reader closed: %v", cerr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Timed out waiting for Commit after borrowed reader closed")
	}

	// Verify post-commit ReadCommittedChunk still works via finalPath fallback.
	rc3, err := target.ReadCommittedChunk(context.Background(), target.key, 3, 3*chunkSize, 0, chunkSize)
	if err != nil {
		t.Fatalf("Post-commit ReadCommittedChunk 3 failed: %v", err)
	}
	if _, ok := rc3.(*nasRangeReadCloser); !ok {
		_ = rc3.Close()
		t.Fatalf("Expected nasRangeReadCloser after Commit closed stagingFile, got %T", rc3)
	}
	got3, err := io.ReadAll(rc3)
	_ = rc3.Close()
	if err != nil || !bytes.Equal(got3, payload[3*chunkSize:4*chunkSize]) {
		t.Fatalf("Post-commit ReadCommittedChunk 3 mismatch: len=%d err=%v", len(got3), err)
	}

	// Verify Cleanup also drains open borrowed reader before closing & removing stagingPath.
	target2 := NewNASStagingTarget(cacheDir, "nas_cleanup.mkv", true)
	if err := target2.PushChunk(context.Background(), target2.key, 0, 0, bytes.NewReader(payload[:chunkSize]), chunkSize); err != nil {
		t.Fatalf("target2 PushChunk failed: %v", err)
	}
	rcClean, err := target2.ReadCommittedChunk(context.Background(), target2.key, 0, 0, 0, chunkSize)
	if err != nil {
		t.Fatalf("target2 ReadCommittedChunk failed: %v", err)
	}
	cleanDone := make(chan error, 1)
	go func() {
		cleanDone <- target2.Cleanup(context.Background(), target2.key)
	}()
	select {
	case err := <-cleanDone:
		_ = rcClean.Close()
		t.Fatalf("Cleanup returned early while borrowed reader was still open: %v", err)
	case <-time.After(60 * time.Millisecond):
	}
	gotClean, err := io.ReadAll(rcClean)
	_ = rcClean.Close()
	if err != nil || !bytes.Equal(gotClean, payload[:chunkSize]) {
		t.Fatalf("Borrowed reader during Cleanup data mismatch: len=%d err=%v", len(gotClean), err)
	}
	select {
	case err := <-cleanDone:
		if err != nil {
			t.Fatalf("Cleanup failed after borrowed reader closed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Timed out waiting for Cleanup")
	}
	if FileExists(target2.stagingPath) {
		t.Fatalf("Expected stagingPath %s to be removed after Cleanup", target2.stagingPath)
	}
}
