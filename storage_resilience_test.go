package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLocalStorageBackendAtomicMetadataAndNoLockDuringCommit(t *testing.T) {
	base := t.TempDir()
	cacheDir := filepath.Join(base, "nas-cache")
	tmpDir := filepath.Join(base, "local-tmp")

	backend := NewLocalStorageBackend(cacheDir, tmpDir)
	if _, err := os.Stat(cacheDir); !os.IsNotExist(err) {
		t.Fatalf("expected NewLocalStorageBackend not to create cacheDir on construction, stat err=%v", err)
	}
	if _, err := os.Stat(tmpDir); err != nil {
		t.Fatalf("expected NewLocalStorageBackend to create tmpDir, stat err=%v", err)
	}

	partPath := filepath.Join(tmpDir, "movie.mkv.part")
	payload := bytes.Repeat([]byte("A"), 2048)
	if err := os.WriteFile(partPath, payload, 0644); err != nil {
		t.Fatalf("write part file: %v", err)
	}

	meta := FileMeta{
		URL:       "http://origin.example/movie.mkv",
		TotalSize: int64(len(payload)),
		ETag:      "etag-0",
	}
	if err := backend.CommitLocalFile(context.Background(), "movie.mkv", partPath, meta); err != nil {
		t.Fatalf("CommitLocalFile failed: %v", err)
	}

	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("ReadDir(cacheDir) failed: %v", err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".json.tmp.") {
			t.Fatalf("unexpected leftover temp metadata file: %s", e.Name())
		}
	}

	gotMeta, exists, err := backend.Stat(context.Background(), "movie.mkv")
	if err != nil || !exists || gotMeta == nil {
		t.Fatalf("Stat after CommitLocalFile failed: exists=%v err=%v meta=%+v", exists, err, gotMeta)
	}
	if !gotMeta.Completed || gotMeta.ETag != "etag-0" {
		t.Fatalf("unexpected committed metadata: %+v", gotMeta)
	}

	// Concurrent atomic UpdateMetadata + Stat must never expose truncated/partial JSON.
	var firstErr atomic.Value
	recordErr := func(err error) {
		if err != nil {
			firstErr.CompareAndSwap(nil, err)
		}
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				m := FileMeta{
					URL:           "http://origin.example/movie.mkv",
					TotalSize:     int64(len(payload)),
					ETag:          "etag-concurrent",
					Completed:     true,
					LastValidated: int64(workerID*1000 + i + 1),
				}
				recordErr(backend.UpdateMetadata(context.Background(), "movie.mkv", m))
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				raw, rerr := os.ReadFile(filepath.Join(cacheDir, "movie.mkv.json"))
				if rerr != nil {
					recordErr(rerr)
					return
				}
				var parsed FileMeta
				if uerr := json.Unmarshal(raw, &parsed); uerr != nil {
					recordErr(uerr)
					return
				}
				if !parsed.Completed || parsed.TotalSize != int64(len(payload)) {
					recordErr(os.ErrInvalid)
					return
				}
			}
		}()
	}
	wg.Wait()
	if v := firstErr.Load(); v != nil {
		t.Fatalf("concurrent UpdateMetadata/Stat error: %v", v)
	}
}

func TestPreEvictUsesCacheIndexAndSkipsUnhealthyNAS(t *testing.T) {
	waitEvictorIdle := func(reg *CacheRegistry) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			reg.Lock.RLock()
			busy := reg.Evicting
			reg.Lock.RUnlock()
			if !busy {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for background evictor to finish")
	}

	t.Run("skips_when_nas_unhealthy", func(t *testing.T) {
		cacheDir := filepath.Join(t.TempDir(), "missing-nas")
		cfg := &Config{
			StorageBackend:        "disk",
			CacheDir:              cacheDir,
			CacheMaxBytes:         100,
			CacheMinDiskFreeBytes: 0,
		}
		hm := NewStorageHealthMonitor(cfg, nil)
		hm.SetNASOpen(true, "test outage")
		reg := newCacheRegistryBase(cfg)
		atomic.StoreInt64(&reg.TotalCacheSize, 500)

		app := &App{
			Config:        cfg,
			StorageHealth: hm,
			Registry:      reg,
		}
		app.BindSubsystems()
		t.Cleanup(func() {
			app.Shutdown(2 * time.Second)
		})

		reg.PreEvict(200)
		reg.Lock.RLock()
		busy := reg.Evicting
		reg.Lock.RUnlock()
		if busy {
			t.Fatalf("expected PreEvict to return immediately with Evicting=false when NAS is unhealthy")
		}
	})

	t.Run("missing_cache_dir_does_not_block_with_cache_index", func(t *testing.T) {
		tmpDir := t.TempDir()
		missingDir := filepath.Join(tmpDir, "unreadable-cache")
		cfg := &Config{
			StorageBackend:        "disk",
			CacheDir:              missingDir,
			CacheMaxBytes:         100,
			CacheMinDiskFreeBytes: 0,
		}
		hm := NewStorageHealthMonitor(cfg, nil)

		idx := NewCacheIndex(filepath.Join(tmpDir, "cache_index.json"))
		idx.RecordCommitWithContext("indexed.mkv", FileMeta{
			URL:           "http://origin.example/indexed.mkv",
			TotalSize:     200,
			Completed:     true,
			LastValidated: time.Now().Add(-time.Hour).Unix(),
		}, IndexTierDisk, "", VODMetadata{}, 0, nil)

		reg := newCacheRegistryBase(cfg)
		atomic.StoreInt64(&reg.TotalCacheSize, 200)

		app := &App{
			Config:        cfg,
			StorageHealth: hm,
			Registry:      reg,
			CacheIndex:    idx,
		}
		app.BindSubsystems()
		t.Cleanup(func() {
			app.Shutdown(2 * time.Second)
		})

		start := time.Now()
		reg.PreEvict(100)
		if time.Since(start) > 250*time.Millisecond {
			t.Fatalf("expected PreEvict caller path to stay non-blocking, took %s", time.Since(start))
		}
		waitEvictorIdle(reg)
	})

	t.Run("evicts_inactive_disk_files_while_preserving_active", func(t *testing.T) {
		tmpDir := t.TempDir()
		cacheDir := filepath.Join(tmpDir, "cache")
		if err := os.MkdirAll(cacheDir, 0755); err != nil {
			t.Fatal(err)
		}
		cfg := &Config{
			StorageBackend:        "disk",
			CacheDir:              cacheDir,
			CacheMaxBytes:         150,
			CacheMinDiskFreeBytes: 0,
		}
		hm := NewStorageHealthMonitor(cfg, nil)

		idx := NewCacheIndex(filepath.Join(tmpDir, "cache_index.json"))
		writeItem := func(name string, age time.Duration) {
			p := filepath.Join(cacheDir, name)
			if err := os.WriteFile(p, bytes.Repeat([]byte("z"), 100), 0644); err != nil {
				t.Fatal(err)
			}
			meta := FileMeta{
				URL:           "http://origin.example/" + name,
				TotalSize:     100,
				Completed:     true,
				LastValidated: time.Now().Add(-age).Unix(),
			}
			b, _ := json.Marshal(meta)
			if err := os.WriteFile(p+".json", b, 0644); err != nil {
				t.Fatal(err)
			}
			idx.RecordCommitWithContext(name, meta, IndexTierDisk, "", VODMetadata{}, 0, nil)
		}
		writeItem("active.mkv", 2*time.Hour)
		writeItem("idle.mkv", 1*time.Hour)

		reg := newCacheRegistryBase(cfg)
		reg.RegisterConnection("conn-active", &ClientConnection{
			ID:          "conn-active",
			Key:         "active.mkv",
			InCache:     true,
			CacheSource: string(TierDisk),
		})
		atomic.StoreInt64(&reg.TotalCacheSize, 200)

		app := &App{
			Config:        cfg,
			StorageHealth: hm,
			Registry:      reg,
			CacheIndex:    idx,
		}
		app.BindSubsystems()
		t.Cleanup(func() {
			app.Shutdown(2 * time.Second)
		})

		reg.PreEvict(100)
		waitEvictorIdle(reg)

		if FileExists(filepath.Join(cacheDir, "idle.mkv")) {
			t.Fatalf("expected inactive idle.mkv to be evicted")
		}
		if !FileExists(filepath.Join(cacheDir, "active.mkv")) {
			t.Fatalf("expected active.mkv to be preserved")
		}
	})
}

func TestCacheReaderGuardsFinalPathChecksBehindIsNASHealthy(t *testing.T) {
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.StorageBackend = "disk"
	})
	cacheDir := app.Config.GetCacheDir()
	tmpDir := app.Config.GetTmpDir()

	finalPath := filepath.Join(cacheDir, "video.mkv")
	partPath := filepath.Join(tmpDir, "video.mkv.part")
	if err := os.WriteFile(finalPath, []byte("final-data"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(partPath, []byte("part-data!"), 0644); err != nil {
		t.Fatal(err)
	}

	state := app.NewFileCacheState("video.mkv", "http://origin.example/video.mkv", finalPath, partPath, finalPath+".json", "video/x-matroska", "", "", 10)
	state.PartPath = partPath
	state.TargetTier = TierDisk
	state.DiskMaterialized = true

	reader := &CacheReader{
		state: state,
		ctx:   context.Background(),
	}
	defer func() {
		reader.fileMu.Lock()
		if reader.file != nil {
			_ = reader.file.Close()
			reader.file = nil
		}
		reader.fileMu.Unlock()
	}()

	hm := app.StorageHealth
	hm.SetNASOpen(true, "test outage")

	if finalCachePathExistsFor(app, finalPath) {
		t.Fatalf("expected finalCachePathExistsFor to return false while NAS circuit breaker is open")
	}
	_, fromPart, err := reader.getFileWithOrigin()
	if err != nil {
		t.Fatalf("getFileWithOrigin with NAS unhealthy failed: %v", err)
	}
	if !fromPart {
		t.Fatalf("expected getFileWithOrigin to stay on PartPath while NAS is unhealthy")
	}

	hm.SetNASOpen(false, "")

	if !finalCachePathExistsFor(app, finalPath) {
		t.Fatalf("expected finalCachePathExistsFor to return true when NAS circuit breaker is closed")
	}
	_, fromPart, err = reader.getFileWithOrigin()
	if err != nil {
		t.Fatalf("getFileWithOrigin with NAS healthy failed: %v", err)
	}
	if fromPart {
		t.Fatalf("expected getFileWithOrigin to upgrade to final Path when NAS recovers")
	}
}

func TestInitRegistryStartsHealthMonitorBeforeLoadExistingCacheWithoutHangingBoot(t *testing.T) {
	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(tmpDir, "state")
	if err := os.MkdirAll(cacheDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(cacheDir, "existing.mkv"), bytes.Repeat([]byte("e"), 4096), 0644); err != nil {
		t.Fatal(err)
	}
	stalePart := filepath.Join(tmpDir, "stale.mkv.part")
	if err := os.WriteFile(stalePart, bytes.Repeat([]byte("s"), 128), 0644); err != nil {
		t.Fatal(err)
	}

	cfg := &Config{
		StorageBackend: "disk",
		CacheDir:       cacheDir,
		TmpDir:         tmpDir,
		StateDir:       stateDir,
		CacheMaxBytes:  1024 * 1024 * 1024,
	}
	localStore := NewLocalStorageBackend(cacheDir, tmpDir)
	hm := NewStorageHealthMonitor(cfg, localStore)

	var hang atomic.Bool
	hang.Store(true)
	hangCh := make(chan struct{})
	var closeOnce sync.Once
	releaseHang := func() {
		hang.Store(false)
		closeOnce.Do(func() { close(hangCh) })
	}

	hm.SetNASProbeConfig(60*time.Millisecond, 50*time.Millisecond, func(dir string) error {
		if hang.Load() {
			<-hangCh
		}
		return nil
	})

	app := &App{
		Config:  cfg,
		Storage: localStore,
	}
	defer func() {
		hm.Stop()
		releaseHang()
		app.Shutdown(2 * time.Second)
	}()

	start := time.Now()
	app.initRegistryAndIndex(hm)
	elapsed := time.Since(start)
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("expected initRegistryAndIndex not to hang on offline NAS at boot, took %s", elapsed)
	}

	if app.isNASHealthy() {
		t.Fatalf("expected isNASHealthy()=false after bootstrap NAS probe timeout")
	}
	if !app.Registry.deferredCacheDirScan.Load() {
		t.Fatalf("expected deferredCacheDirScan=true when NAS was offline at boot")
	}
	if got := app.Registry.GetTotalCacheSize(); got != 0 {
		t.Fatalf("expected TotalCacheSize=0 before deferred recovery scan, got %d", got)
	}
	if FileExists(stalePart) {
		t.Fatalf("expected stale.mkv.part in local tmpDir to be cleaned up even when NAS is offline")
	}

	releaseHang()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if app.isNASHealthy() && app.Registry.GetTotalCacheSize() == 4096 && !app.Registry.deferredCacheDirScan.Load() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for deferred CACHE_DIR scan after NAS recovery (healthy=%v total=%d deferred=%v)",
		app.isNASHealthy(), app.Registry.GetTotalCacheSize(), app.Registry.deferredCacheDirScan.Load())
}

func TestS3UploadFromFileLocalOpenErrorDoesNotTripS3Circuit(t *testing.T) {
	cfg := &Config{StorageBackend: "s3"}
	s3b := &S3StorageBackend{bucket: "test-bucket"}
	hm := NewStorageHealthMonitor(cfg, s3b)
	app := &App{
		Config:        cfg,
		Storage:       s3b,
		StorageHealth: hm,
	}
	app.BindSubsystems()
	defer app.Shutdown(2 * time.Second)

	// Trigger a non-NotExist local filesystem error (cannot upload a directory via os.Open/Stat or unreadable path).
	// Passing a subdirectory to a file path that fails open with EACCES/ENOTDIR avoids health.Monitor's os.IsNotExist ignore.
	notDirFile := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(notDirFile, []byte("x"), 0644); err != nil {
		t.Fatalf("write regular file: %v", err)
	}
	impossiblePath := filepath.Join(notDirFile, "child.mkv") // ENOTDIR (not os.ErrNotExist)
	err := s3b.UploadFromFileWithProgress(context.Background(), "k.mkv", impossiblePath, FileMeta{}, nil)
	if err == nil || os.IsNotExist(err) {
		t.Fatalf("expected non-NotExist local error (ENOTDIR), got %v", err)
	}
	if !hm.IsS3Healthy() {
		t.Fatalf("local filesystem error (%v) during S3 upload must NOT trip S3 circuit breaker", err)
	}

	// Negative control: confirm S3 monitoring IS enabled and a real S3 failure flips IsS3Healthy() to false.
	app.recordS3Failure(errors.New("503 service unavailable"))
	if hm.IsS3Healthy() {
		t.Fatalf("expected S3 circuit breaker to open on real S3 failure")
	}
}

func TestLocalStorageStatNotExistDoesNotCloseOpenNASCircuit(t *testing.T) {
	cacheDir := t.TempDir()
	tmpDir := t.TempDir()
	cfg := &Config{
		StorageBackend: "disk",
		CacheDir:       cacheDir,
		TmpDir:         tmpDir,
	}
	local := NewLocalStorageBackend(cacheDir, tmpDir)
	hm := NewStorageHealthMonitor(cfg, local)
	app := &App{
		Config:        cfg,
		Storage:       local,
		StorageHealth: hm,
	}
	app.BindSubsystems()
	defer app.Shutdown(2 * time.Second)

	// Open the NAS circuit breaker (simulating an unmounted or failed NAS share).
	hm.RecordNASFailure(errors.New("ESTALE stale file handle"))
	if hm.IsNASHealthy() {
		t.Fatalf("expected NAS circuit breaker to be open")
	}

	// A Stat miss (ENOENT) on a missing file must NOT falsely close the open NAS circuit breaker.
	_, _, exists, err := local.StatWithTier(context.Background(), "missing.mkv")
	if err != nil || exists {
		t.Fatalf("expected clean miss (exists=false, err=nil), got exists=%v err=%v", exists, err)
	}
	if hm.IsNASHealthy() {
		t.Fatalf("ENOENT from LocalStorageBackend.StatWithTier must NOT close an open NAS circuit breaker")
	}
}
