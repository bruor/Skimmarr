package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPhase3ConfigHybridWatermarksAndEagerBackup(t *testing.T) {
	clearConfigEnv(t)

	// 1. Default CACHE_MAX_ITEM_PCT remains 50 (hard physical safety ceiling).
	cfg := LoadConfigFromEnv()
	if got := cfg.GetCacheMaxItemPct(); got != 50 {
		t.Errorf("Expected default CACHE_MAX_ITEM_PCT=50, got %d", got)
	}
	if warnings := detectLegacyConfigWarnings(); len(warnings) != 0 {
		t.Errorf("Expected no deprecation warnings with clean env, got %v", warnings)
	}

	// 2. Legacy hybrid env vars emit deprecation warnings and are ignored.
	t.Setenv("HYBRID_DEMOTE_THRESHOLD", "80")
	t.Setenv("HYBRID_EAGER_S3_BACKUP", "true")
	warnings := detectLegacyConfigWarnings()
	foundDemote, foundEager := false, false
	for _, w := range warnings {
		if strings.Contains(w, "HYBRID_DEMOTE_THRESHOLD") {
			foundDemote = true
		}
		if strings.Contains(w, "HYBRID_EAGER_S3_BACKUP") {
			foundEager = true
		}
	}
	if !foundDemote || !foundEager {
		t.Errorf("Expected deprecation warnings for both legacy hybrid env vars, got %v", warnings)
	}
}

func TestPhase3RevalidateZeroCopyObjectAndSingleflight(t *testing.T) {
	const bucket = "test-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	var copyCount atomic.Int32
	mockS3.RequestHook = func(r *http.Request) int {
		if r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "" {
			copyCount.Add(1)
		}
		return 0
	}

	var probeCount atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probeCount.Add(1)
		time.Sleep(40 * time.Millisecond)
		w.Header().Set("ETag", `"etag-v1"`)
		w.WriteHeader(http.StatusNotModified)
	}))
	t.Cleanup(origin.Close)

	s3Cfg := S3Config{
		Endpoint:     mockS3.URL(),
		Bucket:       bucket,
		Region:       "us-east-1",
		AccessKey:    "test",
		SecretKey:    "test",
		UsePathStyle: true,
		DisableSSL:   true,
	}
	app := newBareTestApp(t, func(cfg *Config) {
		cfg.StorageBackend = "s3"
		cfg.CacheRevalidateInterval = 1 * time.Hour
		cfg.MaxUpstreamRetries = 2
		cfg.S3Config = s3Cfg
	})
	s3Backend := app.Storage.(*S3StorageBackend)

	idxPath := filepath.Join(app.Config.GetStateDir(), "cache_index.json")
	idx := NewCacheIndex(idxPath)
	app.CacheIndex = idx
	app.BindSubsystems()

	key := "ep_singleflight.mp4"
	payload := bytes.Repeat([]byte("S"), 4096)
	localSrc := filepath.Join(t.TempDir(), "src.mp4")
	if err := os.WriteFile(localSrc, payload, 0644); err != nil {
		t.Fatalf("write src: %v", err)
	}

	expiredTime := time.Now().Add(-2 * time.Hour).Unix()
	targetURL := origin.URL + "/" + key
	if err := s3Backend.CommitLocalFile(context.Background(), key, localSrc, FileMeta{
		URL:           targetURL,
		TotalSize:     int64(len(payload)),
		ContentType:   "video/mp4",
		ETag:          `"etag-v1"`,
		LastValidated: expiredTime,
		Completed:     true,
	}); err != nil {
		t.Fatalf("CommitLocalFile error: %v", err)
	}

	oldAccessed := time.Now().Add(-48 * time.Hour).Unix()
	idx.mu.Lock()
	idx.entries[key] = &CacheIndexEntry{
		Key:           key,
		URL:           targetURL,
		Size:          int64(len(payload)),
		Tier:          IndexTierS3,
		ContentType:   "video/mp4",
		ETag:          `"etag-v1"`,
		CreatedAt:     oldAccessed,
		LastValidated: expiredTime,
		LastAccessed:  oldAccessed,
	}
	idx.dirty = true
	idx.mu.Unlock()
	_ = idx.Flush()

	const workers = 8
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, workers)
	valids := make([]bool, workers)
	metas := make([]*FileMeta, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-startCh
			v, m, rerr := revalidateWithMetaForApp(app, key, targetURL, nil, nil, TierS3)
			valids[i] = v
			metas[i] = m
			errs[i] = rerr
		}(i)
	}
	close(startCh)
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil || !valids[i] || metas[i] == nil {
			t.Fatalf("worker %d failed: valid=%v, err=%v, meta=%+v", i, valids[i], errs[i], metas[i])
		}
		if metas[i].LastValidated <= expiredTime {
			t.Errorf("worker %d expected refreshed LastValidated > %d, got %d", i, expiredTime, metas[i].LastValidated)
		}
	}

	if got := probeCount.Load(); got != 1 {
		t.Errorf("Expected singleflight Revalidate to trigger exactly 1 origin probe across %d concurrent callers, got %d", workers, got)
	}
	if got := copyCount.Load(); got != 0 {
		t.Errorf("Expected zero S3 CopyObject requests on metadata revalidation, got %d", got)
	}

	entry, ok := idx.Get(key)
	if !ok {
		t.Fatalf("Expected %s to remain tracked in CacheIndex", key)
	}
	if entry.LastAccessed != oldAccessed {
		t.Errorf("Expected RecordValidation NOT to overwrite LastAccessed (%d), got %d", oldAccessed, entry.LastAccessed)
	}
	if entry.LastValidated <= expiredTime {
		t.Errorf("Expected CacheIndex LastValidated to advance beyond %d, got %d", expiredTime, entry.LastValidated)
	}

	// Simulate process restart: fresh CacheIndex loaded from disk + fresh S3StorageBackend (empty metaCache)
	_ = idx.Flush()
	reloadedIdx := NewCacheIndex(idxPath)
	if err := reloadedIdx.Load(); err != nil {
		t.Fatalf("reloadedIdx.Load error: %v", err)
	}

	freshS3, err := NewS3StorageBackend(s3Cfg)
	if err != nil {
		t.Fatalf("fresh NewS3StorageBackend error: %v", err)
	}
	app.CacheIndex = reloadedIdx
	app.Storage = freshS3
	app.BindSubsystems()

	stMeta, stTier, stExists, stErr := freshS3.StatWithTier(context.Background(), key)
	if stErr != nil || !stExists || stTier != TierS3 || stMeta == nil {
		t.Fatalf("Expected StatWithTier hit on fresh S3 backend, got exists=%v tier=%s err=%v", stExists, stTier, stErr)
	}
	if stMeta.LastValidated <= expiredTime {
		t.Errorf("Expected fresh S3 backend StatWithTier to overlay persisted LastValidated > %d, got %d", expiredTime, stMeta.LastValidated)
	}

	valid2, _, err2 := revalidateWithMetaForApp(app, key, targetURL, nil, nil, TierS3)
	if err2 != nil || !valid2 {
		t.Fatalf("Expected post-restart Revalidate to succeed, got valid=%v err=%v", valid2, err2)
	}
	if got := probeCount.Load(); got != 1 {
		t.Errorf("Expected 0 additional origin probes after restart with persisted LastValidated, total probes=%d", got)
	}
}

func TestPhase3UnifiedCacheIndexReconcileAndIdleEvictionBothTiers(t *testing.T) {
	ctx := context.Background()

	// Part 1: Verify app startup migrates STATE_DIR/s3_index.json -> STATE_DIR/cache_index.json
	migBase := t.TempDir()
	migCache := filepath.Join(migBase, "cache")
	migTmp := filepath.Join(migBase, "tmp")
	migState := filepath.Join(migBase, "state")
	_ = os.MkdirAll(migCache, 0755)
	_ = os.MkdirAll(migTmp, 0755)
	_ = os.MkdirAll(migState, 0755)

	_ = os.WriteFile(filepath.Join(migCache, "legacy.mkv"), []byte("legacy-data"), 0644)
	legacyIdx := NewS3AccessIndex(filepath.Join(migState, "s3_index.json"))
	legacyIdx.RecordCommit("legacy.mkv", "http://origin/legacy.mkv", 11)
	legacyIdx.Stop()

	app := newTestApp(t,
		withTestConfig(func(cfg *Config) {
			cfg.StorageBackend = "disk"
			cfg.CacheDir = migCache
			cfg.TmpDir = migTmp
			cfg.StateDir = migState
			cfg.CacheMaxBytes = 10 * 1024 * 1024
			cfg.CacheMaxItemPct = 50
			cfg.CacheRevalidateInterval = 1 * time.Hour
			cfg.CacheMaxIdleAge = 0 // Disable auto idle sweep on startup
		}),
		withoutTestLogBroker(),
		withoutTestPrehydration(),
	)

	migratedPath := filepath.Join(migState, "cache_index.json")
	if !FileExists(migratedPath) {
		t.Fatalf("Expected app startup to migrate STATE_DIR/s3_index.json -> %s", migratedPath)
	}
	if app.CacheIndex == nil {
		t.Fatalf("Expected app.CacheIndex to be initialized in disk mode")
	}
	if entry, ok := app.CacheIndex.Get("legacy.mkv"); !ok || entry.Size != 11 {
		t.Errorf("Expected migrated entry legacy.mkv in app.CacheIndex, got ok=%v entry=%+v", ok, entry)
	}

	// Part 2: Unified Reconcile + SweepExpired across disk, s3, and both tiers
	const bucket = "unified-bucket"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	baseDir := t.TempDir()
	localDir := filepath.Join(baseDir, "cache")
	tmpDir := filepath.Join(baseDir, "tmp")
	stateDir := filepath.Join(baseDir, "state")
	_ = os.MkdirAll(stateDir, 0755)

	localBackend := NewLocalStorageBackend(localDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Endpoint:     mockS3.URL(),
		Bucket:       bucket,
		Region:       "us-east-1",
		AccessKey:    "test",
		SecretKey:    "test",
		UsePathStyle: true,
		DisableSSL:   true,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend error: %v", err)
	}
	tiered := NewTieredStorageBackend(localBackend, s3Backend)
	part2App := newBareTestApp(t, func(cfg *Config) {
		cfg.CacheDir = localDir
		cfg.TmpDir = tmpDir
		cfg.StateDir = stateDir
	})
	part2App.Config.StorageBackend = "hybrid"
	part2App.Storage = tiered
	part2App.StorageHealth = nil
	part2App.BindSubsystems()

	writeLocal := func(key string, size int) {
		p := localBackend.FilePath(key)
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
		}
		if err := os.WriteFile(p, bytes.Repeat([]byte("D"), size), 0644); err != nil {
			t.Fatalf("write local %s: %v", key, err)
		}
		metaBytes, _ := json.Marshal(FileMeta{
			URL:         "http://origin/" + key,
			TotalSize:   int64(size),
			ContentType: "video/mp4",
			Completed:   true,
		})
		_ = os.WriteFile(p+".json", metaBytes, 0644)
	}
	writeS3 := func(key string, size int) {
		src := filepath.Join(tmpDir, key+".src")
		_ = os.WriteFile(src, bytes.Repeat([]byte("S"), size), 0644)
		if err := s3Backend.CommitLocalFile(ctx, key, src, FileMeta{
			URL:         "http://origin/" + key,
			TotalSize:   int64(size),
			ContentType: "video/mp4",
			Completed:   true,
		}); err != nil {
			t.Fatalf("CommitLocalFile S3 %s: %v", key, err)
		}
	}

	writeLocal("disk_old.mp4", 100)
	writeS3("s3_old.mp4", 200)
	writeLocal("both_old.mp4", 300)
	writeS3("both_old.mp4", 300)
	writeLocal("disk_active.mp4", 400)
	writeLocal("disk_fresh.mp4", 500)

	baseNow := time.Now()
	curNow := baseNow
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	idx.nowFn = func() time.Time { return curNow }
	part2App.CacheIndex = idx
	part2App.BindSubsystems()

	if err := idx.Reconcile(ctx, tiered); err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	expectedTiers := map[string]string{
		"disk_old.mp4":    IndexTierDisk,
		"s3_old.mp4":      IndexTierS3,
		"both_old.mp4":    IndexTierBoth,
		"disk_active.mp4": IndexTierDisk,
		"disk_fresh.mp4":  IndexTierDisk,
	}
	for k, want := range expectedTiers {
		if got := idx.GetTier(k); got != want {
			t.Errorf("key %s expected tier %q, got %q", k, want, got)
		}
	}

	// diskCnt counts all entries on disk (disk_old + disk_active + disk_fresh + both_old = 4, 1300B);
	// s3Cnt counts all entries on S3 (s3_old + both_old = 2, 500B); bothCnt counts entries on both (1).
	diskCnt, diskBytes, s3Cnt, s3Bytes, bothCnt := idx.StatsByTier()
	if diskCnt != 4 || diskBytes != 1300 || s3Cnt != 2 || s3Bytes != 500 || bothCnt != 1 {
		t.Errorf("Unexpected StatsByTier: disk=(%d,%d) s3=(%d,%d) both=%d",
			diskCnt, diskBytes, s3Cnt, s3Bytes, bothCnt)
	}
	if !mockS3.HasObject(bucket, s3Backend.monolithicKey("s3_old.mp4")) || !mockS3.HasObject(bucket, s3Backend.monolithicKey("both_old.mp4")) {
		t.Fatalf("Expected s3_old.mp4 and both_old.mp4 to exist in mock S3 before SweepExpired")
	}

	// Touch only disk_fresh.mp4 at day 39; sweep at day 40 with maxIdle=30d
	curNow = baseNow.Add(39 * 24 * time.Hour)
	idx.RecordAccessForTier("disk_fresh.mp4", "http://origin/disk_fresh.mp4", 500, IndexTierDisk)
	curNow = baseNow.Add(40 * 24 * time.Hour)

	reg := &CacheRegistry{
		Files: make(map[string]*FileCacheState),
		Connections: map[string]*ClientConnection{
			"conn-active": {ID: "conn-active", Key: "disk_active.mp4"},
		},
		TotalCacheSize: 100 + 300 + 400 + 500, // local disk bytes = 1300
	}
	part2App.Registry = reg
	part2App.BindSubsystems()

	evicted, freed := idx.SweepExpired(ctx, tiered, reg, 30*24*time.Hour)
	if evicted != 3 || freed != 600 {
		t.Errorf("Expected 3 expired objects freed (600B), got evicted=%d freed=%d", evicted, freed)
	}

	// Expired objects removed from every tier that held them and from idx
	if _, exists, _ := localBackend.Stat(ctx, "disk_old.mp4"); exists {
		t.Errorf("Expected disk_old.mp4 deleted from local disk")
	}
	if mockS3.HasObject(bucket, s3Backend.monolithicKey("s3_old.mp4")) {
		t.Errorf("Expected s3_old.mp4 deleted from S3")
	}
	if _, exists, _ := localBackend.Stat(ctx, "both_old.mp4"); exists || mockS3.HasObject(bucket, s3Backend.monolithicKey("both_old.mp4")) {
		t.Errorf("Expected both_old.mp4 deleted from BOTH local disk and S3")
	}
	for _, k := range []string{"disk_old.mp4", "s3_old.mp4", "both_old.mp4"} {
		if _, ok := idx.Get(k); ok {
			t.Errorf("Expected %s removed from CacheIndex after SweepExpired", k)
		}
	}

	// Active & fresh survive
	if _, exists, _ := localBackend.Stat(ctx, "disk_active.mp4"); !exists {
		t.Errorf("Expected active disk_active.mp4 to survive SweepExpired")
	}
	if _, exists, _ := localBackend.Stat(ctx, "disk_fresh.mp4"); !exists {
		t.Errorf("Expected fresh disk_fresh.mp4 to survive SweepExpired")
	}
	// TotalCacheSize decremented only by local objects (100 + 300 = 400 -> 900 remaining), never by s3_old (200)
	if got := reg.GetTotalCacheSize(); got != 900 {
		t.Errorf("Expected TotalCacheSize=900 after local+both eviction, got %d", got)
	}
}

func TestPhase3WatermarkDemotionEagerBackupAndPreEvictDemoteFirst(t *testing.T) {
	ctx := context.Background()

	const bucket = "hybrid-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	var failS3 atomic.Bool
	var putMu sync.Mutex
	putPaths := make(map[string]int)
	mockS3.RequestHook = func(r *http.Request) int {
		if failS3.Load() && (r.Method == http.MethodPut || r.Method == http.MethodPost) {
			return http.StatusServiceUnavailable
		}
		if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "" {
			putMu.Lock()
			putPaths[r.URL.Path]++
			putMu.Unlock()
		}
		return 0
	}

	s3Cfg := S3Config{
		Endpoint:     mockS3.URL(),
		Bucket:       bucket,
		Region:       "us-east-1",
		AccessKey:    "test",
		SecretKey:    "test",
		UsePathStyle: true,
		DisableSSL:   true,
	}

	seedLocalFile := func(local *LocalStorageBackend, key string, size int, modTime time.Time) FileMeta {
		p := local.FilePath(key)
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
		}
		if err := os.WriteFile(p, bytes.Repeat([]byte("H"), size), 0644); err != nil {
			t.Fatalf("seedLocalFile %s: %v", key, err)
		}
		meta := FileMeta{
			URL:           "http://origin/" + key,
			TotalSize:     int64(size),
			ContentType:   "video/mp4",
			LastValidated: modTime.Unix(),
			Completed:     true,
		}
		metaBytes, _ := json.Marshal(meta)
		_ = os.WriteFile(p+".json", metaBytes, 0644)
		_ = os.Chtimes(p, modTime, modTime)
		return meta
	}

	// Subtest A: Headroom demotion frees AlreadyOnS3 first, skips active, then Phase 2 pre-stages remaining lifecycle-ready items
	t.Run("HeadroomDemotion_AndLifecyclePrestage", func(t *testing.T) {
		base := t.TempDir()
		localDir := filepath.Join(base, "cache")
		tmpDir := filepath.Join(base, "tmp")
		stateDir := filepath.Join(base, "state")
		_ = os.MkdirAll(stateDir, 0755)

		local := NewLocalStorageBackend(localDir, tmpDir)
		s3Backend, err := NewS3StorageBackend(s3Cfg)
		if err != nil {
			t.Fatalf("NewS3StorageBackend error: %v", err)
		}
		tiered := NewTieredStorageBackend(local, s3Backend)

		cfg := &Config{
			StorageBackend:          "hybrid",
			CacheDir:                localDir,
			TmpDir:                  tmpDir,
			StateDir:                stateDir,
			CacheMaxBytes:           1000,
			CacheRevalidateInterval: 1 * time.Hour,
		}
		reg := &CacheRegistry{
			Files: make(map[string]*FileCacheState),
			Connections: map[string]*ClientConnection{
				"active": {ID: "active", Key: "ep_active_oldest.mp4"},
			},
		}
		idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))

		now := time.Now()
		seedIdx := func(key string, meta FileMeta, tier string, accessTime time.Time) {
			idx.mu.Lock()
			idx.entries[key] = &CacheIndexEntry{
				Key:           key,
				URL:           meta.URL,
				Size:          meta.TotalSize,
				Tier:          tier,
				ContentType:   meta.ContentType,
				CreatedAt:     accessTime.Unix(),
				LastValidated: meta.LastValidated,
				LastAccessed:  accessTime.Unix(),
			}
			idx.mu.Unlock()
		}

		// 5 files * 210B = 1050B; headroom request 200B -> target 800B -> demotes 2 files to reach 630B <= 800B
		mBoth := seedLocalFile(local, "ep_both.mp4", 210, now.Add(-1*time.Hour))
		if err := s3Backend.UploadFromFile(ctx, "ep_both.mp4", local.FilePath("ep_both.mp4"), mBoth); err != nil {
			t.Fatalf("seed S3 ep_both: %v", err)
		}
		seedIdx("ep_both.mp4", mBoth, IndexTierBoth, now.Add(-1*time.Hour))

		mAct := seedLocalFile(local, "ep_active_oldest.mp4", 210, now.Add(-10*time.Hour))
		seedIdx("ep_active_oldest.mp4", mAct, IndexTierDisk, now.Add(-10*time.Hour))

		mOld := seedLocalFile(local, "ep_disk_old.mp4", 210, now.Add(-5*time.Hour))
		seedIdx("ep_disk_old.mp4", mOld, IndexTierDisk, now.Add(-5*time.Hour))

		mNew1 := seedLocalFile(local, "ep_disk_new1.mp4", 210, now.Add(-2*time.Hour))
		seedIdx("ep_disk_new1.mp4", mNew1, IndexTierDisk, now.Add(-2*time.Hour))

		mNew2 := seedLocalFile(local, "ep_disk_new2.mp4", 210, now.Add(-1*time.Hour))
		seedIdx("ep_disk_new2.mp4", mNew2, IndexTierDisk, now.Add(-1*time.Hour))

		reg.TotalCacheSize = 1050
		putMu.Lock()
		clear(putPaths)
		putMu.Unlock()

		demoter := NewHybridDemoter(tiered, idx, reg, cfg)
		defer demoter.Stop()
		app := newBareTestApp(t)
		app.Config = cfg
		app.Storage = tiered
		app.StorageHealth = nil
		app.Registry = reg
		app.CacheIndex = idx
		app.HybridDemoter = demoter
		app.BindSubsystems()

		demoter.mu.Lock()
		demoter.pendingHeadroomBytes = 200
		demoter.mu.Unlock()

		demoted, freed, derr := demoter.RunDemotionPass(ctx)
		if derr != nil {
			t.Fatalf("RunDemotionPass error: %v", derr)
		}
		if demoted != 2 || freed != 420 {
			t.Errorf("Expected 2 demotions freeing 420B (1050->630<=800), got demoted=%d freed=%d", demoted, freed)
		}

		// ep_both must never be re-PUT during the pass; ep_disk_old is uploaded once then removed locally.
		putMu.Lock()
		bothPuts := putPaths["/"+bucket+"/"+s3Backend.monolithicKey("ep_both.mp4")]
		oldPuts := putPaths["/"+bucket+"/"+s3Backend.monolithicKey("ep_disk_old.mp4")]
		putMu.Unlock()
		if bothPuts != 0 {
			t.Errorf("Expected 0 S3 PUTs for already-backed ep_both.mp4, got %d", bothPuts)
		}
		if oldPuts != 1 {
			t.Errorf("Expected 1 S3 PUT for ep_disk_old.mp4, got %d", oldPuts)
		}
		if _, exists, _ := local.Stat(ctx, "ep_both.mp4"); exists {
			t.Errorf("Expected ep_both.mp4 removed from L1 local disk")
		}
		if !mockS3.HasObject(bucket, s3Backend.monolithicKey("ep_both.mp4")) || idx.GetTier("ep_both.mp4") != IndexTierS3 {
			t.Errorf("Expected ep_both.mp4 preserved on S3 with tier=s3, got tier=%s", idx.GetTier("ep_both.mp4"))
		}
		if _, exists, _ := local.Stat(ctx, "ep_disk_old.mp4"); exists {
			t.Errorf("Expected ep_disk_old.mp4 removed from L1 local disk")
		}
		if !mockS3.HasObject(bucket, s3Backend.monolithicKey("ep_disk_old.mp4")) || idx.GetTier("ep_disk_old.mp4") != IndexTierS3 {
			t.Errorf("Expected ep_disk_old.mp4 uploaded to S3 with tier=s3, got tier=%s", idx.GetTier("ep_disk_old.mp4"))
		}
		for _, keepKey := range []string{"ep_active_oldest.mp4", "ep_disk_new1.mp4", "ep_disk_new2.mp4"} {
			if _, exists, _ := local.Stat(ctx, keepKey); !exists {
				t.Errorf("Expected %s to remain on L1 local disk", keepKey)
			}
			if got := idx.GetTier(keepKey); got != IndexTierBoth {
				t.Errorf("Expected Phase 2 to pre-stage %s to Tier=both while keeping L1 warm, got tier=%q", keepKey, got)
			}
		}
		if got := reg.GetTotalCacheSize(); got != 630 {
			t.Errorf("Expected TotalCacheSize=630 after demotion, got %d", got)
		}
	})

	// Subtest B: S3-offline safety vs emergency PreEvict/evictInactiveFiles
	t.Run("S3OfflinePreservesLocalInDemoter_EvictStillFreesDisk", func(t *testing.T) {
		base := t.TempDir()
		localDir := filepath.Join(base, "cache")
		tmpDir := filepath.Join(base, "tmp")
		stateDir := filepath.Join(base, "state")
		_ = os.MkdirAll(stateDir, 0755)

		local := NewLocalStorageBackend(localDir, tmpDir)
		s3Backend, err := NewS3StorageBackend(s3Cfg)
		if err != nil {
			t.Fatalf("NewS3StorageBackend error: %v", err)
		}
		tiered := NewTieredStorageBackend(local, s3Backend)

		cfg := &Config{
			StorageBackend:          "hybrid",
			CacheDir:                localDir,
			TmpDir:                  tmpDir,
			StateDir:                stateDir,
			CacheMaxBytes:           1000,
			CacheRevalidateInterval: 1 * time.Hour,
		}
		reg := &CacheRegistry{
			Files:          make(map[string]*FileCacheState),
			Connections:    make(map[string]*ClientConnection),
			TotalCacheSize: 900,
		}
		idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))

		app := newBareTestApp(t)
		app.Config = cfg
		app.Storage = tiered
		app.StorageHealth = nil
		app.Registry = reg
		app.CacheIndex = idx
		app.BindSubsystems()

		now := time.Now()
		mOld := seedLocalFile(local, "old_unbacked.mp4", 450, now.Add(-5*time.Hour))
		mNew := seedLocalFile(local, "new_unbacked.mp4", 450, now.Add(-1*time.Hour))
		idx.RecordCommitForTier("old_unbacked.mp4", mOld, IndexTierDisk)
		idx.RecordCommitForTier("new_unbacked.mp4", mNew, IndexTierDisk)
		idx.mu.Lock()
		idx.entries["old_unbacked.mp4"].LastAccessed = now.Add(-5 * time.Hour).Unix()
		idx.entries["new_unbacked.mp4"].LastAccessed = now.Add(-1 * time.Hour).Unix()
		idx.mu.Unlock()

		failS3.Store(true)
		demoter := NewHybridDemoter(tiered, idx, reg, cfg)
		defer demoter.Stop()
		app.HybridDemoter = demoter
		app.BindSubsystems()

		demoter.mu.Lock()
		demoter.pendingHeadroomBytes = 450
		demoter.mu.Unlock()

		if _, _, err := demoter.RunDemotionPass(ctx); err == nil {
			t.Fatalf("Expected RunDemotionPass to return an error when S3 PUT returns 503")
		}
		if _, exists, _ := local.Stat(ctx, "old_unbacked.mp4"); !exists {
			t.Errorf("Expected old_unbacked.mp4 preserved on L1 when S3 fails during RunDemotionPass")
		}
		if _, exists, _ := local.Stat(ctx, "new_unbacked.mp4"); !exists {
			t.Errorf("Expected new_unbacked.mp4 preserved on L1 when S3 fails during RunDemotionPass")
		}

		// Emergency evictInactiveFiles while S3 is still 503 must STILL free L1 disk space
		reg.evictInactiveFiles(450)
		if _, exists, _ := local.Stat(ctx, "old_unbacked.mp4"); exists {
			t.Errorf("Expected evictInactiveFiles to remove oldest local file even when S3 is down")
		}
		if _, exists, _ := local.Stat(ctx, "new_unbacked.mp4"); !exists {
			t.Errorf("Expected newer file to remain after 450B eviction")
		}
		if got := reg.GetTotalCacheSize(); got != 450 {
			t.Errorf("Expected TotalCacheSize=450 after first eviction, got %d", got)
		}

		// Restore S3 and evict remaining file -> must demote to S3 BEFORE removing locally
		failS3.Store(false)
		reg.evictInactiveFiles(450)
		if _, exists, _ := local.Stat(ctx, "new_unbacked.mp4"); exists {
			t.Errorf("Expected new_unbacked.mp4 removed from local disk after second eviction")
		}
		if !mockS3.HasObject(bucket, s3Backend.monolithicKey("new_unbacked.mp4")) {
			t.Errorf("Expected evictInactiveFiles in hybrid mode to upload new_unbacked.mp4 to S3 before local deletion")
		}
		if got := idx.GetTier("new_unbacked.mp4"); got != IndexTierS3 {
			t.Errorf("Expected CacheIndex tier=s3 for demote-before-delete asset, got %q", got)
		}
		if got := reg.GetTotalCacheSize(); got != 0 {
			t.Errorf("Expected TotalCacheSize=0 after full local eviction, got %d", got)
		}
	})

	// Subtest C: Lifecycle-readiness S3 pre-staging uploads ready items as Tier=both while keeping L1 warm
	// and leaves fresh unwatched prehydrates and active paused resumes (<12h) Disk-only.
	t.Run("LifecyclePrestageToTierBoth", func(t *testing.T) {
		base := t.TempDir()
		localDir := filepath.Join(base, "cache")
		tmpDir := filepath.Join(base, "tmp")
		stateDir := filepath.Join(base, "state")
		_ = os.MkdirAll(stateDir, 0755)

		local := NewLocalStorageBackend(localDir, tmpDir)
		s3Backend, err := NewS3StorageBackend(s3Cfg)
		if err != nil {
			t.Fatalf("NewS3StorageBackend error: %v", err)
		}
		tiered := NewTieredStorageBackend(local, s3Backend)

		cfg := &Config{
			StorageBackend:          "hybrid",
			CacheDir:                localDir,
			TmpDir:                  tmpDir,
			StateDir:                stateDir,
			CacheMaxBytes:           100000,
			EvictionPolicy:          "scored",
			CacheRevalidateInterval: 1 * time.Hour,
		}
		reg := &CacheRegistry{
			Files: make(map[string]*FileCacheState),
			Connections: map[string]*ClientConnection{
				"watching": {ID: "watching", Key: "active_ep.mp4"},
			},
			TotalCacheSize: 6 * 256,
		}
		idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
		now := time.Now().UTC()

		seedItem := func(key string, age time.Duration, origin, mediaType string, accesses int64, compPct float64) {
			meta := seedLocalFile(local, key, 256, now.Add(-age))
			idx.RecordCommitForTier(key, meta, IndexTierDisk)
			idx.mu.Lock()
			e := idx.entries[key]
			e.CreatedAt = now.Add(-age).Unix()
			e.LastAccessed = now.Add(-age).Unix()
			e.LastServedAt = now.Add(-age).Unix()
			e.OriginSource = origin
			e.MediaType = mediaType
			e.AccessCount = accesses
			e.MaxCompletionPct = compPct
			if accesses > 0 && compPct > 0 {
				e.BytesServed = int64(float64(256) * compPct / 100.0)
			}
			idx.mu.Unlock()
		}

		// Ready items: active watch, committed movie, finished episode, cooling stale prehydrate
		seedItem("active_ep.mp4", 30*time.Minute, "prehydrate", "series", 0, 0)
		seedItem("movie_on_l1.mp4", 20*time.Minute, "live", "movie", 1, 20)
		seedItem("finished_ep.mp4", 30*time.Minute, "live", "series", 1, 95)
		seedItem("cooling_pre.mp4", 10*time.Hour, "prehydrate", "series", 0, 0)
		// Not-ready items: unwatched prehydrate in grace, paused resume (<12h)
		seedItem("fresh_pre.mp4", 2*time.Hour, "prehydrate", "series", 0, 0)
		seedItem("paused_resume.mp4", 4*time.Hour, "live", "series", 1, 45)

		demoter := NewHybridDemoter(tiered, idx, reg, cfg)
		defer demoter.Stop()
		app := newBareTestApp(t)
		app.Config = cfg
		app.Storage = tiered
		app.StorageHealth = nil
		app.Registry = reg
		app.CacheIndex = idx
		app.HybridDemoter = demoter
		app.BindSubsystems()

		demoter.TriggerLifecycleScan()

		readyKeys := []string{"active_ep.mp4", "movie_on_l1.mp4", "finished_ep.mp4", "cooling_pre.mp4"}
		ok := waitForCondition(5*time.Second, func() bool {
			for _, k := range readyKeys {
				if idx.GetTier(k) != IndexTierBoth {
					return false
				}
			}
			return true
		})
		if !ok {
			t.Fatalf("Timed out waiting for lifecycle pre-staging; tiers: active=%q movie=%q finished=%q cooling=%q",
				idx.GetTier("active_ep.mp4"), idx.GetTier("movie_on_l1.mp4"), idx.GetTier("finished_ep.mp4"), idx.GetTier("cooling_pre.mp4"))
		}
		for _, k := range readyKeys {
			if _, exists, _ := local.Stat(ctx, k); !exists {
				t.Errorf("Expected L1 local copy of %s to remain warm after lifecycle pre-stage", k)
			}
			if !mockS3.HasObject(bucket, s3Backend.monolithicKey(k)) {
				t.Errorf("Expected %s to be uploaded to S3", k)
			}
		}
		for _, k := range []string{"fresh_pre.mp4", "paused_resume.mp4"} {
			if got := idx.GetTier(k); got != IndexTierDisk {
				t.Errorf("Expected non-ready %s to stay Disk-only, got tier=%q", k, got)
			}
			if mockS3.HasObject(bucket, s3Backend.monolithicKey(k)) {
				t.Errorf("Did not expect non-ready %s to be uploaded to S3", k)
			}
		}
	})
}

func TestPhase3HybridInstantTierBothReclaimAndBoundedHeadroomNudge(t *testing.T) {
	setupHybridEnv := func(t *testing.T, bucket string, maxBytes int64, maxItemPct int, preSeed func(tiered *TieredStorageBackend), configure ...func(*Config)) (*App, *MockS3Server, *TieredStorageBackend, *CacheIndex, *HybridDemoter, string, string) {
		t.Helper()

		mockS3 := NewMockS3Server(bucket)
		t.Cleanup(mockS3.Close)

		base := t.TempDir()
		cacheDir := filepath.Join(base, "cache")
		tmpDir := filepath.Join(base, "tmp")
		stateDir := filepath.Join(base, "state")
		for _, dir := range []string{cacheDir, tmpDir, stateDir} {
			if err := os.MkdirAll(dir, 0755); err != nil {
				t.Fatalf("MkdirAll %s: %v", dir, err)
			}
		}

		s3Cfg := S3Config{
			Endpoint:     mockS3.URL(),
			Bucket:       bucket,
			Region:       "us-east-1",
			AccessKey:    "test",
			SecretKey:    "test",
			UsePathStyle: true,
			DisableSSL:   true,
			ChunkSize:    64 * 1024,
		}
		local := NewLocalStorageBackend(cacheDir, tmpDir)
		s3Backend, err := NewS3StorageBackend(s3Cfg)
		if err != nil {
			t.Fatalf("NewS3StorageBackend hybrid error: %v", err)
		}
		tiered := NewTieredStorageBackend(local, s3Backend)
		if preSeed != nil {
			preSeed(tiered)
		}

		app := newTestApp(t,
			withTestConfig(func(cfg *Config) {
				cfg.StorageBackend = "hybrid"
				cfg.EvictionPolicy = ""
				cfg.CacheDir = cacheDir
				cfg.TmpDir = tmpDir
				cfg.StateDir = stateDir
				cfg.CacheMaxBytes = maxBytes
				cfg.CacheMaxItemPct = maxItemPct
				cfg.CacheMinDiskFreeBytes = 0
				cfg.CacheMaxIdleAge = 0
				cfg.TmpFileMaxBytes = 512 * 1024 * 1024
				cfg.CacheRevalidateInterval = 1 * time.Hour
				cfg.S3Config = s3Cfg
				for _, fn := range configure {
					if fn != nil {
						fn(cfg)
					}
				}
			}),
			withTestStorage(tiered),
			withoutTestLogBroker(),
			withoutTestPrehydration(),
		)

		idx := app.CacheIndex
		demoter := app.HybridDemoter
		if idx == nil || demoter == nil {
			t.Fatalf("Expected initialized CacheIndex and HybridDemoter")
		}
		return app, mockS3, tiered, idx, demoter, cacheDir, tmpDir
	}

	seedTieredFiles := func(t *testing.T, tiered *TieredStorageBackend, key string, size int, withS3 bool, accessTime time.Time) {
		t.Helper()
		ctx := context.Background()
		p := tiered.Local().FilePath(key)
		payload := bytes.Repeat([]byte("A"), size)
		if err := os.WriteFile(p, payload, 0644); err != nil {
			t.Fatalf("WriteFile %s: %v", key, err)
		}
		meta := FileMeta{
			URL:           "http://origin/" + key,
			TotalSize:     int64(size),
			ContentType:   "video/mp4",
			LastValidated: accessTime.Unix(),
			Completed:     true,
		}
		metaBytes, _ := json.Marshal(meta)
		if err := os.WriteFile(p+".json", metaBytes, 0644); err != nil {
			t.Fatalf("WriteFile meta %s: %v", key, err)
		}
		_ = os.Chtimes(p, accessTime, accessTime)

		if withS3 {
			srcTmp := filepath.Join(t.TempDir(), key+".src")
			if err := os.WriteFile(srcTmp, payload, 0644); err != nil {
				t.Fatalf("WriteFile s3 src %s: %v", key, err)
			}
			if err := tiered.S3().CommitLocalFile(ctx, key, srcTmp, meta); err != nil {
				t.Fatalf("CommitLocalFile S3 %s: %v", key, err)
			}
			_ = os.Remove(srcTmp)
		}
	}

	cleanupState := func(s *FileCacheState) {
		if cm := s.GetChunkManager(); cm != nil {
			cm.Close()
		}
	}

	t.Run("InstantTierBothReclaim", func(t *testing.T) {
		now := time.Now()
		app, mockS3, tiered, idx, _, cacheDir, tmpDir := setupHybridEnv(t, "instant-reclaim-bucket", 4000, 50, func(tb *TieredStorageBackend) {
			seedTieredFiles(t, tb, "backed_old.mp4", 2000, true, now.Add(-2*time.Hour))
			seedTieredFiles(t, tb, "disk_only.mp4", 1800, false, now.Add(-1*time.Hour))
		})

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("backed_old.mp4") == IndexTierBoth && idx.GetTier("disk_only.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for startup reconcile (backed_old=%q, disk_only=%q)",
				idx.GetTier("backed_old.mp4"), idx.GetTier("disk_only.mp4"))
		}

		// Incoming 1500B item would exceed 4000B (3800 + 1500 = 5300), but backed_old.mp4 (2000B) is
		// already safely on S3 so AdmitToHybridL1 unlinks it synchronously and admits directly to TierDisk.
		s := app.NewFileCacheState("incoming_fit.mp4", "http://origin/incoming_fit.mp4",
			filepath.Join(cacheDir, "incoming_fit.mp4"), filepath.Join(tmpDir, "incoming_fit.part"), "", "video/mp4", "", "", 1500)
		defer cleanupState(s)

		if s.GetTargetTier() != TierDisk {
			t.Fatalf("Expected instant reclaim of Tier=both copy to admit 1500B to TierDisk, got %s", s.GetTargetTier())
		}
		if FileExists(tiered.Local().FilePath("backed_old.mp4")) {
			t.Errorf("Expected backed_old.mp4 local copy to be removed synchronously")
		}
		if !mockS3.HasObject("instant-reclaim-bucket", tiered.S3().monolithicKey("backed_old.mp4")) {
			t.Errorf("Expected backed_old.mp4 to remain in S3 after local reclaim")
		}
		if got := idx.GetTier("backed_old.mp4"); got != IndexTierS3 {
			t.Errorf("Expected backed_old.mp4 tier updated to %q, got %q", IndexTierS3, got)
		}
		if !FileExists(tiered.Local().FilePath("disk_only.mp4")) {
			t.Errorf("Expected unbacked disk_only.mp4 to remain untouched on Disk")
		}
		if stats := idx.LifecycleStats(); stats.DemotedDiskToS3 < 1 || stats.DemotedDiskToS3Bytes < 2000 {
			t.Errorf("Expected lifecycle demotion counter >= 1 (>=2000B), got count=%d bytes=%d",
				stats.DemotedDiskToS3, stats.DemotedDiskToS3Bytes)
		}
	})

	t.Run("BoundedReactiveHeadroomNudgeAt100Pct", func(t *testing.T) {
		now := time.Now()
		app, mockS3, tiered, idx, demoter, cacheDir, tmpDir := setupHybridEnv(t, "headroom-nudge-bucket", 4000, 50, func(tb *TieredStorageBackend) {
			seedTieredFiles(t, tb, "cold_a.mp4", 1900, false, now.Add(-2*time.Hour))
			seedTieredFiles(t, tb, "warm_b.mp4", 1900, false, now.Add(-10*time.Minute))
		})

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("cold_a.mp4") == IndexTierDisk && idx.GetTier("warm_b.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for startup reconcile (cold_a=%q, warm_b=%q)",
				idx.GetTier("cold_a.mp4"), idx.GetTier("warm_b.mp4"))
		}
		idx.mu.Lock()
		if e := idx.entries["cold_a.mp4"]; e != nil {
			e.LastAccessed = now.Add(-2 * time.Hour).Unix()
		}
		if e := idx.entries["warm_b.mp4"]; e != nil {
			e.LastAccessed = now.Add(-10 * time.Minute).Unix()
		}
		idx.mu.Unlock()

		// 1. Oversized item (2500B > 2000B CACHE_MAX_ITEM_PCT limit) must bypass to S3 WITHOUT nudging Disk demotion.
		sOversize := app.NewFileCacheState("oversize.mp4", "http://origin/oversize.mp4",
			filepath.Join(cacheDir, "oversize.mp4"), filepath.Join(tmpDir, "oversize.part"), "", "video/mp4", "", "", 2500)
		defer cleanupState(sOversize)

		if sOversize.GetTargetTier() != TierS3 {
			t.Fatalf("Expected oversized 2500B item to route to TierS3, got %s", sOversize.GetTargetTier())
		}
		demoter.mu.Lock()
		oversizeNudge := demoter.pendingHeadroomBytes
		demoter.mu.Unlock()
		if oversizeNudge != 0 {
			t.Fatalf("Expected zero headroom nudge after oversized bypass, got %d", oversizeNudge)
		}
		if !FileExists(tiered.Local().FilePath("cold_a.mp4")) || !FileExists(tiered.Local().FilePath("warm_b.mp4")) {
			t.Fatalf("Expected both local L1 assets untouched after oversized bypass")
		}

		// 2. Eligible item (1500B <= 2000B limit) cannot fit immediately (3800 + 1500 > 4000), so it routes cleanly
		//    to TierS3 AND nudges HybridDemoter for 1500B of headroom (target = 4000 - 1500 = 2500B).
		sEligible1 := app.NewFileCacheState("eligible_1.mp4", "http://origin/eligible_1.mp4",
			filepath.Join(cacheDir, "eligible_1.mp4"), filepath.Join(tmpDir, "eligible_1.part"), "", "video/mp4", "", "", 1500)
		defer cleanupState(sEligible1)

		if sEligible1.GetTargetTier() != TierS3 {
			t.Fatalf("Expected overflowing eligible 1500B item to bypass to TierS3 without blocking, got %s", sEligible1.GetTargetTier())
		}

		ok := waitForCondition(5*time.Second, func() bool {
			return !FileExists(tiered.Local().FilePath("cold_a.mp4")) && idx.GetTier("cold_a.mp4") == IndexTierS3
		})
		if !ok {
			t.Fatalf("Timed out waiting for nudged HybridDemoter to demote cold_a.mp4; exists=%v tier=%q",
				FileExists(tiered.Local().FilePath("cold_a.mp4")), idx.GetTier("cold_a.mp4"))
		}
		if !mockS3.HasObject("headroom-nudge-bucket", tiered.S3().monolithicKey("cold_a.mp4")) {
			t.Errorf("Expected cold_a.mp4 to be uploaded to S3")
		}
		// Bounded check: warm_b.mp4 (1900B <= target 2500B) must stay warm on Disk.
		if !FileExists(tiered.Local().FilePath("warm_b.mp4")) {
			t.Errorf("Expected warm_b.mp4 (1900B <= 2500B target) to stay warm on Disk")
		}

		// 3. Subsequent eligible 1500B item now fits directly on L1 Disk (1900 + 1500 = 3400 <= 4000).
		sEligible2 := app.NewFileCacheState("eligible_2.mp4", "http://origin/eligible_2.mp4",
			filepath.Join(cacheDir, "eligible_2.mp4"), filepath.Join(tmpDir, "eligible_2.part"), "", "video/mp4", "", "", 1500)
		defer cleanupState(sEligible2)

		if sEligible2.GetTargetTier() != TierDisk {
			t.Fatalf("Expected subsequent eligible 1500B item to admit to TierDisk after headroom demotion, got %s", sEligible2.GetTargetTier())
		}
	})

	t.Run("ReactiveNudgeCappedAt50PctWhenMaxItemPctDisabled", func(t *testing.T) {
		now := time.Now()
		app, mockS3, tiered, idx, _, cacheDir, tmpDir := setupHybridEnv(t, "nudge-cap-bucket", 4000, 0, func(tb *TieredStorageBackend) {
			seedTieredFiles(t, tb, "f1.mp4", 900, false, now.Add(-4*time.Hour))
			seedTieredFiles(t, tb, "f2.mp4", 900, false, now.Add(-3*time.Hour))
			seedTieredFiles(t, tb, "f3.mp4", 900, false, now.Add(-2*time.Hour))
			seedTieredFiles(t, tb, "f4.mp4", 900, false, now.Add(-1*time.Hour))
		})

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("f1.mp4") == IndexTierDisk &&
				idx.GetTier("f2.mp4") == IndexTierDisk &&
				idx.GetTier("f3.mp4") == IndexTierDisk &&
				idx.GetTier("f4.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for startup reconcile of f1..f4")
		}
		idx.mu.Lock()
		for i, k := range []string{"f1.mp4", "f2.mp4", "f3.mp4", "f4.mp4"} {
			if e := idx.entries[k]; e != nil {
				e.LastAccessed = now.Add(-time.Duration(4-i) * time.Hour).Unix()
			}
		}
		idx.mu.Unlock()

		// Incoming 3800B item (95% of 4000B) overflows L1 (3600 + 3800 > 4000), bypasses to S3,
		// and nudges HybridDemoter; cap of 50% (2000B) means at most 2000B target (demote f1+f2 -> 1800B left),
		// preserving f3 and f4 warm on Disk.
		sBig := app.NewFileCacheState("big_95pct.mp4", "http://origin/big_95pct.mp4",
			filepath.Join(cacheDir, "big_95pct.mp4"), filepath.Join(tmpDir, "big_95pct.part"), "", "video/mp4", "", "", 3800)
		defer cleanupState(sBig)

		if sBig.GetTargetTier() != TierS3 {
			t.Fatalf("Expected overflowing 3800B item to route to TierS3, got %s", sBig.GetTargetTier())
		}

		ok := waitForCondition(5*time.Second, func() bool {
			return !FileExists(tiered.Local().FilePath("f1.mp4")) &&
				!FileExists(tiered.Local().FilePath("f2.mp4")) &&
				idx.GetTier("f1.mp4") == IndexTierS3 &&
				idx.GetTier("f2.mp4") == IndexTierS3
		})
		if !ok {
			t.Fatalf("Timed out waiting for capped nudge to demote f1 and f2 (f1=%q, f2=%q)",
				idx.GetTier("f1.mp4"), idx.GetTier("f2.mp4"))
		}
		if !mockS3.HasObject("nudge-cap-bucket", tiered.S3().monolithicKey("f1.mp4")) ||
			!mockS3.HasObject("nudge-cap-bucket", tiered.S3().monolithicKey("f2.mp4")) {
			t.Errorf("Expected f1.mp4 and f2.mp4 uploaded to S3")
		}
		if !FileExists(tiered.Local().FilePath("f3.mp4")) || !FileExists(tiered.Local().FilePath("f4.mp4")) {
			t.Errorf("Expected f3.mp4 and f4.mp4 (total 1800B <= 2000B 50%% floor) to remain warm on Disk")
		}
	})

	t.Run("AdmitToHybridL1WithContext_FreeSpaceAndMarginalVictim", func(t *testing.T) {
		const kb = int64(1024)
		now := time.Now().UTC()
		app, _, tiered, idx, demoter, _, _ := setupHybridEnv(t, "ctx-admit-bucket", 40*kb, 50, func(tb *TieredStorageBackend) {
			seedTieredFiles(t, tb, "seed.mp4", int(4*kb), false, now.Add(-1*time.Hour))
		}, func(cfg *Config) {
			cfg.EvictionPolicy = "scored"
		})

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("seed.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for seed.mp4 reconcile")
		}

		// 1. Free-space admission: with only 4KB used (36KB free), a 16KB (40%) non-fresh movie admits directly.
		if ok, reason := app.Registry.AdmitToHybridL1WithContext(
			16*kb,
			"movie_free.mkv",
			"http://origin/movie_free.mkv",
			"live",
			VODMetadata{MediaType: "movie", Year: 2018},
		); !ok {
			t.Fatalf("Expected 16KB movie to admit when L1 has 36KB free, got reason=%q", reason)
		}

		// Remove seed.mp4 and fill L1 to 40KB with 10x 4KB Tier="both" paused-resume episodes (~+30 score each).
		_ = tiered.DeleteLocal(context.Background(), "seed.mp4")
		idx.MarkRemovedFromTier("seed.mp4", IndexTierDisk)
		app.Registry.UpdateSize(-4 * kb)
		seedBothEp := func(name string, idle time.Duration, comp float64, served int64) {
			seedTieredFiles(t, tiered, name, int(4*kb), true, now.Add(-idle))
			idx.mu.Lock()
			idx.entries[name] = &CacheIndexEntry{
				Key:              name,
				URL:              "http://origin/" + name,
				Size:             4 * kb,
				Tier:             IndexTierBoth,
				OriginSource:     "live",
				MediaType:        "series",
				AccessCount:      1,
				BytesServed:      served,
				MaxCompletionPct: comp,
				CreatedAt:        now.Add(-idle - time.Hour).Unix(),
				LastAccessed:     now.Add(-idle).Unix(),
				LastServedAt:     now.Add(-idle).Unix(),
			}
			idx.mu.Unlock()
		}
		for i := 0; i < 10; i++ {
			seedBothEp(string(rune('a'+i))+"_ep.mp4", 2*time.Hour, 50, 2*kb)
		}
		app.Registry.UpdateSize(40 * kb)

		// 2a. Full L1 with warm victims: 16KB (40%) non-fresh movie (-86) loses to warm victims (+30 + 5),
		//     bypasses straight to TierS3 without reclaiming any episode or nudging HybridDemoter.
		admit, reason := app.Registry.AdmitToHybridL1WithContext(
			16*kb,
			"movie_16k.mkv",
			"http://origin/movie_16k.mkv",
			"live",
			VODMetadata{MediaType: "movie", Year: 2018},
		)
		if admit || !strings.Contains(reason, "victim threshold") {
			t.Fatalf("Expected 16KB movie to bypass via victim threshold, got admit=%v reason=%q", admit, reason)
		}
		demoter.mu.Lock()
		nudged := demoter.pendingHeadroomBytes
		demoter.mu.Unlock()
		if nudged != 0 {
			t.Errorf("Expected zero headroom nudge on marginal-victim bypass, got %d", nudged)
		}
		for i := 0; i < 10; i++ {
			name := string(rune('a'+i)) + "_ep.mp4"
			if !FileExists(tiered.Local().FilePath(name)) {
				t.Errorf("Expected warm victim %s untouched on movie bypass", name)
			}
		}

		// 2b. Full L1 with warm victims: 4KB (10%) binge prehydrate (+65 > 35) admits via instant Tier=both reclaim.
		if ok, r := app.Registry.AdmitToHybridL1WithContext(
			4*kb,
			"ep_binge.mkv",
			"http://origin/ep_binge.mkv",
			"prehydrate",
			VODMetadata{MediaType: "series"},
		); !ok {
			t.Fatalf("Expected 4KB prehydrate episode to displace warm victim, got reason=%q", r)
		}
		reclaimedWarm := 0
		for i := 0; i < 10; i++ {
			if !FileExists(tiered.Local().FilePath(string(rune('a'+i)) + "_ep.mp4")) {
				reclaimedWarm++
			}
		}
		if reclaimedWarm != 1 {
			t.Fatalf("Expected exactly 1 Tier=both warm victim reclaimed, got %d", reclaimedWarm)
		}

		// 3. Full L1 with stale finished episodes (~-13 score each): add 1 stale 4KB episode to refill to 40KB,
		//    then confirm a 4KB (10%) non-fresh movie (+19 > -8) admits via instant reclaim.
		idx.mu.Lock()
		for i := 0; i < 10; i++ {
			name := string(rune('a'+i)) + "_ep.mp4"
			if e := idx.entries[name]; e != nil && e.Tier == IndexTierBoth {
				e.MaxCompletionPct = 100
				e.BytesServed = 4 * kb
				e.LastAccessed = now.Add(-10 * time.Hour).Unix()
				e.LastServedAt = now.Add(-10 * time.Hour).Unix()
			}
		}
		idx.mu.Unlock()
		seedBothEp("z_stale.mp4", 10*time.Hour, 100, 4*kb)
		app.Registry.UpdateSize(4 * kb)

		if ok, r := app.Registry.AdmitToHybridL1WithContext(
			4*kb,
			"movie_4k.mkv",
			"http://origin/movie_4k.mkv",
			"live",
			VODMetadata{MediaType: "movie", Year: 2018},
		); !ok {
			t.Fatalf("Expected 4KB non-fresh movie to displace stale finished victim, got reason=%q", r)
		}
	})
}

func TestComputeEffectiveL1CapBytes(t *testing.T) {
	const gb = int64(1024 * 1024 * 1024)

	t.Run("UnlimitedCacheMaxBytes_UsesDynamicDiskPool", func(t *testing.T) {
		onDisk := int64(35962867558)
		free := uint64(11441053696)
		minFree := 10 * gb
		got, ok := computeEffectiveL1CapBytes(0, minFree, onDisk, free, true)
		want := onDisk + int64(free-uint64(minFree))
		if !ok || got != want {
			t.Fatalf("computeEffectiveL1CapBytes = (%d, %v), want (%d, true)", got, ok, want)
		}
	})

	t.Run("UnlimitedCacheMaxBytes_PartialReserveBreachShrinksPool", func(t *testing.T) {
		got, ok := computeEffectiveL1CapBytes(0, 5000, 4000, 3000, true)
		if !ok || got != 2000 {
			t.Fatalf("computeEffectiveL1CapBytes = (%d, %v), want (2000, true)", got, ok)
		}
	})

	t.Run("UnlimitedCacheMaxBytes_SevereReserveBreachClampsToZero", func(t *testing.T) {
		got, ok := computeEffectiveL1CapBytes(0, 5000, 2000, 1000, true)
		if !ok || got != 0 {
			t.Fatalf("computeEffectiveL1CapBytes = (%d, %v), want (0, true)", got, ok)
		}
	})

	t.Run("ConfiguredCapSmallerThanDiskPoolWins", func(t *testing.T) {
		got, ok := computeEffectiveL1CapBytes(3000, 1000, 1000, 5000, true)
		if !ok || got != 3000 {
			t.Fatalf("computeEffectiveL1CapBytes = (%d, %v), want (3000, true)", got, ok)
		}
	})

	t.Run("DiskPoolTighterThanConfiguredCapWins", func(t *testing.T) {
		got, ok := computeEffectiveL1CapBytes(10000, 1000, 2800, 2200, true)
		if !ok || got != 4000 {
			t.Fatalf("computeEffectiveL1CapBytes = (%d, %v), want (4000, true)", got, ok)
		}
	})

	t.Run("UnavailableFreeSpaceFallback", func(t *testing.T) {
		if got, ok := computeEffectiveL1CapBytes(0, 1000, 2000, 0, false); ok || got != 0 {
			t.Fatalf("expected (0, false) when free space unavailable and CacheMaxBytes=0, got (%d, %v)", got, ok)
		}
		if got, ok := computeEffectiveL1CapBytes(5000, 1000, 2000, 0, false); !ok || got != 5000 {
			t.Fatalf("expected (5000, true) when free space unavailable and CacheMaxBytes=5000, got (%d, %v)", got, ok)
		}
	})
}

func TestPhase3DynamicDiskPoolHybridDemotionAndAdmission(t *testing.T) {
	dirRegularBytes := func(dir string) int64 {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return 0
		}
		var total int64
		for _, entry := range entries {
			if entry.IsDir() || isAuxiliaryCacheFile(entry.Name()) {
				continue
			}
			if info, err := entry.Info(); err == nil {
				total += info.Size()
			}
		}
		return total
	}

	setupDynamicHybridEnv := func(t *testing.T, bucket string, maxBytes int64, maxItemPct int, minFree int64, preSeed func(tiered *TieredStorageBackend)) (*App, *MockS3Server, *TieredStorageBackend, *CacheIndex, *HybridDemoter, string, string) {
		t.Helper()

		mockS3 := NewMockS3Server(bucket)
		t.Cleanup(mockS3.Close)

		base := t.TempDir()
		cacheDir := filepath.Join(base, "cache")
		tmpDir := filepath.Join(base, "tmp")
		stateDir := filepath.Join(base, "state")
		for _, dir := range []string{cacheDir, tmpDir, stateDir} {
			if err := os.MkdirAll(dir, 0755); err != nil {
				t.Fatalf("MkdirAll %s: %v", dir, err)
			}
		}

		// On shared FS, computeEffectiveLimits sets effectiveCacheMinFree = max(tmpMin, cacheMin) + TmpFileMaxBytes.
		// Subtract TmpFileMaxBytes (512) so these tests keep effectiveCacheMinFree == minFree.
		cfgCacheMin := minFree
		if cfgCacheMin > 512 {
			cfgCacheMin -= 512
		}
		s3Cfg := S3Config{
			Endpoint:     mockS3.URL(),
			Bucket:       bucket,
			Region:       "us-east-1",
			AccessKey:    "test",
			SecretKey:    "test",
			UsePathStyle: true,
			DisableSSL:   true,
			ChunkSize:    64 * 1024,
		}
		local := NewLocalStorageBackend(cacheDir, tmpDir)
		s3Backend, err := NewS3StorageBackend(s3Cfg)
		if err != nil {
			t.Fatalf("NewS3StorageBackend hybrid error: %v", err)
		}
		tiered := NewTieredStorageBackend(local, s3Backend)
		if preSeed != nil {
			preSeed(tiered)
		}

		app := newTestApp(t,
			withTestConfig(func(cfg *Config) {
				cfg.StorageBackend = "hybrid"
				cfg.EvictionPolicy = ""
				cfg.CacheDir = cacheDir
				cfg.TmpDir = tmpDir
				cfg.StateDir = stateDir
				cfg.CacheMaxBytes = maxBytes
				cfg.CacheMaxItemPct = maxItemPct
				cfg.CacheMinDiskFreeBytes = cfgCacheMin
				cfg.CacheMaxIdleAge = 0
				cfg.TmpMinDiskFreeBytes = 0
				cfg.TmpFileMaxBytes = 512
				cfg.CacheRevalidateInterval = 1 * time.Hour
				cfg.S3Config = s3Cfg
			}),
			withTestStorage(tiered),
			withoutTestLogBroker(),
			withoutTestPrehydration(),
		)

		idx := app.CacheIndex
		demoter := app.HybridDemoter
		if idx == nil || demoter == nil {
			t.Fatalf("Expected initialized CacheIndex and HybridDemoter")
		}
		return app, mockS3, tiered, idx, demoter, cacheDir, tmpDir
	}

	seedLocalDiskFiles := func(t *testing.T, tiered *TieredStorageBackend, key string, size int, accessTime time.Time) {
		t.Helper()
		p := tiered.Local().FilePath(key)
		payload := bytes.Repeat([]byte("D"), size)
		if err := os.WriteFile(p, payload, 0644); err != nil {
			t.Fatalf("WriteFile %s: %v", key, err)
		}
		meta := FileMeta{
			URL:           "http://origin/" + key,
			TotalSize:     int64(size),
			ContentType:   "video/mp4",
			LastValidated: accessTime.Unix(),
			Completed:     true,
		}
		metaBytes, _ := json.Marshal(meta)
		if err := os.WriteFile(p+".json", metaBytes, 0644); err != nil {
			t.Fatalf("WriteFile meta %s: %v", key, err)
		}
		_ = os.Chtimes(p, accessTime, accessTime)
	}

	cleanupState := func(s *FileCacheState) {
		if cm := s.GetChunkManager(); cm != nil {
			cm.Close()
		}
	}

	t.Run("UnlimitedCacheMaxBytes_HeadroomDemotesToDynamicPool", func(t *testing.T) {
		now := time.Now()
		// Register mock provider cleanup before setupDynamicHybridEnv so app stops first in LIFO cleanup.
		withMockDiskFreeSpace(t, func(path string) (uint64, error) {
			return 1200, nil
		})

		_, mockS3, tiered, idx, demoter, _, _ := setupDynamicHybridEnv(t, "dyn-watermark-bucket", 0, 25, 1000, func(tb *TieredStorageBackend) {
			seedLocalDiskFiles(t, tb, "f1.mp4", 950, now.Add(-4*time.Hour))
			seedLocalDiskFiles(t, tb, "f2.mp4", 950, now.Add(-3*time.Hour))
			seedLocalDiskFiles(t, tb, "f3.mp4", 950, now.Add(-2*time.Hour))
			seedLocalDiskFiles(t, tb, "f4.mp4", 950, now.Add(-1*time.Hour))
		})

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("f1.mp4") == IndexTierDisk && idx.GetTier("f4.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for startup reconcile")
		}
		idx.mu.Lock()
		for i, k := range []string{"f1.mp4", "f2.mp4", "f3.mp4", "f4.mp4"} {
			if e := idx.entries[k]; e != nil {
				e.LastAccessed = now.Add(-time.Duration(4-i) * time.Hour).Unix()
			}
		}
		idx.mu.Unlock()

		// Without a headroom request, Phase 2 pre-stages to Tier=both without deleting local copies.
		demoted0, freed0, err := demoter.RunDemotionPass(context.Background())
		if err != nil {
			t.Fatalf("RunDemotionPass prestage error: %v", err)
		}
		if demoted0 != 0 || freed0 != 0 {
			t.Fatalf("Expected 0 deletions without headroom request, got demoted=%d freed=%d", demoted0, freed0)
		}
		if got := idx.GetTier("f1.mp4"); got != IndexTierBoth {
			t.Fatalf("Expected f1.mp4 pre-staged to Tier=both, got %q", got)
		}

		// localTotal = 3800, freeSpace = 1200, minFree = 1000 -> effectiveCap = 4000, headroomReq = 1000 -> target = 3000.
		demoter.mu.Lock()
		demoter.pendingHeadroomBytes = 1000
		demoter.mu.Unlock()

		demoted, freed, err := demoter.RunDemotionPass(context.Background())
		if err != nil {
			t.Fatalf("RunDemotionPass error: %v", err)
		}
		if demoted != 1 || freed != 950 {
			t.Fatalf("Expected 1 file (950B) demoted to reach <= 3000B target, got demoted=%d freed=%d", demoted, freed)
		}
		if FileExists(tiered.Local().FilePath("f1.mp4")) {
			t.Errorf("Expected oldest file f1.mp4 removed from L1")
		}
		if !mockS3.HasObject("dyn-watermark-bucket", tiered.S3().monolithicKey("f1.mp4")) {
			t.Errorf("Expected f1.mp4 uploaded to S3")
		}
		for _, k := range []string{"f2.mp4", "f3.mp4", "f4.mp4"} {
			if !FileExists(tiered.Local().FilePath(k)) {
				t.Errorf("Expected %s to remain warm on L1", k)
			}
		}
	})

	t.Run("UnlimitedCacheMaxBytes_MaxItemPctAndReactiveHeadroomNudge", func(t *testing.T) {
		now := time.Now()
		var cacheDirRef string
		var cacheDirMu sync.RWMutex
		withMockDiskFreeSpace(t, func(path string) (uint64, error) {
			cacheDirMu.RLock()
			dir := cacheDirRef
			cacheDirMu.RUnlock()
			used := int64(0)
			if dir != "" {
				used = dirRegularBytes(dir)
			}
			// Simulate a 5000B filesystem where freeSpace = 5000 - used (and minFree = 1000 => diskPool = 4000).
			if used >= 5000 {
				return 0, nil
			}
			return uint64(5000 - used), nil
		})

		app, mockS3, tiered, idx, demoter, cacheDir, tmpDir := setupDynamicHybridEnv(t, "dyn-nudge-bucket", 0, 25, 1000, func(tb *TieredStorageBackend) {
			seedLocalDiskFiles(t, tb, "f1.mp4", 950, now.Add(-4*time.Hour))
			seedLocalDiskFiles(t, tb, "f2.mp4", 950, now.Add(-3*time.Hour))
			seedLocalDiskFiles(t, tb, "f3.mp4", 950, now.Add(-2*time.Hour))
			seedLocalDiskFiles(t, tb, "f4.mp4", 950, now.Add(-1*time.Hour))
		})
		cacheDirMu.Lock()
		cacheDirRef = cacheDir
		cacheDirMu.Unlock()

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("f1.mp4") == IndexTierDisk && idx.GetTier("f4.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for startup reconcile")
		}
		idx.mu.Lock()
		for i, k := range []string{"f1.mp4", "f2.mp4", "f3.mp4", "f4.mp4"} {
			if e := idx.entries[k]; e != nil {
				e.LastAccessed = now.Add(-time.Duration(4-i) * time.Hour).Unix()
			}
		}
		idx.mu.Unlock()

		// 1. Oversized item (1200B > 25% of 4000B = 1000B) bypasses to S3 without nudging demotion.
		sOversize := app.NewFileCacheState("oversize_dyn.mp4", "http://origin/oversize_dyn.mp4",
			filepath.Join(cacheDir, "oversize_dyn.mp4"), filepath.Join(tmpDir, "oversize_dyn.part"), "", "video/mp4", "", "", 1200)
		defer cleanupState(sOversize)
		if sOversize.GetTargetTier() != TierS3 {
			t.Fatalf("Expected oversized 1200B item to route to TierS3, got %s", sOversize.GetTargetTier())
		}
		demoter.mu.Lock()
		oversizeDynNudge := demoter.pendingHeadroomBytes
		demoter.mu.Unlock()
		if oversizeDynNudge != 0 {
			t.Fatalf("Expected zero headroom nudge after oversized bypass, got %d", oversizeDynNudge)
		}

		// 2. Eligible item (800B <= 1000B, avail=200B < 800B) bypasses to S3 and nudges demotion (target = 3200B).
		sEligible1 := app.NewFileCacheState("eligible_dyn1.mp4", "http://origin/eligible_dyn1.mp4",
			filepath.Join(cacheDir, "eligible_dyn1.mp4"), filepath.Join(tmpDir, "eligible_dyn1.part"), "", "video/mp4", "", "", 800)
		defer cleanupState(sEligible1)
		if sEligible1.GetTargetTier() != TierS3 {
			t.Fatalf("Expected 800B item with 200B avail to bypass to TierS3, got %s", sEligible1.GetTargetTier())
		}
		if !waitForCondition(5*time.Second, func() bool {
			return !FileExists(tiered.Local().FilePath("f1.mp4")) && idx.GetTier("f1.mp4") == IndexTierS3
		}) {
			t.Fatalf("Timed out waiting for nudged demotion of f1.mp4")
		}
		if !mockS3.HasObject("dyn-nudge-bucket", tiered.S3().monolithicKey("f1.mp4")) {
			t.Errorf("Expected f1.mp4 uploaded to S3")
		}
		for _, k := range []string{"f2.mp4", "f3.mp4", "f4.mp4"} {
			if !FileExists(tiered.Local().FilePath(k)) {
				t.Errorf("Expected %s (remaining 2850B <= 3200B target) to remain warm on L1", k)
			}
		}

		// 3. Next 800B item now fits directly on L1 Disk (avail = 1150B >= 800B).
		sEligible2 := app.NewFileCacheState("eligible_dyn2.mp4", "http://origin/eligible_dyn2.mp4",
			filepath.Join(cacheDir, "eligible_dyn2.mp4"), filepath.Join(tmpDir, "eligible_dyn2.part"), "", "video/mp4", "", "", 800)
		defer cleanupState(sEligible2)
		if sEligible2.GetTargetTier() != TierDisk {
			t.Fatalf("Expected subsequent 800B item to admit to TierDisk, got %s", sEligible2.GetTargetTier())
		}
	})

	t.Run("DiskBoundCacheMaxBytes_DemotesAgainstTighterDiskPool", func(t *testing.T) {
		now := time.Now()
		withMockDiskFreeSpace(t, func(path string) (uint64, error) {
			return 1200, nil
		})

		_, mockS3, tiered, idx, demoter, _, _ := setupDynamicHybridEnv(t, "dyn-diskbound-bucket", 10000, 25, 1000, func(tb *TieredStorageBackend) {
			seedLocalDiskFiles(t, tb, "f1.mp4", 950, now.Add(-4*time.Hour))
			seedLocalDiskFiles(t, tb, "f2.mp4", 950, now.Add(-3*time.Hour))
			seedLocalDiskFiles(t, tb, "f3.mp4", 950, now.Add(-2*time.Hour))
			seedLocalDiskFiles(t, tb, "f4.mp4", 950, now.Add(-1*time.Hour))
		})

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("f1.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for startup reconcile")
		}

		// CacheMaxBytes=10000, but diskPool = 3800 + (1200 - 1000) = 4000 -> effectiveCap=4000, headroomReq=1000 -> target = 3000.
		demoter.mu.Lock()
		demoter.pendingHeadroomBytes = 1000
		demoter.mu.Unlock()
		demoted, freed, err := demoter.RunDemotionPass(context.Background())
		if err != nil {
			t.Fatalf("RunDemotionPass error: %v", err)
		}
		if demoted != 1 || freed != 950 {
			t.Fatalf("Expected 1 file (950B) demoted under tighter diskPool, got demoted=%d freed=%d", demoted, freed)
		}
		if !mockS3.HasObject("dyn-diskbound-bucket", tiered.S3().monolithicKey("f1.mp4")) {
			t.Errorf("Expected f1.mp4 uploaded to S3")
		}
	})

	t.Run("SevereReserveBreach_DemotesDownToZero", func(t *testing.T) {
		now := time.Now()
		withMockDiskFreeSpace(t, func(path string) (uint64, error) {
			return 1000, nil
		})

		_, mockS3, tiered, idx, demoter, _, _ := setupDynamicHybridEnv(t, "dyn-breach-bucket", 0, 25, 5000, func(tb *TieredStorageBackend) {
			seedLocalDiskFiles(t, tb, "f1.mp4", 1000, now.Add(-2*time.Hour))
			seedLocalDiskFiles(t, tb, "f2.mp4", 1000, now.Add(-1*time.Hour))
		})

		if !waitForCondition(3*time.Second, func() bool {
			return idx.GetTier("f1.mp4") == IndexTierDisk && idx.GetTier("f2.mp4") == IndexTierDisk
		}) {
			t.Fatalf("Timed out waiting for startup reconcile")
		}

		// freeSpace=1000 < minFree=5000 (deficit=4000 >= onDisk=2000) -> effectiveCap=0, demotes all inactive L1.
		demoted, freed, err := demoter.RunDemotionPass(context.Background())
		if err != nil {
			t.Fatalf("RunDemotionPass error: %v", err)
		}
		if demoted != 2 || freed != 2000 {
			t.Fatalf("Expected both files (2000B) demoted on severe reserve breach, got demoted=%d freed=%d", demoted, freed)
		}
		if FileExists(tiered.Local().FilePath("f1.mp4")) || FileExists(tiered.Local().FilePath("f2.mp4")) {
			t.Errorf("Expected all inactive local L1 files demoted on severe reserve breach")
		}
		if !mockS3.HasObject("dyn-breach-bucket", tiered.S3().monolithicKey("f1.mp4")) ||
			!mockS3.HasObject("dyn-breach-bucket", tiered.S3().monolithicKey("f2.mp4")) {
			t.Errorf("Expected f1.mp4 and f2.mp4 uploaded to S3")
		}
	})
}
