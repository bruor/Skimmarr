package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConcurrentDemoteAndEvictDoNotDoubleDecrement(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "race-acct-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)

	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           2000,
		CacheMinDiskFreeBytes:   0,
		EvictionPolicy:          "lru",
		CacheRevalidateInterval: time.Hour,
	}
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))

	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	ctx := context.Background()
	now := time.Now().UTC()
	const fileSize = 1000
	keys := []string{"a.mkv", "b.mkv", "c.mkv", "d.mkv", "e.mkv"}
	for i, k := range keys {
		src := filepath.Join(tmpDir, k+".src")
		if err := os.WriteFile(src, make([]byte, fileSize), 0644); err != nil {
			t.Fatal(err)
		}
		meta := FileMeta{
			URL:           "http://origin/" + k,
			TotalSize:     fileSize,
			Completed:     true,
			LastValidated: now.Add(-time.Duration(len(keys)-i) * time.Hour).Unix(),
		}
		if err := local.CommitLocalFile(ctx, k, src, meta); err != nil {
			t.Fatalf("local commit %s: %v", k, err)
		}
		s3Src := filepath.Join(tmpDir, k+".s3src")
		if err := os.WriteFile(s3Src, make([]byte, fileSize), 0644); err != nil {
			t.Fatal(err)
		}
		if err := s3Backend.CommitLocalFile(ctx, k, s3Src, meta); err != nil {
			t.Fatalf("s3 commit %s: %v", k, err)
		}
		idx.RecordCommitForTier(k, meta, IndexTierBoth)
		idx.mu.Lock()
		idx.entries[k].LastAccessed = now.Add(-time.Duration(len(keys)-i) * time.Hour).Unix()
		idx.mu.Unlock()
	}

	atomic.StoreInt64(&reg.TotalCacheSize, int64(len(keys)*fileSize))

	demoter := NewHybridDemoter(tiered, idx, reg, cfg)
	t.Cleanup(demoter.Stop)

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, _, _ = demoter.RunDemotionPass(ctx)
	}()
	go func() {
		defer wg.Done()
		<-start
		reg.evictInactiveFiles(3000)
	}()
	close(start)
	wg.Wait()

	remainingObjs, err := local.List(ctx)
	if err != nil {
		t.Fatalf("local.List: %v", err)
	}
	var remainingBytes int64
	for _, o := range remainingObjs {
		remainingBytes += o.Size
	}
	removedCount := int64(len(keys) - len(remainingObjs))

	if got := reg.GetTotalSize(); got != remainingBytes {
		t.Fatalf("TotalCacheSize=%d != remaining on-disk bytes %d (removed=%d)", got, remainingBytes, removedCount)
	}
	if lc := idx.LifecycleStats(); lc.DemotedDiskToS3 != removedCount {
		t.Fatalf("DemotedDiskToS3=%d != removedCount=%d", lc.DemotedDiskToS3, removedCount)
	}
	if diskCount, diskBytes, _, _, _ := idx.StatsByTier(); diskCount != len(remainingObjs) || diskBytes != remainingBytes {
		t.Fatalf("StatsByTier disk=(%d, %d) != remaining (%d, %d)", diskCount, diskBytes, len(remainingObjs), remainingBytes)
	}
}

func TestOverlapDownloadAccountingAndCommitSettlement(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	GlobalConfig = &Config{
		StorageBackend:          "disk",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           100 * 1024,
		MaxProbeBuffers:         1,
		CacheRevalidateInterval: time.Hour,
	}
	GlobalStorage = NewLocalStorageBackend(cacheDir, tmpDir)
	GlobalCacheIndex = nil
	GlobalS3Index = nil
	reg := &CacheRegistry{
		Files:        make(map[string]*FileCacheState),
		Connections:  make(map[string]*ClientConnection),
		FailedProbes: make(map[string]failedProbeEntry),
		probeLRU:     make([]string, 0, 4),
	}
	GlobalRegistry = reg

	// 1. Overlapping wire chunks only account unique bytes; commit settles to exact file size.
	key1 := "overlap.mkv"
	part1 := filepath.Join(cacheDir, key1+".part")
	path1 := filepath.Join(cacheDir, key1)
	if err := os.WriteFile(part1, make([]byte, 1000), 0644); err != nil {
		t.Fatal(err)
	}
	st1 := &FileCacheState{
		Key:              key1,
		URL:              "http://origin/" + key1,
		Path:             path1,
		PartPath:         part1,
		MetaPath:         path1 + ".json",
		TotalSize:        1000,
		TargetTier:       TierDisk,
		DiskMaterialized: true,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
	}
	reg.Files[key1] = st1

	recordDownloadedBytesWithUnique(st1, 600, 600)
	recordDownloadedBytesWithUnique(st1, 600, 400) // 200B overlap
	recordDownloadedBytesWithUnique(st1, 200, 0)   // full duplicate
	if got := atomic.LoadInt64(&st1.TotalBytesDownloaded); got != 1400 {
		t.Fatalf("expected wire TotalBytesDownloaded=1400, got %d", got)
	}
	if got := reg.GetTotalSize(); got != 1000 {
		t.Fatalf("expected unique TotalCacheSize=1000 before commit, got %d", got)
	}

	commitCompletedFile(st1, nil, nil, false, "[Test]")
	if got := atomic.LoadInt64(&st1.AccountedCacheBytes); got != 0 {
		t.Fatalf("expected AccountedCacheBytes=0 after commit, got %d", got)
	}
	if got := reg.GetTotalSize(); got != 1000 {
		t.Fatalf("expected TotalCacheSize=1000 after commit, got %d", got)
	}

	// 2. Mismatched pre-commit AccountedCacheBytes settles to actual committed disk file size.
	key2 := "settle_mismatch.mkv"
	part2 := filepath.Join(cacheDir, key2+".part")
	path2 := filepath.Join(cacheDir, key2)
	if err := os.WriteFile(part2, make([]byte, 750), 0644); err != nil {
		t.Fatal(err)
	}
	st2 := &FileCacheState{
		Key:              key2,
		URL:              "http://origin/" + key2,
		Path:             path2,
		PartPath:         part2,
		MetaPath:         path2 + ".json",
		TotalSize:        750,
		TargetTier:       TierDisk,
		DiskMaterialized: true,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
	}
	reg.Files[key2] = st2
	recordDownloadedBytesWithUnique(st2, 1200, 1200)
	commitCompletedFile(st2, nil, nil, false, "[Test]")
	if got := reg.GetTotalSize(); got != 1750 {
		t.Fatalf("expected TotalCacheSize=1750 (1000+750) after mismatch settlement, got %d", got)
	}

	// 3. Duplicate commit where target file already exists releases AccountedCacheBytes cleanly.
	dupSt := &FileCacheState{
		Key:              key1,
		URL:              "http://origin/" + key1,
		Path:             path1,
		PartPath:         filepath.Join(cacheDir, key1+".dup.part"),
		MetaPath:         path1 + ".json",
		TotalSize:        1000,
		TargetTier:       TierDisk,
		DiskMaterialized: true,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
	}
	reg.Files[key1] = dupSt
	recordDownloadedBytesWithUnique(dupSt, 500, 500)
	if got := reg.GetTotalSize(); got != 2250 {
		t.Fatalf("expected TotalCacheSize=2250 with dup download active, got %d", got)
	}
	commitCompletedFile(dupSt, nil, nil, false, "[Test]")
	if got := atomic.LoadInt64(&dupSt.AccountedCacheBytes); got != 0 {
		t.Fatalf("expected dup AccountedCacheBytes=0 after already-exists commit, got %d", got)
	}
	if got := reg.GetTotalSize(); got != 1750 {
		t.Fatalf("expected TotalCacheSize=1750 after already-exists release, got %d", got)
	}

	// 4. Evicting a probe buffer via RegisterProbeBuffer releases any AccountedCacheBytes.
	p1 := &FileCacheState{Key: "probe1.mkv", PartPath: filepath.Join(tmpDir, "probe1.part"), TargetTier: TierDisk}
	p2 := &FileCacheState{Key: "probe2.mkv", PartPath: filepath.Join(tmpDir, "probe2.part"), TargetTier: TierDisk}
	reg.Files["probe1.mkv"] = p1
	reg.Files["probe2.mkv"] = p2
	recordDownloadedBytesWithUnique(p1, 300, 300)
	reg.RegisterProbeBuffer("probe1.mkv")
	reg.RegisterProbeBuffer("probe2.mkv")
	if got := atomic.LoadInt64(&p1.AccountedCacheBytes); got != 0 {
		t.Fatalf("expected evicted probe AccountedCacheBytes=0, got %d", got)
	}
	if got := reg.GetTotalSize(); got != 1750 {
		t.Fatalf("expected TotalCacheSize=1750 after probe eviction release, got %d", got)
	}
}

func TestReconcileCommittedDiskSizeIfUnchanged(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "reconcile-size-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           100 * 1024,
		CacheMinDiskFreeBytes:   0,
		CacheRevalidateInterval: time.Hour,
	}
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	ctx := context.Background()
	for name, sz := range map[string]int{"one.mkv": 1000, "two.mkv": 2000} {
		src := filepath.Join(tmpDir, name+".src")
		if err := os.WriteFile(src, make([]byte, sz), 0644); err != nil {
			t.Fatal(err)
		}
		if err := local.CommitLocalFile(ctx, name, src, FileMeta{TotalSize: int64(sz), Completed: true}); err != nil {
			t.Fatal(err)
		}
	}
	inFlight := &FileCacheState{Key: "inflight.mkv", TargetTier: TierDisk}
	reg.Files["inflight.mkv"] = inFlight
	reg.AddAccountedDownloadBytes(inFlight, 700)

	// Subtest A: HybridDemoter.RunDemotionPass heals drift while preserving in-flight bytes.
	atomic.StoreInt64(&reg.TotalCacheSize, 400)
	demoter := NewHybridDemoter(tiered, idx, reg, cfg)
	t.Cleanup(demoter.Stop)
	if _, _, err := demoter.RunDemotionPass(ctx); err != nil {
		t.Fatalf("RunDemotionPass: %v", err)
	}
	if got := reg.GetTotalSize(); got != 3700 {
		t.Fatalf("expected HybridDemoter reconcile TotalCacheSize=3700, got %d", got)
	}

	// Subtest B: CacheIndex.ReconcileWithRegistry heals drift while preserving in-flight bytes.
	atomic.StoreInt64(&reg.TotalCacheSize, 100)
	if err := idx.ReconcileWithRegistry(ctx, tiered, reg); err != nil {
		t.Fatalf("ReconcileWithRegistry: %v", err)
	}
	if got := reg.GetTotalSize(); got != 3700 {
		t.Fatalf("expected ReconcileWithRegistry TotalCacheSize=3700, got %d", got)
	}

	// Subtest C: skips reconciliation when a disk commit is active or diskMutationGen changed.
	genBefore := reg.DiskMutationGen()
	reg.BeginDiskCommit()
	if ok := reg.ReconcileCommittedDiskSizeIfUnchanged(genBefore, 9999, nil); ok {
		t.Fatalf("expected reconciliation skipped while disk commit is active")
	}
	reg.EndDiskCommit()
	if ok := reg.ReconcileCommittedDiskSizeIfUnchanged(genBefore, 9999, nil); ok {
		t.Fatalf("expected reconciliation skipped after diskMutationGen changed")
	}
	if got := reg.GetTotalSize(); got != 3700 {
		t.Fatalf("expected TotalCacheSize unchanged at 3700, got %d", got)
	}
}

func TestDashboardSnapshotDoesNotDoubleCountInFlightDiskBytes(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	GlobalConfig = &Config{
		StorageBackend:          "disk",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           100 * 1024,
		CacheMinDiskFreeBytes:   0,
		CacheRevalidateInterval: time.Hour,
	}
	GlobalStorage = NewLocalStorageBackend(cacheDir, tmpDir)
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	GlobalRegistry = reg
	atomic.StoreInt64(&reg.TotalCacheSize, 1000)

	st := &FileCacheState{
		Key:              "live.mkv",
		URL:              "http://origin/live.mkv",
		Path:             filepath.Join(cacheDir, "live.mkv"),
		PartPath:         filepath.Join(cacheDir, "live.mkv.part"),
		TotalSize:        2048,
		TargetTier:       TierDisk,
		DiskMaterialized: true,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
	}
	st.DiskRangeSet.Add(0, 512)
	recordDownloadedBytesWithUnique(st, 512, 512)
	reg.Files["live.mkv"] = st

	snap := collectDashboardSnapshot()
	if snap.Storage.CacheUsedBytes != 1512 {
		t.Fatalf("expected CacheUsedBytes=1512 (no in-flight double-count), got %d", snap.Storage.CacheUsedBytes)
	}

	// Verify currentEffectiveL1CapBytes falls back to CacheIndex diskBytes when TotalCacheSize == 0.
	idx.RecordCommitForTier("indexed.mkv", FileMeta{TotalSize: 4096, Completed: true}, IndexTierDisk)
	atomic.StoreInt64(&reg.TotalCacheSize, 0)
	GlobalConfig.Lock()
	GlobalConfig.CacheMaxBytes = 0
	GlobalConfig.Unlock()
	atomic.StoreUint64(&GlobalDiskFreeBytes, 1000)
	if capB := currentEffectiveL1CapBytes(); capB != 5096 {
		t.Fatalf("expected currentEffectiveL1CapBytes fallback=5096 (4096+1000), got %d", capB)
	}
}

func TestSweepExpiredAndRevalidatorDoNotDoubleDecrement(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	GlobalStorage = local
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	GlobalRegistry = reg
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	// 1. evictCachedFile on a file that was already deleted must not decrement TotalCacheSize.
	atomic.StoreInt64(&reg.TotalCacheSize, 2000)
	evictCachedFile(filepath.Join(cacheDir, "already_gone.mkv"), filepath.Join(cacheDir, "already_gone.mkv.json"))
	if got := reg.GetTotalSize(); got != 2000 {
		t.Fatalf("expected evictCachedFile on missing file to leave TotalCacheSize=2000, got %d", got)
	}

	// 2. Concurrent SweepExpired + evictInactiveFiles on the same expired files must match exact remaining bytes.
	ctx := context.Background()
	oldTime := time.Now().Add(-48 * time.Hour)
	const fileSize = 500
	var keys []string
	for i := 0; i < 12; i++ {
		k := filepath.Base(filepath.Join(cacheDir, "exp_"+string(rune('a'+i))+".mkv"))
		keys = append(keys, k)
		src := filepath.Join(tmpDir, k+".src")
		if err := os.WriteFile(src, make([]byte, fileSize), 0644); err != nil {
			t.Fatal(err)
		}
		meta := FileMeta{
			URL:           "http://origin/" + k,
			TotalSize:     fileSize,
			Completed:     true,
			LastValidated: oldTime.Unix(),
		}
		if err := local.CommitLocalFile(ctx, k, src, meta); err != nil {
			t.Fatal(err)
		}
		idx.RecordCommitForTier(k, meta, IndexTierDisk)
		idx.mu.Lock()
		idx.entries[k].LastAccessed = oldTime.Unix()
		idx.mu.Unlock()
	}
	atomic.StoreInt64(&reg.TotalCacheSize, int64(len(keys)*fileSize))
	GlobalConfig = &Config{
		StorageBackend:          "disk",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           0,
		CacheMinDiskFreeBytes:   0,
		EvictionPolicy:          "lru",
		CacheRevalidateInterval: time.Hour,
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		idx.SweepExpired(ctx, local, reg, 24*time.Hour)
	}()
	go func() {
		defer wg.Done()
		<-start
		reg.evictInactiveFiles(int64(len(keys) * fileSize))
	}()
	close(start)
	wg.Wait()

	remainingObjs, err := local.List(ctx)
	if err != nil {
		t.Fatalf("local.List: %v", err)
	}
	var remainingBytes int64
	for _, o := range remainingObjs {
		remainingBytes += o.Size
	}
	if got := reg.GetTotalSize(); got != remainingBytes {
		t.Fatalf("expected TotalCacheSize=%d matching disk after concurrent sweep+evict, got %d", remainingBytes, got)
	}
}

func TestUnifiedL1Engine_PreEvictDelegatesToDemoterAndFallsBackOnS3Outage(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "unified-l1-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           1000,
		CacheMinDiskFreeBytes:   0,
		EvictionPolicy:          "scored",
		CacheRevalidateInterval: time.Hour,
	}
	hm := NewStorageHealthMonitor(cfg, tiered)
	setGlobalStorageHealth(hm)
	t.Cleanup(func() { hm.Stop() })

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	demoter := NewHybridDemoter(tiered, idx, reg, cfg)
	t.Cleanup(demoter.Stop)

	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx
	setGlobalHybridDemoter(demoter)

	ctx := context.Background()
	seedLocal := func(key string, size int, age time.Duration, tier string) {
		src := filepath.Join(tmpDir, key+".src")
		if err := os.WriteFile(src, make([]byte, size), 0644); err != nil {
			t.Fatal(err)
		}
		meta := FileMeta{
			URL:           "http://origin/" + key,
			TotalSize:     int64(size),
			Completed:     true,
			LastValidated: time.Now().Add(-age).Unix(),
		}
		if err := local.CommitLocalFile(ctx, key, src, meta); err != nil {
			t.Fatal(err)
		}
		if tier == IndexTierBoth {
			s3Src := filepath.Join(tmpDir, key+".s3src")
			if err := os.WriteFile(s3Src, make([]byte, size), 0644); err != nil {
				t.Fatal(err)
			}
			if err := s3Backend.CommitLocalFile(ctx, key, s3Src, meta); err != nil {
				t.Fatal(err)
			}
		}
		idx.RecordCommitForTier(key, meta, tier)
		idx.mu.Lock()
		e := idx.entries[key]
		e.OriginSource = "live"
		e.CreatedAt = time.Now().Add(-age).Unix()
		e.LastAccessed = time.Now().Add(-age).Unix()
		e.LastServedAt = time.Now().Add(-age).Unix()
		e.AccessCount = 1
		if age > time.Hour {
			e.MaxCompletionPct = 95
		} else {
			e.MaxCompletionPct = 20
		}
		idx.mu.Unlock()
	}

	// Subtest A: Healthy hybrid — PreEvict delegates hard deficit to HybridDemoter, uploading to S3 first.
	seedLocal("old_cold.mkv", 600, 10*time.Hour, IndexTierDisk)
	seedLocal("hot_live.mkv", 600, 10*time.Minute, IndexTierDisk)
	atomic.StoreInt64(&reg.TotalCacheSize, 1200)

	reg.PreEvict(0)
	if !waitForPhase1Condition(5*time.Second, func() bool {
		return !FileExists(filepath.Join(cacheDir, "old_cold.mkv")) &&
			idx.GetTier("old_cold.mkv") == IndexTierS3 &&
			reg.GetTotalSize() == 600
	}) {
		t.Fatalf("expected PreEvict delegation to demote old_cold.mkv to S3 (exists=%v, tier=%q, total=%d)",
			FileExists(filepath.Join(cacheDir, "old_cold.mkv")), idx.GetTier("old_cold.mkv"), reg.GetTotalSize())
	}
	if !mockS3.HasObject(bucket, s3Backend.monolithicKey("old_cold.mkv")) {
		t.Fatalf("expected old_cold.mkv uploaded to S3 during delegated hard deficit")
	}

	// Clear local dir for Subtest B: S3 outage fallback preserves soft-protection order.
	_, _ = local.DeleteIfPresent(ctx, "hot_live.mkv")
	idx.Delete("hot_live.mkv")
	idx.Delete("old_cold.mkv")

	seedLocal("both_cold.mkv", 400, 10*time.Hour, IndexTierBoth)
	seedLocal("disk_cold.mkv", 400, 10*time.Hour, IndexTierDisk)
	seedLocal("disk_hot.mkv", 400, 10*time.Minute, IndexTierDisk)
	atomic.StoreInt64(&reg.TotalCacheSize, 1200)

	hm.RecordS3Failure(errors.New("503 down"))
	if IsS3Healthy() {
		t.Fatalf("expected S3 circuit open")
	}

	// Speculative RequestHeadroom (within CACHE_MAX_BYTES=1200, no hard-cap breach) must NOT delete
	// local files during an S3 outage.
	cfg.mu.Lock()
	cfg.CacheMaxBytes = 1200
	cfg.mu.Unlock()
	demoter.mu.Lock()
	demoter.pendingHeadroomBytes = 800
	demoter.mu.Unlock()
	if _, _, err := demoter.RunDemotionPass(ctx); !errors.Is(err, ErrStorageCircuitOpen) {
		t.Fatalf("expected speculative pass to return ErrStorageCircuitOpen when S3 is down, got %v", err)
	}
	for _, k := range []string{"both_cold.mkv", "disk_cold.mkv", "disk_hot.mkv"} {
		if !FileExists(filepath.Join(cacheDir, k)) {
			t.Fatalf("expected speculative pass not to delete %s during S3 outage", k)
		}
	}
	cfg.mu.Lock()
	cfg.CacheMaxBytes = 1000
	cfg.mu.Unlock()

	// Step 1: 400B hard deficit removes already-backed both_cold.mkv first.
	reg.PreEvict(200) // 1200 + 200 - 1000 = 400
	if !waitForPhase1Condition(5*time.Second, func() bool {
		return !FileExists(filepath.Join(cacheDir, "both_cold.mkv")) && reg.GetTotalSize() == 800
	}) {
		t.Fatalf("expected both_cold.mkv evicted first (total=%d)", reg.GetTotalSize())
	}
	if !FileExists(filepath.Join(cacheDir, "disk_cold.mkv")) || !FileExists(filepath.Join(cacheDir, "disk_hot.mkv")) {
		t.Fatalf("expected Disk-only files preserved while Tier=both satisfied deficit")
	}

	// Step 2: Next 400B hard deficit drops cold Disk-only before Band 1A hot_live.
	reg.PreEvict(600) // 800 + 600 - 1000 = 400
	if !waitForPhase1Condition(5*time.Second, func() bool {
		return !FileExists(filepath.Join(cacheDir, "disk_cold.mkv")) && reg.GetTotalSize() == 400
	}) {
		t.Fatalf("expected disk_cold.mkv evicted second (total=%d)", reg.GetTotalSize())
	}
	if !FileExists(filepath.Join(cacheDir, "disk_hot.mkv")) {
		t.Fatalf("expected Band 1A disk_hot.mkv preserved until last resort")
	}

	// Step 3: Final 400B hard deficit evicts Band 1A disk_hot.mkv as a last resort.
	reg.PreEvict(1000) // 400 + 1000 - 1000 = 400
	if !waitForPhase1Condition(5*time.Second, func() bool {
		return !FileExists(filepath.Join(cacheDir, "disk_hot.mkv")) && reg.GetTotalSize() == 0
	}) {
		t.Fatalf("expected Band 1A disk_hot.mkv evicted as last resort (total=%d)", reg.GetTotalSize())
	}
}

func TestUnifiedL1Engine_HardDeficitPreemptsPhase2PrestageAndAbortsMultipart(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "preempt-prestage-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	uploadStarted := make(chan struct{})
	releaseUpload := make(chan struct{})
	var startOnce sync.Once
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(releaseUpload) }) }
	t.Cleanup(releaseAll)
	mockS3.SetRawHook(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPut && r.URL.Query().Get("uploadId") != "" && r.URL.Query().Get("partNumber") != "" {
			startOnce.Do(func() { close(uploadStarted) })
			select {
			case <-r.Context().Done():
			case <-releaseUpload:
			}
			return true
		}
		return false
	})

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           10 * 1024 * 1024,
		CacheMinDiskFreeBytes:   0,
		EvictionPolicy:          "scored",
		CacheRevalidateInterval: time.Hour,
	}
	hm := NewStorageHealthMonitor(cfg, tiered)
	setGlobalStorageHealth(hm)
	t.Cleanup(func() { hm.Stop() })

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	demoter := NewHybridDemoter(tiered, idx, reg, cfg)
	t.Cleanup(demoter.Stop)

	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx
	setGlobalHybridDemoter(demoter)

	ctx := context.Background()
	// Seed a 128KB movie (> 64KB ChunkSize -> multipart upload) so Phase 2 pre-stages immediately.
	src := filepath.Join(tmpDir, "prestage.src")
	if err := os.WriteFile(src, make([]byte, 128*1024), 0644); err != nil {
		t.Fatal(err)
	}
	meta := FileMeta{URL: "http://origin/prestage.mkv", TotalSize: 128 * 1024, Completed: true, LastValidated: time.Now().Add(-2 * time.Hour).Unix()}
	if err := local.CommitLocalFile(ctx, "prestage.mkv", src, meta); err != nil {
		t.Fatal(err)
	}
	idx.RecordCommitForTier("prestage.mkv", meta, IndexTierDisk)
	idx.mu.Lock()
	idx.entries["prestage.mkv"].MediaType = "movie"
	idx.mu.Unlock()

	// Also seed a small Tier=both item so Phase 1 can immediately reclaim the hard deficit after preemption.
	bothSrc := filepath.Join(tmpDir, "both.src")
	_ = os.WriteFile(bothSrc, make([]byte, 1024), 0644)
	bothMeta := FileMeta{URL: "http://origin/both.mkv", TotalSize: 1024, Completed: true, LastValidated: time.Now().Add(-5 * time.Hour).Unix()}
	_ = local.CommitLocalFile(ctx, "both.mkv", bothSrc, bothMeta)
	s3BothSrc := filepath.Join(tmpDir, "both.s3src")
	_ = os.WriteFile(s3BothSrc, make([]byte, 1024), 0644)
	_ = s3Backend.CommitLocalFile(ctx, "both.mkv", s3BothSrc, bothMeta)
	idx.RecordCommitForTier("both.mkv", bothMeta, IndexTierBoth)
	atomic.StoreInt64(&reg.TotalCacheSize, 128*1024+1024)

	passErrCh := make(chan error, 1)
	go func() {
		_, _, err := demoter.RunDemotionPass(ctx)
		passErrCh <- err
	}()

	select {
	case <-uploadStarted:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for Phase 2 multipart upload to start")
	}

	demoter.RequestHardDeficit(1024)

	select {
	case err := <-passErrCh:
		if err != nil {
			t.Fatalf("expected preempted RunDemotionPass to return nil, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for preempted Phase 2 upload to exit")
	}

	if !IsS3Healthy() {
		t.Fatalf("expected S3 circuit breaker to stay healthy after self-preemption")
	}
	if active := mockS3.ActiveUploads(); active != 0 {
		t.Fatalf("expected aborted multipart upload cleanup (ActiveUploads=0), got %d", active)
	}
	if !FileExists(filepath.Join(cacheDir, "prestage.mkv")) {
		t.Fatalf("expected prestage.mkv retained on L1 after preemption")
	}

	// Next pass must immediately reclaim the hard deficit (both.mkv).
	releaseAll()
	mockS3.SetRawHook(nil)
	if !waitForPhase1Condition(5*time.Second, func() bool {
		return !FileExists(filepath.Join(cacheDir, "both.mkv"))
	}) {
		t.Fatalf("expected Phase 1 to reclaim both.mkv after Phase 2 preemption")
	}
}

func TestEvictInactiveFilesCountsConcurrentExternalUnlinkWithoutOverEvicting(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	cfg := &Config{
		StorageBackend:          "disk",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           0,
		CacheMinDiskFreeBytes:   0,
		EvictionPolicy:          "lru",
		CacheRevalidateInterval: time.Hour,
	}
	GlobalConfig = cfg
	GlobalStorage = local
	GlobalRegistry = reg
	GlobalCacheIndex = nil
	GlobalS3Index = nil

	ctx := context.Background()
	now := time.Now()
	for i, k := range []string{"a.mkv", "b.mkv", "c.mkv"} {
		src := filepath.Join(tmpDir, k+".src")
		if err := os.WriteFile(src, make([]byte, 1000), 0644); err != nil {
			t.Fatal(err)
		}
		meta := FileMeta{TotalSize: 1000, Completed: true, LastValidated: now.Add(-time.Duration(3-i) * time.Hour).Unix()}
		if err := local.CommitLocalFile(ctx, k, src, meta); err != nil {
			t.Fatal(err)
		}
	}
	atomic.StoreInt64(&reg.TotalCacheSize, 3000)

	cands, totalBytes, effCap, hasCap, err := scanL1Candidates(ctx, local, cacheDir, nil, reg, cfg, false)
	if err != nil {
		t.Fatalf("scanL1Candidates: %v", err)
	}
	// Simulate a concurrent remover deleting the oldest file (a.mkv) between scan and reclaim.
	if err := os.Remove(filepath.Join(cacheDir, "a.mkv")); err != nil {
		t.Fatal(err)
	}

	res, err := reclaimLocalL1(ctx, l1ReclaimOptions{
		Storage:      local,
		Registry:     reg,
		Config:       cfg,
		EvictContext: EvictCtxL1Evict,
		Urgency:      l1ReclaimHardDeficit,
		BytesToFree:  1000,
		LogPrefix:    "[Test]",
	}, cands, totalBytes, effCap, hasCap)
	if err != nil {
		t.Fatalf("reclaimLocalL1: %v", err)
	}
	if res.RemovedCount != 0 || res.FreedBytes != 0 || res.HasHardShortfall {
		t.Fatalf("expected concurrent external unlink to satisfy deficit without extra eviction, got %+v", res)
	}
	if !FileExists(filepath.Join(cacheDir, "b.mkv")) || !FileExists(filepath.Join(cacheDir, "c.mkv")) {
		t.Fatalf("expected b.mkv and c.mkv untouched (no over-eviction)")
	}
	if got := reg.GetTotalSize(); got != 3000 {
		t.Fatalf("expected TotalCacheSize unchanged at 3000 (external unlink not double-decremented), got %d", got)
	}
}

func TestSweepStaleChunksAbortsStaleMultipartUploads(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "stale-mpu-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}

	reg := &CacheRegistry{
		Files:       map[string]*FileCacheState{"active_reg.mkv": {Key: "active_reg.mkv"}},
		Connections: make(map[string]*ClientConnection),
	}
	demoter := &HybridDemoter{
		activeTransfers: map[string]*ActiveDemotionTransfer{
			"active_demote.mkv": {Key: "active_demote.mkv"},
		},
		cancel: func() {},
	}
	GlobalRegistry = reg
	setGlobalHybridDemoter(demoter)

	ctx := context.Background()
	staleTime := time.Now().Add(-25 * time.Hour)
	freshTime := time.Now().Add(-2 * time.Hour)

	if err := s3Backend.UploadChunk(ctx, "old_chunk.mkv", 0, bytes.NewReader(make([]byte, 16)), 16); err != nil {
		t.Fatal(err)
	}
	mockS3.SetObjectModTime(bucket, "chunks/old_chunk.mkv/chunk_00000.bin", staleTime)

	mockS3.CreateOrphanedUpload(bucket, "vod/orphan_old.mkv", staleTime)
	mockS3.CreateOrphanedUpload(bucket, "vod/recent.mkv", freshTime)
	mockS3.CreateOrphanedUpload(bucket, "vod/active_reg.mkv", staleTime)
	mockS3.CreateOrphanedUpload(bucket, "vod/active_demote.mkv", staleTime)

	swept, err := s3Backend.SweepStaleChunks(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("SweepStaleChunks: %v", err)
	}
	if swept != 2 {
		t.Fatalf("expected 2 swept items (1 stale chunk + 1 aborted upload), got %d", swept)
	}
	if mockS3.HasObject(bucket, "chunks/old_chunk.mkv/chunk_00000.bin") {
		t.Fatalf("expected stale chunk deleted")
	}
	if active := mockS3.ActiveUploads(); active != 3 {
		t.Fatalf("expected 3 protected uploads remaining, got %d", active)
	}
}

func withMockDiskFreeSpace(t *testing.T, fn func(path string) (uint64, error)) {
	t.Helper()
	diskFreeSpaceMu.Lock()
	orig := diskFreeSpaceProvider
	diskFreeSpaceProvider = fn
	diskFreeSpaceMu.Unlock()
	t.Cleanup(func() {
		diskFreeSpaceMu.Lock()
		diskFreeSpaceProvider = orig
		diskFreeSpaceMu.Unlock()
	})
}

func TestReclaimL1ForTmpPressure_InstantTierBothAndDemoterFallback(t *testing.T) {
	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	oldDiskPath := filepath.Join(cacheDir, "diskonly_old.mkv")
	newDiskPath := filepath.Join(cacheDir, "diskonly_new.mkv")

	// Mock freeSpace=500 (< l1Floor=1512, exact deficit 1012 B) until diskonly_old.mkv is demoted, then 1700 (>= 1512).
	withMockDiskFreeSpace(t, func(path string) (uint64, error) {
		if FileExists(oldDiskPath) {
			return 500, nil
		}
		return 1700, nil
	})
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "tmp-reclaim-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           0,
		CacheMinDiskFreeBytes:   1000,
		TmpMinDiskFreeBytes:     1000,
		TmpFileMaxBytes:         512,
		CacheRevalidateInterval: time.Hour,
	}
	SetStorageTopology(&StorageTopology{
		TmpDir:                tmpDir,
		CacheDir:              cacheDir,
		StateDir:              stateDir,
		UsesCacheDir:          true,
		SameFilesystem:        true,
		TmpMountTotalBytes:    100 * 1024 * 1024,
		EffectiveTmpMinFree:   1000,
		EffectiveCacheMinFree: 1512,
	})

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	demoter := NewHybridDemoter(tiered, idx, reg, cfg)
	t.Cleanup(demoter.Stop)

	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx
	setGlobalHybridDemoter(demoter)

	ctx := context.Background()
	now := time.Now()
	seed := func(key string, sz int, onS3 bool, access time.Time) {
		src := filepath.Join(tmpDir, key+".src")
		payload := bytes.Repeat([]byte("R"), sz)
		if err := os.WriteFile(src, payload, 0644); err != nil {
			t.Fatal(err)
		}
		meta := FileMeta{
			URL:           "http://origin/" + key,
			TotalSize:     int64(sz),
			Completed:     true,
			LastValidated: access.Unix(),
		}
		if err := local.CommitLocalFile(ctx, key, src, meta); err != nil {
			t.Fatal(err)
		}
		tier := IndexTierDisk
		if onS3 {
			s3Src := filepath.Join(tmpDir, key+".s3src")
			if err := os.WriteFile(s3Src, payload, 0644); err != nil {
				t.Fatal(err)
			}
			if err := s3Backend.CommitLocalFile(ctx, key, s3Src, meta); err != nil {
				t.Fatal(err)
			}
			tier = IndexTierBoth
		}
		idx.RecordCommitForTier(key, meta, tier)
		idx.mu.Lock()
		if e := idx.entries[key]; e != nil {
			e.LastAccessed = access.Unix()
			e.CreatedAt = access.Unix()
			e.OriginSource = "test"
		}
		idx.mu.Unlock()
	}
	seed("both.mkv", 1000, true, now.Add(-3*time.Hour))
	seed("diskonly_old.mkv", 1200, false, now.Add(-2*time.Hour))
	seed("diskonly_new.mkv", 1200, false, now.Add(-1*time.Hour))
	atomic.StoreInt64(&reg.TotalCacheSize, 3400)

	// Phase 1: synchronous instant reclaim of Tier=="both" copy.
	reclaimed := reg.ReclaimL1ForTmpPressure(1000, false)
	if reclaimed != 1000 {
		t.Fatalf("expected 1000 bytes reclaimed synchronously, got %d", reclaimed)
	}
	if FileExists(filepath.Join(cacheDir, "both.mkv")) {
		t.Fatalf("expected both.mkv removed from L1 disk")
	}
	if !FileExists(oldDiskPath) || !FileExists(newDiskPath) {
		t.Fatalf("expected Disk-only files untouched during Tier=both fast path")
	}
	if got := reg.GetTotalSize(); got != 2400 {
		t.Fatalf("expected TotalCacheSize=2400 after instant reclaim, got %d", got)
	}
	if tier := idx.GetTier("both.mkv"); tier != IndexTierS3 {
		t.Fatalf("expected both.mkv tier=%s, got %s", IndexTierS3, tier)
	}

	// Phase 2: no Tier=="both" left; PreEvict(0) computes exact deficit (1512 - 500 = 1012 B)
	// so HybridDemoter demotes only diskonly_old.mkv (1200 B) and does not over-evict diskonly_new.mkv.
	reg.lastTmpReclaimNano.Store(0)
	reclaimed2 := reg.ReclaimL1ForTmpPressure(1012, true)
	if reclaimed2 != 0 {
		t.Fatalf("expected 0 synchronous bytes reclaimed with only Disk-only files left, got %d", reclaimed2)
	}
	if !waitForPhase1Condition(5*time.Second, func() bool {
		return idx.GetTier("diskonly_old.mkv") == IndexTierS3 && !FileExists(oldDiskPath)
	}) {
		t.Fatalf("expected HybridDemoter fallback to demote diskonly_old.mkv to S3 (tier=%s, exists=%v)",
			idx.GetTier("diskonly_old.mkv"), FileExists(oldDiskPath))
	}
	time.Sleep(150 * time.Millisecond)
	if !FileExists(newDiskPath) || idx.GetTier("diskonly_new.mkv") == IndexTierS3 {
		t.Fatalf("expected diskonly_new.mkv retained on L1 (no 2x over-eviction; tier=%s, exists=%v)",
			idx.GetTier("diskonly_new.mkv"), FileExists(newDiskPath))
	}
}

func TestReclaimL1ForTmpPressure_NoOpOnSeparateFSAndUnhealthyNAS(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           10000,
		CacheMinDiskFreeBytes:   1000,
		TmpMinDiskFreeBytes:     1000,
		TmpFileMaxBytes:         512,
		CacheRevalidateInterval: time.Hour,
	}
	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalConfig = cfg
	GlobalStorage = local
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	src := filepath.Join(tmpDir, "both.mkv.src")
	if err := os.WriteFile(src, bytes.Repeat([]byte("S"), 1000), 0644); err != nil {
		t.Fatal(err)
	}
	noOpMeta := FileMeta{URL: "http://origin/both.mkv", TotalSize: 1000, Completed: true}
	if err := local.CommitLocalFile(context.Background(), "both.mkv", src, noOpMeta); err != nil {
		t.Fatal(err)
	}
	idx.RecordCommitForTier("both.mkv", noOpMeta, IndexTierBoth)
	idx.mu.Lock()
	if e := idx.entries["both.mkv"]; e != nil {
		e.LastAccessed = time.Now().Add(-time.Hour).Unix()
	}
	idx.mu.Unlock()
	atomic.StoreInt64(&reg.TotalCacheSize, 1000)

	// Separate filesystems => strict no-op.
	SetStorageTopology(&StorageTopology{
		TmpDir:         tmpDir,
		CacheDir:       cacheDir,
		StateDir:       stateDir,
		UsesCacheDir:   true,
		SameFilesystem: false,
	})
	if got := reg.ReclaimL1ForTmpPressure(1000, true); got != 0 {
		t.Fatalf("expected 0 reclaimed on separate FS, got %d", got)
	}
	if !FileExists(filepath.Join(cacheDir, "both.mkv")) {
		t.Fatalf("expected both.mkv untouched on separate FS")
	}

	// Shared FS with unhealthy NAS => strict no-op.
	SetStorageTopology(&StorageTopology{
		TmpDir:         tmpDir,
		CacheDir:       cacheDir,
		StateDir:       stateDir,
		UsesCacheDir:   true,
		SameFilesystem: true,
	})
	hm := NewStorageHealthMonitor(cfg, local)
	t.Cleanup(hm.Stop)
	setGlobalStorageHealth(hm)
	hm.RecordNASFailure(errors.New("ESTALE"))

	if got := reg.ReclaimL1ForTmpPressure(1000, true); got != 0 {
		t.Fatalf("expected 0 reclaimed with unhealthy NAS, got %d", got)
	}
	if !FileExists(filepath.Join(cacheDir, "both.mkv")) {
		t.Fatalf("expected both.mkv untouched with unhealthy NAS")
	}
}

func TestScratchChunkManager_UnblocksOnSharedFSByReclaimingL1(t *testing.T) {
	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	bothPath := filepath.Join(cacheDir, "both.mkv")

	// Simulate free space below osReserve (1000) until both.mkv is unlinked, then above l1Floor (1512).
	withMockDiskFreeSpace(t, func(path string) (uint64, error) {
		if FileExists(bothPath) {
			return 500, nil
		}
		return 2000, nil
	})
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "tmp-unblock-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           10000,
		CacheMinDiskFreeBytes:   1000,
		TmpMinDiskFreeBytes:     1000,
		TmpFileMaxBytes:         512,
		CacheRevalidateInterval: time.Hour,
	}
	SetStorageTopology(&StorageTopology{
		TmpDir:                tmpDir,
		CacheDir:              cacheDir,
		StateDir:              stateDir,
		UsesCacheDir:          true,
		SameFilesystem:        true,
		TmpMountTotalBytes:    100 * 1024 * 1024,
		EffectiveTmpMinFree:   1000,
		EffectiveCacheMinFree: 1512,
	})

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	ctx := context.Background()
	payload := bytes.Repeat([]byte("U"), 1000)
	src := filepath.Join(tmpDir, "both.mkv.src")
	if err := os.WriteFile(src, payload, 0644); err != nil {
		t.Fatal(err)
	}
	meta := FileMeta{URL: "http://origin/both.mkv", TotalSize: 1000, Completed: true, LastValidated: time.Now().Add(-time.Hour).Unix()}
	if err := local.CommitLocalFile(ctx, "both.mkv", src, meta); err != nil {
		t.Fatal(err)
	}
	s3Src := filepath.Join(tmpDir, "both.mkv.s3src")
	if err := os.WriteFile(s3Src, payload, 0644); err != nil {
		t.Fatal(err)
	}
	if err := s3Backend.CommitLocalFile(ctx, "both.mkv", s3Src, meta); err != nil {
		t.Fatal(err)
	}
	idx.RecordCommitForTier("both.mkv", meta, IndexTierBoth)
	idx.mu.Lock()
	if e := idx.entries["both.mkv"]; e != nil {
		e.LastAccessed = time.Now().Add(-time.Hour).Unix()
		e.CreatedAt = time.Now().Add(-time.Hour).Unix()
	}
	idx.mu.Unlock()
	atomic.StoreInt64(&reg.TotalCacheSize, 1000)

	partPath := filepath.Join(tmpDir, "active.mkv.part")
	state := &FileCacheState{
		Key:               "active.mkv",
		URL:               "http://origin/active.mkv",
		Path:              filepath.Join(cacheDir, "active.mkv"),
		PartPath:          partPath,
		MetaPath:          partPath + ".json",
		TotalSize:         128 * 1024,
		RangeSet:          NewRangeSet(),
		DiskRangeSet:      NewRangeSet(),
		Clients:           make(map[string]chan struct{}),
		TargetTier:        TierS3,
		UseScratchManager: true,
	}
	cm := NewScratchChunkManager(state, s3Backend, 64*1024)
	t.Cleanup(cm.Close)

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := cm.WaitScratchBudgetForOffset(waitCtx, 0, false); err != nil {
		t.Fatalf("expected WaitScratchBudgetForOffset to unblock after reclaiming L1, got %v", err)
	}
	if FileExists(bothPath) {
		t.Fatalf("expected both.mkv unlinked from L1 to unblock TMP")
	}
	if got := reg.GetTotalSize(); got != 0 {
		t.Fatalf("expected TotalCacheSize=0 after reclaim, got %d", got)
	}
	if tier := idx.GetTier("both.mkv"); tier != IndexTierS3 {
		t.Fatalf("expected both.mkv tier=%s, got %s", IndexTierS3, tier)
	}
}

func TestHasScratchBudgetForOffset_ProactivelyReclaimsL1InCushion(t *testing.T) {
	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	bothPath := filepath.Join(cacheDir, "both.mkv")

	// freeSpace=1200 sits inside [osReserve=1000, l1Floor=1512) so diskOK is true while L1 is under pressure.
	withMockDiskFreeSpace(t, func(path string) (uint64, error) {
		return 1200, nil
	})
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "cushion-proactive-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           10000,
		CacheMinDiskFreeBytes:   1000,
		TmpMinDiskFreeBytes:     1000,
		TmpFileMaxBytes:         512,
		CacheRevalidateInterval: time.Hour,
	}
	SetStorageTopology(&StorageTopology{
		TmpDir:                tmpDir,
		CacheDir:              cacheDir,
		StateDir:              stateDir,
		UsesCacheDir:          true,
		SameFilesystem:        true,
		TmpMountTotalBytes:    100 * 1024 * 1024,
		EffectiveTmpMinFree:   1000,
		EffectiveCacheMinFree: 1512,
	})

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	ctx := context.Background()
	payload := bytes.Repeat([]byte("P"), 1000)
	src := filepath.Join(tmpDir, "both.mkv.src")
	if err := os.WriteFile(src, payload, 0644); err != nil {
		t.Fatal(err)
	}
	meta := FileMeta{URL: "http://origin/both.mkv", TotalSize: 1000, Completed: true, LastValidated: time.Now().Add(-time.Hour).Unix()}
	if err := local.CommitLocalFile(ctx, "both.mkv", src, meta); err != nil {
		t.Fatal(err)
	}
	s3Src := filepath.Join(tmpDir, "both.mkv.s3src")
	if err := os.WriteFile(s3Src, payload, 0644); err != nil {
		t.Fatal(err)
	}
	if err := s3Backend.CommitLocalFile(ctx, "both.mkv", s3Src, meta); err != nil {
		t.Fatal(err)
	}
	idx.RecordCommitForTier("both.mkv", meta, IndexTierBoth)
	idx.mu.Lock()
	if e := idx.entries["both.mkv"]; e != nil {
		e.LastAccessed = time.Now().Add(-time.Hour).Unix()
		e.CreatedAt = time.Now().Add(-time.Hour).Unix()
	}
	idx.mu.Unlock()
	atomic.StoreInt64(&reg.TotalCacheSize, 1000)

	partPath := filepath.Join(tmpDir, "active.mkv.part")
	state := &FileCacheState{
		Key:               "active.mkv",
		URL:               "http://origin/active.mkv",
		Path:              filepath.Join(cacheDir, "active.mkv"),
		PartPath:          partPath,
		MetaPath:          partPath + ".json",
		TotalSize:         128 * 1024,
		RangeSet:          NewRangeSet(),
		DiskRangeSet:      NewRangeSet(),
		Clients:           make(map[string]chan struct{}),
		TargetTier:        TierS3,
		UseScratchManager: true,
	}
	cm := NewScratchChunkManager(state, s3Backend, 64*1024)
	t.Cleanup(cm.Close)

	if !cm.HasScratchBudgetForOffset(0, false) {
		t.Fatalf("expected HasScratchBudgetForOffset to return true while in cushion")
	}
	if FileExists(bothPath) {
		t.Fatalf("expected proactive reclaim in HasScratchBudgetForOffset to unlink both.mkv")
	}
	if got := reg.GetTotalSize(); got != 0 {
		t.Fatalf("expected TotalCacheSize=0 after proactive reclaim, got %d", got)
	}
	if tier := idx.GetTier("both.mkv"); tier != IndexTierS3 {
		t.Fatalf("expected both.mkv tier=%s, got %s", IndexTierS3, tier)
	}
}

func TestReclaimLocalL1_ContextCancelDoesNotDeleteUnbackedFile(t *testing.T) {
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "cancel-safe-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	uploadStarted := make(chan struct{}, 1)
	mockS3.SetRawHook(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPut {
			select {
			case uploadStarted <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-releaseCh:
			}
			return true
		}
		return false
	})
	t.Cleanup(func() {
		release()
		mockS3.SetRawHook(nil)
	})

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           0,
		CacheMinDiskFreeBytes:   0,
		CacheRevalidateInterval: time.Hour,
	}
	hm := NewStorageHealthMonitor(cfg, tiered)
	t.Cleanup(hm.Stop)
	setGlobalStorageHealth(hm)

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	src := filepath.Join(tmpDir, "diskonly.mkv.src")
	if err := os.WriteFile(src, bytes.Repeat([]byte("C"), 1000), 0644); err != nil {
		t.Fatal(err)
	}
	meta := FileMeta{URL: "http://origin/diskonly.mkv", TotalSize: 1000, Completed: true, LastValidated: time.Now().Add(-time.Hour).Unix()}
	if err := local.CommitLocalFile(context.Background(), "diskonly.mkv", src, meta); err != nil {
		t.Fatal(err)
	}
	idx.RecordCommitForTier("diskonly.mkv", meta, IndexTierDisk)
	atomic.StoreInt64(&reg.TotalCacheSize, 1000)

	cands, totalBytes, effCap, hasCap, err := scanL1Candidates(context.Background(), tiered, cacheDir, idx, reg, cfg, false)
	if err != nil {
		t.Fatalf("scanL1Candidates: %v", err)
	}

	opCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, rerr := reclaimLocalL1(opCtx, l1ReclaimOptions{
			Storage:      tiered,
			Index:        idx,
			Registry:     reg,
			Config:       cfg,
			EvictContext: EvictCtxL1Demote,
			Urgency:      l1ReclaimHardDeficit,
			BytesToFree:  1000,
			LogPrefix:    "[TestCancel]",
		}, cands, totalBytes, effCap, hasCap)
		errCh <- rerr
	}()

	select {
	case <-uploadStarted:
	case <-time.After(3 * time.Second):
		cancel()
		release()
		t.Fatal("timed out waiting for S3 upload to start")
	}
	cancel()
	release()

	if rerr := <-errCh; !errors.Is(rerr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", rerr)
	}
	if !FileExists(filepath.Join(cacheDir, "diskonly.mkv")) {
		t.Fatalf("expected un-backed local L1 file retained when context canceled mid-upload")
	}
	if got := reg.GetTotalSize(); got != 1000 {
		t.Fatalf("expected TotalCacheSize unchanged at 1000, got %d", got)
	}
	if !IsS3Healthy() {
		t.Fatalf("expected S3 health NOT tripped by context cancellation")
	}
}

func TestHybridDemoter_S3OutageHardCapStillEvictsWithoutExplicitDeficit(t *testing.T) {
	withMockDiskFreeSpace(t, func(path string) (uint64, error) {
		return 100000, nil
	})
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	const bucket = "outage-hardcap-bucket"
	mockS3 := NewMockS3Server(bucket)
	t.Cleanup(mockS3.Close)

	base := t.TempDir()
	cacheDir := filepath.Join(base, "cache")
	tmpDir := filepath.Join(base, "tmp")
	stateDir := filepath.Join(base, "state")
	for _, d := range []string{cacheDir, tmpDir, stateDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	local := NewLocalStorageBackend(cacheDir, tmpDir)
	s3Backend, err := NewS3StorageBackend(S3Config{
		Bucket:       bucket,
		Endpoint:     mockS3.URL(),
		Region:       "us-east-1",
		AccessKey:    "ak",
		SecretKey:    "sk",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    64 * 1024,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend: %v", err)
	}
	tiered := NewTieredStorageBackend(local, s3Backend)
	cfg := &Config{
		StorageBackend:          "hybrid",
		CacheDir:                cacheDir,
		TmpDir:                  tmpDir,
		StateDir:                stateDir,
		CacheMaxBytes:           1500,
		CacheMinDiskFreeBytes:   0,
		TmpMinDiskFreeBytes:     0,
		TmpFileMaxBytes:         512,
		CacheRevalidateInterval: time.Hour,
	}
	hm := NewStorageHealthMonitor(cfg, tiered)
	t.Cleanup(hm.Stop)
	setGlobalStorageHealth(hm)
	hm.RecordS3Failure(errors.New("503 down"))

	reg := &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	demoter := NewHybridDemoter(tiered, idx, reg, cfg)
	t.Cleanup(demoter.Stop)

	GlobalConfig = cfg
	GlobalStorage = tiered
	GlobalRegistry = reg
	GlobalCacheIndex = idx
	GlobalS3Index = idx
	setGlobalHybridDemoter(demoter)

	ctx := context.Background()
	now := time.Now()
	for i, k := range []string{"old.mkv", "new.mkv"} {
		src := filepath.Join(tmpDir, k+".src")
		if err := os.WriteFile(src, bytes.Repeat([]byte("O"), 1000), 0644); err != nil {
			t.Fatal(err)
		}
		at := now.Add(-time.Duration(2-i) * time.Hour)
		meta := FileMeta{URL: "http://origin/" + k, TotalSize: 1000, Completed: true, LastValidated: at.Unix()}
		if err := local.CommitLocalFile(ctx, k, src, meta); err != nil {
			t.Fatal(err)
		}
		idx.RecordCommitForTier(k, meta, IndexTierDisk)
		idx.mu.Lock()
		if e := idx.entries[k]; e != nil {
			e.LastAccessed = at.Unix()
			e.CreatedAt = at.Unix()
		}
		idx.mu.Unlock()
	}
	atomic.StoreInt64(&reg.TotalCacheSize, 2000)

	removed, freed, err := demoter.RunDemotionPass(ctx)
	if err != nil {
		t.Fatalf("expected RunDemotionPass to enforce hard cap during S3 outage without error, got %v", err)
	}
	if removed != 1 || freed != 1000 {
		t.Fatalf("expected 1 file (1000 B) evicted locally, got removed=%d freed=%d", removed, freed)
	}
	if FileExists(filepath.Join(cacheDir, "old.mkv")) || !FileExists(filepath.Join(cacheDir, "new.mkv")) {
		t.Fatalf("expected old.mkv evicted and new.mkv retained")
	}
	if got := reg.GetTotalSize(); got != 1000 {
		t.Fatalf("expected TotalCacheSize=1000, got %d", got)
	}
}

func TestPreEvict_HybridDoesNotDropConcurrentIncomingSize(t *testing.T) {
	withMockDiskFreeSpace(t, func(path string) (uint64, error) {
		return 100000, nil
	})
	saveAndRestorePhase1Globals(t)
	clearPhase0ConfigEnv(t)

	cfg := &Config{
		StorageBackend:        "hybrid",
		CacheDir:              t.TempDir(),
		TmpDir:                t.TempDir(),
		CacheMaxBytes:         5000,
		CacheMinDiskFreeBytes: 0,
		TmpMinDiskFreeBytes:   0,
		TmpFileMaxBytes:       512,
	}
	reg := &CacheRegistry{
		Files:          make(map[string]*FileCacheState),
		Connections:    make(map[string]*ClientConnection),
		TotalCacheSize: 3000,
		Evicting:       true, // simulate overlapping PreEvict call
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	demoter := &HybridDemoter{
		registry:  reg,
		triggerCh: make(chan struct{}, 1),
		ctx:       ctx,
		cancel:    cancel,
	}
	GlobalConfig = cfg
	GlobalRegistry = reg
	setGlobalHybridDemoter(demoter)

	reg.PreEvict(4000)

	demoter.mu.Lock()
	gotDeficit := demoter.pendingDeficitBytes
	demoter.mu.Unlock()
	if gotDeficit != 2000 {
		t.Fatalf("expected hybrid PreEvict to delegate deficit 2000 even while Evicting=true, got %d", gotDeficit)
	}

	// Verify idle-probe byte accounting releases cleanly without leaking TotalCacheSize.
	probeState := &FileCacheState{Key: "probe.mkv", TargetTier: TierDisk}
	reg.AddAccountedDownloadBytes(probeState, 750)
	if got := reg.GetTotalSize(); got != 3750 {
		t.Fatalf("expected TotalCacheSize=3750 after probe download, got %d", got)
	}
	releaseAccountedCacheBytes(probeState)
	if got := reg.GetTotalSize(); got != 3000 {
		t.Fatalf("expected TotalCacheSize=3000 after probe release, got %d", got)
	}
}
