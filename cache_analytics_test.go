package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func saveAndRestoreAnalyticsGlobals(t *testing.T) {
	t.Helper()
	oldCfg := GlobalConfig
	oldIdx := GlobalCacheIndex
	oldS3Idx := GlobalS3Index
	oldReg := GlobalRegistry
	oldStorage := GlobalStorage
	oldMeta := GlobalVODMetadataCache
	oldAnalytics := getCacheAnalytics()

	t.Cleanup(func() {
		if cur := getCacheAnalytics(); cur != nil && cur != oldAnalytics {
			setGlobalCacheAnalytics(oldAnalytics)
		} else {
			cacheAnalyticsMu.Lock()
			globalCacheAnalytics = oldAnalytics
			cacheAnalyticsMu.Unlock()
		}
		if GlobalCacheIndex != nil && GlobalCacheIndex != oldIdx {
			GlobalCacheIndex.Stop()
		}
		if GlobalRegistry != nil && GlobalRegistry != oldReg {
			GlobalRegistry.Stop()
		}
		GlobalConfig = oldCfg
		GlobalCacheIndex = oldIdx
		GlobalS3Index = oldS3Idx
		GlobalRegistry = oldReg
		GlobalStorage = oldStorage
		GlobalVODMetadataCache = oldMeta
	})
}

func TestCacheAnalytics_PersistenceReloadCorruptAnd90DayRollups(t *testing.T) {
	stateDir := t.TempDir()
	base := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	curNow := base

	ca := newCacheAnalyticsWithClock(stateDir, 0, func() time.Time { return curNow })
	defer ca.Stop()

	// Day -95 (will be pruned past 90-day retention)
	curNow = base.AddDate(0, 0, -95)
	ca.RecordCommit("old95.mkv", FileMeta{TotalSize: 1000}, IndexTierDisk, "live", VODMetadata{Title: "Old 95"})
	ca.RecordTransferDelta(1000, 3000, 0)
	if err := ca.Flush(); err != nil {
		t.Fatalf("flush -95: %v", err)
	}

	// Day -20 (outside 7d, inside 30d and all_time)
	curNow = base.AddDate(0, 0, -20)
	ca.RecordCommit("day20.mkv", FileMeta{TotalSize: 2000}, IndexTierS3, "prehydrate", VODMetadata{Title: "Day 20"})
	ca.RecordTransferDelta(2000, 0, 4000)
	ca.RecordAbandon("abort20.mkv", "live", 500, VODMetadata{Title: "Aborted 20"})
	if err := ca.Flush(); err != nil {
		t.Fatalf("flush -20: %v", err)
	}

	// Day -2 (inside 7d and 30d)
	curNow = base.AddDate(0, 0, -2)
	ca.RecordCommit("day2.mkv", FileMeta{TotalSize: 4000}, IndexTierDisk, "live", VODMetadata{Title: "Day 2"})
	ca.RecordTransferDelta(4000, 12000, 0)
	if err := ca.Flush(); err != nil {
		t.Fatalf("flush -2: %v", err)
	}

	// Day 0 (base)
	curNow = base
	ca.mu.Lock()
	ca.pruneRollupsLocked(curNow)
	ca.dirty = true
	ca.mu.Unlock()
	if err := ca.Flush(); err != nil {
		t.Fatalf("flush base: %v", err)
	}
	ca.Stop()

	// Reload from disk and assert window rollups + 90d pruning
	ca2 := newCacheAnalyticsWithClock(stateDir, 0, func() time.Time { return base })
	defer ca2.Stop()

	resp := ca2.BuildAnalyticsResponse(nil, "all")
	if resp.SchemaVersion != 1 {
		t.Fatalf("expected schema_version=1, got %d", resp.SchemaVersion)
	}
	for _, d := range resp.Windows.DailySeries {
		if d.Date == base.AddDate(0, 0, -95).Format("2006-01-02") {
			t.Fatalf("expected day -95 rollup to be pruned after 90 days, found %+v", d)
		}
	}
	if resp.Windows.Window7d.BytesDownloaded != 4000 || resp.Windows.Window7d.BytesServedDisk != 12000 || resp.Windows.Window7d.Ratio != 3.0 {
		t.Fatalf("unexpected 7d window stats: %+v", resp.Windows.Window7d)
	}
	if resp.Windows.Window30d.BytesDownloaded != 6000 || resp.Windows.Window30d.BytesServedTotal != 16000 || resp.Windows.Window30d.UncommittedOriginBytes != 500 || resp.Windows.Window30d.Abandons != 1 {
		t.Fatalf("unexpected 30d window stats: %+v", resp.Windows.Window30d)
	}
	if resp.Windows.AllTime.BytesDownloaded != 7000 || resp.Windows.AllTime.BytesServedTotal != 19000 || resp.Windows.AllTime.Prehydrates != 1 || resp.Windows.AllTime.Commits != 3 {
		t.Fatalf("unexpected all_time window stats: %+v", resp.Windows.AllTime)
	}
	sum := ca2.SummarySnapshot()
	if sum.Ratio7d != 3.0 || sum.CommitsTotal != 3 || sum.UncommittedOriginBytes != 500 {
		t.Fatalf("unexpected summary snapshot: %+v", sum)
	}

	// Corrupt JSON recovery
	corruptDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(corruptDir, "cache_analytics.json"), []byte("{not valid json"), 0644); err != nil {
		t.Fatal(err)
	}
	caCorrupt := NewCacheAnalytics(corruptDir, 0)
	defer caCorrupt.Stop()
	corruptResp := caCorrupt.BuildAnalyticsResponse(nil, "all")
	if corruptResp.SchemaVersion != 1 || corruptResp.Windows.AllTime.Commits != 0 {
		t.Fatalf("expected corrupt file to reset cleanly, got %+v", corruptResp.Windows.AllTime)
	}
}

func TestCacheAnalytics_OutcomesPrehydrationROIAndAgePercentiles(t *testing.T) {
	base := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	ca := NewCacheAnalytics(t.TempDir(), 0)
	ca.nowFn = func() time.Time { return base }
	defer ca.Stop()

	ca.RecordCommit("pre1.mkv", FileMeta{TotalSize: 1000}, IndexTierDisk, "prehydrate", VODMetadata{Title: "Pre Unwatched"})
	ca.RecordCommit("pre2.mkv", FileMeta{TotalSize: 2000}, IndexTierDisk, "prehydrate", VODMetadata{Title: "Pre Watched"})

	// 1. Never watched prehydrate (age 2h)
	ca.RecordEviction(CacheIndexEntry{
		Key:          "pre1.mkv",
		Tier:         IndexTierDisk,
		Size:         1000,
		CreatedAt:    base.Add(-2 * time.Hour).Unix(),
		OriginSource: "prehydrate",
		AccessCount:  0,
		MediaType:    "series",
	}, "l1_capacity", 10)

	// 2. Abandoned prehydrate (<25% completion, age 12h)
	ca.RecordEviction(CacheIndexEntry{
		Key:              "pre2.mkv",
		Tier:             IndexTierDisk,
		Size:             2000,
		CreatedAt:        base.Add(-12 * time.Hour).Unix(),
		OriginSource:     "prehydrate",
		AccessCount:      1,
		MaxCompletionPct: 12,
		MediaType:        "series",
	}, "l1_capacity", 20)

	// 3. One-and-done live (>=25% completion, age 48h)
	ca.RecordEviction(CacheIndexEntry{
		Key:              "live1.mkv",
		Tier:             IndexTierS3,
		Size:             4000,
		CreatedAt:        base.Add(-48 * time.Hour).Unix(),
		OriginSource:     "live",
		AccessCount:      1,
		MaxCompletionPct: 85,
		MediaType:        "movie",
		ReleaseYear:      2026,
	}, "s3_capacity", 55)

	// 4. Multi-hit live (age 800h)
	ca.RecordEviction(CacheIndexEntry{
		Key:              "live2.mkv",
		Tier:             IndexTierS3,
		Size:             8000,
		CreatedAt:        base.Add(-800 * time.Hour).Unix(),
		OriginSource:     "live",
		AccessCount:      4,
		MaxCompletionPct: 100,
		MediaType:        "movie",
		ReleaseYear:      2005,
	}, "idle_ttl", 90)

	resp := ca.BuildAnalyticsResponse(nil, "all")
	out := resp.Lifecycle.EvictionOutcomes
	if out.NeverWatched.Count != 1 || out.NeverWatched.Bytes != 1000 ||
		out.Abandoned.Count != 1 || out.Abandoned.Bytes != 2000 ||
		out.OneAndDone.Count != 1 || out.OneAndDone.Bytes != 4000 ||
		out.MultiHit.Count != 1 || out.MultiHit.Bytes != 8000 {
		t.Fatalf("unexpected eviction outcomes: %+v", out)
	}

	roi := resp.Lifecycle.PrehydrationROI
	if roi.CommittedCount != 2 || roi.EvictedWatchedCount != 1 || roi.EvictedUnwatchedCount != 1 || roi.WatchedRatePct != 50 {
		t.Fatalf("unexpected prehydration ROI: %+v", roi)
	}

	age := resp.Lifecycle.AgeAtEviction
	if age.Buckets["<6h"].Count != 1 || age.Buckets["6-24h"].Count != 1 || age.Buckets["1-3d"].Count != 1 || age.Buckets[">30d"].Count != 1 {
		t.Fatalf("unexpected age buckets: %+v", age.Buckets)
	}
	// Sorted ages: [2, 12, 48, 800]. nearestRank 50% -> index 1 (12), 90% -> index 3 (800), avg=215.5, max=800
	if age.P50Hours != 12 || age.P90Hours != 800 || age.MaxHours != 800 || age.AvgHours != 215.5 {
		t.Fatalf("unexpected age percentiles: p50=%.1f p90=%.1f avg=%.1f max=%.1f", age.P50Hours, age.P90Hours, age.AvgHours, age.MaxHours)
	}
	if resp.Lifecycle.EvictedByEra["new (<1y)"].Count != 1 || resp.Lifecycle.EvictedByEra["classic (>10y)"].Count != 1 {
		t.Fatalf("unexpected evicted release eras: %+v", resp.Lifecycle.EvictedByEra)
	}
}

func TestCacheAnalytics_GhostCacheRemissCapAndNoDemotionGhost(t *testing.T) {
	base := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	cur := base
	ca := NewCacheAnalytics(t.TempDir(), 0)
	ca.nowFn = func() time.Time { return cur }
	defer ca.Stop()

	// Demotion must NOT insert into Ghost Cache
	ca.RecordDemotion(CacheIndexEntry{
		Key:       "demoted.mkv",
		Tier:      IndexTierDisk,
		Size:      12345,
		MediaType: "movie",
		Title:     "Demoted Movie",
	}, IndexTierDisk, IndexTierS3, "hybrid_demote")
	if ca.CheckAndRecordRemiss("demoted.mkv", "", "", 0) {
		t.Fatal("did not expect demoted item to trigger Ghost Cache re-miss")
	}

	// Eviction inserts into Ghost Cache and pops idempotently on first miss
	ca.RecordEviction(CacheIndexEntry{
		Key:              "evicted.mkv",
		Tier:             IndexTierDisk,
		Size:             50000,
		CreatedAt:        base.Add(-2 * time.Hour).Unix(),
		MediaType:        "movie",
		Title:            "Regret Movie",
		AccessCount:      2,
		MaxCompletionPct: 90,
	}, "l1_capacity", 82)

	cur = base.Add(3 * time.Hour)
	if !ca.CheckAndRecordRemiss("evicted.mkv", "", "", 0) {
		t.Fatal("expected evicted item to match Ghost Cache re-miss")
	}
	if ca.CheckAndRecordRemiss("evicted.mkv", "", "", 0) {
		t.Fatal("expected second CheckAndRecordRemiss call on popped item to return false")
	}

	// Test Ghost Cache cap pruning (maxGhostCacheEntries = 3000)
	for i := 0; i < maxGhostCacheEntries+5; i++ {
		cur = base.Add(4*time.Hour + time.Duration(i)*time.Second)
		ca.RecordEviction(CacheIndexEntry{
			Key:       fmt.Sprintf("cap_%04d.mkv", i),
			Tier:      IndexTierS3,
			Size:      1024,
			CreatedAt: base.Unix(),
		}, "s3_capacity", 0)
	}
	resp := ca.BuildAnalyticsResponse(nil, "all")
	if resp.Remiss.GhostCacheEntries != maxGhostCacheEntries {
		t.Fatalf("expected ghost cache capped at %d, got %d", maxGhostCacheEntries, resp.Remiss.GhostCacheEntries)
	}
	if ca.CheckAndRecordRemiss("cap_0000.mkv", "", "", 0) {
		t.Fatal("expected oldest ghost entry cap_0000.mkv to be pruned")
	}
	if !ca.CheckAndRecordRemiss(fmt.Sprintf("cap_%04d.mkv", maxGhostCacheEntries+4), "", "", 0) {
		t.Fatal("expected newest ghost entry to remain in Ghost Cache")
	}
	if resp.Remiss.Count24h != 1 || resp.Remiss.Bytes24h != 50000 || resp.Remiss.ShadowTop25Count != 1 {
		t.Fatalf("unexpected remiss stats: %+v", resp.Remiss)
	}
}

func TestCacheAnalytics_RotatedJSONLAndZeroURLLeak(t *testing.T) {
	stateDir := t.TempDir()
	secretURL := "http://xc-secret.example/movie/user99/passSecret99/12345.mkv"

	// Small max size (600 bytes) to guarantee rotation across events
	ca := NewCacheAnalytics(stateDir, 600)
	for i := 0; i < 12; i++ {
		ca.RecordCommit(fmt.Sprintf("item_%02d.mkv", i), FileMeta{URL: secretURL, TotalSize: 102400}, IndexTierDisk, "live", VODMetadata{
			Title:     fmt.Sprintf("Movie Title %02d", i),
			MediaType: "movie",
			Year:      2024,
			Quality:   "1080p",
		})
		ca.RecordPlaybackEnd(fmt.Sprintf("item_%02d.mkv", i), IndexTierDisk, 102400, 90000, 88.5, VODMetadata{
			Title:     fmt.Sprintf("Movie Title %02d", i),
			MediaType: "movie",
		}, true)
		ca.RecordEviction(CacheIndexEntry{
			Key:              fmt.Sprintf("item_%02d.mkv", i),
			URL:              secretURL,
			Tier:             IndexTierDisk,
			Size:             102400,
			AccessCount:      1,
			MaxCompletionPct: 88.5,
			MediaType:        "movie",
			Title:            fmt.Sprintf("Movie Title %02d", i),
		}, "l1_capacity", 0)
	}
	// Drain writer loop and stop cleanly
	ca.Stop()

	mainLog := filepath.Join(stateDir, "cache_events.jsonl")
	rotLog := mainLog + ".1"
	mainBytes, err := os.ReadFile(mainLog)
	if err != nil || len(mainBytes) == 0 {
		t.Fatalf("expected non-empty %s, err=%v", mainLog, err)
	}
	rotBytes, err := os.ReadFile(rotLog)
	if err != nil || len(rotBytes) == 0 {
		t.Fatalf("expected rotated ledger %s, err=%v", rotLog, err)
	}
	if snapBytes, err := os.ReadFile(filepath.Join(stateDir, "cache_analytics.json")); err == nil {
		if strings.Contains(string(snapBytes), "passSecret99") || strings.Contains(string(snapBytes), "xc-secret.example") {
			t.Fatalf("secret URL leaked into cache_analytics.json")
		}
	}
	combined := string(mainBytes) + string(rotBytes)
	if strings.Contains(combined, "passSecret99") || strings.Contains(combined, "xc-secret.example") {
		t.Fatalf("secret URL leaked into JSONL event ledger")
	}
}

func TestCacheAnalytics_HTTPEndpointsAndReset(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)

	stateDir := t.TempDir()
	GlobalConfig = &Config{
		StateDir:              stateDir,
		StorageBackend:        "hybrid",
		CacheDir:              t.TempDir(),
		TmpDir:                t.TempDir(),
		CacheEventLogMaxBytes: 1024 * 1024,
		S3Config:              S3Config{Bucket: "test-bucket", MaxBytes: 10 * 1024 * 1024},
	}
	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	idx.RecordCommitWithContext("movie_disk.mkv", FileMeta{TotalSize: 2 * 1024 * 1024 * 1024, Completed: true}, IndexTierDisk, "live", VODMetadata{
		Title:     "Dune (2025)",
		MediaType: "movie",
		Year:      2025,
	}, 4, []string{"v1", "v2"})
	idx.RecordTransferBytesForTier("movie_disk.mkv", IndexTierDisk, 1000, 4000)

	idx.RecordCommitWithContext("series_s3.mkv", FileMeta{TotalSize: 400 * 1024 * 1024, Completed: true}, IndexTierS3, "prehydrate", VODMetadata{
		Title:     "Lost · S01E01",
		MediaType: "series",
		Year:      2004,
	}, 2, []string{"v1"})
	idx.RecordTransferBytesForTier("series_s3.mkv", IndexTierS3, 500, 1500)
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	ca := InitCacheAnalytics()
	ca.RecordCommit("movie_disk.mkv", FileMeta{TotalSize: 2 * 1024 * 1024 * 1024}, IndexTierDisk, "live", VODMetadata{Title: "Dune (2025)", MediaType: "movie", Year: 2025})
	ca.RecordCommit("series_s3.mkv", FileMeta{TotalSize: 400 * 1024 * 1024}, IndexTierS3, "prehydrate", VODMetadata{Title: "Lost · S01E01", MediaType: "series", Year: 2004})
	ca.RecordTransferDelta(1500, 4000, 1500)

	// 1. tier=all
	reqAll := httptest.NewRequest(http.MethodGet, "/api/cache/analytics?tier=all", nil)
	recAll := httptest.NewRecorder()
	handleAPICacheAnalytics(recAll, reqAll)
	if recAll.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", recAll.Code)
	}
	var respAll CacheAnalyticsResponse
	if err := json.Unmarshal(recAll.Body.Bytes(), &respAll); err != nil {
		t.Fatal(err)
	}
	if respAll.LiveComposition.TotalItems != 2 || respAll.LiveComposition.MetadataCoverage.Resolved != 2 {
		t.Fatalf("unexpected tier=all composition: %+v", respAll.LiveComposition)
	}

	// 2. tier=disk filter
	reqDisk := httptest.NewRequest(http.MethodGet, "/api/cache/analytics?tier=disk", nil)
	recDisk := httptest.NewRecorder()
	handleAPICacheAnalytics(recDisk, reqDisk)
	var respDisk CacheAnalyticsResponse
	_ = json.Unmarshal(recDisk.Body.Bytes(), &respDisk)
	if respDisk.LiveComposition.TotalItems != 1 || respDisk.LiveComposition.ByMediaType["movie"].Count != 1 {
		t.Fatalf("unexpected tier=disk composition: %+v", respDisk.LiveComposition)
	}

	// 3. tier=s3 filter
	reqS3 := httptest.NewRequest(http.MethodGet, "/api/cache/analytics?tier=s3", nil)
	recS3 := httptest.NewRecorder()
	handleAPICacheAnalytics(recS3, reqS3)
	var respS3 CacheAnalyticsResponse
	_ = json.Unmarshal(recS3.Body.Bytes(), &respS3)
	if respS3.LiveComposition.TotalItems != 1 || respS3.LiveComposition.ByMediaType["series"].Count != 1 {
		t.Fatalf("unexpected tier=s3 composition: %+v", respS3.LiveComposition)
	}

	// 4. /debug/state contains compact summary
	reqDbg := httptest.NewRequest(http.MethodGet, "/debug/state", nil)
	recDbg := httptest.NewRecorder()
	handleDebugState(recDbg, reqDbg)
	if recDbg.Code != http.StatusOK {
		t.Fatalf("expected 200 on /debug/state, got %d", recDbg.Code)
	}
	var dbg map[string]interface{}
	if err := json.Unmarshal(recDbg.Body.Bytes(), &dbg); err != nil {
		t.Fatal(err)
	}
	if _, ok := dbg["cache_analytics_summary"]; !ok {
		t.Fatalf("expected cache_analytics_summary in /debug/state")
	}

	// 5. POST /debug/cache-analytics/reset clears metrics & logs
	reqRst := httptest.NewRequest(http.MethodPost, "/debug/cache-analytics/reset", nil)
	recRst := httptest.NewRecorder()
	handleDebugCacheAnalyticsReset(recRst, reqRst)
	if recRst.Code != http.StatusOK {
		t.Fatalf("expected 200 on reset, got %d", recRst.Code)
	}
	afterReset := ca.SummarySnapshot()
	if afterReset.CommitsTotal != 0 || afterReset.GhostCacheEntries != 0 || afterReset.EventLogBytes != 0 {
		t.Fatalf("expected reset summary to be zeroed, got %+v", afterReset)
	}
}
