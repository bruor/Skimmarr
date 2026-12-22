package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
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

	// 1. tier=all with queue_limit
	reqAll := httptest.NewRequest(http.MethodGet, "/api/cache/analytics?tier=all&queue_limit=25", nil)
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
	if respAll.EvictionQueues == nil || respAll.EvictionQueues.Disk == nil || respAll.EvictionQueues.S3 == nil {
		t.Fatalf("expected eviction_queues populated in analytics response, got %+v", respAll.EvictionQueues)
	}
	if respAll.EvictionQueues.Disk.Limit != 25 || respAll.EvictionQueues.S3.Limit != 25 {
		t.Fatalf("expected queue_limit=25 applied, got disk=%d s3=%d", respAll.EvictionQueues.Disk.Limit, respAll.EvictionQueues.S3.Limit)
	}
	if respAll.RuntimeConfig == nil || respAll.RuntimeConfig.EvictionPolicy == "" {
		t.Fatalf("expected runtime_config populated, got %+v", respAll.RuntimeConfig)
	}
	if respAll.EvictionPreview == nil {
		t.Fatalf("expected backwards-compatible eviction_preview populated")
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

func TestCacheAnalytics_L1DemotionUsefulnessAndReuseTiming(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)

	stateDir := t.TempDir()
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	nowMu := base

	GlobalConfig = &Config{
		StateDir:              stateDir,
		CacheEventLogMaxBytes: 1024 * 1024,
	}

	ca := newCacheAnalyticsWithClock(stateDir, 1024*1024, func() time.Time { return nowMu })
	setGlobalCacheAnalytics(ca)

	idx := NewCacheIndex("")
	idx.nowFn = func() time.Time { return nowMu }
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	secretURL := "http://xc-secret.example/series/uSecret/pSecret/9001.mkv"

	// 1. Live commit followed by demotion with 0 post-commit L1 hits (pass-through waste)
	nowMu = base
	idx.RecordCommitWithContext("live_passthrough.mkv", FileMeta{
		URL:       secretURL,
		TotalSize: 1000 * 1024 * 1024,
		Completed: true,
	}, IndexTierDisk, "live", VODMetadata{Title: "Pass Through (2024)", MediaType: "movie"}, 1, []string{"v1"})
	if ent, _ := idx.Get("live_passthrough.mkv"); ent.L1PostCommitHits != 0 {
		t.Fatalf("expected initial live commit L1PostCommitHits=0, got %d", ent.L1PostCommitHits)
	}
	nowMu = base.Add(2 * time.Hour)
	entPass, _ := idx.Get("live_passthrough.mkv")
	ca.RecordDemotion(*entPass, IndexTierDisk, IndexTierS3, "hybrid_demote")

	// 2. Live commit followed by 1 post-commit L1 hit 30m later (<1h reuse) -> WithHit on demotion
	nowMu = base
	idx.RecordCommitWithContext("live_l1_hit.mkv", FileMeta{
		URL:       secretURL,
		TotalSize: 1000 * 1024 * 1024,
		Completed: true,
	}, IndexTierDisk, "live", VODMetadata{Title: "Resumed Movie (2025)", MediaType: "movie"}, 1, []string{"v1"})
	nowMu = base.Add(30 * time.Minute)
	resLive := idx.RecordPlaybackSessionDetailed("live_l1_hit.mkv", secretURL, 1000*1024*1024, IndexTierDisk, "v1", VODMetadata{}, true)
	if !resLive.Recorded || resLive.ReuseGapSecs != 1800 {
		t.Fatalf("expected 1800s reuse gap on live L1 hit, got %+v", resLive)
	}
	ca.RecordHitReuse(resLive.ResolvedTier, resLive.OriginSource, resLive.MediaType, resLive.Size, resLive.ReuseGapSecs)
	entLiveHit, _ := idx.Get("live_l1_hit.mkv")
	if entLiveHit.L1PostCommitHits != 1 {
		t.Fatalf("expected L1PostCommitHits=1 after L1 hit, got %d", entLiveHit.L1PostCommitHits)
	}
	ca.RecordDemotion(*entLiveHit, IndexTierDisk, IndexTierS3, "hybrid_demote")

	// 3. Unwatched prehydrate demoted -> WithoutHit
	nowMu = base
	idx.RecordCommitWithContext("pre_unwatched.mkv", FileMeta{
		URL:       secretURL,
		TotalSize: 3000 * 1024 * 1024,
		Completed: true,
	}, IndexTierDisk, "prehydrate", VODMetadata{Title: "Show A · S01E02", MediaType: "series"}, 0, nil)
	nowMu = base.Add(4 * time.Hour)
	entPreUn, _ := idx.Get("pre_unwatched.mkv")
	ca.RecordDemotion(*entPreUn, IndexTierDisk, IndexTierS3, "hybrid_demote")

	// 4. Prehydrate watched on L1 2h after commit (1-6h reuse) -> WithHit
	nowMu = base
	idx.RecordCommitWithContext("pre_watched.mkv", FileMeta{
		URL:       secretURL,
		TotalSize: 3000 * 1024 * 1024,
		Completed: true,
	}, IndexTierDisk, "prehydrate", VODMetadata{Title: "Show A · S01E03", MediaType: "series"}, 0, nil)
	nowMu = base.Add(2 * time.Hour)
	resPre := idx.RecordPlaybackSessionDetailed("pre_watched.mkv", secretURL, 3000*1024*1024, IndexTierDisk, "v1", VODMetadata{}, true)
	if !resPre.Recorded || !resPre.FirstPrehydrateWatch || resPre.ReuseGapSecs != 7200 {
		t.Fatalf("expected first prehydrate watch 7200s reuse gap, got %+v", resPre)
	}
	ca.RecordHitReuse(resPre.ResolvedTier, resPre.OriginSource, resPre.MediaType, resPre.Size, resPre.ReuseGapSecs)
	entPreHit, _ := idx.Get("pre_watched.mkv")
	if entPreHit.L1PostCommitHits != 1 {
		t.Fatalf("expected prehydrate L1PostCommitHits=1, got %d", entPreHit.L1PostCommitHits)
	}
	ca.RecordDemotion(*entPreHit, IndexTierDisk, IndexTierS3, "hybrid_demote")

	// Additional S3 reuse gaps covering 6-24h, 1-3d, >3d
	ca.RecordHitReuse(IndexTierS3, "live", "series", 2048, 10*3600)
	ca.RecordHitReuse(IndexTierS3, "prehydrate", "series", 2048, 40*3600)
	ca.RecordHitReuse(IndexTierS3, "live", "movie", 4096, 100*3600)

	// 5. End-to-end CacheRegistry graduated hit flow on L1 Disk (with -race safety)
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	nowMu = base
	e2eSize := int64(2500 * 1024 * 1024)
	idx.RecordCommitWithContext("e2e_l1.mkv", FileMeta{
		URL:       secretURL,
		TotalSize: e2eSize,
		Completed: true,
	}, IndexTierDisk, "prehydrate", VODMetadata{Title: "E2E Show · S01E01", MediaType: "series"}, 0, nil)

	nowMu = base.Add(20 * time.Minute)
	idx.nowFn = func() time.Time { return nowMu }
	e2eConn := &ClientConnection{
		ID:           "c-e2e",
		Key:          "e2e_l1.mkv",
		URL:          secretURL,
		RemoteAddr:   "10.0.0.2:4444",
		UserAgent:    "Emby/4.8",
		Username:     "viewer1",
		Offset:       0,
		TotalSize:    e2eSize,
		StartTime:    nowMu.Unix(),
		InCache:      true,
		CacheSource:  IndexTierDisk,
		PendingProbe: true,
	}
	GlobalRegistry.RegisterConnection("c-e2e", e2eConn)
	GlobalRegistry.MarkConnectionGraduated("c-e2e")
	atomic.StoreInt64(&e2eConn.Offset, e2eSize)
	atomic.StoreInt64(&e2eConn.BytesServed, e2eSize)
	GlobalRegistry.UnregisterConnection("c-e2e")

	e2eEnt, _ := idx.Get("e2e_l1.mkv")
	if e2eEnt.L1PostCommitHits != 1 {
		t.Fatalf("expected e2e CacheRegistry flow to increment L1PostCommitHits=1, got %d", e2eEnt.L1PostCommitHits)
	}

	resp := ca.BuildAnalyticsResponse(idx, "all")
	l1 := resp.Lifecycle.L1Demotion
	if l1.WithHit.Count != 2 || l1.WithoutHit.Count != 2 || l1.HitRatePct != 50 {
		t.Fatalf("unexpected L1Demotion overall stats: %+v", l1)
	}
	if l1.ByOrigin["live"].HitRatePct != 50 || l1.ByOrigin["prehydrate"].HitRatePct != 50 {
		t.Fatalf("unexpected L1Demotion ByOrigin stats: %+v", l1.ByOrigin)
	}
	if l1.ByMediaType["movie"].HitRatePct != 50 || l1.ByMediaType["series"].HitRatePct != 50 {
		t.Fatalf("unexpected L1Demotion ByMediaType stats: %+v", l1.ByMediaType)
	}
	if l1.BySizeBucket["500MB-2GB"].HitRatePct != 50 || l1.BySizeBucket["2-5GB"].HitRatePct != 50 {
		t.Fatalf("unexpected L1Demotion BySizeBucket: %+v", l1.BySizeBucket)
	}

	rt := resp.Lifecycle.ReuseTiming
	// 2 from L1 manual (<1h, 1-6h) + 3 manual S3 (6-24h, 1-3d, >3d) + 1 from E2E (<1h) = 6 hits
	if rt.TotalCount != 6 || rt.Buckets["<1h"].Count != 2 || rt.Buckets["1-6h"].Count != 1 ||
		rt.Buckets["6-24h"].Count != 1 || rt.Buckets["1-3d"].Count != 1 || rt.Buckets[">3d"].Count != 1 {
		t.Fatalf("unexpected ReuseTiming buckets: %+v", rt)
	}
	if rt.ByTier[IndexTierDisk]["<1h"].Count != 2 || rt.ByTier[IndexTierS3][">3d"].Count != 1 {
		t.Fatalf("unexpected ReuseTiming ByTier: %+v", rt.ByTier)
	}
	if rt.Within1hPct <= 33 || rt.Within6hPct != 50 {
		t.Fatalf("unexpected ReuseTiming Within1h/Within6h percentages: %.2f / %.2f", rt.Within1hPct, rt.Within6hPct)
	}

	// Verify persistence across Stop + reload
	ca.Stop()
	caReload := newCacheAnalyticsWithClock(stateDir, 1024*1024, func() time.Time { return nowMu })
	defer caReload.Stop()
	reloadResp := caReload.BuildAnalyticsResponse(idx, "all")
	if reloadResp.Lifecycle.L1Demotion.WithHit.Count != 2 || reloadResp.Lifecycle.ReuseTiming.TotalCount != 6 {
		t.Fatalf("expected persisted L1Demotion and ReuseTiming to reload cleanly, got l1=%+v reuse=%+v",
			reloadResp.Lifecycle.L1Demotion, reloadResp.Lifecycle.ReuseTiming)
	}

	// Verify JSONL ledger carries l1_post_commit_hits & reuse_gap_secs and leaks zero URLs
	logBytes, err := os.ReadFile(filepath.Join(stateDir, "cache_events.jsonl"))
	if err != nil {
		t.Fatalf("read cache_events.jsonl: %v", err)
	}
	logStr := string(logBytes)
	if !strings.Contains(logStr, `"l1_post_commit_hits":1`) {
		t.Fatalf("expected l1_post_commit_hits in JSONL demote events: %s", logStr)
	}
	if !strings.Contains(logStr, `"reuse_gap_secs":1200`) {
		t.Fatalf("expected reuse_gap_secs:1200 in JSONL playback_end event: %s", logStr)
	}
	if strings.Contains(logStr, "pSecret") || strings.Contains(logStr, "xc-secret.example") {
		t.Fatalf("secret URL leaked into cache_events.jsonl")
	}

	// Verify reloading an older snapshot missing L1Demotion/ReuseTiming maps doesn't panic
	legacyDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(legacyDir, "cache_analytics.json"), []byte(`{"schema_version":1,"tracking_since":"2026-12-01T00:00:00Z"}`), 0644)
	caLegacy := NewCacheAnalytics(legacyDir, 0)
	defer caLegacy.Stop()
	caLegacy.RecordHitReuse(IndexTierDisk, "live", "movie", 1024, 120)
	caLegacy.RecordDemotion(CacheIndexEntry{Key: "k.mkv", Size: 1024, OriginSource: "live", MediaType: "movie"}, IndexTierDisk, IndexTierS3, "hybrid_demote")
	legResp := caLegacy.BuildAnalyticsResponse(nil, "all")
	if legResp.Lifecycle.ReuseTiming.TotalCount != 1 || legResp.Lifecycle.L1Demotion.WithoutHit.Count != 1 {
		t.Fatalf("unexpected legacy snapshot behavior: %+v", legResp.Lifecycle)
	}
}

func saveAndRestoreExtraCancelGlobals(t *testing.T) {
	t.Helper()
	oldPM := GlobalPrehydrationManager
	oldBroker := GlobalLogBroker
	oldHealth := getGlobalStorageHealth()
	t.Cleanup(func() {
		if cur := getGlobalStorageHealth(); cur != nil && cur != oldHealth {
			cur.Stop()
		}
		setGlobalStorageHealth(oldHealth)
		GlobalPrehydrationManager = oldPM
		GlobalLogBroker = oldBroker
	})
}

func TestCancelCoordinator_RecordsAbandonAndLogsS3ChunkCleanup(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)
	saveAndRestoreExtraCancelGlobals(t)

	const bucket = "cancel-abandon-bucket"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	const chunkSize = int64(8 * 1024)
	backend, err := NewS3StorageBackend(S3Config{
		Endpoint:     mockS3.URL(),
		Bucket:       bucket,
		Region:       "us-east-1",
		AccessKey:    "test-access",
		SecretKey:    "test-secret",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    chunkSize,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend error: %v", err)
	}

	tmpDir := t.TempDir()
	cacheDir := filepath.Join(tmpDir, "cache")
	scratchDir := filepath.Join(tmpDir, "tmp")
	stateDir := filepath.Join(tmpDir, "state")
	_ = os.MkdirAll(cacheDir, 0755)
	_ = os.MkdirAll(scratchDir, 0755)
	_ = os.MkdirAll(stateDir, 0755)

	GlobalConfig = &Config{
		StorageBackend: "s3",
		CacheDir:       cacheDir,
		TmpDir:         scratchDir,
		StateDir:       stateDir,
	}
	GlobalStorage = backend
	GlobalPrehydrationManager = nil
	GlobalLogBroker = nil
	setGlobalStorageHealth(nil)
	InitRegistry()

	now := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)
	ca := newCacheAnalyticsWithClock(stateDir, 1024*1024, func() time.Time { return now })
	setGlobalCacheAnalytics(ca)
	defer ca.Stop()

	var logBuf safeBuffer
	origLogOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origLogOut)

	ctx := context.Background()
	key := "cancel_movie.mkv"
	chunkPayload := bytes.Repeat([]byte("M"), int(chunkSize))
	if err := backend.UploadChunk(ctx, key, 0, bytes.NewReader(chunkPayload), chunkSize); err != nil {
		t.Fatalf("UploadChunk 0: %v", err)
	}
	if err := backend.UploadChunk(ctx, key, 1, bytes.NewReader(chunkPayload), chunkSize); err != nil {
		t.Fatalf("UploadChunk 1: %v", err)
	}

	partPath := filepath.Join(scratchDir, key+".part")
	metaPath := partPath + ".json"
	_ = os.WriteFile(partPath, chunkPayload, 0644)
	_ = os.WriteFile(metaPath, []byte("{}"), 0644)

	state := NewFileCacheState(key, "http://origin.example.com/"+key, filepath.Join(cacheDir, key), partPath, metaPath, "video/x-matroska", "", "", chunkSize*4)
	state.TargetTier = TierS3
	state.OriginSource = "live"
	state.MetaHint = VODMetadata{Title: "Cancel Movie", MediaType: "movie"}
	state.ChunkManager = NewScratchChunkManager(state, backend, chunkSize)
	// Simulate partial RangeSet (1 chunk) while TotalBytesDownloaded tracks full upstream bytes (e.g. ring-punched).
	state.RangeSet.Add(0, chunkSize)
	const expectedDownloaded = chunkSize * 3
	atomic.StoreInt64(&state.TotalBytesDownloaded, expectedDownloaded)

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()

	CancelCoordinator(state)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !mockS3.HasObject(bucket, "chunks/"+key+"/chunk_00000.bin") &&
			!mockS3.HasObject(bucket, "chunks/"+key+"/chunk_00001.bin") &&
			strings.Contains(logBuf.String(), "[S3] Deleted 2 staged chunk(s) for "+key) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if mockS3.HasObject(bucket, "chunks/"+key+"/chunk_00000.bin") || mockS3.HasObject(bucket, "chunks/"+key+"/chunk_00001.bin") {
		t.Fatalf("expected S3 chunks for %s to be deleted", key)
	}
	if !strings.Contains(logBuf.String(), "[S3] Deleted 2 staged chunk(s) for "+key) {
		t.Fatalf("expected S3 deleted chunk count log for %s, got:\n%s", key, logBuf.String())
	}
	if FileExists(partPath) || FileExists(metaPath) {
		t.Fatalf("expected local part and meta files to be deleted")
	}
	GlobalRegistry.Lock.RLock()
	_, stillReg := GlobalRegistry.Files[key]
	GlobalRegistry.Lock.RUnlock()
	if stillReg {
		t.Fatalf("expected %s to be removed from GlobalRegistry.Files", key)
	}

	resp := ca.BuildAnalyticsResponse(nil, "all")
	if resp.Windows.AllTime.Abandons != 1 || resp.Windows.AllTime.UncommittedOriginBytes != expectedDownloaded {
		t.Fatalf("expected Abandons=1 UncommittedOriginBytes=%d, got abandons=%d bytes=%d",
			expectedDownloaded, resp.Windows.AllTime.Abandons, resp.Windows.AllTime.UncommittedOriginBytes)
	}

	// Second CancelCoordinator call must not double-record abandon.
	CancelCoordinator(state)
	resp2 := ca.BuildAnalyticsResponse(nil, "all")
	if resp2.Windows.AllTime.Abandons != 1 || resp2.Windows.AllTime.UncommittedOriginBytes != expectedDownloaded {
		t.Fatalf("expected repeated CancelCoordinator not to double-count abandon, got abandons=%d bytes=%d",
			resp2.Windows.AllTime.Abandons, resp2.Windows.AllTime.UncommittedOriginBytes)
	}

	ca.Stop()
	evBytes, err := os.ReadFile(filepath.Join(stateDir, "cache_events.jsonl"))
	if err != nil {
		t.Fatalf("read cache_events.jsonl: %v", err)
	}
	evLine := string(evBytes)
	if !strings.Contains(evLine, `"type":"abandon"`) ||
		!strings.Contains(evLine, `"key":"`+key+`"`) ||
		!strings.Contains(evLine, `"origin":"live"`) ||
		!strings.Contains(evLine, fmt.Sprintf(`"downloaded_bytes":%d`, expectedDownloaded)) ||
		!strings.Contains(evLine, `"media_type":"movie"`) ||
		!strings.Contains(evLine, `"title":"Cancel Movie"`) {
		t.Fatalf("unexpected abandon JSONL event:\n%s", evLine)
	}
}

func TestCancelCoordinator_SkipsAbandonWhenAlreadyRecomposed(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)
	saveAndRestoreExtraCancelGlobals(t)

	tmpDir := t.TempDir()
	stateDir := filepath.Join(tmpDir, "state")
	_ = os.MkdirAll(stateDir, 0755)

	GlobalConfig = &Config{StorageBackend: "s3", TmpDir: tmpDir, StateDir: stateDir}
	GlobalStorage = nil
	GlobalPrehydrationManager = nil
	GlobalLogBroker = nil
	setGlobalStorageHealth(nil)
	InitRegistry()

	now := time.Date(2026, 12, 15, 14, 5, 0, 0, time.UTC)
	ca := newCacheAnalyticsWithClock(stateDir, 1024*1024, func() time.Time { return now })
	setGlobalCacheAnalytics(ca)
	defer ca.Stop()

	key := "already_recomposed.mkv"
	partPath := filepath.Join(tmpDir, key+".part")
	state := NewFileCacheState(key, "http://origin.example.com/"+key, filepath.Join(tmpDir, key), partPath, partPath+".json", "video/x-matroska", "", "", 16*1024)
	state.TargetTier = TierS3
	cm := NewScratchChunkManagerWithTarget(state, nil, 8*1024)
	cm.mu.Lock()
	cm.recomposed = true
	cm.mu.Unlock()
	state.ChunkManager = cm
	atomic.StoreInt64(&state.TotalBytesDownloaded, 16*1024)

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()

	CancelCoordinator(state)

	resp := ca.BuildAnalyticsResponse(nil, "all")
	if resp.Windows.AllTime.Abandons != 0 || resp.Windows.AllTime.UncommittedOriginBytes != 0 {
		t.Fatalf("expected 0 abandons when already recomposed, got abandons=%d bytes=%d",
			resp.Windows.AllTime.Abandons, resp.Windows.AllTime.UncommittedOriginBytes)
	}
}

func TestForcedCancelWithActiveClient_CleansUpS3ChunksAndRecordsAbandonOnce(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)
	saveAndRestoreExtraCancelGlobals(t)

	const bucket = "forced-cancel-bucket"
	mockS3 := NewMockS3Server(bucket)
	defer mockS3.Close()

	const chunkSize = int64(8 * 1024)
	backend, err := NewS3StorageBackend(S3Config{
		Endpoint:     mockS3.URL(),
		Bucket:       bucket,
		Region:       "us-east-1",
		AccessKey:    "test-access",
		SecretKey:    "test-secret",
		UsePathStyle: true,
		DisableSSL:   true,
		ChunkSize:    chunkSize,
	})
	if err != nil {
		t.Fatalf("NewS3StorageBackend error: %v", err)
	}

	tmpDir := t.TempDir()
	cacheDir := filepath.Join(tmpDir, "cache")
	scratchDir := filepath.Join(tmpDir, "tmp")
	stateDir := filepath.Join(tmpDir, "state")
	_ = os.MkdirAll(cacheDir, 0755)
	_ = os.MkdirAll(scratchDir, 0755)
	_ = os.MkdirAll(stateDir, 0755)

	GlobalConfig = &Config{
		StorageBackend: "s3",
		CacheDir:       cacheDir,
		TmpDir:         scratchDir,
		StateDir:       stateDir,
	}
	GlobalStorage = backend
	GlobalPrehydrationManager = nil
	GlobalLogBroker = nil
	setGlobalStorageHealth(nil)
	InitRegistry()

	now := time.Date(2026, 12, 15, 14, 10, 0, 0, time.UTC)
	ca := newCacheAnalyticsWithClock(stateDir, 1024*1024, func() time.Time { return now })
	setGlobalCacheAnalytics(ca)
	defer ca.Stop()

	var logBuf safeBuffer
	origLogOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origLogOut)

	ctx := context.Background()
	key := "forced_cancel_movie.mkv"
	chunkPayload := bytes.Repeat([]byte("F"), int(chunkSize))
	if err := backend.UploadChunk(ctx, key, 0, bytes.NewReader(chunkPayload), chunkSize); err != nil {
		t.Fatalf("UploadChunk 0: %v", err)
	}

	partPath := filepath.Join(scratchDir, key+".part")
	_ = os.WriteFile(partPath, chunkPayload, 0644)

	coordCtx, coordCancel := context.WithCancel(context.Background())
	state := NewFileCacheState(key, "http://origin.example.com/"+key, filepath.Join(cacheDir, key), partPath, partPath+".json", "video/x-matroska", "", "", chunkSize*4)
	state.TargetTier = TierS3
	state.WriterActive = true
	state.Cancel = coordCancel
	state.OriginSource = "live"
	state.MetaHint = VODMetadata{Title: "Forced Cancel Movie", MediaType: "movie"}
	state.ChunkManager = NewScratchChunkManager(state, backend, chunkSize)
	state.RangeSet.Add(0, chunkSize)
	const expectedDownloaded = chunkSize * 2
	atomic.StoreInt64(&state.TotalBytesDownloaded, expectedDownloaded)

	GlobalRegistry.Lock.Lock()
	GlobalRegistry.Files[key] = state
	GlobalRegistry.Lock.Unlock()

	reader1 := NewCacheReader(context.Background(), state, nil)
	reader2 := NewCacheReader(context.Background(), state, nil)

	req := httptest.NewRequest(http.MethodPost, "/api/hydration/cancel?key="+key+"&force=true", nil)
	rr := httptest.NewRecorder()
	handleCancelHydration(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on forced cancel, got %d (%s)", rr.Code, rr.Body.String())
	}
	if coordCtx.Err() == nil {
		t.Fatalf("expected coordinator context to be cancelled")
	}

	buf := make([]byte, 64)
	if _, rerr := reader1.ReadAt(buf, 0); rerr == nil {
		t.Fatalf("expected reader1.ReadAt to fail after forced cancel")
	}
	if err := reader1.Close(); err != nil {
		t.Fatalf("reader1.Close error: %v", err)
	}
	if err := reader2.Close(); err != nil {
		t.Fatalf("reader2.Close error: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !mockS3.HasObject(bucket, "chunks/"+key+"/chunk_00000.bin") &&
			strings.Contains(logBuf.String(), "[S3] Deleted 1 staged chunk(s) for "+key) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	GlobalRegistry.Lock.RLock()
	_, stillPresent := GlobalRegistry.Files[key]
	GlobalRegistry.Lock.RUnlock()
	if stillPresent {
		t.Fatalf("expected %s to be removed from GlobalRegistry.Files after forced cancel + reader closes", key)
	}
	if FileExists(partPath) {
		t.Fatalf("expected local .part file %s to be deleted after forced cancel + reader closes", partPath)
	}
	if mockS3.HasObject(bucket, "chunks/"+key+"/chunk_00000.bin") {
		t.Fatalf("expected staged S3 chunk for %s to be deleted after forced cancel", key)
	}
	if !strings.Contains(logBuf.String(), "[S3] Deleted 1 staged chunk(s) for "+key) {
		t.Fatalf("expected S3 chunk delete count log after forced cancel, got:\n%s", logBuf.String())
	}

	resp := ca.BuildAnalyticsResponse(nil, "all")
	if resp.Windows.AllTime.Abandons != 1 || resp.Windows.AllTime.UncommittedOriginBytes != expectedDownloaded {
		t.Fatalf("expected single Abandon=1 UncommittedOriginBytes=%d across 2 readers, got abandons=%d bytes=%d",
			expectedDownloaded, resp.Windows.AllTime.Abandons, resp.Windows.AllTime.UncommittedOriginBytes)
	}
}

func TestCacheAnalytics_HourlyRollupsViewerTimezoneGrouping(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)

	stateDir := t.TempDir()
	curNow := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)
	ca := newCacheAnalyticsWithClock(stateDir, 0, func() time.Time { return curNow })
	defer ca.Stop()
	setGlobalCacheAnalytics(ca)

	// 2026-12-22T01:00Z == 2026-12-21 20:00 EST (America/Toronto) == 2026-12-22 10:00 JST (Asia/Tokyo)
	ca.RecordCommit("night.mkv", FileMeta{TotalSize: 1000}, IndexTierDisk, "live", VODMetadata{Title: "Night"})
	ca.RecordTransferDelta(1000, 2500, 0)
	if err := ca.Flush(); err != nil {
		t.Fatalf("flush night: %v", err)
	}

	// 2026-12-22T15:00Z == 2026-12-22 10:00 EST (America/Toronto)
	curNow = time.Date(2026, 12, 22, 15, 0, 0, 0, time.UTC)
	ca.RecordCommit("morning.mkv", FileMeta{TotalSize: 2000}, IndexTierS3, "live", VODMetadata{Title: "Morning"})
	ca.RecordTransferDelta(2000, 0, 5000)
	if err := ca.Flush(); err != nil {
		t.Fatalf("flush morning: %v", err)
	}

	curNow = time.Date(2026, 12, 22, 16, 0, 0, 0, time.UTC)

	query := func(tz string) CacheAnalyticsResponse {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/cache/analytics?tier=all&tz="+tz, nil)
		rec := httptest.NewRecorder()
		handleAPICacheAnalytics(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("tz=%s expected 200, got %d", tz, rec.Code)
		}
		var out CacheAnalyticsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("tz=%s unmarshal: %v", tz, err)
		}
		return out
	}

	// America/Toronto splits events across 2026-12-21 and 2026-12-22
	torResp := query("America/Toronto")
	if torResp.Timezone != "America/Toronto" {
		t.Fatalf("expected timezone America/Toronto, got %q", torResp.Timezone)
	}
	if len(torResp.Windows.DailySeries) != 2 {
		t.Fatalf("expected 2 Toronto daily buckets, got %+v", torResp.Windows.DailySeries)
	}
	d1, d2 := torResp.Windows.DailySeries[0], torResp.Windows.DailySeries[1]
	if d1.Date != "2026-12-21" || d1.BytesDownloaded != 1000 || d1.BytesServedDisk != 2500 || d1.Commits != 1 {
		t.Fatalf("unexpected Toronto 2026-12-21 bucket: %+v", d1)
	}
	if d2.Date != "2026-12-22" || d2.BytesDownloaded != 2000 || d2.BytesServedS3 != 5000 || d2.Commits != 1 {
		t.Fatalf("unexpected Toronto 2026-12-22 bucket: %+v", d2)
	}

	// UTC keeps both events on 2026-12-22
	utcResp := query("UTC")
	if utcResp.Timezone != "UTC" {
		t.Fatalf("expected timezone UTC, got %q", utcResp.Timezone)
	}
	if len(utcResp.Windows.DailySeries) != 1 {
		t.Fatalf("tz=UTC expected 1 daily bucket, got %+v", utcResp.Windows.DailySeries)
	}
	utcDay := utcResp.Windows.DailySeries[0]
	if utcDay.Date != "2026-12-22" || utcDay.BytesDownloaded != 3000 || utcDay.BytesServedDisk != 2500 || utcDay.BytesServedS3 != 5000 || utcDay.Commits != 2 {
		t.Fatalf("tz=UTC unexpected 2026-12-22 bucket: %+v", utcDay)
	}

	// Asia/Tokyo (UTC+9): 01:00Z -> 2026-12-22 10:00 JST, 15:00Z -> 2026-12-23 00:00 JST
	tokyoResp := query("Asia/Tokyo")
	if tokyoResp.Timezone != "Asia/Tokyo" {
		t.Fatalf("expected timezone Asia/Tokyo, got %q", tokyoResp.Timezone)
	}
	if len(tokyoResp.Windows.DailySeries) != 2 {
		t.Fatalf("tz=Asia/Tokyo expected 2 daily buckets, got %+v", tokyoResp.Windows.DailySeries)
	}
	if tokyoResp.Windows.DailySeries[0].Date != "2026-12-22" || tokyoResp.Windows.DailySeries[0].Commits != 1 ||
		tokyoResp.Windows.DailySeries[1].Date != "2026-12-23" || tokyoResp.Windows.DailySeries[1].Commits != 1 {
		t.Fatalf("tz=Asia/Tokyo unexpected daily buckets: %+v", tokyoResp.Windows.DailySeries)
	}

	// Invalid tz falls back gracefully with HTTP 200
	badResp := query("Not/A_Real_Zone")
	if badResp.Timezone == "" || badResp.Timezone == "Not/A_Real_Zone" {
		t.Fatalf("expected graceful fallback timezone, got %q", badResp.Timezone)
	}
	if badResp.Windows.AllTime.Commits != 2 {
		t.Fatalf("expected intact totals on invalid tz fallback, got %+v", badResp.Windows.AllTime)
	}
}

func TestCacheAnalytics_LegacyDailyAndHourlyMergeWithoutDoubleCount(t *testing.T) {
	stateDir := t.TempDir()
	torontoLoc, err := time.LoadLocation("America/Toronto")
	if err != nil {
		t.Fatalf("load America/Toronto: %v", err)
	}

	legacyJSON := `{
		"schema_version": 1,
		"tracking_since": "2026-12-20T00:00:00Z",
		"lifetime": {
			"bytes_downloaded": 3500,
			"bytes_served_disk": 7000,
			"commits": 4
		},
		"daily_rollups": {
			"2026-12-20": {"date": "2026-12-20", "bytes_downloaded": 1000, "bytes_served_disk": 2000, "commits": 1},
			"2026-12-21": {"date": "2026-12-21", "bytes_downloaded": 2000, "bytes_served_disk": 4000, "commits": 2},
			"2026-12-22": {"date": "2026-12-22", "bytes_downloaded": 500,  "bytes_served_disk": 1000, "commits": 1}
		}
	}`
	if err := os.WriteFile(filepath.Join(stateDir, "cache_analytics.json"), []byte(legacyJSON), 0644); err != nil {
		t.Fatalf("write legacy json: %v", err)
	}

	// Simulate upgrading at 2026-12-22T01:30Z (2026-12-21 20:30 EST in America/Toronto)
	curNow := time.Date(2026, 12, 22, 1, 30, 0, 0, time.UTC)
	ca := newCacheAnalyticsWithClock(stateDir, 0, func() time.Time { return curNow })
	defer ca.Stop()

	ca.RecordCommit("post_upgrade.mkv", FileMeta{TotalSize: 300}, IndexTierDisk, "live", VODMetadata{Title: "Post"})
	ca.RecordTransferDelta(300, 900, 0)

	assertMerged := func(label string, r CacheAnalyticsResponse) {
		t.Helper()
		if len(r.Windows.DailySeries) != 2 {
			t.Fatalf("%s: expected 2 daily buckets (no future 2026-12-22), got %+v", label, r.Windows.DailySeries)
		}
		d20, d21 := r.Windows.DailySeries[0], r.Windows.DailySeries[1]
		if d20.Date != "2026-12-20" || d20.BytesDownloaded != 1000 || d20.BytesServedDisk != 2000 || d20.Commits != 1 {
			t.Fatalf("%s: unexpected 2026-12-20 bucket: %+v", label, d20)
		}
		if d21.Date != "2026-12-21" || d21.BytesDownloaded != 2800 || d21.BytesServedDisk != 5900 || d21.Commits != 4 {
			t.Fatalf("%s: unexpected 2026-12-21 bucket: %+v", label, d21)
		}
		if r.Windows.AllTime.BytesDownloaded != 3800 || r.Windows.AllTime.BytesServedDisk != 7900 || r.Windows.AllTime.Commits != 5 {
			t.Fatalf("%s: unexpected AllTime stats: %+v", label, r.Windows.AllTime)
		}
	}

	assertMerged("pre-flush", ca.BuildAnalyticsResponseWithOptions(nil, "all", 50, torontoLoc))

	if err := ca.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	ca.Stop()

	// Verify reload preserves both legacy daily_rollups and new hourly_rollups without double-counting
	caReload := newCacheAnalyticsWithClock(stateDir, 0, func() time.Time { return curNow })
	defer caReload.Stop()
	assertMerged("post-reload", caReload.BuildAnalyticsResponseWithOptions(nil, "all", 50, torontoLoc))

	caReload.mu.Lock()
	_, hasLegacy22 := caReload.state.DailyRollups["2026-12-22"]
	_, hasHourly := caReload.state.HourlyRollups["2026-12-22T01"]
	caReload.mu.Unlock()
	if !hasLegacy22 || !hasHourly {
		t.Fatalf("expected both legacy daily_rollups[2026-12-22] (%v) and hourly_rollups[2026-12-22T01] (%v) persisted", hasLegacy22, hasHourly)
	}
}
