package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestEvictionScorer_StrictLRUParityAcrossAllContexts(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	// 1. l1_evict & l1_demote: AlreadyOnS3=true always precedes false regardless of access count / score;
	// tie-breaks by LastAccessed asc (sub-second nanosecond precision preserved), then Key asc.
	for _, ctx := range []EvictionContext{EvictCtxL1Evict, EvictCtxL1Demote} {
		cands := []EvictionCandidate{
			{Key: "z_unbacked.mkv", AlreadyOnS3: false, LastAccessed: 1000, AccessCount: 0},
			{Key: "b_backed_newer.mkv", AlreadyOnS3: true, LastAccessed: 5000, AccessCount: 20, MediaType: "series"},
			{Key: "b_tie_key.mkv", AlreadyOnS3: false, LastAccessed: 2000, LastAccessedNano: 2000*1e9 + 50},
			{Key: "a_tie_key.mkv", AlreadyOnS3: false, LastAccessed: 2000, LastAccessedNano: 2000*1e9 + 50},
			{Key: "c_subsec_earlier.mkv", AlreadyOnS3: false, LastAccessed: 2000, LastAccessedNano: 2000*1e9 + 10},
		}
		ranked := RankCandidates(ctx, cands, "lru", nil, now)
		wantOrder := []string{"b_backed_newer.mkv", "z_unbacked.mkv", "c_subsec_earlier.mkv", "a_tie_key.mkv", "b_tie_key.mkv"}
		for i, want := range wantOrder {
			if ranked[i].Key != want {
				t.Fatalf("%s index %d: got %s, want %s", ctx, i, ranked[i].Key, want)
			}
		}
	}

	// 2. l1_reclaim: ignores AlreadyOnS3, orders strictly LastAccessedNano asc -> Key asc
	reclaim := []EvictionCandidate{
		{Key: "b.mkv", AlreadyOnS3: true, LastAccessed: 100},
		{Key: "a.mkv", AlreadyOnS3: false, LastAccessed: 100},
		{Key: "old.mkv", AlreadyOnS3: false, LastAccessed: 50},
	}
	rankedReclaim := RankCandidates(EvictCtxL1Reclaim, reclaim, "lru", nil, now)
	if rankedReclaim[0].Key != "old.mkv" || rankedReclaim[1].Key != "a.mkv" || rankedReclaim[2].Key != "b.mkv" {
		t.Fatalf("unexpected l1_reclaim LRU order: %+v", []string{rankedReclaim[0].Key, rankedReclaim[1].Key, rankedReclaim[2].Key})
	}

	// 3. s3_evict: LastAccessed asc -> CreatedAt asc -> Key asc
	s3Cands := []EvictionCandidate{
		{Key: "b_created_later.mkv", LastAccessed: 500, CreatedAt: 200},
		{Key: "c_created_same.mkv", LastAccessed: 500, CreatedAt: 100},
		{Key: "a_created_same.mkv", LastAccessed: 500, CreatedAt: 100},
	}
	rankedS3 := RankCandidates(EvictCtxS3Evict, s3Cands, "lru", nil, now)
	wantS3 := []string{"a_created_same.mkv", "c_created_same.mkv", "b_created_later.mkv"}
	for i, want := range wantS3 {
		if rankedS3[i].Key != want {
			t.Fatalf("s3_evict index %d: got %s, want %s", i, rankedS3[i].Key, want)
		}
	}
}

func TestEvictionScorer_ScoredRetentionAndNeutralMissingMetadata(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	weights := DefaultL1ScoringWeights()

	// Item with no metadata must produce deterministic neutral score without metadata bonus/penalty
	rawA := EvictionCandidate{
		Key:          "raw_no_meta.mkv",
		Size:         2 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-6 * time.Hour).Unix(),
		LastAccessed: now.Add(-6 * time.Hour).Unix(),
		LastServedAt: now.Add(-6 * time.Hour).Unix(),
		AccessCount:  1,
	}
	movieOld := EvictionCandidate{
		Key:          "old_movie.mkv",
		MediaType:    "movie",
		ReleaseYear:  2010,
		Size:         2 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-6 * time.Hour).Unix(),
		LastAccessed: now.Add(-6 * time.Hour).Unix(),
		LastServedAt: now.Add(-6 * time.Hour).Unix(),
		AccessCount:  1,
	}
	// Notice movie from 2010 gets 0 SeriesBonus and 0 NewReleaseBonus, matching raw missing metadata!
	if ScoreCandidate(EvictCtxL1Evict, rawA, weights, now) != ScoreCandidate(EvictCtxL1Evict, movieOld, weights, now) {
		t.Fatalf("expected missing metadata to evaluate identically (neutral 0 bonus) to non-bonus catalog movie")
	}

	// Hot multi-viewer series vs huge single-hit abandoned movie (even if movie was touched slightly more recently)
	hotSeries := EvictionCandidate{
		Key:              "hot_series.mkv",
		MediaType:        "series",
		ReleaseYear:      2026,
		Size:             700 * 1024 * 1024,
		CreatedAt:        now.Add(-24 * time.Hour).Unix(),
		LastAccessed:     now.Add(-3 * time.Hour).Unix(),
		LastServedAt:     now.Add(-3 * time.Hour).Unix(),
		AccessCount:      4,
		DistinctViewers:  3,
		MaxCompletionPct: 95,
	}
	abandonedBigMovie := EvictionCandidate{
		Key:              "abandoned_big_movie.mkv",
		MediaType:        "movie",
		ReleaseYear:      2012,
		Size:             22 * 1024 * 1024 * 1024,
		CreatedAt:        now.Add(-4 * time.Hour).Unix(),
		LastAccessed:     now.Add(-2 * time.Hour).Unix(),
		LastServedAt:     now.Add(-2 * time.Hour).Unix(),
		AccessCount:      1,
		DistinctViewers:  1,
		MaxCompletionPct: 5,
	}
	freshPrehydrate := EvictionCandidate{
		Key:          "fresh_pre.mkv",
		OriginSource: "prehydrate",
		Size:         1 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-1 * time.Hour).Unix(),
		LastAccessed: now.Add(-1 * time.Hour).Unix(),
		AccessCount:  0,
	}
	stalePrehydrate := EvictionCandidate{
		Key:          "stale_pre.mkv",
		OriginSource: "prehydrate",
		Size:         1 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-48 * time.Hour).Unix(),
		LastAccessed: now.Add(-48 * time.Hour).Unix(),
		AccessCount:  0,
	}

	if ScoreCandidate(EvictCtxL1Evict, freshPrehydrate, weights, now) <= ScoreCandidate(EvictCtxL1Evict, stalePrehydrate, weights, now) {
		t.Fatal("expected fresh unwatched prehydrate grace to outscore stale unwatched prehydrate")
	}

	hotSeries.LastAccessed = now.Add(-5 * time.Hour).Unix()
	hotSeries.LastServedAt = now.Add(-5 * time.Hour).Unix()
	hotSeries.BytesServed = 3 * hotSeries.Size
	hotSeries.SpacedHits = 2
	abandonedBigMovie.LastAccessed = now.Add(-4 * time.Hour).Unix()
	abandonedBigMovie.LastServedAt = now.Add(-4 * time.Hour).Unix()
	abandonedBigMovie.BytesServed = 200 * 1024 * 1024

	ranked := RankCandidates(EvictCtxL1Evict, []EvictionCandidate{hotSeries, abandonedBigMovie, stalePrehydrate}, "scored", &weights, now)
	// Eviction order: stale unwatched prehydrate / abandoned big movie MUST be evicted before hotSeries!
	if ranked[len(ranked)-1].Key != "hot_series.mkv" {
		t.Fatalf("expected hot_series.mkv kept last under scored policy, got keep order %v", []string{ranked[0].Key, ranked[1].Key, ranked[2].Key})
	}
}

func TestEvictionPolicy_ShadowCounterfactualsAndPreview(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)

	stateDir := t.TempDir()
	now := time.Now().UTC()
	ca := newCacheAnalyticsWithClock(stateDir, 0, func() time.Time { return now })
	setGlobalCacheAnalytics(ca)

	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	// Create 4 S3 items where hot.mkv happened to have the oldest LastAccessed (LRU would pick it first!)
	// even though it has 6 plays and 3 distinct viewers.
	entries := []struct {
		key      string
		size     int64
		hits     int64
		viewers  []string
		idleHrs  time.Duration
		mt       string
		comp     float64
	}{
		{"hot.mkv", 500 * 1024 * 1024, 6, []string{"v1", "v2", "v3"}, 10 * time.Hour, "series", 100},
		{"mid_high.mkv", 1 * 1024 * 1024 * 1024, 2, []string{"v1"}, 8 * time.Hour, "movie", 80},
		{"mid_low.mkv", 4 * 1024 * 1024 * 1024, 1, []string{"v1"}, 6 * time.Hour, "movie", 30},
		{"cold_unwatched.mkv", 10 * 1024 * 1024 * 1024, 0, nil, 4 * time.Hour, "movie", 0},
	}

	pool := make([]EvictionCandidate, 0, len(entries))
	for _, it := range entries {
		lastAcc := now.Add(-it.idleHrs).Unix()
		idx.mu.Lock()
		idx.entries[it.key] = &CacheIndexEntry{
			Key:              it.key,
			Tier:             IndexTierS3,
			Size:             it.size,
			CreatedAt:        lastAcc - 3600,
			LastAccessed:     lastAcc,
			LastServedAt:     lastAcc,
			AccessCount:      it.hits,
			DistinctViewers:  it.viewers,
			MaxCompletionPct: it.comp,
			MediaType:        it.mt,
			OriginSource:     "live",
		}
		idx.mu.Unlock()
		ent, _ := idx.Get(it.key)
		pool = append(pool, NewEvictionCandidateFromIndex(*ent, false))
	}

	// Populate BytesServed and SpacedHits for true play demand under Unified v2.
	idx.mu.Lock()
	idx.entries["hot.mkv"].BytesServed = 6 * 500 * 1024 * 1024
	idx.entries["hot.mkv"].SpacedHits = 3
	idx.entries["mid_high.mkv"].BytesServed = 1800 * 1024 * 1024
	idx.entries["mid_high.mkv"].SpacedHits = 2
	idx.entries["mid_low.mkv"].BytesServed = 1200 * 1024 * 1024
	idx.entries["mid_low.mkv"].SpacedHits = 1
	idx.mu.Unlock()
	pool = pool[:0]
	for _, it := range entries {
		ent, _ := idx.Get(it.key)
		pool = append(pool, NewEvictionCandidateFromIndex(*ent, false))
	}

	shadowPcts := ComputeShadowPercentiles(EvictCtxS3Evict, pool, nil, now)
	if shadowPcts["hot.mkv"] != 100.0 {
		t.Fatalf("expected hot.mkv shadow percentile = 100, got %.1f", shadowPcts["hot.mkv"])
	}
	if shadowPcts["cold_unwatched.mkv"] != 25.0 {
		t.Fatalf("expected cold_unwatched.mkv shadow percentile = 25, got %.1f", shadowPcts["cold_unwatched.mkv"])
	}

	// Simulate LRU mistakenly evicting hot.mkv, then user re-requesting it later
	hotEntry, _ := idx.Get("hot.mkv")
	ca.RecordEviction(*hotEntry, "s3_capacity", shadowPcts["hot.mkv"])
	if !ca.CheckAndRecordRemiss("hot.mkv", hotEntry.Title, hotEntry.MediaType, hotEntry.Size) {
		t.Fatal("expected hot.mkv re-miss match")
	}

	origCfg := GlobalConfig
	defer func() { GlobalConfig = origCfg }()
	GlobalConfig = &Config{StateDir: stateDir, EvictionPolicy: "scored"}

	resp := ca.BuildAnalyticsResponse(idx, "s3")
	if resp.Remiss.ShadowEvaluatedCount != 1 || resp.Remiss.ShadowTop25Count != 1 || resp.Remiss.ShadowTop25Pct != 100 {
		t.Fatalf("expected 100%% top-25 counterfactual proof, got %+v", resp.Remiss)
	}
	if resp.EvictionPreview == nil || resp.EvictionPreview.LivePolicy != "scored" || len(resp.EvictionPreview.LRUQueue) == 0 || len(resp.EvictionPreview.ScoredKeep) == 0 {
		t.Fatalf("expected non-empty scored eviction_preview in analytics response, got %+v", resp.EvictionPreview)
	}
	// Under LRU preview, hot.mkv is #1 next to evict, while Scored v2 ranks it #4 (last to evict)
	firstLRU := resp.EvictionPreview.LRUQueue[0]
	if firstLRU.Key != "hot.mkv" || firstLRU.LRURank != 1 || firstLRU.ScoredRank != 4 {
		t.Fatalf("unexpected first LRU preview item: %+v", firstLRU)
	}
	firstScored := resp.EvictionPreview.ScoredKeep[0]
	if firstScored.Key != "cold_unwatched.mkv" || firstScored.ScoredRank != 1 {
		t.Fatalf("expected cold_unwatched.mkv as #1 evict-first under ScoredKeep, got %+v", firstScored)
	}

	GlobalConfig = &Config{StateDir: stateDir, EvictionPolicy: "lru"}
	respLRU := ca.BuildAnalyticsResponse(idx, "s3")
	if respLRU.EvictionPreview == nil || respLRU.EvictionPreview.LivePolicy != "lru" {
		t.Fatalf("expected EVICTION_POLICY=lru override in preview, got %+v", respLRU.EvictionPreview)
	}
}

func TestCacheSimulator_TraceReplayAcrossRotatedJSONLAndEndpoint(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)

	stateDir := t.TempDir()
	GlobalConfig = &Config{StateDir: stateDir}

	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC).Unix()
	const gb = int64(1024 * 1024 * 1024)

	// Split trace across rotated backup (.jsonl.1) and current (.jsonl).
	// Also omit metadata on initial commit to exercise static metadata hydration from playback_end!
	olderEvents := []CacheEvent{
		{TS: t0, Type: "commit", Key: "hot_ep.mkv", Tier: IndexTierDisk, Size: 1 * gb, Origin: "live", MediaType: "unknown"},
		{TS: t0 + 60, Type: "playback_end", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MediaType: "series", Year: 2026, Title: "Hot Ep", MaxCompletionPct: 100},
		{TS: t0 + 300, Type: "playback_end", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "hit", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 100},
	}
	newerEvents := []CacheEvent{
		// Abandoned <10% watch of huge older movie pushes hot_ep.mkv to oldest LastAccessed (t0+300 < t0+3620)
		{TS: t0 + 3600, Type: "commit", Key: "big_abandoned.mkv", Tier: IndexTierDisk, Size: 2 * gb, Origin: "live", MediaType: "unknown"},
		{TS: t0 + 3620, Type: "playback_end", Key: "big_abandoned.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 2 * gb, ServedBytes: 100 * 1024 * 1024, MediaType: "movie", Year: 2008, Title: "Big Movie", MaxCompletionPct: 5},
		// Admitting 1GB filler past the 90m hot window (and >=3h abandon threshold) exceeds 3GB cap:
		// LRU evicts hot_ep.mkv (oldest access), Scored v2 evicts big_abandoned.mkv!
		{TS: t0 + 18000, Type: "commit", Key: "filler.mkv", Tier: IndexTierDisk, Size: 1 * gb, Origin: "live", MediaType: "movie", Title: "Filler"},
		{TS: t0 + 18010, Type: "playback_end", Key: "filler.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 90},
		// User re-watches hot_ep.mkv: real world suffered a remiss -> commit -> playback_end(miss) under LRU!
		{TS: t0 + 21600, Type: "remiss", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "l1_capacity", Size: 1 * gb},
		{TS: t0 + 21610, Type: "commit", Key: "hot_ep.mkv", Tier: IndexTierDisk, Size: 1 * gb, Origin: "live", MediaType: "series", Year: 2026},
		{TS: t0 + 21660, Type: "playback_end", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 100},
	}

	writeLines := func(path string, evs []CacheEvent) {
		var buf bytes.Buffer
		for _, ev := range evs {
			b, _ := json.Marshal(ev)
			buf.Write(b)
			buf.WriteByte('\n')
		}
		if err := os.WriteFile(path, buf.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
	writeLines(filepath.Join(stateDir, "cache_events.jsonl.1"), olderEvents)
	writeLines(filepath.Join(stateDir, "cache_events.jsonl"), newerEvents)

	simResp, err := SimulateFromEventLog(stateDir, SimulateRequest{
		Policy:        "scored",
		Tier:          "disk",
		CapacityBytes: 3 * gb,
	})
	if err != nil {
		t.Fatalf("SimulateFromEventLog failed: %v", err)
	}
	if simResp.EventsScanned != int64(len(olderEvents)+len(newerEvents)) {
		t.Fatalf("expected %d scanned events across .1 and main log, got %d", len(olderEvents)+len(newerEvents), simResp.EventsScanned)
	}
	if simResp.BaselineLRU.Remisses != 1 || simResp.Simulated.Remisses != 0 {
		t.Fatalf("expected LRU remiss=1 vs Scored remiss=0, got baseline=%+v simulated=%+v", simResp.BaselineLRU, simResp.Simulated)
	}
	if simResp.Delta.OriginBytesSavedDelta <= 0 || simResp.Delta.HitRatePctDelta <= 0 {
		t.Fatalf("expected positive scored savings delta, got %+v", simResp.Delta)
	}

	// Verify HTTP GET /api/cache/simulate
	reqGet := httptest.NewRequest(http.MethodGet, "/api/cache/simulate?policy=scored&tier=disk&capacity_bytes=3221225472", nil)
	recGet := httptest.NewRecorder()
	handleAPICacheSimulate(recGet, reqGet)
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET /api/cache/simulate status %d: %s", recGet.Code, recGet.Body.String())
	}
	var httpGetResp SimulateResponse
	if err := json.Unmarshal(recGet.Body.Bytes(), &httpGetResp); err != nil {
		t.Fatal(err)
	}
	if httpGetResp.Delta.OriginBytesSavedDelta <= 0 {
		t.Fatalf("expected HTTP GET simulation positive savings delta, got %+v", httpGetResp.Delta)
	}

	// Verify HTTP POST /api/cache/simulate with empty trace returns helpful LowDataWarning
	emptyDir := t.TempDir()
	GlobalConfig = &Config{StateDir: emptyDir}
	postBody, _ := json.Marshal(SimulateRequest{Policy: "scored"})
	reqPost := httptest.NewRequest(http.MethodPost, "/api/cache/simulate", bytes.NewReader(postBody))
	recPost := httptest.NewRecorder()
	handleAPICacheSimulate(recPost, reqPost)
	if recPost.Code != http.StatusOK {
		t.Fatalf("POST /api/cache/simulate status %d", recPost.Code)
	}
	var emptyResp SimulateResponse
	_ = json.Unmarshal(recPost.Body.Bytes(), &emptyResp)
	if emptyResp.LowDataWarning == "" {
		t.Fatalf("expected LowDataWarning on empty trace")
	}
}

func TestEvictionScorer_RecencyFallbackAndL1FinishedEpisodeLogic(t *testing.T) {
	now := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	l1Weights := DefaultL1ScoringWeights()
	s3Weights := DefaultS3ScoringWeights()

	// 1. Recency fallback: legacy items with AccessCount=0 & LastServedAt=0 use LastAccessed (not CreatedAt),
	// while unwatched prehydrates still anchor recency on CreatedAt.
	legacyRecent := EvictionCandidate{
		Key:          "legacy_recent.mkv",
		Size:         10 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-120 * time.Hour).Unix(),
		LastAccessed: now.Add(-20 * time.Hour).Unix(),
	}
	legacyStale := EvictionCandidate{
		Key:          "legacy_stale.mkv",
		Size:         10 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-120 * time.Hour).Unix(),
		LastAccessed: now.Add(-100 * time.Hour).Unix(),
	}
	if ScoreCandidate(EvictCtxS3Evict, legacyRecent, s3Weights, now) <= ScoreCandidate(EvictCtxS3Evict, legacyStale, s3Weights, now) {
		t.Fatal("expected legacy item with newer LastAccessed to outscore item with older LastAccessed when LastServedAt=0")
	}

	preFresh := EvictionCandidate{
		Key:          "pre_fresh.mkv",
		OriginSource: "prehydrate",
		Size:         2 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-2 * time.Hour).Unix(),
		LastAccessed: now.Add(-20 * time.Hour).Unix(),
	}
	preOld := EvictionCandidate{
		Key:          "pre_old.mkv",
		OriginSource: "prehydrate",
		Size:         2 * 1024 * 1024 * 1024,
		CreatedAt:    now.Add(-10 * time.Hour).Unix(),
		LastAccessed: now.Add(-20 * time.Hour).Unix(),
	}
	if ScoreCandidate(EvictCtxL1Evict, preFresh, l1Weights, now) <= ScoreCandidate(EvictCtxL1Evict, preOld, l1Weights, now) {
		t.Fatal("expected unwatched prehydrate to anchor recency and grace on CreatedAt")
	}

	// 2. L1: Fresh unwatched 9.5 GB prehydrate (<90m hot window) outscores finished 1.8 GB catalog episode (past 12m rewind grace)
	reacherPrehydrate := EvictionCandidate{
		Key:          "reacher_s02e02.mkv",
		Title:        "Reacher (2022) · S02E02",
		MediaType:    "series",
		ReleaseYear:  2022,
		OriginSource: "prehydrate",
		Size:         9500 * 1024 * 1024,
		CreatedAt:    now.Add(-80 * time.Minute).Unix(),
		LastAccessed: now.Add(-1 * time.Minute).Unix(),
	}
	jeopardyFinished := EvictionCandidate{
		Key:              "jeopardy_s01e39.mkv",
		Title:            "Pop Culture Jeopardy! (2024) · S01E39",
		MediaType:        "series",
		ReleaseYear:      2024,
		OriginSource:     "prehydrate",
		Size:             1800 * 1024 * 1024,
		CreatedAt:        now.Add(-4 * time.Hour).Unix(),
		LastAccessed:     now.Add(-3 * time.Hour).Unix(),
		LastServedAt:     now.Add(-3 * time.Hour).Unix(),
		AccessCount:      1,
		DistinctViewers:  1,
		BytesServed:      1800 * 1024 * 1024,
		MaxCompletionPct: 100,
	}
	if ScoreCandidate(EvictCtxL1Evict, reacherPrehydrate, l1Weights, now) <= ScoreCandidate(EvictCtxL1Evict, jeopardyFinished, l1Weights, now) {
		t.Fatalf("expected fresh 9.5GB prehydrate (%.1f) to outscore finished 1.8GB single-watch episode (%.1f) on L1",
			ScoreCandidate(EvictCtxL1Evict, reacherPrehydrate, l1Weights, now),
			ScoreCandidate(EvictCtxL1Evict, jeopardyFinished, l1Weights, now))
	}

	// 3. L1: Paused 50% catalog episode outscores finished 100% single-watch catalog episode
	pausedEp := jeopardyFinished
	pausedEp.Key = "paused_50.mkv"
	pausedEp.MaxCompletionPct = 50
	if ScoreCandidate(EvictCtxL1Evict, pausedEp, l1Weights, now) <= ScoreCandidate(EvictCtxL1Evict, jeopardyFinished, l1Weights, now) {
		t.Fatal("expected paused 50%% episode to outscore finished 100%% single-watch catalog episode on L1")
	}

	// 4. L1: Fresh weekly drop (recent AirDate or CatalogAddedAt) stays protected after 100% watch;
	// valid old AirDate takes strict precedence over a recent CatalogAddedAt import timestamp.
	weeklyDrop := jeopardyFinished
	weeklyDrop.Key = "weekly_drop.mkv"
	weeklyDrop.ReleaseYear = 2013
	weeklyDrop.AirDate = "2026-12-08"

	oldImportWithAirDate := jeopardyFinished
	oldImportWithAirDate.Key = "old_air_recent_import.mkv"
	oldImportWithAirDate.ReleaseYear = 2013
	oldImportWithAirDate.AirDate = "2020-05-01"
	oldImportWithAirDate.CatalogAddedAt = now.Add(-2 * 24 * time.Hour).Unix()

	if ScoreCandidate(EvictCtxL1Evict, weeklyDrop, l1Weights, now) <= ScoreCandidate(EvictCtxL1Evict, oldImportWithAirDate, l1Weights, now) {
		t.Fatal("expected fresh AirDate weekly drop to outscore older-AirDate episode even if CatalogAddedAt is recent")
	}

	recentImportNoAirDate := jeopardyFinished
	recentImportNoAirDate.Key = "recent_import_no_air.mkv"
	recentImportNoAirDate.ReleaseYear = 2013
	recentImportNoAirDate.AirDate = ""
	recentImportNoAirDate.CatalogAddedAt = now.Add(-2 * 24 * time.Hour).Unix()
	if ScoreCandidate(EvictCtxL1Evict, recentImportNoAirDate, l1Weights, now) <= ScoreCandidate(EvictCtxL1Evict, oldImportWithAirDate, l1Weights, now) {
		t.Fatal("expected recent CatalogAddedAt (without older AirDate) to qualify as fresh drop")
	}

	// 5. L1: Multi-watch series episode (BytesServed >= 1.65*Size or DistinctViewers >= 2) avoids finished penalty
	multiWatchEp := jeopardyFinished
	multiWatchEp.Key = "multi_watch.mkv"
	multiWatchEp.BytesServed = 2 * jeopardyFinished.Size
	if ScoreCandidate(EvictCtxL1Evict, multiWatchEp, l1Weights, now) <= ScoreCandidate(EvictCtxL1Evict, jeopardyFinished, l1Weights, now) {
		t.Fatal("expected multi-watch episode to avoid FinishedEpisodePenalty")
	}

	// 6. S3: 100% finished episode outscores <10% abandoned dud past AbandonIdleHours (24h)
	if s3Weights.FinishedEpisodePenalty != 2.0 {
		t.Fatalf("expected S3 FinishedEpisodePenalty=2.0, got %v", s3Weights.FinishedEpisodePenalty)
	}
	finishedS3 := jeopardyFinished
	finishedS3.LastAccessed = now.Add(-30 * time.Hour).Unix()
	finishedS3.LastServedAt = now.Add(-30 * time.Hour).Unix()

	abandonedS3 := finishedS3
	abandonedS3.Key = "abandoned_s3.mkv"
	abandonedS3.BytesServed = 50 * 1024 * 1024
	abandonedS3.MaxCompletionPct = 5
	if ScoreCandidate(EvictCtxS3Evict, finishedS3, s3Weights, now) <= ScoreCandidate(EvictCtxS3Evict, abandonedS3, s3Weights, now) {
		t.Fatal("expected S3 scorer to keep 100%% completion ahead of 5%% abandoned dud past 24h")
	}
}

func TestCacheSimulator_ColdStartPreTraceHitsDoNotInflateRemisses(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)

	stateDir := t.TempDir()
	GlobalConfig = &Config{StateDir: stateDir}
	const gb = int64(1024 * 1024 * 1024)
	t0 := time.Date(2026, 12, 9, 22, 0, 0, 0, time.UTC).Unix()

	// Pre-trace resident item gets a HIT at the start of the trace (with plenty of room -> 0 evictions)
	eventsNoEvict := []CacheEvent{
		{TS: t0, Type: "playback_end", Key: "pre_s3.mkv", Tier: IndexTierS3, Reason: "hit", Size: 2 * gb, ServedBytes: 2 * gb, MediaType: "movie", Title: "Home Alone (1990)"},
		{TS: t0 + 7200, Type: "commit", Key: "new_ep.mkv", Tier: IndexTierS3, Size: 1 * gb, Origin: "live", MediaType: "series", Title: "New Show (2026) · S01E01"},
		{TS: t0 + 7260, Type: "playback_end", Key: "new_ep.mkv", Tier: IndexTierS3, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 100},
	}
	var buf bytes.Buffer
	for _, ev := range eventsNoEvict {
		b, _ := json.Marshal(ev)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(filepath.Join(stateDir, "cache_events.jsonl"), buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}

	simLarge, err := SimulateFromEventLog(stateDir, SimulateRequest{
		Policy:        "scored",
		Tier:          "s3",
		CapacityBytes: 50 * gb,
	})
	if err != nil {
		t.Fatalf("SimulateFromEventLog large failed: %v", err)
	}
	if simLarge.BaselineLRU.ColdStartHits != 1 || simLarge.BaselineLRU.CacheHits != 1 ||
		simLarge.BaselineLRU.Remisses != 0 || simLarge.BaselineLRU.BytesDownloaded != 1*gb {
		t.Fatalf("unexpected cold-start accounting with large cap: %+v", simLarge.BaselineLRU)
	}
	if simLarge.LowDataWarning == "" {
		t.Fatalf("expected LowDataWarning when capacity is not exceeded (0 evictions)")
	}

	// Tight 3GB cap: warm-admitted pre_s3.mkv (2GB) is evicted when big_movie.mkv (3GB) commits,
	// so a subsequent HIT on pre_s3.mkv MUST count as a real simulated remiss (=1).
	eventsWithEvict := append(eventsNoEvict[:1],
		CacheEvent{TS: t0 + 1800, Type: "commit", Key: "big_movie.mkv", Tier: IndexTierS3, Size: 3 * gb, Origin: "live", MediaType: "movie", Year: 2012},
		CacheEvent{TS: t0 + 1860, Type: "playback_end", Key: "big_movie.mkv", Tier: IndexTierS3, Reason: "miss", Size: 3 * gb, ServedBytes: 3 * gb, MaxCompletionPct: 100},
		CacheEvent{TS: t0 + 5400, Type: "playback_end", Key: "pre_s3.mkv", Tier: IndexTierS3, Reason: "hit", Size: 2 * gb, ServedBytes: 2 * gb, MediaType: "movie", Title: "Home Alone (1990)"},
	)
	buf.Reset()
	for _, ev := range eventsWithEvict {
		b, _ := json.Marshal(ev)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(filepath.Join(stateDir, "cache_events.jsonl"), buf.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}

	simTight, err := SimulateFromEventLog(stateDir, SimulateRequest{
		Policy:        "scored",
		Tier:          "s3",
		CapacityBytes: 3 * gb,
	})
	if err != nil {
		t.Fatalf("SimulateFromEventLog tight failed: %v", err)
	}
	if simTight.BaselineLRU.ColdStartHits != 1 || simTight.BaselineLRU.Remisses != 1 ||
		simTight.Simulated.ColdStartHits != 1 || simTight.Simulated.Remisses != 1 {
		t.Fatalf("expected warm-admitted then evicted item to record 1 remiss, got baseline=%+v simulated=%+v", simTight.BaselineLRU, simTight.Simulated)
	}
}

func TestEvictionPolicy_ConfigDefaultsAndUnifiedV2Invariants(t *testing.T) {
	t.Run("ConfigDefaultsAndValidation", func(t *testing.T) {
		t.Setenv("EVICTION_POLICY", "")
		if got := (*Config)(nil).GetEvictionPolicy(); got != "scored" {
			t.Fatalf("nil Config GetEvictionPolicy = %q, want scored", got)
		}
		cfg := parseConfigFromEnv()
		if cfg.GetEvictionPolicy() != "scored" {
			t.Fatalf("default EVICTION_POLICY = %q, want scored", cfg.GetEvictionPolicy())
		}
		if warns := detectLegacyConfigWarnings(); len(warns) != 0 {
			t.Fatalf("unexpected warnings for empty EVICTION_POLICY: %v", warns)
		}

		t.Setenv("EVICTION_POLICY", "lru")
		if got := parseConfigFromEnv().GetEvictionPolicy(); got != "lru" {
			t.Fatalf("EVICTION_POLICY=lru got %q, want lru", got)
		}

		t.Setenv("EVICTION_POLICY", "bogus")
		warns := detectLegacyConfigWarnings()
		if len(warns) == 0 {
			t.Fatal("expected warning for invalid EVICTION_POLICY=bogus")
		}
		if got := parseConfigFromEnv().GetEvictionPolicy(); got != "scored" {
			t.Fatalf("invalid EVICTION_POLICY fallback got %q, want scored", got)
		}
	})

	now := time.Date(2026, 12, 16, 18, 0, 0, 0, time.UTC)
	l1W := DefaultL1ScoringWeights()
	s3W := DefaultS3ScoringWeights()

	t.Run("ThreeBandHotWindowAndAlreadyOnS3Protection", func(t *testing.T) {
		activeMovie := EvictionCandidate{
			Key: "active_movie.mkv", MediaType: "movie", AlreadyOnS3: true, OriginSource: "live",
			Size: 8 * 1024 * 1024 * 1024, CreatedAt: now.Add(-60 * time.Minute).Unix(),
			LastAccessed: now.Add(-10 * time.Minute).Unix(), LastServedAt: now.Add(-10 * time.Minute).Unix(),
			AccessCount: 3, BytesServed: 3 * 1024 * 1024 * 1024, MaxCompletionPct: 45,
		}
		waitingPre := EvictionCandidate{
			Key: "waiting_pre.mkv", MediaType: "series", AlreadyOnS3: true, OriginSource: "prehydrate",
			Size: 4 * 1024 * 1024 * 1024, CreatedAt: now.Add(-50 * time.Minute).Unix(),
			LastAccessed: now.Add(-50 * time.Minute).Unix(), AccessCount: 0,
		}
		finishedEp := EvictionCandidate{
			Key: "finished_ep.mkv", MediaType: "series", AlreadyOnS3: false, OriginSource: "prehydrate",
			Size: 2 * 1024 * 1024 * 1024, CreatedAt: now.Add(-3 * time.Hour).Unix(),
			LastAccessed: now.Add(-30 * time.Minute).Unix(), LastServedAt: now.Add(-30 * time.Minute).Unix(),
			AccessCount: 1, BytesServed: 2 * 1024 * 1024 * 1024, MaxCompletionPct: 100,
		}
		ranked := RankCandidates(EvictCtxL1Demote, []EvictionCandidate{activeMovie, waitingPre, finishedEp}, "scored", &l1W, now)
		if ranked[0].Key != "finished_ep.mkv" || ranked[1].Key != "waiting_pre.mkv" || ranked[2].Key != "active_movie.mkv" {
			t.Fatalf("unexpected 3-band scored order: %v, %v, %v", ranked[0].Key, ranked[1].Key, ranked[2].Key)
		}

		// Among two cooled non-hot items, AlreadyOnS3=true still demotes first for free local reclaim.
		coldBacked := finishedEp
		coldBacked.Key = "cold_backed.mkv"
		coldBacked.AlreadyOnS3 = true
		coldUnbacked := finishedEp
		coldUnbacked.Key = "cold_unbacked.mkv"
		coldUnbacked.AlreadyOnS3 = false
		coldUnbacked.LastAccessed = now.Add(-4 * time.Hour).Unix()
		coldUnbacked.LastServedAt = now.Add(-4 * time.Hour).Unix()
		rankedCold := RankCandidates(EvictCtxL1Demote, []EvictionCandidate{coldUnbacked, coldBacked}, "scored", &l1W, now)
		if rankedCold[0].Key != "cold_backed.mkv" {
			t.Fatalf("expected cold_backed.mkv evicted before cold_unbacked.mkv, got %s", rankedCold[0].Key)
		}
	})

	t.Run("SippyClientImmunityVsMultiWatchAndReentry", func(t *testing.T) {
		sippyMovie := EvictionCandidate{
			Key: "sippy.mkv", MediaType: "movie", Size: 6 * 1024 * 1024 * 1024,
			CreatedAt: now.Add(-48 * time.Hour).Unix(), LastAccessed: now.Add(-36 * time.Hour).Unix(),
			LastServedAt: now.Add(-36 * time.Hour).Unix(), AccessCount: 10, SpacedHits: 1,
			BytesServed: 6300 * 1024 * 1024, MaxCompletionPct: 100,
		}
		trueMulti := sippyMovie
		trueMulti.Key = "multi.mkv"
		trueMulti.AccessCount = 3
		trueMulti.SpacedHits = 2
		trueMulti.BytesServed = 15 * 1024 * 1024 * 1024

		reentered := sippyMovie
		reentered.Key = "reentry.mkv"
		reentered.AccessCount = 2
		reentered.ReentryCount = 1

		if ScoreCandidate(EvictCtxS3Evict, trueMulti, s3W, now) <= ScoreCandidate(EvictCtxS3Evict, sippyMovie, s3W, now) {
			t.Fatal("expected true multi-watch to outscore sippy 10-reconnect single watch")
		}
		if ScoreCandidate(EvictCtxS3Evict, reentered, s3W, now) <= ScoreCandidate(EvictCtxS3Evict, sippyMovie, s3W, now) {
			t.Fatal("expected ghost re-entry to outscore sippy single watch")
		}
	})

	t.Run("SeriesProgressPersistenceAndEnrichment", func(t *testing.T) {
		stateDir := t.TempDir()
		idxPath := filepath.Join(stateDir, "s3_index.json")
		t0 := now.Add(-4 * time.Hour)
		curT := t0
		idx := NewCacheIndex(idxPath)
		idx.nowFn = func() time.Time { return curT }

		metaEp1 := VODMetadata{Title: "Foundation (2021) · S03E01", MediaType: "series", SeriesID: "f-2021", SeasonNumber: 3, EpisodeNumber: 1}
		metaEp2 := VODMetadata{Title: "Foundation (2021) · S03E02", MediaType: "series", SeriesID: "f-2021", SeasonNumber: 3, EpisodeNumber: 2}
		metaEp8 := VODMetadata{Title: "Foundation (2021) · S03E08", MediaType: "series", SeriesID: "f-2021", SeasonNumber: 3, EpisodeNumber: 8}

		idx.RecordCommitWithContext("ep1.mkv", FileMeta{TotalSize: 2000}, IndexTierS3, "live", metaEp1, 1, nil)
		idx.RecordCommitWithContext("ep2.mkv", FileMeta{TotalSize: 2000}, IndexTierS3, "prehydrate", metaEp2, 0, nil)
		curT = t0.Add(2 * time.Hour)
		idx.RecordCommitWithContext("ep8.mkv", FileMeta{TotalSize: 2000}, IndexTierS3, "live", metaEp8, 1, nil)
		idx.RecordPlaybackCompletion("ep8.mkv", 100)
		curT = t0.Add(3 * time.Hour)
		idx.RecordPlaybackSession("ep1.mkv", "", 2000, IndexTierS3, "v1", metaEp1, true)
		idx.RecordGhostReentry("ep1.mkv")
		if err := idx.Flush(); err != nil {
			t.Fatalf("Flush error: %v", err)
		}

		reloaded := NewCacheIndex(idxPath)
		reloaded.nowFn = func() time.Time { return now }
		if err := reloaded.Load(); err != nil {
			t.Fatalf("Load error: %v", err)
		}
		sc := reloaded.SnapshotScoringContext()
		if sc == nil || sc.GhostReentries["ep1.mkv"] != 1 {
			t.Fatalf("expected persisted GhostReentries[ep1.mkv]=1, got %+v", sc)
		}
		ep2, _ := reloaded.Get("ep2.mkv")
		ep8, _ := reloaded.Get("ep8.mkv")
		cands := []EvictionCandidate{
			NewEvictionCandidateFromIndex(*ep2, false),
			NewEvictionCandidateFromIndex(*ep8, false),
		}
		EnrichCandidatesWithScoringContext(cands, sc, s3W.TrailingAheadWindowHours, now)
		if !cands[0].TrailingCursorAhead || !cands[0].BehindSeriesFrontier {
			t.Fatalf("expected ep2 TrailingCursorAhead=true & BehindSeriesFrontier=true, got %+v", cands[0])
		}
	})

	t.Run("AbandonedDudStripsFreshBonusVsPausedResumeAndLegacy", func(t *testing.T) {
		abandonedNew := EvictionCandidate{
			Key: "wildwood_2026.mkv", MediaType: "movie", ReleaseYear: now.Year(),
			Size: 8 * 1024 * 1024 * 1024, CreatedAt: now.Add(-30 * time.Hour).Unix(),
			LastAccessed: now.Add(-30 * time.Hour).Unix(), LastServedAt: now.Add(-30 * time.Hour).Unix(),
			AccessCount: 1, BytesServed: 200 * 1024 * 1024, MaxCompletionPct: 3.3,
		}
		pausedResume := EvictionCandidate{
			Key: "paused_15pct.mkv", MediaType: "movie", ReleaseYear: 2015,
			Size: 8 * 1024 * 1024 * 1024, CreatedAt: now.Add(-30 * time.Hour).Unix(),
			LastAccessed: now.Add(-30 * time.Hour).Unix(), LastServedAt: now.Add(-30 * time.Hour).Unix(),
			AccessCount: 1, BytesServed: 1200 * 1024 * 1024, MaxCompletionPct: 15.0,
		}
		legacyItem := EvictionCandidate{
			Key: "legacy_0pct.mkv", MediaType: "movie", ReleaseYear: 2020,
			Size: 8 * 1024 * 1024 * 1024, CreatedAt: now.Add(-30 * time.Hour).Unix(),
			LastAccessed: now.Add(-30 * time.Hour).Unix(), LastServedAt: now.Add(-30 * time.Hour).Unix(),
			AccessCount: 1, BytesServed: 0, MaxCompletionPct: 0,
		}
		if ScoreCandidate(EvictCtxS3Evict, pausedResume, s3W, now) <= ScoreCandidate(EvictCtxS3Evict, abandonedNew, s3W, now) {
			t.Fatal("expected 15% paused resume to outscore 3.3% 2026 abandoned dud")
		}
		if ScoreCandidate(EvictCtxS3Evict, legacyItem, s3W, now) <= ScoreCandidate(EvictCtxS3Evict, abandonedNew, s3W, now) {
			t.Fatal("expected legacy item with 0 completion/bytes not to be falsely penalized as abandoned")
		}
	})

	t.Run("SimulatorUnbiasedL1HybridAndPartialWeightsPOST", func(t *testing.T) {
		saveAndRestoreAnalyticsGlobals(t)
		stateDir := t.TempDir()
		GlobalConfig = &Config{StateDir: stateDir}
		const gb = int64(1024 * 1024 * 1024)
		t0 := now.Add(-48 * time.Hour).Unix()

		events := []CacheEvent{
			{TS: t0, Type: "commit", Key: "ep1.mkv", Tier: IndexTierDisk, Size: 2 * gb, Origin: "prehydrate", MediaType: "unknown"},
			{TS: t0 + 1800, Type: "commit", Key: "dud.mkv", Tier: IndexTierDisk, Size: 2 * gb, Origin: "live", MediaType: "unknown"},
			{TS: t0 + 1900, Type: "playback_end", Key: "dud.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 2 * gb, ServedBytes: 100 * 1024 * 1024, MediaType: "movie", Year: 2010, MaxCompletionPct: 4},
			{TS: t0 + 18000, Type: "commit", Key: "filler.mkv", Tier: IndexTierDisk, Size: 1 * gb, Origin: "live", MediaType: "movie"},
			{TS: t0 + 18060, Type: "playback_end", Key: "filler.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 100},
			{TS: t0 + 19000, Type: "playback_end", Key: "ep1.mkv", Tier: IndexTierS3, Reason: "hit", Size: 2 * gb, ServedBytes: 2 * gb, MediaType: "series", SeasonNumber: 1, EpisodeNumber: 2, MaxCompletionPct: 100},
		}
		var buf bytes.Buffer
		for _, ev := range events {
			b, _ := json.Marshal(ev)
			buf.Write(b)
			buf.WriteByte('\n')
		}
		if err := os.WriteFile(filepath.Join(stateDir, "cache_events.jsonl"), buf.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}

		// Unbiased disk L1 at 4GB cap: ep1 (2GB) + dud (2GB) both fit initially; when filler (1GB) arrives 5h later, LRU evicts ep1, v2 evicts dud and keeps ep1!
		diskSim, err := SimulateFromEventLog(stateDir, SimulateRequest{Policy: "scored", Tier: "disk", CapacityBytes: 4 * gb})
		if err != nil {
			t.Fatalf("disk sim error: %v", err)
		}
		if diskSim.BaselineLRU.Remisses != 1 || diskSim.Simulated.Remisses != 0 {
			t.Fatalf("expected unbiased L1 v2 to avoid LRU L1 remiss, got base=%+v sim=%+v", diskSim.BaselineLRU, diskSim.Simulated)
		}

		hybSim, err := SimulateFromEventLog(stateDir, SimulateRequest{Policy: "scored", Tier: "hybrid", CapacityBytes: 4 * gb, S3CapacityBytes: 20 * gb})
		if err != nil {
			t.Fatalf("hybrid sim error: %v", err)
		}
		if hybSim.Simulated.L1CacheHits <= hybSim.BaselineLRU.L1CacheHits {
			t.Fatalf("expected hybrid v2 to earn more L1 hits than LRU, got base=%+v sim=%+v", hybSim.BaselineLRU, hybSim.Simulated)
		}

		body := `{"tier":"s3","capacity_bytes":21474836480,"weights":{"size_penalty_weight":4.5}}`
		req := httptest.NewRequest(http.MethodPost, "/api/cache/simulate", bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		handleAPICacheSimulate(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/cache/simulate partial weights status %d: %s", rec.Code, rec.Body.String())
		}
		var partialResp SimulateResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &partialResp); err != nil {
			t.Fatal(err)
		}
		if partialResp.WeightsUsed.SizePenaltyWeight != 4.5 || partialResp.WeightsUsed.HotWindowHours != DefaultS3ScoringWeights().HotWindowHours {
			t.Fatalf("partial weights override lost defaults: %+v", partialResp.WeightsUsed)
		}
	})
}
