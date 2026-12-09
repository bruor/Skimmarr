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

	resp := ca.BuildAnalyticsResponse(idx, "s3")
	if resp.Remiss.ShadowEvaluatedCount != 1 || resp.Remiss.ShadowTop25Count != 1 || resp.Remiss.ShadowTop25Pct != 100 {
		t.Fatalf("expected 100%% top-25 counterfactual proof, got %+v", resp.Remiss)
	}
	if resp.EvictionPreview == nil || resp.EvictionPreview.LivePolicy != "lru" || len(resp.EvictionPreview.LRUQueue) == 0 {
		t.Fatalf("expected non-empty eviction_preview in analytics response, got %+v", resp.EvictionPreview)
	}
	// Under LRU preview, hot.mkv is #1 next to evict, while Scored ranks it #4 (last to evict)
	firstLRU := resp.EvictionPreview.LRUQueue[0]
	if firstLRU.Key != "hot.mkv" || firstLRU.LRURank != 1 || firstLRU.ScoredRank != 4 {
		t.Fatalf("unexpected first LRU preview item: %+v", firstLRU)
	}
}

func TestCacheSimulator_TraceReplayAcrossRotatedJSONLAndEndpoint(t *testing.T) {
	saveAndRestoreAnalyticsGlobals(t)

	stateDir := t.TempDir()
	GlobalConfig = &Config{StateDir: stateDir}

	t0 := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC).Unix()
	const gb = int64(1024 * 1024 * 1024)

	// Split trace across rotated backup (.jsonl.1) and current (.jsonl)
	olderEvents := []CacheEvent{
		{TS: t0, Type: "commit", Key: "hot_ep.mkv", Tier: IndexTierDisk, Size: 1 * gb, Origin: "live", MediaType: "series", Year: 2026, Title: "Hot Ep"},
		{TS: t0 + 60, Type: "playback_end", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 100},
		{TS: t0 + 300, Type: "playback_end", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "hit", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 100},
	}
	newerEvents := []CacheEvent{
		// Single abandoned watch of huge older movie pushes hot_ep.mkv to oldest LastAccessed (t0+300 < t0+3600)
		{TS: t0 + 3600, Type: "commit", Key: "big_abandoned.mkv", Tier: IndexTierDisk, Size: 2 * gb, Origin: "live", MediaType: "movie", Year: 2008, Title: "Big Movie"},
		{TS: t0 + 3620, Type: "playback_end", Key: "big_abandoned.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 2 * gb, ServedBytes: 200 * 1024 * 1024, MaxCompletionPct: 10},
		// Admitting 1GB filler exceeds 3GB cap: LRU evicts hot_ep.mkv (oldest access), Scored evicts big_abandoned.mkv!
		{TS: t0 + 7200, Type: "commit", Key: "filler.mkv", Tier: IndexTierDisk, Size: 1 * gb, Origin: "live", MediaType: "movie", Title: "Filler"},
		{TS: t0 + 7210, Type: "playback_end", Key: "filler.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 90},
		// User re-watches hot_ep.mkv: real world suffered a remiss -> commit -> playback_end(miss) under LRU!
		{TS: t0 + 10800, Type: "remiss", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "l1_capacity", Size: 1 * gb},
		{TS: t0 + 10810, Type: "commit", Key: "hot_ep.mkv", Tier: IndexTierDisk, Size: 1 * gb, Origin: "live", MediaType: "series", Year: 2026},
		{TS: t0 + 10860, Type: "playback_end", Key: "hot_ep.mkv", Tier: IndexTierDisk, Reason: "miss", Size: 1 * gb, ServedBytes: 1 * gb, MaxCompletionPct: 100},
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
