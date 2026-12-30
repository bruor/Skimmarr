package eviction

import (
	"testing"
	"time"
)

func TestRankCandidatesZonesAndLRUTieBreaking(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0).UTC()
	cands := []EvictionCandidate{
		{
			Key:          "hot-active-on-s3.mkv",
			OriginSource: "live",
			AccessCount:  1,
			BytesServed:  100,
			Size:         1000,
			AlreadyOnS3:  true,
			LastServedAt: now.Add(-10 * time.Minute).Unix(),
		},
		{
			Key:          "cold-finished.mkv",
			OriginSource: "live",
			AccessCount:  1,
			MaxCompletionPct: 100,
			BytesServed:  1000,
			Size:         1000,
			LastServedAt: now.Add(-2 * time.Hour).Unix(),
		},
		{
			Key:          "cold-on-s3.mkv",
			OriginSource: "live",
			AccessCount:  1,
			MaxCompletionPct: 100,
			BytesServed:  1000,
			Size:         1000,
			AlreadyOnS3:  true,
			LastServedAt: now.Add(-2 * time.Hour).Unix(),
		},
	}

	scored := RankCandidates(EvictCtxL1Evict, cands, "scored", nil, now)
	if scored[0].Key != "cold-on-s3.mkv" || scored[len(scored)-1].Key != "hot-active-on-s3.mkv" {
		t.Fatalf("expected cold-on-s3 evicted first and Band 1A hot item protected last, got %+v", scored)
	}
	_, band, tags := ExplainCandidateScore(EvictCtxL1Evict, cands[0], DefaultL1ScoringWeights(), now)
	if band != "1A" || len(tags) == 0 {
		t.Fatalf("expected Band 1A with tags, got band=%q tags=%v", band, tags)
	}

	lru := RankCandidates(EvictCtxL1Evict, cands, "lru", nil, now)
	if lru[0].Key != "cold-on-s3.mkv" || lru[1].Key != "hot-active-on-s3.mkv" {
		t.Fatalf("expected LRU mode to prioritize AlreadyOnS3 then age, got %+v", lru)
	}

	pct := ComputeShadowPercentiles(EvictCtxL1Evict, cands, nil, now)
	if pct["hot-active-on-s3.mkv"] <= pct["cold-on-s3.mkv"] {
		t.Fatalf("expected hot item percentile > cold item percentile, got %+v", pct)
	}
}

func TestScoreL1AdmissionAndSizeSharePenalty(t *testing.T) {
	t.Parallel()
	const gib = int64(1024 * 1024 * 1024)
	now := time.Unix(1_700_000_000, 0).UTC()
	w := DefaultL1ScoringWeights()
	smallCap := 30 * gib
	largeCap := 500 * gib

	largeMovie := EvictionCandidate{
		Key:          "big-movie.mkv",
		Size:         14 * gib,
		OriginSource: "live",
		MediaType:    "movie",
		ReleaseYear:  2018,
	}
	largeMovieSmallScore := ScoreL1Admission(largeMovie, smallCap, w, now)
	largeMovieLargeScore := ScoreL1Admission(largeMovie, largeCap, w, now)
	if largeMovieSmallScore >= -55 {
		t.Fatalf("expected heavy quadratic penalty for 14GiB movie on 30GiB L1, got %.1f", largeMovieSmallScore)
	}
	if largeMovieLargeScore < 26.0 || largeMovieLargeScore > 28.0 {
		t.Fatalf("expected ~26.9 score for 14GiB movie on 500GiB L1, got %.1f", largeMovieLargeScore)
	}

	prehydrateEp := EvictionCandidate{
		Key:          "binge-ep.mkv",
		Size:         2 * gib,
		OriginSource: "prehydrate",
		MediaType:    "series",
	}
	prehydrateScore := ScoreL1Admission(prehydrateEp, smallCap, w, now)
	if prehydrateScore < 60.0 {
		t.Fatalf("expected high score for 2GiB binge prehydrate on 30GiB L1, got %.1f", prehydrateScore)
	}

	// 1. Free space (bytesNeeded <= 0) admits even a large non-fresh movie with zero displacement.
	if admit, _, reason := ShouldAdmitToL1AgainstVictims(largeMovieSmallScore, 0, nil, w.L1AdmissionMargin); !admit || reason != "" {
		t.Fatalf("expected free-space admission to accept large movie, got admit=%v reason=%q", admit, reason)
	}

	// 2. Full 30GiB L1 with warm victims (score=25) and margin=5 (threshold=30):
	//    rejects 14GiB movie, rejects near-tie (28 <= 30), admits binge prehydrate (> 30).
	warmVictims := []ScoredCandidate{
		{EvictionCandidate: EvictionCandidate{Key: "w1.mkv", Size: 10 * gib}, Score: 25.0},
		{EvictionCandidate: EvictionCandidate{Key: "w2.mkv", Size: 10 * gib}, Score: 25.0},
	}
	if admit, maxV, reason := ShouldAdmitToL1AgainstVictims(largeMovieSmallScore, 14*gib, warmVictims, w.L1AdmissionMargin); admit || maxV != 25.0 || reason == "" {
		t.Fatalf("expected 14GiB movie rejected against warm victims, got admit=%v maxV=%.1f reason=%q", admit, maxV, reason)
	}
	if admit, _, reason := ShouldAdmitToL1AgainstVictims(28.0, 2*gib, warmVictims, w.L1AdmissionMargin); admit || reason == "" {
		t.Fatalf("expected near-tie 28 <= 25+5 rejected by margin, got admit=%v reason=%q", admit, reason)
	}
	if admit, _, reason := ShouldAdmitToL1AgainstVictims(prehydrateScore, 2*gib, warmVictims, w.L1AdmissionMargin); !admit {
		t.Fatalf("expected binge prehydrate admitted against warm victims, got reason=%q", reason)
	}

	// 3. Full 500GiB L1 with stale 5-day-old victims (score=2) + margin=5 (threshold=7):
	//    admits 14GiB movie (~18.7 > 7.0).
	staleVictims := []ScoredCandidate{
		{EvictionCandidate: EvictionCandidate{Key: "s1.mkv", Size: 16 * gib}, Score: 2.0},
	}
	if admit, maxV, reason := ShouldAdmitToL1AgainstVictims(largeMovieLargeScore, 14*gib, staleVictims, w.L1AdmissionMargin); !admit || maxV != 2.0 {
		t.Fatalf("expected 14GiB movie admitted on 500GiB L1 against stale victim, got admit=%v maxV=%.1f reason=%q", admit, maxV, reason)
	}

	// 4. Full L1 with Band 1B hot victims (score=1150): rejects normal arrivals.
	hotVictims := []ScoredCandidate{
		{EvictionCandidate: EvictionCandidate{Key: "h1.mkv", Size: 4 * gib}, Score: 1150.0},
	}
	if admit, maxV, reason := ShouldAdmitToL1AgainstVictims(prehydrateScore, 2*gib, hotVictims, w.L1AdmissionMargin); admit || maxV != 1150.0 || reason == "" {
		t.Fatalf("expected normal arrival rejected against Band 1B victim, got admit=%v maxV=%.1f reason=%q", admit, maxV, reason)
	}

	// 5. Quadratic size-share penalty affects L1 eviction ranking, never S3 eviction ranking.
	smallCold := EvictionCandidate{
		Key:          "small-cold.mkv",
		Size:         1 * gib,
		LastServedAt: now.Add(-6 * time.Hour).Unix(),
		AccessCount:  1,
		L1CapBytes:   smallCap,
	}
	hugeCold := EvictionCandidate{
		Key:          "huge-cold.mkv",
		Size:         12 * gib,
		LastServedAt: now.Add(-6 * time.Hour).Unix(),
		AccessCount:  1,
		L1CapBytes:   smallCap,
	}
	l1Diff := ScoreCandidate(EvictCtxL1Evict, smallCold, w, now) - ScoreCandidate(EvictCtxL1Evict, hugeCold, w, now)
	s3Diff := ScoreCandidate(EvictCtxS3Evict, smallCold, w, now) - ScoreCandidate(EvictCtxS3Evict, hugeCold, w, now)
	if l1Diff <= s3Diff+50.0 {
		t.Fatalf("expected strong quadratic L1 size-share penalty gap vs S3 (l1Diff=%.1f s3Diff=%.1f)", l1Diff, s3Diff)
	}
}

func TestIsLifecycleReadyForS3Prestage(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0).UTC()
	w := DefaultL1ScoringWeights()

	cases := []struct {
		name     string
		cand     EvictionCandidate
		watching bool
		want     bool
		reason   string
	}{
		{
			name:     "active_watch",
			cand:     EvictionCandidate{Key: "ep.mkv", OriginSource: "prehydrate", MediaType: "series", CreatedAt: now.Add(-10 * time.Minute).Unix()},
			watching: true,
			want:     true,
			reason:   "active_watch",
		},
		{
			name:   "committed_movie",
			cand:   EvictionCandidate{Key: "movie.mkv", OriginSource: "live", MediaType: "movie", CreatedAt: now.Add(-10 * time.Minute).Unix()},
			want:   true,
			reason: "movie_on_l1",
		},
		{
			name:   "finished_episode",
			cand:   EvictionCandidate{Key: "fin.mkv", OriginSource: "live", MediaType: "series", AccessCount: 1, MaxCompletionPct: 95, CreatedAt: now.Add(-30 * time.Minute).Unix(), LastAccessed: now.Add(-20 * time.Minute).Unix()},
			want:   true,
			reason: "finished_or_behind",
		},
		{
			name:   "fresh_unwatched_prehydrate_hot",
			cand:   EvictionCandidate{Key: "pre-hot.mkv", OriginSource: "prehydrate", MediaType: "series", AccessCount: 0, CreatedAt: now.Add(-30 * time.Minute).Unix(), LastAccessed: now.Add(-30 * time.Minute).Unix()},
			want:   false,
			reason: "prehydrate_hot",
		},
		{
			name:   "unwatched_prehydrate_in_grace",
			cand:   EvictionCandidate{Key: "pre-grace.mkv", OriginSource: "prehydrate", MediaType: "series", AccessCount: 0, CreatedAt: now.Add(-3 * time.Hour).Unix(), LastAccessed: now.Add(-3 * time.Hour).Unix()},
			want:   false,
			reason: "prehydrate_grace",
		},
		{
			name:   "paused_resume_under_12h",
			cand:   EvictionCandidate{Key: "paused.mkv", OriginSource: "live", MediaType: "series", AccessCount: 1, MaxCompletionPct: 45, BytesServed: 450, Size: 1000, CreatedAt: now.Add(-5 * time.Hour).Unix(), LastAccessed: now.Add(-4 * time.Hour).Unix(), LastServedAt: now.Add(-4 * time.Hour).Unix()},
			want:   false,
			reason: "paused_resume",
		},
		{
			name:   "cooling_stale_prehydrate",
			cand:   EvictionCandidate{Key: "pre-old.mkv", OriginSource: "prehydrate", MediaType: "series", AccessCount: 0, CreatedAt: now.Add(-10 * time.Hour).Unix(), LastAccessed: now.Add(-10 * time.Hour).Unix()},
			want:   true,
			reason: "cooling",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := IsLifecycleReadyForS3Prestage(tc.cand, tc.watching, w, now)
			if got != tc.want || reason != tc.reason {
				t.Fatalf("IsLifecycleReadyForS3Prestage() = (%v, %q), want (%v, %q)", got, reason, tc.want, tc.reason)
			}
		})
	}
}

func TestDefaultL1ScoringWeightsForCapacity(t *testing.T) {
	t.Parallel()
	const gib = int64(1024 * 1024 * 1024)

	for _, capB := range []int64{0, 30 * gib, 99 * gib} {
		w := DefaultL1ScoringWeightsForCapacity(capB)
		if w.RecencyHalfLifeHours != 3.0 || w.DemandHalfLifeHours != 24.0 || w.UnwatchedPrehydrateGraceHours != 6.0 || w.AbandonIdleHours != 3.0 {
			t.Fatalf("cap=%d expected constrained 3h L1 horizon (demand_hl=24h), got %+v", capB, w)
		}
		if w.L1SizeSharePenaltyWeight != 4.0 || w.L1MovieAdmissionPenalty != 6.0 || w.L1AdmissionMargin != 5.0 {
			t.Fatalf("cap=%d expected softened L1 admission penalties, got %+v", capB, w)
		}
	}

	for _, capB := range []int64{100 * gib, 500 * gib} {
		w := DefaultL1ScoringWeightsForCapacity(capB)
		if w.RecencyHalfLifeHours != 24.0 || w.DemandHalfLifeHours != 144.0 || w.UnwatchedPrehydrateGraceHours != 72.0 || w.AbandonIdleHours != 48.0 || w.AbandonPenalty != 8.0 || w.BehindFrontierPenalty != 12.0 || w.FinishedEpisodePenalty != 6.0 {
			t.Fatalf("cap=%d expected 24h long-tail horizon (demand_hl=144h), got %+v", capB, w)
		}
		if w.L1SizeSharePenaltyWeight != 4.0 || w.L1MovieAdmissionPenalty != 6.0 || w.L1AdmissionMargin != 5.0 {
			t.Fatalf("cap=%d expected L1 admission penalties retained on large L1, got %+v", capB, w)
		}
	}
}

func TestRollingFreshDropAndRecentRelease(t *testing.T) {
	t.Parallel()
	janNow := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)

	// Movie direct release within 21d across Dec->Jan rollover.
	directMovie := EvictionCandidate{MediaType: "movie", AirDate: "2026-12-28"}
	if !isFreshDrop(directMovie, janNow) {
		t.Fatal("expected movie released 2026-12-28 to remain Fresh Drop on 2027-01-15")
	}

	// Movie theatrical-to-VOD delay: 51d release + 12d added -> Fresh Drop.
	vodDelayMovie := EvictionCandidate{
		MediaType:      "movie",
		AirDate:        "2026-11-25",
		CatalogAddedAt: janNow.Add(-12 * 24 * time.Hour).Unix(),
	}
	if !isFreshDrop(vodDelayMovie, janNow) {
		t.Fatal("expected 51d-old movie added 12d ago to qualify for theatrical-to-VOD Fresh Drop")
	}

	// Movie released >180d ago never gets Fresh Drop even if re-uploaded yesterday.
	oldMovieReupload := EvictionCandidate{
		MediaType:      "movie",
		AirDate:        "2026-06-01",
		CatalogAddedAt: janNow.Add(-2 * 24 * time.Hour).Unix(),
	}
	if isFreshDrop(oldMovieReupload, janNow) {
		t.Fatal("expected 228d-old movie not to qualify as Fresh Drop on re-upload")
	}

	// Year-only 2026 movie added 10d ago in Jan 2027 still passes 180d lower bound (15d).
	yearOnlyWinter := EvictionCandidate{
		MediaType:      "movie",
		ReleaseYear:    2026,
		CatalogAddedAt: janNow.Add(-10 * 24 * time.Hour).Unix(),
	}
	if !isFreshDrop(yearOnlyWinter, janNow) {
		t.Fatal("expected year-only 2026 movie added 10d ago to pass Dec->Jan rollover on 2027-01-15")
	}

	// Year-only 2026 movie without recent added date is NOT Fresh Drop, but IS Recent Release.
	yearOnlyNoAdd := EvictionCandidate{MediaType: "movie", ReleaseYear: 2026}
	if isFreshDrop(yearOnlyNoAdd, janNow) {
		t.Fatal("expected year-only 2026 movie without recent catalog_added_at not to be Fresh Drop")
	}
	if !isRecentRelease(yearOnlyNoAdd, janNow) {
		t.Fatal("expected year-only 2026 movie to qualify for RecentReleaseBonus")
	}

	// Episode with exact AirDate takes precedence over recent CatalogAddedAt.
	epOldAir := EvictionCandidate{
		MediaType:      "series",
		AirDate:        "2026-11-01",
		CatalogAddedAt: janNow.Add(-2 * 24 * time.Hour).Unix(),
	}
	if isFreshDrop(epOldAir, janNow) {
		t.Fatal("expected episode with old exact AirDate not to qualify as Fresh Drop")
	}

	// Episode without AirDate accepts incremental CatalogAddedAt and rejects blank metadata.
	epIncremental := EvictionCandidate{
		MediaType:      "series",
		CatalogAddedAt: janNow.Add(-4 * 24 * time.Hour).Unix(),
	}
	if !isFreshDrop(epIncremental, janNow) {
		t.Fatal("expected episode without AirDate and recent CatalogAddedAt to qualify as Fresh Drop")
	}
	epBackCatalog := EvictionCandidate{MediaType: "series", ReleaseYear: 2027}
	if isFreshDrop(epBackCatalog, janNow) {
		t.Fatal("expected episode without AirDate or CatalogAddedAt not to fall back to ReleaseYear")
	}

	// Rolling 730d RecentReleaseBonus window across year boundary.
	recentExact := EvictionCandidate{MediaType: "movie", AirDate: "2025-02-01"}
	staleExact := EvictionCandidate{MediaType: "movie", AirDate: "2024-12-01"}
	if !isRecentRelease(recentExact, janNow) {
		t.Fatal("expected movie 713d old to qualify as recent release")
	}
	if isRecentRelease(staleExact, janNow) {
		t.Fatal("expected movie 775d old not to qualify as recent release")
	}
}

func TestDemandScoreIdleDecay(t *testing.T) {
	t.Parallel()
	const gib = int64(1024 * 1024 * 1024)
	now := time.Date(2026, 12, 30, 15, 0, 0, 0, time.UTC)
	w := DefaultS3ScoringWeights()

	multiWatchAt := func(idle time.Duration) EvictionCandidate {
		ts := now.Add(-idle).Unix()
		return EvictionCandidate{
			Key:              "multi_movie.mkv",
			MediaType:        "movie",
			ReleaseYear:      2026,
			Size:             20 * gib,
			CreatedAt:        ts,
			LastAccessed:     ts,
			LastServedAt:     ts,
			AccessCount:      3,
			DistinctViewers:  2,
			SpacedHits:       2,
			BytesServed:      60 * gib, // 3.0x play equivalents
			MaxCompletionPct: 100,
		}
	}

	recentSingle := EvictionCandidate{
		Key:              "recent_single_movie.mkv",
		MediaType:        "movie",
		ReleaseYear:      2026,
		Size:             24 * gib,
		CreatedAt:        now.Add(-24 * time.Hour).Unix(),
		LastAccessed:     now.Add(-22 * time.Hour).Unix(),
		LastServedAt:     now.Add(-22 * time.Hour).Unix(),
		AccessCount:      1,
		DistinctViewers:  1,
		SpacedHits:       1,
		BytesServed:      24 * gib,
		MaxCompletionPct: 100,
	}

	// 1. At 14d (336h) idle with DemandHalfLifeHours=144h, dormant multi-watch sinks below 22h-idle movie.
	mw14d := ScoreCandidate(EvictCtxS3Evict, multiWatchAt(14*24*time.Hour), w, now)
	rs22h := ScoreCandidate(EvictCtxS3Evict, recentSingle, w, now)
	if mw14d >= rs22h {
		t.Fatalf("expected 14d-idle multi-watch (%.1f) to score below 22h-idle movie (%.1f) under 144h demand decay", mw14d, rs22h)
	}

	// 2. At 48h idle, multi-watch retains ~79% of demand and still decisively outscores 22h-idle movie.
	mw48h := ScoreCandidate(EvictCtxS3Evict, multiWatchAt(48*time.Hour), w, now)
	if mw48h <= rs22h {
		t.Fatalf("expected 48h-idle multi-watch (%.1f) to outscore 22h-idle movie (%.1f)", mw48h, rs22h)
	}

	// 3. DemandHalfLifeHours=0 disables demand decay (legacy permanent demand score).
	wNoDecay := w
	wNoDecay.DemandHalfLifeHours = 0
	mw14dNoDecay := ScoreCandidate(EvictCtxS3Evict, multiWatchAt(14*24*time.Hour), wNoDecay, now)
	if mw14dNoDecay <= rs22h {
		t.Fatalf("expected DemandHalfLifeHours=0 to keep 14d-idle multi-watch (%.1f) above 22h-idle movie (%.1f)", mw14dNoDecay, rs22h)
	}
}
