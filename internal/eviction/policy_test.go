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
	if largeMovieSmallScore >= -100 {
		t.Fatalf("expected heavy quadratic penalty for 14GiB movie on 30GiB L1, got %.1f", largeMovieSmallScore)
	}
	if largeMovieLargeScore < 18.0 || largeMovieLargeScore > 20.0 {
		t.Fatalf("expected ~18.7 score for 14GiB movie on 500GiB L1, got %.1f", largeMovieLargeScore)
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
