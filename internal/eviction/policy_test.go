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
