package main

import (
	"time"

	"skimmarr/internal/eviction"
)

// EvictionContext identifies which tier/lifecycle pass is ordering candidates.
type EvictionContext = eviction.EvictionContext

const (
	EvictCtxL1Evict              = eviction.EvictCtxL1Evict
	EvictCtxL1Demote             = eviction.EvictCtxL1Demote
	EvictCtxL1Reclaim            = eviction.EvictCtxL1Reclaim
	EvictCtxS3Evict              = eviction.EvictCtxS3Evict
	LargeL1HorizonThresholdBytes = eviction.LargeL1HorizonThresholdBytes
)

// ScoringWeights tunes the Unified v2 multi-factor retention scorer.
type ScoringWeights = eviction.ScoringWeights

// EvictionCandidate is the normalized candidate representation shared by all eviction/demotion passes.
type EvictionCandidate = eviction.EvictionCandidate

// ScoredCandidate holds an EvictionCandidate plus its computed retention score.
type ScoredCandidate = eviction.ScoredCandidate

func DefaultL1ScoringWeights() ScoringWeights {
	return eviction.DefaultL1ScoringWeights()
}

func DefaultS3ScoringWeights() ScoringWeights {
	return eviction.DefaultS3ScoringWeights()
}

func DefaultL1ScoringWeightsForCapacity(l1CapBytes int64) ScoringWeights {
	return eviction.DefaultL1ScoringWeightsForCapacity(l1CapBytes)
}

func DefaultScoringWeightsForContextWithCap(ctx EvictionContext, l1CapBytes int64) ScoringWeights {
	return eviction.DefaultScoringWeightsForContextWithCap(ctx, l1CapBytes)
}

func DefaultScoringWeightsForContext(ctx EvictionContext) ScoringWeights {
	return eviction.DefaultScoringWeightsForContext(ctx)
}

func EnrichCandidatesWithScoringContext(cands []EvictionCandidate, sc *ScoringContext, trailingWindowHours float64, now time.Time) {
	eviction.EnrichCandidatesWithScoringContext(cands, sc, trailingWindowHours, now)
}

func ExplainCandidateScore(ctx EvictionContext, c EvictionCandidate, weights ScoringWeights, now time.Time) (float64, string, []string) {
	return eviction.ExplainCandidateScore(ctx, c, weights, now)
}

func ScoreCandidate(ctx EvictionContext, c EvictionCandidate, weights ScoringWeights, now time.Time) float64 {
	return eviction.ScoreCandidate(ctx, c, weights, now)
}

func RankCandidates(ctx EvictionContext, candidates []EvictionCandidate, policy string, weights *ScoringWeights, now time.Time) []ScoredCandidate {
	return eviction.RankCandidates(ctx, candidates, policy, weights, now)
}

func ComputeShadowPercentiles(ctx EvictionContext, candidates []EvictionCandidate, weights *ScoringWeights, now time.Time) map[string]float64 {
	return eviction.ComputeShadowPercentiles(ctx, candidates, weights, now)
}

func ScoreL1Admission(c EvictionCandidate, l1CapBytes int64, weights ScoringWeights, now time.Time) float64 {
	return eviction.ScoreL1Admission(c, l1CapBytes, weights, now)
}

func ShouldAdmitToL1AgainstVictims(admitScore float64, bytesNeeded int64, rankedVictims []ScoredCandidate, margin float64) (bool, float64, string) {
	return eviction.ShouldAdmitToL1AgainstVictims(admitScore, bytesNeeded, rankedVictims, margin)
}

func IsLifecycleReadyForS3Prestage(c EvictionCandidate, isBeingWatched bool, weights ScoringWeights, now time.Time) (bool, string) {
	return eviction.IsLifecycleReadyForS3Prestage(c, isBeingWatched, weights, now)
}

func currentEffectiveL1CapBytesFor(app *App) int64 {
	cfg := app.runtimeConfig()
	if cfg == nil || !cfg.UsesCacheDir() {
		return 0
	}
	reg := app.runtimeRegistry()
	var used int64
	if reg != nil {
		used = reg.GetTotalSize()
	}
	if used == 0 {
		if idx := app.runtimeCacheIndex(); idx != nil {
			_, diskIdxBytes, _, _, _ := idx.StatsByTier()
			used = diskIdxBytes
		}
	}
	var free uint64
	if reg != nil {
		free = reg.DiskFreeBytes()
	}
	hasFree := free > 0
	minFree := EffectiveCacheMinDiskFreeBytes(cfg, app.runtimeStorageTopology())
	capB, hasCap := computeEffectiveL1CapBytes(cfg.GetCacheMaxBytes(), minFree, used, free, hasFree)
	if !hasCap || capB <= 0 {
		return 0
	}
	return capB
}

// NewEvictionCandidateFromIndex converts a CacheIndexEntry snapshot into an EvictionCandidate.
func NewEvictionCandidateFromIndex(e CacheIndexEntry, alreadyOnS3 bool) EvictionCandidate {
	return EvictionCandidate{
		Key:              e.Key,
		Size:             e.Size,
		Tier:             e.Tier,
		AlreadyOnS3:      alreadyOnS3,
		CreatedAt:        e.CreatedAt,
		LastAccessed:     e.LastAccessed,
		LastAccessedNano: e.LastAccessed * 1_000_000_000,
		LastServedAt:     e.LastServedAt,
		AccessCount:      e.AccessCount,
		DistinctViewers:  len(e.DistinctViewers),
		BytesServed:      e.BytesServed,
		MaxCompletionPct: e.MaxCompletionPct,
		OriginSource:     e.OriginSource,
		MediaType:        e.MediaType,
		Title:            e.Title,
		ReleaseYear:      e.ReleaseYear,
		AirDate:          e.AirDate,
		CatalogAddedAt:   e.CatalogAddedAt,
		SeriesID:         e.SeriesID,
		SeriesName:       e.SeriesName,
		SeasonNumber:     e.SeasonNumber,
		EpisodeNumber:    e.EpisodeNumber,
		Quality:          e.Quality,
		DurationSecs:     e.DurationSecs,
		SpacedHits:       e.SpacedHits,
	}
}

func activeEvictionPolicy(cfg *Config) string {
	if cfg == nil {
		return "scored"
	}
	return cfg.GetEvictionPolicy()
}
