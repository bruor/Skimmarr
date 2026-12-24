package main

import (
	"math"
	"strings"
	"sync/atomic"
	"time"

	"skimmarr/internal/eviction"
)

// EvictionContext identifies which tier/lifecycle pass is ordering candidates.
type EvictionContext = eviction.EvictionContext

const (
	EvictCtxL1Evict   = eviction.EvictCtxL1Evict
	EvictCtxL1Demote  = eviction.EvictCtxL1Demote
	EvictCtxL1Reclaim = eviction.EvictCtxL1Reclaim
	EvictCtxS3Evict   = eviction.EvictCtxS3Evict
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

func currentEffectiveL1CapBytes() int64 {
	if GlobalConfig == nil || !GlobalConfig.UsesCacheDir() {
		return 0
	}
	var used int64
	if GlobalRegistry != nil {
		used = GlobalRegistry.GetTotalSize()
	}
	if used == 0 {
		if idx := getGlobalCacheIndex(); idx != nil {
			_, diskIdxBytes, _, _, _ := idx.StatsByTier()
			used = diskIdxBytes
		}
	}
	free := atomic.LoadUint64(&GlobalDiskFreeBytes)
	hasFree := free > 0
	minFree := EffectiveCacheMinDiskFreeBytes(GlobalConfig, GetStorageTopology())
	capB, hasCap := computeEffectiveL1CapBytes(GlobalConfig.GetCacheMaxBytes(), minFree, used, free, hasFree)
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

func previewQueueForContext(idx *CacheIndex, tierFilter string, ctx EvictionContext, limit int, now time.Time) *EvictionPreviewBlock {
	if idx == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	limit = clampAnalyticsQueueLimit(limit)
	tier := normalizeTierFilter(tierFilter)

	entries := idx.SnapshotEntries()
	l1CapBytes := int64(0)
	if ctx != EvictCtxS3Evict {
		l1CapBytes = currentEffectiveL1CapBytes()
	}
	cands := make([]EvictionCandidate, 0, len(entries))
	for _, e := range entries {
		if e.PendingRecompose || !entryMatchesTierFilter(e, tier) {
			continue
		}
		alreadyOnS3 := false
		if ctx == EvictCtxL1Evict || ctx == EvictCtxL1Demote {
			alreadyOnS3 = e.Tier == IndexTierBoth
		}
		ec := NewEvictionCandidateFromIndex(e, alreadyOnS3)
		ec.L1CapBytes = l1CapBytes
		cands = append(cands, ec)
	}

	weights := DefaultScoringWeightsForContext(ctx)
	EnrichCandidatesWithScoringContext(cands, idx.SnapshotScoringContext(), weights.TrailingAheadWindowHours, now)

	block := &EvictionPreviewBlock{
		LivePolicy:    activeEvictionPolicy(GlobalConfig),
		Context:       string(ctx),
		TotalPool:     len(cands),
		Limit:         limit,
		LRUQueue:      []EvictionPreviewItem{},
		ScoredKeep:    []EvictionPreviewItem{},
		MostProtected: []EvictionPreviewItem{},
	}
	if len(cands) == 0 {
		return block
	}

	type explainedMeta struct {
		band string
		tags []string
	}
	metaByKey := make(map[string]explainedMeta, len(cands))
	for _, c := range cands {
		_, band, tags := ExplainCandidateScore(ctx, c, weights, now)
		metaByKey[c.Key] = explainedMeta{band: band, tags: tags}
		switch band {
		case "1A":
			block.BandCounts.Band1A++
		case "1B":
			block.BandCounts.Band1B++
		case "1C":
			block.BandCounts.Band1C++
		default:
			block.BandCounts.Cooling++
		}
	}

	lruRanked := RankCandidates(ctx, cands, "lru", &weights, now)
	scoredRanked := RankCandidates(ctx, cands, "scored", &weights, now)

	lruPos := make(map[string]int, len(lruRanked))
	for i, item := range lruRanked {
		lruPos[item.Key] = i + 1
	}
	scoredPos := make(map[string]int, len(scoredRanked))
	for i, item := range scoredRanked {
		scoredPos[item.Key] = i + 1
	}

	nowUnix := now.Unix()
	toPreview := func(sc ScoredCandidate) EvictionPreviewItem {
		title := strings.TrimSpace(sc.Title)
		if title == "" {
			title = sc.Key
		}
		mt := MediaTypeBucket(sc.MediaType)
		var ageH, idleH, playEq float64
		if sc.CreatedAt > 0 && nowUnix > sc.CreatedAt {
			ageH = float64(nowUnix-sc.CreatedAt) / 3600.0
		}
		if sc.LastAccessed > 0 && nowUnix > sc.LastAccessed {
			idleH = float64(nowUnix-sc.LastAccessed) / 3600.0
		}
		if sc.Size > 0 && sc.BytesServed > 0 {
			playEq = math.Round((float64(sc.BytesServed)/float64(sc.Size))*100) / 100
		}
		em := metaByKey[sc.Key]
		return EvictionPreviewItem{
			Key:              sc.Key,
			Title:            title,
			MediaType:        mt,
			Tier:             sc.Tier,
			Size:             sc.Size,
			AccessCount:      sc.AccessCount,
			DistinctViewers:  sc.DistinctViewers,
			PlayEquivalents:  playEq,
			SpacedHits:       sc.SpacedHits,
			ReentryCount:     sc.ReentryCount,
			MaxCompletionPct: sc.MaxCompletionPct,
			OriginSource:     sc.OriginSource,
			AgeHours:         ageH,
			IdleHours:        idleH,
			Score:            math.Round(sc.Score*10) / 10,
			Band:             em.band,
			ReasonTags:       em.tags,
			LRURank:          lruPos[sc.Key],
			ScoredRank:       scoredPos[sc.Key],
		}
	}

	maxItems := limit
	if len(lruRanked) < maxItems {
		maxItems = len(lruRanked)
	}
	block.LRUQueue = make([]EvictionPreviewItem, 0, maxItems)
	for i := 0; i < maxItems; i++ {
		block.LRUQueue = append(block.LRUQueue, toPreview(lruRanked[i]))
	}
	block.ScoredKeep = make([]EvictionPreviewItem, 0, maxItems)
	for i := 0; i < maxItems; i++ {
		block.ScoredKeep = append(block.ScoredKeep, toPreview(scoredRanked[i]))
	}
	block.MostProtected = make([]EvictionPreviewItem, 0, maxItems)
	for i := len(scoredRanked) - 1; i >= len(scoredRanked)-maxItems; i-- {
		block.MostProtected = append(block.MostProtected, toPreview(scoredRanked[i]))
	}
	return block
}

// PreviewEvictionQueue generates the side-by-side upcoming eviction comparison (live LRU vs Scored)
// surfaced by GET /api/cache/analytics.
func PreviewEvictionQueue(idx *CacheIndex, tierFilter string, limit int, now time.Time) *EvictionPreviewBlock {
	tier := normalizeTierFilter(tierFilter)
	ctx := EvictCtxL1Evict
	if tier == "s3" || (tier == "all" && GlobalConfig != nil && strings.EqualFold(GlobalConfig.GetStorageBackend(), "s3")) {
		ctx = EvictCtxS3Evict
	}
	return previewQueueForContext(idx, tier, ctx, limit, now)
}

// PreviewTieredQueues returns separate L1 Disk and L2 S3 eviction queues, each scored with its own real context.
func PreviewTieredQueues(idx *CacheIndex, limit int, now time.Time) *TieredEvictionQueues {
	if idx == nil {
		return nil
	}
	l1Ctx := EvictCtxL1Evict
	if GlobalConfig != nil && strings.EqualFold(GlobalConfig.GetStorageBackend(), "hybrid") {
		l1Ctx = EvictCtxL1Demote
	}
	return &TieredEvictionQueues{
		LivePolicy: activeEvictionPolicy(GlobalConfig),
		Disk:       previewQueueForContext(idx, "disk", l1Ctx, limit, now),
		S3:         previewQueueForContext(idx, "s3", EvictCtxS3Evict, limit, now),
	}
}

func buildAnalyticsRuntimeInfo() *AnalyticsRuntimeInfo {
	info := &AnalyticsRuntimeInfo{
		EffectiveBackend: "disk",
		EvictionPolicy:   activeEvictionPolicy(GlobalConfig),
		L1Weights:        DefaultL1ScoringWeights(),
		S3Weights:        DefaultS3ScoringWeights(),
	}
	if GlobalConfig != nil {
		if b := strings.TrimSpace(GlobalConfig.GetStorageBackend()); b != "" {
			info.EffectiveBackend = strings.ToLower(b)
		}
		info.L1ConfiguredCapBytes = GlobalConfig.GetCacheMaxBytes()
		info.S3ConfiguredCapBytes = GlobalConfig.GetS3MaxBytes()
		info.MaxIdleAgeSeconds = int64(GlobalConfig.GetCacheMaxIdleAge() / time.Second)
		info.HybridLifecyclePrestage = GlobalConfig.EffectiveStorageBackend() == "hybrid"
	}
	if idx := getGlobalCacheIndex(); idx != nil {
		_, bothBytes := idx.BothStats()
		info.L1BackedBytes = bothBytes
	}
	return info
}
