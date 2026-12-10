package main

import (
	"math"
	"sort"
	"strings"
	"time"
)

// EvictionContext identifies which tier/lifecycle pass is ordering candidates.
type EvictionContext string

const (
	EvictCtxL1Evict   EvictionContext = "l1_evict"
	EvictCtxL1Demote  EvictionContext = "l1_demote"
	EvictCtxL1Reclaim EvictionContext = "l1_reclaim"
	EvictCtxS3Evict   EvictionContext = "s3_evict"
)

// ScoringWeights tunes the explainable multi-factor retention scorer.
// Higher scores mean keep longer; lower scores mean evict/demote first.
type ScoringWeights struct {
	RecencyHalfLifeHours          float64 `json:"recency_half_life_hours"`
	RecencyWeight                 float64 `json:"recency_weight"`
	FrequencyWeight               float64 `json:"frequency_weight"`
	ViewerWeight                  float64 `json:"viewer_weight"`
	CompletionWeight              float64 `json:"completion_weight"`
	SizePenaltyWeight             float64 `json:"size_penalty_weight"`
	SeriesBonus                   float64 `json:"series_bonus"`
	NewReleaseBonus               float64 `json:"new_release_bonus"`
	UnwatchedPrehydrateGraceHours float64 `json:"unwatched_prehydrate_grace_hours"`
	UnwatchedPrehydrateGraceBonus float64 `json:"unwatched_prehydrate_grace_bonus"`
	FinishedEpisodePenalty        float64 `json:"finished_episode_penalty"`
}

// DefaultL1ScoringWeights returns balanced retention weights tuned for constrained L1 disk/NAS cache.
func DefaultL1ScoringWeights() ScoringWeights {
	return ScoringWeights{
		RecencyHalfLifeHours:          24,
		RecencyWeight:                 40,
		FrequencyWeight:               25,
		ViewerWeight:                  10,
		CompletionWeight:              10,
		SizePenaltyWeight:             8,
		SeriesBonus:                   8,
		NewReleaseBonus:               8,
		UnwatchedPrehydrateGraceHours: 12,
		UnwatchedPrehydrateGraceBonus: 24,
		FinishedEpisodePenalty:        25,
	}
}

// DefaultS3ScoringWeights returns warmer long-tail retention weights tuned for larger L2 S3 storage.
func DefaultS3ScoringWeights() ScoringWeights {
	return ScoringWeights{
		RecencyHalfLifeHours:          72,
		RecencyWeight:                 35,
		FrequencyWeight:               30,
		ViewerWeight:                  12,
		CompletionWeight:              10,
		SizePenaltyWeight:             5,
		SeriesBonus:                   10,
		NewReleaseBonus:               8,
		UnwatchedPrehydrateGraceHours: 24,
		UnwatchedPrehydrateGraceBonus: 15,
		FinishedEpisodePenalty:        0,
	}
}

// DefaultScoringWeightsForContext returns tier-appropriate default weights.
func DefaultScoringWeightsForContext(ctx EvictionContext) ScoringWeights {
	if ctx == EvictCtxS3Evict {
		return DefaultS3ScoringWeights()
	}
	return DefaultL1ScoringWeights()
}

// EvictionCandidate is the normalized candidate representation shared by all eviction/demotion passes.
type EvictionCandidate struct {
	Key              string
	Size             int64
	Tier             string
	AlreadyOnS3      bool
	CreatedAt        int64
	LastAccessed     int64
	LastAccessedNano int64 // Optional sub-second precision for exact legacy LRU tie-breaking
	LastServedAt     int64
	AccessCount      int64
	DistinctViewers  int
	BytesServed      int64
	MaxCompletionPct float64
	OriginSource     string
	MediaType        string
	Title            string
	ReleaseYear      int
	AirDate          string
	CatalogAddedAt   int64
	SeriesID         string
	SeasonNumber     int
	EpisodeNumber    int
	Quality          string
	DurationSecs     int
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
		SeasonNumber:     e.SeasonNumber,
		EpisodeNumber:    e.EpisodeNumber,
		Quality:          e.Quality,
		DurationSecs:     e.DurationSecs,
	}
}

// ScoredCandidate holds an EvictionCandidate plus its computed retention score.
type ScoredCandidate struct {
	EvictionCandidate
	Score float64
}

func effectiveLastAccessNano(c EvictionCandidate) int64 {
	if c.LastAccessedNano != 0 {
		return c.LastAccessedNano
	}
	return c.LastAccessed * 1_000_000_000
}

// isFreshDrop reports whether c represents a recently aired or recently released item
// relative to now. When a valid AirDate is present, it takes strict precedence over CatalogAddedAt.
func isFreshDrop(c EvictionCandidate, now time.Time) bool {
	if raw := strings.TrimSpace(c.AirDate); raw != "" {
		if len(raw) >= 10 {
			raw = raw[:10]
		}
		if airTime, err := time.Parse("2006-01-02", raw); err == nil {
			ageDays := now.UTC().Sub(airTime).Hours() / 24.0
			return ageDays >= -7 && ageDays <= 21
		}
	}
	if c.CatalogAddedAt > 0 {
		ts := c.CatalogAddedAt
		if ts > 1_000_000_000_000 {
			ts /= 1000
		}
		ageSecs := now.UTC().Unix() - ts
		if ageSecs >= -86400 && ageSecs <= 14*86400 {
			return true
		}
	}
	if c.ReleaseYear > 0 && now.UTC().Year()-c.ReleaseYear <= 0 {
		return true
	}
	return false
}

// ScoreCandidate calculates an explainable retention score (higher = keep longer, lower = evict first).
// Missing VOD metadata evaluates to strictly neutral (0 adjustment).
func ScoreCandidate(ctx EvictionContext, c EvictionCandidate, weights ScoringWeights, now time.Time) float64 {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.Unix()

	unwatchedPrehydrate := strings.EqualFold(c.OriginSource, "prehydrate") && c.AccessCount == 0
	refTS := c.LastServedAt
	if refTS <= 0 {
		if unwatchedPrehydrate {
			if c.CreatedAt > 0 {
				refTS = c.CreatedAt
			} else {
				refTS = c.LastAccessed
			}
		} else if c.LastAccessed > 0 {
			refTS = c.LastAccessed
		} else {
			refTS = c.CreatedAt
		}
	}

	var idleHours float64
	if refTS > 0 && nowUnix > refTS {
		idleHours = float64(nowUnix-refTS) / 3600.0
	}
	halfLife := weights.RecencyHalfLifeHours
	if halfLife <= 0 {
		halfLife = 24
	}
	recencyScore := weights.RecencyWeight * math.Exp(-math.Ln2*idleHours/halfLife)

	graceScore := 0.0
	if unwatchedPrehydrate && c.CreatedAt > 0 && weights.UnwatchedPrehydrateGraceHours > 0 {
		ageHours := float64(nowUnix-c.CreatedAt) / 3600.0
		if ageHours < 0 {
			ageHours = 0
		}
		if ageHours < weights.UnwatchedPrehydrateGraceHours {
			graceScore = weights.UnwatchedPrehydrateGraceBonus * (1.0 - ageHours/weights.UnwatchedPrehydrateGraceHours)
		}
	}

	accesses := c.AccessCount
	if accesses < 0 {
		accesses = 0
	}
	viewers := c.DistinctViewers
	if viewers < 0 {
		viewers = 0
	}
	freqScore := weights.FrequencyWeight * math.Log1p(float64(accesses))
	viewerScore := weights.ViewerWeight * math.Log1p(float64(viewers))

	isL1 := ctx != EvictCtxS3Evict
	mt := strings.ToLower(strings.TrimSpace(c.MediaType))
	isSeries := mt == "series" || mt == "episode"
	freshDrop := isFreshDrop(c, now)
	multiWatch := viewers >= 2 || (c.Size > 0 && float64(c.BytesServed) >= 1.75*float64(c.Size))
	finishedSingleWatchSeriesOnL1 := isL1 && isSeries && accesses > 0 && c.MaxCompletionPct >= 85 && !freshDrop && !multiWatch

	completionScore := 0.0
	if accesses > 0 && c.MaxCompletionPct > 0 {
		if !isL1 {
			pct := c.MaxCompletionPct / 100.0
			if pct > 1.0 {
				pct = 1.0
			}
			completionScore = weights.CompletionWeight * pct
		} else {
			switch {
			case finishedSingleWatchSeriesOnL1:
				completionScore = 0
			case c.MaxCompletionPct >= 10 && c.MaxCompletionPct < 85:
				completionScore = weights.CompletionWeight
			case c.MaxCompletionPct < 10:
				completionScore = weights.CompletionWeight * (c.MaxCompletionPct / 10.0) * 0.3
			default:
				completionScore = weights.CompletionWeight
			}
		}
	}

	sizeScore := 0.0
	if c.Size > 0 {
		sizeGB := float64(c.Size) / (1024.0 * 1024.0 * 1024.0)
		sizeScore = -weights.SizePenaltyWeight * math.Log1p(sizeGB)
	}

	// Metadata bonuses remain strictly 0 when metadata is absent.
	metaBonus := 0.0
	if isSeries && !finishedSingleWatchSeriesOnL1 {
		metaBonus += weights.SeriesBonus
	}
	if freshDrop || (c.ReleaseYear > 0 && now.UTC().Year()-c.ReleaseYear <= 1) {
		metaBonus += weights.NewReleaseBonus
	}
	if finishedSingleWatchSeriesOnL1 && weights.FinishedEpisodePenalty > 0 {
		metaBonus -= weights.FinishedEpisodePenalty
	}

	total := recencyScore + graceScore + freqScore + viewerScore + completionScore + sizeScore + metaBonus
	if math.IsNaN(total) || math.IsInf(total, 0) {
		return 0
	}
	return total
}

// RankCandidates orders candidates in eviction order (index 0 = evict/demote first).
// policy == "lru" (default) preserves bit-for-bit parity with legacy LRU + tie-breakers per context.
// policy == "scored" orders lowest retention Score first (preserving AlreadyOnS3 first on L1 contexts).
func RankCandidates(ctx EvictionContext, candidates []EvictionCandidate, policy string, weights *ScoringWeights, now time.Time) []ScoredCandidate {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	w := DefaultScoringWeightsForContext(ctx)
	if weights != nil {
		w = *weights
	}

	out := make([]ScoredCandidate, len(candidates))
	for i, c := range candidates {
		out[i] = ScoredCandidate{
			EvictionCandidate: c,
			Score:             ScoreCandidate(ctx, c, w, now),
		}
	}

	useScored := strings.EqualFold(strings.TrimSpace(policy), "scored")
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if ctx == EvictCtxL1Evict || ctx == EvictCtxL1Demote {
			if a.AlreadyOnS3 != b.AlreadyOnS3 {
				return a.AlreadyOnS3
			}
		}
		if useScored {
			if a.Score != b.Score {
				return a.Score < b.Score
			}
		}
		aNano, bNano := effectiveLastAccessNano(a.EvictionCandidate), effectiveLastAccessNano(b.EvictionCandidate)
		if aNano != bNano {
			return aNano < bNano
		}
		if ctx == EvictCtxS3Evict && a.CreatedAt != b.CreatedAt {
			return a.CreatedAt < b.CreatedAt
		}
		return a.Key < b.Key
	})
	return out
}

// ComputeShadowPercentiles computes 0..100 retention percentiles under the "scored" policy for
// all candidates (higher = "scored" would have kept the item longer; >=75 = top 25% keep cohort).
func ComputeShadowPercentiles(ctx EvictionContext, candidates []EvictionCandidate, weights *ScoringWeights, now time.Time) map[string]float64 {
	res := make(map[string]float64, len(candidates))
	n := len(candidates)
	if n == 0 {
		return res
	}
	if n == 1 {
		res[candidates[0].Key] = 50.0
		return res
	}
	ranked := RankCandidates(ctx, candidates, "scored", weights, now)
	for pos, sc := range ranked {
		res[sc.Key] = (float64(pos+1) / float64(n)) * 100.0
	}
	return res
}

// PreviewEvictionQueue generates the side-by-side upcoming eviction comparison (live LRU vs Scored)
// surfaced by GET /api/cache/analytics.
func PreviewEvictionQueue(idx *CacheIndex, tierFilter string, limit int, now time.Time) *EvictionPreviewBlock {
	if idx == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if limit <= 0 {
		limit = 15
	}
	tier := normalizeTierFilter(tierFilter)
	ctx := EvictCtxL1Evict
	if tier == "s3" {
		ctx = EvictCtxS3Evict
	}

	entries := idx.SnapshotEntries()
	cands := make([]EvictionCandidate, 0, len(entries))
	for _, e := range entries {
		if e.PendingRecompose || !entryMatchesTierFilter(e, tier) {
			continue
		}
		alreadyOnS3 := false
		if ctx == EvictCtxL1Evict {
			alreadyOnS3 = e.Tier == IndexTierBoth
		}
		cands = append(cands, NewEvictionCandidateFromIndex(e, alreadyOnS3))
	}

	block := &EvictionPreviewBlock{
		LivePolicy: "lru",
		Context:    string(ctx),
		TotalPool:  len(cands),
		LRUQueue:   []EvictionPreviewItem{},
		ScoredKeep: []EvictionPreviewItem{},
	}
	if len(cands) == 0 {
		return block
	}

	lruRanked := RankCandidates(ctx, cands, "lru", nil, now)
	scoredRanked := RankCandidates(ctx, cands, "scored", nil, now)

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
		var ageH, idleH float64
		if sc.CreatedAt > 0 && nowUnix > sc.CreatedAt {
			ageH = float64(nowUnix-sc.CreatedAt) / 3600.0
		}
		if sc.LastAccessed > 0 && nowUnix > sc.LastAccessed {
			idleH = float64(nowUnix-sc.LastAccessed) / 3600.0
		}
		return EvictionPreviewItem{
			Key:              sc.Key,
			Title:            title,
			MediaType:        mt,
			Tier:             sc.Tier,
			Size:             sc.Size,
			AccessCount:      sc.AccessCount,
			MaxCompletionPct: sc.MaxCompletionPct,
			OriginSource:     sc.OriginSource,
			AgeHours:         ageH,
			IdleHours:        idleH,
			Score:            math.Round(sc.Score*10) / 10,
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
	return block
}

func init() {
	buildEvictionPreviewHook = func(idx *CacheIndex, tierFilter string) *EvictionPreviewBlock {
		return PreviewEvictionQueue(idx, tierFilter, 15, time.Now().UTC())
	}
}
