package eviction

import (
	"fmt"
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

const (
	hotProtectedScoreThreshold = 1100.0

	// LargeL1HorizonThresholdBytes switches L1 caches >= 100 GiB from the tight
	// 3h constrained horizon to the 24h long-tail horizon while retaining L1
	// admission and quadratic size-share penalties.
	LargeL1HorizonThresholdBytes int64 = 100 * 1024 * 1024 * 1024

	freshDropFutureToleranceDays      = 7.0
	freshDropAirWindowDays            = 21.0
	freshDropAddedFutureToleranceDays = 1.0
	freshDropAddedWindowDays          = 14.0
	freshDropVODDelayMaxAgeDays       = 180.0
	recentReleaseMaxAgeDays           = 730.0
)

// SeriesProgressState tracks series-level binge frontiers and trailing-cursor activity.
type SeriesProgressState struct {
	HighWaterSeason  int   `json:"hwm_season,omitempty"`
	HighWaterEpisode int   `json:"hwm_episode,omitempty"`
	TrailingSeason   int   `json:"trailing_season,omitempty"`
	TrailingEpisode  int   `json:"trailing_episode,omitempty"`
	TrailingAt       int64 `json:"trailing_at,omitempty"`
	MultiUserAt      int64 `json:"multi_user_at,omitempty"`
	LastWatchAt      int64 `json:"last_watch_at,omitempty"`
}

// ScoringContext supplies thread-safe snapshots of causal cross-item eviction signals.
type ScoringContext struct {
	SeriesProgress map[string]SeriesProgressState
	GhostReentries map[string]int
}

// NormalizeSeriesKey derives a canonical series identifier for cross-episode scoring.
func NormalizeSeriesKey(seriesID, seriesName, title string) string {
	if sid := strings.TrimSpace(seriesID); sid != "" {
		return "sid:" + sid
	}
	if sname := strings.ToLower(strings.TrimSpace(seriesName)); sname != "" {
		return "name:" + sname
	}
	t := strings.TrimSpace(title)
	if idx := strings.Index(t, "·"); idx > 0 {
		suffix := strings.TrimSpace(t[idx+len("·"):])
		upper := strings.ToUpper(suffix)
		if strings.HasPrefix(upper, "S") && strings.Contains(upper, "E") {
			prefix := strings.ToLower(strings.TrimSpace(t[:idx]))
			if prefix != "" {
				return "name:" + prefix
			}
		}
	}
	return ""
}

// CompareSeasonEpisode orders (s1, e1) relative to (s2, e2), returning -1, 0, or 1.
func CompareSeasonEpisode(s1, e1, s2, e2 int) int {
	if s1 != s2 {
		if s1 < s2 {
			return -1
		}
		return 1
	}
	if e1 != e2 {
		if e1 < e2 {
			return -1
		}
		return 1
	}
	return 0
}

// ScoringWeights tunes the Unified v2 multi-factor retention scorer.
// Higher scores mean keep longer; lower scores mean evict/demote first.
type ScoringWeights struct {
	HotWindowHours                float64 `json:"hot_window_hours"`
	FinishedHotHours              float64 `json:"finished_hot_hours"`
	RecencyHalfLifeHours          float64 `json:"recency_half_life_hours"`
	DemandHalfLifeHours           float64 `json:"demand_half_life_hours,omitempty"`
	RecencyWeight                 float64 `json:"recency_weight"`
	PlayEquivalentsWeight         float64 `json:"play_equivalents_weight"`
	SpacedHitsWeight              float64 `json:"spaced_hits_weight"`
	ReentryWeight                 float64 `json:"reentry_weight"`
	UnwatchedPrehydrateGraceHours float64 `json:"unwatched_prehydrate_grace_hours"`
	UnwatchedPrehydrateGraceBonus float64 `json:"unwatched_prehydrate_grace_bonus"`
	TrailingAheadWindowHours      float64 `json:"trailing_ahead_window_hours"`
	TrailingAheadBonus            float64 `json:"trailing_ahead_bonus"`
	SeriesMomentumBonus           float64 `json:"series_momentum_bonus"`
	BehindFrontierPenalty         float64 `json:"behind_frontier_penalty"`
	FinishedEpisodePenalty        float64 `json:"finished_episode_penalty"`
	ResumeBonus                   float64 `json:"resume_bonus"`
	ResumeMaxIdleHours            float64 `json:"resume_max_idle_hours"`
	AbandonIdleHours              float64 `json:"abandon_idle_hours"`
	AbandonPenalty                float64 `json:"abandon_penalty"`
	FreshDropBonus                float64 `json:"fresh_drop_bonus"`
	RecentReleaseBonus            float64 `json:"recent_release_bonus"`
	SizePenaltyWeight             float64 `json:"size_penalty_weight"`
	L1SizeSharePenaltyWeight      float64 `json:"l1_size_share_penalty_weight,omitempty"`
	L1MovieAdmissionPenalty       float64 `json:"l1_movie_admission_penalty,omitempty"`
	L1AdmissionMargin             float64 `json:"l1_admission_margin,omitempty"`
}

// DefaultL1ScoringWeights returns Unified v2 retention weights tuned for constrained L1 disk/NAS cache.
func DefaultL1ScoringWeights() ScoringWeights {
	return ScoringWeights{
		HotWindowHours:                1.5,
		FinishedHotHours:              0.20,
		RecencyHalfLifeHours:          3.0,
		DemandHalfLifeHours:           24.0,
		RecencyWeight:                 40.0,
		PlayEquivalentsWeight:         26.0,
		SpacedHitsWeight:              24.0,
		ReentryWeight:                 20.0,
		UnwatchedPrehydrateGraceHours: 6.0,
		UnwatchedPrehydrateGraceBonus: 32.0,
		TrailingAheadWindowHours:      12.0,
		TrailingAheadBonus:            26.0,
		SeriesMomentumBonus:           10.0,
		BehindFrontierPenalty:         18.0,
		FinishedEpisodePenalty:        10.0,
		ResumeBonus:                   14.0,
		ResumeMaxIdleHours:            12.0,
		AbandonIdleHours:              3.0,
		AbandonPenalty:                18.0,
		FreshDropBonus:                8.0,
		RecentReleaseBonus:            3.0,
		SizePenaltyWeight:             2.5,
		L1SizeSharePenaltyWeight:      4.0,
		L1MovieAdmissionPenalty:       6.0,
		L1AdmissionMargin:             5.0,
	}
}

// DefaultS3ScoringWeights returns Unified v2 long-tail retention weights tuned for L2 S3 or large L1 pools.
func DefaultS3ScoringWeights() ScoringWeights {
	return ScoringWeights{
		HotWindowHours:                2.0,
		FinishedHotHours:              0.5,
		RecencyHalfLifeHours:          24.0,
		DemandHalfLifeHours:           144.0,
		RecencyWeight:                 40.0,
		PlayEquivalentsWeight:         26.0,
		SpacedHitsWeight:              24.0,
		ReentryWeight:                 20.0,
		UnwatchedPrehydrateGraceHours: 72.0,
		UnwatchedPrehydrateGraceBonus: 30.0,
		TrailingAheadWindowHours:      72.0,
		TrailingAheadBonus:            26.0,
		SeriesMomentumBonus:           10.0,
		BehindFrontierPenalty:         12.0,
		FinishedEpisodePenalty:        6.0,
		ResumeBonus:                   14.0,
		ResumeMaxIdleHours:            72.0,
		AbandonIdleHours:              48.0,
		AbandonPenalty:                8.0,
		FreshDropBonus:                8.0,
		RecentReleaseBonus:            3.0,
		SizePenaltyWeight:             2.0,
	}
}

// DefaultL1ScoringWeightsForCapacity returns L1 weights adapted to the effective L1 pool size.
// Caches >= 100 GiB inherit the 24h long-tail horizon while keeping L1 admission and size-share penalties.
func DefaultL1ScoringWeightsForCapacity(l1CapBytes int64) ScoringWeights {
	l1 := DefaultL1ScoringWeights()
	if l1CapBytes >= LargeL1HorizonThresholdBytes {
		w := DefaultS3ScoringWeights()
		w.L1SizeSharePenaltyWeight = l1.L1SizeSharePenaltyWeight
		w.L1MovieAdmissionPenalty = l1.L1MovieAdmissionPenalty
		w.L1AdmissionMargin = l1.L1AdmissionMargin
		return w
	}
	return l1
}

// DefaultScoringWeightsForContextWithCap returns tier- and capacity-appropriate default weights.
func DefaultScoringWeightsForContextWithCap(ctx EvictionContext, l1CapBytes int64) ScoringWeights {
	if ctx == EvictCtxS3Evict {
		return DefaultS3ScoringWeights()
	}
	return DefaultL1ScoringWeightsForCapacity(l1CapBytes)
}

// DefaultScoringWeightsForContext returns tier-appropriate default weights.
func DefaultScoringWeightsForContext(ctx EvictionContext) ScoringWeights {
	return DefaultScoringWeightsForContextWithCap(ctx, 0)
}

// EvictionCandidate is the normalized candidate representation shared by all eviction/demotion passes.
type EvictionCandidate struct {
	Key                  string
	Size                 int64
	Tier                 string
	AlreadyOnS3          bool
	CreatedAt            int64
	LastAccessed         int64
	LastAccessedNano     int64 // Optional sub-second precision for exact legacy LRU tie-breaking
	LastServedAt         int64
	AccessCount          int64
	DistinctViewers      int
	BytesServed          int64
	MaxCompletionPct     float64
	OriginSource         string
	MediaType            string
	Title                string
	ReleaseYear          int
	AirDate              string
	CatalogAddedAt       int64
	SeriesID             string
	SeriesName           string
	SeasonNumber         int
	EpisodeNumber        int
	Quality              string
	DurationSecs         int
	SpacedHits           int
	ReentryCount         int
	TrailingCursorAhead  bool
	SeriesMomentum       bool
	BehindSeriesFrontier bool
	L1CapBytes           int64 // Optional effective L1 capacity for quadratic size-share penalty
}

// EnrichCandidatesWithScoringContext populates cross-item SeriesProgress and GhostReentry signals onto cands.
func EnrichCandidatesWithScoringContext(cands []EvictionCandidate, sc *ScoringContext, trailingWindowHours float64, now time.Time) {
	if sc == nil || len(cands) == 0 {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.Unix()
	trailingWindowSecs := int64(trailingWindowHours * 3600.0)
	for i := range cands {
		c := &cands[i]
		if cnt, ok := sc.GhostReentries[c.Key]; ok && cnt > c.ReentryCount {
			c.ReentryCount = cnt
		}
		mt := strings.ToLower(strings.TrimSpace(c.MediaType))
		if mt != "series" && mt != "episode" {
			continue
		}
		if c.SeasonNumber <= 0 && c.EpisodeNumber <= 0 {
			continue
		}
		sk := NormalizeSeriesKey(c.SeriesID, c.SeriesName, c.Title)
		if sk == "" {
			continue
		}
		st, ok := sc.SeriesProgress[sk]
		if !ok {
			continue
		}
		hasTrailing := st.TrailingSeason > 0 || st.TrailingEpisode > 0
		if st.TrailingAt > 0 && hasTrailing && (trailingWindowSecs <= 0 || nowUnix-st.TrailingAt <= trailingWindowSecs) {
			if (c.SeasonNumber == st.TrailingSeason && c.EpisodeNumber-st.TrailingEpisode >= 1 && c.EpisodeNumber-st.TrailingEpisode <= 6) ||
				(c.SeasonNumber == st.TrailingSeason+1 && c.EpisodeNumber >= 1 && c.EpisodeNumber <= 2) {
				c.TrailingCursorAhead = true
			}
		}
		if st.MultiUserAt > 0 && (trailingWindowSecs <= 0 || nowUnix-st.MultiUserAt <= trailingWindowSecs) {
			if !hasTrailing || CompareSeasonEpisode(c.SeasonNumber, c.EpisodeNumber, st.TrailingSeason, st.TrailingEpisode) >= 0 {
				c.SeriesMomentum = true
			}
		}
		if (st.HighWaterSeason > 0 || st.HighWaterEpisode > 0) &&
			CompareSeasonEpisode(c.SeasonNumber, c.EpisodeNumber, st.HighWaterSeason, st.HighWaterEpisode) < 0 {
			c.BehindSeriesFrontier = true
		}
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

func parseAirDate(raw string) (time.Time, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, false
	}
	if len(trimmed) >= 10 {
		trimmed = trimmed[:10]
	}
	airTime, err := time.Parse("2006-01-02", trimmed)
	if err != nil {
		return time.Time{}, false
	}
	return airTime.UTC(), true
}

func catalogAddedAgeDays(ts int64, now time.Time) (float64, bool) {
	if ts <= 0 {
		return 0, false
	}
	if ts > 1_000_000_000_000 {
		ts /= 1000
	}
	return float64(now.UTC().Unix()-ts) / 86400.0, true
}

// minPossibleAgeDaysForYear returns the minimum possible elapsed age in days for a
// year-only release (assuming Dec 31 of releaseYear), avoiding Dec->Jan rollover cliffs.
func minPossibleAgeDaysForYear(releaseYear int, now time.Time) float64 {
	yearEnd := time.Date(releaseYear, time.December, 31, 0, 0, 0, 0, time.UTC)
	ageDays := now.UTC().Sub(yearEnd).Hours() / 24.0
	if ageDays < 0 {
		return 0
	}
	return ageDays
}

func isFreshDrop(c EvictionCandidate, now time.Time) bool {
	nowUTC := now.UTC()
	mt := strings.ToLower(strings.TrimSpace(c.MediaType))
	isSeries := mt == "series" || mt == "episode"

	airTime, hasAirDate := parseAirDate(c.AirDate)
	addedDays, hasAdded := catalogAddedAgeDays(c.CatalogAddedAt, nowUTC)
	recentAdded := hasAdded && addedDays >= -freshDropAddedFutureToleranceDays && addedDays <= freshDropAddedWindowDays

	if isSeries {
		if hasAirDate {
			ageDays := nowUTC.Sub(airTime).Hours() / 24.0
			return ageDays >= -freshDropFutureToleranceDays && ageDays <= freshDropAirWindowDays
		}
		return recentAdded
	}

	// Movies and untyped items: direct release window (<=21d) or theatrical-to-VOD
	// delay window (release <=180d AND catalog_added <=14d).
	if hasAirDate {
		releaseAgeDays := nowUTC.Sub(airTime).Hours() / 24.0
		if releaseAgeDays >= -freshDropFutureToleranceDays && releaseAgeDays <= freshDropAirWindowDays {
			return true
		}
		if releaseAgeDays >= -freshDropFutureToleranceDays && releaseAgeDays <= freshDropVODDelayMaxAgeDays && recentAdded {
			return true
		}
		return false
	}
	if recentAdded {
		if c.ReleaseYear <= 0 {
			return true
		}
		return c.ReleaseYear <= nowUTC.Year()+1 && minPossibleAgeDaysForYear(c.ReleaseYear, nowUTC) <= freshDropVODDelayMaxAgeDays
	}
	return false
}

func isRecentRelease(c EvictionCandidate, now time.Time) bool {
	nowUTC := now.UTC()
	if airTime, ok := parseAirDate(c.AirDate); ok {
		ageDays := nowUTC.Sub(airTime).Hours() / 24.0
		return ageDays >= -freshDropFutureToleranceDays && ageDays <= recentReleaseMaxAgeDays
	}
	if c.ReleaseYear > 0 && c.ReleaseYear <= nowUTC.Year()+1 {
		return minPossibleAgeDaysForYear(c.ReleaseYear, nowUTC) <= recentReleaseMaxAgeDays
	}
	return false
}

// ExplainCandidateScore calculates a Unified v2 retention score along with the zone/band
// ("1A", "1B", "1C", or "cooling") and concise human-readable reason tags (up to 3 in cooling).
// Missing VOD metadata evaluates to strictly neutral (0 adjustment).
func ExplainCandidateScore(ctx EvictionContext, c EvictionCandidate, weights ScoringWeights, now time.Time) (float64, string, []string) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.Unix()

	unwatchedPrehydrate := strings.EqualFold(c.OriginSource, "prehydrate") && c.AccessCount == 0
	unwatchedLive := strings.EqualFold(c.OriginSource, "live") && c.AccessCount == 0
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

	var playEq float64
	if c.Size > 0 && c.BytesServed > 0 {
		playEq = float64(c.BytesServed) / float64(c.Size)
	}
	accesses := c.AccessCount
	if accesses < 0 {
		accesses = 0
	}
	viewers := c.DistinctViewers
	if viewers < 0 {
		viewers = 0
	}
	spacedHits := c.SpacedHits
	if accesses > 0 && spacedHits == 0 {
		spacedHits = 1
	}
	reentries := c.ReentryCount
	if reentries < 0 {
		reentries = 0
	}
	if reentries > 3 {
		reentries = 3
	}

	mt := strings.ToLower(strings.TrimSpace(c.MediaType))
	isSeries := mt == "series" || mt == "episode"
	freshDrop := isFreshDrop(c, now)
	multiWatch := viewers >= 2 || playEq >= 1.65 || spacedHits >= 2 || reentries >= 1

	finishedSingle := accesses > 0 && c.MaxCompletionPct >= 85 && !multiWatch && !c.TrailingCursorAhead && !freshDrop
	activePartial := accesses > 0 && c.MaxCompletionPct < 85 && (c.MaxCompletionPct > 0 || c.BytesServed > 0)

	// Zone 1: 3-Band Protected Hot Window (no size penalty)
	effHot := weights.HotWindowHours
	if finishedSingle {
		effHot = weights.FinishedHotHours
	}
	if effHot > 0 && idleHours < effHot {
		recFrac := (1.0 - idleHours/effHot) * 100.0
		if activePartial || unwatchedLive {
			tags := []string{"Band 1A · Active"}
			if c.MaxCompletionPct > 0 {
				tags = append(tags, "Partial")
			} else {
				tags = append(tags, "Live")
			}
			return 1200.0 + recFrac, "1A", tags
		}
		if unwatchedPrehydrate {
			return 1100.0 + recFrac, "1B", []string{"Band 1B · Prehydrate"}
		}
		tags := []string{"Band 1C · Hot"}
		if multiWatch {
			tags = append(tags, "Multi-Watch")
		}
		return 1000.0 + recFrac, "1C", tags
	}

	// Zone 2: Unified Cooling Pool
	halfLife := weights.RecencyHalfLifeHours
	if halfLife <= 0 {
		halfLife = 24.0
	}
	recencyScore := weights.RecencyWeight * math.Exp(-math.Ln2*idleHours/halfLife)

	cappedPlayEq := playEq
	if cappedPlayEq > 10.0 {
		cappedPlayEq = 10.0
	}
	extraPlays := cappedPlayEq - 1.25
	if extraPlays < 0 {
		extraPlays = 0
	}
	if extraPlays == 0 && viewers >= 2 && spacedHits <= 1 {
		extraPlays = float64(viewers - 1)
	}
	extraSpaced := spacedHits - 1
	if extraSpaced < 0 {
		extraSpaced = 0
	}
	demandScore := weights.PlayEquivalentsWeight*math.Log1p(extraPlays) +
		weights.SpacedHitsWeight*math.Log1p(float64(extraSpaced)) +
		weights.ReentryWeight*float64(reentries)
	if weights.DemandHalfLifeHours > 0 && idleHours > 0 {
		demandScore *= math.Exp(-math.Ln2 * idleHours / weights.DemandHalfLifeHours)
	}

	seriesScore := 0.0
	inPrehydrateGrace := false
	if unwatchedPrehydrate && c.CreatedAt > 0 && weights.UnwatchedPrehydrateGraceHours > 0 {
		ageHours := float64(nowUnix-c.CreatedAt) / 3600.0
		if ageHours < 0 {
			ageHours = 0
		}
		if ageHours < weights.UnwatchedPrehydrateGraceHours {
			seriesScore += weights.UnwatchedPrehydrateGraceBonus * (1.0 - ageHours/weights.UnwatchedPrehydrateGraceHours)
			inPrehydrateGrace = true
		}
	}
	if c.TrailingCursorAhead {
		seriesScore += weights.TrailingAheadBonus
	} else if c.SeriesMomentum {
		seriesScore += weights.SeriesMomentumBonus
	}
	if finishedSingle {
		if isSeries && c.BehindSeriesFrontier {
			seriesScore -= weights.BehindFrontierPenalty
		} else if isSeries {
			seriesScore -= weights.FinishedEpisodePenalty
		} else {
			seriesScore -= weights.FinishedEpisodePenalty * 0.5
		}
	}

	hasLowCompWatch := accesses > 0 && (c.MaxCompletionPct > 0 || c.BytesServed > 0) && c.MaxCompletionPct < 10.0 && playEq < 0.12
	isAbandoned := (hasLowCompWatch || unwatchedLive) && idleHours >= weights.AbandonIdleHours && !multiWatch && !c.TrailingCursorAhead

	compScore := 0.0
	isPausedResume := false
	if isAbandoned {
		compScore -= weights.AbandonPenalty
	} else if accesses > 0 && c.MaxCompletionPct >= 10.0 && c.MaxCompletionPct < 85.0 && weights.ResumeMaxIdleHours > 0 && idleHours < weights.ResumeMaxIdleHours {
		compScore += weights.ResumeBonus * (1.0 - idleHours/weights.ResumeMaxIdleHours)
		isPausedResume = true
	}

	releaseScore := 0.0
	hasFreshBonus := false
	if !isAbandoned {
		if freshDrop {
			releaseScore += weights.FreshDropBonus
			hasFreshBonus = true
		} else if isRecentRelease(c, now) {
			releaseScore += weights.RecentReleaseBonus
		}
	}

	sizeScore := 0.0
	if c.Size > 0 {
		sizeGB := float64(c.Size) / (1024.0 * 1024.0 * 1024.0)
		sizeScore = -weights.SizePenaltyWeight * math.Log1p(sizeGB)
		if ctx != EvictCtxS3Evict && weights.L1SizeSharePenaltyWeight > 0 && c.L1CapBytes > 0 {
			share := float64(c.Size) / float64(c.L1CapBytes)
			sizeScore -= weights.L1SizeSharePenaltyWeight * share * share * 100.0
		}
	}

	total := recencyScore + demandScore + seriesScore + compScore + releaseScore + sizeScore
	if math.IsNaN(total) || math.IsInf(total, 0) {
		total = 0
	}

	tags := make([]string, 0, 3)
	addTag := func(label string) {
		if len(tags) < 3 && label != "" {
			tags = append(tags, label)
		}
	}
	if (ctx == EvictCtxL1Evict || ctx == EvictCtxL1Demote) && c.AlreadyOnS3 {
		addTag("On S3")
	}
	if isAbandoned {
		addTag("Abandoned")
	}
	if reentries > 0 {
		addTag("Ghost Re-entry")
	}
	if multiWatch {
		addTag("Multi-Watch")
	}
	if c.TrailingCursorAhead {
		addTag("Trailing Ahead")
	} else if c.SeriesMomentum {
		addTag("Series Momentum")
	}
	if inPrehydrateGrace {
		addTag("Prehydrate Grace")
	} else if unwatchedPrehydrate {
		addTag("Unwatched")
	}
	if isPausedResume {
		addTag("Paused Resume")
	}
	if finishedSingle {
		if isSeries && c.BehindSeriesFrontier {
			addTag("Behind Frontier")
		} else {
			addTag("Finished")
		}
	}
	if hasFreshBonus {
		addTag("Fresh Drop")
	}
	if len(tags) == 0 {
		addTag("Cooling")
	}
	return total, "cooling", tags
}

// ScoreCandidate calculates a Unified v2 retention score (higher = keep longer, lower = evict first).
func ScoreCandidate(ctx EvictionContext, c EvictionCandidate, weights ScoringWeights, now time.Time) float64 {
	score, _, _ := ExplainCandidateScore(ctx, c, weights, now)
	return score
}

// RankCandidates orders candidates in eviction order (index 0 = evict/demote first).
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
		if !useScored {
			if (ctx == EvictCtxL1Evict || ctx == EvictCtxL1Demote) && a.AlreadyOnS3 != b.AlreadyOnS3 {
				return a.AlreadyOnS3
			}
		} else {
			if ctx == EvictCtxL1Evict || ctx == EvictCtxL1Demote {
				aHot := a.Score >= hotProtectedScoreThreshold
				bHot := b.Score >= hotProtectedScoreThreshold
				if aHot != bHot {
					return !aHot
				}
				if !aHot && !bHot && a.AlreadyOnS3 != b.AlreadyOnS3 {
					return a.AlreadyOnS3
				}
			}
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

// ComputeShadowPercentiles computes 0..100 retention percentiles under the "scored" policy.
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

// ScoreL1Admission scores an incoming item's expected post-commit L1 reuse value (without
// Band-1A active inflation), applying L1SizeSharePenaltyWeight and L1MovieAdmissionPenalty.
func ScoreL1Admission(c EvictionCandidate, l1CapBytes int64, weights ScoringWeights, now time.Time) float64 {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	base := weights.RecencyWeight
	if base <= 0 {
		base = 40.0
	}
	mt := strings.ToLower(strings.TrimSpace(c.MediaType))
	origin := strings.ToLower(strings.TrimSpace(c.OriginSource))
	if origin == "prehydrate" {
		base += weights.UnwatchedPrehydrateGraceBonus
	} else if mt == "movie" {
		base -= weights.L1MovieAdmissionPenalty
	}

	if c.TrailingCursorAhead {
		base += weights.TrailingAheadBonus
	} else if c.SeriesMomentum {
		base += weights.SeriesMomentumBonus
	}

	if isFreshDrop(c, now) {
		base += weights.FreshDropBonus
	} else if isRecentRelease(c, now) {
		base += weights.RecentReleaseBonus
	}

	reentries := c.ReentryCount
	if reentries < 0 {
		reentries = 0
	}
	if reentries > 3 {
		reentries = 3
	}
	base += weights.ReentryWeight * float64(reentries)

	if c.Size > 0 {
		sizeGB := float64(c.Size) / (1024.0 * 1024.0 * 1024.0)
		base -= weights.SizePenaltyWeight * math.Log1p(sizeGB)
		if l1CapBytes > 0 && weights.L1SizeSharePenaltyWeight > 0 {
			share := float64(c.Size) / float64(l1CapBytes)
			base -= weights.L1SizeSharePenaltyWeight * share * share * 100.0
		}
	}
	if math.IsNaN(base) || math.IsInf(base, 0) {
		return 0
	}
	return base
}

// ShouldAdmitToL1AgainstVictims decides whether an incoming item should enter hybrid L1
// based on free-space + marginal victim displacement cost: when bytesNeeded <= 0 it admits
// immediately; otherwise admitScore must strictly exceed maxVictimScore + margin across the
// coldest rankedVictims needed to free bytesNeeded.
func ShouldAdmitToL1AgainstVictims(admitScore float64, bytesNeeded int64, rankedVictims []ScoredCandidate, margin float64) (admit bool, maxVictimScore float64, reason string) {
	if bytesNeeded <= 0 {
		return true, 0, ""
	}
	var freed int64
	var maxVictim float64
	displaced := 0
	for _, v := range rankedVictims {
		if v.Size <= 0 {
			continue
		}
		if displaced == 0 || v.Score > maxVictim {
			maxVictim = v.Score
		}
		freed += v.Size
		displaced++
		if freed >= bytesNeeded {
			break
		}
	}
	if freed < bytesNeeded || displaced == 0 {
		return false, 0, fmt.Sprintf("insufficient reclaimable L1 candidates (%d < %d bytes needed)", freed, bytesNeeded)
	}
	if margin < 0 {
		margin = 0
	}
	threshold := maxVictim + margin
	if admitScore > threshold {
		return true, maxVictim, ""
	}
	return false, maxVictim, fmt.Sprintf("L1 admission score %.1f <= victim threshold %.1f (max_victim=%.1f + margin=%.1f across %d victim(s))",
		admitScore, threshold, maxVictim, margin, displaced)
}

// IsLifecycleReadyForS3Prestage reports whether a committed L1 Disk-only asset is ready
// to be asynchronously pre-staged to S3 (Tier="both", retaining its local SSD copy).
func IsLifecycleReadyForS3Prestage(c EvictionCandidate, isBeingWatched bool, weights ScoringWeights, now time.Time) (ready bool, reason string) {
	if isBeingWatched {
		return true, "active_watch"
	}
	mt := strings.ToLower(strings.TrimSpace(c.MediaType))
	if mt == "movie" {
		return true, "movie_on_l1"
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.Unix()
	lastRef := c.LastAccessed
	if lastRef <= 0 {
		lastRef = c.CreatedAt
	}
	idleHours := 0.0
	if lastRef > 0 && nowUnix > lastRef {
		idleHours = float64(nowUnix-lastRef) / 3600.0
	}

	accesses := c.AccessCount
	if accesses < 0 {
		accesses = 0
	}
	origin := strings.ToLower(strings.TrimSpace(c.OriginSource))
	unwatchedPrehydrate := accesses == 0 && origin == "prehydrate"
	playEq := 0.0
	if c.Size > 0 && c.BytesServed > 0 {
		playEq = float64(c.BytesServed) / float64(c.Size)
	}
	spacedHits := c.SpacedHits
	if accesses > 0 && spacedHits == 0 {
		spacedHits = 1
	}
	multiWatch := c.DistinctViewers >= 2 || playEq >= 1.65 || spacedHits >= 2 || c.ReentryCount >= 1
	freshDrop := isFreshDrop(c, now)
	finishedSingle := accesses > 0 && c.MaxCompletionPct >= 85 && !multiWatch && !c.TrailingCursorAhead && !freshDrop

	if finishedSingle || c.BehindSeriesFrontier {
		return true, "finished_or_behind"
	}

	_, band, _ := ExplainCandidateScore(EvictCtxL1Demote, c, weights, now)
	switch band {
	case "1B":
		return false, "prehydrate_hot"
	case "1A":
		return false, "live_hot"
	case "1C":
		return true, "post_watch_hot"
	default:
		if unwatchedPrehydrate && c.CreatedAt > 0 && weights.UnwatchedPrehydrateGraceHours > 0 {
			ageHours := float64(nowUnix-c.CreatedAt) / 3600.0
			if ageHours < 0 {
				ageHours = 0
			}
			if ageHours < weights.UnwatchedPrehydrateGraceHours {
				return false, "prehydrate_grace"
			}
		}
		if accesses > 0 && c.MaxCompletionPct >= 10.0 && c.MaxCompletionPct < 85.0 && weights.ResumeMaxIdleHours > 0 && idleHours < weights.ResumeMaxIdleHours {
			return false, "paused_resume"
		}
		return true, "cooling"
	}
}
