package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	cacheAnalyticsSchemaVersion = 1
	cacheAnalyticsMaxDays       = 90
	maxGhostCacheEntries        = 3000
	maxAgeSamples               = 2048
	maxRecentAnalyticsRecords   = 50
	maxRemissWindowRecords      = 2000
	cacheEventChannelCap        = 2048
)

// CountBytesBucket stores a count + byte total pair.
type CountBytesBucket struct {
	Count int64 `json:"count"`
	Bytes int64 `json:"bytes"`
}

// CompositionBucket extends CountBytesBucket with share and hit efficiency info.
type CompositionBucket struct {
	Count    int64   `json:"count"`
	Bytes    int64   `json:"bytes"`
	PctBytes float64 `json:"pct_bytes"`
	HitCount int64   `json:"hit_count,omitempty"`
	AvgHits  float64 `json:"avg_hits,omitempty"`
}

// OriginCompositionBucket summarizes origin_source watched vs unwatched breakdown.
type OriginCompositionBucket struct {
	Count          int64   `json:"count"`
	Bytes          int64   `json:"bytes"`
	PctBytes       float64 `json:"pct_bytes"`
	WatchedCount   int64   `json:"watched_count"`
	UnwatchedCount int64   `json:"unwatched_count"`
}

// RollupTotals stores cumulative lifecycle counters for a day or window.
type RollupTotals struct {
	BytesDownloaded        int64 `json:"bytes_downloaded"`
	BytesServedDisk        int64 `json:"bytes_served_disk"`
	BytesServedS3          int64 `json:"bytes_served_s3"`
	UncommittedOriginBytes int64 `json:"uncommitted_origin_bytes"`
	Commits                int64 `json:"commits"`
	Prehydrates            int64 `json:"prehydrates"`
	Evictions              int64 `json:"evictions"`
	Demotions              int64 `json:"demotions"`
	Remisses               int64 `json:"remisses"`
	RemissBytes            int64 `json:"remiss_bytes"`
	Abandons               int64 `json:"abandons"`
}

// DailyRollup records one day's lifecycle rollup (legacy UTC persistence or viewer-TZ aggregation).
type DailyRollup struct {
	Date string `json:"date"`
	RollupTotals
}

// HourlyRollup records one UTC hour's lifecycle rollup (keyed as "2006-01-02T15").
type HourlyRollup struct {
	Hour string `json:"hour"`
	RollupTotals
}

// WindowStatsSnapshot is the computed rollup presented for 7d, 30d, and all_time.
type WindowStatsSnapshot struct {
	RollupTotals
	BytesServedTotal int64   `json:"bytes_served_total"`
	Ratio            float64 `json:"ratio"`
	SavedOriginBytes int64   `json:"saved_origin_bytes"`
}

// EvictionOutcomeSummary captures how useful evicted items were prior to eviction.
type EvictionOutcomeSummary struct {
	NeverWatched CountBytesBucket `json:"never_watched"`
	Abandoned    CountBytesBucket `json:"abandoned"`
	OneAndDone   CountBytesBucket `json:"one_and_done"`
	MultiHit     CountBytesBucket `json:"multi_hit"`
}

// PrehydrationROISummary measures watched vs unwatched prehydrated content outcomes.
type PrehydrationROISummary struct {
	CommittedCount        int64   `json:"committed_count"`
	CommittedBytes        int64   `json:"committed_bytes"`
	EvictedWatchedCount   int64   `json:"evicted_watched_count"`
	EvictedWatchedBytes   int64   `json:"evicted_watched_bytes"`
	EvictedUnwatchedCount int64   `json:"evicted_unwatched_count"`
	EvictedUnwatchedBytes int64   `json:"evicted_unwatched_bytes"`
	WatchedRatePct        float64 `json:"watched_rate_pct"`
}

// L1DemotionCohort summarizes demoted L1 items that served >=1 L1 hit vs 0 hits (pass-through waste).
type L1DemotionCohort struct {
	WithHit    CountBytesBucket `json:"with_hit"`
	WithoutHit CountBytesBucket `json:"without_hit"`
	HitRatePct float64          `json:"hit_rate_pct"`
}

// L1DemotionSummary tracks L1 -> L2 demotion usefulness globally and by operational cohort.
type L1DemotionSummary struct {
	WithHit      CountBytesBucket            `json:"with_hit"`
	WithoutHit   CountBytesBucket            `json:"without_hit"`
	HitRatePct   float64                     `json:"hit_rate_pct"`
	ByOrigin     map[string]L1DemotionCohort `json:"by_origin"`
	ByMediaType  map[string]L1DemotionCohort `json:"by_media_type"`
	BySizeBucket map[string]L1DemotionCohort `json:"by_size_bucket"`
}

// ReuseTimingSummary tracks elapsed time between prior access/commit and subsequent cache hits.
type ReuseTimingSummary struct {
	TotalCount  int64                               `json:"total_count"`
	TotalBytes  int64                               `json:"total_bytes"`
	Within1hPct float64                             `json:"within_1h_pct"`
	Within6hPct float64                             `json:"within_6h_pct"`
	Buckets     map[string]CountBytesBucket         `json:"buckets"`
	ByTier      map[string]map[string]CountBytesBucket `json:"by_tier"`
	ByOrigin    map[string]map[string]CountBytesBucket `json:"by_origin"`
	ByMediaType map[string]map[string]CountBytesBucket `json:"by_media_type"`
}

// GhostEntry remembers a genuinely evicted item to detect future re-misses.
// Never contains raw upstream URLs or credentials.
type GhostEntry struct {
	Key              string  `json:"key"`
	Tier             string  `json:"tier"`
	Reason           string  `json:"reason"`
	Size             int64   `json:"size"`
	EvictedAt        int64   `json:"evicted_at"`
	AgeSecs          int64   `json:"age_secs"`
	OriginSource     string  `json:"origin_source,omitempty"`
	MediaType        string  `json:"media_type,omitempty"`
	Title            string  `json:"title,omitempty"`
	Year             int     `json:"year,omitempty"`
	Quality          string  `json:"quality,omitempty"`
	AccessCount      int64   `json:"access_count,omitempty"`
	MaxCompletionPct float64 `json:"max_completion_pct,omitempty"`
	ShadowScorePct   float64 `json:"shadow_score_pct,omitempty"`
}

// AnalyticsEvictionRecord is a bounded recent-eviction entry (sanitized; no raw URLs).
type AnalyticsEvictionRecord struct {
	Timestamp        int64   `json:"ts"`
	Key              string  `json:"key"`
	Title            string  `json:"title,omitempty"`
	MediaType        string  `json:"media_type,omitempty"`
	Tier             string  `json:"tier"`
	Reason           string  `json:"reason"`
	Outcome          string  `json:"outcome"`
	Size             int64   `json:"size"`
	AgeHours         float64 `json:"age_hours"`
	AccessCount      int64   `json:"access_count"`
	DistinctViewers  int     `json:"distinct_viewers"`
	MaxCompletionPct float64 `json:"max_completion_pct"`
	OriginSource     string  `json:"origin_source,omitempty"`
	ShadowScorePct   float64 `json:"shadow_score_pct,omitempty"`
}

// AnalyticsRemissRecord is a bounded recent re-miss ("regret") entry (sanitized; no raw URLs).
type AnalyticsRemissRecord struct {
	Timestamp             int64   `json:"ts"`
	Key                   string  `json:"key"`
	Title                 string  `json:"title,omitempty"`
	MediaType             string  `json:"media_type,omitempty"`
	EvictedTier           string  `json:"evicted_tier"`
	EvictReason           string  `json:"evict_reason"`
	Size                  int64   `json:"size"`
	TimeSinceEvictedHours float64 `json:"time_since_evicted_hours"`
	PriorAccessCount      int64   `json:"prior_access_count"`
	PriorCompletionPct    float64 `json:"prior_completion_pct"`
	ShadowScorePct        float64 `json:"shadow_score_pct,omitempty"`
}

type remissWindowEvent struct {
	At    int64  `json:"at"`
	Bytes int64  `json:"bytes"`
	Tier  string `json:"tier,omitempty"`
}

type remissPersistedState struct {
	CountTotal           int64                       `json:"count_total"`
	BytesTotal           int64                       `json:"bytes_total"`
	ByTier               map[string]CountBytesBucket `json:"by_tier"`
	ByReason             map[string]CountBytesBucket `json:"by_reason"`
	ByMediaType          map[string]CountBytesBucket `json:"by_media_type"`
	ShadowEvaluatedCount int64                       `json:"shadow_evaluated_count"`
	ShadowTop25Count     int64                       `json:"shadow_top25_count"`
	ShadowTop50Count     int64                       `json:"shadow_top50_count"`
	WindowEvents         []remissWindowEvent         `json:"window_events,omitempty"`
}

type cacheAnalyticsPersistedState struct {
	SchemaVersion      int                         `json:"schema_version"`
	TrackingSince      time.Time                   `json:"tracking_since"`
	Lifetime           RollupTotals                `json:"lifetime"`
	DailyRollups       map[string]*DailyRollup     `json:"daily_rollups"`
	HourlyRollups      map[string]*HourlyRollup    `json:"hourly_rollups,omitempty"`
	EvictionOutcomes   EvictionOutcomeSummary      `json:"eviction_outcomes"`
	PrehydrationROI    PrehydrationROISummary      `json:"prehydration_roi"`
	AgeBuckets         map[string]CountBytesBucket `json:"age_buckets"`
	AgeSamplesHours    []float64                   `json:"age_samples_hours,omitempty"`
	AgeSampleCursor    int                         `json:"age_sample_cursor"`
	AgeTotalHoursSum   float64                     `json:"age_total_hours_sum"`
	AgeTotalCount      int64                       `json:"age_total_count"`
	AgeMaxHours        float64                     `json:"age_max_hours"`
	EvictedByTier      map[string]CountBytesBucket `json:"evicted_by_tier"`
	EvictedByReason    map[string]CountBytesBucket `json:"evicted_by_reason"`
	EvictedByMediaType map[string]CountBytesBucket `json:"evicted_by_media_type"`
	EvictedBySize      map[string]CountBytesBucket `json:"evicted_by_size_bucket"`
	EvictedByEra       map[string]CountBytesBucket `json:"evicted_by_release_era"`
	L1Demotion         L1DemotionSummary           `json:"l1_demotion"`
	ReuseTiming        ReuseTimingSummary          `json:"reuse_timing"`
	Remiss             remissPersistedState        `json:"remiss"`
	Ghost              map[string]*GhostEntry      `json:"ghost"`
	RecentEvictions    []AnalyticsEvictionRecord   `json:"recent_evictions,omitempty"`
	RecentRemisses     []AnalyticsRemissRecord     `json:"recent_remisses,omitempty"`
}

// CacheEvent is one sanitized NDJSON record in cache_events.jsonl (never holds URLs).
type CacheEvent struct {
	TS               int64   `json:"ts"`
	Type             string  `json:"type"` // commit, playback_end, demote, evict, remiss, abandon
	Key              string  `json:"key"`
	Tier             string  `json:"tier,omitempty"`
	FromTier         string  `json:"from_tier,omitempty"`
	ToTier           string  `json:"to_tier,omitempty"`
	Reason           string  `json:"reason,omitempty"`
	Size             int64   `json:"size,omitempty"`
	DownloadedBytes  int64   `json:"downloaded_bytes,omitempty"`
	ServedBytes      int64   `json:"served_bytes,omitempty"`
	Origin           string  `json:"origin,omitempty"`
	MediaType        string  `json:"media_type,omitempty"`
	Title            string  `json:"title,omitempty"`
	Year             int     `json:"year,omitempty"`
	SeriesID         string  `json:"series_id,omitempty"`
	SeasonNumber     int     `json:"season_number,omitempty"`
	EpisodeNumber    int     `json:"episode_number,omitempty"`
	Quality          string  `json:"quality,omitempty"`
	DurationSecs     int     `json:"duration_secs,omitempty"`
	AirDate          string  `json:"air_date,omitempty"`
	CatalogAddedAt   int64   `json:"catalog_added_at,omitempty"`
	AccessCount      int64   `json:"access_count,omitempty"`
	L1PostCommitHits int64   `json:"l1_post_commit_hits,omitempty"`
	ReuseGapSecs     int64   `json:"reuse_gap_secs,omitempty"`
	DistinctViewers  int     `json:"distinct_viewers,omitempty"`
	MaxCompletionPct float64 `json:"max_completion_pct,omitempty"`
	AgeSecs          int64   `json:"age_secs,omitempty"`
	ShadowScorePct   float64 `json:"shadow_score_pct,omitempty"`
}

// EvictionPreviewItem compares live LRU order against Scored order (populated in Stage 3).
type EvictionPreviewItem struct {
	Key              string   `json:"key"`
	Title            string   `json:"title,omitempty"`
	MediaType        string   `json:"media_type,omitempty"`
	Tier             string   `json:"tier"`
	Size             int64    `json:"size"`
	AccessCount      int64    `json:"access_count"`
	DistinctViewers  int      `json:"distinct_viewers,omitempty"`
	PlayEquivalents  float64  `json:"play_equivalents,omitempty"`
	SpacedHits       int      `json:"spaced_hits,omitempty"`
	ReentryCount     int      `json:"reentry_count,omitempty"`
	MaxCompletionPct float64  `json:"max_completion_pct"`
	OriginSource     string   `json:"origin_source,omitempty"`
	AgeHours         float64  `json:"age_hours"`
	IdleHours        float64  `json:"idle_hours"`
	Score            float64  `json:"score"`
	Band             string   `json:"band,omitempty"`
	ReasonTags       []string `json:"reason_tags,omitempty"`
	LRURank          int      `json:"lru_rank"`
	ScoredRank       int      `json:"scored_rank"`
}

// EvictionBandCounts summarizes how many items in a tier pool sit in each Unified v2 zone/band.
type EvictionBandCounts struct {
	Band1A  int `json:"band_1a"`
	Band1B  int `json:"band_1b"`
	Band1C  int `json:"band_1c"`
	Cooling int `json:"cooling"`
}

// EvictionPreviewBlock holds side-by-side upcoming eviction queues (populated in Stage 3).
type EvictionPreviewBlock struct {
	LivePolicy    string                `json:"live_policy"`
	Context       string                `json:"context"`
	TotalPool     int                   `json:"total_pool"`
	Limit         int                   `json:"limit,omitempty"`
	BandCounts    EvictionBandCounts    `json:"band_counts,omitempty"`
	LRUQueue      []EvictionPreviewItem `json:"lru_queue"`
	ScoredKeep    []EvictionPreviewItem `json:"scored_evict_first"`
	MostProtected []EvictionPreviewItem `json:"most_protected,omitempty"`
}

// TieredEvictionQueues exposes separate L1 Disk and L2 S3 queues using each tier's real context.
type TieredEvictionQueues struct {
	LivePolicy string                `json:"live_policy"`
	Disk       *EvictionPreviewBlock `json:"disk,omitempty"`
	S3         *EvictionPreviewBlock `json:"s3,omitempty"`
}

// AnalyticsRuntimeInfo exposes active policy/capacity settings for the Efficiency & Lifecycle UI.
type AnalyticsRuntimeInfo struct {
	EffectiveBackend     string         `json:"effective_backend"`
	EvictionPolicy       string         `json:"eviction_policy"`
	L1ConfiguredCapBytes    int64          `json:"l1_configured_cap_bytes"`
	L1BackedBytes           int64          `json:"l1_backed_bytes"`
	HybridLifecyclePrestage bool           `json:"hybrid_lifecycle_prestage"`
	S3ConfiguredCapBytes    int64          `json:"s3_configured_cap_bytes"`
	MaxIdleAgeSeconds       int64          `json:"max_idle_age_seconds"`
	L1Weights               ScoringWeights `json:"l1_weights"`
	S3Weights               ScoringWeights `json:"s3_weights"`
}

// TopHitItem represents a high-value item currently in the cache index.
type TopHitItem struct {
	Key              string  `json:"key"`
	Title            string  `json:"title"`
	MediaType        string  `json:"media_type"`
	Tier             string  `json:"tier"`
	Size             int64   `json:"size"`
	Year             int     `json:"year,omitempty"`
	Quality          string  `json:"quality,omitempty"`
	AccessCount      int64   `json:"access_count"`
	DistinctViewers  int     `json:"distinct_viewers"`
	PlayEquivalents  float64 `json:"play_equivalents,omitempty"`
	MaxCompletionPct float64 `json:"max_completion_pct"`
	BytesServedTotal int64   `json:"bytes_served_total"`
	OriginSource     string  `json:"origin_source,omitempty"`
	LastAccessed     int64   `json:"last_accessed"`
	CreatedAt        int64   `json:"created_at"`
}

// LiveCompositionSummary breaks down the currently resident cached items.
type LiveCompositionSummary struct {
	TotalItems       int                                 `json:"total_items"`
	TotalBytes       int64                               `json:"total_bytes"`
	DiskItems        int                                 `json:"disk_items"`
	DiskBytes        int64                               `json:"disk_bytes"`
	S3Items          int                                 `json:"s3_items"`
	S3Bytes          int64                               `json:"s3_bytes"`
	ByMediaType      map[string]CompositionBucket        `json:"by_media_type"`
	BySizeBucket     map[string]CompositionBucket        `json:"by_size_bucket"`
	ByReleaseEra     map[string]CompositionBucket        `json:"by_release_era"`
	ByOrigin         map[string]OriginCompositionBucket  `json:"by_origin"`
	MetadataCoverage MetadataCoverageSummary             `json:"metadata_coverage"`
	TopHitItems      []TopHitItem                        `json:"top_hit_items"`
}

// MetadataCoverageSummary reports metadata resolution completeness across tracked items.
type MetadataCoverageSummary struct {
	Total       int     `json:"total"`
	Resolved    int     `json:"resolved"`
	Inferred    int     `json:"inferred"`
	Missing     int     `json:"missing"`
	CoveragePct float64 `json:"coverage_pct"`
}

// AgeHistogramSnapshot holds eviction-age distribution and percentile stats.
type AgeHistogramSnapshot struct {
	Buckets     map[string]CountBytesBucket `json:"buckets"`
	SampleCount int                         `json:"sample_count"`
	TotalCount  int64                       `json:"total_count"`
	P50Hours    float64                     `json:"p50_hours"`
	P90Hours    float64                     `json:"p90_hours"`
	P95Hours    float64                     `json:"p95_hours"`
	AvgHours    float64                     `json:"avg_hours"`
	MaxHours    float64                     `json:"max_hours"`
}

// RemissSnapshot reports Ghost Cache regret / re-miss stats.
type RemissSnapshot struct {
	GhostCacheEntries    int                         `json:"ghost_cache_entries"`
	GhostCacheCap        int                         `json:"ghost_cache_cap"`
	Count24h             int64                       `json:"count_24h"`
	Bytes24h             int64                       `json:"bytes_24h"`
	Count7d              int64                       `json:"count_7d"`
	Bytes7d              int64                       `json:"bytes_7d"`
	Count30d             int64                       `json:"count_30d"`
	Bytes30d             int64                       `json:"bytes_30d"`
	CountTotal           int64                       `json:"count_total"`
	BytesTotal           int64                       `json:"bytes_total"`
	ByTier               map[string]CountBytesBucket `json:"by_tier"`
	ByReason             map[string]CountBytesBucket `json:"by_reason"`
	ByMediaType          map[string]CountBytesBucket `json:"by_media_type"`
	ShadowEvaluatedCount int64                       `json:"shadow_evaluated_count"`
	ShadowTop25Count     int64                       `json:"shadow_top25_count"`
	ShadowTop50Count     int64                       `json:"shadow_top50_count"`
	ShadowTop25Pct       float64                     `json:"shadow_top25_pct"`
	ShadowTop50Pct       float64                     `json:"shadow_top50_pct"`
}

// EventLogSnapshot describes cache_events.jsonl status and capacity.
type EventLogSnapshot struct {
	Enabled       bool   `json:"enabled"`
	Path          string `json:"path,omitempty"`
	MaxBytes      int64  `json:"max_bytes"`
	CurrentBytes  int64  `json:"current_bytes"`
	RotatedBytes  int64  `json:"rotated_bytes"`
	DroppedEvents int64  `json:"dropped_events"`
}

// CacheAnalyticsResponse is returned by GET /api/cache/analytics.
type CacheAnalyticsResponse struct {
	SchemaVersion int                    `json:"schema_version"`
	GeneratedAt   string                 `json:"generated_at"`
	Timezone      string                 `json:"timezone,omitempty"`
	Tier          string                 `json:"tier"`
	TrackingSince string                 `json:"tracking_since"`
	LivingRatio   WindowStatsSnapshot    `json:"living_ratio"`
	Windows       struct {
		Window7d    WindowStatsSnapshot `json:"7d"`
		Window30d   WindowStatsSnapshot `json:"30d"`
		AllTime     WindowStatsSnapshot `json:"all_time"`
		DailySeries []DailyRollup       `json:"daily_series"`
	} `json:"windows"`
	LiveComposition LiveCompositionSummary `json:"live_composition"`
	Lifecycle       struct {
		EvictionOutcomes   EvictionOutcomeSummary      `json:"eviction_outcomes"`
		PrehydrationROI    PrehydrationROISummary      `json:"prehydration_roi"`
		AgeAtEviction      AgeHistogramSnapshot        `json:"age_at_eviction"`
		EvictedByTier      map[string]CountBytesBucket `json:"evicted_by_tier"`
		EvictedByReason    map[string]CountBytesBucket `json:"evicted_by_reason"`
		EvictedByMediaType map[string]CountBytesBucket `json:"evicted_by_media_type"`
		EvictedBySize      map[string]CountBytesBucket `json:"evicted_by_size_bucket"`
		EvictedByEra       map[string]CountBytesBucket `json:"evicted_by_release_era"`
		L1Demotion         L1DemotionSummary           `json:"l1_demotion"`
		ReuseTiming        ReuseTimingSummary          `json:"reuse_timing"`
	} `json:"lifecycle"`
	Remiss          RemissSnapshot            `json:"remiss"`
	RecentEvictions []AnalyticsEvictionRecord `json:"recent_evictions"`
	RecentRemisses  []AnalyticsRemissRecord   `json:"recent_remisses"`
	EvictionPreview *EvictionPreviewBlock     `json:"eviction_preview,omitempty"`
	EvictionQueues  *TieredEvictionQueues     `json:"eviction_queues,omitempty"`
	RuntimeConfig   *AnalyticsRuntimeInfo     `json:"runtime_config,omitempty"`
	EventLog        EventLogSnapshot          `json:"event_log"`
}

// CacheAnalyticsSummary is the compact footprint added to /debug/state.
type CacheAnalyticsSummary struct {
	SchemaVersion          int     `json:"schema_version"`
	TrackingSince          string  `json:"tracking_since"`
	Ratio7d                float64 `json:"ratio_7d"`
	Ratio30d               float64 `json:"ratio_30d"`
	RatioAllTime           float64 `json:"ratio_all_time"`
	CommitsTotal           int64   `json:"commits_total"`
	EvictionsTotal         int64   `json:"evictions_total"`
	DemotionsTotal         int64   `json:"demotions_total"`
	RemissesTotal          int64   `json:"remisses_total"`
	Remisses24h            int64   `json:"remisses_24h"`
	UncommittedOriginBytes int64   `json:"uncommitted_origin_bytes"`
	GhostCacheEntries      int     `json:"ghost_cache_entries"`
	EventLogBytes          int64   `json:"event_log_bytes"`
	EventLogDropped        int64   `json:"event_log_dropped"`
}

// CacheAnalytics manages persistent cache efficiency telemetry and the rotated JSONL ledger.
// Lock ordering invariant: CacheAnalytics.mu and flushMu are strict leaf locks. Never acquire
// GlobalRegistry.Lock, FileCacheState.Lock, or CacheIndex.mu while holding them.
type CacheAnalytics struct {
	pendingDL     atomic.Int64
	pendingSVDisk atomic.Int64
	pendingSVS3   atomic.Int64
	droppedEvents atomic.Int64

	mu           sync.Mutex
	flushMu      sync.Mutex
	persistPath  string
	eventPath    string
	eventMaxSize int64
	nowFn        func() time.Time
	state        cacheAnalyticsPersistedState
	dirty        bool

	eventMu        sync.Mutex
	eventFile      *os.File
	eventFileBytes int64
	eventCh        chan CacheEvent

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

var (
	cacheAnalyticsMu     sync.RWMutex
	globalCacheAnalytics *CacheAnalytics
)

func getCacheAnalytics() *CacheAnalytics {
	cacheAnalyticsMu.RLock()
	ca := globalCacheAnalytics
	cacheAnalyticsMu.RUnlock()
	return ca
}

func setGlobalCacheAnalytics(ca *CacheAnalytics) {
	cacheAnalyticsMu.Lock()
	old := globalCacheAnalytics
	globalCacheAnalytics = ca
	cacheAnalyticsMu.Unlock()
	if old != nil && old != ca {
		old.Stop()
	}
}

// InitCacheAnalytics initializes the process-wide CacheAnalytics singleton from GlobalConfig.
func InitCacheAnalytics() *CacheAnalytics {
	stateDir := ""
	var eventMaxBytes int64 = 25 * 1024 * 1024
	if GlobalConfig != nil {
		stateDir = GlobalConfig.GetStateDir()
		eventMaxBytes = GlobalConfig.GetCacheEventLogMaxBytes()
	}
	ca := NewCacheAnalytics(stateDir, eventMaxBytes)
	setGlobalCacheAnalytics(ca)
	if stateDir != "" {
		log.Printf("[CacheAnalytics] Initialized (snapshot=%s, event_log=%s, max_bytes=%s)",
			filepath.Join(stateDir, "cache_analytics.json"),
			filepath.Join(stateDir, "cache_events.jsonl"),
			formatLogMaxBytesLog(eventMaxBytes))
	}
	return ca
}

// NewCacheAnalytics constructs a CacheAnalytics instance, loading persisted state if present
// and starting background flush/event-writer goroutines when stateDir is non-empty.
func NewCacheAnalytics(stateDir string, eventLogMaxBytes int64) *CacheAnalytics {
	return newCacheAnalyticsWithClock(stateDir, eventLogMaxBytes, time.Now)
}

func newCacheAnalyticsWithClock(stateDir string, eventLogMaxBytes int64, nowFn func() time.Time) *CacheAnalytics {
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().UTC()
	ca := &CacheAnalytics{
		eventMaxSize: eventLogMaxBytes,
		nowFn:        nowFn,
		stopCh:       make(chan struct{}),
		state:        newFreshAnalyticsState(now),
	}
	if stateDir != "" {
		_ = os.MkdirAll(stateDir, 0755)
		ca.persistPath = filepath.Join(stateDir, "cache_analytics.json")
		ca.eventPath = filepath.Join(stateDir, "cache_events.jsonl")
		ca.load()
		if ca.eventMaxSize > 0 {
			ca.eventCh = make(chan CacheEvent, cacheEventChannelCap)
			ca.wg.Add(1)
			go ca.eventWriterLoop()
		}
		ca.wg.Add(1)
		go ca.flushLoop()
	}
	return ca
}

func newFreshAnalyticsState(now time.Time) cacheAnalyticsPersistedState {
	return cacheAnalyticsPersistedState{
		SchemaVersion:      cacheAnalyticsSchemaVersion,
		TrackingSince:      now.UTC(),
		DailyRollups:       make(map[string]*DailyRollup),
		HourlyRollups:      make(map[string]*HourlyRollup),
		AgeBuckets:         make(map[string]CountBytesBucket),
		EvictedByTier:      make(map[string]CountBytesBucket),
		EvictedByReason:    make(map[string]CountBytesBucket),
		EvictedByMediaType: make(map[string]CountBytesBucket),
		EvictedBySize:      make(map[string]CountBytesBucket),
		EvictedByEra:       make(map[string]CountBytesBucket),
		L1Demotion: L1DemotionSummary{
			ByOrigin:     make(map[string]L1DemotionCohort),
			ByMediaType:  make(map[string]L1DemotionCohort),
			BySizeBucket: make(map[string]L1DemotionCohort),
		},
		ReuseTiming: ReuseTimingSummary{
			Buckets:     make(map[string]CountBytesBucket),
			ByTier:      make(map[string]map[string]CountBytesBucket),
			ByOrigin:    make(map[string]map[string]CountBytesBucket),
			ByMediaType: make(map[string]map[string]CountBytesBucket),
		},
		Remiss: remissPersistedState{
			ByTier:      make(map[string]CountBytesBucket),
			ByReason:    make(map[string]CountBytesBucket),
			ByMediaType: make(map[string]CountBytesBucket),
		},
		Ghost: make(map[string]*GhostEntry),
	}
}

func (ca *CacheAnalytics) ensureMapsLocked(now time.Time) {
	if ca.state.SchemaVersion == 0 {
		ca.state.SchemaVersion = cacheAnalyticsSchemaVersion
	}
	if ca.state.TrackingSince.IsZero() {
		ca.state.TrackingSince = now.UTC()
	}
	if ca.state.DailyRollups == nil {
		ca.state.DailyRollups = make(map[string]*DailyRollup)
	}
	if ca.state.HourlyRollups == nil {
		ca.state.HourlyRollups = make(map[string]*HourlyRollup)
	}
	if ca.state.AgeBuckets == nil {
		ca.state.AgeBuckets = make(map[string]CountBytesBucket)
	}
	if ca.state.EvictedByTier == nil {
		ca.state.EvictedByTier = make(map[string]CountBytesBucket)
	}
	if ca.state.EvictedByReason == nil {
		ca.state.EvictedByReason = make(map[string]CountBytesBucket)
	}
	if ca.state.EvictedByMediaType == nil {
		ca.state.EvictedByMediaType = make(map[string]CountBytesBucket)
	}
	if ca.state.EvictedBySize == nil {
		ca.state.EvictedBySize = make(map[string]CountBytesBucket)
	}
	if ca.state.EvictedByEra == nil {
		ca.state.EvictedByEra = make(map[string]CountBytesBucket)
	}
	if ca.state.L1Demotion.ByOrigin == nil {
		ca.state.L1Demotion.ByOrigin = make(map[string]L1DemotionCohort)
	}
	if ca.state.L1Demotion.ByMediaType == nil {
		ca.state.L1Demotion.ByMediaType = make(map[string]L1DemotionCohort)
	}
	if ca.state.L1Demotion.BySizeBucket == nil {
		ca.state.L1Demotion.BySizeBucket = make(map[string]L1DemotionCohort)
	}
	if ca.state.ReuseTiming.Buckets == nil {
		ca.state.ReuseTiming.Buckets = make(map[string]CountBytesBucket)
	}
	if ca.state.ReuseTiming.ByTier == nil {
		ca.state.ReuseTiming.ByTier = make(map[string]map[string]CountBytesBucket)
	}
	if ca.state.ReuseTiming.ByOrigin == nil {
		ca.state.ReuseTiming.ByOrigin = make(map[string]map[string]CountBytesBucket)
	}
	if ca.state.ReuseTiming.ByMediaType == nil {
		ca.state.ReuseTiming.ByMediaType = make(map[string]map[string]CountBytesBucket)
	}
	if ca.state.Remiss.ByTier == nil {
		ca.state.Remiss.ByTier = make(map[string]CountBytesBucket)
	}
	if ca.state.Remiss.ByReason == nil {
		ca.state.Remiss.ByReason = make(map[string]CountBytesBucket)
	}
	if ca.state.Remiss.ByMediaType == nil {
		ca.state.Remiss.ByMediaType = make(map[string]CountBytesBucket)
	}
	if ca.state.Ghost == nil {
		ca.state.Ghost = make(map[string]*GhostEntry)
	}
}

func (ca *CacheAnalytics) load() {
	if ca.persistPath == "" {
		return
	}
	data, err := os.ReadFile(ca.persistPath)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[CacheAnalytics] Warning: could not read %s: %v; starting fresh", ca.persistPath, err)
		}
		return
	}
	if len(data) == 0 {
		return
	}
	var parsed cacheAnalyticsPersistedState
	if err := json.Unmarshal(data, &parsed); err != nil {
		log.Printf("[CacheAnalytics] Warning: corrupt JSON in %s (%v); starting fresh", ca.persistPath, err)
		return
	}
	ca.mu.Lock()
	ca.state = parsed
	ca.ensureMapsLocked(ca.nowFn())
	ca.pruneRollupsLocked(ca.nowFn())
	ca.mu.Unlock()
}

// Stop flushes pending transfer counters and drains queued JSONL events cleanly.
func (ca *CacheAnalytics) Stop() {
	if ca == nil {
		return
	}
	ca.stopOnce.Do(func() {
		close(ca.stopCh)
		ca.wg.Wait()
		_ = ca.Flush()
		ca.eventMu.Lock()
		if ca.eventFile != nil {
			_ = ca.eventFile.Close()
			ca.eventFile = nil
		}
		ca.eventMu.Unlock()
	})
}

func (ca *CacheAnalytics) flushLoop() {
	defer ca.wg.Done()
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ca.stopCh:
			return
		case <-ticker.C:
			if err := ca.Flush(); err != nil {
				log.Printf("[CacheAnalytics] Periodic flush warning: %v", err)
			}
		}
	}
}

// Flush drains atomic byte deltas and writes cache_analytics.json atomically if dirty.
func (ca *CacheAnalytics) Flush() error {
	if ca == nil || ca.persistPath == "" {
		return nil
	}
	ca.flushMu.Lock()
	defer ca.flushMu.Unlock()

	now := ca.nowFn().UTC()
	ca.mu.Lock()
	ca.drainPendingTransfersLocked(now)
	if !ca.dirty {
		ca.mu.Unlock()
		return nil
	}
	ca.ensureMapsLocked(now)
	ca.pruneRollupsLocked(now)
	payload, err := json.MarshalIndent(ca.state, "", "  ")
	if err != nil {
		ca.mu.Unlock()
		return err
	}
	ca.dirty = false
	ca.mu.Unlock()

	if err := writeFileAtomic(ca.persistPath, payload); err != nil {
		ca.mu.Lock()
		ca.dirty = true
		ca.mu.Unlock()
		return err
	}
	return nil
}

// Reset clears historical analytics, Ghost Cache, and event ledger files.
func (ca *CacheAnalytics) Reset() error {
	if ca == nil {
		return nil
	}
	now := ca.nowFn().UTC()
	ca.pendingDL.Store(0)
	ca.pendingSVDisk.Store(0)
	ca.pendingSVS3.Store(0)
	ca.droppedEvents.Store(0)

	ca.mu.Lock()
	ca.state = newFreshAnalyticsState(now)
	ca.dirty = true
	ca.mu.Unlock()

	if ca.eventCh != nil {
	drainLoop:
		for {
			select {
			case <-ca.eventCh:
			default:
				break drainLoop
			}
		}
	}
	ca.eventMu.Lock()
	if ca.eventFile != nil {
		_ = ca.eventFile.Close()
		ca.eventFile = nil
	}
	ca.eventFileBytes = 0
	if ca.eventPath != "" {
		_ = os.Remove(ca.eventPath)
		_ = os.Remove(ca.eventPath + ".1")
	}
	ca.eventMu.Unlock()

	return ca.Flush()
}

// RecordTransferDelta accumulates hot-path byte transfers without mutex contention.
func (ca *CacheAnalytics) RecordTransferDelta(downloaded, servedDisk, servedS3 int64) {
	if ca == nil {
		return
	}
	if downloaded > 0 {
		ca.pendingDL.Add(downloaded)
	}
	if servedDisk > 0 {
		ca.pendingSVDisk.Add(servedDisk)
	}
	if servedS3 > 0 {
		ca.pendingSVS3.Add(servedS3)
	}
}

func (ca *CacheAnalytics) ensureHourLocked(now time.Time) *HourlyRollup {
	ca.ensureMapsLocked(now)
	hourKey := now.UTC().Format("2006-01-02T15")
	h, ok := ca.state.HourlyRollups[hourKey]
	if !ok || h == nil {
		h = &HourlyRollup{Hour: hourKey}
		ca.state.HourlyRollups[hourKey] = h
		ca.pruneRollupsLocked(now)
	}
	return h
}

func (ca *CacheAnalytics) pruneRollupsLocked(now time.Time) {
	dayCutoff := now.UTC().AddDate(0, 0, -(cacheAnalyticsMaxDays - 1)).Format("2006-01-02")
	for day := range ca.state.DailyRollups {
		if day < dayCutoff {
			delete(ca.state.DailyRollups, day)
		}
	}
	// Keep one extra UTC day so UTC-12..UTC+14 viewers never lose boundary hours.
	hourCutoff := now.UTC().AddDate(0, 0, -cacheAnalyticsMaxDays).Format("2006-01-02T15")
	for hour := range ca.state.HourlyRollups {
		if hour < hourCutoff {
			delete(ca.state.HourlyRollups, hour)
		}
	}
}

func resolveAnalyticsLocation(tzName string) *time.Location {
	trimmed := strings.TrimSpace(tzName)
	if trimmed != "" && len(trimmed) <= 64 {
		if loc, err := time.LoadLocation(trimmed); err == nil && loc != nil {
			return loc
		}
	}
	if time.Local != nil {
		return time.Local
	}
	return time.UTC
}

func (ca *CacheAnalytics) rollupDaysInLocationLocked(now time.Time, loc *time.Location) ([]DailyRollup, RollupTotals, RollupTotals) {
	if loc == nil {
		loc = resolveAnalyticsLocation("")
	}
	nowLocal := now.In(loc)
	todayLocal := nowLocal.Format("2006-01-02")
	cut7 := nowLocal.AddDate(0, 0, -6).Format("2006-01-02")
	cut30 := nowLocal.AddDate(0, 0, -29).Format("2006-01-02")

	byDay := make(map[string]*DailyRollup)
	addDay := func(dateKey string, totals RollupTotals) {
		d, ok := byDay[dateKey]
		if !ok {
			d = &DailyRollup{Date: dateKey}
			byDay[dateKey] = d
		}
		addRollupTotals(&d.RollupTotals, totals)
	}

	// Preserve legacy pre-upgrade DailyRollups; clamp any UTC-tomorrow bucket back onto todayLocal.
	for _, d := range ca.state.DailyRollups {
		if d == nil || d.Date == "" {
			continue
		}
		targetDate := d.Date
		if targetDate > todayLocal {
			targetDate = todayLocal
		}
		addDay(targetDate, d.RollupTotals)
	}

	for _, h := range ca.state.HourlyRollups {
		if h == nil || h.Hour == "" {
			continue
		}
		var localDate string
		if ts, err := time.ParseInLocation("2006-01-02T15", h.Hour, time.UTC); err == nil {
			localDate = ts.In(loc).Format("2006-01-02")
		} else if len(h.Hour) >= 10 {
			localDate = h.Hour[:10]
		} else {
			continue
		}
		addDay(localDate, h.RollupTotals)
	}

	series := make([]DailyRollup, 0, len(byDay))
	var tot7, tot30 RollupTotals
	for _, d := range byDay {
		series = append(series, *d)
		if d.Date >= cut7 {
			addRollupTotals(&tot7, d.RollupTotals)
		}
		if d.Date >= cut30 {
			addRollupTotals(&tot30, d.RollupTotals)
		}
	}
	sort.Slice(series, func(i, j int) bool { return series[i].Date < series[j].Date })
	return series, tot7, tot30
}

func (ca *CacheAnalytics) drainPendingTransfersLocked(now time.Time) {
	dl := ca.pendingDL.Swap(0)
	sd := ca.pendingSVDisk.Swap(0)
	ss := ca.pendingSVS3.Swap(0)
	if dl == 0 && sd == 0 && ss == 0 {
		return
	}
	hour := ca.ensureHourLocked(now)
	ca.state.Lifetime.BytesDownloaded += dl
	ca.state.Lifetime.BytesServedDisk += sd
	ca.state.Lifetime.BytesServedS3 += ss
	hour.BytesDownloaded += dl
	hour.BytesServedDisk += sd
	hour.BytesServedS3 += ss
	ca.dirty = true
}

func (ca *CacheAnalytics) emitEvent(ev CacheEvent) {
	if ca == nil || ca.eventCh == nil || ca.eventMaxSize <= 0 {
		return
	}
	select {
	case ca.eventCh <- ev:
	default:
		ca.droppedEvents.Add(1)
	}
}

func (ca *CacheAnalytics) eventWriterLoop() {
	defer ca.wg.Done()
	for {
		select {
		case ev := <-ca.eventCh:
			ca.writeEventLine(ev)
		case <-ca.stopCh:
			for {
				select {
				case ev := <-ca.eventCh:
					ca.writeEventLine(ev)
				default:
					return
				}
			}
		}
	}
}

func (ca *CacheAnalytics) writeEventLine(ev CacheEvent) {
	if ca.eventPath == "" || ca.eventMaxSize <= 0 {
		return
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return
	}
	line = append(line, '\n')

	ca.eventMu.Lock()
	defer ca.eventMu.Unlock()

	if err := ca.ensureEventFileLocked(); err != nil {
		return
	}
	if ca.eventFileBytes > 0 && ca.eventFileBytes+int64(len(line)) > ca.eventMaxSize {
		ca.rotateEventFileLocked()
		if err := ca.ensureEventFileLocked(); err != nil {
			return
		}
	}
	n, err := ca.eventFile.Write(line)
	if err == nil {
		ca.eventFileBytes += int64(n)
	}
}

func (ca *CacheAnalytics) ensureEventFileLocked() error {
	if ca.eventFile != nil {
		return nil
	}
	if info, err := os.Stat(ca.eventPath); err == nil {
		ca.eventFileBytes = info.Size()
	} else {
		ca.eventFileBytes = 0
	}
	f, err := os.OpenFile(ca.eventPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	ca.eventFile = f
	return nil
}

func (ca *CacheAnalytics) rotateEventFileLocked() {
	if ca.eventFile != nil {
		_ = ca.eventFile.Close()
		ca.eventFile = nil
	}
	backup := ca.eventPath + ".1"
	_ = os.Remove(backup)
	_ = os.Rename(ca.eventPath, backup)
	ca.eventFileBytes = 0
}

// MediaTypeBucket normalizes media_type strings into movie, series, or unknown.
func MediaTypeBucket(mt string) string {
	switch strings.ToLower(strings.TrimSpace(mt)) {
	case "movie":
		return "movie"
	case "series", "episode":
		return "series"
	default:
		return "unknown"
	}
}

// SizeBucket groups content sizes into coarse operational cohorts.
func SizeBucket(size int64) string {
	const (
		mb = 1024 * 1024
		gb = 1024 * mb
	)
	switch {
	case size < 500*mb:
		return "<500MB"
	case size < 2*gb:
		return "500MB-2GB"
	case size < 5*gb:
		return "2-5GB"
	case size < 15*gb:
		return "5-15GB"
	default:
		return ">15GB"
	}
}

// ReleaseEraBucket groups release years relative to the current year.
func ReleaseEraBucket(year int, now time.Time) string {
	if year <= 0 {
		return "unknown"
	}
	diff := now.UTC().Year() - year
	switch {
	case diff < 1:
		return "new (<1y)"
	case diff <= 3:
		return "recent (1-3y)"
	case diff <= 10:
		return "catalog (3-10y)"
	default:
		return "classic (>10y)"
	}
}

// AgeHoursBucket groups residency ages at eviction into readable bands.
func AgeHoursBucket(ageHours float64) string {
	switch {
	case ageHours < 6:
		return "<6h"
	case ageHours < 24:
		return "6-24h"
	case ageHours < 72:
		return "1-3d"
	case ageHours < 168:
		return "3-7d"
	case ageHours < 336:
		return "7-14d"
	case ageHours < 720:
		return "14-30d"
	default:
		return ">30d"
	}
}

// ReuseGapBucket groups elapsed seconds before a subsequent cache hit into operational windows.
func ReuseGapBucket(gapSecs int64) string {
	switch {
	case gapSecs < 3600:
		return "<1h"
	case gapSecs < 6*3600:
		return "1-6h"
	case gapSecs < 24*3600:
		return "6-24h"
	case gapSecs < 72*3600:
		return "1-3d"
	default:
		return ">3d"
	}
}

func normalizeOriginBucket(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "live":
		return "live"
	case "prehydrate":
		return "prehydrate"
	default:
		return "unknown"
	}
}

func normalizeReuseTierBucket(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case IndexTierDisk:
		return IndexTierDisk
	case IndexTierS3:
		return IndexTierS3
	default:
		return "unknown"
	}
}

func addCountBytes(m map[string]CountBytesBucket, key string, bytes int64) {
	if key == "" {
		key = "unknown"
	}
	b := m[key]
	b.Count++
	b.Bytes += bytes
	m[key] = b
}

func addNestedCountBytes(m map[string]map[string]CountBytesBucket, outerKey, innerKey string, bytes int64) {
	if outerKey == "" {
		outerKey = "unknown"
	}
	sub := m[outerKey]
	if sub == nil {
		sub = make(map[string]CountBytesBucket)
		m[outerKey] = sub
	}
	addCountBytes(sub, innerKey, bytes)
}

func updateL1DemotionCounts(withHit, withoutHit *CountBytesBucket, hitRatePct *float64, hasHit bool, size int64) {
	if hasHit {
		withHit.Count++
		withHit.Bytes += size
	} else {
		withoutHit.Count++
		withoutHit.Bytes += size
	}
	total := withHit.Count + withoutHit.Count
	if total > 0 {
		*hitRatePct = (float64(withHit.Count) / float64(total)) * 100
	}
}

func updateL1DemotionCohort(c *L1DemotionCohort, hasHit bool, size int64) {
	updateL1DemotionCounts(&c.WithHit, &c.WithoutHit, &c.HitRatePct, hasHit, size)
}

func addL1DemotionCohortMap(m map[string]L1DemotionCohort, key string, hasHit bool, size int64) {
	if key == "" {
		key = "unknown"
	}
	c := m[key]
	updateL1DemotionCohort(&c, hasHit, size)
	m[key] = c
}

func copyCountBytesMap(src map[string]CountBytesBucket) map[string]CountBytesBucket {
	out := make(map[string]CountBytesBucket, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func copyNestedCountBytesMap(src map[string]map[string]CountBytesBucket) map[string]map[string]CountBytesBucket {
	out := make(map[string]map[string]CountBytesBucket, len(src))
	for k, sub := range src {
		out[k] = copyCountBytesMap(sub)
	}
	return out
}

func copyL1DemotionCohortMap(src map[string]L1DemotionCohort) map[string]L1DemotionCohort {
	out := make(map[string]L1DemotionCohort, len(src))
	for k, v := range src {
		total := v.WithHit.Count + v.WithoutHit.Count
		if total > 0 {
			v.HitRatePct = (float64(v.WithHit.Count) / float64(total)) * 100
		} else {
			v.HitRatePct = 0
		}
		out[k] = v
	}
	return out
}

func copyL1DemotionSummary(src L1DemotionSummary) L1DemotionSummary {
	out := L1DemotionSummary{
		WithHit:      src.WithHit,
		WithoutHit:   src.WithoutHit,
		ByOrigin:     copyL1DemotionCohortMap(src.ByOrigin),
		ByMediaType:  copyL1DemotionCohortMap(src.ByMediaType),
		BySizeBucket: copyL1DemotionCohortMap(src.BySizeBucket),
	}
	total := out.WithHit.Count + out.WithoutHit.Count
	if total > 0 {
		out.HitRatePct = (float64(out.WithHit.Count) / float64(total)) * 100
	}
	return out
}

func copyReuseTimingSummary(src ReuseTimingSummary) ReuseTimingSummary {
	out := ReuseTimingSummary{
		TotalCount:  src.TotalCount,
		TotalBytes:  src.TotalBytes,
		Buckets:     copyCountBytesMap(src.Buckets),
		ByTier:      copyNestedCountBytesMap(src.ByTier),
		ByOrigin:    copyNestedCountBytesMap(src.ByOrigin),
		ByMediaType: copyNestedCountBytesMap(src.ByMediaType),
	}
	if out.TotalCount > 0 {
		h1 := out.Buckets["<1h"].Count
		h6 := h1 + out.Buckets["1-6h"].Count
		out.Within1hPct = (float64(h1) / float64(out.TotalCount)) * 100
		out.Within6hPct = (float64(h6) / float64(out.TotalCount)) * 100
	}
	return out
}

func cloneEventMetadata(vod VODMetadata) (mediaType, title, seriesID, quality string, year, season, episode, durSecs int) {
	mediaType = MediaTypeBucket(vod.MediaType)
	title = strings.TrimSpace(vod.Title)
	seriesID = strings.TrimSpace(vod.SeriesID)
	quality = strings.TrimSpace(vod.Quality)
	year = vod.Year
	season = vod.SeasonNumber
	episode = vod.EpisodeNumber
	durSecs = vod.DurationSecs
	return
}

// RecordCommit records a newly committed item in persistent rollups, prehydration ROI, and JSONL.
func (ca *CacheAnalytics) RecordCommit(key string, meta FileMeta, tier, originSource string, vodMeta VODMetadata) {
	if ca == nil || key == "" {
		return
	}
	now := ca.nowFn().UTC()
	origin := strings.ToLower(strings.TrimSpace(originSource))
	if origin != "prehydrate" {
		if origin == "" {
			origin = "live"
		}
	}
	mt, title, seriesID, quality, year, season, episode, durSecs := cloneEventMetadata(vodMeta)

	ca.mu.Lock()
	hour := ca.ensureHourLocked(now)
	ca.state.Lifetime.Commits++
	hour.Commits++
	if origin == "prehydrate" {
		ca.state.Lifetime.Prehydrates++
		hour.Prehydrates++
		ca.state.PrehydrationROI.CommittedCount++
		ca.state.PrehydrationROI.CommittedBytes += meta.TotalSize
	}
	ca.dirty = true
	ca.mu.Unlock()

	ca.emitEvent(CacheEvent{
		TS:             now.Unix(),
		Type:           "commit",
		Key:            key,
		Tier:           tier,
		Size:           meta.TotalSize,
		Origin:         origin,
		MediaType:      mt,
		Title:          title,
		Year:           year,
		SeriesID:       seriesID,
		SeasonNumber:   season,
		EpisodeNumber:  episode,
		Quality:        quality,
		DurationSecs:   durSecs,
		AirDate:        strings.TrimSpace(vodMeta.AirDate),
		CatalogAddedAt: vodMeta.CatalogAddedAt,
	})
}

// RecordAbandon records upstream bytes downloaded for an aborted/stalled download before commit.
func (ca *CacheAnalytics) RecordAbandon(key, originSource string, downloadedBytes int64, vodMeta VODMetadata) {
	if ca == nil || key == "" || downloadedBytes <= 0 {
		return
	}
	now := ca.nowFn().UTC()
	mt, title, seriesID, quality, year, season, episode, durSecs := cloneEventMetadata(vodMeta)
	origin := strings.ToLower(strings.TrimSpace(originSource))
	if origin == "" {
		origin = "live"
	}

	ca.mu.Lock()
	hour := ca.ensureHourLocked(now)
	ca.state.Lifetime.Abandons++
	hour.Abandons++
	ca.state.Lifetime.UncommittedOriginBytes += downloadedBytes
	hour.UncommittedOriginBytes += downloadedBytes
	ca.dirty = true
	ca.mu.Unlock()

	ca.emitEvent(CacheEvent{
		TS:              now.Unix(),
		Type:            "abandon",
		Key:             key,
		Origin:          origin,
		DownloadedBytes: downloadedBytes,
		MediaType:       mt,
		Title:           title,
		Year:            year,
		SeriesID:        seriesID,
		SeasonNumber:    season,
		EpisodeNumber:   episode,
		Quality:         quality,
		DurationSecs:    durSecs,
		AirDate:         strings.TrimSpace(vodMeta.AirDate),
		CatalogAddedAt:  vodMeta.CatalogAddedAt,
	})
}

// RecordHitReuse records the elapsed time since prior access/commit on a cache hit.
func (ca *CacheAnalytics) RecordHitReuse(tier, originSource, mediaType string, size, gapSecs int64) {
	if ca == nil || gapSecs < 0 {
		return
	}
	now := ca.nowFn().UTC()
	tierKey := normalizeReuseTierBucket(tier)
	originKey := normalizeOriginBucket(originSource)
	mtKey := MediaTypeBucket(mediaType)
	bkt := ReuseGapBucket(gapSecs)
	if size < 0 {
		size = 0
	}

	ca.mu.Lock()
	ca.ensureMapsLocked(now)
	ca.state.ReuseTiming.TotalCount++
	ca.state.ReuseTiming.TotalBytes += size
	addCountBytes(ca.state.ReuseTiming.Buckets, bkt, size)
	addNestedCountBytes(ca.state.ReuseTiming.ByTier, tierKey, bkt, size)
	addNestedCountBytes(ca.state.ReuseTiming.ByOrigin, originKey, bkt, size)
	addNestedCountBytes(ca.state.ReuseTiming.ByMediaType, mtKey, bkt, size)
	ca.dirty = true
	ca.mu.Unlock()
}

// RecordPlaybackEnd logs a completed or idle-expired graduated playback session to the JSONL trace.
func (ca *CacheAnalytics) RecordPlaybackEnd(key, tier string, size, servedBytes int64, completionPct float64, vodMeta VODMetadata, isHit bool) {
	ca.RecordPlaybackEndWithReuse(key, tier, size, servedBytes, completionPct, vodMeta, isHit, 0)
}

// RecordPlaybackEndWithReuse logs a graduated playback end event with optional positive hit reuse gap.
func (ca *CacheAnalytics) RecordPlaybackEndWithReuse(key, tier string, size, servedBytes int64, completionPct float64, vodMeta VODMetadata, isHit bool, reuseGapSecs int64) {
	if ca == nil || key == "" {
		return
	}
	now := ca.nowFn().UTC()
	mt, title, seriesID, quality, year, season, episode, durSecs := cloneEventMetadata(vodMeta)
	reason := "miss"
	var evReuseSecs int64
	if isHit {
		reason = "hit"
		if reuseGapSecs > 0 {
			evReuseSecs = reuseGapSecs
		}
	}
	ca.emitEvent(CacheEvent{
		TS:               now.Unix(),
		Type:             "playback_end",
		Key:              key,
		Tier:             tier,
		Reason:           reason,
		Size:             size,
		ServedBytes:      servedBytes,
		MediaType:        mt,
		Title:            title,
		Year:             year,
		SeriesID:         seriesID,
		SeasonNumber:     season,
		EpisodeNumber:    episode,
		Quality:          quality,
		DurationSecs:     durSecs,
		AirDate:          strings.TrimSpace(vodMeta.AirDate),
		CatalogAddedAt:   vodMeta.CatalogAddedAt,
		MaxCompletionPct: completionPct,
		ReuseGapSecs:     evReuseSecs,
	})
}

// RecordDemotion records L1 -> L2 tier cycling (does NOT populate Ghost Cache) and tracks L1 pass-through waste.
func (ca *CacheAnalytics) RecordDemotion(entry CacheIndexEntry, fromTier, toTier, reason string) {
	if ca == nil || entry.Key == "" {
		return
	}
	now := ca.nowFn().UTC()
	mt := MediaTypeBucket(entry.MediaType)

	ca.mu.Lock()
	ca.ensureMapsLocked(now)
	hour := ca.ensureHourLocked(now)
	ca.state.Lifetime.Demotions++
	hour.Demotions++
	if strings.EqualFold(fromTier, IndexTierDisk) {
		origin := normalizeOriginBucket(entry.OriginSource)
		sizeBkt := SizeBucket(entry.Size)
		sz := entry.Size
		if sz < 0 {
			sz = 0
		}
		hasL1Hit := entry.L1PostCommitHits > 0 || (origin == "prehydrate" && entry.AccessCount > 0) || (origin == "live" && entry.AccessCount >= 2)
		updateL1DemotionCounts(&ca.state.L1Demotion.WithHit, &ca.state.L1Demotion.WithoutHit, &ca.state.L1Demotion.HitRatePct, hasL1Hit, sz)
		addL1DemotionCohortMap(ca.state.L1Demotion.ByOrigin, origin, hasL1Hit, sz)
		addL1DemotionCohortMap(ca.state.L1Demotion.ByMediaType, mt, hasL1Hit, sz)
		addL1DemotionCohortMap(ca.state.L1Demotion.BySizeBucket, sizeBkt, hasL1Hit, sz)
	}
	ca.dirty = true
	ca.mu.Unlock()

	ca.emitEvent(CacheEvent{
		TS:               now.Unix(),
		Type:             "demote",
		Key:              entry.Key,
		FromTier:         fromTier,
		ToTier:           toTier,
		Reason:           reason,
		Size:             entry.Size,
		Origin:           entry.OriginSource,
		MediaType:        mt,
		Title:            entry.Title,
		Year:             entry.ReleaseYear,
		SeriesID:         entry.SeriesID,
		SeasonNumber:     entry.SeasonNumber,
		EpisodeNumber:    entry.EpisodeNumber,
		Quality:          entry.Quality,
		DurationSecs:     entry.DurationSecs,
		AirDate:          strings.TrimSpace(entry.AirDate),
		CatalogAddedAt:   entry.CatalogAddedAt,
		AccessCount:      entry.AccessCount,
		L1PostCommitHits: entry.L1PostCommitHits,
		DistinctViewers:  len(entry.DistinctViewers),
		MaxCompletionPct: entry.MaxCompletionPct,
	})
}

// RecordEviction records a permanent removal from cache into outcome cohorts, age histograms,
// bounded recent evictions, the Ghost Cache (for re-miss detection), and the JSONL ledger.
func (ca *CacheAnalytics) RecordEviction(entry CacheIndexEntry, reason string, shadowScorePct float64) {
	if ca == nil || entry.Key == "" {
		return
	}
	now := ca.nowFn().UTC()
	nowUnix := now.Unix()
	if reason == "" {
		reason = "unknown"
	}
	tier := entry.Tier
	if tier == "" {
		tier = IndexTierDisk
	}
	mt := MediaTypeBucket(entry.MediaType)
	sizeBkt := SizeBucket(entry.Size)
	eraBkt := ReleaseEraBucket(entry.ReleaseYear, now)

	refStart := entry.CreatedAt
	if refStart <= 0 {
		refStart = entry.LastAccessed
	}
	var ageSecs int64
	if refStart > 0 && nowUnix > refStart {
		ageSecs = nowUnix - refStart
	}
	ageHours := float64(ageSecs) / 3600.0
	ageBkt := AgeHoursBucket(ageHours)

	var outcome string
	switch {
	case entry.AccessCount == 0:
		outcome = "never_watched"
	case entry.MaxCompletionPct < 25:
		outcome = "abandoned"
	case entry.AccessCount == 1:
		outcome = "one_and_done"
	default:
		outcome = "multi_hit"
	}

	ca.mu.Lock()
	hour := ca.ensureHourLocked(now)
	ca.state.Lifetime.Evictions++
	hour.Evictions++

	switch outcome {
	case "never_watched":
		ca.state.EvictionOutcomes.NeverWatched.Count++
		ca.state.EvictionOutcomes.NeverWatched.Bytes += entry.Size
	case "abandoned":
		ca.state.EvictionOutcomes.Abandoned.Count++
		ca.state.EvictionOutcomes.Abandoned.Bytes += entry.Size
	case "one_and_done":
		ca.state.EvictionOutcomes.OneAndDone.Count++
		ca.state.EvictionOutcomes.OneAndDone.Bytes += entry.Size
	case "multi_hit":
		ca.state.EvictionOutcomes.MultiHit.Count++
		ca.state.EvictionOutcomes.MultiHit.Bytes += entry.Size
	}

	if strings.EqualFold(entry.OriginSource, "prehydrate") {
		if entry.AccessCount > 0 {
			ca.state.PrehydrationROI.EvictedWatchedCount++
			ca.state.PrehydrationROI.EvictedWatchedBytes += entry.Size
		} else {
			ca.state.PrehydrationROI.EvictedUnwatchedCount++
			ca.state.PrehydrationROI.EvictedUnwatchedBytes += entry.Size
		}
	}

	addCountBytes(ca.state.AgeBuckets, ageBkt, entry.Size)
	if len(ca.state.AgeSamplesHours) < maxAgeSamples {
		ca.state.AgeSamplesHours = append(ca.state.AgeSamplesHours, ageHours)
	} else {
		idx := ca.state.AgeSampleCursor % maxAgeSamples
		ca.state.AgeSamplesHours[idx] = ageHours
		ca.state.AgeSampleCursor++
	}
	ca.state.AgeTotalHoursSum += ageHours
	ca.state.AgeTotalCount++
	if ageHours > ca.state.AgeMaxHours {
		ca.state.AgeMaxHours = ageHours
	}

	addCountBytes(ca.state.EvictedByTier, tier, entry.Size)
	addCountBytes(ca.state.EvictedByReason, reason, entry.Size)
	addCountBytes(ca.state.EvictedByMediaType, mt, entry.Size)
	addCountBytes(ca.state.EvictedBySize, sizeBkt, entry.Size)
	addCountBytes(ca.state.EvictedByEra, eraBkt, entry.Size)

	if len(ca.state.Ghost) >= maxGhostCacheEntries {
		if _, exists := ca.state.Ghost[entry.Key]; !exists {
			ca.evictOldestGhostLocked()
		}
	}
	ca.state.Ghost[entry.Key] = &GhostEntry{
		Key:              entry.Key,
		Tier:             tier,
		Reason:           reason,
		Size:             entry.Size,
		EvictedAt:        nowUnix,
		AgeSecs:          ageSecs,
		OriginSource:     entry.OriginSource,
		MediaType:        mt,
		Title:            entry.Title,
		Year:             entry.ReleaseYear,
		Quality:          entry.Quality,
		AccessCount:      entry.AccessCount,
		MaxCompletionPct: entry.MaxCompletionPct,
		ShadowScorePct:   shadowScorePct,
	}

	rec := AnalyticsEvictionRecord{
		Timestamp:        nowUnix,
		Key:              entry.Key,
		Title:            entry.Title,
		MediaType:        mt,
		Tier:             tier,
		Reason:           reason,
		Outcome:          outcome,
		Size:             entry.Size,
		AgeHours:         ageHours,
		AccessCount:      entry.AccessCount,
		DistinctViewers:  len(entry.DistinctViewers),
		MaxCompletionPct: entry.MaxCompletionPct,
		OriginSource:     entry.OriginSource,
		ShadowScorePct:   shadowScorePct,
	}
	ca.state.RecentEvictions = prependLimited(ca.state.RecentEvictions, rec, maxRecentAnalyticsRecords)
	ca.dirty = true
	ca.mu.Unlock()

	ca.emitEvent(CacheEvent{
		TS:               nowUnix,
		Type:             "evict",
		Key:              entry.Key,
		Tier:             tier,
		Reason:           reason,
		Size:             entry.Size,
		Origin:           entry.OriginSource,
		MediaType:        mt,
		Title:            entry.Title,
		Year:             entry.ReleaseYear,
		SeriesID:         entry.SeriesID,
		SeasonNumber:     entry.SeasonNumber,
		EpisodeNumber:    entry.EpisodeNumber,
		Quality:          entry.Quality,
		DurationSecs:     entry.DurationSecs,
		AirDate:          strings.TrimSpace(entry.AirDate),
		CatalogAddedAt:   entry.CatalogAddedAt,
		AccessCount:      entry.AccessCount,
		DistinctViewers:  len(entry.DistinctViewers),
		MaxCompletionPct: entry.MaxCompletionPct,
		AgeSecs:          ageSecs,
		ShadowScorePct:   shadowScorePct,
	})
}

// CheckAndRecordRemiss checks whether a live cache miss matches a recently evicted item in Ghost Cache.
// Must never be called for probe opens or speculative prehydrations.
func (ca *CacheAnalytics) CheckAndRecordRemiss(key, fallbackTitle, fallbackMediaType string, fallbackSize int64) bool {
	if ca == nil || key == "" {
		return false
	}
	now := ca.nowFn().UTC()
	nowUnix := now.Unix()

	ca.mu.Lock()
	g, ok := ca.state.Ghost[key]
	if !ok || g == nil {
		ca.mu.Unlock()
		return false
	}
	delete(ca.state.Ghost, key)

	sz := g.Size
	if sz <= 0 {
		sz = fallbackSize
	}
	title := g.Title
	if title == "" {
		title = fallbackTitle
	}
	mt := g.MediaType
	if mt == "" || mt == "unknown" {
		if fb := MediaTypeBucket(fallbackMediaType); fb != "unknown" {
			mt = fb
		}
	}
	if mt == "" {
		mt = "unknown"
	}
	var sinceEvictSecs int64
	if g.EvictedAt > 0 && nowUnix > g.EvictedAt {
		sinceEvictSecs = nowUnix - g.EvictedAt
	}

	hour := ca.ensureHourLocked(now)
	ca.state.Lifetime.Remisses++
	ca.state.Lifetime.RemissBytes += sz
	hour.Remisses++
	hour.RemissBytes += sz

	ca.state.Remiss.CountTotal++
	ca.state.Remiss.BytesTotal += sz
	addCountBytes(ca.state.Remiss.ByTier, g.Tier, sz)
	addCountBytes(ca.state.Remiss.ByReason, g.Reason, sz)
	addCountBytes(ca.state.Remiss.ByMediaType, mt, sz)

	if g.ShadowScorePct > 0 {
		ca.state.Remiss.ShadowEvaluatedCount++
		if g.ShadowScorePct >= 75 {
			ca.state.Remiss.ShadowTop25Count++
		}
		if g.ShadowScorePct >= 50 {
			ca.state.Remiss.ShadowTop50Count++
		}
	}

	ca.state.Remiss.WindowEvents = append(ca.state.Remiss.WindowEvents, remissWindowEvent{
		At:    nowUnix,
		Bytes: sz,
		Tier:  g.Tier,
	})
	ca.pruneRemissWindowLocked(nowUnix)

	rec := AnalyticsRemissRecord{
		Timestamp:             nowUnix,
		Key:                   key,
		Title:                 title,
		MediaType:             mt,
		EvictedTier:           g.Tier,
		EvictReason:           g.Reason,
		Size:                  sz,
		TimeSinceEvictedHours: float64(sinceEvictSecs) / 3600.0,
		PriorAccessCount:      g.AccessCount,
		PriorCompletionPct:    g.MaxCompletionPct,
		ShadowScorePct:        g.ShadowScorePct,
	}
	ca.state.RecentRemisses = prependLimited(ca.state.RecentRemisses, rec, maxRecentAnalyticsRecords)
	ca.dirty = true
	ca.mu.Unlock()

	ca.emitEvent(CacheEvent{
		TS:               nowUnix,
		Type:             "remiss",
		Key:              key,
		Tier:             g.Tier,
		Reason:           g.Reason,
		Size:             sz,
		Origin:           g.OriginSource,
		MediaType:        mt,
		Title:            title,
		Year:             g.Year,
		Quality:          g.Quality,
		AccessCount:      g.AccessCount,
		MaxCompletionPct: g.MaxCompletionPct,
		AgeSecs:          sinceEvictSecs,
		ShadowScorePct:   g.ShadowScorePct,
	})
	return true
}

func (ca *CacheAnalytics) evictOldestGhostLocked() {
	var oldestKey string
	var oldestTS int64
	first := true
	for k, g := range ca.state.Ghost {
		if g == nil {
			delete(ca.state.Ghost, k)
			return
		}
		if first || g.EvictedAt < oldestTS || (g.EvictedAt == oldestTS && k < oldestKey) {
			oldestKey = k
			oldestTS = g.EvictedAt
			first = false
		}
	}
	if oldestKey != "" {
		delete(ca.state.Ghost, oldestKey)
	}
}

func (ca *CacheAnalytics) pruneRemissWindowLocked(nowUnix int64) {
	cutoff := nowUnix - int64(30*24*time.Hour/time.Second)
	ev := ca.state.Remiss.WindowEvents
	keep := ev[:0]
	for _, item := range ev {
		if item.At >= cutoff {
			keep = append(keep, item)
		}
	}
	if len(keep) > maxRemissWindowRecords {
		keep = keep[len(keep)-maxRemissWindowRecords:]
	}
	ca.state.Remiss.WindowEvents = keep
}

func prependLimited[T any](slice []T, item T, limit int) []T {
	out := make([]T, 0, minInt(len(slice)+1, limit))
	out = append(out, item)
	for i := 0; i < len(slice) && len(out) < limit; i++ {
		out = append(out, slice[i])
	}
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func computeWindowStats(t RollupTotals) WindowStatsSnapshot {
	servedTotal := t.BytesServedDisk + t.BytesServedS3
	var ratio float64
	if t.BytesDownloaded > 0 {
		ratio = float64(servedTotal) / float64(t.BytesDownloaded)
	}
	return WindowStatsSnapshot{
		RollupTotals:     t,
		BytesServedTotal: servedTotal,
		Ratio:            ratio,
		SavedOriginBytes: servedTotal,
	}
}

func addRollupTotals(dst *RollupTotals, src RollupTotals) {
	dst.BytesDownloaded += src.BytesDownloaded
	dst.BytesServedDisk += src.BytesServedDisk
	dst.BytesServedS3 += src.BytesServedS3
	dst.UncommittedOriginBytes += src.UncommittedOriginBytes
	dst.Commits += src.Commits
	dst.Prehydrates += src.Prehydrates
	dst.Evictions += src.Evictions
	dst.Demotions += src.Demotions
	dst.Remisses += src.Remisses
	dst.RemissBytes += src.RemissBytes
	dst.Abandons += src.Abandons
}

func nearestRankFloat(sorted []float64, percentile float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int((percentile * float64(len(sorted)) / 100.0) + 0.999999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// normalizeTierFilter validates the tier query parameter into all, disk, or s3.
func normalizeTierFilter(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "disk", "l1":
		return "disk"
	case "s3", "l2":
		return "s3"
	default:
		return "all"
	}
}

func entryMatchesTierFilter(entry CacheIndexEntry, tierFilter string) bool {
	switch tierFilter {
	case "disk":
		return entry.Tier == IndexTierDisk || entry.Tier == IndexTierBoth || entry.Tier == ""
	case "s3":
		return entry.Tier == IndexTierS3 || entry.Tier == IndexTierBoth
	default:
		return true
	}
}

func buildLiveComposition(idx *CacheIndex, tierFilter string, now time.Time) LiveCompositionSummary {
	comp := LiveCompositionSummary{
		ByMediaType:  make(map[string]CompositionBucket),
		BySizeBucket: make(map[string]CompositionBucket),
		ByReleaseEra: make(map[string]CompositionBucket),
		ByOrigin:     make(map[string]OriginCompositionBucket),
	}
	if idx == nil {
		return comp
	}
	entries := idx.SnapshotEntries()
	hitSums := make(map[string]int64)
	topPool := make([]TopHitItem, 0, len(entries))

	for _, e := range entries {
		if !entryMatchesTierFilter(e, tierFilter) {
			continue
		}
		comp.TotalItems++
		comp.TotalBytes += e.Size
		switch e.Tier {
		case IndexTierS3:
			comp.S3Items++
			comp.S3Bytes += e.Size
		case IndexTierBoth:
			comp.DiskItems++
			comp.DiskBytes += e.Size
			comp.S3Items++
			comp.S3Bytes += e.Size
		default:
			comp.DiskItems++
			comp.DiskBytes += e.Size
		}

		mt := MediaTypeBucket(e.MediaType)
		bMT := comp.ByMediaType[mt]
		bMT.Count++
		bMT.Bytes += e.Size
		bMT.HitCount += e.AccessCount
		comp.ByMediaType[mt] = bMT
		hitSums[mt] += e.AccessCount

		sb := SizeBucket(e.Size)
		bSZ := comp.BySizeBucket[sb]
		bSZ.Count++
		bSZ.Bytes += e.Size
		bSZ.HitCount += e.AccessCount
		comp.BySizeBucket[sb] = bSZ

		era := ReleaseEraBucket(e.ReleaseYear, now)
		bEra := comp.ByReleaseEra[era]
		bEra.Count++
		bEra.Bytes += e.Size
		bEra.HitCount += e.AccessCount
		comp.ByReleaseEra[era] = bEra

		origin := strings.ToLower(strings.TrimSpace(e.OriginSource))
		if origin != "live" && origin != "prehydrate" {
			origin = "unknown"
		}
		bOrg := comp.ByOrigin[origin]
		bOrg.Count++
		bOrg.Bytes += e.Size
		if e.AccessCount > 0 {
			bOrg.WatchedCount++
		} else {
			bOrg.UnwatchedCount++
		}
		comp.ByOrigin[origin] = bOrg

		comp.MetadataCoverage.Total++
		switch {
		case e.MetadataEnriched:
			comp.MetadataCoverage.Resolved++
		case e.Title != "" || e.ReleaseYear > 0 || (e.MediaType != "" && e.MediaType != "unknown"):
			comp.MetadataCoverage.Inferred++
		default:
			comp.MetadataCoverage.Missing++
		}

		displayTitle := strings.TrimSpace(e.Title)
		if displayTitle == "" {
			displayTitle = e.Key
		}
		var playEq float64
		if e.Size > 0 && e.BytesServed > 0 {
			playEq = math.Round((float64(e.BytesServed)/float64(e.Size))*100) / 100
		}
		topPool = append(topPool, TopHitItem{
			Key:              e.Key,
			Title:            displayTitle,
			MediaType:        mt,
			Tier:             e.Tier,
			Size:             e.Size,
			Year:             e.ReleaseYear,
			Quality:          e.Quality,
			AccessCount:      e.AccessCount,
			DistinctViewers:  len(e.DistinctViewers),
			PlayEquivalents:  playEq,
			MaxCompletionPct: e.MaxCompletionPct,
			BytesServedTotal: e.BytesServed,
			OriginSource:     origin,
			LastAccessed:     e.LastAccessed,
			CreatedAt:        e.CreatedAt,
		})
	}

	if comp.TotalBytes > 0 {
		for k, v := range comp.ByMediaType {
			v.PctBytes = (float64(v.Bytes) / float64(comp.TotalBytes)) * 100
			if v.Count > 0 {
				v.AvgHits = float64(hitSums[k]) / float64(v.Count)
			}
			comp.ByMediaType[k] = v
		}
		for k, v := range comp.BySizeBucket {
			v.PctBytes = (float64(v.Bytes) / float64(comp.TotalBytes)) * 100
			if v.Count > 0 {
				v.AvgHits = float64(v.HitCount) / float64(v.Count)
			}
			comp.BySizeBucket[k] = v
		}
		for k, v := range comp.ByReleaseEra {
			v.PctBytes = (float64(v.Bytes) / float64(comp.TotalBytes)) * 100
			if v.Count > 0 {
				v.AvgHits = float64(v.HitCount) / float64(v.Count)
			}
			comp.ByReleaseEra[k] = v
		}
		for k, v := range comp.ByOrigin {
			v.PctBytes = (float64(v.Bytes) / float64(comp.TotalBytes)) * 100
			comp.ByOrigin[k] = v
		}
	}
	if comp.MetadataCoverage.Total > 0 {
		comp.MetadataCoverage.CoveragePct = (float64(comp.MetadataCoverage.Resolved) / float64(comp.MetadataCoverage.Total)) * 100
	}

	sort.Slice(topPool, func(i, j int) bool {
		if topPool[i].AccessCount != topPool[j].AccessCount {
			return topPool[i].AccessCount > topPool[j].AccessCount
		}
		if topPool[i].BytesServedTotal != topPool[j].BytesServedTotal {
			return topPool[i].BytesServedTotal > topPool[j].BytesServedTotal
		}
		return topPool[i].Key < topPool[j].Key
	})
	if len(topPool) > 50 {
		topPool = topPool[:50]
	}
	comp.TopHitItems = topPool
	return comp
}

func clampAnalyticsQueueLimit(limit int) int {
	if limit <= 0 {
		return 50
	}
	if limit < 5 {
		return 5
	}
	if limit > 200 {
		return 200
	}
	return limit
}

// BuildAnalyticsResponse builds the full structured analytics response for /api/cache/analytics.
func (ca *CacheAnalytics) BuildAnalyticsResponse(idx *CacheIndex, tierFilter string) CacheAnalyticsResponse {
	return ca.BuildAnalyticsResponseWithLimit(idx, tierFilter, 50)
}

// BuildAnalyticsResponseWithLimit builds /api/cache/analytics with a configurable per-tier queue limit (default 50, clamped 5..200).
func (ca *CacheAnalytics) BuildAnalyticsResponseWithLimit(idx *CacheIndex, tierFilter string, queueLimit int) CacheAnalyticsResponse {
	return ca.BuildAnalyticsResponseWithOptions(idx, tierFilter, queueLimit, nil)
}

// BuildAnalyticsResponseWithOptions builds /api/cache/analytics with queue limit and optional viewer timezone.
func (ca *CacheAnalytics) BuildAnalyticsResponseWithOptions(idx *CacheIndex, tierFilter string, queueLimit int, loc *time.Location) CacheAnalyticsResponse {
	queueLimit = clampAnalyticsQueueLimit(queueLimit)
	if loc == nil {
		loc = resolveAnalyticsLocation("")
	}
	now := time.Now().UTC()
	if ca != nil {
		now = ca.nowFn().UTC()
	}
	tier := normalizeTierFilter(tierFilter)

	var resp CacheAnalyticsResponse
	resp.SchemaVersion = cacheAnalyticsSchemaVersion
	resp.GeneratedAt = now.Format(time.RFC3339)
	resp.Timezone = loc.String()
	resp.Tier = tier

	// Living ratio directly from current CacheIndex lifetime stats
	if idx != nil {
		dl, _, sDisk, sS3 := idx.TransferStats()
		resp.LivingRatio = computeWindowStats(RollupTotals{
			BytesDownloaded: dl,
			BytesServedDisk: sDisk,
			BytesServedS3:   sS3,
		})
	}

	resp.LiveComposition = buildLiveComposition(idx, tier, now)

	if ca == nil {
		resp.TrackingSince = now.Format(time.RFC3339)
		return resp
	}

	ca.mu.Lock()
	ca.drainPendingTransfersLocked(now)
	ca.ensureMapsLocked(now)
	ca.pruneRollupsLocked(now)
	ca.pruneRemissWindowLocked(now.Unix())

	resp.TrackingSince = ca.state.TrackingSince.UTC().Format(time.RFC3339)

	series, tot7, tot30 := ca.rollupDaysInLocationLocked(now, loc)
	resp.Windows.Window7d = computeWindowStats(tot7)
	resp.Windows.Window30d = computeWindowStats(tot30)
	resp.Windows.AllTime = computeWindowStats(ca.state.Lifetime)
	if len(series) > 30 {
		series = series[len(series)-30:]
	}
	resp.Windows.DailySeries = series

	resp.Lifecycle.EvictionOutcomes = ca.state.EvictionOutcomes
	resp.Lifecycle.PrehydrationROI = ca.state.PrehydrationROI
	evTotalPre := resp.Lifecycle.PrehydrationROI.EvictedWatchedCount + resp.Lifecycle.PrehydrationROI.EvictedUnwatchedCount
	if evTotalPre > 0 {
		resp.Lifecycle.PrehydrationROI.WatchedRatePct = (float64(resp.Lifecycle.PrehydrationROI.EvictedWatchedCount) / float64(evTotalPre)) * 100
	}

	samplesCopy := append([]float64(nil), ca.state.AgeSamplesHours...)
	sort.Float64s(samplesCopy)
	var avgHours float64
	if ca.state.AgeTotalCount > 0 {
		avgHours = ca.state.AgeTotalHoursSum / float64(ca.state.AgeTotalCount)
	}
	resp.Lifecycle.AgeAtEviction = AgeHistogramSnapshot{
		Buckets:     copyCountBytesMap(ca.state.AgeBuckets),
		SampleCount: len(samplesCopy),
		TotalCount:  ca.state.AgeTotalCount,
		P50Hours:    nearestRankFloat(samplesCopy, 50),
		P90Hours:    nearestRankFloat(samplesCopy, 90),
		P95Hours:    nearestRankFloat(samplesCopy, 95),
		AvgHours:    avgHours,
		MaxHours:    ca.state.AgeMaxHours,
	}

	resp.Lifecycle.EvictedByTier = copyCountBytesMap(ca.state.EvictedByTier)
	resp.Lifecycle.EvictedByReason = copyCountBytesMap(ca.state.EvictedByReason)
	resp.Lifecycle.EvictedByMediaType = copyCountBytesMap(ca.state.EvictedByMediaType)
	resp.Lifecycle.EvictedBySize = copyCountBytesMap(ca.state.EvictedBySize)
	resp.Lifecycle.EvictedByEra = copyCountBytesMap(ca.state.EvictedByEra)
	resp.Lifecycle.L1Demotion = copyL1DemotionSummary(ca.state.L1Demotion)
	resp.Lifecycle.ReuseTiming = copyReuseTimingSummary(ca.state.ReuseTiming)

	nowUnix := now.Unix()
	cut24h := nowUnix - int64(24*time.Hour/time.Second)
	cut7d := nowUnix - int64(7*24*time.Hour/time.Second)
	cut30d := nowUnix - int64(30*24*time.Hour/time.Second)

	rem := RemissSnapshot{
		GhostCacheEntries:    len(ca.state.Ghost),
		GhostCacheCap:        maxGhostCacheEntries,
		CountTotal:           ca.state.Remiss.CountTotal,
		BytesTotal:           ca.state.Remiss.BytesTotal,
		ByTier:               copyCountBytesMap(ca.state.Remiss.ByTier),
		ByReason:             copyCountBytesMap(ca.state.Remiss.ByReason),
		ByMediaType:          copyCountBytesMap(ca.state.Remiss.ByMediaType),
		ShadowEvaluatedCount: ca.state.Remiss.ShadowEvaluatedCount,
		ShadowTop25Count:     ca.state.Remiss.ShadowTop25Count,
		ShadowTop50Count:     ca.state.Remiss.ShadowTop50Count,
	}
	for _, ev := range ca.state.Remiss.WindowEvents {
		if ev.At >= cut30d {
			rem.Count30d++
			rem.Bytes30d += ev.Bytes
		}
		if ev.At >= cut7d {
			rem.Count7d++
			rem.Bytes7d += ev.Bytes
		}
		if ev.At >= cut24h {
			rem.Count24h++
			rem.Bytes24h += ev.Bytes
		}
	}
	if rem.ShadowEvaluatedCount > 0 {
		rem.ShadowTop25Pct = (float64(rem.ShadowTop25Count) / float64(rem.ShadowEvaluatedCount)) * 100
		rem.ShadowTop50Pct = (float64(rem.ShadowTop50Count) / float64(rem.ShadowEvaluatedCount)) * 100
	}
	resp.Remiss = rem

	resp.RecentEvictions = append([]AnalyticsEvictionRecord(nil), ca.state.RecentEvictions...)
	resp.RecentRemisses = append([]AnalyticsRemissRecord(nil), ca.state.RecentRemisses...)
	ca.mu.Unlock()

	nowUTC := time.Now().UTC()
	resp.EvictionPreview = PreviewEvictionQueue(idx, tier, queueLimit, nowUTC)
	resp.EvictionQueues = PreviewTieredQueues(idx, queueLimit, nowUTC)
	resp.RuntimeConfig = buildAnalyticsRuntimeInfo()

	resp.EventLog = ca.snapshotEventLog()
	return resp
}

func (ca *CacheAnalytics) snapshotEventLog() EventLogSnapshot {
	if ca == nil {
		return EventLogSnapshot{}
	}
	snap := EventLogSnapshot{
		Enabled:       ca.eventMaxSize > 0 && ca.eventPath != "",
		Path:          ca.eventPath,
		MaxBytes:      ca.eventMaxSize,
		DroppedEvents: ca.droppedEvents.Load(),
	}
	if ca.eventPath != "" {
		if info, err := os.Stat(ca.eventPath); err == nil {
			snap.CurrentBytes = info.Size()
		}
		if info, err := os.Stat(ca.eventPath + ".1"); err == nil {
			snap.RotatedBytes = info.Size()
		}
	}
	return snap
}

// SummarySnapshot returns a lightweight lifecycle telemetry summary for /debug/state.
func (ca *CacheAnalytics) SummarySnapshot() CacheAnalyticsSummary {
	if ca == nil {
		return CacheAnalyticsSummary{}
	}
	now := ca.nowFn().UTC()
	nowUnix := now.Unix()
	cut24h := nowUnix - int64(24*time.Hour/time.Second)

	ca.mu.Lock()
	ca.drainPendingTransfersLocked(now)
	ca.ensureMapsLocked(now)
	_, tot7, tot30 := ca.rollupDaysInLocationLocked(now, resolveAnalyticsLocation(""))
	var rem24h int64
	for _, ev := range ca.state.Remiss.WindowEvents {
		if ev.At >= cut24h {
			rem24h++
		}
	}
	summary := CacheAnalyticsSummary{
		SchemaVersion:          cacheAnalyticsSchemaVersion,
		TrackingSince:          ca.state.TrackingSince.UTC().Format(time.RFC3339),
		Ratio7d:                computeWindowStats(tot7).Ratio,
		Ratio30d:               computeWindowStats(tot30).Ratio,
		RatioAllTime:           computeWindowStats(ca.state.Lifetime).Ratio,
		CommitsTotal:           ca.state.Lifetime.Commits,
		EvictionsTotal:         ca.state.Lifetime.Evictions,
		DemotionsTotal:         ca.state.Lifetime.Demotions,
		RemissesTotal:          ca.state.Remiss.CountTotal,
		Remisses24h:            rem24h,
		UncommittedOriginBytes: ca.state.Lifetime.UncommittedOriginBytes,
		GhostCacheEntries:      len(ca.state.Ghost),
	}
	ca.mu.Unlock()

	evLog := ca.snapshotEventLog()
	summary.EventLogBytes = evLog.CurrentBytes + evLog.RotatedBytes
	summary.EventLogDropped = evLog.DroppedEvents
	return summary
}

var _ = fmt.Sprint
