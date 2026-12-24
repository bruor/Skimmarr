package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"skimmarr/internal/eviction"
)

const (
	IndexTierDisk = "disk"
	IndexTierS3   = "s3"
	IndexTierBoth = "both"
)

// CacheIndexEntry stores persistent unified metadata and aging timestamps for a cached asset
// across L1 disk ("disk"), L2 S3 ("s3"), or both ("both").
type CacheIndexEntry struct {
	Key                  string   `json:"key"`
	URL                  string   `json:"url,omitempty"`
	Size                 int64    `json:"size"`
	Tier                 string   `json:"tier,omitempty"` // "disk", "s3", or "both"
	ContentType          string   `json:"content_type,omitempty"`
	ETag                 string   `json:"etag,omitempty"`
	LastModified         string   `json:"last_modified,omitempty"`
	CreatedAt            int64    `json:"created_at"`
	LastValidated        int64    `json:"last_validated,omitempty"`
	LastAccessed         int64    `json:"last_accessed"`
	BytesDownloaded      int64    `json:"bytes_downloaded,omitempty"`
	BytesServed          int64    `json:"bytes_served,omitempty"`
	BytesServedDisk      int64    `json:"bytes_served_disk,omitempty"`
	BytesServedS3        int64    `json:"bytes_served_s3,omitempty"`
	PendingRecompose     bool     `json:"pending_recompose,omitempty"`
	ChunkSize            int64    `json:"chunk_size,omitempty"`
	TotalParts           int      `json:"total_parts,omitempty"`
	RecomposeAttempts    int      `json:"recompose_attempts,omitempty"`
	LastRecomposeAttempt int64    `json:"last_recompose_attempt,omitempty"`
	OriginSource         string   `json:"origin_source,omitempty"` // "live" or "prehydrate"
	AccessCount          int64    `json:"access_count,omitempty"`
	L1PostCommitHits     int64    `json:"l1_post_commit_hits,omitempty"`
	SpacedHits           int      `json:"spaced_hits,omitempty"`
	LastSpacedHitAt      int64    `json:"last_spaced_hit_at,omitempty"`
	DistinctViewers      []string `json:"distinct_viewers,omitempty"`
	FirstServedAt        int64    `json:"first_served_at,omitempty"`
	LastServedAt         int64    `json:"last_served_at,omitempty"`
	DemotedAt            int64    `json:"demoted_at,omitempty"`
	MaxCompletionPct     float64  `json:"max_completion_pct,omitempty"`
	Title                string   `json:"title,omitempty"`
	MediaType            string   `json:"media_type,omitempty"`
	SeriesID             string   `json:"series_id,omitempty"`
	SeriesName           string   `json:"series_name,omitempty"`
	EpisodeName          string   `json:"episode_name,omitempty"`
	SeasonNumber         int      `json:"season_number,omitempty"`
	EpisodeNumber        int      `json:"episode_number,omitempty"`
	ReleaseYear          int      `json:"release_year,omitempty"`
	AirDate              string   `json:"air_date,omitempty"`
	DurationSecs         int      `json:"duration_secs,omitempty"`
	Genre                string   `json:"genre,omitempty"`
	Quality              string   `json:"quality,omitempty"`
	Rating               string   `json:"rating,omitempty"`
	CatalogAddedAt       int64    `json:"catalog_added_at,omitempty"`
	MetadataEnriched     bool     `json:"metadata_enriched,omitempty"`
}

// SeriesProgressEntry tracks series-level binge frontiers and trailing-cursor activity.
type SeriesProgressEntry = eviction.SeriesProgressState

// GhostReentryEntry tracks repeated post-eviction re-admissions of a cache key.
type GhostReentryEntry struct {
	Count      int   `json:"count"`
	LastSeenAt int64 `json:"last_seen_at"`
}

// ScoringContext supplies thread-safe snapshots of causal cross-item eviction signals.
type ScoringContext = eviction.ScoringContext

// CacheLifecycleStats tracks persistent cache tier transitions and evictions.
type CacheLifecycleStats struct {
	DemotedDiskToS3      int64                           `json:"demoted_disk_to_s3"`
	DemotedDiskToS3Bytes int64                           `json:"demoted_disk_to_s3_bytes"`
	EvictedCapacity      int64                           `json:"evicted_capacity"`
	EvictedCapacityBytes int64                           `json:"evicted_capacity_bytes"`
	EvictedTTL           int64                           `json:"evicted_ttl"`
	EvictedTTLBytes      int64                           `json:"evicted_ttl_bytes"`
	SeriesProgress       map[string]*SeriesProgressEntry `json:"series_progress,omitempty"`
	GhostReentries       map[string]*GhostReentryEntry   `json:"ghost_reentries,omitempty"`
}

// S3IndexEntry preserves backwards-compatible naming for legacy callers/tests.
type S3IndexEntry = CacheIndexEntry

const (
	pendingRecomposeRetention   = 7 * 24 * time.Hour
	maxDistinctViewersPerItem   = 16
	spacedHitGapSecs            = int64(4 * 3600)
	scoringContextRetentionSecs = int64(30 * 24 * 3600)
	maxSeriesProgressEntries    = 500
	maxGhostReentryEntries      = 5000
	maxGhostReentriesPerKey     = 3
)

func cloneIndexEntry(e *CacheIndexEntry) CacheIndexEntry {
	cp := *e
	if len(e.DistinctViewers) > 0 {
		cp.DistinctViewers = make([]string, len(e.DistinctViewers))
		copy(cp.DistinctViewers, e.DistinctViewers)
	}
	return cp
}

func cloneSeriesProgressMap(src map[string]*SeriesProgressEntry) map[string]*SeriesProgressEntry {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]*SeriesProgressEntry, len(src))
	for k, v := range src {
		if v != nil {
			cp := *v
			out[k] = &cp
		}
	}
	return out
}

func cloneGhostReentriesMap(src map[string]*GhostReentryEntry) map[string]*GhostReentryEntry {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]*GhostReentryEntry, len(src))
	for k, v := range src {
		if v != nil {
			cp := *v
			out[k] = &cp
		}
	}
	return out
}

func normalizeSeriesKey(seriesID, seriesName, title string) string {
	return eviction.NormalizeSeriesKey(seriesID, seriesName, title)
}

func compareSeasonEpisode(s1, e1, s2, e2 int) int {
	return eviction.CompareSeasonEpisode(s1, e1, s2, e2)
}

func pruneScoringContextLocked(lc *CacheLifecycleStats, nowUnix int64) bool {
	if lc == nil {
		return false
	}
	changed := false
	cutoff := nowUnix - scoringContextRetentionSecs
	if cutoff > 0 {
		for k, sp := range lc.SeriesProgress {
			if sp == nil || (sp.LastWatchAt > 0 && sp.LastWatchAt < cutoff) {
				delete(lc.SeriesProgress, k)
				changed = true
			}
		}
		for k, gr := range lc.GhostReentries {
			if gr == nil || (gr.LastSeenAt > 0 && gr.LastSeenAt < cutoff) {
				delete(lc.GhostReentries, k)
				changed = true
			}
		}
	}
	if len(lc.SeriesProgress) > maxSeriesProgressEntries {
		type kv struct {
			key string
			ts  int64
		}
		list := make([]kv, 0, len(lc.SeriesProgress))
		for k, v := range lc.SeriesProgress {
			ts := int64(0)
			if v != nil {
				ts = v.LastWatchAt
			}
			list = append(list, kv{key: k, ts: ts})
		}
		sort.Slice(list, func(i, j int) bool {
			if list[i].ts != list[j].ts {
				return list[i].ts < list[j].ts
			}
			return list[i].key < list[j].key
		})
		excess := len(list) - maxSeriesProgressEntries
		for i := 0; i < excess; i++ {
			delete(lc.SeriesProgress, list[i].key)
			changed = true
		}
	}
	if len(lc.GhostReentries) > maxGhostReentryEntries {
		type kv struct {
			key string
			ts  int64
		}
		list := make([]kv, 0, len(lc.GhostReentries))
		for k, v := range lc.GhostReentries {
			ts := int64(0)
			if v != nil {
				ts = v.LastSeenAt
			}
			list = append(list, kv{key: k, ts: ts})
		}
		sort.Slice(list, func(i, j int) bool {
			if list[i].ts != list[j].ts {
				return list[i].ts < list[j].ts
			}
			return list[i].key < list[j].key
		})
		excess := len(list) - maxGhostReentryEntries
		for i := 0; i < excess; i++ {
			delete(lc.GhostReentries, list[i].key)
			changed = true
		}
	}
	return changed
}

func updateSeriesProgressLocked(seriesMap map[string]*SeriesProgressEntry, seriesKey string, season, episode int, playEq float64, spacedHits int, nowUnix int64) bool {
	if seriesMap == nil || seriesKey == "" || (season <= 0 && episode <= 0) {
		return false
	}
	st, ok := seriesMap[seriesKey]
	if !ok || st == nil {
		st = &SeriesProgressEntry{}
		seriesMap[seriesKey] = st
	}
	changed := !ok
	hasHWM := st.HighWaterSeason > 0 || st.HighWaterEpisode > 0
	if hasHWM && compareSeasonEpisode(season, episode, st.HighWaterSeason, st.HighWaterEpisode) < 0 {
		if st.TrailingSeason != season || st.TrailingEpisode != episode || st.TrailingAt != nowUnix || st.MultiUserAt != nowUnix {
			st.TrailingSeason = season
			st.TrailingEpisode = episode
			st.TrailingAt = nowUnix
			st.MultiUserAt = nowUnix
			changed = true
		}
	} else if !hasHWM || compareSeasonEpisode(season, episode, st.HighWaterSeason, st.HighWaterEpisode) > 0 {
		st.HighWaterSeason = season
		st.HighWaterEpisode = episode
		changed = true
	}
	if playEq >= 1.65 || spacedHits >= 2 {
		if st.MultiUserAt != nowUnix {
			st.MultiUserAt = nowUnix
			changed = true
		}
		if (st.TrailingSeason == 0 && st.TrailingEpisode == 0) || compareSeasonEpisode(season, episode, st.HighWaterSeason, st.HighWaterEpisode) < 0 {
			st.TrailingSeason = season
			st.TrailingEpisode = episode
			st.TrailingAt = nowUnix
			changed = true
		}
	}
	if st.LastWatchAt != nowUnix {
		st.LastWatchAt = nowUnix
		changed = true
	}
	return changed
}

func syncEntrySeriesProgressLocked(lc *CacheLifecycleStats, e *CacheIndexEntry, nowUnix int64) bool {
	if lc == nil || e == nil || e.AccessCount <= 0 {
		return false
	}
	sk := normalizeSeriesKey(e.SeriesID, e.SeriesName, e.Title)
	if sk == "" || (e.SeasonNumber <= 0 && e.EpisodeNumber <= 0) {
		return false
	}
	if lc.SeriesProgress == nil {
		lc.SeriesProgress = make(map[string]*SeriesProgressEntry)
	}
	var playEq float64
	if e.Size > 0 && e.BytesServed > 0 {
		playEq = float64(e.BytesServed) / float64(e.Size)
	}
	changed := updateSeriesProgressLocked(lc.SeriesProgress, sk, e.SeasonNumber, e.EpisodeNumber, playEq, e.SpacedHits, nowUnix)
	if pruneScoringContextLocked(lc, nowUnix) {
		changed = true
	}
	return changed
}

func vodMetadataFromEntry(e *CacheIndexEntry) VODMetadata {
	if e == nil {
		return VODMetadata{}
	}
	return VODMetadata{
		Title:          e.Title,
		MediaType:      e.MediaType,
		SeriesID:       e.SeriesID,
		SeriesName:     e.SeriesName,
		EpisodeName:    e.EpisodeName,
		SeasonNumber:   e.SeasonNumber,
		EpisodeNumber:  e.EpisodeNumber,
		Year:           e.ReleaseYear,
		AirDate:        e.AirDate,
		DurationSecs:   e.DurationSecs,
		Genre:          e.Genre,
		Quality:        e.Quality,
		Rating:         e.Rating,
		CatalogAddedAt: e.CatalogAddedAt,
	}
}

func appendDistinctViewerLocked(e *CacheIndexEntry, viewerHash string) bool {
	if e == nil || viewerHash == "" {
		return false
	}
	for _, existing := range e.DistinctViewers {
		if existing == viewerHash {
			return false
		}
	}
	if len(e.DistinctViewers) >= maxDistinctViewersPerItem {
		return false
	}
	e.DistinctViewers = append(e.DistinctViewers, viewerHash)
	return true
}

func applyVODMetaToEntryLocked(e *CacheIndexEntry, m VODMetadata, markEnriched bool) bool {
	if e == nil {
		return false
	}
	changed := false
	merged := MergeVODMetadata(vodMetadataFromEntry(e), m)
	if merged.MediaType == "" && e.URL != "" {
		merged.MediaType = inferFallbackMediaType(e.URL)
	}

	if merged.Title != e.Title {
		e.Title = merged.Title
		changed = true
	}
	if merged.MediaType != e.MediaType {
		e.MediaType = merged.MediaType
		changed = true
	}
	if merged.SeriesID != e.SeriesID {
		e.SeriesID = merged.SeriesID
		changed = true
	}
	if merged.SeriesName != e.SeriesName {
		e.SeriesName = merged.SeriesName
		changed = true
	}
	if merged.EpisodeName != e.EpisodeName {
		e.EpisodeName = merged.EpisodeName
		changed = true
	}
	if merged.SeasonNumber != e.SeasonNumber {
		e.SeasonNumber = merged.SeasonNumber
		changed = true
	}
	if merged.EpisodeNumber != e.EpisodeNumber {
		e.EpisodeNumber = merged.EpisodeNumber
		changed = true
	}
	if merged.Year != e.ReleaseYear {
		e.ReleaseYear = merged.Year
		changed = true
	}
	if merged.AirDate != e.AirDate {
		e.AirDate = merged.AirDate
		changed = true
	}
	if merged.DurationSecs != e.DurationSecs {
		e.DurationSecs = merged.DurationSecs
		changed = true
	}
	if merged.Genre != e.Genre {
		e.Genre = merged.Genre
		changed = true
	}
	if merged.Quality != e.Quality {
		e.Quality = merged.Quality
		changed = true
	}
	if merged.Rating != e.Rating {
		e.Rating = merged.Rating
		changed = true
	}
	if merged.CatalogAddedAt != e.CatalogAddedAt {
		e.CatalogAddedAt = merged.CatalogAddedAt
		changed = true
	}
	if markEnriched && HasRichMetadata(merged) && !e.MetadataEnriched {
		e.MetadataEnriched = true
		changed = true
	}
	return changed
}

// CacheIndex tracks local aging and validation metadata across persistent tiers and sweeps idle objects.
type CacheIndex struct {
	mu                sync.Mutex
	saveMu            sync.Mutex
	indexPath         string
	entries           map[string]*CacheIndexEntry
	dirty             bool
	lifecycle         CacheLifecycleStats
	statsDirty        bool
	nowFn             func() time.Time
	stopCh            chan struct{}
	stopOnce          sync.Once
	loopCancel        context.CancelFunc
	recomposeTrigger  chan struct{}
	sizeEvictTrigger  chan struct{}
	recomposeInFlight map[string]bool
	wg                sync.WaitGroup
}

// S3AccessIndex preserves backwards-compatible naming for legacy callers/tests.
type S3AccessIndex = CacheIndex

// GlobalCacheIndex and GlobalS3Index track persistent assets on host-local STATE_DIR storage.
var (
	GlobalCacheIndex *CacheIndex
	GlobalS3Index    *S3AccessIndex
)

func getGlobalCacheIndex() *CacheIndex {
	if GlobalCacheIndex != nil {
		return GlobalCacheIndex
	}
	return GlobalS3Index
}

// NewCacheIndex constructs a unified CacheIndex persisted at indexPath.
func NewCacheIndex(indexPath string) *CacheIndex {
	return &CacheIndex{
		indexPath:         indexPath,
		entries:           make(map[string]*CacheIndexEntry),
		nowFn:             time.Now,
		stopCh:            make(chan struct{}),
		recomposeTrigger:  make(chan struct{}, 1),
		sizeEvictTrigger:  make(chan struct{}, 1),
		recomposeInFlight: make(map[string]bool),
	}
}

// NewS3AccessIndex constructs an S3AccessIndex persisted at indexPath.
func NewS3AccessIndex(indexPath string) *S3AccessIndex {
	return NewCacheIndex(indexPath)
}

func mergeIndexTier(existing, added string) string {
	switch {
	case added == "":
		return existing
	case existing == "" || existing == added:
		return added
	case existing == IndexTierBoth || added == IndexTierBoth:
		return IndexTierBoth
	default:
		return IndexTierBoth
	}
}

func (idx *S3AccessIndex) now() time.Time {
	if idx.nowFn != nil {
		return idx.nowFn()
	}
	return time.Now()
}

func (idx *S3AccessIndex) statsPath() string {
	if idx == nil || idx.indexPath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(idx.indexPath), "cache_stats.json")
}

func writeFileAtomic(targetPath string, data []byte) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp.%d", targetPath, time.Now().UnixNano())
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// Load reads an existing s3_index.json and optional cache_stats.json file from disk if present.
func (idx *S3AccessIndex) Load() error {
	if idx == nil || idx.indexPath == "" {
		return nil
	}
	data, err := os.ReadFile(idx.indexPath)
	if err != nil && !os.IsNotExist(err) {
		return err
	}

	var loaded map[string]*S3IndexEntry
	if err == nil {
		if uerr := json.Unmarshal(data, &loaded); uerr != nil {
			return uerr
		}
	}

	var loadedStats CacheLifecycleStats
	hasStats := false
	if sp := idx.statsPath(); sp != "" {
		if sdata, serr := os.ReadFile(sp); serr == nil {
			if uerr := json.Unmarshal(sdata, &loadedStats); uerr != nil {
				return uerr
			}
			hasStats = true
		} else if !os.IsNotExist(serr) {
			return serr
		}
	}

	idx.mu.Lock()
	for k, e := range loaded {
		if e != nil && k != "" {
			if e.Key == "" {
				e.Key = k
			}
			if e.ReleaseYear == 0 {
				if y := inferYearFromMetadata(vodMetadataFromEntry(e)); y > 0 {
					e.ReleaseYear = y
					idx.dirty = true
				}
			}
			idx.entries[k] = e
		}
	}
	if hasStats {
		idx.lifecycle = loadedStats
		if pruneScoringContextLocked(&idx.lifecycle, idx.now().Unix()) {
			idx.statsDirty = true
		}
	}
	idx.mu.Unlock()
	return nil
}

// Flush atomically writes the index and lifecycle stats to disk when dirty.
func (idx *S3AccessIndex) Flush() error {
	if idx == nil || idx.indexPath == "" {
		return nil
	}

	idx.mu.Lock()
	if !idx.dirty && !idx.statsDirty {
		idx.mu.Unlock()
		return nil
	}
	var indexData []byte
	var statsData []byte
	var err error
	flushIndex := idx.dirty
	flushStats := idx.statsDirty
	if flushIndex {
		indexData, err = json.MarshalIndent(idx.entries, "", "  ")
		if err != nil {
			idx.mu.Unlock()
			return err
		}
		idx.dirty = false
	}
	if flushStats {
		statsData, err = json.MarshalIndent(idx.lifecycle, "", "  ")
		if err != nil {
			if flushIndex {
				idx.dirty = true
			}
			idx.mu.Unlock()
			return err
		}
		idx.statsDirty = false
	}
	idx.mu.Unlock()

	idx.saveMu.Lock()
	defer idx.saveMu.Unlock()

	if flushIndex {
		if err := writeFileAtomic(idx.indexPath, indexData); err != nil {
			idx.markDirtyFlags(true, flushStats)
			return err
		}
	}
	if flushStats {
		if sp := idx.statsPath(); sp != "" {
			if err := writeFileAtomic(sp, statsData); err != nil {
				idx.markDirtyFlags(false, true)
				return err
			}
		}
	}
	return nil
}

func (idx *S3AccessIndex) markDirtyFlags(dirty, statsDirty bool) {
	idx.mu.Lock()
	if dirty {
		idx.dirty = true
	}
	if statsDirty {
		idx.statsDirty = true
	}
	idx.mu.Unlock()
}

// RecordCommit records or updates an S3 object commit and flushes immediately.
func (idx *CacheIndex) RecordCommit(key, targetURL string, size int64) {
	idx.RecordCommitForTier(key, FileMeta{URL: targetURL, TotalSize: size}, IndexTierS3)
}

// RecordCommitForTier records a newly committed object on a specific tier and flushes immediately.
func (idx *CacheIndex) RecordCommitForTier(key string, meta FileMeta, tier string) {
	idx.RecordCommitWithContext(key, meta, tier, "", VODMetadata{}, 0, nil)
}

// RecordCommitWithContext records a newly committed object along with origin source,
// resolved VOD metadata, and any graduated playbacks observed prior to commit.
func (idx *CacheIndex) RecordCommitWithContext(key string, meta FileMeta, tier, originSource string, vodMeta VODMetadata, playbackCount int64, viewerHashes []string) {
	if idx == nil || key == "" {
		return
	}
	if GlobalVODMetadataCache != nil {
		if cached, ok := GlobalVODMetadataCache.LookupByKeyOrURL(key, meta.URL); ok {
			vodMeta = MergeVODMetadata(vodMeta, cached)
		}
	}
	nowUnix := idx.now().Unix()

	idx.mu.Lock()
	e, ok := idx.entries[key]
	if !ok {
		e = &CacheIndexEntry{
			Key:       key,
			CreatedAt: nowUnix,
		}
		idx.entries[key] = e
	}
	if meta.URL != "" {
		e.URL = meta.URL
	}
	if meta.TotalSize > 0 {
		e.Size = meta.TotalSize
	}
	if meta.ContentType != "" {
		e.ContentType = meta.ContentType
	}
	if meta.ETag != "" {
		e.ETag = meta.ETag
	}
	if meta.LastModified != "" {
		e.LastModified = meta.LastModified
	}
	if meta.LastValidated > 0 {
		e.LastValidated = meta.LastValidated
	} else if e.LastValidated == 0 {
		e.LastValidated = nowUnix
	}
	if e.CreatedAt == 0 {
		e.CreatedAt = nowUnix
	}
	if e.OriginSource == "" {
		if originSource != "" {
			e.OriginSource = originSource
		} else {
			e.OriginSource = "live"
		}
	}
	if playbackCount > 0 {
		e.AccessCount += playbackCount
		if e.SpacedHits == 0 {
			e.SpacedHits = 1
			e.LastSpacedHitAt = nowUnix
		} else if nowUnix-e.LastSpacedHitAt >= spacedHitGapSecs {
			e.SpacedHits++
			e.LastSpacedHitAt = nowUnix
		}
		if (tier == IndexTierDisk || tier == IndexTierBoth) && strings.EqualFold(e.OriginSource, "prehydrate") {
			e.L1PostCommitHits += playbackCount
		}
		for _, vh := range viewerHashes {
			appendDistinctViewerLocked(e, vh)
		}
		if e.FirstServedAt == 0 {
			e.FirstServedAt = nowUnix
		}
		if e.LastServedAt < nowUnix {
			e.LastServedAt = nowUnix
		}
	}
	applyVODMetaToEntryLocked(e, vodMeta, HasRichMetadata(vodMeta))
	if playbackCount > 0 {
		if syncEntrySeriesProgressLocked(&idx.lifecycle, e, nowUnix) {
			idx.statsDirty = true
		}
	}
	e.LastAccessed = nowUnix
	e.Tier = mergeIndexTier(e.Tier, tier)
	if tier == IndexTierS3 || tier == IndexTierBoth {
		e.PendingRecompose = false
		e.ChunkSize = 0
		e.TotalParts = 0
		e.RecomposeAttempts = 0
		e.LastRecomposeAttempt = 0
	}
	idx.dirty = true
	idx.mu.Unlock()

	_ = idx.Flush()
	if tier == IndexTierS3 || tier == IndexTierBoth {
		idx.TriggerS3SizeCheck()
	}
}

// TriggerS3SizeCheck signals the background eviction loop to enforce S3_MAX_BYTES without extra S3 List calls.
func (idx *CacheIndex) TriggerS3SizeCheck() {
	if idx == nil || idx.sizeEvictTrigger == nil {
		return
	}
	select {
	case idx.sizeEvictTrigger <- struct{}{}:
	default:
	}
}

// RecordPendingRecompose records an asset whose chunks are 100% uploaded to S3 but not yet
// sealed into vod/<key>, persisting it so chunked Cache HITs and background retries survive failures/restarts.
func (idx *CacheIndex) RecordPendingRecompose(key string, meta FileMeta, chunkSize int64, totalParts int, recordAttempt bool) {
	if idx == nil || key == "" || chunkSize <= 0 || totalParts <= 0 {
		return
	}
	nowUnix := idx.now().Unix()

	idx.mu.Lock()
	e, ok := idx.entries[key]
	if !ok {
		e = &CacheIndexEntry{
			Key:       key,
			CreatedAt: nowUnix,
		}
		idx.entries[key] = e
	}
	if meta.URL != "" {
		e.URL = meta.URL
	}
	if meta.TotalSize > 0 {
		e.Size = meta.TotalSize
	}
	if meta.ContentType != "" {
		e.ContentType = meta.ContentType
	}
	if meta.ETag != "" {
		e.ETag = meta.ETag
	}
	if meta.LastModified != "" {
		e.LastModified = meta.LastModified
	}
	if meta.LastValidated > 0 {
		e.LastValidated = meta.LastValidated
	} else if e.LastValidated == 0 {
		e.LastValidated = nowUnix
	}
	if e.CreatedAt == 0 {
		e.CreatedAt = nowUnix
	}
	if e.LastAccessed == 0 {
		e.LastAccessed = nowUnix
	}
	// Do not promote Tier to "s3" until vod/<key> is actually sealed.
	e.PendingRecompose = true
	e.ChunkSize = chunkSize
	e.TotalParts = totalParts
	if recordAttempt {
		e.RecomposeAttempts++
		e.LastRecomposeAttempt = nowUnix
	}
	idx.dirty = true
	idx.mu.Unlock()

	_ = idx.Flush()
}

// ClearPendingRecompose removes a pending-recompose state (deleting the entry if it is not backed on disk/S3).
func (idx *CacheIndex) ClearPendingRecompose(key string) {
	if idx == nil || key == "" {
		return
	}
	idx.mu.Lock()
	e, ok := idx.entries[key]
	changed := false
	if ok && e.PendingRecompose {
		e.PendingRecompose = false
		e.ChunkSize = 0
		e.TotalParts = 0
		e.RecomposeAttempts = 0
		e.LastRecomposeAttempt = 0
		if e.Tier == "" {
			delete(idx.entries, key)
		}
		idx.dirty = true
		changed = true
	}
	idx.mu.Unlock()
	if changed {
		_ = idx.Flush()
	}
}

// IsPendingRecompose reports whether key has uploaded S3 chunks awaiting recomposition within retention.
func (idx *CacheIndex) IsPendingRecompose(key string) bool {
	if idx == nil || key == "" {
		return false
	}
	now := idx.now()
	idx.mu.Lock()
	defer idx.mu.Unlock()
	e, ok := idx.entries[key]
	if !ok || e == nil || !e.PendingRecompose {
		return false
	}
	if e.CreatedAt > 0 && now.Sub(time.Unix(e.CreatedAt, 0)) >= pendingRecomposeRetention {
		return false
	}
	return true
}

// TriggerPendingRecompose wakes the background pending-recompose worker (e.g. after S3 recovery).
func (idx *CacheIndex) TriggerPendingRecompose() {
	if idx == nil || idx.recomposeTrigger == nil {
		return
	}
	select {
	case idx.recomposeTrigger <- struct{}{}:
	default:
	}
}

// ApplyMetadata merges VOD metadata onto an existing CacheIndexEntry without modifying access timestamps.
func (idx *CacheIndex) ApplyMetadata(key string, meta VODMetadata, enriched bool) bool {
	if idx == nil || key == "" || !HasAnyMetadata(meta) {
		return false
	}
	idx.mu.Lock()
	e, ok := idx.entries[key]
	if !ok || e == nil {
		idx.mu.Unlock()
		return false
	}
	changed := applyVODMetaToEntryLocked(e, meta, enriched)
	if changed {
		idx.dirty = true
		if syncEntrySeriesProgressLocked(&idx.lifecycle, e, idx.now().Unix()) {
			idx.statsDirty = true
		}
	}
	idx.mu.Unlock()
	return changed
}

// ApplyMetadataByDispatcharrItems applies resolved Dispatcharr vod-metadata items
// onto matching entries in idx and flushes if any entry changed.
func (idx *CacheIndex) ApplyMetadataByDispatcharrItems(items map[string]VODMetadata) int {
	if idx == nil || len(items) == 0 {
		return 0
	}
	updated := 0
	idx.mu.Lock()
	for _, e := range idx.entries {
		if e == nil || e.URL == "" {
			continue
		}
		_, _, itemKey, ok := parseLookupVODItem(e.URL)
		if !ok {
			continue
		}
		if m, found := items[itemKey]; found {
			if applyVODMetaToEntryLocked(e, m, true) {
				idx.dirty = true
				updated++
				if syncEntrySeriesProgressLocked(&idx.lifecycle, e, idx.now().Unix()) {
					idx.statsDirty = true
				}
			}
		}
	}
	idx.mu.Unlock()
	if updated > 0 {
		_ = idx.Flush()
	}
	return updated
}

// MarkDemoted stamps DemotedAt on key when moved from L1 Disk to L2 S3.
func (idx *CacheIndex) MarkDemoted(key string) {
	if idx == nil || key == "" {
		return
	}
	nowUnix := idx.now().Unix()
	idx.mu.Lock()
	if e, ok := idx.entries[key]; ok && e != nil {
		e.DemotedAt = nowUnix
		idx.dirty = true
	}
	idx.mu.Unlock()
}

// RecordPlaybackCompletion updates MaxCompletionPct (clamped 0..100) for a tracked item.
func (idx *CacheIndex) RecordPlaybackCompletion(key string, completionPct float64) {
	if idx == nil || key == "" || completionPct <= 0 {
		return
	}
	if completionPct > 100 {
		completionPct = 100
	}
	idx.mu.Lock()
	if e, ok := idx.entries[key]; ok && e != nil {
		if completionPct > e.MaxCompletionPct {
			e.MaxCompletionPct = completionPct
			idx.dirty = true
		}
	}
	idx.mu.Unlock()
}

// PlaybackSessionRecordResult describes the outcome and reuse timing of a recorded session.
type PlaybackSessionRecordResult struct {
	Recorded             bool
	FirstPrehydrateWatch bool
	ReuseGapSecs         int64 // >= 0 when a prior reference timestamp existed before this hit; -1 otherwise
	OriginSource         string
	MediaType            string
	Size                 int64
	ResolvedTier         string
}

// RecordPlaybackSessionDetailed records a graduated playback session onto a tracked entry
// (creating an entry on Cache HIT when missing) and computes the reuse gap since the
// previous access/commit prior to updating timestamps.
func (idx *CacheIndex) RecordPlaybackSessionDetailed(key, targetURL string, size int64, tier, viewerHash string, vodMeta VODMetadata, isHit bool) PlaybackSessionRecordResult {
	var res PlaybackSessionRecordResult
	res.ReuseGapSecs = -1
	if idx == nil || key == "" {
		return res
	}
	if GlobalVODMetadataCache != nil {
		if cached, ok := GlobalVODMetadataCache.LookupByKeyOrURL(key, targetURL); ok {
			vodMeta = MergeVODMetadata(vodMeta, cached)
		}
	}
	nowUnix := idx.now().Unix()

	idx.mu.Lock()
	e, ok := idx.entries[key]
	existed := ok && e != nil
	if existed && isHit {
		var prevRefTS int64
		switch {
		case e.LastServedAt > 0:
			prevRefTS = e.LastServedAt
		case strings.EqualFold(e.OriginSource, "prehydrate") && e.CreatedAt > 0:
			prevRefTS = e.CreatedAt
		case e.LastAccessed > 0:
			prevRefTS = e.LastAccessed
		default:
			prevRefTS = e.CreatedAt
		}
		if prevRefTS > 0 && nowUnix >= prevRefTS {
			res.ReuseGapSecs = nowUnix - prevRefTS
		}
	}
	if !existed {
		if !isHit {
			idx.mu.Unlock()
			return res
		}
		t := tier
		if t == "" {
			t = IndexTierS3
		}
		e = &CacheIndexEntry{
			Key:          key,
			Tier:         t,
			OriginSource: "live",
			CreatedAt:    nowUnix,
		}
		idx.entries[key] = e
	} else if !e.PendingRecompose && tier != "" {
		e.Tier = mergeIndexTier(e.Tier, tier)
	} else if !e.PendingRecompose && e.Tier == "" {
		e.Tier = IndexTierS3
	}
	if targetURL != "" && e.URL == "" {
		e.URL = targetURL
	}
	if size > 0 && e.Size == 0 {
		e.Size = size
	}
	if e.OriginSource == "prehydrate" && e.AccessCount == 0 {
		res.FirstPrehydrateWatch = true
	}
	e.AccessCount++
	if e.LastSpacedHitAt == 0 || nowUnix-e.LastSpacedHitAt >= spacedHitGapSecs {
		e.SpacedHits++
		e.LastSpacedHitAt = nowUnix
	}
	appendDistinctViewerLocked(e, viewerHash)
	if e.FirstServedAt == 0 {
		e.FirstServedAt = nowUnix
	}
	if e.LastServedAt < nowUnix {
		e.LastServedAt = nowUnix
	}
	if e.LastAccessed < nowUnix {
		e.LastAccessed = nowUnix
	}
	applyVODMetaToEntryLocked(e, vodMeta, HasRichMetadata(vodMeta))
	if syncEntrySeriesProgressLocked(&idx.lifecycle, e, nowUnix) {
		idx.statsDirty = true
	}
	hitTier := strings.ToLower(strings.TrimSpace(tier))
	if hitTier == "" {
		switch e.Tier {
		case IndexTierDisk:
			hitTier = IndexTierDisk
		case IndexTierS3:
			hitTier = IndexTierS3
		}
	}
	if isHit && hitTier == IndexTierDisk {
		e.L1PostCommitHits++
	}
	res.Recorded = true
	res.OriginSource = e.OriginSource
	res.MediaType = e.MediaType
	res.Size = e.Size
	res.ResolvedTier = hitTier
	idx.dirty = true
	idx.mu.Unlock()
	return res
}

// RecordPlaybackSession records a graduated playback session onto a tracked entry
// (optionally creating an entry on Cache HIT when missing) and returns
// (recorded, firstPrehydrateWatch).
func (idx *CacheIndex) RecordPlaybackSession(key, targetURL string, size int64, tier, viewerHash string, vodMeta VODMetadata, createIfMissing bool) (recorded bool, firstPrehydrateWatch bool) {
	res := idx.RecordPlaybackSessionDetailed(key, targetURL, size, tier, viewerHash, vodMeta, createIfMissing)
	return res.Recorded, res.FirstPrehydrateWatch
}

// SnapshotEntries returns a thread-safe slice copy of all tracked entries.
func (idx *CacheIndex) SnapshotEntries() []CacheIndexEntry {
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	out := make([]CacheIndexEntry, 0, len(idx.entries))
	for _, e := range idx.entries {
		if e != nil {
			out = append(out, cloneIndexEntry(e))
		}
	}
	idx.mu.Unlock()
	return out
}

// MetadataBackfillReport summarizes one cache metadata hydration + Dispatcharr enrichment pass.
type MetadataBackfillReport struct {
	URLsHydrated        int    `json:"urls_hydrated"`
	MediaTypesInferred  int    `json:"media_types_inferred"`
	Enriched            int    `json:"enriched"`
	RemainingUnenriched int    `json:"remaining_unenriched"`
	DispatcharrURL      string `json:"dispatcharr_url,omitempty"`
}

func (idx *CacheIndex) hydrateMissingURLs(ctx context.Context, storage StorageBackend, limit int) int {
	if idx == nil || storage == nil || limit <= 0 {
		return 0
	}
	idx.mu.Lock()
	type targetKey struct {
		key  string
		tier string
	}
	var missing []targetKey
	for _, e := range idx.entries {
		if e == nil || e.PendingRecompose || e.URL != "" {
			continue
		}
		missing = append(missing, targetKey{key: e.Key, tier: e.Tier})
		if len(missing) >= limit {
			break
		}
	}
	idx.mu.Unlock()
	if len(missing) == 0 {
		return 0
	}

	recovered := make(map[string]FileMeta)
	for _, tk := range missing {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if tk.tier == IndexTierS3 && !IsS3Healthy() {
			continue
		}
		if tk.tier == IndexTierDisk && !IsNASHealthy() {
			continue
		}
		opCtx := ctx
		if opCtx == nil {
			opCtx = context.Background()
		}
		meta, exists, err := storage.Stat(opCtx, tk.key)
		if err != nil || !exists || meta == nil || meta.URL == "" {
			continue
		}
		recovered[tk.key] = *meta
	}
	if len(recovered) == 0 {
		return 0
	}

	hydrated := 0
	idx.mu.Lock()
	for key, meta := range recovered {
		e, ok := idx.entries[key]
		if !ok || e == nil || e.URL != "" {
			continue
		}
		e.URL = meta.URL
		if e.ContentType == "" && meta.ContentType != "" {
			e.ContentType = meta.ContentType
		}
		if e.ETag == "" && meta.ETag != "" {
			e.ETag = meta.ETag
		}
		if e.LastModified == "" && meta.LastModified != "" {
			e.LastModified = meta.LastModified
		}
		if e.MediaType == "" {
			if mt := inferFallbackMediaType(meta.URL); mt != "" {
				e.MediaType = mt
			}
		}
		idx.dirty = true
		hydrated++
	}
	idx.mu.Unlock()
	if hydrated > 0 {
		_ = idx.Flush()
	}
	return hydrated
}

// BackfillMetadata hydrates missing URLs from storage, infers fallback media types,
// and resolves Dispatcharr catalog metadata across up to 10 batches (500 items).
func (idx *CacheIndex) BackfillMetadata(ctx context.Context, storage StorageBackend, forceIncomplete bool) MetadataBackfillReport {
	var rep MetadataBackfillReport
	if idx == nil {
		return rep
	}
	if ctx != nil && ctx.Err() != nil {
		return rep
	}

	if storage != nil {
		rep.URLsHydrated = idx.hydrateMissingURLs(ctx, storage, 100)
	}

	// Infer fallback MediaType and ReleaseYear on legacy/existing entries when missing.
	inferredYears := 0
	idx.mu.Lock()
	for _, e := range idx.entries {
		if e == nil {
			continue
		}
		if e.URL != "" && e.MediaType == "" {
			if mt := inferFallbackMediaType(e.URL); mt != "" {
				e.MediaType = mt
				idx.dirty = true
				rep.MediaTypesInferred++
			}
		}
		if e.ReleaseYear == 0 {
			if y := inferYearFromMetadata(vodMetadataFromEntry(e)); y > 0 {
				e.ReleaseYear = y
				idx.dirty = true
				inferredYears++
			}
		}
	}
	idx.mu.Unlock()
	if rep.MediaTypesInferred > 0 || inferredYears > 0 {
		_ = idx.Flush()
	}

	if GlobalVODMetadataCache == nil {
		return rep
	}

	entries := idx.SnapshotEntries()
	if len(entries) == 0 {
		return rep
	}

	itemToKeys := make(map[string][]string)
	var itemOrder []string
	var sampleURLs []string
	const maxPerPassItems = vodMetadataBatchMaxItems * 10 // 500 items per pass
	for _, e := range entries {
		needsLookup := !e.MetadataEnriched || (forceIncomplete && e.ReleaseYear == 0 && e.DurationSecs == 0)
		if !needsLookup {
			continue
		}
		if e.URL == "" {
			rep.RemainingUnenriched++
			continue
		}
		_, _, itemKey, ok := parseLookupVODItem(e.URL)
		if !ok {
			if !e.MetadataEnriched {
				rep.RemainingUnenriched++
			}
			continue
		}
		if _, exists := itemToKeys[itemKey]; !exists {
			if len(itemOrder) >= maxPerPassItems {
				if !e.MetadataEnriched {
					rep.RemainingUnenriched++
				}
				continue
			}
			itemOrder = append(itemOrder, itemKey)
		}
		itemToKeys[itemKey] = append(itemToKeys[itemKey], e.Key)
		sampleURLs = append(sampleURLs, e.URL)
	}

	if len(itemOrder) == 0 {
		return rep
	}

	baseURL := GlobalVODMetadataCache.resolveBaseURL(sampleURLs)
	rep.DispatcharrURL = baseURL
	if baseURL == "" {
		rep.RemainingUnenriched += len(itemOrder)
		log.Printf("[VODMetadata] Backfill skipped: %d eligible cached entries found, but DISPATCHARR_URL is not configured/discovered yet", len(itemOrder))
		return rep
	}

	for start := 0; start < len(itemOrder); start += vodMetadataBatchMaxItems {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if GlobalVODMetadataCache.EndpointBackedOff() {
			break
		}
		end := start + vodMetadataBatchMaxItems
		if end > len(itemOrder) {
			end = len(itemOrder)
		}
		chunkMap := make(map[string][]string, end-start)
		for _, k := range itemOrder[start:end] {
			chunkMap[k] = itemToKeys[k]
		}
		rep.Enriched += GlobalVODMetadataCache.FetchAndApplyBatch(baseURL, chunkMap, idx)
		if end < len(itemOrder) {
			time.Sleep(50 * time.Millisecond)
		}
	}

	remaining := 0
	for _, e := range idx.SnapshotEntries() {
		if !e.MetadataEnriched {
			remaining++
		}
	}
	rep.RemainingUnenriched = remaining

	if rep.URLsHydrated > 0 || rep.MediaTypesInferred > 0 || rep.Enriched > 0 || len(itemOrder) > 0 {
		log.Printf("[VODMetadata] Backfill pass complete: hydrated_urls=%d inferred_types=%d enriched=%d remaining=%d via %s",
			rep.URLsHydrated, rep.MediaTypesInferred, rep.Enriched, rep.RemainingUnenriched, baseURL)
	}
	return rep
}

// BackfillMetadataBatch resolves Dispatcharr metadata for un-enriched resident entries
// without blocking playback or holding idx.mu.
func (idx *CacheIndex) BackfillMetadataBatch(ctx context.Context) int {
	return idx.BackfillMetadata(ctx, GlobalStorage, false).Enriched
}

// RecordAccess refreshes LastAccessed on real playback (preserving existing tier or defaulting to S3).
func (idx *CacheIndex) RecordAccess(key, targetURL string, size int64) {
	idx.RecordAccessForTier(key, targetURL, size, "")
}

// RecordAccessForTier refreshes LastAccessed on real playback for key and merges tier membership.
func (idx *CacheIndex) RecordAccessForTier(key, targetURL string, size int64, tier string) {
	if idx == nil || key == "" {
		return
	}
	nowUnix := idx.now().Unix()

	idx.mu.Lock()
	e, ok := idx.entries[key]
	if !ok {
		t := tier
		if t == "" {
			t = IndexTierS3
		}
		e = &CacheIndexEntry{
			Key:       key,
			Tier:      t,
			CreatedAt: nowUnix,
		}
		idx.entries[key] = e
	} else if !e.PendingRecompose && tier != "" {
		merged := mergeIndexTier(e.Tier, tier)
		if merged != e.Tier {
			e.Tier = merged
			idx.dirty = true
		}
	} else if !e.PendingRecompose && e.Tier == "" {
		e.Tier = IndexTierS3
		idx.dirty = true
	}
	if targetURL != "" && e.URL == "" {
		e.URL = targetURL
	}
	if size > 0 && e.Size == 0 {
		e.Size = size
	}
	if e.LastAccessed < nowUnix {
		e.LastAccessed = nowUnix
		idx.dirty = true
	}
	idx.mu.Unlock()
}

// RecordValidation updates metadata & LastValidated without modifying LastAccessed on existing entries.
func (idx *CacheIndex) RecordValidation(key string, meta FileMeta, tier string) {
	if idx == nil || key == "" {
		return
	}
	nowUnix := idx.now().Unix()

	idx.mu.Lock()
	e, ok := idx.entries[key]
	if !ok {
		lastAcc := nowUnix
		created := nowUnix
		if meta.LastValidated > 0 {
			lastAcc = meta.LastValidated
			created = meta.LastValidated
		}
		e = &CacheIndexEntry{
			Key:          key,
			Tier:         tier,
			CreatedAt:    created,
			LastAccessed: lastAcc,
		}
		idx.entries[key] = e
	} else if !e.PendingRecompose && tier != "" {
		e.Tier = mergeIndexTier(e.Tier, tier)
	}
	if meta.URL != "" {
		e.URL = meta.URL
	}
	if meta.TotalSize > 0 {
		e.Size = meta.TotalSize
	}
	if meta.ContentType != "" {
		e.ContentType = meta.ContentType
	}
	if meta.ETag != "" {
		e.ETag = meta.ETag
	}
	if meta.LastModified != "" {
		e.LastModified = meta.LastModified
	}
	if meta.LastValidated > 0 {
		e.LastValidated = meta.LastValidated
	} else if e.LastValidated == 0 {
		e.LastValidated = nowUnix
	}
	if e.LastAccessed == 0 {
		e.LastAccessed = nowUnix
	}
	idx.dirty = true
	idx.mu.Unlock()

	_ = idx.Flush()
}

// MarkAddedToTier merges tier membership onto key and flushes.
func (idx *CacheIndex) MarkAddedToTier(key, tier string) {
	if idx == nil || key == "" || tier == "" {
		return
	}
	nowUnix := idx.now().Unix()

	idx.mu.Lock()
	e, ok := idx.entries[key]
	if !ok {
		e = &CacheIndexEntry{
			Key:          key,
			Tier:         tier,
			CreatedAt:    nowUnix,
			LastAccessed: nowUnix,
		}
		idx.entries[key] = e
	} else {
		e.Tier = mergeIndexTier(e.Tier, tier)
	}
	idx.dirty = true
	idx.mu.Unlock()

	_ = idx.Flush()
}

// MarkRemovedFromTier updates or removes key's entry when a copy is deleted from tier.
func (idx *CacheIndex) MarkRemovedFromTier(key, tier string) {
	if idx == nil || key == "" || tier == "" {
		return
	}

	idx.mu.Lock()
	e, ok := idx.entries[key]
	changed := false
	if ok {
		switch tier {
		case IndexTierDisk:
			if e.Tier == IndexTierBoth {
				e.Tier = IndexTierS3
				changed = true
			} else if e.Tier == IndexTierDisk || e.Tier == "" {
				delete(idx.entries, key)
				changed = true
			}
		case IndexTierS3:
			if e.Tier == IndexTierBoth {
				e.Tier = IndexTierDisk
				changed = true
			} else if e.Tier == IndexTierS3 || e.Tier == "" {
				delete(idx.entries, key)
				changed = true
			}
		}
		if changed {
			idx.dirty = true
		}
	}
	idx.mu.Unlock()

	if changed {
		_ = idx.Flush()
	}
}

// RecordTransferBytes adds lifetime upstream downloaded and/or client served bytes
// to an already-tracked CacheIndexEntry without creating phantom entries.
func (idx *CacheIndex) RecordTransferBytes(key string, downloadedDelta, servedDelta int64) {
	idx.RecordTransferBytesForTier(key, "", downloadedDelta, servedDelta)
}

// RecordTransferBytesForTier adds lifetime upstream downloaded and/or client served bytes
// to an already-tracked CacheIndexEntry, attributing servedDelta to tier ("disk" or "s3",
// falling back to the entry's tracked tier when unspecified).
func (idx *CacheIndex) RecordTransferBytesForTier(key, tier string, downloadedDelta, servedDelta int64) {
	if idx == nil || key == "" || (downloadedDelta <= 0 && servedDelta <= 0) {
		return
	}

	var dlDelta, sdDelta, ssDelta int64
	idx.mu.Lock()
	if e, ok := idx.entries[key]; ok && e != nil {
		if downloadedDelta > 0 {
			e.BytesDownloaded += downloadedDelta
			dlDelta = downloadedDelta
		}
		if servedDelta > 0 {
			e.BytesServed += servedDelta
			effectiveTier := tier
			if effectiveTier != IndexTierDisk && effectiveTier != IndexTierS3 {
				if e.Tier == IndexTierS3 {
					effectiveTier = IndexTierS3
				} else {
					effectiveTier = IndexTierDisk
				}
			}
			switch effectiveTier {
			case IndexTierS3:
				e.BytesServedS3 += servedDelta
				ssDelta = servedDelta
			case IndexTierDisk:
				e.BytesServedDisk += servedDelta
				sdDelta = servedDelta
			}
		}
		idx.dirty = true
		if e.AccessCount > 0 && e.Size > 0 && float64(e.BytesServed)/float64(e.Size) >= 1.65 {
			if syncEntrySeriesProgressLocked(&idx.lifecycle, e, idx.now().Unix()) {
				idx.statsDirty = true
			}
		}
	}
	idx.mu.Unlock()
	if ca := getCacheAnalytics(); ca != nil && (dlDelta > 0 || sdDelta > 0 || ssDelta > 0) {
		ca.RecordTransferDelta(dlDelta, sdDelta, ssDelta)
	}
}

// RecordCacheHitServeBytes adds client served bytes for an existing tracked entry and attributes
// them to the serving storage tier ("disk" or "s3").
func (idx *CacheIndex) RecordCacheHitServeBytes(key, tier string, servedDelta int64) {
	if idx == nil || key == "" || servedDelta <= 0 {
		return
	}

	var sdDelta, ssDelta int64
	idx.mu.Lock()
	if e, ok := idx.entries[key]; ok && e != nil {
		e.BytesServed += servedDelta
		switch tier {
		case IndexTierDisk:
			e.BytesServedDisk += servedDelta
			sdDelta = servedDelta
		case IndexTierS3:
			e.BytesServedS3 += servedDelta
			ssDelta = servedDelta
		}
		idx.dirty = true
		if e.AccessCount > 0 && e.Size > 0 && float64(e.BytesServed)/float64(e.Size) >= 1.65 {
			if syncEntrySeriesProgressLocked(&idx.lifecycle, e, idx.now().Unix()) {
				idx.statsDirty = true
			}
		}
	}
	idx.mu.Unlock()
	if ca := getCacheAnalytics(); ca != nil && (sdDelta > 0 || ssDelta > 0) {
		ca.RecordTransferDelta(0, sdDelta, ssDelta)
	}
}

// TransferStats returns lifetime upstream downloaded bytes (with eager Size fallback for pre-existing
// cached entries that predate transfer tracking), total client served bytes, and served bytes
// split by tier (attributing any legacy unattributed remainder to the entry's current tier).
func (idx *CacheIndex) TransferStats() (downloaded, served, servedDisk, servedS3 int64) {
	if idx == nil {
		return 0, 0, 0, 0
	}

	idx.mu.Lock()
	for _, e := range idx.entries {
		if e == nil {
			continue
		}
		in := e.BytesDownloaded
		if in == 0 && e.Size > 0 {
			in = e.Size
		}
		disk := e.BytesServedDisk
		s3 := e.BytesServedS3
		if unattributed := e.BytesServed - (disk + s3); unattributed > 0 {
			if e.Tier == IndexTierS3 {
				s3 += unattributed
			} else {
				disk += unattributed
			}
		}
		downloaded += in
		served += e.BytesServed
		servedDisk += disk
		servedS3 += s3
	}
	idx.mu.Unlock()
	return downloaded, served, servedDisk, servedS3
}

// TransferTotals returns the lifetime sum of upstream downloaded and client served bytes across all tracked entries.
func (idx *CacheIndex) TransferTotals() (downloaded int64, served int64) {
	downloaded, served, _, _ = idx.TransferStats()
	return downloaded, served
}

// RecordDemotionDiskToS3 increments the persisted count and byte total of Disk -> S3 tier demotions.
func (idx *CacheIndex) RecordDemotionDiskToS3(count, bytes int64) {
	if idx == nil || (count <= 0 && bytes <= 0) {
		return
	}
	idx.mu.Lock()
	if count > 0 {
		idx.lifecycle.DemotedDiskToS3 += count
	}
	if bytes > 0 {
		idx.lifecycle.DemotedDiskToS3Bytes += bytes
	}
	idx.statsDirty = true
	idx.mu.Unlock()
}

// RecordCapacityEviction increments the persisted count and byte total of capacity/pressure cache evictions.
func (idx *CacheIndex) RecordCapacityEviction(count, bytes int64) {
	if idx == nil || (count <= 0 && bytes <= 0) {
		return
	}
	idx.mu.Lock()
	if count > 0 {
		idx.lifecycle.EvictedCapacity += count
	}
	if bytes > 0 {
		idx.lifecycle.EvictedCapacityBytes += bytes
	}
	idx.statsDirty = true
	idx.mu.Unlock()
}

// RecordTTLEviction increments the persisted count and byte total of idle-age TTL cache evictions.
func (idx *CacheIndex) RecordTTLEviction(count, bytes int64) {
	if idx == nil || (count <= 0 && bytes <= 0) {
		return
	}
	idx.mu.Lock()
	if count > 0 {
		idx.lifecycle.EvictedTTL += count
	}
	if bytes > 0 {
		idx.lifecycle.EvictedTTLBytes += bytes
	}
	idx.statsDirty = true
	idx.mu.Unlock()
}

// RecordGhostReentry increments the bounded post-eviction re-admission counter for key.
func (idx *CacheIndex) RecordGhostReentry(key string) {
	if idx == nil || key == "" {
		return
	}
	nowUnix := idx.now().Unix()
	idx.mu.Lock()
	if idx.lifecycle.GhostReentries == nil {
		idx.lifecycle.GhostReentries = make(map[string]*GhostReentryEntry)
	}
	gr, ok := idx.lifecycle.GhostReentries[key]
	if !ok || gr == nil {
		gr = &GhostReentryEntry{}
		idx.lifecycle.GhostReentries[key] = gr
	}
	if gr.Count < maxGhostReentriesPerKey {
		gr.Count++
	}
	gr.LastSeenAt = nowUnix
	pruneScoringContextLocked(&idx.lifecycle, nowUnix)
	idx.statsDirty = true
	idx.mu.Unlock()
}

// SnapshotScoringContext returns a thread-safe value copy of SeriesProgress and non-expired GhostReentries.
func (idx *CacheIndex) SnapshotScoringContext() *ScoringContext {
	if idx == nil {
		return nil
	}
	nowUnix := idx.now().Unix()
	cutoff := nowUnix - scoringContextRetentionSecs
	idx.mu.Lock()
	spCopy := make(map[string]SeriesProgressEntry, len(idx.lifecycle.SeriesProgress))
	for k, v := range idx.lifecycle.SeriesProgress {
		if v == nil || (cutoff > 0 && v.LastWatchAt > 0 && v.LastWatchAt < cutoff) {
			continue
		}
		spCopy[k] = *v
	}
	grCopy := make(map[string]int, len(idx.lifecycle.GhostReentries))
	for k, v := range idx.lifecycle.GhostReentries {
		if v == nil || v.Count <= 0 || (cutoff > 0 && v.LastSeenAt > 0 && v.LastSeenAt < cutoff) {
			continue
		}
		grCopy[k] = v.Count
	}
	idx.mu.Unlock()
	return &ScoringContext{
		SeriesProgress: spCopy,
		GhostReentries: grCopy,
	}
}

// LifecycleStats returns a snapshot of the persisted cache lifecycle transition and eviction counters.
func (idx *CacheIndex) LifecycleStats() CacheLifecycleStats {
	if idx == nil {
		return CacheLifecycleStats{}
	}
	idx.mu.Lock()
	stats := idx.lifecycle
	stats.SeriesProgress = cloneSeriesProgressMap(idx.lifecycle.SeriesProgress)
	stats.GhostReentries = cloneGhostReentriesMap(idx.lifecycle.GhostReentries)
	idx.mu.Unlock()
	return stats
}

// Get returns a copy of the CacheIndexEntry for key if present.
func (idx *CacheIndex) Get(key string) (*CacheIndexEntry, bool) {
	if idx == nil || key == "" {
		return nil, false
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	e, ok := idx.entries[key]
	if !ok || e == nil {
		return nil, false
	}
	cp := cloneIndexEntry(e)
	return &cp, true
}

// GetLastAccessed returns the recorded LastAccessed timestamp for key.
func (idx *CacheIndex) GetLastAccessed(key string) (time.Time, bool) {
	if idx == nil || key == "" {
		return time.Time{}, false
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	e, ok := idx.entries[key]
	if !ok || e == nil || e.LastAccessed <= 0 {
		return time.Time{}, false
	}
	return time.Unix(e.LastAccessed, 0), true
}

// GetTier returns the recorded tier membership for key ("disk", "s3", "both", or "").
func (idx *CacheIndex) GetTier(key string) string {
	if idx == nil || key == "" {
		return ""
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	e, ok := idx.entries[key]
	if !ok || e == nil {
		return ""
	}
	return e.Tier
}

// TouchIfPresent refreshes LastAccessed if key is already tracked in the index.
func (idx *S3AccessIndex) TouchIfPresent(key string) bool {
	if idx == nil || key == "" {
		return false
	}
	nowUnix := idx.now().Unix()

	idx.mu.Lock()
	e, ok := idx.entries[key]
	if ok && e.LastAccessed < nowUnix {
		e.LastAccessed = nowUnix
		idx.dirty = true
	}
	idx.mu.Unlock()
	return ok
}

// TouchChain refreshes LastAccessed for every upcoming episode URL already tracked in S3.
func (idx *S3AccessIndex) TouchChain(urls []string) int {
	if idx == nil || len(urls) == 0 {
		return 0
	}
	touched := 0
	for _, u := range urls {
		if u == "" {
			continue
		}
		k, ext := getCacheKeyAndExt(u)
		if idx.TouchIfPresent(k + ext) {
			touched++
		}
	}
	return touched
}

// Delete removes a key from the index when evicted outside the sweeper (e.g. revalidation).
func (idx *S3AccessIndex) Delete(key string) {
	if idx == nil || key == "" {
		return
	}
	idx.mu.Lock()
	_, ok := idx.entries[key]
	if ok {
		delete(idx.entries, key)
		idx.dirty = true
	}
	idx.mu.Unlock()

	if ok {
		_ = idx.Flush()
	}
}

// Stats returns the tracked object count and total bytes.
func (idx *S3AccessIndex) Stats() (int, int64) {
	if idx == nil {
		return 0, 0
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	var totalBytes int64
	for _, e := range idx.entries {
		totalBytes += e.Size
	}
	return len(idx.entries), totalBytes
}

// StatsByTier returns object counts and bytes broken down across disk, s3, and both tiers.
func (idx *CacheIndex) StatsByTier() (diskCount int, diskBytes int64, s3Count int, s3Bytes int64, bothCount int) {
	if idx == nil {
		return 0, 0, 0, 0, 0
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, e := range idx.entries {
		if e.PendingRecompose && e.Tier == "" {
			continue
		}
		switch e.Tier {
		case IndexTierDisk:
			diskCount++
			diskBytes += e.Size
		case IndexTierBoth:
			diskCount++
			diskBytes += e.Size
			s3Count++
			s3Bytes += e.Size
			bothCount++
		default:
			// "" (legacy s3_index entries) or IndexTierS3
			s3Count++
			s3Bytes += e.Size
		}
	}
	return diskCount, diskBytes, s3Count, s3Bytes, bothCount
}

// BothStats returns the count and total bytes of entries currently present on both L1 Disk and L2 S3.
func (idx *CacheIndex) BothStats() (bothCount int, bothBytes int64) {
	if idx == nil {
		return 0, 0
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	for _, e := range idx.entries {
		if e.Tier == IndexTierBoth {
			bothCount++
			bothBytes += e.Size
		}
	}
	return bothCount, bothBytes
}

// Reconcile synchronizes the unified index against local disk, S3, or tiered storage.
func (idx *CacheIndex) Reconcile(ctx context.Context, storage StorageBackend) error {
	return idx.ReconcileWithRegistry(ctx, storage, nil)
}

// ReconcileWithRegistry synchronizes the unified index against storage and, when registry is non-nil,
// reconciles committed local disk bytes into registry.TotalCacheSize if no concurrent mutation occurred.
func (idx *CacheIndex) ReconcileWithRegistry(ctx context.Context, storage StorageBackend, registry *CacheRegistry) error {
	if idx == nil || storage == nil {
		return nil
	}

	nowUnix := idx.now().Unix()
	type observedEntry struct {
		size      int64
		modTime   time.Time
		tier      string
		localMeta *FileMeta
	}
	live := make(map[string]*observedEntry)

	switch b := storage.(type) {
	case *TieredStorageBackend:
		if b.Local() != nil && !IsNASHealthy() {
			return ErrStorageCircuitOpen
		}
		if b.S3() != nil && !IsS3Healthy() {
			return ErrStorageCircuitOpen
		}
		var localObjs, s3Objs []StorageObjectInfo
		var err error
		if b.Local() != nil {
			var genBefore uint64
			if registry != nil {
				genBefore = registry.DiskMutationGen()
			}
			localObjs, err = b.Local().List(ctx)
			if err != nil {
				RecordNASFailure(err)
				return err
			}
			RecordNASSuccess()
			if registry != nil {
				var committedLocalBytes int64
				committedKeys := make(map[string]bool, len(localObjs))
				for _, obj := range localObjs {
					committedLocalBytes += obj.Size
					committedKeys[obj.Key] = true
				}
				registry.ReconcileCommittedDiskSizeIfUnchanged(genBefore, committedLocalBytes, committedKeys)
			}
		}
		if b.S3() != nil {
			s3Objs, err = b.S3().List(ctx)
			if err != nil {
				RecordS3Failure(err)
				return err
			}
			RecordS3Success()
		}
		for _, obj := range localObjs {
			var lm *FileMeta
			if m, _, ok, serr := b.Local().StatWithTier(ctx, obj.Key); serr == nil && ok {
				lm = m
			}
			live[obj.Key] = &observedEntry{
				size:      obj.Size,
				modTime:   obj.LastModified,
				tier:      IndexTierDisk,
				localMeta: lm,
			}
		}
		for _, obj := range s3Objs {
			if existing, ok := live[obj.Key]; ok {
				existing.tier = IndexTierBoth
				if existing.size <= 0 {
					existing.size = obj.Size
				}
			} else {
				live[obj.Key] = &observedEntry{
					size:    obj.Size,
					modTime: obj.LastModified,
					tier:    IndexTierS3,
				}
			}
		}

	case *LocalStorageBackend:
		if !IsNASHealthy() {
			return ErrStorageCircuitOpen
		}
		var genBefore uint64
		if registry != nil {
			genBefore = registry.DiskMutationGen()
		}
		objs, err := b.List(ctx)
		if err != nil {
			RecordNASFailure(err)
			return err
		}
		RecordNASSuccess()
		if registry != nil {
			var committedLocalBytes int64
			committedKeys := make(map[string]bool, len(objs))
			for _, obj := range objs {
				committedLocalBytes += obj.Size
				committedKeys[obj.Key] = true
			}
			registry.ReconcileCommittedDiskSizeIfUnchanged(genBefore, committedLocalBytes, committedKeys)
		}
		for _, obj := range objs {
			var lm *FileMeta
			if m, _, ok, serr := b.StatWithTier(ctx, obj.Key); serr == nil && ok {
				lm = m
			}
			live[obj.Key] = &observedEntry{
				size:      obj.Size,
				modTime:   obj.LastModified,
				tier:      IndexTierDisk,
				localMeta: lm,
			}
		}

	default:
		if !IsS3Healthy() {
			return ErrStorageCircuitOpen
		}
		objs, err := storage.List(ctx)
		if err != nil {
			RecordS3Failure(err)
			return err
		}
		RecordS3Success()
		for _, obj := range objs {
			live[obj.Key] = &observedEntry{
				size:    obj.Size,
				modTime: obj.LastModified,
				tier:    IndexTierS3,
			}
		}
	}

	idx.mu.Lock()
	added, removed, updated := 0, 0, 0
	for key, obs := range live {
		modUnix := nowUnix
		if !obs.modTime.IsZero() {
			modUnix = obs.modTime.Unix()
		}
		e, ok := idx.entries[key]
		if !ok {
			var fallbackMeta VODMetadata
			if obs.localMeta != nil && obs.localMeta.URL != "" {
				if GlobalVODMetadataCache != nil {
					if cached, found := GlobalVODMetadataCache.LookupByKeyOrURL(key, obs.localMeta.URL); found {
						fallbackMeta = cached
					}
				}
				if fallbackMeta.MediaType == "" {
					fallbackMeta.MediaType = inferFallbackMediaType(obs.localMeta.URL)
				}
			}
			entry := &CacheIndexEntry{
				Key:           key,
				Size:          obs.size,
				Tier:          obs.tier,
				OriginSource:  "live",
				CreatedAt:     modUnix,
				LastValidated: modUnix,
				LastAccessed:  modUnix,
			}
			if obs.localMeta != nil {
				if obs.localMeta.URL != "" {
					entry.URL = obs.localMeta.URL
				}
				if obs.localMeta.ContentType != "" {
					entry.ContentType = obs.localMeta.ContentType
				}
				if obs.localMeta.ETag != "" {
					entry.ETag = obs.localMeta.ETag
				}
				if obs.localMeta.LastModified != "" {
					entry.LastModified = obs.localMeta.LastModified
				}
				if obs.localMeta.LastValidated > 0 {
					entry.LastValidated = obs.localMeta.LastValidated
					entry.LastAccessed = obs.localMeta.LastValidated
				}
			}
			applyVODMetaToEntryLocked(entry, fallbackMeta, HasRichMetadata(fallbackMeta))
			idx.entries[key] = entry
			added++
		} else {
			if obs.size > 0 && e.Size != obs.size {
				e.Size = obs.size
				updated++
			}
			if obs.tier != "" && e.Tier != obs.tier {
				e.Tier = obs.tier
				updated++
			}
			if e.PendingRecompose && (obs.tier == IndexTierS3 || obs.tier == IndexTierBoth) {
				e.PendingRecompose = false
				e.ChunkSize = 0
				e.TotalParts = 0
				e.RecomposeAttempts = 0
				e.LastRecomposeAttempt = 0
				updated++
			}
			if obs.localMeta != nil {
				if e.URL == "" && obs.localMeta.URL != "" {
					e.URL = obs.localMeta.URL
					updated++
				}
				if e.ContentType == "" && obs.localMeta.ContentType != "" {
					e.ContentType = obs.localMeta.ContentType
					updated++
				}
				if e.ETag == "" && obs.localMeta.ETag != "" {
					e.ETag = obs.localMeta.ETag
					updated++
				}
				if e.LastModified == "" && obs.localMeta.LastModified != "" {
					e.LastModified = obs.localMeta.LastModified
					updated++
				}
			}
			if e.MediaType == "" && e.URL != "" {
				if mt := inferFallbackMediaType(e.URL); mt != "" {
					e.MediaType = mt
					updated++
				}
			}
		}
	}

	for key, e := range idx.entries {
		if _, ok := live[key]; !ok {
			if e != nil && e.PendingRecompose {
				continue
			}
			delete(idx.entries, key)
			removed++
		}
	}

	if added > 0 || removed > 0 || updated > 0 {
		idx.dirty = true
	}
	totalCount := len(idx.entries)
	idx.mu.Unlock()

	if added > 0 || removed > 0 || updated > 0 {
		_ = idx.Flush()
		log.Printf("[CacheIndex] Reconciled (%s): tracked=%d (added=%d, pruned=%d, updated=%d)",
			storage.Type(), totalCount, added, removed, updated)
	}
	return nil
}

// SweepExpired evicts objects whose LastAccessed exceeds maxIdleAge across whichever tier(s) hold them,
// skipping actively used keys.
func (idx *CacheIndex) SweepExpired(ctx context.Context, storage StorageBackend, registry *CacheRegistry, maxIdleAge time.Duration) (int, int64) {
	if idx == nil || storage == nil || maxIdleAge <= 0 {
		return 0, 0
	}

	if err := idx.ReconcileWithRegistry(ctx, storage, registry); err != nil {
		log.Printf("[IdleEvictor] Skipping sweep: reconcile failed: %v", err)
		return 0, 0
	}

	now := idx.now()

	idx.mu.Lock()
	var candidates []CacheIndexEntry
	var poolCands []EvictionCandidate
	for _, e := range idx.entries {
		if e.PendingRecompose {
			continue
		}
		poolCands = append(poolCands, NewEvictionCandidateFromIndex(*e, false))
		idle := now.Sub(time.Unix(e.LastAccessed, 0))
		if idle >= maxIdleAge {
			candidates = append(candidates, *e)
		}
	}
	idx.mu.Unlock()

	if len(candidates) == 0 {
		return 0, 0
	}

	EnrichCandidatesWithScoringContext(poolCands, idx.SnapshotScoringContext(), DefaultS3ScoringWeights().TrailingAheadWindowHours, now)
	shadowPcts := ComputeShadowPercentiles(EvictCtxS3Evict, poolCands, nil, now)

	// Evict oldest-accessed objects first for deterministic logs
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].LastAccessed == candidates[j].LastAccessed {
			return candidates[i].Key < candidates[j].Key
		}
		return candidates[i].LastAccessed < candidates[j].LastAccessed
	})

	evicted := 0
	var freedBytes int64

	for _, cand := range candidates {
		if ctx.Err() != nil {
			break
		}
		if registry != nil && registry.IsKeyInUse(cand.Key) {
			continue
		}

		// Re-check under idx.mu so a concurrent playback touch isn't overwritten by delete
		idx.mu.Lock()
		cur, stillTracked := idx.entries[cand.Key]
		stillExpired := stillTracked && idx.now().Sub(time.Unix(cur.LastAccessed, 0)) >= maxIdleAge
		curTier := ""
		if cur != nil {
			curTier = cur.Tier
		}
		idx.mu.Unlock()
		if !stillExpired {
			continue
		}

		var localRemoved bool
		var delErr error
		switch b := storage.(type) {
		case *TieredStorageBackend:
			localRemoved, delErr = b.DeleteLocalIfPresent(ctx, cand.Key)
			if localRemoved && registry != nil && cand.Size > 0 {
				registry.UpdateSize(-cand.Size)
			}
			if delErr == nil {
				delErr = b.DeleteS3(ctx, cand.Key)
			}
		case *LocalStorageBackend:
			localRemoved, delErr = b.DeleteIfPresent(ctx, cand.Key)
			if localRemoved && registry != nil && cand.Size > 0 {
				registry.UpdateSize(-cand.Size)
			}
		default:
			delErr = storage.Delete(ctx, cand.Key)
			if delErr == nil && registry != nil && cand.Size > 0 && (curTier == IndexTierDisk || curTier == IndexTierBoth || storage.Type() == "disk") {
				registry.UpdateSize(-cand.Size)
			}
		}
		if delErr != nil {
			log.Printf("[IdleEvictor] Failed to delete %s (%s): %v", cand.Key, curTier, delErr)
			continue
		}

		idx.mu.Lock()
		var evictedEntry CacheIndexEntry
		hasEvictedEntry := false
		if cur, stillExists := idx.entries[cand.Key]; stillExists && cur != nil {
			evictedEntry = cloneIndexEntry(cur)
			hasEvictedEntry = true
		} else {
			evictedEntry = cand
			hasEvictedEntry = true
		}
		delete(idx.entries, cand.Key)
		idx.dirty = true
		idx.lifecycle.EvictedTTL++
		if cand.Size > 0 {
			idx.lifecycle.EvictedTTLBytes += cand.Size
		}
		idx.statsDirty = true
		idx.mu.Unlock()

		if hasEvictedEntry {
			if ca := getCacheAnalytics(); ca != nil {
				ca.RecordEviction(evictedEntry, "idle_ttl", shadowPcts[cand.Key])
			}
		}

		idle := idx.now().Sub(time.Unix(cand.LastAccessed, 0)).Round(time.Second)
		evicted++
		freedBytes += cand.Size
		log.Printf("[IdleEvictor] Evicted idle object: %s (Tier: %s, Size: %.2f MB, Idle: %s)",
			cand.Key, curTier, float64(cand.Size)/(1024*1024), idle)
	}

	if evicted > 0 {
		_ = idx.Flush()
		log.Printf("[IdleEvictor] Sweep complete. Evicted %d objects, freed %.2f MB",
			evicted, float64(freedBytes)/(1024*1024))
	}

	return evicted, freedBytes
}

// SweepS3OverCapacity evicts least-recently-used S3 objects whenever total S3 usage exceeds maxBytes,
// preserving warm L1 disk files in hybrid mode and skipping in-use or pending-recompose keys.
func (idx *CacheIndex) SweepS3OverCapacity(ctx context.Context, storage StorageBackend, registry *CacheRegistry, maxBytes int64, skipReconcile bool) (int, int64) {
	if idx == nil || storage == nil || maxBytes <= 0 || !IsS3Healthy() {
		return 0, 0
	}
	s3b := extractS3Backend(storage)
	if s3b == nil {
		return 0, 0
	}

	if !skipReconcile {
		if err := idx.ReconcileWithRegistry(ctx, storage, registry); err != nil {
			log.Printf("[S3SizeEvictor] Skipping sweep: reconcile failed: %v", err)
			return 0, 0
		}
	}

	idx.mu.Lock()
	var totalS3Bytes int64
	var candidates []CacheIndexEntry
	storageType := storage.Type()
	for _, e := range idx.entries {
		if e == nil || e.PendingRecompose {
			continue
		}
		isS3 := e.Tier == IndexTierS3 || e.Tier == IndexTierBoth || (e.Tier == "" && storageType == "s3")
		if !isS3 {
			continue
		}
		totalS3Bytes += e.Size
		candidates = append(candidates, *e)
	}
	idx.mu.Unlock()

	if totalS3Bytes <= maxBytes || len(candidates) == 0 {
		return 0, 0
	}

	nowUTC := idx.now()
	policy := activeEvictionPolicy(GlobalConfig)
	evCands := make([]EvictionCandidate, 0, len(candidates))
	candByKey := make(map[string]CacheIndexEntry, len(candidates))
	for _, c := range candidates {
		candByKey[c.Key] = c
		evCands = append(evCands, NewEvictionCandidateFromIndex(c, false))
	}
	EnrichCandidatesWithScoringContext(evCands, idx.SnapshotScoringContext(), DefaultS3ScoringWeights().TrailingAheadWindowHours, nowUTC)
	ranked := RankCandidates(EvictCtxS3Evict, evCands, policy, nil, nowUTC)
	if len(ranked) == len(candidates) {
		reordered := make([]CacheIndexEntry, 0, len(ranked))
		for _, sc := range ranked {
			if orig, ok := candByKey[sc.Key]; ok {
				reordered = append(reordered, orig)
			}
		}
		if len(reordered) == len(candidates) {
			candidates = reordered
		}
	}
	shadowPcts := ComputeShadowPercentiles(EvictCtxS3Evict, evCands, nil, nowUTC)

	evicted := 0
	var freedBytes int64

	for _, cand := range candidates {
		if totalS3Bytes <= maxBytes || ctx.Err() != nil || !IsS3Healthy() {
			break
		}
		if registry != nil && registry.IsKeyInUse(cand.Key) {
			continue
		}

		idx.mu.Lock()
		cur, stillTracked := idx.entries[cand.Key]
		stillEligible := stillTracked && cur != nil && !cur.PendingRecompose &&
			(cur.Tier == IndexTierS3 || cur.Tier == IndexTierBoth || (cur.Tier == "" && storageType == "s3")) &&
			cur.LastAccessed == cand.LastAccessed
		curTier := ""
		if cur != nil {
			curTier = cur.Tier
		}
		idx.mu.Unlock()
		if !stillEligible {
			continue
		}

		if err := s3b.Delete(ctx, cand.Key); err != nil {
			RecordS3Failure(err)
			log.Printf("[S3SizeEvictor] Failed to delete %s (%s) from S3: %v", cand.Key, curTier, err)
			if !IsS3Healthy() {
				break
			}
			continue
		}
		RecordS3Success()

		idx.mu.Lock()
		var evictedEntry CacheIndexEntry
		hasFullEvict := false
		if cur, stillExists := idx.entries[cand.Key]; stillExists && cur != nil {
			if cur.Tier == IndexTierBoth {
				cur.Tier = IndexTierDisk
				cur.PendingRecompose = false
			} else {
				evictedEntry = cloneIndexEntry(cur)
				hasFullEvict = true
				delete(idx.entries, cand.Key)
				idx.lifecycle.EvictedCapacity++
				if cand.Size > 0 {
					idx.lifecycle.EvictedCapacityBytes += cand.Size
				}
				idx.statsDirty = true
			}
			idx.dirty = true
		}
		idx.mu.Unlock()

		if hasFullEvict {
			if ca := getCacheAnalytics(); ca != nil {
				ca.RecordEviction(evictedEntry, "s3_capacity", shadowPcts[cand.Key])
			}
		}

		totalS3Bytes -= cand.Size
		evicted++
		freedBytes += cand.Size
		log.Printf("[S3SizeEvictor] Evicted S3 object (%s): %s (TierWas: %s, Size: %.2f MB, RemainingS3: %.2f GB / Limit: %.2f GB)",
			policy, cand.Key, curTier, float64(cand.Size)/(1024*1024),
			float64(totalS3Bytes)/(1024*1024*1024), float64(maxBytes)/(1024*1024*1024))
	}

	if evicted > 0 {
		_ = idx.Flush()
		log.Printf("[S3SizeEvictor] Sweep complete. Evicted %d S3 objects, freed %.2f MB (RemainingS3: %.2f GB / Limit: %.2f GB)",
			evicted, float64(freedBytes)/(1024*1024),
			float64(totalS3Bytes)/(1024*1024*1024), float64(maxBytes)/(1024*1024*1024))
	}

	return evicted, freedBytes
}

// ProcessPendingRecomposes retries sealing any PendingRecompose entries whose chunks remain in S3.
// If bypassBackoff is true (e.g. on S3 recovery or startup), eligible entries are retried immediately.
func (idx *CacheIndex) ProcessPendingRecomposes(ctx context.Context, storage StorageBackend, registry *CacheRegistry, bypassBackoff bool) int {
	if idx == nil || storage == nil || !IsS3Healthy() {
		return 0
	}
	s3b := extractS3Backend(storage)
	if s3b == nil {
		return 0
	}

	now := idx.now()
	idx.mu.Lock()
	var due []CacheIndexEntry
	for _, e := range idx.entries {
		if e == nil || !e.PendingRecompose || e.TotalParts <= 0 || e.ChunkSize <= 0 {
			continue
		}
		if idx.recomposeInFlight != nil && idx.recomposeInFlight[e.Key] {
			continue
		}
		if !bypassBackoff && e.LastRecomposeAttempt > 0 {
			shift := e.RecomposeAttempts - 1
			if shift < 0 {
				shift = 0
			}
			if shift > 4 {
				shift = 4
			}
			backoff := time.Minute << shift // 1m, 2m, 4m, 8m, 16m
			if backoff > 15*time.Minute {
				backoff = 15 * time.Minute
			}
			if now.Sub(time.Unix(e.LastRecomposeAttempt, 0)) < backoff {
				continue
			}
		}
		due = append(due, *e)
	}
	idx.mu.Unlock()

	if len(due) == 0 {
		return 0
	}

	sealed := 0
	for _, entry := range due {
		if ctx.Err() != nil || !IsS3Healthy() {
			break
		}
		if registry != nil {
			registry.Lock.RLock()
			fs, exists := registry.Files[entry.Key]
			registry.Lock.RUnlock()
			if exists && fs != nil {
				fs.Lock.Lock()
				committing := fs.IsCommitting
				writerActive := fs.WriterActive
				fs.Lock.Unlock()
				if committing || writerActive {
					continue
				}
			}
		}

		idx.mu.Lock()
		if idx.recomposeInFlight == nil {
			idx.recomposeInFlight = make(map[string]bool)
		}
		if idx.recomposeInFlight[entry.Key] {
			idx.mu.Unlock()
			continue
		}
		idx.recomposeInFlight[entry.Key] = true
		idx.mu.Unlock()

		meta := FileMeta{
			URL:           entry.URL,
			TotalSize:     entry.Size,
			ContentType:   entry.ContentType,
			ETag:          entry.ETag,
			LastModified:  entry.LastModified,
			LastValidated: entry.LastValidated,
			Completed:     true,
		}
		if meta.LastValidated == 0 {
			meta.LastValidated = idx.now().Unix()
		}

		// 1. Check if vod/<key> was already sealed by a previous attempt that timed out late.
		if existsMono, err := s3b.HasMonolithic(ctx, entry.Key); err == nil && existsMono {
			idx.RecordCommitForTier(entry.Key, meta, IndexTierS3)
			delCtx, delCancel := context.WithTimeout(ctx, 30*time.Second)
			_ = s3b.DeleteChunks(delCtx, entry.Key)
			delCancel()
			sealed++
			log.Printf("[PendingRecompose] Monolithic vod/%s already existed; cleared pending state and cleaned up staging chunks", entry.Key)
			idx.mu.Lock()
			delete(idx.recomposeInFlight, entry.Key)
			idx.mu.Unlock()
			continue
		}

		// 2. Retry server-side Recompose from existing S3 chunks.
		log.Printf("[PendingRecompose] Retrying S3 recomposition for %s (%d parts, attempt #%d)...", entry.Key, entry.TotalParts, entry.RecomposeAttempts+1)
		recompErr := s3b.Recompose(ctx, entry.Key, entry.TotalParts, meta)

		idx.mu.Lock()
		delete(idx.recomposeInFlight, entry.Key)
		idx.mu.Unlock()

		if recompErr == nil {
			idx.RecordCommitForTier(entry.Key, meta, IndexTierS3)
			sealed++
			log.Printf("[PendingRecompose] Successfully sealed vod/%s on retry", entry.Key)
			if GlobalLogBroker != nil {
				go GlobalLogBroker.BroadcastStateUpdate()
			}
			continue
		}

		if isS3NotFoundError(recompErr) {
			log.Printf("[PendingRecompose] Permanent missing chunk for %s (%v); clearing pending entry and cleaning up remaining chunks", entry.Key, recompErr)
			idx.ClearPendingRecompose(entry.Key)
			delCtx, delCancel := context.WithTimeout(ctx, 30*time.Second)
			_ = s3b.DeleteChunks(delCtx, entry.Key)
			delCancel()
			continue
		}

		log.Printf("[PendingRecompose] Retry failed for %s: %v (will retry with backoff)", entry.Key, recompErr)
		idx.RecordPendingRecompose(entry.Key, meta, entry.ChunkSize, entry.TotalParts, true)
	}
	return sealed
}

// StartBackgroundLoops starts periodic flushing, idle-age S3 sweeping, and pending-recompose retries.
func (idx *S3AccessIndex) StartBackgroundLoops(storage StorageBackend, registry *CacheRegistry) {
	if idx == nil || storage == nil {
		return
	}

	// Capture config reference and parameters on the caller goroutine so background
	// loops never race on GlobalConfig pointer reassignment in tests.
	cfg := GlobalConfig
	maxIdle := 720 * time.Hour
	interval := 6 * time.Hour
	if cfg != nil {
		maxIdle = cfg.GetCacheMaxIdleAge()
		interval = cfg.GetCacheEvictInterval()
	}

	loopCtx, loopCancel := context.WithCancel(context.Background())
	idx.mu.Lock()
	idx.loopCancel = loopCancel
	idx.mu.Unlock()

	sweepStale := func(ctx context.Context) {
		if cleaner, ok := storage.(ChunkCleanupBackend); ok {
			if deleted, err := cleaner.SweepStaleChunks(ctx, 24*time.Hour); err != nil {
				if loopCtx.Err() == nil {
					log.Printf("[S3Index] Stale chunk sweep failed: %v", err)
				}
			} else if deleted > 0 {
				log.Printf("[S3Index] Swept %d stale S3 staging item(s) (>24h old)", deleted)
			}
		}
	}

	// Initial startup reconcile + sweep
	idx.wg.Add(1)
	go func() {
		defer idx.wg.Done()
		ctx, cancel := context.WithTimeout(loopCtx, 2*time.Minute)
		defer cancel()

		reconciled := false
		if maxIdle > 0 {
			idx.SweepExpired(ctx, storage, registry, maxIdle)
			reconciled = true
		} else if err := idx.ReconcileWithRegistry(ctx, storage, registry); err != nil && loopCtx.Err() == nil {
			log.Printf("[S3Index] Initial reconcile failed: %v", err)
		} else {
			reconciled = true
		}
		if cfg != nil {
			if s3MaxBytes := cfg.GetS3MaxBytes(); s3MaxBytes > 0 {
				idx.SweepS3OverCapacity(ctx, storage, registry, s3MaxBytes, reconciled)
			}
		}
		sweepStale(ctx)
		idx.TriggerPendingRecompose()
		idx.BackfillMetadata(ctx, storage, false)
	}()

	// Periodic & recovery-triggered pending-recompose retry worker
	if extractS3Backend(storage) != nil {
		idx.wg.Add(1)
		go func() {
			defer idx.wg.Done()
			retryTicker := time.NewTicker(60 * time.Second)
			defer retryTicker.Stop()
			for {
				select {
				case <-idx.stopCh:
					return
				case <-idx.recomposeTrigger:
					recompTimeout := 30 * time.Minute
					if cfg != nil && cfg.GetS3Config().RecomposeTimeout > 0 {
						recompTimeout = cfg.GetS3Config().RecomposeTimeout
					}
					ctx, cancel := context.WithTimeout(loopCtx, recompTimeout)
					idx.ProcessPendingRecomposes(ctx, storage, registry, true)
					cancel()
				case <-retryTicker.C:
					recompTimeout := 30 * time.Minute
					if cfg != nil && cfg.GetS3Config().RecomposeTimeout > 0 {
						recompTimeout = cfg.GetS3Config().RecomposeTimeout
					}
					ctx, cancel := context.WithTimeout(loopCtx, recompTimeout)
					idx.ProcessPendingRecomposes(ctx, storage, registry, false)
					cancel()
				}
			}
		}()
	}

	// Periodic metadata flush for playback touches and background Dispatcharr metadata backfill
	idx.wg.Add(1)
	go func() {
		defer idx.wg.Done()
		flushTicker := time.NewTicker(60 * time.Second)
		backfillTicker := time.NewTicker(5 * time.Minute)
		defer flushTicker.Stop()
		defer backfillTicker.Stop()
		for {
			select {
			case <-idx.stopCh:
				_ = idx.Flush()
				return
			case <-flushTicker.C:
				_ = idx.Flush()
			case <-backfillTicker.C:
				ctx, cancel := context.WithTimeout(loopCtx, 45*time.Second)
				idx.BackfillMetadata(ctx, storage, false)
				cancel()
			}
		}
	}()

	// Periodic idle-age sweep + S3_MAX_BYTES LRU capacity enforcement
	idx.wg.Add(1)
	go func() {
		defer idx.wg.Done()
		evictTicker := time.NewTicker(interval)
		defer evictTicker.Stop()
		for {
			select {
			case <-idx.stopCh:
				return
			case <-idx.sizeEvictTrigger:
				var curS3MaxBytes int64
				if cfg != nil {
					curS3MaxBytes = cfg.GetS3MaxBytes()
				}
				if curS3MaxBytes > 0 {
					_, _, _, s3Bytes, _ := idx.StatsByTier()
					if s3Bytes > curS3MaxBytes {
						ctx, cancel := context.WithTimeout(loopCtx, 5*time.Minute)
						idx.SweepS3OverCapacity(ctx, storage, registry, curS3MaxBytes, true)
						cancel()
					}
				}
			case <-evictTicker.C:
				curMaxIdle := 720 * time.Hour
				var curS3MaxBytes int64
				if cfg != nil {
					curMaxIdle = cfg.GetCacheMaxIdleAge()
					curS3MaxBytes = cfg.GetS3MaxBytes()
				}
				ctx, cancel := context.WithTimeout(loopCtx, 5*time.Minute)
				if curMaxIdle > 0 {
					idx.SweepExpired(ctx, storage, registry, curMaxIdle)
				}
				if curS3MaxBytes > 0 {
					idx.SweepS3OverCapacity(ctx, storage, registry, curS3MaxBytes, curMaxIdle > 0)
				}
				sweepStale(ctx)
				cancel()
			}
		}
	}()
}

// Stop terminates background loops and flushes pending index updates.
func (idx *S3AccessIndex) Stop() {
	if idx == nil {
		return
	}
	idx.stopOnce.Do(func() {
		idx.mu.Lock()
		cancel := idx.loopCancel
		idx.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		close(idx.stopCh)
	})
	idx.wg.Wait()
}
