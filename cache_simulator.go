package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const cacheSimulatorSchemaVersion = 2

// SimulateRequest configures chronological trace replay over rotated JSONL events.
type SimulateRequest struct {
	Policy          string          `json:"policy"`                         // "scored" (default) or "lru"
	Tier            string          `json:"tier"`                           // "all" (default), "disk", "s3", or "hybrid"
	CapacityBytes   int64           `json:"capacity_bytes"`                 // Optional L1/pool capacity cap override
	S3CapacityBytes int64           `json:"s3_capacity_bytes,omitempty"`    // Optional L2 S3 capacity cap override (hybrid)
	MaxIdleHours    float64         `json:"max_idle_hours"`                 // Optional idle TTL override
	Weights         *ScoringWeights `json:"weights,omitempty"`
}

// SimulatedPolicyOutcome summarizes one policy run across the chronological event trace.
type SimulatedPolicyOutcome struct {
	Policy           string  `json:"policy"`
	CapacityBytes    int64   `json:"capacity_bytes"`
	S3CapacityBytes  int64   `json:"s3_capacity_bytes,omitempty"`
	TotalAccesses    int64   `json:"total_accesses"`
	CacheHits        int64   `json:"cache_hits"`
	L1CacheHits      int64   `json:"l1_cache_hits,omitempty"`
	S3CacheHits      int64   `json:"s3_cache_hits,omitempty"`
	ColdStartHits    int64   `json:"cold_start_hits,omitempty"`
	CacheMisses      int64   `json:"cache_misses"`
	Remisses         int64   `json:"remisses"`
	HitRatePct       float64 `json:"hit_rate_pct"`
	BytesDownloaded  int64   `json:"bytes_downloaded"`
	BytesServedCache int64   `json:"bytes_served_cache"`
	L1BytesServed    int64   `json:"l1_bytes_served,omitempty"`
	S3BytesServed    int64   `json:"s3_bytes_served,omitempty"`
	BytesServedTotal int64   `json:"bytes_served_total"`
	ByteHitRatioPct  float64 `json:"byte_hit_ratio_pct"`
	Evictions        int64   `json:"evictions"`
	L1Demotions      int64   `json:"l1_demotions,omitempty"`
	BytesEvicted     int64   `json:"bytes_evicted"`
	FinalResident    int     `json:"final_resident_items"`
	FinalUsedBytes   int64   `json:"final_used_bytes"`
}

// SimulateDelta reports Simulated minus BaselineLRU improvements (positive = better except negative remisses/evictions).
type SimulateDelta struct {
	HitRatePctDelta       float64 `json:"hit_rate_pct_delta"`
	ByteHitRatioPctDelta  float64 `json:"byte_hit_ratio_pct_delta"`
	OriginBytesSavedDelta int64   `json:"origin_bytes_saved_delta"`
	EvictionsDelta        int64   `json:"evictions_delta"`
	RemissesDelta         int64   `json:"remisses_delta"`
}

// SimulateResponse compares Baseline LRU against a candidate policy on the recorded event trace.
type SimulateResponse struct {
	SchemaVersion     int                    `json:"schema_version"`
	GeneratedAt       string                 `json:"generated_at"`
	EventLogPath      string                 `json:"event_log_path"`
	EventsScanned     int64                  `json:"events_scanned"`
	TraceSpanHours    float64                `json:"trace_span_hours"`
	LowDataWarning    string                 `json:"low_data_warning,omitempty"`
	Tier                string                 `json:"tier"`
	EffectiveCapacity   int64                  `json:"effective_capacity_bytes"`
	EffectiveS3Capacity int64                  `json:"effective_s3_capacity_bytes,omitempty"`
	MaxIdleHours        float64                `json:"max_idle_hours"`
	WeightsUsed       ScoringWeights         `json:"weights_used"`
	BaselineLRU       SimulatedPolicyOutcome `json:"baseline_lru"`
	Simulated         SimulatedPolicyOutcome `json:"simulated"`
	Delta             SimulateDelta          `json:"delta"`
}

func readCacheEventFile(path string, out *[]CacheEvent) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				var ev CacheEvent
				if jsonErr := json.Unmarshal([]byte(trimmed), &ev); jsonErr == nil && ev.Key != "" {
					*out = append(*out, ev)
				}
			}
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
	}
	return nil
}

func normalizeSimulatorTier(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "disk":
		return "disk"
	case "s3":
		return "s3"
	case "hybrid":
		return "hybrid"
	default:
		return "all"
	}
}

func inferHybridS3Capacity(requestedS3Cap int64) int64 {
	return inferHybridS3CapacityFor(GlobalConfig, requestedS3Cap)
}

func inferHybridS3CapacityFor(cfg *Config, requestedS3Cap int64) int64 {
	if requestedS3Cap > 0 {
		return requestedS3Cap
	}
	if cfg != nil {
		if capB := cfg.GetS3MaxBytes(); capB > 0 {
			return capB
		}
	}
	return 1024 * 1024 * 1024 * 1024 // 1 TiB fallback for hybrid trace simulation
}

func inferSimulationCapacity(events []CacheEvent, tier string, requestedCap int64) int64 {
	return inferSimulationCapacityFor(GlobalConfig, events, tier, requestedCap)
}

func inferSimulationCapacityFor(cfg *Config, events []CacheEvent, tier string, requestedCap int64) int64 {
	if requestedCap > 0 {
		return requestedCap
	}
	if cfg != nil {
		switch tier {
		case "disk", "hybrid":
			if capB := cfg.GetCacheMaxBytes(); capB > 0 {
				return capB
			}
		case "s3":
			if capB := cfg.GetS3MaxBytes(); capB > 0 {
				return capB
			}
		default:
			sumCap := cfg.GetCacheMaxBytes() + cfg.GetS3MaxBytes()
			if sumCap > 0 {
				return sumCap
			}
		}
	}
	if tier == "hybrid" {
		return 30 * 1024 * 1024 * 1024 // 30 GiB L1 fallback for hybrid trace simulation
	}

	// Fallback when unconfigured: infer 75% of observed peak resident bytes across the trace
	// so policy comparisons exercise realistic capacity eviction decisions.
	resident := make(map[string]int64)
	var curBytes, peakBytes int64
	for _, ev := range events {
		switch ev.Type {
		case "commit":
			if ev.Size > 0 {
				if prev, ok := resident[ev.Key]; !ok {
					resident[ev.Key] = ev.Size
					curBytes += ev.Size
				} else if ev.Size > prev {
					curBytes += ev.Size - prev
					resident[ev.Key] = ev.Size
				}
			}
		case "evict":
			if sz, ok := resident[ev.Key]; ok {
				curBytes -= sz
				delete(resident, ev.Key)
			}
		}
		if curBytes > peakBytes {
			peakBytes = curBytes
		}
	}
	if peakBytes > 0 {
		capB := int64(float64(peakBytes) * 0.75)
		if capB <= 0 {
			capB = peakBytes
		}
		return capB
	}
	return 0
}

type staticCatalogMeta struct {
	Size           int64
	Origin         string
	MediaType      string
	Title          string
	Year           int
	AirDate        string
	CatalogAddedAt int64
	SeriesID       string
	SeasonNumber   int
	EpisodeNumber  int
	Quality        string
	DurationSecs   int
}

// buildStaticMetadataMap aggregates static catalog metadata across all events for a key.
// Async Dispatcharr enrichment often arrives seconds after commit and only appears on subsequent
// playback_end or demote events; hydrating static fields prevents blind scoring without leaking
// causal behavioral counters (AccessCount, BytesServed, MaxCompletionPct, SpacedHits).
func buildStaticMetadataMap(events []CacheEvent) map[string]staticCatalogMeta {
	out := make(map[string]staticCatalogMeta)
	for _, ev := range events {
		if ev.Key == "" {
			continue
		}
		m := out[ev.Key]
		if ev.Size > m.Size {
			m.Size = ev.Size
		}
		if m.Origin == "" && ev.Origin != "" {
			m.Origin = ev.Origin
		}
		if ev.MediaType != "" && !strings.EqualFold(ev.MediaType, "unknown") {
			m.MediaType = ev.MediaType
		}
		if ev.Title != "" {
			m.Title = ev.Title
		}
		if ev.Year > 0 {
			m.Year = ev.Year
		}
		if ev.AirDate != "" {
			m.AirDate = ev.AirDate
		}
		if ev.CatalogAddedAt > 0 {
			m.CatalogAddedAt = ev.CatalogAddedAt
		}
		if ev.SeriesID != "" {
			m.SeriesID = ev.SeriesID
		}
		if ev.SeasonNumber > 0 {
			m.SeasonNumber = ev.SeasonNumber
		}
		if ev.EpisodeNumber > 0 {
			m.EpisodeNumber = ev.EpisodeNumber
		}
		if ev.Quality != "" {
			m.Quality = ev.Quality
		}
		if ev.DurationSecs > 0 {
			m.DurationSecs = ev.DurationSecs
		}
		out[ev.Key] = m
	}
	return out
}

type simCacheItem struct {
	cand            EvictionCandidate
	lastSpacedHitAt int64
}

func updateSimCausalState(it *simCacheItem, seriesState map[string]*SeriesProgressEntry, served, nowUnix int64) {
	if it == nil {
		return
	}
	it.cand.BytesServed += served
	if it.cand.AccessCount == 0 {
		it.cand.AccessCount = 1
	}
	if it.lastSpacedHitAt == 0 || nowUnix-it.lastSpacedHitAt >= spacedHitGapSecs {
		it.cand.SpacedHits++
		it.lastSpacedHitAt = nowUnix
	}
	if seriesState == nil {
		return
	}
	sk := normalizeSeriesKey(it.cand.SeriesID, it.cand.SeriesName, it.cand.Title)
	if sk != "" && (it.cand.SeasonNumber > 0 || it.cand.EpisodeNumber > 0) {
		var playEq float64
		if it.cand.Size > 0 {
			playEq = float64(it.cand.BytesServed) / float64(it.cand.Size)
		}
		updateSeriesProgressLocked(seriesState, sk, it.cand.SeasonNumber, it.cand.EpisodeNumber, playEq, it.cand.SpacedHits, nowUnix)
	}
}

func buildSimScoringContext(seriesState map[string]*SeriesProgressEntry, ghostReentries map[string]int) *ScoringContext {
	sp := make(map[string]SeriesProgressEntry, len(seriesState))
	for k, v := range seriesState {
		if v != nil {
			sp[k] = *v
		}
	}
	return &ScoringContext{
		SeriesProgress: sp,
		GhostReentries: ghostReentries,
	}
}

func cloneSimCandidateForEvent(ev CacheEvent, metaMap map[string]staticCatalogMeta, initialAccess, sz, ts, tsNano int64) *simCacheItem {
	sm := metaMap[ev.Key]
	origin := ev.Origin
	if origin == "" {
		origin = sm.Origin
	}
	mt := ev.MediaType
	if mt == "" || strings.EqualFold(mt, "unknown") {
		if sm.MediaType != "" {
			mt = sm.MediaType
		}
	}
	title := ev.Title
	if title == "" {
		title = sm.Title
	}
	yr := ev.Year
	if yr == 0 {
		yr = sm.Year
	}
	ad := ev.AirDate
	if ad == "" {
		ad = sm.AirDate
	}
	cat := ev.CatalogAddedAt
	if cat == 0 {
		cat = sm.CatalogAddedAt
	}
	sid := ev.SeriesID
	if sid == "" {
		sid = sm.SeriesID
	}
	sn := ev.SeasonNumber
	if sn == 0 {
		sn = sm.SeasonNumber
	}
	en := ev.EpisodeNumber
	if en == 0 {
		en = sm.EpisodeNumber
	}
	qual := ev.Quality
	if qual == "" {
		qual = sm.Quality
	}
	dur := ev.DurationSecs
	if dur == 0 {
		dur = sm.DurationSecs
	}
	item := &simCacheItem{
		cand: EvictionCandidate{
			Key:              ev.Key,
			Size:             sz,
			Tier:             ev.Tier,
			CreatedAt:        ts,
			LastAccessed:     ts,
			LastAccessedNano: tsNano,
			AccessCount:      initialAccess,
			DistinctViewers:  ev.DistinctViewers,
			MaxCompletionPct: ev.MaxCompletionPct,
			OriginSource:     origin,
			MediaType:        mt,
			Title:            title,
			ReleaseYear:      yr,
			AirDate:          ad,
			CatalogAddedAt:   cat,
			SeriesID:         sid,
			SeasonNumber:     sn,
			EpisodeNumber:    en,
			Quality:          qual,
			DurationSecs:     dur,
		},
	}
	if initialAccess > 0 {
		item.cand.LastServedAt = ts
		item.cand.SpacedHits = 1
		item.lastSpacedHitAt = ts
	}
	if item.cand.DistinctViewers == 0 && initialAccess > 0 {
		item.cand.DistinctViewers = 1
	}
	return item
}

func runPolicySimulation(events []CacheEvent, tier, policy string, capBytes int64, maxIdleSecs int64, ctx EvictionContext, weights *ScoringWeights) SimulatedPolicyOutcome {
	out := SimulatedPolicyOutcome{
		Policy:        policy,
		CapacityBytes: capBytes,
	}
	cache := make(map[string]*simCacheItem)
	seenHistory := make(map[string]int64)   // key -> known size after commit
	remissPlayback := make(map[string]bool) // tracks whether an active remiss was already counted
	evictedInSim := make(map[string]bool)   // tracks keys evicted within this simulation run
	seriesState := make(map[string]*SeriesProgressEntry)
	ghostReentries := make(map[string]int)
	metaMap := buildStaticMetadataMap(events)

	var diskEligible map[string]bool
	if tier == "disk" {
		diskEligible = make(map[string]bool)
		for _, ev := range events {
			if ev.Type == "commit" && ev.Tier == IndexTierDisk && ev.Key != "" {
				diskEligible[ev.Key] = true
			}
		}
	}
	matchesSimEvent := func(ev CacheEvent) bool {
		if tier == "disk" {
			switch ev.Type {
			case "commit":
				return ev.Tier == IndexTierDisk
			case "playback_end", "remiss":
				return diskEligible[ev.Key] || ev.Tier == IndexTierDisk
			default:
				return false
			}
		}
		if tier == "s3" && ev.Tier == IndexTierDisk {
			return false
		}
		return true
	}

	effWeights := DefaultScoringWeightsForContext(ctx)
	if weights != nil {
		effWeights = *weights
	}

	var usedBytes int64
	var seqNano int64

	evictIfExpired := func(nowUnix int64) {
		if maxIdleSecs <= 0 {
			return
		}
		for k, it := range cache {
			if it.cand.LastAccessed > 0 && nowUnix-it.cand.LastAccessed >= maxIdleSecs {
				usedBytes -= it.cand.Size
				out.Evictions++
				out.BytesEvicted += it.cand.Size
				delete(cache, k)
				evictedInSim[k] = true
			}
		}
	}

	evictOverCap := func(protectedKey string, now time.Time) {
		if capBytes <= 0 || usedBytes <= capBytes {
			return
		}
		pool := make([]EvictionCandidate, 0, len(cache))
		for k, it := range cache {
			if k == protectedKey {
				continue
			}
			pool = append(pool, it.cand)
		}
		if len(pool) == 0 {
			return
		}
		sc := buildSimScoringContext(seriesState, ghostReentries)
		EnrichCandidatesWithScoringContext(pool, sc, effWeights.TrailingAheadWindowHours, now)
		ranked := RankCandidates(ctx, pool, policy, weights, now)
		for _, scCand := range ranked {
			if usedBytes <= capBytes {
				break
			}
			if it, ok := cache[scCand.Key]; ok {
				usedBytes -= it.cand.Size
				out.Evictions++
				out.BytesEvicted += it.cand.Size
				delete(cache, scCand.Key)
				evictedInSim[scCand.Key] = true
			}
		}
	}

	admitItem := func(ev CacheEvent, initialAccess int64, now time.Time) {
		seqNano++
		sz := ev.Size
		if sz <= 0 {
			sz = seenHistory[ev.Key]
		}
		if sz <= 0 {
			sz = metaMap[ev.Key].Size
		}
		ts := ev.TS
		if ts <= 0 {
			ts = now.Unix()
		}
		tsNano := ts*1_000_000_000 + seqNano
		if existing, ok := cache[ev.Key]; ok {
			delete(evictedInSim, ev.Key)
			if sz > existing.cand.Size {
				usedBytes += sz - existing.cand.Size
				existing.cand.Size = sz
			}
			existing.cand.LastAccessed = ts
			existing.cand.LastAccessedNano = tsNano
			evictOverCap(ev.Key, now)
			return
		}
		item := cloneSimCandidateForEvent(ev, metaMap, initialAccess, sz, ts, tsNano)
		delete(evictedInSim, ev.Key)
		cache[ev.Key] = item
		usedBytes += sz
		if sz > 0 {
			seenHistory[ev.Key] = sz
		}
		evictOverCap(ev.Key, now)
	}

	for _, ev := range events {
		now := time.Unix(ev.TS, 0).UTC()
		if ev.TS <= 0 {
			now = time.Now().UTC()
		}
		evictIfExpired(now.Unix())

		if ev.Size > 0 {
			seenHistory[ev.Key] = ev.Size
		}

		switch ev.Type {
		case "commit":
			if !matchesSimEvent(ev) {
				continue
			}
			if _, ok := cache[ev.Key]; !ok {
				sz := ev.Size
				out.BytesDownloaded += sz
				admitItem(ev, 0, now)
			}

		case "demote":
			if tier == "s3" && ev.ToTier == IndexTierS3 {
				if _, ok := cache[ev.Key]; !ok {
					admitItem(ev, ev.AccessCount, now)
				}
			} else if tier == "disk" && ev.FromTier == IndexTierDisk {
				if it, ok := cache[ev.Key]; ok && ev.AccessCount > it.cand.AccessCount {
					it.cand.AccessCount = ev.AccessCount
				}
			}

		case "playback_end":
			if !matchesSimEvent(ev) {
				continue
			}
			served := ev.ServedBytes
			if served <= 0 {
				served = seenHistory[ev.Key]
			}
			if ev.Reason == "miss" {
				if _, handled := remissPlayback[ev.Key]; handled {
					delete(remissPlayback, ev.Key)
					if it, ok := cache[ev.Key]; ok {
						if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
							it.cand.MaxCompletionPct = ev.MaxCompletionPct
						}
					}
					continue
				}
				out.TotalAccesses++
				out.CacheMisses++
				out.BytesServedTotal += served
				if it, ok := cache[ev.Key]; ok {
					seqNano++
					if it.cand.DistinctViewers == 0 {
						it.cand.DistinctViewers = 1
					}
					it.cand.LastServedAt = now.Unix()
					it.cand.LastAccessed = now.Unix()
					it.cand.LastAccessedNano = now.Unix()*1_000_000_000 + seqNano
					if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
						it.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
					updateSimCausalState(it, seriesState, served, now.Unix())
				}
				continue
			}

			out.TotalAccesses++
			out.BytesServedTotal += served
			if it, ok := cache[ev.Key]; ok {
				seqNano++
				out.CacheHits++
				out.BytesServedCache += served
				it.cand.AccessCount++
				if it.cand.DistinctViewers == 0 {
					it.cand.DistinctViewers = 1
				}
				it.cand.LastServedAt = now.Unix()
				it.cand.LastAccessed = now.Unix()
				it.cand.LastAccessedNano = now.Unix()*1_000_000_000 + seqNano
				if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
					it.cand.MaxCompletionPct = ev.MaxCompletionPct
				}
				updateSimCausalState(it, seriesState, served, now.Unix())
			} else if evictedInSim[ev.Key] {
				out.CacheMisses++
				out.Remisses++
				if ghostReentries[ev.Key] < maxGhostReentriesPerKey {
					ghostReentries[ev.Key]++
				}
				dlSize := ev.Size
				if dlSize <= 0 {
					dlSize = seenHistory[ev.Key]
				}
				if dlSize <= 0 {
					dlSize = served
				}
				out.BytesDownloaded += dlSize
				admitItem(ev, 1, now)
				if it, ok := cache[ev.Key]; ok {
					if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
						it.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
					updateSimCausalState(it, seriesState, served, now.Unix())
				}
			} else {
				out.ColdStartHits++
				out.CacheHits++
				out.BytesServedCache += served
				initAcc := ev.AccessCount
				if initAcc < 1 {
					initAcc = 1
				}
				admitItem(ev, initAcc, now)
				if it, ok := cache[ev.Key]; ok {
					if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
						it.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
					updateSimCausalState(it, seriesState, served, now.Unix())
				}
			}

		case "remiss":
			if !matchesSimEvent(ev) {
				continue
			}
			sz := ev.Size
			if sz <= 0 {
				sz = seenHistory[ev.Key]
			}
			out.TotalAccesses++
			out.BytesServedTotal += sz
			if it, ok := cache[ev.Key]; ok {
				seqNano++
				out.CacheHits++
				out.BytesServedCache += sz
				it.cand.AccessCount++
				it.cand.LastServedAt = now.Unix()
				it.cand.LastAccessed = now.Unix()
				it.cand.LastAccessedNano = now.Unix()*1_000_000_000 + seqNano
				updateSimCausalState(it, seriesState, sz, now.Unix())
				remissPlayback[ev.Key] = true
			} else {
				out.CacheMisses++
				out.Remisses++
				if ghostReentries[ev.Key] < maxGhostReentriesPerKey {
					ghostReentries[ev.Key]++
				}
				out.BytesDownloaded += sz
				admitItem(ev, 1, now)
				remissPlayback[ev.Key] = false
			}
		}
	}

	if out.TotalAccesses > 0 {
		out.HitRatePct = (float64(out.CacheHits) / float64(out.TotalAccesses)) * 100.0
	}
	if out.BytesServedTotal > 0 {
		out.ByteHitRatioPct = (float64(out.BytesServedCache) / float64(out.BytesServedTotal)) * 100.0
	}
	out.FinalResident = len(cache)
	out.FinalUsedBytes = usedBytes
	return out
}

func runHybridSimulation(events []CacheEvent, policy string, l1CapBytes, s3CapBytes, maxIdleSecs int64, l1WeightsOverride, s3WeightsOverride *ScoringWeights) SimulatedPolicyOutcome {
	return runHybridSimulationFor(GlobalConfig, events, policy, l1CapBytes, s3CapBytes, maxIdleSecs, l1WeightsOverride, s3WeightsOverride)
}

func runHybridSimulationFor(cfg *Config, events []CacheEvent, policy string, l1CapBytes, s3CapBytes, maxIdleSecs int64, l1WeightsOverride, s3WeightsOverride *ScoringWeights) SimulatedPolicyOutcome {
	out := SimulatedPolicyOutcome{
		Policy:          policy,
		CapacityBytes:   l1CapBytes,
		S3CapacityBytes: s3CapBytes,
	}
	l1 := make(map[string]*simCacheItem)
	s3 := make(map[string]*simCacheItem)
	seenHistory := make(map[string]int64)
	remissPlayback := make(map[string]bool)
	evictedEver := make(map[string]bool)
	seriesState := make(map[string]*SeriesProgressEntry)
	ghostReentries := make(map[string]int)
	metaMap := buildStaticMetadataMap(events)

	l1Weights := DefaultL1ScoringWeights()
	if l1WeightsOverride != nil {
		l1Weights = *l1WeightsOverride
	} else if s3WeightsOverride != nil {
		l1Weights.L1SizeSharePenaltyWeight = s3WeightsOverride.L1SizeSharePenaltyWeight
		l1Weights.L1MovieAdmissionPenalty = s3WeightsOverride.L1MovieAdmissionPenalty
		l1Weights.L1AdmissionMargin = s3WeightsOverride.L1AdmissionMargin
	}
	s3Weights := DefaultS3ScoringWeights()
	if s3WeightsOverride != nil {
		s3Weights = *s3WeightsOverride
	}

	maxL1ItemBytes := l1CapBytes / 2
	if cfg != nil {
		if pct := cfg.GetCacheMaxItemPct(); pct > 0 && l1CapBytes > 0 {
			maxL1ItemBytes = (l1CapBytes * int64(pct)) / 100
		}
	}

	var l1Used, s3Used, seqNano int64

	evictS3IfExpired := func(nowUnix int64) {
		if maxIdleSecs <= 0 {
			return
		}
		for k, it := range s3 {
			if it.cand.LastAccessed > 0 && nowUnix-it.cand.LastAccessed >= maxIdleSecs {
				s3Used -= it.cand.Size
				out.Evictions++
				out.BytesEvicted += it.cand.Size
				delete(s3, k)
				evictedEver[k] = true
			}
		}
	}

	evictS3OverCap := func(protectedKey string, now time.Time) {
		if s3CapBytes <= 0 || s3Used <= s3CapBytes {
			return
		}
		pool := make([]EvictionCandidate, 0, len(s3))
		for k, it := range s3 {
			if k == protectedKey {
				continue
			}
			pool = append(pool, it.cand)
		}
		if len(pool) == 0 {
			return
		}
		sc := buildSimScoringContext(seriesState, ghostReentries)
		EnrichCandidatesWithScoringContext(pool, sc, s3Weights.TrailingAheadWindowHours, now)
		ranked := RankCandidates(EvictCtxS3Evict, pool, policy, &s3Weights, now)
		for _, cand := range ranked {
			if s3Used <= s3CapBytes {
				break
			}
			if it, ok := s3[cand.Key]; ok {
				s3Used -= it.cand.Size
				out.Evictions++
				out.BytesEvicted += it.cand.Size
				delete(s3, cand.Key)
				evictedEver[cand.Key] = true
			}
		}
	}

	admitS3Copy := func(src *simCacheItem, now time.Time) {
		if src == nil {
			return
		}
		delete(evictedEver, src.cand.Key)
		if existing, ok := s3[src.cand.Key]; ok {
			s3Used -= existing.cand.Size
		}
		cp := &simCacheItem{
			cand:            src.cand,
			lastSpacedHitAt: src.lastSpacedHitAt,
		}
		cp.cand.Tier = IndexTierS3
		cp.cand.AlreadyOnS3 = false
		s3[cp.cand.Key] = cp
		s3Used += cp.cand.Size
		evictS3OverCap(cp.cand.Key, now)
	}

	canAdmitScoredL1 := func(ev CacheEvent, dlSize int64, origin string, now time.Time) bool {
		if maxL1ItemBytes > 0 && dlSize > maxL1ItemBytes {
			return false
		}
		if policy != "scored" || l1CapBytes <= 0 {
			return true
		}
		need := (l1Used + dlSize) - l1CapBytes
		if need <= 0 {
			return true
		}
		m := metaMap[ev.Key]
		mt := normalizeMediaType(ev.MediaType)
		if mt == "" {
			mt = normalizeMediaType(m.MediaType)
		}
		cand := EvictionCandidate{
			Key:            ev.Key,
			Size:           dlSize,
			OriginSource:   origin,
			MediaType:      mt,
			Title:          m.Title,
			ReleaseYear:    m.Year,
			AirDate:        m.AirDate,
			CatalogAddedAt: m.CatalogAddedAt,
			SeriesID:       m.SeriesID,
			SeasonNumber:   m.SeasonNumber,
			EpisodeNumber:  m.EpisodeNumber,
			L1CapBytes:     l1CapBytes,
		}
		if cand.Title == "" {
			cand.Title = ev.Title
		}
		if cand.ReleaseYear == 0 {
			cand.ReleaseYear = ev.Year
		}
		if cand.OriginSource == "" {
			cand.OriginSource = m.Origin
		}
		sc := buildSimScoringContext(seriesState, ghostReentries)
		cands := []EvictionCandidate{cand}
		EnrichCandidatesWithScoringContext(cands, sc, l1Weights.TrailingAheadWindowHours, now)
		admitScore := ScoreL1Admission(cands[0], l1CapBytes, l1Weights, now)

		pool := make([]EvictionCandidate, 0, len(l1))
		for _, it := range l1 {
			ec := it.cand
			ec.L1CapBytes = l1CapBytes
			pool = append(pool, ec)
		}
		EnrichCandidatesWithScoringContext(pool, sc, l1Weights.TrailingAheadWindowHours, now)
		ranked := RankCandidates(EvictCtxL1Demote, pool, policy, &l1Weights, now)
		ok, _, _ := ShouldAdmitToL1AgainstVictims(admitScore, need, ranked, l1Weights.L1AdmissionMargin)
		return ok
	}

	evictL1OverCap := func(protectedKey string, now time.Time) {
		if l1CapBytes <= 0 || l1Used <= l1CapBytes {
			return
		}
		pool := make([]EvictionCandidate, 0, len(l1))
		for k, it := range l1 {
			if k == protectedKey {
				continue
			}
			ec := it.cand
			ec.L1CapBytes = l1CapBytes
			pool = append(pool, ec)
		}
		if len(pool) == 0 {
			return
		}
		sc := buildSimScoringContext(seriesState, ghostReentries)
		EnrichCandidatesWithScoringContext(pool, sc, l1Weights.TrailingAheadWindowHours, now)
		ranked := RankCandidates(EvictCtxL1Demote, pool, policy, &l1Weights, now)
		for _, cand := range ranked {
			if l1Used <= l1CapBytes {
				break
			}
			if it, ok := l1[cand.Key]; ok {
				l1Used -= it.cand.Size
				out.L1Demotions++
				delete(l1, cand.Key)
				admitS3Copy(it, now)
			}
		}
	}

	admitL1 := func(ev CacheEvent, initialAccess int64, now time.Time) {
		seqNano++
		sz := ev.Size
		if sz <= 0 {
			sz = seenHistory[ev.Key]
		}
		if sz <= 0 {
			sz = metaMap[ev.Key].Size
		}
		ts := ev.TS
		if ts <= 0 {
			ts = now.Unix()
		}
		tsNano := ts*1_000_000_000 + seqNano
		if existing, ok := l1[ev.Key]; ok {
			if sz > existing.cand.Size {
				l1Used += sz - existing.cand.Size
				existing.cand.Size = sz
			}
			existing.cand.LastAccessed = ts
			existing.cand.LastAccessedNano = tsNano
			evictL1OverCap(ev.Key, now)
			return
		}
		item := cloneSimCandidateForEvent(ev, metaMap, initialAccess, sz, ts, tsNano)
		item.cand.Tier = IndexTierDisk
		l1[ev.Key] = item
		l1Used += sz
		if sz > 0 {
			seenHistory[ev.Key] = sz
		}
		evictL1OverCap(ev.Key, now)
	}

	admitS3Direct := func(ev CacheEvent, initialAccess int64, now time.Time) {
		seqNano++
		sz := ev.Size
		if sz <= 0 {
			sz = seenHistory[ev.Key]
		}
		if sz <= 0 {
			sz = metaMap[ev.Key].Size
		}
		ts := ev.TS
		if ts <= 0 {
			ts = now.Unix()
		}
		tsNano := ts*1_000_000_000 + seqNano
		if existing, ok := s3[ev.Key]; ok {
			delete(evictedEver, ev.Key)
			if sz > existing.cand.Size {
				s3Used += sz - existing.cand.Size
				existing.cand.Size = sz
			}
			existing.cand.LastAccessed = ts
			existing.cand.LastAccessedNano = tsNano
			evictS3OverCap(ev.Key, now)
			return
		}
		item := cloneSimCandidateForEvent(ev, metaMap, initialAccess, sz, ts, tsNano)
		item.cand.Tier = IndexTierS3
		delete(evictedEver, ev.Key)
		s3[ev.Key] = item
		s3Used += sz
		if sz > 0 {
			seenHistory[ev.Key] = sz
		}
		evictS3OverCap(ev.Key, now)
	}

	touchHybridHit := func(it *simCacheItem, served int64, maxComp float64, nowUnix int64) {
		seqNano++
		it.cand.AccessCount++
		if it.cand.DistinctViewers == 0 {
			it.cand.DistinctViewers = 1
		}
		it.cand.LastServedAt = nowUnix
		it.cand.LastAccessed = nowUnix
		it.cand.LastAccessedNano = nowUnix*1_000_000_000 + seqNano
		if maxComp > it.cand.MaxCompletionPct {
			it.cand.MaxCompletionPct = maxComp
		}
		updateSimCausalState(it, seriesState, served, nowUnix)
	}

	for _, ev := range events {
		now := time.Unix(ev.TS, 0).UTC()
		if ev.TS <= 0 {
			now = time.Now().UTC()
		}
		evictS3IfExpired(now.Unix())
		if ev.Size > 0 {
			seenHistory[ev.Key] = ev.Size
		}

		switch ev.Type {
		case "commit":
			if l1[ev.Key] == nil && s3[ev.Key] == nil {
				out.BytesDownloaded += ev.Size
				if canAdmitScoredL1(ev, ev.Size, ev.Origin, now) {
					admitL1(ev, 0, now)
				} else {
					admitS3Direct(ev, 0, now)
				}
			}

		case "playback_end":
			served := ev.ServedBytes
			if served <= 0 {
				served = seenHistory[ev.Key]
			}
			if ev.Reason == "miss" {
				if _, handled := remissPlayback[ev.Key]; handled {
					delete(remissPlayback, ev.Key)
					for _, tm := range []map[string]*simCacheItem{l1, s3} {
						if it, ok := tm[ev.Key]; ok && ev.MaxCompletionPct > it.cand.MaxCompletionPct {
							it.cand.MaxCompletionPct = ev.MaxCompletionPct
						}
					}
					continue
				}
				out.TotalAccesses++
				out.CacheMisses++
				out.BytesServedTotal += served
				target := l1[ev.Key]
				if target == nil {
					target = s3[ev.Key]
				}
				if target != nil {
					seqNano++
					if target.cand.DistinctViewers == 0 {
						target.cand.DistinctViewers = 1
					}
					target.cand.LastServedAt = now.Unix()
					target.cand.LastAccessed = now.Unix()
					target.cand.LastAccessedNano = now.Unix()*1_000_000_000 + seqNano
					if ev.MaxCompletionPct > target.cand.MaxCompletionPct {
						target.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
					updateSimCausalState(target, seriesState, served, now.Unix())
				}
				continue
			}

			out.TotalAccesses++
			out.BytesServedTotal += served
			if it, ok := l1[ev.Key]; ok {
				out.CacheHits++
				out.L1CacheHits++
				out.BytesServedCache += served
				out.L1BytesServed += served
				touchHybridHit(it, served, ev.MaxCompletionPct, now.Unix())
			} else if it, ok := s3[ev.Key]; ok {
				out.CacheHits++
				out.S3CacheHits++
				out.BytesServedCache += served
				out.S3BytesServed += served
				touchHybridHit(it, served, ev.MaxCompletionPct, now.Unix())
			} else if evictedEver[ev.Key] {
				out.CacheMisses++
				out.Remisses++
				if ghostReentries[ev.Key] < maxGhostReentriesPerKey {
					ghostReentries[ev.Key]++
				}
				dlSize := ev.Size
				if dlSize <= 0 {
					dlSize = seenHistory[ev.Key]
				}
				if dlSize <= 0 {
					dlSize = served
				}
				out.BytesDownloaded += dlSize
				if canAdmitScoredL1(ev, dlSize, "live", now) {
					admitL1(ev, 1, now)
					if it, ok := l1[ev.Key]; ok {
						if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
							it.cand.MaxCompletionPct = ev.MaxCompletionPct
						}
						updateSimCausalState(it, seriesState, served, now.Unix())
					}
				} else {
					admitS3Direct(ev, 1, now)
					if it, ok := s3[ev.Key]; ok {
						if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
							it.cand.MaxCompletionPct = ev.MaxCompletionPct
						}
						updateSimCausalState(it, seriesState, served, now.Unix())
					}
				}
			} else {
				out.ColdStartHits++
				out.CacheHits++
				out.S3CacheHits++
				out.BytesServedCache += served
				out.S3BytesServed += served
				initAcc := ev.AccessCount
				if initAcc < 1 {
					initAcc = 1
				}
				admitS3Direct(ev, initAcc, now)
				if it, ok := s3[ev.Key]; ok {
					if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
						it.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
					updateSimCausalState(it, seriesState, served, now.Unix())
				}
			}

		case "remiss":
			sz := ev.Size
			if sz <= 0 {
				sz = seenHistory[ev.Key]
			}
			out.TotalAccesses++
			out.BytesServedTotal += sz
			if it, ok := l1[ev.Key]; ok {
				out.CacheHits++
				out.L1CacheHits++
				out.BytesServedCache += sz
				out.L1BytesServed += sz
				touchHybridHit(it, sz, 0, now.Unix())
				remissPlayback[ev.Key] = true
			} else if it, ok := s3[ev.Key]; ok {
				out.CacheHits++
				out.S3CacheHits++
				out.BytesServedCache += sz
				out.S3BytesServed += sz
				touchHybridHit(it, sz, 0, now.Unix())
				remissPlayback[ev.Key] = true
			} else {
				out.CacheMisses++
				out.Remisses++
				if ghostReentries[ev.Key] < maxGhostReentriesPerKey {
					ghostReentries[ev.Key]++
				}
				out.BytesDownloaded += sz
				if canAdmitScoredL1(ev, sz, "live", now) {
					admitL1(ev, 1, now)
				} else {
					admitS3Direct(ev, 1, now)
				}
				remissPlayback[ev.Key] = false
			}
		}
	}

	if out.TotalAccesses > 0 {
		out.HitRatePct = (float64(out.CacheHits) / float64(out.TotalAccesses)) * 100.0
	}
	if out.BytesServedTotal > 0 {
		out.ByteHitRatioPct = (float64(out.BytesServedCache) / float64(out.BytesServedTotal)) * 100.0
	}
	out.FinalResident = len(l1) + len(s3)
	out.FinalUsedBytes = l1Used + s3Used
	return out
}

// defaultSimulatorWeights returns the base ScoringWeights for a simulator tier,
// seeding hybrid L1 admission/size-share fields from DefaultL1ScoringWeights.
func defaultSimulatorWeights(tier string) ScoringWeights {
	ctx := EvictCtxL1Evict
	if tier == "s3" || tier == "hybrid" {
		ctx = EvictCtxS3Evict
	}
	w := DefaultScoringWeightsForContext(ctx)
	if tier == "hybrid" {
		l1Def := DefaultL1ScoringWeights()
		w.L1SizeSharePenaltyWeight = l1Def.L1SizeSharePenaltyWeight
		w.L1MovieAdmissionPenalty = l1Def.L1MovieAdmissionPenalty
		w.L1AdmissionMargin = l1Def.L1AdmissionMargin
	}
	return w
}

// parseSimulatorWeightsJSON parses optional partial JSON scoring weight overrides
// on top of the tier's defaults.
func parseSimulatorWeightsJSON(raw json.RawMessage, tier string) (*ScoringWeights, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	wCopy := defaultSimulatorWeights(tier)
	if err := json.Unmarshal([]byte(trimmed), &wCopy); err != nil {
		return nil, err
	}
	return &wCopy, nil
}

// loadSimulatorEvents reads rotated (.1) and current cache_events.jsonl and returns
// the chronologically loaded events, primary path, and total trace span in hours.
func loadSimulatorEvents(stateDir string) ([]CacheEvent, string, float64, error) {
	var eventLogPath string
	var events []CacheEvent
	if stateDir != "" {
		eventLogPath = filepath.Join(stateDir, "cache_events.jsonl")
		if err := readCacheEventFile(eventLogPath+".1", &events); err != nil {
			return nil, eventLogPath, 0, err
		}
		if err := readCacheEventFile(eventLogPath, &events); err != nil {
			return nil, eventLogPath, 0, err
		}
	}

	var spanHours float64
	var minTS, maxTS int64
	for i, ev := range events {
		if ev.TS <= 0 {
			continue
		}
		if i == 0 || minTS == 0 || ev.TS < minTS {
			minTS = ev.TS
		}
		if ev.TS > maxTS {
			maxTS = ev.TS
		}
	}
	if minTS > 0 && maxTS > minTS {
		spanHours = float64(maxTS-minTS) / 3600.0
	}
	return events, eventLogPath, spanHours, nil
}

// SimulateFromEventLog streams cache_events.jsonl.1 then cache_events.jsonl chronologically
// and compares baseline LRU against the requested policy/weights/capacity parameters.
func SimulateFromEventLog(stateDir string, req SimulateRequest) (SimulateResponse, error) {
	return SimulateFromEventLogFor(GlobalConfig, stateDir, req)
}

func SimulateFromEventLogFor(cfg *Config, stateDir string, req SimulateRequest) (SimulateResponse, error) {
	now := time.Now().UTC()
	tier := normalizeSimulatorTier(req.Tier)
	policy := strings.ToLower(strings.TrimSpace(req.Policy))
	if policy != "lru" && policy != "scored" {
		policy = "scored"
	}

	weights := defaultSimulatorWeights(tier)
	if req.Weights != nil {
		weights = *req.Weights
	}

	events, eventLogPath, spanHours, err := loadSimulatorEvents(stateDir)
	if err != nil {
		return SimulateResponse{}, err
	}

	effCap := inferSimulationCapacityFor(cfg, events, tier, req.CapacityBytes)
	var effS3Cap int64
	var maxIdleSecs int64
	if req.MaxIdleHours > 0 {
		maxIdleSecs = int64(req.MaxIdleHours * 3600.0)
	}

	var baseline, simulated SimulatedPolicyOutcome
	if tier == "hybrid" {
		effS3Cap = inferHybridS3CapacityFor(cfg, req.S3CapacityBytes)
		baseline = runHybridSimulationFor(cfg, events, "lru", effCap, effS3Cap, maxIdleSecs, nil, nil)
		simulated = runHybridSimulationFor(cfg, events, policy, effCap, effS3Cap, maxIdleSecs, nil, req.Weights)
	} else {
		evictCtx := EvictCtxL1Evict
		if tier == "s3" {
			evictCtx = EvictCtxS3Evict
		}
		baseline = runPolicySimulation(events, tier, "lru", effCap, maxIdleSecs, evictCtx, &weights)
		simulated = runPolicySimulation(events, tier, policy, effCap, maxIdleSecs, evictCtx, &weights)
	}

	resp := SimulateResponse{
		SchemaVersion:       cacheSimulatorSchemaVersion,
		GeneratedAt:         now.Format(time.RFC3339),
		EventLogPath:        eventLogPath,
		EventsScanned:       int64(len(events)),
		TraceSpanHours:      spanHours,
		Tier:                tier,
		EffectiveCapacity:   effCap,
		EffectiveS3Capacity: effS3Cap,
		MaxIdleHours:        req.MaxIdleHours,
		WeightsUsed:         weights,
		BaselineLRU:         baseline,
		Simulated:           simulated,
		Delta: SimulateDelta{
			HitRatePctDelta:       simulated.HitRatePct - baseline.HitRatePct,
			ByteHitRatioPctDelta:  simulated.ByteHitRatioPct - baseline.ByteHitRatioPct,
			OriginBytesSavedDelta: baseline.BytesDownloaded - simulated.BytesDownloaded,
			EvictionsDelta:        simulated.Evictions - baseline.Evictions,
			RemissesDelta:         simulated.Remisses - baseline.Remisses,
		},
	}

	switch {
	case len(events) == 0:
		resp.LowDataWarning = "No cache lifecycle events recorded yet in cache_events.jsonl; accumulate active playback history before tuning."
	case len(events) < 20:
		resp.LowDataWarning = "Trace contains fewer than 20 events (" + strconv.Itoa(len(events)) + "); simulation conclusions have low statistical confidence."
	case spanHours < 1.0:
		resp.LowDataWarning = "Trace spans less than 1 hour; collect a longer workload window for reliable counterfactuals."
	case baseline.Evictions == 0 && simulated.Evictions == 0 && baseline.L1Demotions == 0 && simulated.L1Demotions == 0:
		resp.LowDataWarning = "Simulated capacity was not exceeded during this trace (0 evictions); collect a longer trace or pass a smaller capacity_bytes to compare policies."
	}
	return resp, nil
}

// SimulateSweepRequest configures a single-read capacity upgrade sweep across L1 and/or L2 tiers.
type SimulateSweepRequest struct {
	Tier         string          `json:"tier"`                    // "hybrid", "disk", "s3", or "" (auto-detect)
	L1BaseBytes  int64           `json:"l1_base_bytes,omitempty"` // Optional L1 baseline override
	S3BaseBytes  int64           `json:"s3_base_bytes,omitempty"` // Optional S3 baseline override
	L1Capacities []int64         `json:"l1_capacities,omitempty"` // Optional explicit L1 sweep points
	S3Capacities []int64         `json:"s3_capacities,omitempty"` // Optional explicit S3 sweep points
	MaxIdleHours float64         `json:"max_idle_hours,omitempty"`
	Weights      *ScoringWeights `json:"weights,omitempty"`
}

// CapacitySweepPoint compares LRU vs Scored at one tier capacity point.
type CapacitySweepPoint struct {
	Label           string                 `json:"label"`
	CapacityBytes   int64                  `json:"capacity_bytes"`
	S3CapacityBytes int64                  `json:"s3_capacity_bytes,omitempty"`
	IsCurrent       bool                   `json:"is_current"`
	LRU             SimulatedPolicyOutcome `json:"lru"`
	Scored          SimulatedPolicyOutcome `json:"scored"`
	Delta           SimulateDelta          `json:"delta"`
}

// SimulateSweepResponse summarizes L1 and/or S3 capacity scaling outcomes from one trace scan.
type SimulateSweepResponse struct {
	SchemaVersion  int                  `json:"schema_version"`
	GeneratedAt    string               `json:"generated_at"`
	EventsScanned  int64                `json:"events_scanned"`
	TraceSpanHours float64              `json:"trace_span_hours"`
	LowDataWarning string               `json:"low_data_warning,omitempty"`
	Tier           string               `json:"tier"`
	MaxIdleHours   float64              `json:"max_idle_hours,omitempty"`
	CurrentL1Bytes int64                `json:"current_l1_bytes,omitempty"`
	CurrentS3Bytes int64                `json:"current_s3_bytes,omitempty"`
	L1Sweep        []CapacitySweepPoint `json:"l1_sweep,omitempty"`
	S3Sweep        []CapacitySweepPoint `json:"s3_sweep,omitempty"`
}

func formatSweepCapLabel(b int64) string {
	const (
		gib = 1024.0 * 1024.0 * 1024.0
		tib = gib * 1024.0
	)
	fb := float64(b)
	if fb >= tib {
		val := fb / tib
		if val >= 10 || val == float64(int64(val)) {
			return fmt.Sprintf("%.0f TB", val)
		}
		return fmt.Sprintf("%.1f TB", val)
	}
	val := fb / gib
	if val >= 10 || val == float64(int64(val)) {
		return fmt.Sprintf("%.0f GB", val)
	}
	return fmt.Sprintf("%.1f GB", val)
}

func buildSweepCapacities(base int64, explicit []int64, mults []float64) []int64 {
	raw := make([]int64, 0, 6)
	if len(explicit) > 0 {
		for _, v := range explicit {
			if v > 0 {
				raw = append(raw, v)
			}
		}
	} else if base > 0 {
		for _, m := range mults {
			v := int64(float64(base) * m)
			if v > 0 {
				raw = append(raw, v)
			}
		}
	}
	if len(raw) == 0 {
		return nil
	}
	sort.Slice(raw, func(i, j int) bool { return raw[i] < raw[j] })
	dedup := make([]int64, 0, len(raw))
	for _, v := range raw {
		if len(dedup) > 0 && dedup[len(dedup)-1] == v {
			continue
		}
		dedup = append(dedup, v)
		if len(dedup) >= 6 {
			break
		}
	}
	return dedup
}

func computeSimulateDelta(baseline, simulated SimulatedPolicyOutcome) SimulateDelta {
	return SimulateDelta{
		HitRatePctDelta:       simulated.HitRatePct - baseline.HitRatePct,
		ByteHitRatioPctDelta:  simulated.ByteHitRatioPct - baseline.ByteHitRatioPct,
		OriginBytesSavedDelta: baseline.BytesDownloaded - simulated.BytesDownloaded,
		EvictionsDelta:        simulated.Evictions - baseline.Evictions,
		RemissesDelta:         simulated.Remisses - baseline.Remisses,
	}
}

func inferDefaultSweepTier() string {
	return inferDefaultSweepTierFor(GlobalConfig)
}

func inferDefaultSweepTierFor(cfg *Config) string {
	if cfg != nil {
		b := strings.ToLower(strings.TrimSpace(cfg.GetStorageBackend()))
		if b == "hybrid" || b == "disk" || b == "s3" {
			return b
		}
		if cfg.GetS3MaxBytes() > 0 {
			return "hybrid"
		}
	}
	return "disk"
}

// SimulateCapacitySweep loads cache_events.jsonl once and replays LRU vs Scored across
// a bounded set of L1 and/or S3 capacity points around the active configuration.
func SimulateCapacitySweep(stateDir string, req SimulateSweepRequest) (SimulateSweepResponse, error) {
	return SimulateCapacitySweepFor(GlobalConfig, stateDir, req)
}

func SimulateCapacitySweepFor(cfg *Config, stateDir string, req SimulateSweepRequest) (SimulateSweepResponse, error) {
	now := time.Now().UTC()
	tier := strings.ToLower(strings.TrimSpace(req.Tier))
	if tier != "hybrid" && tier != "disk" && tier != "s3" {
		tier = inferDefaultSweepTierFor(cfg)
	}

	events, _, spanHours, err := loadSimulatorEvents(stateDir)
	if err != nil {
		return SimulateSweepResponse{}, err
	}

	var maxIdleSecs int64
	if req.MaxIdleHours > 0 {
		maxIdleSecs = int64(req.MaxIdleHours * 3600.0)
	}

	resp := SimulateSweepResponse{
		SchemaVersion:  cacheSimulatorSchemaVersion,
		GeneratedAt:    now.Format(time.RFC3339),
		EventsScanned:  int64(len(events)),
		TraceSpanHours: spanHours,
		Tier:           tier,
		MaxIdleHours:   req.MaxIdleHours,
	}

	switch tier {
	case "hybrid":
		curL1 := inferSimulationCapacityFor(cfg, events, "hybrid", req.L1BaseBytes)
		curS3 := inferHybridS3CapacityFor(cfg, req.S3BaseBytes)
		resp.CurrentL1Bytes = curL1
		resp.CurrentS3Bytes = curS3

		l1Caps := buildSweepCapacities(curL1, req.L1Capacities, []float64{0.5, 1.0, 2.0, 4.0})
		for _, c := range l1Caps {
			lruOut := runHybridSimulationFor(cfg, events, "lru", c, curS3, maxIdleSecs, nil, nil)
			scOut := runHybridSimulationFor(cfg, events, "scored", c, curS3, maxIdleSecs, nil, req.Weights)
			resp.L1Sweep = append(resp.L1Sweep, CapacitySweepPoint{
				Label:           formatSweepCapLabel(c),
				CapacityBytes:   c,
				S3CapacityBytes: curS3,
				IsCurrent:       c == curL1,
				LRU:             lruOut,
				Scored:          scOut,
				Delta:           computeSimulateDelta(lruOut, scOut),
			})
		}

		s3Caps := buildSweepCapacities(curS3, req.S3Capacities, []float64{0.75, 1.0, 1.5, 2.0})
		for _, sc := range s3Caps {
			lruOut := runHybridSimulationFor(cfg, events, "lru", curL1, sc, maxIdleSecs, nil, nil)
			scOut := runHybridSimulationFor(cfg, events, "scored", curL1, sc, maxIdleSecs, nil, req.Weights)
			resp.S3Sweep = append(resp.S3Sweep, CapacitySweepPoint{
				Label:           formatSweepCapLabel(sc),
				CapacityBytes:   curL1,
				S3CapacityBytes: sc,
				IsCurrent:       sc == curS3,
				LRU:             lruOut,
				Scored:          scOut,
				Delta:           computeSimulateDelta(lruOut, scOut),
			})
		}

	case "disk":
		curL1 := inferSimulationCapacityFor(cfg, events, "disk", req.L1BaseBytes)
		resp.CurrentL1Bytes = curL1
		weights := DefaultScoringWeightsForContext(EvictCtxL1Evict)
		if req.Weights != nil {
			weights = *req.Weights
		}
		l1Caps := buildSweepCapacities(curL1, req.L1Capacities, []float64{0.5, 0.75, 1.0, 1.5, 2.0})
		for _, c := range l1Caps {
			lruOut := runPolicySimulation(events, "disk", "lru", c, maxIdleSecs, EvictCtxL1Evict, &weights)
			scOut := runPolicySimulation(events, "disk", "scored", c, maxIdleSecs, EvictCtxL1Evict, &weights)
			resp.L1Sweep = append(resp.L1Sweep, CapacitySweepPoint{
				Label:         formatSweepCapLabel(c),
				CapacityBytes: c,
				IsCurrent:     c == curL1,
				LRU:           lruOut,
				Scored:        scOut,
				Delta:         computeSimulateDelta(lruOut, scOut),
			})
		}

	case "s3":
		curS3 := inferSimulationCapacityFor(cfg, events, "s3", req.S3BaseBytes)
		resp.CurrentS3Bytes = curS3
		weights := DefaultScoringWeightsForContext(EvictCtxS3Evict)
		if req.Weights != nil {
			weights = *req.Weights
		}
		s3Caps := buildSweepCapacities(curS3, req.S3Capacities, []float64{0.5, 0.75, 1.0, 1.5, 2.0})
		for _, sc := range s3Caps {
			lruOut := runPolicySimulation(events, "s3", "lru", sc, maxIdleSecs, EvictCtxS3Evict, &weights)
			scOut := runPolicySimulation(events, "s3", "scored", sc, maxIdleSecs, EvictCtxS3Evict, &weights)
			resp.S3Sweep = append(resp.S3Sweep, CapacitySweepPoint{
				Label:           formatSweepCapLabel(sc),
				CapacityBytes:   sc,
				S3CapacityBytes: sc,
				IsCurrent:       sc == curS3,
				LRU:             lruOut,
				Scored:          scOut,
				Delta:           computeSimulateDelta(lruOut, scOut),
			})
		}
	}

	switch {
	case len(events) == 0:
		resp.LowDataWarning = "No cache lifecycle events recorded yet in cache_events.jsonl; accumulate active playback history before sweeping."
	case len(events) < 20:
		resp.LowDataWarning = "Trace contains fewer than 20 events (" + strconv.Itoa(len(events)) + "); sweep projections have low statistical confidence."
	case spanHours < 1.0:
		resp.LowDataWarning = "Trace spans less than 1 hour; collect a longer workload window for reliable capacity projections."
	}
	return resp, nil
}
