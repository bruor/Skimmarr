package main

import (
	"math"
	"os"
	"sort"
	"strings"
	"time"
)

func previewQueueForContext(idx *CacheIndex, tierFilter string, ctx EvictionContext, limit int, now time.Time) *EvictionPreviewBlock {
	return previewQueueForContextFor(idx, GlobalConfig, tierFilter, ctx, limit, now)
}

func previewQueueForContextFor(idx *CacheIndex, cfg *Config, tierFilter string, ctx EvictionContext, limit int, now time.Time) *EvictionPreviewBlock {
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
		if idxApp := idx.runtimeApp(); idxApp != nil {
			if cfg != nil && cfg != idxApp.Config {
				l1CapBytes = currentEffectiveL1CapBytesFor(&App{Config: cfg, Registry: idxApp.Registry, CacheIndex: idx})
			} else {
				l1CapBytes = currentEffectiveL1CapBytesFor(idxApp)
			}
		} else if cfg != nil {
			if cfg == GlobalConfig {
				l1CapBytes = currentEffectiveL1CapBytesFor(&App{Config: cfg, Registry: GlobalRegistry, CacheIndex: idx, isGlobalView: true})
			} else {
				l1CapBytes = currentEffectiveL1CapBytesFor(&App{Config: cfg, CacheIndex: idx})
			}
		} else {
			l1CapBytes = currentEffectiveL1CapBytes()
		}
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
		LivePolicy:    activeEvictionPolicy(cfg),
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
	return PreviewEvictionQueueFor(idx, GlobalConfig, tierFilter, limit, now)
}

func PreviewEvictionQueueFor(idx *CacheIndex, cfg *Config, tierFilter string, limit int, now time.Time) *EvictionPreviewBlock {
	tier := normalizeTierFilter(tierFilter)
	ctx := EvictCtxL1Evict
	if tier == "s3" || (tier == "all" && cfg != nil && strings.EqualFold(cfg.GetStorageBackend(), "s3")) {
		ctx = EvictCtxS3Evict
	}
	return previewQueueForContextFor(idx, cfg, tier, ctx, limit, now)
}

// PreviewTieredQueues returns separate L1 Disk and L2 S3 eviction queues, each scored with its own real context.
func PreviewTieredQueues(idx *CacheIndex, limit int, now time.Time) *TieredEvictionQueues {
	return PreviewTieredQueuesFor(idx, GlobalConfig, limit, now)
}

func PreviewTieredQueuesFor(idx *CacheIndex, cfg *Config, limit int, now time.Time) *TieredEvictionQueues {
	if idx == nil {
		return nil
	}
	l1Ctx := EvictCtxL1Evict
	if cfg != nil && strings.EqualFold(cfg.GetStorageBackend(), "hybrid") {
		l1Ctx = EvictCtxL1Demote
	}
	return &TieredEvictionQueues{
		LivePolicy: activeEvictionPolicy(cfg),
		Disk:       previewQueueForContextFor(idx, cfg, "disk", l1Ctx, limit, now),
		S3:         previewQueueForContextFor(idx, cfg, "s3", EvictCtxS3Evict, limit, now),
	}
}

func buildAnalyticsRuntimeInfo() *AnalyticsRuntimeInfo {
	return buildAnalyticsRuntimeInfoFor(GlobalConfig, getGlobalCacheIndex())
}

func buildAnalyticsRuntimeInfoFor(cfg *Config, idx *CacheIndex) *AnalyticsRuntimeInfo {
	info := &AnalyticsRuntimeInfo{
		EffectiveBackend: "disk",
		EvictionPolicy:   activeEvictionPolicy(cfg),
		L1Weights:        DefaultL1ScoringWeights(),
		S3Weights:        DefaultS3ScoringWeights(),
	}
	if cfg != nil {
		if b := strings.TrimSpace(cfg.GetStorageBackend()); b != "" {
			info.EffectiveBackend = strings.ToLower(b)
		}
		info.L1ConfiguredCapBytes = cfg.GetCacheMaxBytes()
		info.S3ConfiguredCapBytes = cfg.GetS3MaxBytes()
		info.MaxIdleAgeSeconds = int64(cfg.GetCacheMaxIdleAge() / time.Second)
		info.HybridLifecyclePrestage = cfg.EffectiveStorageBackend() == "hybrid"
	}
	if idx != nil {
		_, bothBytes := idx.BothStats()
		info.L1BackedBytes = bothBytes
	}
	return info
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
	return ca.BuildAnalyticsResponseWithRuntime(idx, GlobalConfig, tierFilter, queueLimit, loc)
}

func (ca *CacheAnalytics) BuildAnalyticsResponseWithRuntime(idx *CacheIndex, cfg *Config, tierFilter string, queueLimit int, loc *time.Location) CacheAnalyticsResponse {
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

	resp.EvictionQueues = PreviewTieredQueuesFor(idx, cfg, queueLimit, now)
	effBackend := ""
	if cfg != nil {
		effBackend = strings.ToLower(strings.TrimSpace(cfg.GetStorageBackend()))
	}
	switch {
	case tier == "s3" && resp.EvictionQueues != nil:
		resp.EvictionPreview = resp.EvictionQueues.S3
	case tier == "disk" && resp.EvictionQueues != nil && effBackend != "hybrid":
		resp.EvictionPreview = resp.EvictionQueues.Disk
	case tier == "all" && resp.EvictionQueues != nil && effBackend == "s3" && resp.EvictionQueues.Disk != nil && resp.EvictionQueues.Disk.TotalPool == 0:
		resp.EvictionPreview = resp.EvictionQueues.S3
	case tier == "all" && resp.EvictionQueues != nil && (effBackend == "" || effBackend == "disk") && resp.EvictionQueues.S3 != nil && resp.EvictionQueues.S3.TotalPool == 0:
		resp.EvictionPreview = resp.EvictionQueues.Disk
	default:
		resp.EvictionPreview = PreviewEvictionQueueFor(idx, cfg, tier, queueLimit, now)
	}
	resp.RuntimeConfig = buildAnalyticsRuntimeInfoFor(cfg, idx)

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
