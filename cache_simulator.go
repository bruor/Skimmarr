package main

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const cacheSimulatorSchemaVersion = 1

// SimulateRequest configures chronological trace replay over rotated JSONL events.
type SimulateRequest struct {
	Policy        string          `json:"policy"`         // "scored" (default) or "lru"
	Tier          string          `json:"tier"`           // "all" (default), "disk", "s3"
	CapacityBytes int64           `json:"capacity_bytes"` // Optional capacity cap override
	MaxIdleHours  float64         `json:"max_idle_hours"` // Optional idle TTL override
	Weights       *ScoringWeights `json:"weights,omitempty"`
}

// SimulatedPolicyOutcome summarizes one policy run across the chronological event trace.
type SimulatedPolicyOutcome struct {
	Policy           string  `json:"policy"`
	CapacityBytes    int64   `json:"capacity_bytes"`
	TotalAccesses    int64   `json:"total_accesses"`
	CacheHits        int64   `json:"cache_hits"`
	ColdStartHits    int64   `json:"cold_start_hits,omitempty"`
	CacheMisses      int64   `json:"cache_misses"`
	Remisses         int64   `json:"remisses"`
	HitRatePct       float64 `json:"hit_rate_pct"`
	BytesDownloaded  int64   `json:"bytes_downloaded"`
	BytesServedCache int64   `json:"bytes_served_cache"`
	BytesServedTotal int64   `json:"bytes_served_total"`
	ByteHitRatioPct  float64 `json:"byte_hit_ratio_pct"`
	Evictions        int64   `json:"evictions"`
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
	Tier              string                 `json:"tier"`
	EffectiveCapacity int64                  `json:"effective_capacity_bytes"`
	MaxIdleHours      float64                `json:"max_idle_hours"`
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

func inferSimulationCapacity(events []CacheEvent, tier string, requestedCap int64) int64 {
	if requestedCap > 0 {
		return requestedCap
	}
	if GlobalConfig != nil {
		switch tier {
		case "disk":
			if capB := GlobalConfig.GetCacheMaxBytes(); capB > 0 {
				return capB
			}
		case "s3":
			if capB := GlobalConfig.GetS3MaxBytes(); capB > 0 {
				return capB
			}
		default:
			sumCap := GlobalConfig.GetCacheMaxBytes() + GlobalConfig.GetS3MaxBytes()
			if sumCap > 0 {
				return sumCap
			}
		}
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

type simCacheItem struct {
	cand EvictionCandidate
}

func eventMatchesSimTier(tier, evTier string) bool {
	if tier == "s3" && evTier == IndexTierDisk {
		return false
	}
	if tier == "disk" && evTier == IndexTierS3 {
		return false
	}
	return true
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
		ranked := RankCandidates(ctx, pool, policy, weights, now)
		for _, sc := range ranked {
			if usedBytes <= capBytes {
				break
			}
			if it, ok := cache[sc.Key]; ok {
				usedBytes -= it.cand.Size
				out.Evictions++
				out.BytesEvicted += it.cand.Size
				delete(cache, sc.Key)
				evictedInSim[sc.Key] = true
			}
		}
	}

	admitItem := func(ev CacheEvent, initialAccess int64, now time.Time) {
		seqNano++
		sz := ev.Size
		if sz <= 0 {
			sz = seenHistory[ev.Key]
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
				OriginSource:     ev.Origin,
				MediaType:        ev.MediaType,
				Title:            ev.Title,
				ReleaseYear:      ev.Year,
				AirDate:          ev.AirDate,
				CatalogAddedAt:   ev.CatalogAddedAt,
				SeriesID:         ev.SeriesID,
				SeasonNumber:     ev.SeasonNumber,
				EpisodeNumber:    ev.EpisodeNumber,
				Quality:          ev.Quality,
				DurationSecs:     ev.DurationSecs,
			},
		}
		if initialAccess > 0 {
			item.cand.LastServedAt = ts
		}
		if item.cand.DistinctViewers == 0 && initialAccess > 0 {
			item.cand.DistinctViewers = 1
		}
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
			if !eventMatchesSimTier(tier, ev.Tier) {
				continue
			}
			// Initial download miss -> commit (skip origin charge if already resident via earlier remiss)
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
				// Let simulated policy govern disk eviction unless tier filter is passive
				if it, ok := cache[ev.Key]; ok && ev.AccessCount > it.cand.AccessCount {
					it.cand.AccessCount = ev.AccessCount
				}
			}

		case "playback_end":
			if !eventMatchesSimTier(tier, ev.Tier) {
				continue
			}
			served := ev.ServedBytes
			if served <= 0 {
				served = seenHistory[ev.Key]
			}
			if ev.Reason == "miss" {
				// If a preceding "remiss" already accounted this playback request, only refresh completion metadata.
				if _, handled := remissPlayback[ev.Key]; handled {
					delete(remissPlayback, ev.Key)
					if it, ok := cache[ev.Key]; ok && ev.MaxCompletionPct > it.cand.MaxCompletionPct {
						it.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
					continue
				}
				// Initial playback attached to commit; updates completion/access metadata without counting a hit.
				out.TotalAccesses++
				out.CacheMisses++
				out.BytesServedTotal += served
				if it, ok := cache[ev.Key]; ok {
					seqNano++
					if it.cand.AccessCount == 0 {
						it.cand.AccessCount = 1
					}
					if it.cand.DistinctViewers == 0 {
						it.cand.DistinctViewers = 1
					}
					it.cand.BytesServed += served
					it.cand.LastServedAt = now.Unix()
					it.cand.LastAccessed = now.Unix()
					it.cand.LastAccessedNano = now.Unix()*1_000_000_000 + seqNano
					if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
						it.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
				}
				continue
			}

			// Subsequent access (was a HIT in live execution): check whether this simulated policy kept it!
			out.TotalAccesses++
			out.BytesServedTotal += served
			if it, ok := cache[ev.Key]; ok {
				seqNano++
				out.CacheHits++
				out.BytesServedCache += served
				it.cand.AccessCount++
				it.cand.BytesServed += served
				if it.cand.DistinctViewers == 0 {
					it.cand.DistinctViewers = 1
				}
				it.cand.LastServedAt = now.Unix()
				it.cand.LastAccessed = now.Unix()
				it.cand.LastAccessedNano = now.Unix()*1_000_000_000 + seqNano
				if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
					it.cand.MaxCompletionPct = ev.MaxCompletionPct
				}
			} else if evictedInSim[ev.Key] {
				// Simulated policy evicted it earlier -> suffered a Re-Miss!
				out.CacheMisses++
				out.Remisses++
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
					it.cand.BytesServed += served
				}
			} else {
				// Cold-start pre-trace item: live hit on an object cached before trace start;
				// warm-admit without inflating Remisses or origin BytesDownloaded.
				out.ColdStartHits++
				out.CacheHits++
				out.BytesServedCache += served
				initAcc := ev.AccessCount
				if initAcc < 1 {
					initAcc = 1
				}
				admitItem(ev, initAcc, now)
				if it, ok := cache[ev.Key]; ok {
					it.cand.BytesServed += served
					if ev.MaxCompletionPct > it.cand.MaxCompletionPct {
						it.cand.MaxCompletionPct = ev.MaxCompletionPct
					}
				}
			}

		case "remiss":
			if !eventMatchesSimTier(tier, ev.Tier) {
				continue
			}
			sz := ev.Size
			if sz <= 0 {
				sz = seenHistory[ev.Key]
			}
			out.TotalAccesses++
			out.BytesServedTotal += sz
			if it, ok := cache[ev.Key]; ok {
				// Simulated policy preserved this item that live LRU evicted -> Re-Miss turned into HIT!
				seqNano++
				out.CacheHits++
				out.BytesServedCache += sz
				it.cand.AccessCount++
				it.cand.BytesServed += sz
				it.cand.LastServedAt = now.Unix()
				it.cand.LastAccessed = now.Unix()
				it.cand.LastAccessedNano = now.Unix()*1_000_000_000 + seqNano
				remissPlayback[ev.Key] = true
			} else {
				out.CacheMisses++
				out.Remisses++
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

// SimulateFromEventLog streams cache_events.jsonl.1 then cache_events.jsonl chronologically
// and compares baseline LRU against the requested policy/weights/capacity parameters.
func SimulateFromEventLog(stateDir string, req SimulateRequest) (SimulateResponse, error) {
	now := time.Now().UTC()
	tier := normalizeTierFilter(req.Tier)
	policy := strings.ToLower(strings.TrimSpace(req.Policy))
	if policy != "lru" && policy != "scored" {
		policy = "scored"
	}

	ctx := EvictCtxL1Evict
	if tier == "s3" {
		ctx = EvictCtxS3Evict
	}
	weights := DefaultScoringWeightsForContext(ctx)
	if req.Weights != nil {
		weights = *req.Weights
	}

	var eventLogPath string
	var events []CacheEvent
	if stateDir != "" {
		eventLogPath = filepath.Join(stateDir, "cache_events.jsonl")
		if err := readCacheEventFile(eventLogPath+".1", &events); err != nil {
			return SimulateResponse{}, err
		}
		if err := readCacheEventFile(eventLogPath, &events); err != nil {
			return SimulateResponse{}, err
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

	effCap := inferSimulationCapacity(events, tier, req.CapacityBytes)
	var maxIdleSecs int64
	if req.MaxIdleHours > 0 {
		maxIdleSecs = int64(req.MaxIdleHours * 3600.0)
	}

	baseline := runPolicySimulation(events, tier, "lru", effCap, maxIdleSecs, ctx, &weights)
	simulated := runPolicySimulation(events, tier, policy, effCap, maxIdleSecs, ctx, &weights)

	resp := SimulateResponse{
		SchemaVersion:     cacheSimulatorSchemaVersion,
		GeneratedAt:       now.Format(time.RFC3339),
		EventLogPath:      eventLogPath,
		EventsScanned:     int64(len(events)),
		TraceSpanHours:    spanHours,
		Tier:              tier,
		EffectiveCapacity: effCap,
		MaxIdleHours:      req.MaxIdleHours,
		WeightsUsed:       weights,
		BaselineLRU:       baseline,
		Simulated:         simulated,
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
	case baseline.Evictions == 0 && simulated.Evictions == 0:
		resp.LowDataWarning = "Simulated capacity was not exceeded during this trace (0 evictions); collect a longer trace or pass a smaller capacity_bytes to compare policies."
	}
	return resp, nil
}
