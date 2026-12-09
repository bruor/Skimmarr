package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseRequestMetadataHintsSanitizationAndNextEp(t *testing.T) {
	longTitle := strings.Repeat("X", 200)
	q := url.Values{
		"media_type":    {"movie"},
		"title":         {"  Dune:\x00 Part Two \n"},
		"year":          {"2024"},
		"quality":       {" 4K "},
		"genre":         {"Sci-Fi, Adventure"},
		"duration_secs": {"9960"},
		"air_date":      {"2024-03-01"},
		"catalog_added": {"1709251200"},
	}
	m, nextEps := ParseRequestMetadataHints(q)
	if m.MediaType != "movie" || m.Title != "Dune: Part Two (2024)" || m.Year != 2024 ||
		m.Quality != "4k" || m.Genre != "Sci-Fi, Adventure" || m.DurationSecs != 9960 ||
		m.AirDate != "2024-03-01" || m.CatalogAddedAt != 1709251200 || len(nextEps) != 0 {
		t.Fatalf("unexpected parsed movie metadata: %+v, nextEps=%v", m, nextEps)
	}

	// Sanitization bounds: out-of-range year, invalid air_date, long title, series next_ep parsing
	qBad := url.Values{
		"type":       {"series"},
		"title":      {longTitle},
		"year":       {"1700"},
		"season":     {"2"},
		"episode":    {"3"},
		"series_id":  {"tmdb:95396"},
		"quality":    {"Base"},
		"air_date":   {"not-a-date"},
		"next_ep":    {"2x4", "S02E05,bad"},
	}
	ms, eps := ParseRequestMetadataHints(qBad)
	if ms.MediaType != "series" || ms.Year != 0 || ms.AirDate != "" || ms.Quality != "base" {
		t.Fatalf("unexpected sanitized series metadata: %+v", ms)
	}
	if len([]rune(ms.SeriesName)) != 160 {
		t.Fatalf("expected SeriesName clamped to 160 runes, got %d", len([]rune(ms.SeriesName)))
	}
	if !strings.Contains(ms.Title, "S02E03") {
		t.Fatalf("expected series formatted Title to include S02E03, got %q", ms.Title)
	}
	if len(eps) != 2 || eps[0] != (EpisodeCoord{2, 4}) || eps[1] != (EpisodeCoord{2, 5}) {
		t.Fatalf("unexpected parsed next_ep coords: %+v", eps)
	}

	nextMeta := BuildNextEpisodeMetadata(ms, &eps[0])
	if nextMeta.MediaType != "series" || nextMeta.SeriesID != "tmdb:95396" ||
		nextMeta.SeasonNumber != 2 || nextMeta.EpisodeNumber != 4 || nextMeta.Quality != "base" ||
		!strings.Contains(nextMeta.Title, "S02E04") {
		t.Fatalf("unexpected BuildNextEpisodeMetadata result: %+v", nextMeta)
	}
}

func TestCacheKeyInvarianceAcrossStreamAndBase64Routes(t *testing.T) {
	target := "http://xc.example.com/movie/user1/pass1/999.mkv"
	baseKey, baseExt := getCacheKeyAndExt(target)

	// /stream with extra metadata params produces identical MD5 key
	streamReq := httptest.NewRequest(http.MethodGet,
		"/stream?url="+url.QueryEscape(target)+"&media_type=movie&title=The+Matrix&year=1999&quality=4k", nil)
	parsedStreamTarget := streamReq.URL.Query().Get("url")
	k1, e1 := getCacheKeyAndExt(parsedStreamTarget)
	if k1 != baseKey || e1 != baseExt {
		t.Fatalf("/stream key mismatch: got %s%s want %s%s", k1, e1, baseKey, baseExt)
	}
	m1, _ := ParseRequestMetadataHints(streamReq.URL.Query())

	// /u/<b64> with extra metadata params produces identical MD5 key & hints
	b64 := base64.RawURLEncoding.EncodeToString([]byte(target))
	b64Req := httptest.NewRequest(http.MethodGet,
		"/u/"+b64+"?media_type=movie&title=The+Matrix&year=1999&quality=4k", nil)
	matches := b64RouteRegex.FindStringSubmatch(b64Req.URL.Path)
	if len(matches) < 2 {
		t.Fatalf("failed to match /u/ route: %s", b64Req.URL.Path)
	}
	decoded, err := base64DecodeSafe(matches[1])
	if err != nil {
		t.Fatalf("base64DecodeSafe failed: %v", err)
	}
	k2, e2 := getCacheKeyAndExt(string(decoded))
	if k2 != baseKey || e2 != baseExt {
		t.Fatalf("/u/ key mismatch: got %s%s want %s%s", k2, e2, baseKey, baseExt)
	}
	m2, _ := ParseRequestMetadataHints(b64Req.URL.Query())
	if m1 != m2 || m1.Title != "The Matrix (1999)" {
		t.Fatalf("expected identical metadata hints across /stream and /u/, got %+v vs %+v", m1, m2)
	}
}

func TestCacheIndexBackwardsCompatPlaybackAndBackfill(t *testing.T) {
	saveAndRestorePhase1Globals(t)

	stateDir := t.TempDir()
	idxPath := filepath.Join(stateDir, "cache_index.json")

	// Write a legacy s3_index.json without any new fields
	legacy := map[string]map[string]any{
		"legacy_dp.mkv": {
			"key":           "legacy_dp.mkv",
			"url":           "http://dp:9191/proxy/vod/episode/33333333-3333-3333-3333-333333333333",
			"size":          1048576,
			"tier":          "disk",
			"created_at":    1700000000,
			"last_accessed": 1700000500,
		},
	}
	raw, _ := json.Marshal(legacy)
	if err := os.WriteFile(idxPath, raw, 0644); err != nil {
		t.Fatal(err)
	}

	idx := NewCacheIndex(idxPath)
	if err := idx.Load(); err != nil {
		t.Fatalf("Load legacy index failed: %v", err)
	}
	GlobalCacheIndex = idx
	GlobalS3Index = idx
	GlobalConfig = &Config{
		StorageBackend: "disk",
		StateDir:       stateDir,
	}
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}

	// Mock Dispatcharr metadata server for background backfill
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_ = json.NewEncoder(w).Encode(vodMetadataResponse{
			Status: "ok",
			Items: map[string]VODMetadata{
				"episode:33333333-3333-3333-3333-333333333333": {
					Title:         "Severance · S01E09",
					MediaType:     "series",
					SeriesID:      "aaaa-bbbb",
					SeriesName:    "Severance",
					SeasonNumber:  1,
					EpisodeNumber: 9,
					Year:          2022,
					AirDate:       "2022-04-08",
					DurationSecs:  2820,
					Genre:         "Drama",
				},
			},
		})
	}))
	defer srv.Close()

	metaCache := NewVODMetadataCache()
	metaCache.baseURLOverride = srv.URL
	GlobalVODMetadataCache = metaCache

	updated := idx.BackfillMetadataBatch(context.Background())
	if updated != 1 || hits.Load() != 1 {
		t.Fatalf("expected BackfillMetadataBatch to enrich 1 entry in 1 call, got updated=%d hits=%d", updated, hits.Load())
	}
	entry, ok := idx.Get("legacy_dp.mkv")
	if !ok || !entry.MetadataEnriched || entry.SeriesName != "Severance" || entry.ReleaseYear != 2022 || entry.SeriesID != "aaaa-bbbb" {
		t.Fatalf("unexpected enriched legacy entry: %+v", entry)
	}
	// Second backfill call skips already-enriched entry
	if again := idx.BackfillMetadataBatch(context.Background()); again != 0 || hits.Load() != 1 {
		t.Fatalf("expected second BackfillMetadataBatch to skip enriched entry, got again=%d hits=%d", again, hits.Load())
	}

	// Active MISS should NOT create a phantom entry in idx on RecordPlaybackSession(..., createIfMissing=false)
	if rec, _ := idx.RecordPlaybackSession("inflight_miss.mkv", "http://xc/movie/u/p/1.mkv", 5000, "", "v1", VODMetadata{}, false); rec {
		t.Fatal("expected createIfMissing=false to skip missing in-flight entry")
	}

	// Prehydrated commit followed by first real playback transition and viewer cap (16)
	preMeta := VODMetadata{
		Title:         "Breaking Bad · S01E02",
		MediaType:     "series",
		SeriesName:    "Breaking Bad",
		SeasonNumber:  1,
		EpisodeNumber: 2,
		Year:          2008,
	}
	idx.RecordCommitWithContext("pre_ep2.mkv", FileMeta{
		URL:       "http://xc/series/u/p/2.mkv",
		TotalSize: 2048,
		Completed: true,
	}, IndexTierDisk, "prehydrate", preMeta, 0, nil)

	ePre, _ := idx.Get("pre_ep2.mkv")
	if ePre.OriginSource != "prehydrate" || ePre.AccessCount != 0 || ePre.LastServedAt != 0 {
		t.Fatalf("unexpected initial prehydrate entry: %+v", ePre)
	}

	// First playback transitions AccessCount 0->1 and returns firstPrehydrateWatch=true
	recorded, firstPre := idx.RecordPlaybackSession("pre_ep2.mkv", "http://xc/series/u/p/2.mkv", 2048, IndexTierDisk, "viewer01", VODMetadata{}, true)
	if !recorded || !firstPre {
		t.Fatalf("expected recorded=true, firstPre=true; got %v, %v", recorded, firstPre)
	}
	// Same viewer hash reconnecting does NOT grow DistinctViewers, and firstPre is false
	recorded, firstPre = idx.RecordPlaybackSession("pre_ep2.mkv", "http://xc/series/u/p/2.mkv", 2048, IndexTierDisk, "viewer01", VODMetadata{}, true)
	if !recorded || firstPre {
		t.Fatalf("expected recorded=true, firstPre=false on repeat watch; got %v, %v", recorded, firstPre)
	}
	for i := 2; i <= 20; i++ {
		idx.RecordPlaybackSession("pre_ep2.mkv", "", 0, IndexTierDisk, "v"+strconv.Itoa(i), VODMetadata{}, true)
	}
	ePre, _ = idx.Get("pre_ep2.mkv")
	if len(ePre.DistinctViewers) != maxDistinctViewersPerItem {
		t.Fatalf("expected DistinctViewers capped at %d, got %d", maxDistinctViewersPerItem, len(ePre.DistinctViewers))
	}
	if ePre.AccessCount != 21 || ePre.FirstServedAt == 0 || ePre.LastServedAt == 0 {
		t.Fatalf("unexpected playback counters: %+v", ePre)
	}

	// Multi-range connections in a single ClientSession count as ONE AccessCount via CacheRegistry
	idx.RecordCommitWithContext("multi_range.mkv", FileMeta{
		URL:       "http://xc/movie/u/p/55.mkv",
		TotalSize: 20 * 1024 * 1024,
		Completed: true,
	}, IndexTierDisk, "live", VODMetadata{Title: "Inception (2010)", MediaType: "movie", Year: 2010}, 0, nil)

	GlobalRegistry.RegisterConnection("mr-1", &ClientConnection{
		ID:           "mr-1",
		Key:          "multi_range.mkv",
		URL:          "http://xc/movie/u/p/55.mkv",
		RemoteAddr:   "10.0.0.5:1111",
		UserAgent:    "Emby/4.8",
		Username:     "alice",
		Offset:       0,
		TotalSize:    20 * 1024 * 1024,
		StartTime:    time.Now().Unix(),
		InCache:      true,
		CacheSource:  "disk",
		PendingProbe: true,
	})
	GlobalRegistry.MarkConnectionGraduated("mr-1")
	GlobalRegistry.RegisterConnection("mr-2", &ClientConnection{
		ID:           "mr-2",
		Key:          "multi_range.mkv",
		URL:          "http://xc/movie/u/p/55.mkv",
		RemoteAddr:   "10.0.0.5:2222",
		UserAgent:    "Emby/4.8",
		Username:     "alice",
		Offset:       2 * 1024 * 1024,
		TotalSize:    20 * 1024 * 1024,
		StartTime:    time.Now().Unix(),
		InCache:      true,
		CacheSource:  "disk",
		PendingProbe: false,
	})
	eMR, _ := idx.Get("multi_range.mkv")
	if eMR.AccessCount != 1 {
		t.Fatalf("expected multi-range single session to increment AccessCount once, got %d", eMR.AccessCount)
	}
}

func TestResolveMetadataForDashboardDirectXCCascade(t *testing.T) {
	saveAndRestorePhase1Globals(t)

	GlobalConfig = &Config{StorageBackend: "disk", StateDir: t.TempDir(), TmpDir: t.TempDir()}
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
		Sessions:    make(map[string]*ClientSession),
	}
	GlobalVODMetadataCache = NewVODMetadataCache()
	idx := NewCacheIndex("")
	GlobalCacheIndex = idx
	GlobalS3Index = idx

	xcURL := "http://xc.example.com/series/alice/secret/456.mp4"
	k, ext := getCacheKeyAndExt(xcURL)
	fullKey := k + ext

	// 1. Persisted metadata in CacheIndex resolves even when GlobalVODMetadataCache is empty
	idx.RecordCommitWithContext(fullKey, FileMeta{URL: xcURL, TotalSize: 5000, Completed: true}, IndexTierDisk, "live", VODMetadata{
		Title:         "Andor · S01E03",
		MediaType:     "series",
		SeriesName:    "Andor",
		SeasonNumber:  1,
		EpisodeNumber: 3,
		Year:          2022,
	}, 1, []string{"deadbeef"})

	var missing []string
	title, mt := resolveMetadataForDashboard(fullKey, xcURL, nil, &missing)
	if title != "Andor · S01E03" || mt != "series" || len(missing) != 0 {
		t.Fatalf("expected persisted Direct-XC metadata resolution, got title=%q mt=%q missing=%v", title, mt, missing)
	}

	// 2. Active FileCacheState inline hint resolves on dashboard snapshot
	activeURL := "http://xc.example.com/movie/alice/secret/789.mkv"
	ak, aext := getCacheKeyAndExt(activeURL)
	activeKey := ak + aext
	GlobalVODMetadataCache.SetByCacheKey(activeKey, VODMetadata{
		Title:     "Heat (1995)",
		MediaType: "movie",
		Year:      1995,
	})
	fs := &FileCacheState{
		Key:              activeKey,
		URL:              activeURL,
		TotalSize:        10000,
		RangeSet:         NewRangeSet(),
		DiskRangeSet:     NewRangeSet(),
		Clients:          map[string]chan struct{}{"c1": make(chan struct{}, 1)},
		Starving:         make(map[string]int64),
		StarvingSince:    make(map[string]time.Time),
		DiskMaterialized: true,
		TargetTier:       TierDisk,
		UpstreamStatus:   "Downloading",
	}
	fs.RangeSet.Add(0, 1024)
	GlobalRegistry.Files[activeKey] = fs

	snap := collectDashboardSnapshot()
	if len(snap.ActiveFiles) != 1 || snap.ActiveFiles[0].Title != "Heat (1995)" || snap.ActiveFiles[0].MediaType != "movie" {
		t.Fatalf("expected dashboard snapshot to resolve Direct-XC movie title, got %+v", snap.ActiveFiles)
	}
}
