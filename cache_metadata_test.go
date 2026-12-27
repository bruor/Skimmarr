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
	app := newBareTestApp(t)
	stateDir := app.Config.GetStateDir()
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
	app.CacheIndex = idx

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
	app.VODMetadata = metaCache
	app.BindSubsystems()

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

	app.Registry.RegisterConnection("mr-1", &ClientConnection{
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
	app.Registry.MarkConnectionGraduated("mr-1")
	app.Registry.RegisterConnection("mr-2", &ClientConnection{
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
	app := newBareTestApp(t)
	idx := NewCacheIndex("")
	app.CacheIndex = idx
	app.BindSubsystems()

	xcURL := "http://xc.example.com/series/alice/secret/456.mp4"
	k, ext := getCacheKeyAndExt(xcURL)
	fullKey := k + ext

	// 1. Persisted metadata in CacheIndex resolves even when app.VODMetadata is empty
	idx.RecordCommitWithContext(fullKey, FileMeta{URL: xcURL, TotalSize: 5000, Completed: true}, IndexTierDisk, "live", VODMetadata{
		Title:         "Andor · S01E03",
		MediaType:     "series",
		SeriesName:    "Andor",
		SeasonNumber:  1,
		EpisodeNumber: 3,
		Year:          2022,
	}, 1, []string{"deadbeef"})

	var missing []string
	title, mt := resolveMetadataForDashboardWith(app.VODMetadata, app.CacheIndex, fullKey, xcURL, nil, &missing)
	if title != "Andor · S01E03" || mt != "series" || len(missing) != 0 {
		t.Fatalf("expected persisted Direct-XC metadata resolution, got title=%q mt=%q missing=%v", title, mt, missing)
	}

	// 2. Active FileCacheState inline hint resolves on dashboard snapshot
	activeURL := "http://xc.example.com/movie/alice/secret/789.mkv"
	ak, aext := getCacheKeyAndExt(activeURL)
	activeKey := ak + aext
	app.VODMetadata.SetByCacheKey(activeKey, VODMetadata{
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
	fs.BindApp(app)
	fs.RangeSet.Add(0, 1024)
	app.Registry.Files[activeKey] = fs

	snap := app.collectDashboardSnapshot()
	if len(snap.ActiveFiles) != 1 || snap.ActiveFiles[0].Title != "Heat (1995)" || snap.ActiveFiles[0].MediaType != "movie" {
		t.Fatalf("expected dashboard snapshot to resolve Direct-XC movie title, got %+v", snap.ActiveFiles)
	}
}

func TestVODMetadata_StartupBaseURLAndXCParsing(t *testing.T) {
	app := newBareTestApp(t, func(c *Config) {
		c.DispatcharrURL = "http://dispatcharr.local:9191/"
	})
	app.Prehydration = nil

	mc := NewVODMetadataCache()
	mc.BindApp(app)
	gotBase := mc.resolveBaseURL([]string{"http://xc.provider/movie/user123/secretpass/999.mkv"})
	if gotBase != "http://dispatcharr.local:9191" {
		t.Fatalf("expected resolveBaseURL to honor DISPATCHARR_URL with nil Prehydration, got %q", gotBase)
	}

	cType, id, key, ok := parseLookupVODItem("http://xc.example/movie/userSecret/passSecret/54321.mkv?token=abc")
	if !ok || cType != "movie" || id != "54321" || key != "xc_movie:54321" {
		t.Fatalf("unexpected parseLookupVODItem XC movie: ok=%v type=%q id=%q key=%q", ok, cType, id, key)
	}
	if strings.Contains(key, "userSecret") || strings.Contains(key, "passSecret") {
		t.Fatalf("itemKey must not expose XC credentials: %q", key)
	}

	cTypeS, idS, keyS, okS := parseLookupVODItem("http://xc.example/series/userSecret/passSecret/88811.mp4")
	if !okS || cTypeS != "series" || idS != "88811" || keyS != "xc_episode:88811" {
		t.Fatalf("unexpected parseLookupVODItem XC series: ok=%v type=%q id=%q key=%q", okS, cTypeS, idS, keyS)
	}

	cTypeDP, _, keyDP, okDP := parseLookupVODItem("http://dp:9191/proxy/vod/episode/33333333-3333-3333-3333-333333333333")
	if !okDP || cTypeDP != "episode" || keyDP != "episode:33333333-3333-3333-3333-333333333333" {
		t.Fatalf("unexpected Dispatcharr lookup item: ok=%v type=%q key=%q", okDP, cTypeDP, keyDP)
	}
}

func TestCacheIndex_BackfillHydratesMissingURLsMultiBatchAndEndpoint(t *testing.T) {
	app := newBareTestApp(t)
	cacheDir := app.Config.GetCacheDir()
	stateDir := app.Config.GetStateDir()

	// Write a cached local file + sidecar .json for missing-URL hydration test
	missingURLKey := "hydrated_item.mkv"
	missingTargetURL := "http://xc.example/movie/user/secret/777001.mkv"
	if err := os.WriteFile(filepath.Join(cacheDir, missingURLKey), []byte("data"), 0644); err != nil {
		t.Fatal(err)
	}
	sidecarBytes, _ := json.Marshal(FileMeta{URL: missingTargetURL, TotalSize: 4, Completed: true})
	if err := os.WriteFile(filepath.Join(cacheDir, missingURLKey+".json"), sidecarBytes, 0644); err != nil {
		t.Fatal(err)
	}

	idx := NewCacheIndex(filepath.Join(stateDir, "cache_index.json"))
	app.CacheIndex = idx

	idx.mu.Lock()
	// Entry 0: missing URL (will hydrate from storage.Stat -> xc_movie:777001)
	idx.entries[missingURLKey] = &CacheIndexEntry{
		Key:  missingURLKey,
		Tier: IndexTierDisk,
		Size: 4,
	}
	// Entries 1..74: mix of Dispatcharr episode UUIDs and XC series IDs (> 50 batch size)
	for i := 1; i <= 74; i++ {
		itemKey := "xc_episode:" + strconv.Itoa(9000+i)
		rawURL := "http://xc.example/series/u/p/" + strconv.Itoa(9000+i) + ".mkv"
		k := "item_" + strconv.Itoa(i) + ".mkv"
		if i%2 == 0 {
			uuidStr := "44444444-4444-4444-4444-" + strings.Repeat("0", 12-len(strconv.Itoa(i))) + strconv.Itoa(i)
			itemKey = "episode:" + uuidStr
			rawURL = "http://dp:9191/proxy/vod/episode/" + uuidStr
		}
		_ = itemKey
		idx.entries[k] = &CacheIndexEntry{
			Key:  k,
			URL:  rawURL,
			Tier: IndexTierDisk,
			Size: 1000,
		}
	}
	idx.mu.Unlock()

	var batchCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		batchCalls.Add(1)
		rawItems := r.URL.Query().Get("items")
		respItems := make(map[string]VODMetadata)
		for _, part := range strings.Split(rawItems, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if part == "xc_movie:777001" {
				respItems[part] = VODMetadata{Title: "Hydrated XC Movie (2025)", MediaType: "movie", Year: 2025, DurationSecs: 5400}
			} else {
				respItems[part] = VODMetadata{Title: "Show " + part, MediaType: "series", SeriesName: "Show", SeasonNumber: 1, EpisodeNumber: 1, Year: 2024}
			}
		}
		_ = json.NewEncoder(w).Encode(vodMetadataResponse{Status: "ok", Items: respItems})
	}))
	defer srv.Close()

	app.Config.DispatcharrURL = srv.URL
	mc := NewVODMetadataCache()
	mc.mu.Lock()
	// Simulate earlier endpoint backoff before ?force=true retry
	mc.endpointUnavailableUntil = time.Now().Add(5 * time.Minute)
	mc.mu.Unlock()
	app.VODMetadata = mc
	app.BindSubsystems()

	req := httptest.NewRequest(http.MethodPost, "/api/cache/backfill-metadata?force=true", nil)
	rec := httptest.NewRecorder()
	app.handleAPICacheBackfillMetadata(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on backfill endpoint, got %d: %s", rec.Code, rec.Body.String())
	}

	var rep MetadataBackfillReport
	if err := json.Unmarshal(rec.Body.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.URLsHydrated != 1 {
		t.Fatalf("expected URLsHydrated=1, got %+v", rep)
	}
	if rep.MediaTypesInferred != 74 {
		t.Fatalf("expected MediaTypesInferred=74, got %+v", rep)
	}
	if rep.Enriched != 75 || rep.RemainingUnenriched != 0 {
		t.Fatalf("expected all 75 items enriched across multi-batch pass, got %+v", rep)
	}
	if batchCalls.Load() != 2 {
		t.Fatalf("expected 2 batched Dispatcharr calls (50 + 25), got %d", batchCalls.Load())
	}
	hydEnt, ok := idx.Get(missingURLKey)
	if !ok || !hydEnt.MetadataEnriched || hydEnt.URL != missingTargetURL || hydEnt.Title != "Hydrated XC Movie (2025)" {
		t.Fatalf("unexpected hydrated entry: %+v", hydEnt)
	}
}

func TestExtractParenthesizedYearAndBackfillOnLoad(t *testing.T) {
	cases := []struct {
		name string
		meta VODMetadata
		want int
	}{
		{
			name: "series title with paren year",
			meta: VODMetadata{Title: "Reacher (2022) · S02E01", SeriesName: "Reacher (2022)", MediaType: "series"},
			want: 2022,
		},
		{
			name: "numeric title plus trailing paren year",
			meta: VODMetadata{Title: "Blade Runner 2099 (2026) · S01E02", SeriesName: "Blade Runner 2099 (2026)", MediaType: "series"},
			want: 2026,
		},
		{
			name: "multiple parens takes last valid year",
			meta: VODMetadata{SeriesName: "Show (US) (2024)", Title: "Show (US) (2024) · S01E01", MediaType: "series"},
			want: 2024,
		},
		{
			name: "air_date takes precedence over series year",
			meta: VODMetadata{SeriesName: "Old Show (2015)", Title: "Old Show (2015) · S10E01", AirDate: "2025-11-02", MediaType: "series"},
			want: 2025,
		},
		{
			name: "unparenthesized title year ignored",
			meta: VODMetadata{Title: "2001: A Space Odyssey", MediaType: "movie"},
			want: 0,
		},
		{
			name: "out of range year ignored",
			meta: VODMetadata{Title: "Future Show (9999) · S01E01", EpisodeName: "1984", MediaType: "series"},
			want: 0,
		},
	}
	for _, tc := range cases {
		if got := inferYearFromMetadata(tc.meta); got != tc.want {
			t.Fatalf("%s: inferYearFromMetadata got %d, want %d", tc.name, got, tc.want)
		}
	}

	// Verify CacheIndex.Load() backfills missing ReleaseYear from persisted Title/SeriesName
	app := newBareTestApp(t)
	stateDir := app.Config.GetStateDir()
	idxPath := filepath.Join(stateDir, "cache_index.json")
	persisted := map[string]*CacheIndexEntry{
		"reacher_ep.mkv": {
			Key:              "reacher_ep.mkv",
			Title:            "Reacher (2022) · S02E01",
			SeriesName:       "Reacher (2022)",
			MediaType:        "series",
			Tier:             IndexTierS3,
			Size:             5000,
			CreatedAt:        1700000000,
			LastAccessed:     1700000100,
			MetadataEnriched: true,
		},
	}
	raw, _ := json.Marshal(persisted)
	if err := os.WriteFile(idxPath, raw, 0644); err != nil {
		t.Fatal(err)
	}
	idx := NewCacheIndex(idxPath)
	app.CacheIndex = idx
	app.BindSubsystems()
	if err := idx.Load(); err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	ent, ok := idx.Get("reacher_ep.mkv")
	if !ok || ent.ReleaseYear != 2022 {
		t.Fatalf("expected Load() to backfill ReleaseYear=2022, got %+v", ent)
	}

	// Verify BackfillMetadata infers ReleaseYear even for already-MetadataEnriched items
	idx.mu.Lock()
	idx.entries["jeopardy_ep.mkv"] = &CacheIndexEntry{
		Key:              "jeopardy_ep.mkv",
		Title:            "Pop Culture Jeopardy! (2024) · S01E39",
		MediaType:        "series",
		Tier:             IndexTierDisk,
		Size:             2000,
		MetadataEnriched: true,
	}
	idx.mu.Unlock()
	_ = idx.BackfillMetadata(context.Background(), nil, false)
	jep, ok := idx.Get("jeopardy_ep.mkv")
	if !ok || jep.ReleaseYear != 2024 {
		t.Fatalf("expected BackfillMetadata to backfill ReleaseYear=2024, got %+v", jep)
	}
}

func TestLoadExistingCacheCleansStaleJSONTmpFilesWithoutCountingThem(t *testing.T) {
	app := newBareTestApp(t)
	cacheDir := app.Config.GetCacheDir()

	validMedia := filepath.Join(cacheDir, "movie1.mkv")
	validMeta := filepath.Join(cacheDir, "movie1.mkv.json")
	if err := os.WriteFile(validMedia, make([]byte, 1000), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(validMeta, []byte(`{"completed":true}`), 0644); err != nil {
		t.Fatal(err)
	}

	staleTmpNames := []string{
		"abc123.mkv.json.tmp.12345",
		"orphan.mkv.json.tmp.99999",
		"s3_index.json.tmp.42",
		"cache_index.json.tmp.42",
	}
	for _, name := range staleTmpNames {
		if err := os.WriteFile(filepath.Join(cacheDir, name), []byte("partial"), 0644); err != nil {
			t.Fatal(err)
		}
	}

	app.Registry.LoadExistingCache()

	for _, name := range staleTmpNames {
		if _, err := os.Stat(filepath.Join(cacheDir, name)); !os.IsNotExist(err) {
			t.Fatalf("expected stale tmp file %s to be deleted, stat err=%v", name, err)
		}
	}
	if _, err := os.Stat(validMedia); err != nil {
		t.Fatalf("expected valid media file to remain: %v", err)
	}
	if _, err := os.Stat(validMeta); err != nil {
		t.Fatalf("expected valid metadata file to remain: %v", err)
	}
	if got := app.Registry.GetTotalSize(); got != 1000 {
		t.Fatalf("expected total cache size 1000 bytes, got %d", got)
	}
}

func TestAuthoritativeMetadataRescanClearsStaleCatalogAddedAndUpdatesAirDate(t *testing.T) {
	app := newBareTestApp(t)
	idx := NewCacheIndex(filepath.Join(app.Config.GetStateDir(), "cache_index.json"))
	app.CacheIndex = idx

	now := time.Now().UTC()
	staleAdded := now.Add(-24 * time.Hour).Unix()
	epURL := "http://dispatcharr:9191/proxy/vod/episode/aaaa1111-1111-1111-1111-111111111111"
	mvURL := "http://dispatcharr:9191/proxy/vod/movie/bbbb2222-2222-2222-2222-222222222222"

	idx.RecordCommitWithContext("frasier.mkv", FileMeta{URL: epURL, TotalSize: 1000, Completed: true}, IndexTierS3, "live", VODMetadata{
		Title:            "Frasier · S01E01",
		MediaType:        "series",
		Year:             1993,
		DurationSecs:     1380,
		CatalogAddedAt:   staleAdded,
	}, 0, nil)
	idx.RecordCommitWithContext("rocky.mkv", FileMeta{URL: mvURL, TotalSize: 5000, Completed: true}, IndexTierS3, "live", VODMetadata{
		Title:          "I Play Rocky (2026)",
		MediaType:      "movie",
		Year:           2026,
		DurationSecs:   7200,
		CatalogAddedAt: staleAdded,
	}, 0, nil)
	// Confirm non-authoritative ApplyMetadata never clears CatalogAddedAt.
	idx.ApplyMetadata("frasier.mkv", VODMetadata{Title: "Frasier · S01E01", MediaType: "series"}, true)
	if ent, ok := idx.Get("frasier.mkv"); !ok || ent.CatalogAddedAt != staleAdded {
		t.Fatalf("expected non-authoritative ApplyMetadata to preserve CatalogAddedAt, got %+v", ent)
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(vodMetadataResponse{
			Status: "ok",
			Items: map[string]VODMetadata{
				"episode:aaaa1111-1111-1111-1111-111111111111": {
					Title:        "Frasier · S01E01",
					MediaType:    "series",
					Year:         1993,
					DurationSecs: 1380,
					// CatalogAddedAt intentionally omitted (plugin v1.4.4 back-catalog omission).
				},
				"movie:bbbb2222-2222-2222-2222-222222222222": {
					Title:          "I Play Rocky (2026)",
					MediaType:      "movie",
					Year:           2026,
					AirDate:        "2026-11-06",
					DurationSecs:   7200,
					CatalogAddedAt: 1765800000,
				},
			},
		})
	}))
	defer srv.Close()

	app.Config.DispatcharrURL = srv.URL
	mc := NewVODMetadataCache()
	// Pre-populate stale in-memory entry to verify ?force=true clears mc.entries.
	mc.mu.Lock()
	mc.entries["episode:aaaa1111-1111-1111-1111-111111111111"] = VODMetadata{
		Title:          "Frasier · S01E01",
		MediaType:      "series",
		Year:           1993,
		DurationSecs:   1380,
		CatalogAddedAt: staleAdded,
	}
	mc.mu.Unlock()
	app.VODMetadata = mc
	app.BindSubsystems()

	req := httptest.NewRequest(http.MethodPost, "/api/cache/backfill-metadata?force=true", nil)
	rec := httptest.NewRecorder()
	app.handleAPICacheBackfillMetadata(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from backfill-metadata?force=true, got %d: %s", rec.Code, rec.Body.String())
	}
	if calls.Load() != 1 {
		t.Fatalf("expected ?force=true to bypass stale in-memory cache and call Dispatcharr once, got %d", calls.Load())
	}
	frasier, ok := idx.Get("frasier.mkv")
	if !ok || frasier.CatalogAddedAt != 0 {
		t.Fatalf("expected authoritative rescan to clear stale CatalogAddedAt on frasier.mkv, got %+v", frasier)
	}
	rocky, ok := idx.Get("rocky.mkv")
	if !ok || rocky.AirDate != "2026-11-06" || rocky.CatalogAddedAt != 1765800000 {
		t.Fatalf("expected authoritative rescan to update AirDate and CatalogAddedAt on rocky.mkv, got %+v", rocky)
	}
}
