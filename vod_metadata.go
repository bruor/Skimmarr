package main

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	vodMetadataMaxEntries      = 4096
	vodMetadataBatchMaxItems   = 50
	vodMetadataMissTTL         = 5 * time.Minute
	vodMetadataEndpointBackoff = 10 * time.Minute
	vodMetadataHTTPTimeout     = 8 * time.Second
)

// EpisodeCoord represents a parsed season/episode coordinate from ?next_ep=.
type EpisodeCoord struct {
	Season  int
	Episode int
}

// VODMetadata describes human-friendly title and catalog metadata resolved via
// inline /stream query params or asynchronously from Dispatcharr's Skimmarr plugin.
type VODMetadata struct {
	Title          string `json:"title,omitempty"`
	MediaType      string `json:"media_type,omitempty"`
	SeriesID       string `json:"series_id,omitempty"`
	SeriesName     string `json:"series_name,omitempty"`
	EpisodeName    string `json:"episode_name,omitempty"`
	SeasonNumber   int    `json:"season_number,omitempty"`
	EpisodeNumber  int    `json:"episode_number,omitempty"`
	Year           int    `json:"year,omitempty"`
	AirDate        string `json:"air_date,omitempty"`
	DurationSecs   int    `json:"duration_secs,omitempty"`
	Genre          string `json:"genre,omitempty"`
	Quality        string `json:"quality,omitempty"`
	Rating               string `json:"rating,omitempty"`
	CatalogAddedAt       int64  `json:"catalog_added_at,omitempty"`
	AuthoritativeCatalog bool   `json:"-"`
}

type vodMetadataResponse struct {
	Status string                 `json:"status"`
	Items  map[string]VODMetadata `json:"items"`
}

// VODMetadataCache maintains a non-blocking, bounded in-memory cache of
// Dispatcharr VOD titles keyed by "<type>:<uuid>" and inline hints keyed by cache key.
type VODMetadataCache struct {
	mu                       sync.Mutex
	entries                  map[string]VODMetadata
	byCacheKey               map[string]VODMetadata
	missedUntil              map[string]time.Time
	inFlight                 map[string]bool
	endpointUnavailableUntil time.Time
	httpClient               *http.Client
	baseURLOverride          string
	app                      atomic.Pointer[App]
}

// BindApp wires this VODMetadataCache to an owning App runtime.
func (c *VODMetadataCache) BindApp(app *App) {
	if c == nil {
		return
	}
	c.app.Store(app)
}

func (c *VODMetadataCache) runtimeApp() *App {
	if c == nil {
		return nil
	}
	return c.app.Load()
}

// NewVODMetadataCache creates a ready-to-use VODMetadataCache.
func NewVODMetadataCache() *VODMetadataCache {
	return &VODMetadataCache{
		entries:     make(map[string]VODMetadata),
		byCacheKey:  make(map[string]VODMetadata),
		missedUntil: make(map[string]time.Time),
		inFlight:    make(map[string]bool),
		httpClient:  &http.Client{Timeout: vodMetadataHTTPTimeout},
	}
}

func sanitizeMetaString(raw string, maxRunes int) string {
	if raw == "" || maxRunes <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
	}
	cleaned := strings.TrimSpace(b.String())
	if cleaned == "" {
		return ""
	}
	runes := []rune(cleaned)
	if len(runes) > maxRunes {
		cleaned = strings.TrimSpace(string(runes[:maxRunes]))
	}
	return cleaned
}

func normalizeMediaType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "movie", "movies":
		return "movie"
	case "series", "episode", "show", "tv":
		return "series"
	default:
		return ""
	}
}

func sanitizeAirDate(raw string) string {
	clean := sanitizeMetaString(raw, 16)
	if len(clean) >= 10 {
		clean = clean[:10]
	}
	if len(clean) != 10 {
		return ""
	}
	if _, err := time.Parse("2006-01-02", clean); err != nil {
		return ""
	}
	return clean
}

// HasAnyMetadata reports whether m holds at least one non-empty metadata field.
func HasAnyMetadata(m VODMetadata) bool {
	return m.Title != "" ||
		m.MediaType != "" ||
		m.SeriesID != "" ||
		m.SeriesName != "" ||
		m.EpisodeName != "" ||
		m.SeasonNumber > 0 ||
		m.EpisodeNumber > 0 ||
		m.Year > 0 ||
		m.AirDate != "" ||
		m.DurationSecs > 0 ||
		m.Genre != "" ||
		m.Quality != "" ||
		m.Rating != "" ||
		m.CatalogAddedAt > 0
}

// HasRichMetadata reports whether m holds enriched catalog attributes beyond URL type inference.
func HasRichMetadata(m VODMetadata) bool {
	return m.Title != "" || m.SeriesName != "" || m.Year > 0 || m.AirDate != "" || m.DurationSecs > 0 || m.Genre != ""
}

// extractParenthesizedYear scans s for parenthesized 4-digit years like "(2022)"
// and returns the last valid year within [1880, maxYear]. Unparenthesized numbers
// in titles (e.g. "2001: A Space Odyssey" or "Blade Runner 2099") are ignored.
func extractParenthesizedYear(s string, maxYear int) int {
	if len(s) < 6 {
		return 0
	}
	lastYear := 0
	for i := 0; i <= len(s)-6; i++ {
		if s[i] != '(' || s[i+5] != ')' {
			continue
		}
		d1, d2, d3, d4 := s[i+1], s[i+2], s[i+3], s[i+4]
		if d1 < '0' || d1 > '9' || d2 < '0' || d2 > '9' || d3 < '0' || d3 > '9' || d4 < '0' || d4 > '9' {
			continue
		}
		y := int(d1-'0')*1000 + int(d2-'0')*100 + int(d3-'0')*10 + int(d4-'0')
		if y >= 1880 && y <= maxYear {
			lastYear = y
		}
	}
	return lastYear
}

// inferYearFromMetadata derives a release year when Year is unset, preferring
// AirDate YYYY, then parenthesized "(YYYY)" in SeriesName, then Title.
// EpisodeName is intentionally skipped so numeric episode names (e.g. "1984") are not misclassified.
func inferYearFromMetadata(m VODMetadata) int {
	maxYear := time.Now().UTC().Year() + 2
	if len(m.AirDate) >= 4 {
		if y, err := strconv.Atoi(m.AirDate[:4]); err == nil && y >= 1880 && y <= maxYear {
			return y
		}
	}
	if y := extractParenthesizedYear(m.SeriesName, maxYear); y > 0 {
		return y
	}
	return extractParenthesizedYear(m.Title, maxYear)
}

// FormatDisplayTitle returns a concise, consistent human-readable label for m.
func FormatDisplayTitle(m VODMetadata) string {
	if m.MediaType == "series" || m.SeriesName != "" {
		series := strings.TrimSpace(m.SeriesName)
		if series == "" {
			series = strings.TrimSpace(m.Title)
		}
		if series != "" && (m.SeasonNumber > 0 || m.EpisodeNumber > 0) {
			code := fmt.Sprintf("S%02dE%02d", m.SeasonNumber, m.EpisodeNumber)
			if strings.Contains(series, code) {
				return series
			}
			return fmt.Sprintf("%s · %s", series, code)
		}
		if series != "" && m.EpisodeName != "" && !strings.Contains(series, m.EpisodeName) {
			return fmt.Sprintf("%s · %s", series, m.EpisodeName)
		}
		if series != "" {
			return series
		}
		return strings.TrimSpace(m.Title)
	}

	title := strings.TrimSpace(m.Title)
	if title == "" {
		return ""
	}
	if m.Year > 0 {
		yearTag := fmt.Sprintf("(%d)", m.Year)
		if !strings.Contains(title, yearTag) {
			return fmt.Sprintf("%s %s", title, yearTag)
		}
	}
	return title
}

// MergeVODMetadata merges missing fields from incoming onto base without overwriting existing values.
func MergeVODMetadata(base, incoming VODMetadata) VODMetadata {
	out := base
	if out.MediaType == "" && incoming.MediaType != "" {
		out.MediaType = incoming.MediaType
	}
	if out.SeriesID == "" && incoming.SeriesID != "" {
		out.SeriesID = incoming.SeriesID
	}
	if out.SeriesName == "" && incoming.SeriesName != "" {
		out.SeriesName = incoming.SeriesName
	}
	if out.EpisodeName == "" && incoming.EpisodeName != "" {
		out.EpisodeName = incoming.EpisodeName
	}
	if out.SeasonNumber == 0 && incoming.SeasonNumber > 0 {
		out.SeasonNumber = incoming.SeasonNumber
	}
	if out.EpisodeNumber == 0 && incoming.EpisodeNumber > 0 {
		out.EpisodeNumber = incoming.EpisodeNumber
	}
	if out.Year == 0 && incoming.Year > 0 {
		out.Year = incoming.Year
	}
	if out.AirDate == "" && incoming.AirDate != "" {
		out.AirDate = incoming.AirDate
	}
	if out.DurationSecs == 0 && incoming.DurationSecs > 0 {
		out.DurationSecs = incoming.DurationSecs
	}
	if out.Genre == "" && incoming.Genre != "" {
		out.Genre = incoming.Genre
	}
	if out.Quality == "" && incoming.Quality != "" {
		out.Quality = incoming.Quality
	}
	if out.Rating == "" && incoming.Rating != "" {
		out.Rating = incoming.Rating
	}
	if out.CatalogAddedAt == 0 && incoming.CatalogAddedAt > 0 {
		out.CatalogAddedAt = incoming.CatalogAddedAt
	}
	if out.Title == "" && incoming.Title != "" {
		out.Title = incoming.Title
	}
	if out.Title == "" {
		out.Title = FormatDisplayTitle(out)
	}
	if out.Year == 0 {
		out.Year = inferYearFromMetadata(out)
	}
	return out
}

func parseEpisodeCoordToken(tok string) (EpisodeCoord, bool) {
	s := strings.ToLower(strings.TrimSpace(tok))
	if s == "" {
		return EpisodeCoord{}, false
	}
	if strings.HasPrefix(s, "s") {
		s = strings.TrimPrefix(s, "s")
		parts := strings.SplitN(s, "e", 2)
		if len(parts) != 2 {
			return EpisodeCoord{}, false
		}
		sn, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
		en, err2 := strconv.Atoi(strings.TrimSpace(parts[1]))
		if err1 != nil || err2 != nil || sn < 0 || sn > 999 || en < 0 || en > 9999 {
			return EpisodeCoord{}, false
		}
		return EpisodeCoord{Season: sn, Episode: en}, true
	}
	parts := strings.SplitN(s, "x", 2)
	if len(parts) != 2 {
		return EpisodeCoord{}, false
	}
	sn, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
	en, err2 := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err1 != nil || err2 != nil || sn < 0 || sn > 999 || en < 0 || en > 9999 {
		return EpisodeCoord{}, false
	}
	return EpisodeCoord{Season: sn, Episode: en}, true
}

// ParseRequestMetadataHints extracts and sanitizes optional flat VOD metadata
// query params passed to /stream or /u/.
func ParseRequestMetadataHints(q url.Values) (VODMetadata, []EpisodeCoord) {
	if len(q) == 0 {
		return VODMetadata{}, nil
	}

	var m VODMetadata
	if mt := normalizeMediaType(q.Get("media_type")); mt != "" {
		m.MediaType = mt
	} else if mt := normalizeMediaType(q.Get("type")); mt != "" {
		m.MediaType = mt
	}

	maxYear := time.Now().Year() + 2
	if rawYear := strings.TrimSpace(q.Get("year")); rawYear != "" {
		if y, err := strconv.Atoi(rawYear); err == nil && y >= 1880 && y <= maxYear {
			m.Year = y
		}
	}

	if rawSeason := strings.TrimSpace(q.Get("season")); rawSeason != "" {
		if sn, err := strconv.Atoi(rawSeason); err == nil && sn >= 0 && sn <= 999 {
			m.SeasonNumber = sn
		}
	}
	if rawEp := strings.TrimSpace(q.Get("episode")); rawEp != "" {
		if en, err := strconv.Atoi(rawEp); err == nil && en >= 0 && en <= 9999 {
			m.EpisodeNumber = en
		}
	}
	if m.MediaType == "" && (m.SeasonNumber > 0 || m.EpisodeNumber > 0) {
		m.MediaType = "series"
	}

	m.SeriesID = sanitizeMetaString(q.Get("series_id"), 64)
	m.SeriesName = sanitizeMetaString(q.Get("series_name"), 160)
	m.EpisodeName = sanitizeMetaString(q.Get("episode_name"), 160)
	m.Quality = strings.ToLower(sanitizeMetaString(q.Get("quality"), 24))
	m.Genre = sanitizeMetaString(q.Get("genre"), 128)
	m.Rating = sanitizeMetaString(q.Get("rating"), 24)
	m.AirDate = sanitizeAirDate(q.Get("air_date"))

	if rawDur := strings.TrimSpace(q.Get("duration_secs")); rawDur != "" {
		if d, err := strconv.Atoi(rawDur); err == nil && d > 0 && d <= 172800 {
			m.DurationSecs = d
		}
	} else if rawDur := strings.TrimSpace(q.Get("duration")); rawDur != "" {
		if d, err := strconv.Atoi(rawDur); err == nil && d > 0 && d <= 172800 {
			m.DurationSecs = d
		}
	}

	rawAdded := strings.TrimSpace(q.Get("catalog_added_at"))
	if rawAdded == "" {
		rawAdded = strings.TrimSpace(q.Get("catalog_added"))
	}
	if rawAdded != "" {
		if ts, err := strconv.ParseInt(rawAdded, 10, 64); err == nil && ts > 0 {
			if ts > 1_000_000_000_000 {
				ts /= 1000
			}
			m.CatalogAddedAt = ts
		}
	}

	rawTitle := sanitizeMetaString(q.Get("title"), 160)
	if m.MediaType == "series" {
		if m.SeriesName == "" && rawTitle != "" {
			if m.SeasonNumber > 0 || m.EpisodeNumber > 0 {
				code := fmt.Sprintf("S%02dE%02d", m.SeasonNumber, m.EpisodeNumber)
				if !strings.Contains(rawTitle, code) {
					m.SeriesName = rawTitle
				}
			} else {
				m.SeriesName = rawTitle
			}
		}
		m.Title = rawTitle
		if formatted := FormatDisplayTitle(m); formatted != "" {
			m.Title = formatted
		}
	} else {
		m.Title = rawTitle
		if formatted := FormatDisplayTitle(m); formatted != "" {
			m.Title = formatted
		}
	}
	if m.Year == 0 {
		m.Year = inferYearFromMetadata(m)
	}

	var nextEps []EpisodeCoord
	for _, rawNext := range q["next_ep"] {
		for _, tok := range strings.Split(rawNext, ",") {
			if coord, ok := parseEpisodeCoordToken(tok); ok {
				nextEps = append(nextEps, coord)
			}
		}
	}

	return m, nextEps
}

// BuildNextEpisodeMetadata derives episode metadata for a sequential next_url prehydration
// by inheriting parent series attributes and applying the episode coordinate when provided.
func BuildNextEpisodeMetadata(parent VODMetadata, coord *EpisodeCoord) VODMetadata {
	if !HasAnyMetadata(parent) && coord == nil {
		return VODMetadata{}
	}
	out := VODMetadata{
		MediaType:      "series",
		SeriesID:       parent.SeriesID,
		SeriesName:     parent.SeriesName,
		Year:           parent.Year,
		Genre:          parent.Genre,
		Quality:        parent.Quality,
		Rating:         parent.Rating,
		CatalogAddedAt: parent.CatalogAddedAt,
	}
	if out.SeriesName == "" {
		out.SeriesName = parent.Title
	}
	if coord != nil {
		out.SeasonNumber = coord.Season
		out.EpisodeNumber = coord.Episode
	} else if parent.SeasonNumber > 0 || parent.EpisodeNumber > 0 {
		out.SeasonNumber = parent.SeasonNumber
		out.EpisodeNumber = parent.EpisodeNumber + 1
	}
	out.Title = FormatDisplayTitle(out)
	if out.Year == 0 {
		out.Year = inferYearFromMetadata(out)
	}
	return out
}

// ComputeViewerHash hashes (username, clientIP) into an 8-hex-char identifier
// for privacy-safe distinct-viewer counting.
func ComputeViewerHash(username, remoteAddr string) string {
	u := strings.ToLower(strings.TrimSpace(username))
	ip := strings.ToLower(strings.TrimSpace(getIPOnly(remoteAddr)))
	if ip == "internal" {
		ip = ""
	}
	if u == "" && ip == "" {
		return ""
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(u + "|" + ip))
	return fmt.Sprintf("%08x", h.Sum32())
}

// parseDispatcharrVODItem extracts ("movie"|"episode", uuid, "type:uuid", true)
// from a canonical Dispatcharr /proxy/vod/<type>/<uuid> URL or path.
func parseDispatcharrVODItem(rawURL string) (contentType, itemUUID, itemKey string, ok bool) {
	if rawURL == "" {
		return "", "", "", false
	}
	pathStr := rawURL
	if parsed, err := url.Parse(rawURL); err == nil && parsed.Path != "" {
		pathStr = parsed.Path
	}
	const marker = "/proxy/vod/"
	idx := strings.Index(pathStr, marker)
	if idx == -1 {
		return "", "", "", false
	}
	rest := strings.Trim(pathStr[idx+len(marker):], "/")
	parts := strings.Split(rest, "/")
	if len(parts) < 2 {
		return "", "", "", false
	}
	cType := strings.ToLower(strings.TrimSpace(parts[0]))
	if cType != "movie" && cType != "episode" {
		return "", "", "", false
	}
	rawID := strings.TrimSpace(parts[1])
	if ext := path.Ext(rawID); ext != "" {
		rawID = strings.TrimSuffix(rawID, ext)
	}
	if rawID == "" {
		return "", "", "", false
	}
	normID := strings.ToLower(rawID)
	return cType, normID, cType + ":" + normID, true
}

// parseXCVODItem extracts ("movie"|"series", streamID, "xc_movie:<id>"|"xc_episode:<id>", true)
// from Xtream Codes playback URLs (/movie/<user>/<pass>/<id>.ext or /series/<user>/<pass>/<id>.ext).
// Credentials are stripped and never included in itemKey.
func parseXCVODItem(rawURL string) (contentType, itemID, itemKey string, ok bool) {
	if rawURL == "" {
		return "", "", "", false
	}
	pathStr := rawURL
	if parsed, err := url.Parse(rawURL); err == nil && parsed.Path != "" {
		pathStr = parsed.Path
	}
	parts := strings.Split(strings.Trim(pathStr, "/"), "/")
	if len(parts) < 4 {
		return "", "", "", false
	}
	for i := 0; i <= len(parts)-4; i++ {
		seg := strings.ToLower(strings.TrimSpace(parts[i]))
		var cType, prefix string
		switch seg {
		case "movie", "movies":
			cType = "movie"
			prefix = "xc_movie"
		case "series", "episode", "episodes":
			cType = "series"
			prefix = "xc_episode"
		default:
			continue
		}
		if i+3 != len(parts)-1 {
			continue
		}
		rawID := strings.TrimSpace(parts[i+3])
		if ext := path.Ext(rawID); ext != "" {
			rawID = strings.TrimSuffix(rawID, ext)
		}
		if rawID == "" || strings.ContainsAny(rawID, "?#") {
			return "", "", "", false
		}
		normID := strings.ToLower(rawID)
		return cType, normID, prefix + ":" + normID, true
	}
	return "", "", "", false
}

// parseLookupVODItem extracts the metadata lookup itemKey from either canonical
// Dispatcharr /proxy/vod/<type>/<uuid> URLs or XC /<movie|series>/<user>/<pass>/<id> URLs.
func parseLookupVODItem(rawURL string) (contentType, itemID, itemKey string, ok bool) {
	if cType, itemUUID, itemKey, found := parseDispatcharrVODItem(rawURL); found {
		return cType, itemUUID, itemKey, true
	}
	return parseXCVODItem(rawURL)
}

// inferFallbackMediaType derives "movie" or "series" from a URL path when
// enriched metadata is not available.
func inferFallbackMediaType(rawURL string) string {
	if cType, _, _, ok := parseLookupVODItem(rawURL); ok {
		if cType == "episode" || cType == "series" {
			return "series"
		}
		return "movie"
	}
	lower := strings.ToLower(rawURL)
	if strings.Contains(lower, "/series/") || strings.Contains(lower, "/episode/") {
		return "series"
	}
	if strings.Contains(lower, "/movie/") || strings.Contains(lower, "/movies/") {
		return "movie"
	}
	return ""
}

// SetByCacheKey caches inline/persisted metadata for a canonical cache file key (e.g. "<md5>.mkv").
func (c *VODMetadataCache) SetByCacheKey(cacheKey string, meta VODMetadata) {
	if c == nil || cacheKey == "" || !HasAnyMetadata(meta) {
		return
	}
	c.mu.Lock()
	if c.byCacheKey == nil {
		c.byCacheKey = make(map[string]VODMetadata)
	}
	if existing, ok := c.byCacheKey[cacheKey]; ok {
		c.byCacheKey[cacheKey] = MergeVODMetadata(existing, meta)
		c.mu.Unlock()
		return
	}
	if len(c.byCacheKey) >= vodMetadataMaxEntries {
		for oldKey := range c.byCacheKey {
			delete(c.byCacheKey, oldKey)
			if len(c.byCacheKey) < vodMetadataMaxEntries {
				break
			}
		}
	}
	c.byCacheKey[cacheKey] = meta
	c.mu.Unlock()
}

// Lookup returns cached metadata for a Dispatcharr or XC VOD URL without blocking.
func (c *VODMetadataCache) Lookup(rawURL string) (VODMetadata, bool) {
	if c == nil {
		return VODMetadata{}, false
	}
	_, _, itemKey, ok := parseLookupVODItem(rawURL)
	if !ok {
		return VODMetadata{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	meta, found := c.entries[itemKey]
	return meta, found
}

// LookupByKeyOrURL resolves cached metadata from either cacheKey (inline hints)
// or Dispatcharr's <type>:<uuid> / xc_<type>:<id> cache, merging both when present.
func (c *VODMetadataCache) LookupByKeyOrURL(cacheKey, rawURL string) (VODMetadata, bool) {
	if c == nil {
		return VODMetadata{}, false
	}
	_, _, itemKey, hasItem := parseLookupVODItem(rawURL)

	c.mu.Lock()
	var merged VODMetadata
	var found bool
	if cacheKey != "" && c.byCacheKey != nil {
		if m, ok := c.byCacheKey[cacheKey]; ok {
			merged = m
			found = true
		}
	}
	if hasItem && c.entries != nil {
		if m, ok := c.entries[itemKey]; ok {
			if found {
				merged = MergeVODMetadata(merged, m)
			} else {
				merged = m
				found = true
			}
		}
	}
	c.mu.Unlock()
	return merged, found
}

func (c *VODMetadataCache) resolveBaseURL(urls []string) string {
	if c != nil && c.baseURLOverride != "" {
		return strings.TrimRight(c.baseURLOverride, "/")
	}
	// Check runtime config directly first so startup backfill before prehydration startup still resolves DISPATCHARR_URL.
	app := c.runtimeApp()
	if cfg := app.runtimeConfig(); cfg != nil {
		if explicit := strings.TrimRight(strings.TrimSpace(cfg.GetDispatcharrURL()), "/"); explicit != "" {
			return explicit
		}
	}
	if pm := app.runtimePrehydration(); pm != nil {
		if base := pm.getEffectiveDispatcharrURL(); base != "" {
			return strings.TrimRight(base, "/")
		}
	}
	for _, raw := range urls {
		if _, _, _, ok := parseDispatcharrVODItem(raw); !ok {
			continue
		}
		if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
			return fmt.Sprintf("%s://%s", u.Scheme, u.Host)
		}
	}
	return ""
}

// ResetBackoff clears cached endpoint and per-item negative lookup TTLs for manual retries.
func (c *VODMetadataCache) ResetBackoff() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.endpointUnavailableUntil = time.Time{}
	c.missedUntil = make(map[string]time.Time)
	c.mu.Unlock()
}

// ResetForForceRefresh clears backoff, miss TTLs, and cached catalog entries so a
// forced rescan re-queries Dispatcharr for authoritative metadata updates.
func (c *VODMetadataCache) ResetForForceRefresh() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.endpointUnavailableUntil = time.Time{}
	c.missedUntil = make(map[string]time.Time)
	c.entries = make(map[string]VODMetadata)
	c.mu.Unlock()
}

// EndpointBackedOff reports whether Dispatcharr metadata lookups are currently in backoff.
func (c *VODMetadataCache) EndpointBackedOff() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	backed := time.Now().Before(c.endpointUnavailableUntil)
	c.mu.Unlock()
	return backed
}

// EnqueueMissing schedules a background lookup for any Dispatcharr or XC VOD URLs
// not yet present in cache or currently backed off.
func (c *VODMetadataCache) EnqueueMissing(urls []string) {
	if c == nil || len(urls) == 0 {
		return
	}
	baseURL := c.resolveBaseURL(urls)
	if baseURL == "" {
		return
	}

	now := time.Now()
	c.mu.Lock()
	if now.Before(c.endpointUnavailableUntil) {
		c.mu.Unlock()
		return
	}

	seen := make(map[string]bool)
	var toFetch []string
	for _, raw := range urls {
		_, _, itemKey, ok := parseLookupVODItem(raw)
		if !ok || seen[itemKey] {
			continue
		}
		seen[itemKey] = true
		if _, found := c.entries[itemKey]; found {
			continue
		}
		if c.inFlight[itemKey] {
			continue
		}
		if until, missed := c.missedUntil[itemKey]; missed && now.Before(until) {
			continue
		}
		c.inFlight[itemKey] = true
		toFetch = append(toFetch, itemKey)
	}
	c.mu.Unlock()

	if len(toFetch) == 0 {
		return
	}

	go func() {
		resolvedAny := false
		for start := 0; start < len(toFetch); start += vodMetadataBatchMaxItems {
			end := start + vodMetadataBatchMaxItems
			if end > len(toFetch) {
				end = len(toFetch)
			}
			if c.fetchBatch(baseURL, toFetch[start:end]) {
				resolvedAny = true
			}
		}
		if resolvedAny {
			c.runtimeApp().notifyStateUpdate()
		}
	}()
}

// FetchAndApplyBatch synchronously fetches Dispatcharr metadata for itemToCacheKeys
// (honoring endpoint/miss backoffs) and applies resolved metadata to idx.
func (c *VODMetadataCache) FetchAndApplyBatch(baseURL string, itemToCacheKeys map[string][]string, idx *CacheIndex) int {
	if c == nil || len(itemToCacheKeys) == 0 {
		return 0
	}
	now := time.Now()
	c.mu.Lock()
	if baseURL == "" {
		baseURL = c.baseURLOverride
	}
	if baseURL == "" || now.Before(c.endpointUnavailableUntil) {
		c.mu.Unlock()
		return 0
	}

	var batch []string
	resolvedFromMem := make(map[string]VODMetadata)
	for itemKey := range itemToCacheKeys {
		if m, found := c.entries[itemKey]; found {
			resolvedFromMem[itemKey] = m
			continue
		}
		if c.inFlight[itemKey] {
			continue
		}
		if until, missed := c.missedUntil[itemKey]; missed && now.Before(until) {
			continue
		}
		c.inFlight[itemKey] = true
		batch = append(batch, itemKey)
		if len(batch) >= vodMetadataBatchMaxItems {
			break
		}
	}
	c.mu.Unlock()

	applied := 0
	if idx != nil && len(resolvedFromMem) > 0 {
		for itemKey, m := range resolvedFromMem {
			for _, ck := range itemToCacheKeys[itemKey] {
				if idx.ApplyMetadata(ck, m, true) {
					applied++
				}
			}
		}
	}

	if len(batch) > 0 {
		resolvedMap := c.fetchBatchItems(baseURL, batch)
		if idx != nil && len(resolvedMap) > 0 {
			for itemKey, m := range resolvedMap {
				for _, ck := range itemToCacheKeys[itemKey] {
					if idx.ApplyMetadata(ck, m, true) {
						applied++
					}
				}
			}
		}
	}

	if applied > 0 && idx != nil {
		_ = idx.Flush()
	}
	return applied
}

func (c *VODMetadataCache) clearInFlight(batch []string) {
	c.mu.Lock()
	for _, k := range batch {
		delete(c.inFlight, k)
	}
	c.mu.Unlock()
}

func (c *VODMetadataCache) fetchBatch(baseURL string, batch []string) bool {
	resolved := c.fetchBatchItems(baseURL, batch)
	if len(resolved) > 0 {
		if idx := c.runtimeApp().runtimeCacheIndex(); idx != nil {
			idx.ApplyMetadataByDispatcharrItems(resolved)
		}
		return true
	}
	return false
}

func (c *VODMetadataCache) fetchBatchItems(baseURL string, batch []string) map[string]VODMetadata {
	defer c.clearInFlight(batch)

	if baseURL == "" || len(batch) == 0 {
		return nil
	}

	endpoint := fmt.Sprintf("%s/plugins/skimmarr/vod-metadata?items=%s", baseURL, url.QueryEscape(strings.Join(batch, ",")))
	ctx, cancel := context.WithTimeout(context.Background(), vodMetadataHTTPTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil
	}

	client := c.httpClient
	if client == nil {
		client = &http.Client{Timeout: vodMetadataHTTPTimeout}
	}

	resp, err := client.Do(req)
	if err != nil {
		c.mu.Lock()
		c.endpointUnavailableUntil = time.Now().Add(vodMetadataEndpointBackoff)
		c.mu.Unlock()
		log.Printf("[VODMetadata] Dispatcharr lookup failed (%v); backing off %s", err, vodMetadataEndpointBackoff)
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode >= 500 {
		c.mu.Lock()
		c.endpointUnavailableUntil = time.Now().Add(vodMetadataEndpointBackoff)
		c.mu.Unlock()
		log.Printf("[VODMetadata] Dispatcharr endpoint %s returned HTTP %d; backing off %s", baseURL, resp.StatusCode, vodMetadataEndpointBackoff)
		return nil
	}
	if resp.StatusCode != http.StatusOK {
		c.mu.Lock()
		until := time.Now().Add(vodMetadataMissTTL)
		for _, k := range batch {
			c.missedUntil[k] = until
		}
		c.mu.Unlock()
		log.Printf("[VODMetadata] Dispatcharr endpoint %s returned HTTP %d", baseURL, resp.StatusCode)
		return nil
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return nil
	}

	var parsed vodMetadataResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil
	}

	now := time.Now()
	missUntil := now.Add(vodMetadataMissTTL)
	resolved := make(map[string]VODMetadata)

	c.mu.Lock()
	c.endpointUnavailableUntil = time.Time{}
	for _, k := range batch {
		if item, ok := parsed.Items[k]; ok && strings.TrimSpace(item.Title) != "" {
			item.MediaType = normalizeMediaType(item.MediaType)
			item.Title = sanitizeMetaString(item.Title, 160)
			item.SeriesID = sanitizeMetaString(item.SeriesID, 64)
			item.SeriesName = sanitizeMetaString(item.SeriesName, 160)
			item.EpisodeName = sanitizeMetaString(item.EpisodeName, 160)
			item.Genre = sanitizeMetaString(item.Genre, 128)
			item.Quality = strings.ToLower(sanitizeMetaString(item.Quality, 24))
			item.Rating = sanitizeMetaString(item.Rating, 24)
			item.AirDate = sanitizeAirDate(item.AirDate)
			item.AuthoritativeCatalog = true
			if item.Year == 0 {
				item.Year = inferYearFromMetadata(item)
			}
			if len(c.entries) >= vodMetadataMaxEntries {
				for oldKey := range c.entries {
					delete(c.entries, oldKey)
					if len(c.entries) < vodMetadataMaxEntries {
						break
					}
				}
			}
			c.entries[k] = item
			delete(c.missedUntil, k)
			resolved[k] = item
		} else {
			c.missedUntil[k] = missUntil
		}
	}
	c.mu.Unlock()

	return resolved
}
