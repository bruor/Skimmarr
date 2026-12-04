package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"
)

const (
	vodMetadataMaxEntries      = 2048
	vodMetadataBatchMaxItems   = 50
	vodMetadataMissTTL         = 5 * time.Minute
	vodMetadataEndpointBackoff = 10 * time.Minute
	vodMetadataHTTPTimeout     = 3 * time.Second
)

// VODMetadata describes human-friendly title metadata resolved asynchronously
// from Dispatcharr's Skimmarr plugin endpoint.
type VODMetadata struct {
	Title         string `json:"title"`
	MediaType     string `json:"media_type"`
	SeriesName    string `json:"series_name,omitempty"`
	EpisodeName   string `json:"episode_name,omitempty"`
	SeasonNumber  int    `json:"season_number,omitempty"`
	EpisodeNumber int    `json:"episode_number,omitempty"`
	Year          int    `json:"year,omitempty"`
}

type vodMetadataResponse struct {
	Status string                 `json:"status"`
	Items  map[string]VODMetadata `json:"items"`
}

// VODMetadataCache maintains a non-blocking, bounded in-memory cache of
// Dispatcharr VOD titles keyed by "<type>:<uuid>".
type VODMetadataCache struct {
	mu                       sync.Mutex
	entries                  map[string]VODMetadata
	missedUntil              map[string]time.Time
	inFlight                 map[string]bool
	endpointUnavailableUntil time.Time
	httpClient               *http.Client
	baseURLOverride          string
}

var GlobalVODMetadataCache = NewVODMetadataCache()

// NewVODMetadataCache creates a ready-to-use VODMetadataCache.
func NewVODMetadataCache() *VODMetadataCache {
	return &VODMetadataCache{
		entries:     make(map[string]VODMetadata),
		missedUntil: make(map[string]time.Time),
		inFlight:    make(map[string]bool),
		httpClient:  &http.Client{Timeout: vodMetadataHTTPTimeout},
	}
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

// inferFallbackMediaType derives "movie" or "series" from a URL path when
// enriched metadata is not available.
func inferFallbackMediaType(rawURL string) string {
	if cType, _, _, ok := parseDispatcharrVODItem(rawURL); ok {
		if cType == "episode" {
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

// Lookup returns cached metadata for a Dispatcharr VOD URL without blocking.
func (c *VODMetadataCache) Lookup(rawURL string) (VODMetadata, bool) {
	if c == nil {
		return VODMetadata{}, false
	}
	_, _, itemKey, ok := parseDispatcharrVODItem(rawURL)
	if !ok {
		return VODMetadata{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	meta, found := c.entries[itemKey]
	return meta, found
}

func (c *VODMetadataCache) resolveBaseURL(urls []string) string {
	if c.baseURLOverride != "" {
		return strings.TrimRight(c.baseURLOverride, "/")
	}
	if GlobalPrehydrationManager != nil {
		if base := GlobalPrehydrationManager.getEffectiveDispatcharrURL(); base != "" {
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

// EnqueueMissing schedules a background lookup for any Dispatcharr VOD URLs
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
		_, _, itemKey, ok := parseDispatcharrVODItem(raw)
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
		if resolvedAny && GlobalLogBroker != nil {
			go GlobalLogBroker.BroadcastStateUpdate()
		}
	}()
}

func (c *VODMetadataCache) clearInFlight(batch []string) {
	c.mu.Lock()
	for _, k := range batch {
		delete(c.inFlight, k)
	}
	c.mu.Unlock()
}

func (c *VODMetadataCache) fetchBatch(baseURL string, batch []string) bool {
	defer c.clearInFlight(batch)

	if baseURL == "" || len(batch) == 0 {
		return false
	}

	endpoint := fmt.Sprintf("%s/plugins/skimmarr/vod-metadata?items=%s", baseURL, url.QueryEscape(strings.Join(batch, ",")))
	ctx, cancel := context.WithTimeout(context.Background(), vodMetadataHTTPTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false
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
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode >= 500 {
		c.mu.Lock()
		c.endpointUnavailableUntil = time.Now().Add(vodMetadataEndpointBackoff)
		c.mu.Unlock()
		return false
	}
	if resp.StatusCode != http.StatusOK {
		c.mu.Lock()
		until := time.Now().Add(vodMetadataMissTTL)
		for _, k := range batch {
			c.missedUntil[k] = until
		}
		c.mu.Unlock()
		return false
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return false
	}

	var parsed vodMetadataResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return false
	}

	now := time.Now()
	missUntil := now.Add(vodMetadataMissTTL)
	resolvedCount := 0

	c.mu.Lock()
	c.endpointUnavailableUntil = time.Time{}
	for _, k := range batch {
		if item, ok := parsed.Items[k]; ok && strings.TrimSpace(item.Title) != "" {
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
			resolvedCount++
		} else {
			c.missedUntil[k] = missUntil
		}
	}
	c.mu.Unlock()

	return resolvedCount > 0
}
