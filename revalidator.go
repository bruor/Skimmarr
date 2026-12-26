package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type revalidateFlight struct {
	done  chan struct{}
	valid bool
	meta  *FileMeta
	err   error
}

var (
	revalidateFlightMu sync.Mutex
	revalidateFlights  = make(map[appFlightKey]*revalidateFlight)
)

func cloneFileMetaPtr(m *FileMeta) *FileMeta {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

func overlayMetaFromIndex(meta *FileMeta, entry *CacheIndexEntry, tier StorageTier) {
	if meta == nil || entry == nil {
		return
	}
	if tier == TierS3 {
		if entry.LastValidated > meta.LastValidated {
			meta.LastValidated = entry.LastValidated
		}
		if entry.ETag != "" {
			meta.ETag = entry.ETag
		}
		if entry.LastModified != "" {
			meta.LastModified = entry.LastModified
		}
	} else if meta.LastValidated == 0 && entry.LastValidated > 0 {
		// Local disk .json sidecar is authoritative for mutable local validations/tests;
		// only backfill LastValidated from CacheIndex when missing on disk.
		meta.LastValidated = entry.LastValidated
	}
	if meta.URL == "" && entry.URL != "" {
		meta.URL = entry.URL
	}
	if meta.TotalSize <= 0 && entry.Size > 0 {
		meta.TotalSize = entry.Size
	}
	if meta.ContentType == "" && entry.ContentType != "" {
		meta.ContentType = entry.ContentType
	}
	if meta.ETag == "" && entry.ETag != "" {
		meta.ETag = entry.ETag
	}
	if meta.LastModified == "" && entry.LastModified != "" {
		meta.LastModified = entry.LastModified
	}
}

var contentRangeRegex = regexp.MustCompile(`/(\d+)\s*$`)

// Revalidate checks if a cached VOD has expired and probes the origin using a's runtime dependencies.
func (a *App) Revalidate(key string, url string, playerHeader http.Header) (bool, error) {
	valid, _, err := revalidateWithMetaForApp(a, key, url, playerHeader, nil, "")
	return valid, err
}

func revalidateWithMetaForApp(app *App, key string, url string, playerHeader http.Header, prefetchedMeta *FileMeta, tier StorageTier) (bool, *FileMeta, error) {
	cfg := app.runtimeConfig()
	storage := app.runtimeStorage()
	filePath := filepath.Join(cfg.GetCacheDir(), key)
	metaPath := filePath + ".json"

	var meta FileMeta
	var found bool

	if prefetchedMeta != nil {
		meta = *prefetchedMeta
		found = true
	} else if storage != nil {
		if tsb, ok := storage.(TieredStatBackend); ok {
			sm, stier, exists, err := tsb.StatWithTier(context.Background(), key)
			if err == nil && exists && sm != nil {
				meta = *sm
				if tier == "" {
					tier = stier
				}
				found = true
			}
		} else {
			sm, exists, err := storage.Stat(context.Background(), key)
			if err == nil && exists && sm != nil {
				meta = *sm
				found = true
			}
		}
	}

	if !found {
		// If cached file doesn't exist, we consider it valid (we'll start a fresh download)
		if (cfg != nil && !cfg.UsesCacheDir()) || !FileExists(filePath) {
			return true, nil, nil
		}

		// Read metadata
		metaBytes, err := os.ReadFile(metaPath)
		if err != nil {
			// Video file exists but metadata is missing. Recreate it dynamically based on the file's ModTime.
			log.Printf("[Revalidate] Metadata missing for cached file %s. Recreating from disk stat...", key)
			err = recreateMetadata(filePath, metaPath, url)
			if err != nil {
				log.Printf("[Revalidate] Failed to recreate metadata for %s: %v. Evicting.", key, err)
				evictCachedFileForApp(app, filePath, metaPath)
				return false, nil, nil
			}
			// Read it back to continue validation
			metaBytes, err = os.ReadFile(metaPath)
			if err != nil {
				evictCachedFileForApp(app, filePath, metaPath)
				return false, nil, nil
			}
		}

		err = json.Unmarshal(metaBytes, &meta)
		if err != nil {
			log.Printf("[Revalidate] Metadata corrupted for cached file %s. Evicting.", key)
			evictCachedFileForApp(app, filePath, metaPath)
			return false, nil, nil
		}
		if tier == "" {
			tier = TierDisk
		}
	}

	if tier == "" && storage != nil {
		switch storage.Type() {
		case "s3":
			tier = TierS3
		case "disk":
			tier = TierDisk
		}
	}

	if idx := app.runtimeCacheIndex(); idx != nil {
		if entry, ok := idx.Get(key); ok {
			overlayMetaFromIndex(&meta, entry, tier)
		}
	}

	// Check if the validation time has expired
	revalidateInterval := cfg.GetCacheRevalidateInterval()
	if time.Since(time.Unix(meta.LastValidated, 0)) < revalidateInterval {
		// Fresh validation, skip network probe
		return true, &meta, nil
	}

	// Per-key singleflight coalescing prevents concurrent range requests from stampeding origin probes.
	flightKey := normalizeAppFlightKey(app, key)
	revalidateFlightMu.Lock()
	if existing := revalidateFlights[flightKey]; existing != nil {
		revalidateFlightMu.Unlock()
		<-existing.done
		return existing.valid, cloneFileMetaPtr(existing.meta), existing.err
	}
	flight := &revalidateFlight{done: make(chan struct{})}
	revalidateFlights[flightKey] = flight
	revalidateFlightMu.Unlock()

	defer func() {
		revalidateFlightMu.Lock()
		delete(revalidateFlights, flightKey)
		revalidateFlightMu.Unlock()
		close(flight.done)
	}()

	// Re-check persisted metadata in case an overlapping flight just refreshed LastValidated.
	if tier == TierS3 {
		if idx := app.runtimeCacheIndex(); idx != nil {
			if entry, ok := idx.Get(key); ok {
				overlayMetaFromIndex(&meta, entry, tier)
				if time.Since(time.Unix(meta.LastValidated, 0)) < revalidateInterval {
					flight.valid = true
					flight.meta = cloneFileMetaPtr(&meta)
					return true, &meta, nil
				}
			}
		}
	} else if metaPath != "" {
		if metaBytes, rerr := os.ReadFile(metaPath); rerr == nil {
			var refreshed FileMeta
			if json.Unmarshal(metaBytes, &refreshed) == nil && refreshed.LastValidated > 0 &&
				time.Since(time.Unix(refreshed.LastValidated, 0)) < revalidateInterval {
				flight.valid = true
				flight.meta = cloneFileMetaPtr(&refreshed)
				return true, &refreshed, nil
			}
		}
	}

	age := time.Since(time.Unix(meta.LastValidated, 0))
	if !CanAcquireUpstreamSlotForApp(app, SlotPriorityBoost, url) {
		log.Printf("[Revalidate] Deferring expired metadata probe for %s (Age: %s) due to tight upstream capacity", key, age.Truncate(time.Second))
		flight.valid = true
		flight.meta = cloneFileMetaPtr(&meta)
		return true, &meta, nil
	}
	log.Printf("[Revalidate] Cache validation expired for %s (Age: %s). Probing CDN upstream...", key, age.Truncate(time.Second))

	probeRes, err := probeUpstreamDetailedForApp(app, context.Background(), url, playerHeader, &meta)
	upstreamSize, upstreamETag, upstreamLastModified, notModified := probeRes.TotalSize, probeRes.ETag, probeRes.LastModified, probeRes.NotModified
	if err != nil {
		log.Printf("[Revalidate] Network probe failed for %s: %v. Soft-failing and serving cache.", key, err)
		flight.valid = true
		flight.meta = cloneFileMetaPtr(&meta)
		return true, &meta, nil
	}

	if notModified {
		log.Printf("[Revalidate] CDN returned 304 Not Modified. Cache is valid for %s", key)
	} else {
		// Detect modifications
		modified := false
		reason := ""

		// Only validate size if it is greater than 1. An upstreamSize of 1 or 0 usually indicates
		// a parsed Content-Length of the single-byte range request due to a missing Content-Range header.
		if upstreamSize > 1 && upstreamSize != meta.TotalSize {
			modified = true
			reason = fmt.Sprintf("file size changed (cached: %d, upstream: %d)", meta.TotalSize, upstreamSize)
		} else if upstreamETag != "" && meta.ETag != "" && upstreamETag != meta.ETag {
			modified = true
			reason = fmt.Sprintf("ETag changed (cached: %s, upstream: %s)", meta.ETag, upstreamETag)
		} else if upstreamLastModified != "" && meta.LastModified != "" && upstreamLastModified != meta.LastModified {
			modified = true
			reason = fmt.Sprintf("Last-Modified changed (cached: %s, upstream: %s)", meta.LastModified, upstreamLastModified)
		}

		if modified {
			log.Printf("[Revalidate] ALERT: Media content changed on CDN upstream: %s. Evicting cache for %s.", reason, key)
			evictCachedFileForApp(app, filePath, metaPath)
			flight.valid = false
			return false, nil, nil
		}
	}

	// Cache is valid. Update Last-Validated timestamp.
	meta.LastValidated = time.Now().Unix()
	if !notModified {
		if upstreamETag != "" {
			meta.ETag = upstreamETag
		}
		if upstreamLastModified != "" {
			meta.LastModified = upstreamLastModified
		}
	}
	if tb, ok := storage.(*TieredStorageBackend); ok {
		_ = tb.UpdateMetadataForTier(context.Background(), key, meta, tier)
	} else if storage != nil {
		_ = storage.UpdateMetadata(context.Background(), key, meta)
	}
	if idx := app.runtimeCacheIndex(); idx != nil && tier != TierS3 {
		idx.RecordValidation(key, meta, string(tier))
	}
	if tier != TierS3 && (cfg == nil || cfg.UsesCacheDir()) {
		newMetaBytes, err := json.Marshal(meta)
		if err == nil {
			_ = writeMetaFileAtomic(metaPath, newMetaBytes)
		}
	}

	log.Printf("[Revalidate] Cache validated successfully. Serving HIT for: %s", key)
	flight.valid = true
	flight.meta = cloneFileMetaPtr(&meta)
	return true, &meta, nil
}

var atomicMetaWriteSeq atomic.Uint64

func writeMetaFileAtomic(metaPath string, data []byte) error {
	seq := atomicMetaWriteSeq.Add(1)
	tmpPath := fmt.Sprintf("%s.tmp.%d.%d", metaPath, time.Now().UnixNano(), seq)
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return os.WriteFile(metaPath, data, 0644)
	}
	if err := os.Rename(tmpPath, metaPath); err != nil {
		_ = os.Remove(tmpPath)
		return os.WriteFile(metaPath, data, 0644)
	}
	return nil
}

func evictCachedFileForApp(app *App, path, metaPath string) {
	key := filepath.Base(path)

	var size int64
	if info, err := os.Stat(path); err == nil {
		size = info.Size()
	}

	var localRemoved bool
	if storage := app.runtimeStorage(); storage != nil {
		switch b := storage.(type) {
		case *TieredStorageBackend:
			localRemoved, _ = b.DeleteLocalIfPresent(context.Background(), key)
			_ = b.DeleteS3(context.Background(), key)
		case *LocalStorageBackend:
			localRemoved, _ = b.DeleteIfPresent(context.Background(), key)
		default:
			_ = storage.Delete(context.Background(), key)
		}
	}
	if !localRemoved {
		if removed, err := removeLocalCacheFile(path); err == nil && removed {
			localRemoved = true
		}
	}
	if metaPath != "" {
		_ = os.Remove(metaPath)
	}
	if idx := app.runtimeCacheIndex(); idx != nil {
		idx.Delete(key)
	}

	if localRemoved && size > 0 {
		if reg := app.runtimeRegistry(); reg != nil {
			reg.UpdateSize(-size)
		}
	}
}

func parseTotalSizeFromHeaders(header http.Header) (int64, error) {
	// 1. Try Content-Range
	contentRange := header.Get("Content-Range")
	if contentRange != "" {
		matches := contentRangeRegex.FindStringSubmatch(contentRange)
		if len(matches) > 1 {
			size, err := strconv.ParseInt(matches[1], 10, 64)
			if err == nil {
				return size, nil
			}
		}
	}

	// 2. Fall back to Content-Length (only valid if Status was 200, which bytes=0-0 range GET would not be unless CDN ignored range)
	contentLength := header.Get("Content-Length")
	if contentLength != "" {
		size, err := strconv.ParseInt(contentLength, 10, 64)
		if err == nil {
			return size, nil
		}
	}

	return 0, fmt.Errorf("unable to determine total size from headers")
}

func recreateMetadata(filePath, metaPath, url string) error {
	stat, err := os.Stat(filePath)
	if err != nil {
		return err
	}

	meta := FileMeta{
		URL:           url,
		TotalSize:     stat.Size(),
		LastValidated: stat.ModTime().Unix(),
		Completed:     true,
	}

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return err
	}

	return writeMetaFileAtomic(metaPath, metaBytes)
}

// probeUpstream attempts to determine the file's size, Content-Type, ETag, and Last-Modified headers.
type probeResult struct {
	TotalSize        int64
	ContentType      string
	ETag             string
	LastModified     string
	NotModified      bool
	IsStatelessProxy bool
	ProfileID        int64
	FailedProfileIDs []int64
}

func (a *App) probeUpstream(ctx context.Context, targetURL string, playerHeader http.Header, meta *FileMeta) (int64, string, string, string, bool, error) {
	res, err := probeUpstreamDetailedForApp(a, ctx, targetURL, playerHeader, meta)
	return res.TotalSize, res.ContentType, res.ETag, res.LastModified, res.NotModified, err
}

func probeUpstreamDetailedForApp(app *App, ctx context.Context, targetURL string, playerHeader http.Header, meta *FileMeta) (probeResult, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
	}

	app.addInFlightProbe(1)
	app.notifyStateUpdate()
	defer func() {
		app.addInFlightProbe(-1)
		app.notifyStateUpdate()
	}()

	isDispatcharr := isDispatcharrVODURL(targetURL)
	originalHost := GetCleanHost(targetURL)
	preferredMethod := ProbeMethodRange
	if !isDispatcharr {
		preferredMethod = GetProbeMethod(originalHost)
	}
	fallbackMethod := ProbeMethodStandard
	if preferredMethod == ProbeMethodStandard {
		fallbackMethod = ProbeMethodRange
	}

	runMethod := func(method ProbeMethod, excludeProfileIDs []int64) (probeResult, error) {
		return executeProbeWithExcludesForApp(app, ctx, targetURL, playerHeader, meta, method, isDispatcharr, excludeProfileIDs)
	}

	log.Printf("[Probe] Probing %s (Host: %s, Preferred Method: %s)", redactUpstreamURL(targetURL), originalHost, preferredMethod)

	attemptStart := time.Now()
	res, err := runMethod(preferredMethod, nil)
	if err == nil {
		if !isDispatcharr {
			SetProbeMethod(originalHost, preferredMethod)
		}
		return res, nil
	}

	// Retry with the SAME method on transient failures (500/502/503/504/429 or fast <20s
	// network/timeout errors) or stateless Dispatcharr profile-specific auth failures (401/403),
	// rolling across distinct Dispatcharr profiles via X-Skimmarr-Exclude-Profiles when available.
	if isProbeProfileRotateRetryable(err, time.Since(attemptStart)) && ctx.Err() == nil {
		var excludedProfiles []int64
		seenProfiles := make(map[int64]bool)
		maxRetries := 1
		if isDispatcharr {
			if isStateless, pid := probeErrorStatelessProfile(err); isStateless && pid > 0 {
				maxRetries = 2
			}
		}

		for retry := 1; retry <= maxRetries && ctx.Err() == nil; retry++ {
			isStateless, failedPID := probeErrorStatelessProfile(err)
			if isDispatcharr && isStateless && failedPID > 0 {
				if seenProfiles[failedPID] {
					log.Printf("[Probe] %s probe for host %s repeated failed profile %d (%v); stopping profile rotation.", preferredMethod, originalHost, failedPID, err)
					break
				}
				seenProfiles[failedPID] = true
				excludedProfiles = append(excludedProfiles, failedPID)
				maxRetries = 2
				log.Printf("[Probe] %s probe for host %s hit retryable failure on profile %d (%v); retrying (%d/%d) excluding profiles %v...",
					preferredMethod, originalHost, failedPID, err, retry, maxRetries, excludedProfiles)
			} else {
				if retry > 1 {
					break
				}
				log.Printf("[Probe] %s probe for host %s hit transient failure (%v); retrying once with same method...", preferredMethod, originalHost, err)
			}

			retryStart := time.Now()
			res, err = runMethod(preferredMethod, excludedProfiles)
			if err == nil {
				if len(excludedProfiles) > 0 {
					res.FailedProfileIDs = append([]int64(nil), excludedProfiles...)
				}
				if !isDispatcharr {
					SetProbeMethod(originalHost, preferredMethod)
				}
				return res, nil
			}
			if !isProbeProfileRotateRetryable(err, time.Since(retryStart)) {
				break
			}
		}
		return probeResult{}, err
	}

	if shouldSkipProbeMethodFallback(err) {
		if isCatastrophicProbeError(err) {
			desc := describeCatastrophicProbeError(err)
			log.Printf("[Probe] %s probe hit catastrophic failure on host %s [%s]: %v. Aborting immediately.", preferredMethod, originalHost, desc, err)
		}
		return probeResult{}, err
	}

	log.Printf("[Probe] %s probe failed for host %s: %v. Trying %s fallback...", preferredMethod, originalHost, err, fallbackMethod)
	res, ferr := runMethod(fallbackMethod, nil)
	if ferr == nil {
		if !isDispatcharr {
			SetProbeMethod(originalHost, fallbackMethod)
		}
		return res, nil
	}
	if isCatastrophicProbeError(ferr) {
		desc := describeCatastrophicProbeError(ferr)
		log.Printf("[Probe] %s probe hit catastrophic failure on host %s [%s]: %v. Aborting immediately.", fallbackMethod, originalHost, desc, ferr)
		return probeResult{}, ferr
	}

	return probeResult{}, fmt.Errorf("all probe methods failed; last error: %w", ferr)
}

func probeTimeoutFromContext(ctx context.Context) time.Duration {
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			rem := time.Until(deadline)
			if rem < 2*time.Second {
				return 2 * time.Second
			}
			if rem > 30*time.Second {
				return 30 * time.Second
			}
			return rem
		}
	}
	return 10 * time.Second
}

func executeProbeForApp(app *App, ctx context.Context, targetURL string, playerHeader http.Header, meta *FileMeta, method ProbeMethod, isDispatcharr bool) (probeResult, error) {
	return executeProbeWithExcludesForApp(app, ctx, targetURL, playerHeader, meta, method, isDispatcharr, nil)
}

func executeProbeWithExcludesForApp(app *App, ctx context.Context, targetURL string, playerHeader http.Header, meta *FileMeta, method ProbeMethod, isDispatcharr bool, excludeProfileIDs []int64) (probeResult, error) {
	probeCtx, cancelProbe := context.WithCancel(ctx)
	defer cancelProbe()

	req, err := http.NewRequestWithContext(probeCtx, "GET", targetURL, nil)
	if err != nil {
		return probeResult{}, err
	}

	if method == ProbeMethodRange {
		req.Header.Set("Range", "bytes=0-0")
	}
	CopySafeHeadersForConfig(app.runtimeConfig(), playerHeader, req.Header)
	applySkimmarrUpstreamHeadersEx(req, targetURL, "probe", probeTimeoutFromContext(probeCtx), excludeProfileIDs)

	// Set conditional headers if metadata is present
	if meta != nil {
		if meta.ETag != "" {
			req.Header.Set("If-None-Match", meta.ETag)
		}
		if meta.LastModified != "" {
			req.Header.Set("If-Modified-Since", meta.LastModified)
		}
	}

	resp, err := app.runtimeHTTPClient().Do(req)
	if err != nil {
		return probeResult{}, err
	}
	defer func() {
		cancelProbe()
		_ = resp.Body.Close()
	}()

	isStateless, profileID := parseResponseStatelessHeaders(resp)

	if resp.StatusCode == http.StatusNotModified {
		return probeResult{
			ETag:             resp.Header.Get("ETag"),
			LastModified:     resp.Header.Get("Last-Modified"),
			NotModified:      true,
			IsStatelessProxy: isStateless,
			ProfileID:        profileID,
		}, nil
	}

	if method == ProbeMethodRange {
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			return probeResult{}, &probeStatusError{StatusCode: resp.StatusCode, IsStatelessProxy: isStateless, ProfileID: profileID}
		}
	} else if resp.StatusCode != http.StatusOK {
		return probeResult{}, &probeStatusError{StatusCode: resp.StatusCode, IsStatelessProxy: isStateless, ProfileID: profileID}
	}

	contentType := resp.Header.Get("Content-Type")
	if strings.HasPrefix(strings.ToLower(contentType), "text/html") {
		return probeResult{}, fmt.Errorf("upstream returned HTML content type %q (likely a CDN block or redirect)", contentType)
	}

	// Cache successful target host (skip for shared Dispatcharr /proxy/vod/ hosts)
	if !isDispatcharr {
		if finalHost := GetCleanHost(resp.Request.URL.String()); finalHost != "" {
			SetProbeMethod(finalHost, method)
		}
	}

	var size int64
	if method == ProbeMethodRange {
		size, err = parseTotalSizeFromHeaders(resp.Header)
		if err != nil {
			return probeResult{}, err
		}
	} else {
		contentLengthStr := resp.Header.Get("Content-Length")
		if contentLengthStr == "" {
			if contentRange := resp.Header.Get("Content-Range"); contentRange != "" {
				if matches := contentRangeRegex.FindStringSubmatch(contentRange); len(matches) > 1 {
					if parsed, perr := strconv.ParseInt(matches[1], 10, 64); perr == nil {
						return probeResult{
							TotalSize:        parsed,
							ContentType:      contentType,
							ETag:             resp.Header.Get("ETag"),
							LastModified:     resp.Header.Get("Last-Modified"),
							IsStatelessProxy: isStateless,
							ProfileID:        profileID,
						}, nil
					}
				}
			}
			return probeResult{}, fmt.Errorf("Content-Length header is missing in standard probe")
		}
		size, err = strconv.ParseInt(contentLengthStr, 10, 64)
		if err != nil {
			return probeResult{}, fmt.Errorf("invalid Content-Length value %q: %w", contentLengthStr, err)
		}
	}

	return probeResult{
		TotalSize:        size,
		ContentType:      contentType,
		ETag:             resp.Header.Get("ETag"),
		LastModified:     resp.Header.Get("Last-Modified"),
		IsStatelessProxy: isStateless,
		ProfileID:        profileID,
	}, nil
}

type probeStatusError struct {
	StatusCode       int
	IsStatelessProxy bool
	ProfileID        int64
}

func (e *probeStatusError) Error() string {
	return fmt.Sprintf("unexpected status code: %d", e.StatusCode)
}

func probeErrorStatelessProfile(err error) (isStateless bool, profileID int64) {
	if err == nil {
		return false, 0
	}
	var se *probeStatusError
	if errors.As(err, &se) {
		return se.IsStatelessProxy, se.ProfileID
	}
	return false, 0
}

var unexpectedStatusRegex = regexp.MustCompile(`unexpected status code: (\d{3})`)

func probeErrorStatusCode(err error) (int, bool) {
	if err == nil {
		return 0, false
	}
	var se *probeStatusError
	if errors.As(err, &se) {
		return se.StatusCode, true
	}
	if m := unexpectedStatusRegex.FindStringSubmatch(err.Error()); len(m) == 2 {
		if code, convErr := strconv.Atoi(m[1]); convErr == nil {
			return code, true
		}
	}
	return 0, false
}

func isHTMLProbeError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "upstream returned HTML content type")
}

func isPermanentProbeError(err error) bool {
	code, ok := probeErrorStatusCode(err)
	return ok && (code == http.StatusNotFound || code == http.StatusGone)
}

func isProbeTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "timeout awaiting response headers")
}

func isProbeTransientRetryable(err error, elapsed time.Duration) bool {
	if err == nil || errors.Is(err, context.Canceled) || isHTMLProbeError(err) {
		return false
	}
	if code, ok := probeErrorStatusCode(err); ok {
		return code == http.StatusInternalServerError ||
			code == http.StatusBadGateway ||
			code == http.StatusGatewayTimeout
	}
	msg := err.Error()
	if strings.Contains(msg, "connection refused") || strings.Contains(msg, "no such host") {
		return false
	}
	if isProbeTimeoutError(err) {
		return elapsed < 20*time.Second
	}
	if strings.Contains(msg, "connection reset") || strings.Contains(msg, "EOF") || strings.Contains(msg, "broken pipe") {
		return elapsed < 20*time.Second
	}
	return false
}

func isProbeProfileRotateRetryable(err error, elapsed time.Duration) bool {
	if isProbeTransientRetryable(err, elapsed) {
		return true
	}
	if err == nil || errors.Is(err, context.Canceled) || isHTMLProbeError(err) {
		return false
	}
	isStateless, profileID := probeErrorStatelessProfile(err)
	if !isStateless || profileID <= 0 {
		return false
	}
	code, ok := probeErrorStatusCode(err)
	return ok && (code == http.StatusUnauthorized ||
		code == http.StatusForbidden ||
		code == http.StatusTooManyRequests ||
		code == http.StatusServiceUnavailable)
}

func isTransientProbeCooldownStatus(statusCode int) bool {
	switch statusCode {
	case http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		http.StatusTooManyRequests:
		return true
	default:
		return false
	}
}

func shouldSkipProbeMethodFallback(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || isCatastrophicProbeError(err) {
		return true
	}
	if code, ok := probeErrorStatusCode(err); ok {
		return code == http.StatusTooManyRequests ||
			code == http.StatusInternalServerError ||
			code == http.StatusBadGateway ||
			code == http.StatusServiceUnavailable ||
			code == http.StatusGatewayTimeout
	}
	return false
}

func probeErrorHTTPStatus(err error) (int, string) {
	if code, ok := probeErrorStatusCode(err); ok {
		switch code {
		case http.StatusNotFound:
			return http.StatusNotFound, "Not Found"
		case http.StatusGone:
			return http.StatusGone, "Gone"
		case http.StatusForbidden:
			return http.StatusForbidden, "Forbidden"
		case http.StatusTooManyRequests:
			return http.StatusTooManyRequests, "Too Many Requests"
		case http.StatusServiceUnavailable:
			return http.StatusServiceUnavailable, "Service Unavailable"
		case http.StatusGatewayTimeout:
			return http.StatusGatewayTimeout, "Gateway Timeout"
		default:
			return http.StatusBadGateway, "Bad Gateway"
		}
	}
	if isProbeTimeoutError(err) {
		return http.StatusGatewayTimeout, "Gateway Timeout"
	}
	return http.StatusBadGateway, "Bad Gateway"
}

func isCatastrophicProbeError(err error) bool {
	if err == nil {
		return false
	}
	if isHTMLProbeError(err) || isPermanentProbeError(err) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "dial tcp")
}

func describeCatastrophicProbeError(err error) string {
	if err == nil {
		return "unknown"
	}
	msg := err.Error()
	if isHTMLProbeError(err) {
		return "HTML block page returned (CDN challenge or redirect)"
	}
	if isPermanentProbeError(err) {
		return "permanent HTTP error (file not found/expired upstream)"
	}
	if strings.Contains(msg, "context deadline exceeded") || strings.Contains(msg, "i/o timeout") || strings.Contains(msg, "timeout awaiting response headers") {
		return "upstream response header timeout (remote storage or gateway latency exceeded deadline)"
	}
	if strings.Contains(msg, "connection refused") {
		return "connection refused (upstream host closed or rejecting traffic)"
	}
	if strings.Contains(msg, "no such host") {
		return "DNS resolution failure"
	}
	if strings.Contains(msg, "dial tcp") {
		return "TCP dial/handshake failure"
	}
	return "unrecoverable transport/network failure"
}
