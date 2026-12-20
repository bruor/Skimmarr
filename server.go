package main

import (
	"context"
	"crypto/md5"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var b64RouteRegex = regexp.MustCompile(`^/u/([-_A-Za-z0-9=]+)$`)

func isCapacityBackpressureError(err error) bool {
	code, ok := probeErrorStatusCode(err)
	return ok && (code == http.StatusServiceUnavailable ||
		code == http.StatusTooManyRequests ||
		code == http.StatusForbidden)
}

type missProbeFlight struct {
	done        chan struct{}
	cancel      context.CancelFunc
	waiters     int
	totalSize   int64
	contentType string
	etag        string
	lastMod     string
	err         error
	httpStatus  int
	httpMessage string
}

var (
	missProbeFlightMu sync.Mutex
	missProbeFlights  = make(map[string]*missProbeFlight)
)

func parseHeaderIP(raw string) net.IP {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		raw = host
	}
	raw = strings.Trim(raw, "[]")
	return net.ParseIP(raw)
}

func isTrustedProxyIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast()
}

// getClientAddr resolves the originating client IP when requests arrive through
// a trusted reverse proxy (e.g. Traefik), falling back to r.RemoteAddr.
func getClientAddr(r *http.Request) string {
	if r == nil {
		return ""
	}
	peerIP := parseHeaderIP(r.RemoteAddr)
	if !isTrustedProxyIP(peerIP) {
		return r.RemoteAddr
	}

	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		var validIPs []net.IP
		for _, part := range parts {
			if ip := parseHeaderIP(part); ip != nil {
				validIPs = append(validIPs, ip)
			}
		}
		if len(validIPs) > 0 {
			for i := len(validIPs) - 1; i >= 0; i-- {
				if !isTrustedProxyIP(validIPs[i]) {
					return validIPs[i].String()
				}
			}
			// All forwarded hops are private/LAN IPs (e.g. Emby on LAN -> Traefik on Docker bridge).
			return validIPs[0].String()
		}
	}

	if realIP := parseHeaderIP(r.Header.Get("X-Real-IP")); realIP != nil {
		return realIP.String()
	}

	return r.RemoteAddr
}

const (
	defaultHTTPShutdownTimeout   = 10 * time.Second
	defaultCommitShutdownTimeout = 15 * time.Second
	maxAdminJSONBodyBytes        = 1 << 20
)

func requireAdminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		expected := GlobalConfig.GetAdminToken()
		if expected == "" {
			next(w, r)
			return
		}

		provided := strings.TrimSpace(r.Header.Get("X-Admin-Token"))
		if provided == "" {
			authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
			if len(authHdr) > 7 && strings.EqualFold(authHdr[:7], "Bearer ") {
				provided = strings.TrimSpace(authHdr[7:])
			}
		}

		if len(provided) != len(expected) || subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("WWW-Authenticate", `Bearer realm="skimmarr-admin"`)
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "unauthorized"})
			return
		}

		next(w, r)
	}
}

func newServerMux() *http.ServeMux {
	mux := http.NewServeMux()

	// Media streams proxy routes
	mux.HandleFunc("/u/", handleMediaStream)
	mux.HandleFunc("/stream", handleMediaStream)

	// Admin / Dashboard static route
	mux.HandleFunc("/", handleDashboardUI)
	assetServer := http.StripPrefix("/assets/", http.FileServer(http.FS(webAssetsFS())))
	mux.HandleFunc("/assets/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache, must-revalidate")
		w.Header().Set("ETag", fmt.Sprintf("\"%s\"", ServerInstanceID))
		assetServer.ServeHTTP(w, r)
	})
	mux.HandleFunc("/dashboard/sse", handleSSE)
	mux.HandleFunc("/api/version", handleAPIVersion)
	mux.HandleFunc("/api/hydration/cancel", requireAdminAuth(handleCancelHydration))
	mux.HandleFunc("/api/hydration/add-worker", requireAdminAuth(handleAddWorker))
	mux.HandleFunc("/api/sessions", requireAdminAuth(handleAPISessions))
	mux.HandleFunc("/api/cache/analytics", requireAdminAuth(handleAPICacheAnalytics))
	mux.HandleFunc("/api/cache/simulate", requireAdminAuth(handleAPICacheSimulate))
	mux.HandleFunc("/api/cache/simulate/sweep", requireAdminAuth(handleAPICacheSimulateSweep))
	mux.HandleFunc("/api/cache/backfill-metadata", requireAdminAuth(handleAPICacheBackfillMetadata))

	// Live Diagnostics Suite
	mux.HandleFunc("/debug/state", requireAdminAuth(handleDebugState))
	mux.HandleFunc("/debug/grace-telemetry/reset", requireAdminAuth(handleDebugGraceTelemetryReset))
	mux.HandleFunc("/debug/dead-zone-telemetry/reset", requireAdminAuth(handleDebugDeadZoneTelemetryReset))
	mux.HandleFunc("/debug/cache-analytics/reset", requireAdminAuth(handleDebugCacheAnalyticsReset))
	mux.HandleFunc("/debug/pprof/", requireAdminAuth(pprof.Index))
	mux.HandleFunc("/debug/pprof/cmdline", requireAdminAuth(pprof.Cmdline))
	mux.HandleFunc("/debug/pprof/profile", requireAdminAuth(pprof.Profile))
	mux.HandleFunc("/debug/pprof/symbol", requireAdminAuth(pprof.Symbol))
	mux.HandleFunc("/debug/pprof/trace", requireAdminAuth(pprof.Trace))

	return mux
}

func normalizeHTTPETag(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, `"`) || strings.HasPrefix(trimmed, `W/"`) {
		return trimmed
	}
	return `"` + trimmed + `"`
}

func resolveServeContentValidators(meta *FileMeta, localFilePath string) (etag string, modTime time.Time) {
	if meta != nil {
		etag = normalizeHTTPETag(meta.ETag)
		if lm := strings.TrimSpace(meta.LastModified); lm != "" {
			if parsed, err := http.ParseTime(lm); err == nil {
				modTime = parsed.UTC()
			}
		}
		if modTime.IsZero() && meta.LastValidated > 0 {
			modTime = time.Unix(meta.LastValidated, 0).UTC()
		}
	}
	if modTime.IsZero() && localFilePath != "" {
		if fi, err := os.Stat(localFilePath); err == nil {
			modTime = fi.ModTime().UTC()
		}
	}
	return etag, modTime
}

// serveMediaContent delegates byte-range and If-Range handling to http.ServeContent
// while suppressing 304 Not Modified responses on media streams so deterministic
// ETag/Last-Modified validators enable 206 If-Range seeks without stalling clients
// that reconnect with stale If-None-Match or If-Modified-Since headers.
func serveMediaContent(w http.ResponseWriter, r *http.Request, name string, modTime time.Time, content io.ReadSeeker) {
	serveReq := r
	if r.Header.Get("If-None-Match") != "" || r.Header.Get("If-Modified-Since") != "" {
		cloned := r.Clone(r.Context())
		cloned.Header.Del("If-None-Match")
		cloned.Header.Del("If-Modified-Since")
		serveReq = cloned
	}
	http.ServeContent(w, serveReq, name, modTime, content)
}

func StartServer() {
	if err := StartServerWithContext(context.Background(), defaultHTTPShutdownTimeout); err != nil {
		log.Fatalf("[Server] Failed to start server: %v", err)
	}
}

func StartServerWithContext(ctx context.Context, shutdownTimeout time.Duration) error {
	port := GlobalConfig.GetPort()
	log.Printf("[Server] Starting HTTP Proxy Server on port %s", port)
	ln, err := net.Listen("tcp", port)
	if err != nil {
		return err
	}
	return ServeWithContext(ctx, ln, newServerMux(), shutdownTimeout)
}

func ServeWithContext(ctx context.Context, ln net.Listener, handler http.Handler, shutdownTimeout time.Duration) error {
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultHTTPShutdownTimeout
	}
	reqCtx, cancelReqs := context.WithCancel(context.Background())
	defer cancelReqs()

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return reqCtx
		},
	}

	srv.RegisterOnShutdown(cancelReqs)

	serveErrCh := make(chan error, 1)
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErrCh <- err
	}()

	select {
	case err := <-serveErrCh:
		return err
	case <-ctx.Done():
		log.Printf("[Server] Shutdown signal received; draining HTTP server (timeout=%s)...", shutdownTimeout)
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancelShutdown()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("[Server] Warning: HTTP shutdown did not complete cleanly (%v); closing server", err)
			_ = srv.Close()
		}
		return <-serveErrCh
	}
}

func waitForPendingCommits(timeout time.Duration) bool {
	if timeout <= 0 {
		WaitForPendingCommits()
		return true
	}
	done := make(chan struct{})
	go func() {
		WaitForPendingCommits()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// ShutdownComponents cancels active coordinator workers, stops background pollers,
// drains in-flight cache commits, flushes persistent index/telemetry stores, and
// stops the log broker last so shutdown diagnostics are persisted.
func ShutdownComponents(commitTimeout time.Duration) {
	// 1. Cancel active coordinator worker contexts without destructive file deletion.
	if GlobalRegistry != nil {
		GlobalRegistry.Lock.RLock()
		files := make([]*FileCacheState, 0, len(GlobalRegistry.Files))
		for _, fs := range GlobalRegistry.Files {
			if fs != nil {
				files = append(files, fs)
			}
		}
		GlobalRegistry.Lock.RUnlock()

		for _, fs := range files {
			fs.Lock.Lock()
			cancel := fs.Cancel
			fs.Lock.Unlock()
			if cancel != nil {
				cancel()
			}
		}
	}

	// 2. Stop background workers & pollers.
	if GlobalPrehydrationManager != nil {
		GlobalPrehydrationManager.Stop()
	}
	if d := getGlobalHybridDemoter(); d != nil {
		d.Stop()
	}
	if GlobalRegistry != nil {
		GlobalRegistry.Stop()
	}
	if h := getGlobalStorageHealth(); h != nil {
		h.Stop()
	}

	// 3. Wait for in-flight async cache commits.
	if !waitForPendingCommits(commitTimeout) {
		log.Printf("[Main] Warning: timed out waiting for pending cache commits after %s", commitTimeout)
	}

	// 4. Stop & flush persistent index & telemetry stores.
	idx := getGlobalCacheIndex()
	if idx != nil {
		idx.Stop()
		if err := idx.Flush(); err != nil {
			log.Printf("[Main] Warning: failed to flush cache index during shutdown: %v", err)
		}
	}
	if GlobalS3Index != nil && GlobalS3Index != idx {
		GlobalS3Index.Stop()
		if err := GlobalS3Index.Flush(); err != nil {
			log.Printf("[Main] Warning: failed to flush S3 index during shutdown: %v", err)
		}
	}
	if ca := getCacheAnalytics(); ca != nil {
		ca.Stop()
	}
	globalGraceTelemetryMu.Lock()
	gt := GlobalGraceTelemetry
	globalGraceTelemetryMu.Unlock()
	if gt != nil {
		gt.Stop()
	}
	globalDeadZoneTelemetryMu.Lock()
	dt := GlobalDeadZoneTelemetry
	globalDeadZoneTelemetryMu.Unlock()
	if dt != nil {
		dt.Stop()
	}

	// 5. Flush and stop LogBroker last so shutdown logs are persisted.
	log.Println("[Main] Graceful shutdown complete.")
	if GlobalLogBroker != nil {
		GlobalLogBroker.Stop()
	}
}

var globalConnIDSeq uint64

func handleMediaStream(w http.ResponseWriter, r *http.Request) {
	username := r.URL.Query().Get("user")
	if username == "" {
		username = r.URL.Query().Get("username")
	}

	var targetURL string

	// 1. Resolve target VOD URL
	if r.URL.Path == "/stream" {
		targetURL = r.URL.Query().Get("url")
	} else {
		matches := b64RouteRegex.FindStringSubmatch(r.URL.Path)
		if len(matches) > 1 {
			decodedBytes, err := base64DecodeSafe(matches[1])
			if err != nil {
				http.Error(w, "Invalid Base64 URL", http.StatusBadRequest)
				return
			}
			targetURL = string(decodedBytes)
		}
	}

	if targetURL == "" {
		http.Error(w, "Missing IPTV VOD URL", http.StatusBadRequest)
		return
	}

	var nextURLs []string
	if rawNext := r.URL.Query()["next_url"]; len(rawNext) > 0 {
		for _, nu := range rawNext {
			for _, part := range strings.Split(nu, ",") {
				trimmed := strings.TrimSpace(part)
				if trimmed != "" {
					nextURLs = append(nextURLs, trimmed)
				}
			}
		}
	}

	if GlobalPrehydrationManager != nil {
		GlobalPrehydrationManager.AutoDiscoverDispatcharrURL(targetURL)
	}

	// 2. Validate Allowed Hosts & URL scheme
	parsedTarget, err := url.Parse(targetURL)
	if err != nil {
		http.Error(w, "Invalid target URL format", http.StatusBadRequest)
		return
	}
	if !isAllowedUpstreamURL(parsedTarget) {
		log.Printf("[Server] Blocked request to unauthorized host: %s", parsedTarget.Host)
		http.Error(w, "Forbidden Host", http.StatusForbidden)
		return
	}

	// Generate cache key and extension (stripping query parameters)
	key, ext := getCacheKeyAndExt(targetURL)
	cacheFileName := key + ext
	cacheFilePath := ""
	if GlobalConfig == nil || GlobalConfig.UsesCacheDir() {
		cacheFilePath = filepath.Join(GlobalConfig.GetCacheDir(), cacheFileName)
	}

	metaHint, nextEps := ParseRequestMetadataHints(r.URL.Query())
	var nextMetaHints []VODMetadata
	if len(nextURLs) > 0 {
		nextMetaHints = make([]VODMetadata, len(nextURLs))
		for i, nu := range nextURLs {
			var coord *EpisodeCoord
			if i < len(nextEps) {
				c := nextEps[i]
				coord = &c
			} else if len(nextEps) == 0 && (metaHint.MediaType == "series") && (metaHint.SeasonNumber > 0 || metaHint.EpisodeNumber > 0) {
				if _, _, _, isDP := parseDispatcharrVODItem(nu); !isDP {
					coord = &EpisodeCoord{
						Season:  metaHint.SeasonNumber,
						Episode: metaHint.EpisodeNumber + i + 1,
					}
				}
			}
			nm := BuildNextEpisodeMetadata(metaHint, coord)
			nextMetaHints[i] = nm
			if HasAnyMetadata(nm) && GlobalVODMetadataCache != nil {
				nk, nextExt := getCacheKeyAndExt(nu)
				GlobalVODMetadataCache.SetByCacheKey(nk+nextExt, nm)
			}
		}
	}
	if HasAnyMetadata(metaHint) && GlobalVODMetadataCache != nil {
		GlobalVODMetadataCache.SetByCacheKey(cacheFileName, metaHint)
	}

	// 3. Cache HIT Path with Revalidation
	var cacheHit bool
	var cacheMeta *FileMeta
	var hitTier StorageTier
	if GlobalStorage != nil {
		storageMode := GlobalStorage.Type()
		skipStat := (storageMode == "disk" && !IsNASHealthy()) ||
			(storageMode == "s3" && !IsS3Healthy()) ||
			(storageMode == "hybrid" && !IsNASHealthy() && !IsS3Healthy())
		if !skipStat {
			if tsb, ok := GlobalStorage.(TieredStatBackend); ok {
				if meta, tier, exists, err := tsb.StatWithTier(r.Context(), cacheFileName); err != nil {
					log.Printf("[Server] Storage Stat error for %s: %v (falling back to hydration check)", cacheFileName, err)
				} else if exists {
					cacheHit = true
					cacheMeta = meta
					hitTier = tier
				}
			} else if meta, exists, err := GlobalStorage.Stat(r.Context(), cacheFileName); err != nil {
				log.Printf("[Server] Storage Stat error for %s: %v (falling back to hydration check)", cacheFileName, err)
			} else if exists {
				cacheHit = true
				cacheMeta = meta
			}
		}
	} else if cacheFilePath != "" && IsNASHealthy() && FileExists(cacheFilePath) {
		cacheHit = true
		hitTier = TierDisk
	}

	if cacheHit {
		if HasAnyMetadata(metaHint) {
			if idx := getGlobalCacheIndex(); idx != nil {
				idx.ApplyMetadata(cacheFileName, metaHint, HasRichMetadata(metaHint))
			}
		}
		valid, updatedMeta, err := RevalidateWithMeta(cacheFileName, targetURL, r.Header, cacheMeta, hitTier)
		if updatedMeta != nil {
			cacheMeta = updatedMeta
		}
		if err != nil {
			log.Printf("[Server] Revalidate error for %s: %v", cacheFileName, err)
		} else if valid {
			var reader StorageReadSeeker
			var hitTotalSize int64
			if cacheMeta != nil && cacheMeta.TotalSize > 0 {
				hitTotalSize = cacheMeta.TotalSize
			}
			rangeStart, rangeEnd, hasBounded := parseSingleByteRange(r.Header.Get("Range"), hitTotalSize)
			isProbeReq := r.Method == http.MethodHead || (hasBounded && (rangeEnd-rangeStart+1) <= s3ProbeMaxBytes)
			readCtx := WithS3ReadClientInfo(r.Context(), S3ReadClientInfo{
				ClientIP:        getClientAddr(r),
				UserAgent:       r.Header.Get("User-Agent"),
				Username:        username,
				RangeStart:      rangeStart,
				RangeEnd:        rangeEnd,
				HasBoundedRange: hasBounded,
				IsProbe:         isProbeReq,
			})
			if GlobalStorage != nil {
				if omb, ok := GlobalStorage.(OpenWithMetaBackend); ok {
					reader, err = omb.OpenWithMeta(readCtx, cacheFileName, cacheMeta, hitTier)
				} else {
					reader, err = GlobalStorage.Open(readCtx, cacheFileName)
				}
			} else {
				f, ferr := os.Open(cacheFilePath)
				if ferr == nil {
					stat, _ := f.Stat()
					reader = &localFileReadSeeker{file: f, size: stat.Size()}
				} else {
					err = ferr
				}
			}

			if err != nil {
				log.Printf("[Server] Cache HIT Open failed for %s: %v", cacheFileName, err)
			} else {
				defer reader.Close()

				// Generate unique client ID using atomic counter
				connID := fmt.Sprintf("client-%d", atomic.AddUint64(&globalClientIDSeq, 1))
				remoteAddr := getClientAddr(r)
				userAgent := r.Header.Get("User-Agent")
				if userAgent == "" {
					userAgent = "Unknown"
				}

				totalSize := reader.Size()
				var startOffset int64
				if r != nil {
					startOffset = parseRangeStart(r.Header.Get("Range"))
				}

				minThreshold := int64(5 * 1024 * 1024)
				if GlobalConfig != nil {
					minThreshold = GlobalConfig.GetMinReadThresholdBytes()
				}
				skipSessionReg := r.Method == http.MethodHead || (hasBounded && (rangeEnd-rangeStart+1) <= s3ProbeMaxBytes && totalSize > s3ProbeMaxBytes)

				fallbackTier := hitTier
				if fallbackTier == "" && GlobalStorage != nil && GlobalStorage.Type() == "s3" {
					fallbackTier = TierS3
				}
				cacheSource := string(resolveReaderTier(reader, fallbackTier))

				var hitGraduated atomic.Bool
				var hitGraduateOnce sync.Once
				var tailMetaOffset int64
				if cacheMeta != nil {
					tailMetaOffset = cacheMeta.TailMetaOffset
				}
				if !skipSessionReg {
					conn := &ClientConnection{
						ID:             connID,
						Key:            cacheFileName,
						URL:            targetURL,
						RemoteAddr:     remoteAddr,
						UserAgent:      userAgent,
						Username:       username,
						Offset:         startOffset,
						StartOffset:    startOffset,
						TotalSize:      totalSize,
						StartTime:      time.Now().Unix(),
						InCache:        true,
						CacheSource:    cacheSource,
						ReadSource:     cacheSource,
						StarvingOffset: -1,
						PendingProbe:   totalSize > minThreshold,
						TailMetaOffset: tailMetaOffset,
					}
					GlobalRegistry.RegisterConnection(connID, conn)
					defer func() {
						GlobalRegistry.UnregisterConnectionWithProbe(connID, totalSize > minThreshold && !hitGraduated.Load())
					}()
				}

				// Wrap file in a tracking reader to monitor read offsets
				var hitPrehydrateOnce sync.Once
				var hitTotalRead int64
				fileSize := totalSize

				tracker := &trackingReader{
					reader:            reader,
					lastEvictedOffset: startOffset,
					onRead: func(off int64, n int) {
						if !skipSessionReg {
							GlobalRegistry.UpdateConnectionOffset(connID, off+int64(n))
							if r.Method != http.MethodHead && n > 0 {
								GlobalRegistry.AddConnectionBytesServed(connID, int64(n))
							}
						}
						if r.Method != http.MethodHead && n > 0 {
							if idx := getGlobalCacheIndex(); idx != nil {
								idx.RecordCacheHitServeBytes(cacheFileName, cacheSource, int64(n))
							}
							newRead := atomic.AddInt64(&hitTotalRead, int64(n))
							if newRead >= minThreshold || (fileSize > 0 && newRead >= fileSize) {
								hitGraduated.Store(true)
								hitGraduateOnce.Do(func() {
									if !skipSessionReg {
										GlobalRegistry.MarkConnectionGraduated(connID)
									}
									if cacheSource == string(TierDisk) {
										if demoter := getGlobalHybridDemoter(); demoter != nil {
											demoter.TriggerLifecycleScan()
										}
									}
								})
								hitPrehydrateOnce.Do(func() {
									if idx := getGlobalCacheIndex(); idx != nil {
										idx.RecordAccessForTier(cacheFileName, targetURL, fileSize, cacheSource)
										if len(nextURLs) > 0 {
											idx.TouchChain(nextURLs)
										}
									}
									if GlobalPrehydrationManager != nil && len(nextURLs) > 0 {
										GlobalPrehydrationManager.OnCacheHitWithMeta(targetURL, nextURLs, nextMetaHints)
									}
								})
							}
						}
					},
				}

				w.Header().Set("X-Cache", "HIT")
				w.Header().Set("Accept-Ranges", "bytes")

				var effectiveMeta *FileMeta
				if cacheMeta != nil {
					copied := *cacheMeta
					effectiveMeta = &copied
				}
				if hitTier != TierS3 && cacheSource != string(TierS3) && cacheFilePath != "" && (GlobalConfig == nil || GlobalConfig.UsesCacheDir()) {
					if effectiveMeta == nil || effectiveMeta.ContentType == "" || effectiveMeta.ETag == "" || (effectiveMeta.LastModified == "" && effectiveMeta.LastValidated <= 0) {
						metaPath := cacheFilePath + ".json"
						if metaBytes, err := os.ReadFile(metaPath); err == nil {
							var meta FileMeta
							if json.Unmarshal(metaBytes, &meta) == nil {
								if effectiveMeta == nil {
									effectiveMeta = &meta
								} else {
									if effectiveMeta.ContentType == "" {
										effectiveMeta.ContentType = meta.ContentType
									}
									if effectiveMeta.ETag == "" {
										effectiveMeta.ETag = meta.ETag
									}
									if effectiveMeta.LastModified == "" {
										effectiveMeta.LastModified = meta.LastModified
									}
									if effectiveMeta.LastValidated <= 0 {
										effectiveMeta.LastValidated = meta.LastValidated
									}
								}
							}
						}
					}
				}
				if effectiveMeta != nil && effectiveMeta.ContentType != "" {
					w.Header().Set("Content-Type", effectiveMeta.ContentType)
				}
				localPathForStat := ""
				if hitTier != TierS3 && cacheSource != string(TierS3) {
					localPathForStat = cacheFilePath
				}
				etag, modTime := resolveServeContentValidators(effectiveMeta, localPathForStat)
				if etag != "" {
					w.Header().Set("ETag", etag)
				}
				serveMediaContent(w, r, cacheFileName, modTime, tracker)
				return
			}
		}
	}

	// 4. Cache MISS / Hydration Path
	GlobalRegistry.Lock.Lock()
	state, active := GlobalRegistry.Files[cacheFileName]
	if !active {
		GlobalRegistry.Lock.Unlock()

		cooldown := GlobalConfig.GetProbeFailureCooldown()
		if cachedStatus, failed := GlobalRegistry.CheckAndRefreshFailedProbe(cacheFileName, cooldown); failed {
			log.Printf("[Server] Cache MISS for %s bypassed (active probe failure cooldown, HTTP %d)", key, cachedStatus)
			http.Error(w, fmt.Sprintf("%s (Cached Upstream Failure)", http.StatusText(cachedStatus)), cachedStatus)
			return
		}
		if r.Context().Err() != nil {
			return
		}

		// Coalesce concurrent Cache MISS probes for the same key so overlapping retries/seeks
		// share one upstream probe and individual client disconnects do not abort or tombstone it.
		missProbeFlightMu.Lock()
		flight, joined := missProbeFlights[cacheFileName]
		if joined {
			flight.waiters++
			missProbeFlightMu.Unlock()
			log.Printf("[Server] Coalescing concurrent Cache MISS probe for %s", key)
		} else {
			probeCtx, cancelProbe := context.WithCancel(context.Background())
			flight = &missProbeFlight{
				done:    make(chan struct{}),
				cancel:  cancelProbe,
				waiters: 1,
			}
			missProbeFlights[cacheFileName] = flight
			probeHeaders := r.Header.Clone()
			missProbeFlightMu.Unlock()

			go func(f *missProbeFlight) {
				defer func() {
					missProbeFlightMu.Lock()
					if missProbeFlights[cacheFileName] == f {
						delete(missProbeFlights, cacheFileName)
					}
					missProbeFlightMu.Unlock()
					close(f.done)
					cancelProbe()
				}()

				// Probe the upstream CDN to fetch total size, Content-Type, ETag, and Last-Modified headers
				log.Printf("[Server] Cache MISS for %s. Probing upstream CDN for metadata...", key)
				PrepareForLiveUpstreamRequest(probeCtx, targetURL, cacheFileName)
				tSize, ctype, et, lm, _, perr := probeUpstream(probeCtx, targetURL, probeHeaders, nil)
				if perr != nil && isCapacityBackpressureError(perr) {
					if PreemptLowerPrioritySlot(probeCtx, SlotPriorityLivePrimary, cacheFileName, "Preempted after live probe backpressure") {
						log.Printf("[Server] Retrying upstream probe for %s after preempting lower-priority slot", key)
						tSize, ctype, et, lm, _, perr = probeUpstream(probeCtx, targetURL, probeHeaders, nil)
					}
				}
				if perr != nil {
					f.err = perr
					if errors.Is(perr, context.Canceled) {
						log.Printf("[Server] Upstream probe canceled for %s after all waiting clients disconnected", key)
						return
					}
					statusCode, statusMsg := probeErrorHTTPStatus(perr)
					f.httpStatus = statusCode
					f.httpMessage = statusMsg
					log.Printf("[Server] Upstream probe failed for %s (HTTP %d): %v", key, statusCode, perr)
					if cooldown > 0 {
						log.Printf("[Server] Recording refreshable probe failure cooldown for %s (HTTP %d, Window: %s)", key, statusCode, cooldown)
						GlobalRegistry.RecordFailedProbe(cacheFileName, statusCode, cooldown)
					}
					return
				}
				f.totalSize = tSize
				f.contentType = ctype
				f.etag = et
				f.lastMod = lm
			}(flight)
		}

		select {
		case <-flight.done:
		case <-r.Context().Done():
			missProbeFlightMu.Lock()
			flight.waiters--
			shouldCancel := flight.waiters == 0
			if shouldCancel && missProbeFlights[cacheFileName] == flight {
				delete(missProbeFlights, cacheFileName)
			}
			missProbeFlightMu.Unlock()
			if shouldCancel {
				flight.cancel()
			}
			log.Printf("[Server] Client disconnected while waiting for Cache MISS probe on %s", key)
			return
		}

		if flight.err != nil {
			statusCode := flight.httpStatus
			statusMsg := flight.httpMessage
			if statusCode < 400 {
				statusCode = http.StatusBadGateway
				statusMsg = "Bad Gateway"
			}
			http.Error(w, statusMsg, statusCode)
			return
		}

		totalSize := flight.totalSize
		probeContentType := flight.contentType
		etag := flight.etag
		lastMod := flight.lastMod

		// Fall back to MIME type by file extension if upstream didn't provide a specific video content-type
		if probeContentType == "" || strings.HasPrefix(strings.ToLower(probeContentType), "text/html") || probeContentType == "application/octet-stream" {
			probeContentType = getMimeTypeByExt(ext)
		}

		if r.Method == http.MethodHead {
			w.Header().Set("Content-Type", probeContentType)
			w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("X-Cache", "MISS")
			if etag != "" {
				w.Header().Set("ETag", etag)
			}
			if lastMod != "" {
				w.Header().Set("Last-Modified", lastMod)
			}
			w.WriteHeader(http.StatusOK)
			return
		}

		metaPath := ""
		if GlobalConfig == nil || GlobalConfig.UsesCacheDir() {
			metaPath = cacheFilePath + ".json"
		}
		partPath := filepath.Join(GlobalConfig.GetTmpDir(), cacheFileName+".part")

		// Construct candidate outside GlobalRegistry.Lock because NewFileCacheStateWithMeta calls AdmitToHybridL1WithContext / CanAdmitToDiskL1.
		candidate := NewFileCacheStateWithMeta(cacheFileName, targetURL, cacheFilePath, partPath, metaPath, probeContentType, etag, lastMod, totalSize, "live", metaHint)
		candidate.NextURLs = nextURLs
		candidate.NextMetaHints = nextMetaHints

		// Double-check if another concurrent request created FileCacheState during probe or admission check
		GlobalRegistry.Lock.Lock()
		existingState, exists := GlobalRegistry.Files[cacheFileName]
		if exists {
			state = existingState
			GlobalRegistry.Lock.Unlock()
			if candidate.ChunkManager != nil {
				candidate.ChunkManager.Close()
			}
			if candidate.LiveBuffer != nil {
				candidate.LiveBuffer.Clear()
			}
		} else {
			state = candidate
			GlobalRegistry.Files[cacheFileName] = state
			GlobalRegistry.Lock.Unlock()
		}
	} else {
		GlobalRegistry.Lock.Unlock()
		if r.Method == http.MethodHead {
			w.Header().Set("X-Cache", "MISS")
			w.Header().Set("Accept-Ranges", "bytes")
			state.Lock.Lock()
			if state.ContentType != "" {
				w.Header().Set("Content-Type", state.ContentType)
			}
			if state.TotalSize > 0 {
				w.Header().Set("Content-Length", strconv.FormatInt(state.TotalSize, 10))
			}
			if etag := normalizeHTTPETag(state.ETag); etag != "" {
				w.Header().Set("ETag", etag)
			}
			if state.LastModified != "" {
				w.Header().Set("Last-Modified", state.LastModified)
			}
			state.Lock.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}

		state.Lock.Lock()
		if len(nextURLs) > 0 {
			state.NextURLs = nextURLs
			state.NextMetaHints = nextMetaHints
		}
		if HasAnyMetadata(metaHint) {
			state.MetaHint = MergeVODMetadata(state.MetaHint, metaHint)
		}
		state.Lock.Unlock()
	}

	// Create request-bound CacheReader
	reader := NewCacheReader(r.Context(), state, r)
	defer reader.Close()

	// Check if all bytes are already completed before starting coordinator
	isCompleted := state.RangeSet.IsComplete(state.TotalSize)

	state.Lock.Lock()
	isYielding := state.IsYielding
	state.Lock.Unlock()

	// Spin up Upstream Download Coordinator if not active and file not fully completed
	// (If state is currently Yielding, defer waking coordinator until CacheReader crosses read threshold or requires uncached bytes)
	if !isCompleted && !isYielding {
		StartCoordinator(state, r.Header)
	}

	// Stream growing media content to client using http.ServeContent
	w.Header().Set("X-Cache", "MISS")
	w.Header().Set("Accept-Ranges", "bytes")
	state.Lock.Lock()
	contentType := state.ContentType
	rawETag := state.ETag
	rawLastMod := state.LastModified
	state.Lock.Unlock()
	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	etag, modTime := resolveServeContentValidators(&FileMeta{ETag: rawETag, LastModified: rawLastMod}, "")
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	serveMediaContent(w, r, cacheFileName, modTime, reader)
}

func handleDebugState(w http.ResponseWriter, r *http.Request) {
	data := collectDashboardSnapshot().toBaseMap()

	if idx := getGlobalCacheIndex(); idx != nil {
		diskCount, diskBytes, s3Count, s3Bytes, _ := idx.StatsByTier()
		data["s3_cached_objects"] = s3Count
		data["s3_cached_bytes"] = s3Bytes
		if GlobalConfig != nil {
			data["s3_max_bytes"] = GlobalConfig.GetS3MaxBytes()
		}
		data["disk_cached_objects"] = diskCount
		data["disk_cached_bytes"] = diskBytes
		data["cache_max_idle_age_seconds"] = int64(GlobalConfig.GetCacheMaxIdleAge().Seconds())
	}

	var s3Live S3ReadBufferLiveStats
	if s3b := extractS3Backend(GlobalStorage); s3b != nil && s3b.readBuffers != nil {
		s3Live = s3b.readBuffers.StatsSnapshot()
	}
	data["grace_telemetry"] = getGraceTelemetry().Snapshot(s3Live)
	data["dead_zone_telemetry"] = getDeadZoneTelemetry().Snapshot()
	if ca := getCacheAnalytics(); ca != nil {
		data["cache_analytics_summary"] = ca.SummarySnapshot()
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(data)
}

func handleAPICacheAnalytics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	tier := q.Get("tier")
	queueLimit := 50
	if rawLimit := strings.TrimSpace(q.Get("queue_limit")); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 {
			queueLimit = parsed
		}
	}
	ca := getCacheAnalytics()
	idx := getGlobalCacheIndex()
	resp := ca.BuildAnalyticsResponseWithLimit(idx, tier, queueLimit)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func handleAPICacheBackfillMetadata(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	idx := getGlobalCacheIndex()
	if idx == nil {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(MetadataBackfillReport{})
		return
	}
	force := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("force")), "true")
	if force && GlobalVODMetadataCache != nil {
		GlobalVODMetadataCache.ResetBackoff()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	rep := idx.BackfillMetadata(ctx, GlobalStorage, force)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

func handleAPICacheSimulate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var rawReq struct {
		Policy          string          `json:"policy"`
		Tier            string          `json:"tier"`
		CapacityBytes   int64           `json:"capacity_bytes"`
		S3CapacityBytes int64           `json:"s3_capacity_bytes"`
		MaxIdleHours    float64         `json:"max_idle_hours"`
		Weights         json.RawMessage `json:"weights"`
	}
	if r.Method == http.MethodPost && r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxAdminJSONBodyBytes)
		if err := json.NewDecoder(r.Body).Decode(&rawReq); err != nil && err.Error() != "EOF" {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "Invalid JSON simulation request: "+err.Error(), http.StatusBadRequest)
			return
		}
	}

	req := SimulateRequest{
		Policy:          rawReq.Policy,
		Tier:            rawReq.Tier,
		CapacityBytes:   rawReq.CapacityBytes,
		S3CapacityBytes: rawReq.S3CapacityBytes,
		MaxIdleHours:    rawReq.MaxIdleHours,
	}

	q := r.URL.Query()
	if req.Policy == "" {
		req.Policy = q.Get("policy")
	}
	if req.Tier == "" {
		req.Tier = q.Get("tier")
	}
	if req.CapacityBytes <= 0 {
		if rawCap := strings.TrimSpace(q.Get("capacity_bytes")); rawCap != "" {
			if parsed, err := strconv.ParseInt(rawCap, 10, 64); err == nil && parsed > 0 {
				req.CapacityBytes = parsed
			}
		}
	}
	if req.S3CapacityBytes <= 0 {
		if rawS3Cap := strings.TrimSpace(q.Get("s3_capacity_bytes")); rawS3Cap != "" {
			if parsed, err := strconv.ParseInt(rawS3Cap, 10, 64); err == nil && parsed > 0 {
				req.S3CapacityBytes = parsed
			}
		}
	}
	if req.MaxIdleHours <= 0 {
		if rawTTL := strings.TrimSpace(q.Get("ttl_hours")); rawTTL != "" {
			if parsed, err := strconv.ParseFloat(rawTTL, 64); err == nil && parsed > 0 {
				req.MaxIdleHours = parsed
			}
		}
	}

	if trimmedWeights := strings.TrimSpace(string(rawReq.Weights)); trimmedWeights != "" && trimmedWeights != "null" {
		normTier := normalizeSimulatorTier(req.Tier)
		ctx := EvictCtxL1Evict
		if normTier == "s3" || normTier == "hybrid" {
			ctx = EvictCtxS3Evict
		}
		wCopy := DefaultScoringWeightsForContext(ctx)
		if normTier == "hybrid" {
			l1Def := DefaultL1ScoringWeights()
			wCopy.L1SizeSharePenaltyWeight = l1Def.L1SizeSharePenaltyWeight
			wCopy.L1MovieAdmissionPenalty = l1Def.L1MovieAdmissionPenalty
			wCopy.L1AdmissionMargin = l1Def.L1AdmissionMargin
		}
		if err := json.Unmarshal([]byte(trimmedWeights), &wCopy); err != nil {
			http.Error(w, "Invalid scoring weights in simulation request: "+err.Error(), http.StatusBadRequest)
			return
		}
		req.Weights = &wCopy
	}

	stateDir := ""
	if GlobalConfig != nil {
		stateDir = GlobalConfig.GetStateDir()
	}
	resp, err := SimulateFromEventLog(stateDir, req)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to run cache simulation: %v", err), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func handleAPICacheSimulateSweep(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var rawReq struct {
		Tier         string          `json:"tier"`
		L1BaseBytes  int64           `json:"l1_base_bytes"`
		S3BaseBytes  int64           `json:"s3_base_bytes"`
		L1Capacities []int64         `json:"l1_capacities"`
		S3Capacities []int64         `json:"s3_capacities"`
		MaxIdleHours float64         `json:"max_idle_hours"`
		Weights      json.RawMessage `json:"weights"`
	}
	if r.Method == http.MethodPost && r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxAdminJSONBodyBytes)
		if err := json.NewDecoder(r.Body).Decode(&rawReq); err != nil && err.Error() != "EOF" {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "Invalid JSON sweep request: "+err.Error(), http.StatusBadRequest)
			return
		}
	}

	req := SimulateSweepRequest{
		Tier:         rawReq.Tier,
		L1BaseBytes:  rawReq.L1BaseBytes,
		S3BaseBytes:  rawReq.S3BaseBytes,
		L1Capacities: rawReq.L1Capacities,
		S3Capacities: rawReq.S3Capacities,
		MaxIdleHours: rawReq.MaxIdleHours,
	}
	q := r.URL.Query()
	if req.Tier == "" {
		req.Tier = q.Get("tier")
	}
	if req.L1BaseBytes <= 0 {
		if v := strings.TrimSpace(q.Get("l1_base_bytes")); v != "" {
			if parsed, err := strconv.ParseInt(v, 10, 64); err == nil && parsed > 0 {
				req.L1BaseBytes = parsed
			}
		}
	}
	if req.S3BaseBytes <= 0 {
		if v := strings.TrimSpace(q.Get("s3_base_bytes")); v != "" {
			if parsed, err := strconv.ParseInt(v, 10, 64); err == nil && parsed > 0 {
				req.S3BaseBytes = parsed
			}
		}
	}
	if req.MaxIdleHours <= 0 {
		if v := strings.TrimSpace(q.Get("ttl_hours")); v != "" {
			if parsed, err := strconv.ParseFloat(v, 64); err == nil && parsed > 0 {
				req.MaxIdleHours = parsed
			}
		}
	}

	if trimmedWeights := strings.TrimSpace(string(rawReq.Weights)); trimmedWeights != "" && trimmedWeights != "null" {
		effTier := strings.ToLower(strings.TrimSpace(req.Tier))
		if effTier != "hybrid" && effTier != "disk" && effTier != "s3" {
			effTier = inferDefaultSweepTier()
		}
		ctx := EvictCtxL1Evict
		if effTier == "s3" || effTier == "hybrid" {
			ctx = EvictCtxS3Evict
		}
		wCopy := DefaultScoringWeightsForContext(ctx)
		if effTier == "hybrid" {
			l1Def := DefaultL1ScoringWeights()
			wCopy.L1SizeSharePenaltyWeight = l1Def.L1SizeSharePenaltyWeight
			wCopy.L1MovieAdmissionPenalty = l1Def.L1MovieAdmissionPenalty
			wCopy.L1AdmissionMargin = l1Def.L1AdmissionMargin
		}
		if err := json.Unmarshal([]byte(trimmedWeights), &wCopy); err != nil {
			http.Error(w, "Invalid scoring weights in sweep request: "+err.Error(), http.StatusBadRequest)
			return
		}
		req.Weights = &wCopy
	}

	stateDir := ""
	if GlobalConfig != nil {
		stateDir = GlobalConfig.GetStateDir()
	}
	resp, err := SimulateCapacitySweep(stateDir, req)
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to run capacity sweep: %v", err), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func handleDebugCacheAnalyticsReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	ca := getCacheAnalytics()
	if ca != nil {
		if err := ca.Reset(); err != nil {
			http.Error(w, fmt.Sprintf("Failed to reset cache analytics: %v", err), http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status":   "ok",
		"reset_at": time.Now().UTC().Format(time.RFC3339),
	})
}

func handleAPIVersion(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate, max-age=0, private")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Expires", "0")
	_ = json.NewEncoder(w).Encode(map[string]string{
		"version": ServerInstanceID,
	})
}

func handleAPISessions(w http.ResponseWriter, r *http.Request) {
	userFilter := r.URL.Query().Get("user")
	if userFilter == "" {
		userFilter = r.URL.Query().Get("username")
	}

	activeSessions := GlobalRegistry.GetActiveSessions()
	filtered := make([]ClientSession, 0)
	for _, session := range activeSessions {
		session.URL = redactUpstreamURL(session.URL)
		if userFilter != "" {
			if strings.EqualFold(session.Username, userFilter) {
				filtered = append(filtered, session)
			}
		} else {
			filtered = append(filtered, session)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"count":    len(filtered),
		"user":     userFilter,
		"sessions": filtered,
	})
}

func loadDashboardHTML() ([]byte, error) {
	return embeddedWebFS.ReadFile("web/index.html")
}

func handleDashboardUI(w http.ResponseWriter, r *http.Request) {
	// Root endpoint serves index.html dashboard
	if r.URL.Path == "/" || r.URL.Path == "/index.html" {
		content, err := loadDashboardHTML()
		if err != nil {
			http.Error(w, "Dashboard HTML not found", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate, max-age=0, private, s-maxage=0")
		w.Header().Set("Pragma", "no-cache")
		w.Header().Set("Expires", "0")
		w.Header().Set("ETag", fmt.Sprintf("\"%s\"", ServerInstanceID))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(content)
		return
	}
	http.NotFound(w, r)
}

func base64DecodeSafe(str string) ([]byte, error) {
	// Standard base64 decoding with padding fixes
	str = strings.ReplaceAll(str, "-", "+")
	str = strings.ReplaceAll(str, "_", "/")
	switch len(str) % 4 {
	case 2:
		str += "=="
	case 3:
		str += "="
	}
	return base64.StdEncoding.DecodeString(str)
}

type trackingReader struct {
	reader            StorageReadSeeker
	onRead            func(off int64, n int)
	currOffset        int64
	lastEvictedOffset int64
}

func (tr *trackingReader) ReadAt(p []byte, off int64) (n int, err error) {
	n, err = tr.reader.ReadAt(p, off)
	if n > 0 {
		tr.onRead(off, n)
	}
	return n, err
}

func (tr *trackingReader) Seek(offset int64, whence int) (int64, error) {
	newPos, err := tr.reader.Seek(offset, whence)
	if err == nil {
		atomic.StoreInt64(&tr.currOffset, newPos)
		atomic.StoreInt64(&tr.lastEvictedOffset, newPos)
	}
	return newPos, err
}

func (tr *trackingReader) Read(p []byte) (n int, err error) {
	startOff := atomic.LoadInt64(&tr.currOffset)
	n, err = tr.reader.Read(p)
	if n > 0 {
		atomic.AddInt64(&tr.currOffset, int64(n))
		tr.onRead(startOff, n)
	}
	return n, err
}

func sanitizeCacheExt(ext string) string {
	if idx := strings.IndexAny(ext, "?#"); idx != -1 {
		ext = ext[:idx]
	}
	lower := strings.ToLower(ext)
	if lower == "" || lower == "." || lower == ".json" || lower == ".part" || lower == ".staging" || lower == ".tmp" || isAuxiliaryCacheFile("x"+lower) {
		return ".mkv"
	}
	return ext
}

func getCacheKeyAndExt(targetURL string) (string, string) {
	parsed, err := url.Parse(targetURL)
	if err != nil {
		// Fallback if URL parsing fails
		key := fmt.Sprintf("%x", md5.Sum([]byte(targetURL)))
		ext := sanitizeCacheExt(filepath.Ext(targetURL))
		return key, ext
	}

	// Reconstruct the URL without query parameters or fragments
	cleanURL := parsed.Scheme + "://" + parsed.Host + parsed.Path
	key := fmt.Sprintf("%x", md5.Sum([]byte(cleanURL)))

	ext := sanitizeCacheExt(filepath.Ext(parsed.Path))
	return key, ext
}

func lookupActiveRegistryFile(key string) (*FileCacheState, bool) {
	if GlobalRegistry == nil || key == "" {
		return nil, false
	}
	GlobalRegistry.Lock.RLock()
	defer GlobalRegistry.Lock.RUnlock()
	if fileState, exists := GlobalRegistry.Files[key]; exists && fileState != nil {
		return fileState, true
	}
	for k, f := range GlobalRegistry.Files {
		if f != nil && (k == key || strings.HasPrefix(k, key+".") || strings.TrimSuffix(k, filepath.Ext(k)) == key) {
			return f, true
		}
	}
	return nil, false
}

func handleCancelHydration(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	forceParam := r.URL.Query().Get("force")
	force := strings.EqualFold(forceParam, "true") || forceParam == "1"
	if key == "" || !force {
		var body struct {
			Key   string `json:"key"`
			Force bool   `json:"force"`
		}
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxAdminJSONBodyBytes)
			if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
				if key == "" {
					key = body.Key
				}
				if body.Force {
					force = true
				}
			} else {
				var maxBytesErr *http.MaxBytesError
				if errors.As(err, &maxBytesErr) {
					http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
					return
				}
			}
		}
	}

	if key == "" {
		http.Error(w, "Missing 'key' parameter", http.StatusBadRequest)
		return
	}

	fileState, exists := lookupActiveRegistryFile(key)
	if !exists {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"success": true,
			"message": "Hydration not active (already cancelled or completed)",
			"key":     key,
		})
		return
	}

	fileState.Lock.Lock()
	activeClients := len(fileState.Clients)
	fileState.Lock.Unlock()
	if activeClients > 0 && !force {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"success":        false,
			"message":        fmt.Sprintf("Hydration has %d active viewer(s); pass force=true to cancel", activeClients),
			"key":            key,
			"active_clients": activeClients,
		})
		return
	}

	log.Printf("[Server] Received admin cancel request for hydration: %s (force=%v, active_clients=%d)", key, force, activeClients)
	CancelCoordinator(fileState)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"message": "Hydration cancelled successfully",
		"key":     key,
	})
}

func handleAddWorker(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" && r.Body != nil {
		var body struct {
			Key string `json:"key"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxAdminJSONBodyBytes)
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			key = body.Key
		} else {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
				return
			}
		}
	}
	if key == "" {
		http.Error(w, "Missing 'key' parameter", http.StatusBadRequest)
		return
	}

	maxWorkers := 2
	if GlobalConfig != nil {
		maxWorkers = GlobalConfig.GetMaxUpstreamWorkers()
	}
	if maxWorkers <= 1 {
		http.Error(w, "MAX_UPSTREAM_WORKERS must be > 1 to add an additional worker", http.StatusConflict)
		return
	}

	fileState, exists := lookupActiveRegistryFile(key)
	if !exists {
		http.Error(w, "Hydration not active", http.StatusNotFound)
		return
	}

	fileState.Lock.Lock()
	writerActive := fileState.WriterActive
	isCommitting := fileState.IsCommitting
	isYielding := fileState.IsYielding
	isProbe := fileState.IsProbe
	hasStarving := hasUncoveredStarvingLocked(fileState)
	isComplete := fileState.RangeSet != nil && fileState.RangeSet.IsComplete(fileState.TotalSize)
	fileState.Lock.Unlock()

	if !writerActive || isCommitting || isYielding || isProbe || isComplete {
		http.Error(w, "Hydration is not in an active downloadable state", http.StatusConflict)
		return
	}
	if hasStarving {
		http.Error(w, "Cannot manually add worker while a player skip event is active", http.StatusConflict)
		return
	}

	fileState.WorkersLock.Lock()
	activeWorkers := len(fileState.ActiveWorkers)
	fileState.WorkersLock.Unlock()
	if activeWorkers >= maxWorkers {
		http.Error(w, fmt.Sprintf("Maximum upstream workers already active (%d/%d)", activeWorkers, maxWorkers), http.StatusConflict)
		return
	}
	if !CanAcquireUpstreamSlot(SlotPriorityBoost, fileState.URL) {
		http.Error(w, "No spare upstream provider slot available for an additional worker", http.StatusConflict)
		return
	}

	mid, _, _, ok := findLargestGapMidpoint(fileState)
	if !ok {
		http.Error(w, "No remaining gap large enough for an additional worker", http.StatusConflict)
		return
	}

	fileState.Lock.Lock()
	if fileState.ManualAddWorkerChan == nil {
		fileState.ManualAddWorkerChan = make(chan struct{}, 1)
	}
	addCh := fileState.ManualAddWorkerChan
	notifyCh := fileState.NotifyChan
	fileState.Lock.Unlock()

	select {
	case addCh <- struct{}{}:
	default:
	}
	if notifyCh != nil {
		select {
		case notifyCh <- struct{}{}:
		default:
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"success":  true,
		"message":  "Requested additional upstream worker",
		"key":      key,
		"midpoint": mid,
	})
}

func getMimeTypeByExt(ext string) string {
	ext = strings.ToLower(ext)
	switch ext {
	case ".mp4", ".m4v":
		return "video/mp4"
	case ".mkv":
		return "video/x-matroska"
	case ".ts":
		return "video/mp2t"
	case ".avi":
		return "video/x-msvideo"
	case ".mov":
		return "video/quicktime"
	case ".webm":
		return "video/webm"
	default:
		return "video/x-matroska"
	}
}

func parseSingleByteRange(rangeHeader string, totalSize int64) (start, end int64, hasBounded bool) {
	rangeHeader = strings.TrimSpace(rangeHeader)
	if !strings.HasPrefix(strings.ToLower(rangeHeader), "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(rangeHeader[len("bytes="):])
	if spec == "" || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	startStr := strings.TrimSpace(parts[0])
	endStr := strings.TrimSpace(parts[1])

	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 || totalSize <= 0 {
			return 0, 0, false
		}
		start = totalSize - suffix
		if start < 0 {
			start = 0
		}
		return start, totalSize - 1, true
	}

	parsedStart, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || parsedStart < 0 {
		return 0, 0, false
	}
	if totalSize > 0 && parsedStart >= totalSize {
		return 0, 0, false
	}

	if endStr == "" {
		if totalSize > 0 && (totalSize-parsedStart) <= s3ProbeMaxBytes {
			return parsedStart, totalSize - 1, true
		}
		return parsedStart, 0, false
	}

	parsedEnd, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || parsedEnd < parsedStart {
		return 0, 0, false
	}
	if totalSize > 0 && parsedEnd >= totalSize {
		parsedEnd = totalSize - 1
	}
	return parsedStart, parsedEnd, true
}
