package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	upstreamSessionURLDefaultTTL = 1 * time.Hour
	upstreamSessionURLMaxTTL     = 1 * time.Hour

	skimmarrHeaderUpstreamMode    = "X-Skimmarr-Upstream-Mode"
	skimmarrHeaderReadTimeout     = "X-Skimmarr-Read-Timeout"
	skimmarrHeaderExcludeProfiles = "X-Skimmarr-Exclude-Profiles"
	skimmarrHeaderStatelessProxy  = "X-Skimmarr-Stateless-Proxy"
	skimmarrHeaderProfileID       = "X-Skimmarr-Profile-Id"
)

type excludeProfileIDCtxKey struct{}

func withExcludeProfileID(ctx context.Context, profileID int64) context.Context {
	if ctx == nil || profileID <= 0 {
		return ctx
	}
	return context.WithValue(ctx, excludeProfileIDCtxKey{}, profileID)
}

func excludeProfileIDFromContext(ctx context.Context) int64 {
	if ctx == nil {
		return 0
	}
	if pid, ok := ctx.Value(excludeProfileIDCtxKey{}).(int64); ok && pid > 0 {
		return pid
	}
	return 0
}

func isDispatcharrVODURL(rawURL string) bool {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return false
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return false
	}
	return strings.Contains(u.Path, "/proxy/vod/")
}

func applySkimmarrUpstreamHeaders(req *http.Request, rawURL string, mode string, readTimeout time.Duration, excludeProfileID int64) {
	if req == nil || !isDispatcharrVODURL(rawURL) {
		return
	}
	if mode != "" {
		req.Header.Set(skimmarrHeaderUpstreamMode, mode)
	}
	if readTimeout > 0 {
		sec := readTimeout.Seconds()
		if sec < 1 {
			sec = 1
		} else if sec > 30 {
			sec = 30
		}
		sec = float64(int(sec*10+0.5)) / 10
		req.Header.Set(skimmarrHeaderReadTimeout, strconv.FormatFloat(sec, 'f', -1, 64))
	}
	if excludeProfileID > 0 {
		req.Header.Set(skimmarrHeaderExcludeProfiles, strconv.FormatInt(excludeProfileID, 10))
	}
}

func parseResponseStatelessHeaders(resp *http.Response) (isStateless bool, profileID int64) {
	if resp == nil {
		return false, 0
	}
	isStateless = strings.TrimSpace(resp.Header.Get(skimmarrHeaderStatelessProxy)) == "1"
	if raw := strings.TrimSpace(resp.Header.Get(skimmarrHeaderProfileID)); raw != "" {
		if pid, err := strconv.ParseInt(raw, 10, 64); err == nil && pid > 0 {
			profileID = pid
		}
	}
	return isStateless, profileID
}

type sessionRedirectObserverKey struct{}

type sessionRedirectObserver struct {
	mu       sync.Mutex
	lastURL  string
	lastTTL  time.Duration
	callback func(sessionURL string, ttl time.Duration)
}

func (o *sessionRedirectObserver) notify(sessionURL string, ttl time.Duration) {
	if o == nil || o.callback == nil {
		return
	}
	o.mu.Lock()
	if o.lastURL == sessionURL && o.lastTTL == ttl {
		o.mu.Unlock()
		return
	}
	o.lastURL = sessionURL
	o.lastTTL = ttl
	cb := o.callback
	o.mu.Unlock()
	cb(sessionURL, ttl)
}

func withSessionRedirectObserver(ctx context.Context, fn func(sessionURL string, ttl time.Duration)) context.Context {
	if ctx == nil || fn == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionRedirectObserverKey{}, &sessionRedirectObserver{callback: fn})
}

func notifySessionRedirectObserver(ctx context.Context, sessionURL string, ttl time.Duration) {
	if ctx == nil {
		return
	}
	if obs, ok := ctx.Value(sessionRedirectObserverKey{}).(*sessionRedirectObserver); ok && obs != nil {
		obs.notify(sessionURL, ttl)
	}
}

func isCacheableDispatcharrSessionRedirect(origURL, nextURL *url.URL, resp *http.Response) (time.Duration, bool) {
	if resp == nil || origURL == nil || nextURL == nil {
		return 0, false
	}
	if resp.StatusCode != http.StatusMovedPermanently && resp.StatusCode != http.StatusPermanentRedirect {
		return 0, false
	}

	cc := strings.ToLower(resp.Header.Get("Cache-Control"))
	if strings.Contains(cc, "no-store") {
		return 0, false
	}

	if !strings.EqualFold(origURL.Scheme, nextURL.Scheme) || !strings.EqualFold(origURL.Host, nextURL.Host) {
		return 0, false
	}
	if nextURL.String() == origURL.String() {
		return 0, false
	}

	isSessionURL := false
	if strings.HasPrefix(nextURL.Path, "/proxy/vod/") {
		for _, seg := range strings.Split(nextURL.Path, "/") {
			if strings.HasPrefix(seg, "vod_") {
				isSessionURL = true
				break
			}
		}
	}
	if !isSessionURL && strings.HasPrefix(nextURL.Query().Get("session_id"), "vod_") {
		isSessionURL = true
	}
	if !isSessionURL {
		return 0, false
	}

	ttl := upstreamSessionURLDefaultTTL
	if cc != "" {
		for _, part := range strings.Split(cc, ",") {
			part = strings.TrimSpace(part)
			if strings.HasPrefix(part, "max-age=") {
				raw := strings.TrimSpace(strings.TrimPrefix(part, "max-age="))
				raw = strings.Trim(raw, "\"")
				if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
					ttl = time.Duration(secs) * time.Second
					if ttl > upstreamSessionURLMaxTTL {
						ttl = upstreamSessionURLMaxTTL
					}
				}
				break
			}
		}
	}
	return ttl, true
}

func shouldInvalidateSessionURLStatus(statusCode int) bool {
	return statusCode == http.StatusUnauthorized ||
		statusCode == http.StatusForbidden ||
		statusCode == http.StatusNotFound ||
		statusCode == http.StatusGone ||
		statusCode == http.StatusTooManyRequests ||
		statusCode >= 500
}

var sensitiveUpstreamQueryParams = map[string]struct{}{
	"username":      {},
	"user":          {},
	"password":      {},
	"pass":          {},
	"pwd":           {},
	"token":         {},
	"auth":          {},
	"key":           {},
	"api_key":       {},
	"apikey":        {},
	"secret":        {},
	"sig":           {},
	"signature":     {},
	"access_token":  {},
	"jwt":           {},
	"hdnts":         {},
	"hdnea":         {},
	"session_token": {},
}

func isAllowedUpstreamURL(u *url.URL) bool {
	return isAllowedUpstreamURLForConfig(GlobalConfig, u)
}

func isAllowedUpstreamURLForConfig(cfg *Config, u *url.URL) bool {
	if u == nil {
		return false
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return false
	}
	allowedHosts := cfg.GetAllowedHosts()
	if len(allowedHosts) == 0 {
		return true
	}
	for _, entry := range allowedHosts {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.Contains(entry, ":") {
			if strings.EqualFold(u.Host, entry) {
				return true
			}
			continue
		}
		if strings.EqualFold(u.Host, entry) || strings.EqualFold(u.Hostname(), entry) {
			return true
		}
	}
	return false
}

func propagateRedirectCookies(req *http.Request, via []*http.Request) {
	if req == nil || req.URL == nil || len(via) == 0 {
		return
	}
	hasCookies := req.Response != nil && len(req.Response.Cookies()) > 0
	if !hasCookies {
		for i := 1; i < len(via); i++ {
			if via[i] != nil && via[i].Response != nil && len(via[i].Response.Cookies()) > 0 {
				hasCookies = true
				break
			}
		}
	}
	if !hasCookies {
		return
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		return
	}
	for i := 1; i < len(via); i++ {
		prev, cur := via[i-1], via[i]
		if prev != nil && prev.URL != nil && cur != nil && cur.Response != nil {
			if cookies := cur.Response.Cookies(); len(cookies) > 0 {
				jar.SetCookies(prev.URL, cookies)
			}
		}
	}
	last := via[len(via)-1]
	if last != nil && last.URL != nil && req.Response != nil {
		if cookies := req.Response.Cookies(); len(cookies) > 0 {
			jar.SetCookies(last.URL, cookies)
		}
	}
	existing := make(map[string]bool)
	for _, c := range req.Cookies() {
		existing[c.Name] = true
	}
	for _, c := range jar.Cookies(req.URL) {
		if !existing[c.Name] {
			req.AddCookie(c)
			existing[c.Name] = true
		}
	}
}

func redactUpstreamURL(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return raw
	}
	changed := false
	if u.User != nil {
		u.User = url.User("REDACTED")
		changed = true
	}
	if u.Path != "" {
		segs := strings.Split(u.Path, "/")
		pathChanged := false
		for i := 0; i+3 < len(segs); i++ {
			seg := strings.ToLower(segs[i])
			if seg != "movie" && seg != "movies" && seg != "series" && seg != "live" && seg != "timeshift" {
				continue
			}
			if i >= 2 && strings.EqualFold(segs[i-2], "proxy") && strings.EqualFold(segs[i-1], "vod") {
				continue
			}
			if segs[i+1] != "" && segs[i+2] != "" && segs[i+3] != "" {
				if segs[i+1] != "REDACTED" || segs[i+2] != "REDACTED" {
					segs[i+1] = "REDACTED"
					segs[i+2] = "REDACTED"
					pathChanged = true
				}
			}
		}
		if pathChanged {
			u.Path = strings.Join(segs, "/")
			u.RawPath = ""
			changed = true
		}
	}
	if u.RawQuery != "" {
		q := u.Query()
		qChanged := false
		for k, vals := range q {
			if _, sensitive := sensitiveUpstreamQueryParams[strings.ToLower(k)]; sensitive {
				for idx := range vals {
					if vals[idx] != "REDACTED" {
						vals[idx] = "REDACTED"
						qChanged = true
					}
				}
				q[k] = vals
			}
		}
		if qChanged {
			u.RawQuery = q.Encode()
			changed = true
		}
	}
	if !changed {
		return raw
	}
	return u.String()
}

func redactUpstreamURLs(urls []string) []string {
	if len(urls) == 0 {
		return nil
	}
	out := make([]string, len(urls))
	for i, u := range urls {
		out[i] = redactUpstreamURL(u)
	}
	return out
}

func upstreamCheckRedirect(req *http.Request, via []*http.Request) error {
	return upstreamCheckRedirectForConfig(GlobalConfig, req, via)
}

func upstreamCheckRedirectForConfig(cfg *Config, req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}

	if !isAllowedUpstreamURLForConfig(cfg, req.URL) {
		host := ""
		if req.URL != nil {
			host = req.URL.Host
		}
		return fmt.Errorf("redirect blocked to unauthorized host: %s", host)
	}

	// Copy request headers from the last hop
	lastReq := via[len(via)-1]

	// Explicitly carry over the User-Agent
	if ua := lastReq.Header.Get("User-Agent"); ua != "" {
		req.Header.Set("User-Agent", ua)
	}

	// Copy other common media headers
	headersToCopy := []string{
		"Referer", "Accept", "Accept-Language",
		"Accept-Encoding", "X-Playback-Session-Id",
	}
	for _, h := range headersToCopy {
		if v := lastReq.Header.Get(h); v != "" {
			req.Header.Set(h, v)
		}
	}

	// Propagate cookies strictly within this single request's redirect chain.
	propagateRedirectCookies(req, via)

	if len(via) > 0 && req.Response != nil {
		if ttl, ok := isCacheableDispatcharrSessionRedirect(via[0].URL, req.URL, req.Response); ok {
			notifySessionRedirectObserver(req.Context(), req.URL.String(), ttl)
		}
	}

	return nil
}

var UpstreamHTTPClient *http.Client

// NewHTTPClientForConfig constructs an isolated upstream HTTP client configured
// with cfg's TLS verification and ALLOWED_HOSTS redirect policy.
func NewHTTPClientForConfig(cfg *Config) *http.Client {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       90 * time.Second,
		ReadBufferSize:        512 * 1024, // 512KB read buffer for high-bandwidth 1Gbps+ streams
		// Disable TLS certificate verification if configured (default true for legacy IPTV compatibility)
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: cfg.GetUpstreamTLSInsecureSkipVerify(),
		},
	}

	return &http.Client{
		Transport: transport,
		Jar:       nil,
		Timeout:   0, // Unlimited timeout for long-lived streams (handled by Transport timeouts)
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return upstreamCheckRedirectForConfig(cfg, req, via)
		},
	}
}

func InitHTTPClient() {
	// Cookies are NOT stored in a shared process-wide jar; redirect cookies are
	// propagated per-request inside upstreamCheckRedirect to prevent cross-user leakage.
	client := NewHTTPClientForConfig(GlobalConfig)
	// Preserve legacy GlobalConfig dynamic lookup for tests that mutate GlobalConfig after InitHTTPClient.
	client.CheckRedirect = upstreamCheckRedirect
	UpstreamHTTPClient = client
}

// readWithIdleTimeout reads from r while enforcing a per-read idle timeout via
// request-context cancellation instead of mutating deadlines on pooled net.Conn
// sockets (which breaks HTTP/1.1 keep-alive idle connections).
func readWithIdleTimeout(ctx context.Context, r io.Reader, buf []byte, timeout time.Duration, cancelReq context.CancelFunc) (int, error) {
	if timeout <= 0 || cancelReq == nil {
		return r.Read(buf)
	}
	var done atomic.Bool
	var timedOut atomic.Bool
	timer := time.AfterFunc(timeout, func() {
		if done.CompareAndSwap(false, true) {
			timedOut.Store(true)
			cancelReq()
		}
	})
	n, err := r.Read(buf)
	won := done.CompareAndSwap(false, true)
	timer.Stop()
	if !won && timedOut.Load() && err != nil && ctx.Err() == nil {
		return n, context.DeadlineExceeded
	}
	return n, err
}

type ProbeMethod string

const (
	ProbeMethodRange    ProbeMethod = "range"
	ProbeMethodStandard ProbeMethod = "standard"
)

var (
	probeMethodsMu sync.RWMutex
	probeMethods   = make(map[string]ProbeMethod)
)

func GetProbeMethod(host string) ProbeMethod {
	if host == "" {
		return ProbeMethodRange
	}
	probeMethodsMu.RLock()
	defer probeMethodsMu.RUnlock()
	if method, exists := probeMethods[host]; exists {
		return method
	}
	return ProbeMethodRange
}

func SetProbeMethod(host string, method ProbeMethod) {
	if host == "" {
		return
	}
	probeMethodsMu.Lock()
	defer probeMethodsMu.Unlock()
	probeMethods[host] = method
}

func GetCleanHost(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	host := parsed.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return host
}

func isThrottledUA(ua string) bool {
	if strings.TrimSpace(ua) == "" {
		return true
	}
	uaLower := strings.ToLower(ua)
	throttledKeywords := []string{
		"lavf", "ffmpeg", "libavformat", "avformat",
		"gstreamer", "libsoup", "stagefright", "androidmediaplayer", "dalvik",
		"curl", "wget", "python", "requests", "libcurl", "go-http-client", "aria2", "httpie",
		"unknown", "internal", "null",
	}
	for _, kw := range throttledKeywords {
		if strings.Contains(uaLower, kw) {
			return true
		}
	}
	return false
}

func CopySafeHeaders(src, dst http.Header) {
	CopySafeHeadersForConfig(GlobalConfig, src, dst)
}

func CopySafeHeadersForConfig(cfg *Config, src, dst http.Header) {
	if dst == nil {
		return
	}
	if src != nil {
		for k, vv := range src {
			kLower := strings.ToLower(k)
			if kLower == "range" || kLower == "connection" || kLower == "host" || kLower == "accept-encoding" || strings.HasPrefix(kLower, "if-") || strings.HasPrefix(kLower, "sec-fetch-") {
				continue
			}
			for _, v := range vv {
				dst.Add(k, v)
			}
		}
	}

	mode := cfg.GetUpstreamUserAgentMode()
	fallbackUA := cfg.GetUpstreamUserAgent()

	switch mode {
	case "force":
		dst.Set("User-Agent", fallbackUA)
	case "smart":
		currentUA := dst.Get("User-Agent")
		if isThrottledUA(currentUA) {
			dst.Set("User-Agent", fallbackUA)
		}
	case "passthrough":
		currentUA := dst.Get("User-Agent")
		if strings.TrimSpace(currentUA) == "" || strings.EqualFold(currentUA, "unknown") {
			dst.Set("User-Agent", fallbackUA)
		}
	default:
		currentUA := dst.Get("User-Agent")
		if isThrottledUA(currentUA) {
			dst.Set("User-Agent", fallbackUA)
		}
	}

	if dst.Get("Accept") == "" {
		dst.Set("Accept", "*/*")
	}
}

