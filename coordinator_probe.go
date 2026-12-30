package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type asyncProbeKind int

const (
	probeKindHedge asyncProbeKind = iota
	probeKindBreakout
	probeKindStarving
)

type asyncProbeResult struct {
	stallOffset      int64
	goodOffset       int64
	err              error
	excludeProfileID int64
	kind             asyncProbeKind
	isPrehydrating   bool
}

// asyncProbeRunner executes at most one non-blocking dead-zone probe goroutine per
// FileCacheState coordinator and delivers results back over ResultCh so all state
// mutations stay single-threaded inside runCoordinator.
type asyncProbeRunner struct {
	parentCtx context.Context
	state     *FileCacheState
	resultCh  chan asyncProbeResult
	wg        sync.WaitGroup

	active       bool
	activeOffset int64
	activeKind   asyncProbeKind
	activeCancel context.CancelFunc
}

func newAsyncProbeRunner(parentCtx context.Context, state *FileCacheState) *asyncProbeRunner {
	return &asyncProbeRunner{
		parentCtx: parentCtx,
		state:     state,
		resultCh:  make(chan asyncProbeResult, 4),
	}
}

func (r *asyncProbeRunner) ResultCh() <-chan asyncProbeResult {
	if r == nil {
		return nil
	}
	return r.resultCh
}

func (r *asyncProbeRunner) HasActive() bool {
	return r != nil && r.active
}

func (r *asyncProbeRunner) IsProbingOffset(offset int64) bool {
	return r != nil && r.active && r.activeOffset == offset
}

func (r *asyncProbeRunner) UpgradeKind(offset int64, kind asyncProbeKind) bool {
	if r == nil || !r.active || r.activeOffset != offset {
		return false
	}
	if kind > r.activeKind {
		r.activeKind = kind
	}
	return true
}

func (r *asyncProbeRunner) Start(stallOffset int64, excludeProfileID int64, kind asyncProbeKind, isPrehydrating bool) bool {
	if r == nil || r.active || r.parentCtx.Err() != nil {
		return false
	}
	probeCtx, probeCancel := context.WithCancel(withExcludeProfileID(r.parentCtx, excludeProfileID))
	r.active = true
	r.activeOffset = stallOffset
	r.activeKind = kind
	r.activeCancel = probeCancel

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer probeCancel()
		goodOffset, err := probeNextReadableOffsetWithStateFn(probeCtx, r.state, stallOffset)
		res := asyncProbeResult{
			stallOffset:      stallOffset,
			goodOffset:       goodOffset,
			err:              err,
			excludeProfileID: excludeProfileID,
			kind:             kind,
			isPrehydrating:   isPrehydrating,
		}
		select {
		case r.resultCh <- res:
		case <-r.parentCtx.Done():
		}
	}()
	return true
}

func (r *asyncProbeRunner) Consume(res asyncProbeResult) asyncProbeResult {
	if r == nil {
		return res
	}
	// Preserve any in-flight kind upgrade (e.g. hedge -> starving) applied while the probe ran.
	if r.active && r.activeOffset == res.stallOffset && r.activeKind > res.kind {
		res.kind = r.activeKind
	}
	if r.activeCancel != nil {
		r.activeCancel()
		r.activeCancel = nil
	}
	r.active = false
	r.activeOffset = 0
	r.activeKind = probeKindHedge
	return res
}

func (r *asyncProbeRunner) Wait() {
	if r == nil {
		return
	}
	if r.activeCancel != nil {
		r.activeCancel()
		r.activeCancel = nil
	}
	r.wg.Wait()
	r.active = false
}

const statelessProbeTransportHeadroom = 1500 * time.Millisecond

type deadZoneProbeOptions struct {
	State            *FileCacheState
	Hops             []int64
	HopTimeout       time.Duration
	SkipRefinement   bool
	ExcludeProfileID int64
}

func defaultProbeNextReadableOffsetWithState(ctx context.Context, state *FileCacheState, stallOffset int64) (int64, error) {
	var targetURL, userAgent string
	var totalSize int64
	var rs *RangeSet
	var isPrehydrating bool
	if state != nil {
		state.Lock.Lock()
		targetURL = state.URL
		totalSize = state.TotalSize
		userAgent = state.UpstreamUserAgent
		rs = state.RangeSet
		state.Lock.Unlock()
		isPrehydrating = state.IsBackgroundPrehydrating()
	}
	if probeNextReadableOffsetFn != nil {
		return probeNextReadableOffsetFn(ctx, targetURL, stallOffset, totalSize, userAgent)
	}
	opts := deadZoneProbeOptions{
		State:            state,
		Hops:             liveDeadZoneProbeHops,
		HopTimeout:       liveDeadZoneProbeHopTimeout,
		SkipRefinement:   false,
		ExcludeProfileID: excludeProfileIDFromContext(ctx),
	}
	if isPrehydrating {
		opts.Hops = prehydrateDeadZoneProbeHops
		opts.HopTimeout = prehydrateDeadZoneProbeHopTimeout
		opts.SkipRefinement = true
	}
	goodOffset, _, err := probeNextReadableOffsetWithOptions(ctx, targetURL, stallOffset, totalSize, userAgent, rs, opts)
	return goodOffset, err
}

func probeNextReadableOffset(ctx context.Context, targetURL string, stallOffset int64, totalSize int64, userAgent string) (int64, error) {
	goodOffset, _, err := probeNextReadableOffsetDetailed(ctx, targetURL, stallOffset, totalSize, userAgent, nil)
	return goodOffset, err
}

// probeNextReadableOffsetDetailed probes forward exponentially (+256KB..+16MB) using a bounded
// 2s per-hop context, strict HTTP 206 Partial Content validation, and 4KB payload verification,
// then runs bounded binary-search refinement down to 256KB granularity and records telemetry.
func probeNextReadableOffsetDetailed(ctx context.Context, targetURL string, stallOffset int64, totalSize int64, userAgent string, rs *RangeSet) (int64, deadZoneProbeRecord, error) {
	return probeNextReadableOffsetWithOptions(ctx, targetURL, stallOffset, totalSize, userAgent, rs, deadZoneProbeOptions{})
}

func probeNextReadableOffsetWithOptions(ctx context.Context, targetURL string, stallOffset int64, totalSize int64, userAgent string, rs *RangeSet, opts deadZoneProbeOptions) (int64, deadZoneProbeRecord, error) {
	startTime := time.Now()
	rec := deadZoneProbeRecord{
		TargetURL: targetURL,
	}
	if stallOffset < 0 {
		stallOffset = 0
	}

	hops := opts.Hops
	if len(hops) == 0 {
		hops = liveDeadZoneProbeHops
	}
	maxHop := hops[len(hops)-1]
	for _, h := range hops {
		if h > maxHop {
			maxHop = h
		}
	}
	hopTimeout := opts.HopTimeout
	if hopTimeout <= 0 {
		hopTimeout = liveDeadZoneProbeHopTimeout
	}

	var cachedBound int64
	hasCachedBound := false
	if rs != nil && totalSize > 0 {
		if gs, ge, found := rs.FindNextGap(stallOffset, totalSize); found && gs == stallOffset && ge < totalSize && (ge-stallOffset) <= maxHop {
			cachedBound = ge
			hasCachedBound = true
		}
	}

	var probeApp *App
	if opts.State != nil {
		probeApp = opts.State.runtimeApp()
	}
	if probeApp != nil {
		probeApp.addInFlightProbe(1)
		defer probeApp.addInFlightProbe(-1)
	}
	probeCfg := probeApp.runtimeConfig()
	probeClient := &http.Client{Timeout: 0}
	var baseCheckRedirect func(*http.Request, []*http.Request) error
	baseClient := probeApp.runtimeHTTPClient()
	if baseClient != nil && baseClient != http.DefaultClient {
		probeClient.Transport = baseClient.Transport
		probeClient.Jar = baseClient.Jar
		baseCheckRedirect = baseClient.CheckRedirect
	} else {
		probeClient.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: probeCfg.GetUpstreamTLSInsecureSkipVerify()},
		}
	}
	if baseCheckRedirect != nil {
		probeClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			if err := baseCheckRedirect(req, via); err != nil {
				return err
			}
			if len(via) > 0 && req.Response != nil {
				if ttl, ok := isCacheableDispatcharrSessionRedirect(via[0].URL, req.URL, req.Response); ok {
					notifySessionRedirectObserver(req.Context(), req.URL.String(), ttl)
				}
			}
			return nil
		}
	} else {
		probeClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			return upstreamCheckRedirectForConfig(probeCfg, req, via)
		}
	}

	var probeSessionURL string
	if opts.State != nil && !opts.State.IsStatelessDispatcharrProxy() {
		probeSessionURL = opts.State.GetUpstreamSessionURL()
	}

	var srcHeader http.Header
	if strings.TrimSpace(userAgent) != "" {
		srcHeader = make(http.Header)
		srcHeader.Set("User-Agent", userAgent)
	}

	probeAt := func(probeStart int64) (ok bool, canceled bool) {
		if ctx != nil && ctx.Err() != nil {
			return false, true
		}
		probeEnd := probeStart + 4096 - 1
		if totalSize > 0 && probeEnd >= totalSize {
			probeEnd = totalSize - 1
		}
		expected := probeEnd - probeStart + 1
		if expected <= 0 {
			return false, false
		}

		reqURL := targetURL
		usingSessionURL := false
		isStatelessState := opts.State != nil && opts.State.IsStatelessDispatcharrProxy()
		if !isStatelessState {
			if opts.State != nil {
				if sessURL := opts.State.GetUpstreamSessionURL(); sessURL != "" {
					reqURL = sessURL
					probeSessionURL = sessURL
					usingSessionURL = true
				} else if probeSessionURL != "" {
					reqURL = probeSessionURL
					usingSessionURL = true
				}
			} else if probeSessionURL != "" {
				reqURL = probeSessionURL
				usingSessionURL = true
			}
		} else {
			probeSessionURL = ""
		}

		hopCtxTimeout := hopTimeout
		if isStatelessState && isDispatcharrVODURL(targetURL) {
			hopCtxTimeout += statelessProbeTransportHeadroom
		}
		hopCtx, hopCancel := context.WithTimeout(ctx, hopCtxTimeout)
		defer hopCancel()
		if !isStatelessState {
			hopCtx = withSessionRedirectObserver(hopCtx, func(sessURL string, ttl time.Duration) {
				if opts.State != nil && opts.State.IsStatelessDispatcharrProxy() {
					return
				}
				probeSessionURL = sessURL
				if opts.State != nil {
					opts.State.SetUpstreamSessionURL(sessURL, ttl)
				}
			})
		}

		req, err := http.NewRequestWithContext(hopCtx, "GET", reqURL, nil)
		if err != nil {
			return false, false
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", probeStart, probeEnd))
		CopySafeHeadersForConfig(probeApp.runtimeConfig(), srcHeader, req.Header)
		applySkimmarrUpstreamHeaders(req, targetURL, "probe", hopTimeout, opts.ExcludeProfileID)

		rec.ProbeRequests++
		resp, err := probeClient.Do(req)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return false, true
			}
			var ne net.Error
			isTimeout := errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) || (errors.As(err, &ne) && ne.Timeout())
			if isTimeout {
				rec.ProbeTimeouts++
			} else if usingSessionURL {
				probeSessionURL = ""
				if opts.State != nil {
					opts.State.ClearUpstreamSessionURL(reqURL)
				}
			}
			log.Printf("[DeadZoneProbe] Probe at offset %d failed: %v", probeStart, err)
			return false, false
		}

		if isStateless, _ := parseResponseStatelessHeaders(resp); isStateless && opts.State != nil {
			opts.State.MarkStatelessDispatcharrProxy()
			probeSessionURL = ""
			usingSessionURL = false
		}

		if resp.StatusCode == http.StatusPartialContent {
			buf := make([]byte, expected)
			n, rerr := io.ReadFull(resp.Body, buf)
			_ = resp.Body.Close()
			if rerr == nil || (rerr == io.EOF && n > 0 && totalSize > 0 && probeEnd == totalSize-1) {
				return true, false
			}
			if ctx != nil && ctx.Err() != nil {
				return false, true
			}
			var ne net.Error
			isTimeout := errors.Is(rerr, context.DeadlineExceeded) || os.IsTimeout(rerr) || (errors.As(rerr, &ne) && ne.Timeout())
			if isTimeout {
				rec.ProbeTimeouts++
			} else if usingSessionURL {
				probeSessionURL = ""
				if opts.State != nil {
					opts.State.ClearUpstreamSessionURL(reqURL)
				}
			}
			log.Printf("[DeadZoneProbe] Probe body read at offset %d failed: %v", probeStart, rerr)
			return false, false
		}

		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusGatewayTimeout {
			rec.ProbeTimeouts++
		}
		if usingSessionURL && shouldInvalidateSessionURLStatus(resp.StatusCode) {
			probeSessionURL = ""
			if opts.State != nil {
				opts.State.ClearUpstreamSessionURL(reqURL)
			}
		}
		log.Printf("[DeadZoneProbe] Probe at offset %d returned HTTP %d (expected 206)", probeStart, resp.StatusCode)
		return false, false
	}

	lo := stallOffset
	var hi int64 = -1
	var coarseHopSize int64

	for _, hop := range hops {
		if ctx != nil && ctx.Err() != nil {
			rec.Canceled = true
			rec.Duration = time.Since(startTime)
			if dt := probeApp.runtimeDeadZoneTelemetry(); dt != nil {
				dt.RecordProbe(rec)
			}
			return 0, rec, ctx.Err()
		}

		probeStart := stallOffset + hop
		if hasCachedBound && probeStart >= cachedBound {
			hi = cachedBound
			coarseHopSize = cachedBound - stallOffset
			break
		}
		if totalSize > 0 && probeStart >= totalSize {
			break
		}

		ok, canceled := probeAt(probeStart)
		if canceled {
			rec.Canceled = true
			rec.Duration = time.Since(startTime)
			if dt := probeApp.runtimeDeadZoneTelemetry(); dt != nil {
				dt.RecordProbe(rec)
			}
			return 0, rec, ctx.Err()
		}
		if ok {
			hi = probeStart
			coarseHopSize = hop
			break
		}
		lo = probeStart
	}

	if hi < 0 && hasCachedBound {
		hi = cachedBound
		coarseHopSize = cachedBound - stallOffset
	}

	if hi < 0 {
		if rec.ProbeTimeouts > 0 && opts.State != nil {
			opts.State.ClearUpstreamSessionURL(probeSessionURL)
			log.Printf("[DeadZoneProbe] Exhausted probe window with %d timeout(s); cleared cached upstream session URL so next attempt gets a fresh session", rec.ProbeTimeouts)
		}
		rec.Found = false
		rec.CoarseHopSize = maxHop + 1
		rec.Duration = time.Since(startTime)
		if dt := probeApp.runtimeDeadZoneTelemetry(); dt != nil {
			dt.RecordProbe(rec)
		}
		return 0, rec, fmt.Errorf("no readable offset found within %dMB probe window", maxHop/(1024*1024))
	}

	refined := hi
	if !opts.SkipRefinement && (hi-lo) > 512*1024 {
		refineDeadline := time.Now().Add(4 * time.Second)
		for iter := 0; iter < 4 && (hi-lo) > 256*1024 && time.Now().Before(refineDeadline); iter++ {
			if ctx != nil && ctx.Err() != nil {
				break
			}
			mid := lo + (hi-lo)/2
			mid = (mid / 4096) * 4096
			if mid <= lo || mid >= hi {
				break
			}
			ok, canceled := probeAt(mid)
			if canceled {
				break
			}
			if ok {
				hi = mid
				refined = mid
			} else {
				lo = mid
			}
		}
	}

	rec.Found = true
	rec.CoarseHopSize = coarseHopSize
	rec.RefinedSize = refined - stallOffset
	if coarseHopSize > rec.RefinedSize {
		rec.BytesSaved = coarseHopSize - rec.RefinedSize
	}
	rec.Duration = time.Since(startTime)
	if dt := probeApp.runtimeDeadZoneTelemetry(); dt != nil {
		dt.RecordProbe(rec)
	}

	log.Printf("[DeadZoneProbe] Found readable bytes at offset %d (+%d KB from stalled %d, coarse +%d KB, saved %d KB)",
		refined, rec.RefinedSize/1024, stallOffset, coarseHopSize/1024, rec.BytesSaved/1024)

	return refined, rec, nil
}

func parseContainerHeader(data []byte) (contentType string, tailStartOffset int64, isFastStart bool) {
	n := len(data)
	tailStartOffset = -1
	if n >= 4 && binary.BigEndian.Uint32(data[0:4]) == 0x1A45DFA3 {
		hasCues, cuesOffset := GetMkvCuesOffset(data)
		if hasCues && cuesOffset > 0 {
			tailStartOffset = cuesOffset
		}
		return "video/x-matroska", tailStartOffset, false
	}
	if n >= 8 {
		firstBoxType := string(data[4:8])
		if firstBoxType == "ftyp" || firstBoxType == "free" || firstBoxType == "wide" || firstBoxType == "skip" || firstBoxType == "moov" || firstBoxType == "mdat" {
			fastStart, moovOffset, hasMdatSize := IsMp4FastStart(data)
			if !fastStart && hasMdatSize && moovOffset > 0 {
				tailStartOffset = moovOffset
			}
			return "video/mp4", tailStartOffset, fastStart || moovOffset == 0
		}
	}
	return "", -1, false
}

func readHeaderPrefix(state *FileCacheState, file *os.File) []byte {
	if state == nil {
		return nil
	}
	avail := state.RangeSet.AvailableFrom(0)
	isHeaderReady := avail >= 128*1024 || (state.TotalSize > 0 && avail >= state.TotalSize)
	if !isHeaderReady {
		return nil
	}
	state.Lock.Lock()
	lb := state.LiveBuffer
	partPath := state.PartPath
	finalPath := state.Path
	state.Lock.Unlock()

	buf := make([]byte, 128*1024)
	n := 0
	if lb != nil {
		n, _ = lb.ReadAt(buf, 0)
	}
	if n == 0 && file != nil {
		n, _ = file.ReadAt(buf, 0)
	}
	if n == 0 {
		for _, p := range []string{partPath, finalPath} {
			if p == "" {
				continue
			}
			if f, err := os.Open(p); err == nil {
				n, _ = f.ReadAt(buf, 0)
				_ = f.Close()
				if n > 0 {
					break
				}
			}
		}
	}
	if n <= 0 {
		return nil
	}
	return buf[:n]
}

func sniffStateTailMetaOffset(state *FileCacheState, file *os.File) int64 {
	if state == nil {
		return 0
	}
	data := readHeaderPrefix(state, file)
	if len(data) == 0 {
		return 0
	}
	contentType, tailStartOffset, _ := parseContainerHeader(data)
	if contentType != "" {
		state.Lock.Lock()
		if state.ContentType == "" || state.ContentType == "application/octet-stream" {
			state.ContentType = contentType
		}
		state.Lock.Unlock()
	}
	return validTailMetaOffset(state.TotalSize, tailStartOffset)
}

func sniffAndSchedulePrefetch(state *FileCacheState, file *os.File) {
	state.Lock.Lock()
	if state.Sniffed || state.IsPrehydrating {
		state.Lock.Unlock()
		return
	}
	state.Lock.Unlock()

	avail := state.RangeSet.AvailableFrom(0)
	data := readHeaderPrefix(state, file)
	if len(data) > 0 {
		state.Lock.Lock()
		state.Sniffed = true
		state.Lock.Unlock()
		log.Printf("[Coord] Initial header bytes available. Sniffing media container...")

		contentType, tailStartOffset, isFastStart := parseContainerHeader(data)
		if contentType != "" {
			state.Lock.Lock()
			state.ContentType = contentType
			state.Lock.Unlock()
		}

		app := state.runtimeApp()
		if validTail := validTailMetaOffset(state.TotalSize, tailStartOffset); validTail > 0 {
			state.SetTailMetaOffset(validTail)
			if reg := app.runtimeRegistry(); reg != nil {
				reg.SetKeyTailMetaOffset(state.Key, validTail)
			}
		}

		if tailStartOffset > 0 && tailStartOffset < state.TotalSize && tailStartOffset > avail {
			cfg := app.runtimeConfig()
			if cfg == nil || !cfg.GetEnableTailPrefetch() || cfg.GetMaxUpstreamWorkers() < 2 {
				return
			}
			tailBytes := state.TotalSize - tailStartOffset
			if tailBytes > 0 {
				if !state.RangeSet.Contains(tailStartOffset) {
					state.Lock.Lock()
					state.PendingTailPrefetchOffset = tailStartOffset
					state.Lock.Unlock()
					safeSignal(state.NotifyChan)
					log.Printf("[Coord] Non-faststart container detected. Scheduled exact tail prefetch from byte offset %d (%d bytes)", tailStartOffset, tailBytes)
				} else {
					log.Printf("[Coord] Metadata tail bytes already cached. Skipping pre-fetch.")
				}
			}
		} else if isFastStart {
			log.Printf("[Coord] Fast-start container detected. Metadata localized in header.")
		}
	}
}
