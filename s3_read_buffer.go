package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	s3ReadMinWindowBytes   int64 = 2 * 1024 * 1024
	s3ReadMaxWindowBytes   int64 = 8 * 1024 * 1024
	s3ReadNearForwardBytes int64 = 16 * 1024 * 1024
	s3ReadStreamSliceSize  int   = 64 * 1024
	s3ReadMaxRetries       int   = 2
	s3ProbeMaxBytes        int64 = 256 * 1024
)

var (
	errS3SpanUnavailable = errors.New("s3 span unavailable")
)

type s3RangeOpener func(ctx context.Context, off, length int64) (io.ReadCloser, error)

type s3ClientBucketKey struct {
	Key       string
	ClientIP  string
	UserAgent string
	Username  string
}

func makeS3ClientBucketKey(key string, info S3ReadClientInfo) s3ClientBucketKey {
	ua := strings.TrimSpace(strings.ToLower(info.UserAgent))
	if ua == "" {
		ua = "unknown"
	}
	return s3ClientBucketKey{
		Key:       key,
		ClientIP:  getIPOnly(strings.TrimSpace(info.ClientIP)),
		UserAgent: ua,
		Username:  strings.ToLower(strings.TrimSpace(info.Username)),
	}
}

// s3BufSpan represents a contiguous streaming byte window [start, start+capacity).
// Completed spans (done == true && err == nil) are immutable and may be shallow-shared
// across heads in the same bucket via refCount.
type s3BufSpan struct {
	start    int64
	capacity atomic.Int64

	mu       sync.Mutex
	data     []byte
	done     bool
	err      error
	fetching bool
	waiters  int
	notify   chan struct{}

	refCount atomic.Int32
}

func newS3BufSpan(start, capacity int64) *s3BufSpan {
	initCap := int(capacity)
	if initCap > 512*1024 {
		initCap = 512 * 1024
	}
	if initCap < 0 {
		initCap = 0
	}
	sp := &s3BufSpan{
		start:  start,
		data:   make([]byte, 0, initCap),
		notify: make(chan struct{}),
	}
	sp.capacity.Store(capacity)
	sp.refCount.Store(1)
	return sp
}

func (s *s3BufSpan) retain() {
	s.refCount.Add(1)
}

func (s *s3BufSpan) release() {
	if s.refCount.Add(-1) == 0 {
		s.mu.Lock()
		s.data = nil
		s.mu.Unlock()
	}
}

func (s *s3BufSpan) endOffset() int64 {
	return s.start + s.capacity.Load()
}

func (s *s3BufSpan) isUsable() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	usable := s.err == nil && (!s.done || len(s.data) > 0)
	s.mu.Unlock()
	return usable
}

func (s *s3BufSpan) bufferedBytes() int64 {
	s.mu.Lock()
	n := int64(len(s.data))
	s.mu.Unlock()
	return n
}

func (s *s3BufSpan) appendData(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	s.mu.Lock()
	s.data = append(s.data, chunk...)
	oldCh := s.notify
	s.notify = make(chan struct{})
	close(oldCh)
	s.mu.Unlock()
}

func (s *s3BufSpan) finish(err error) {
	s.mu.Lock()
	s.fetching = false
	s.done = true
	s.err = err
	if err == nil {
		s.capacity.Store(int64(len(s.data)))
	}
	close(s.notify)
	s.mu.Unlock()
}

func (s *s3BufSpan) finishCanceledPrefix(cancelErr error) bool {
	s.mu.Lock()
	s.fetching = false
	s.done = true
	if len(s.data) > 0 {
		s.capacity.Store(int64(len(s.data)))
		s.err = nil
		close(s.notify)
		s.mu.Unlock()
		return true
	}
	s.err = cancelErr
	close(s.notify)
	s.mu.Unlock()
	return false
}

func (s *s3BufSpan) waitAndRead(ctx context.Context, off int64, dst []byte) (n int, retry bool, err error) {
	s.mu.Lock()
	s.waiters++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.waiters--
		s.mu.Unlock()
	}()

	for {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return 0, false, cerr
			}
		}

		s.mu.Lock()
		availLen := int64(len(s.data))
		if off < s.start {
			s.mu.Unlock()
			return 0, true, nil
		}
		rel := off - s.start
		if rel < availLen {
			copyLen := int64(len(dst))
			if rem := availLen - rel; copyLen > rem {
				copyLen = rem
			}
			n = copy(dst, s.data[rel:rel+copyLen])
			s.mu.Unlock()
			return n, false, nil
		}
		if s.done {
			ferr := s.err
			s.mu.Unlock()
			if ferr != nil {
				return 0, false, ferr
			}
			return 0, true, nil
		}
		ch := s.notify
		s.mu.Unlock()

		if ctx != nil {
			select {
			case <-ch:
			case <-ctx.Done():
				return 0, false, ctx.Err()
			}
		} else {
			<-ch
		}
	}
}

func isNonRetryableS3ReadErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, errS3SpanUnavailable) ||
		errors.Is(err, ErrStorageCircuitOpen) ||
		isS3NotFoundError(err) {
		return true
	}
	var statusErr interface{ HTTPStatusCode() int }
	if errors.As(err, &statusErr) {
		code := statusErr.HTTPStatusCode()
		if code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests {
			return true
		}
	}
	return false
}

func shouldRecordS3ReadHealthFailure(err error) bool {
	if err == nil {
		return false
	}
	return !errors.Is(err, errS3SpanUnavailable) &&
		!isS3NotFoundError(err) &&
		!errors.Is(err, context.Canceled)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	if ctx == nil {
		<-t.C
		return nil
	}
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func fetchSpanStreaming(
	app *App,
	fetchCtx context.Context,
	span *s3BufSpan,
	opener s3RangeOpener,
	idleTimeout time.Duration,
	recordHealth bool,
	allowShortEOF bool,
) bool {
	if idleTimeout <= 0 {
		idleTimeout = defaultS3ReadIdleTimeout
	}

	tmp := make([]byte, s3ReadStreamSliceSize)
	var lastErr error
	retryDelays := []time.Duration{150 * time.Millisecond, 350 * time.Millisecond}
	maxAttempts := 1 + s3ReadMaxRetries
	progressed := false

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if fetchCtx.Err() != nil {
			return span.finishCanceledPrefix(fetchCtx.Err())
		}

		span.mu.Lock()
		curLen := int64(len(span.data))
		spanCap := span.capacity.Load()
		span.mu.Unlock()

		rem := spanCap - curLen
		if rem <= 0 {
			span.finish(nil)
			return true
		}
		reqOff := span.start + curLen

		attemptCtx, attemptCancel := context.WithCancel(fetchCtx)
		var idleTimer *time.Timer
		if idleTimeout > 0 {
			idleTimer = time.AfterFunc(idleTimeout, attemptCancel)
		}

		rc, err := opener(attemptCtx, reqOff, rem)
		if err != nil {
			if idleTimer != nil {
				idleTimer.Stop()
			}
			timedOut := fetchCtx.Err() == nil && attemptCtx.Err() != nil && errors.Is(err, context.Canceled)
			attemptCancel()
			if fetchCtx.Err() != nil {
				return span.finishCanceledPrefix(fetchCtx.Err())
			}
			if timedOut {
				err = context.DeadlineExceeded
			}
			lastErr = err
			if isNonRetryableS3ReadErr(err) {
				if recordHealth && shouldRecordS3ReadHealthFailure(err) {
					app.recordS3Failure(err)
				}
				span.finish(err)
				return false
			}
			if attempt+1 < maxAttempts {
				delayIdx := attempt
				if delayIdx >= len(retryDelays) {
					delayIdx = len(retryDelays) - 1
				}
				if delayErr := sleepWithContext(fetchCtx, retryDelays[delayIdx]); delayErr != nil {
					return span.finishCanceledPrefix(delayErr)
				}
				continue
			}
			break
		}

		var readErr error
		gotBytesThisAttempt := false
		for {
			span.mu.Lock()
			stillNeed := span.capacity.Load() - int64(len(span.data))
			span.mu.Unlock()
			if stillNeed <= 0 {
				break
			}
			toRead := len(tmp)
			if int64(toRead) > stillNeed {
				toRead = int(stillNeed)
			}
			if idleTimer != nil {
				idleTimer.Reset(idleTimeout)
			}
			n, rerr := rc.Read(tmp[:toRead])
			if n > 0 {
				if !gotBytesThisAttempt && recordHealth {
					app.recordS3Success()
				}
				gotBytesThisAttempt = true
				progressed = true
				span.appendData(tmp[:n])
			}
			if rerr != nil {
				if rerr == io.EOF {
					readErr = nil
				} else {
					readErr = rerr
				}
				break
			}
		}
		_ = rc.Close()
		if idleTimer != nil {
			idleTimer.Stop()
		}
		timedOut := fetchCtx.Err() == nil && attemptCtx.Err() != nil && errors.Is(readErr, context.Canceled)
		attemptCancel()

		if fetchCtx.Err() != nil {
			return span.finishCanceledPrefix(fetchCtx.Err())
		}
		if timedOut {
			readErr = context.DeadlineExceeded
		}

		span.mu.Lock()
		filled := int64(len(span.data))
		spanCap = span.capacity.Load()
		span.mu.Unlock()

		if readErr == nil && (filled >= spanCap || (allowShortEOF && filled > 0)) {
			if recordHealth && !gotBytesThisAttempt {
				app.recordS3Success()
			}
			span.finish(nil)
			return true
		}
		if readErr == nil && filled < spanCap {
			readErr = io.ErrUnexpectedEOF
		}

		lastErr = readErr
		if isNonRetryableS3ReadErr(readErr) {
			if recordHealth && shouldRecordS3ReadHealthFailure(readErr) {
				app.recordS3Failure(readErr)
			}
			span.finish(readErr)
			return false
		}

		if gotBytesThisAttempt && maxAttempts < 2+s3ReadMaxRetries {
			maxAttempts++
		}
		if attempt+1 < maxAttempts {
			delayIdx := attempt
			if delayIdx >= len(retryDelays) {
				delayIdx = len(retryDelays) - 1
			}
			if delayErr := sleepWithContext(fetchCtx, retryDelays[delayIdx]); delayErr != nil {
				return span.finishCanceledPrefix(delayErr)
			}
		}
	}

	if lastErr == nil {
		if progressed {
			lastErr = io.ErrUnexpectedEOF
		} else {
			lastErr = errors.New("s3 streaming read failed")
		}
	}
	if recordHealth && shouldRecordS3ReadHealthFailure(lastErr) {
		app.recordS3Failure(lastErr)
	}
	span.finish(lastErr)
	return false
}

// s3SlidingBuffer manages a per-head sliding byte buffer [playhead-lookback, playhead+ahead)
// with asynchronous streaming prefetching and adaptive range window sizes.
type s3SlidingBuffer struct {
	manager        *s3ReadBufferManager
	bucketKey      s3ClientBucketKey
	key            string
	totalSize      int64
	chunkSize      int64
	maxBufferBytes int64
	aheadBytes     int64
	lookbackBytes  int64
	idleTimeout    time.Duration
	ephemeral      bool
	recordHealth   bool
	opener         s3RangeOpener

	mu            sync.Mutex
	spans         []*s3BufSpan
	playhead      int64
	limitEnd      int64
	hasBounded    bool
	nextWinSize   int64
	activeConns   int
	totalServed   int64
	idleSince     time.Time
	graceTimer    *time.Timer
	closed        bool
	prefetchStop  bool
	prefetchWake  chan struct{}
	spanNotify    chan struct{}
	prefetchRun   bool
	prefetchCtx   context.Context
	prefetchAbort context.CancelFunc
	jumpCancel    context.CancelFunc
	prefetchWg    *sync.WaitGroup
}

func newS3SlidingBuffer(
	manager *s3ReadBufferManager,
	bucketKey s3ClientBucketKey,
	key string,
	totalSize int64,
	chunkSize int64,
	maxBufferBytes int64,
	aheadBytes int64,
	lookbackBytes int64,
	idleTimeout time.Duration,
	startOffset int64,
	limitEnd int64,
	hasBounded bool,
	ephemeral bool,
	recordHealth bool,
	opener s3RangeOpener,
) *s3SlidingBuffer {
	if maxBufferBytes <= 0 {
		maxBufferBytes = defaultS3ReadBufferSize
	}
	if aheadBytes <= 0 {
		aheadBytes = maxBufferBytes / 4
		if aheadBytes <= 0 {
			aheadBytes = maxBufferBytes
		}
	}
	if lookbackBytes < 0 {
		lookbackBytes = 0
	}
	if startOffset < 0 {
		startOffset = 0
	}
	if totalSize > 0 && (limitEnd <= 0 || limitEnd > totalSize) {
		limitEnd = totalSize
	}

	b := &s3SlidingBuffer{
		manager:        manager,
		bucketKey:      bucketKey,
		key:            key,
		totalSize:      totalSize,
		chunkSize:      chunkSize,
		maxBufferBytes: maxBufferBytes,
		aheadBytes:     aheadBytes,
		lookbackBytes:  lookbackBytes,
		idleTimeout:    idleTimeout,
		ephemeral:      ephemeral,
		recordHealth:   recordHealth,
		opener:         opener,
		playhead:       startOffset,
		limitEnd:       limitEnd,
		hasBounded:     hasBounded,
		prefetchWake:   make(chan struct{}, 1),
	}
	b.nextWinSize = b.initialWinSize()
	return b
}

func (b *s3SlidingBuffer) initialWinSize() int64 {
	w := s3ReadMinWindowBytes
	if b.aheadBytes > 0 && b.aheadBytes < w {
		w = b.aheadBytes
	}
	if w <= 0 {
		w = 64 * 1024
	}
	return w
}

func (b *s3SlidingBuffer) signalSpanChangeLocked() {
	if b.spanNotify != nil {
		close(b.spanNotify)
		b.spanNotify = nil
	}
}

func (b *s3SlidingBuffer) attachLocked(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.graceTimer != nil {
		b.graceTimer.Stop()
		b.graceTimer = nil
	}
	b.idleSince = time.Time{}
	b.prefetchStop = false
	if b.prefetchAbort != nil {
		b.prefetchAbort()
	}
	b.prefetchCtx, b.prefetchAbort = context.WithCancel(ctx)
}

func (b *s3SlidingBuffer) detachLocked() *sync.WaitGroup {
	b.prefetchStop = true
	if b.jumpCancel != nil {
		b.jumpCancel()
		b.jumpCancel = nil
	}
	if b.prefetchAbort != nil {
		b.prefetchAbort()
		b.prefetchAbort = nil
	}
	b.signalSpanChangeLocked()
	b.signalPrefetchLocked()
	return b.prefetchWg
}

func (b *s3SlidingBuffer) signalPrefetchLocked() {
	if b.prefetchWake == nil {
		return
	}
	select {
	case b.prefetchWake <- struct{}{}:
	default:
	}
}

func (b *s3SlidingBuffer) ensurePrefetchLocked(ctx context.Context) {
	if b.closed || b.prefetchStop {
		return
	}
	if b.prefetchCtx == nil {
		if ctx == nil {
			ctx = context.Background()
		}
		b.prefetchCtx, b.prefetchAbort = context.WithCancel(ctx)
	}
	if b.prefetchRun {
		b.signalPrefetchLocked()
		return
	}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	b.prefetchWg = wg
	b.prefetchRun = true
	runCtx := b.prefetchCtx
	go b.prefetchLoop(runCtx, wg)
}

func (b *s3SlidingBuffer) effectiveEndLocked(limitEnd int64) int64 {
	end := b.totalSize
	if b.hasBounded && b.limitEnd > 0 && (end <= 0 || b.limitEnd < end) {
		end = b.limitEnd
	}
	if limitEnd > 0 && (end <= 0 || limitEnd < end) {
		end = limitEnd
	}
	return end
}

func (b *s3SlidingBuffer) spanCoversLocked(off int64) *s3BufSpan {
	for _, sp := range b.spans {
		if off >= sp.start && off < sp.endOffset() {
			return sp
		}
	}
	return nil
}

func (b *s3SlidingBuffer) hasSpanAtLocked(off int64) bool {
	return b.spanCoversLocked(off) != nil
}

func (b *s3SlidingBuffer) totalSpanBytesLocked() int64 {
	var total int64
	for _, sp := range b.spans {
		total += sp.bufferedBytes()
	}
	return total
}

func (b *s3SlidingBuffer) insertSpanLocked(sp *s3BufSpan) {
	b.spans = append(b.spans, sp)
	sort.Slice(b.spans, func(i, j int) bool {
		return b.spans[i].start < b.spans[j].start
	})
	b.signalSpanChangeLocked()
}

func (b *s3SlidingBuffer) removeSpanLocked(target *s3BufSpan) {
	for i, sp := range b.spans {
		if sp == target {
			b.spans = append(b.spans[:i], b.spans[i+1:]...)
			sp.release()
			b.signalSpanChangeLocked()
			return
		}
	}
}

func (b *s3SlidingBuffer) pruneFailedSpansLocked() {
	kept := b.spans[:0]
	for _, sp := range b.spans {
		sp.mu.Lock()
		failed := sp.done && sp.err != nil && sp.waiters == 0
		sp.mu.Unlock()
		if failed {
			sp.release()
			continue
		}
		kept = append(kept, sp)
	}
	b.spans = kept
}

func (b *s3SlidingBuffer) clearSpansLocked() {
	for _, sp := range b.spans {
		if sp != nil {
			sp.release()
		}
	}
	b.spans = nil
	b.signalSpanChangeLocked()
}

func (b *s3SlidingBuffer) evictOutsideWindowLocked(playhead int64, isJump bool) {
	minKeep := playhead - b.lookbackBytes
	if minKeep < 0 {
		minKeep = 0
	}
	aheadEnd := playhead + b.aheadBytes

	kept := b.spans[:0]
	for _, sp := range b.spans {
		sp.mu.Lock()
		inUse := sp.waiters > 0 || sp.fetching
		sp.mu.Unlock()
		if inUse {
			kept = append(kept, sp)
			continue
		}
		spEnd := sp.endOffset()
		if spEnd <= minKeep {
			sp.release()
			continue
		}
		if isJump && sp.start >= aheadEnd {
			sp.release()
			continue
		}
		kept = append(kept, sp)
	}
	b.spans = kept

	for b.totalSpanBytesLocked() > b.maxBufferBytes {
		evictIdx := -1
		for i, sp := range b.spans {
			sp.mu.Lock()
			inUse := sp.waiters > 0 || sp.fetching
			sp.mu.Unlock()
			if inUse {
				continue
			}
			if sp.endOffset() <= playhead {
				evictIdx = i
				break
			}
			if sp.start >= aheadEnd {
				evictIdx = i
			}
		}
		if evictIdx == -1 {
			break
		}
		victim := b.spans[evictIdx]
		b.spans = append(b.spans[:evictIdx], b.spans[evictIdx+1:]...)
		victim.release()
	}
}

func (b *s3SlidingBuffer) trimLookbackLocked(minForwardFloor int64) int64 {
	var freed int64
	protectedEnd := b.playhead + minForwardFloor
	kept := b.spans[:0]
	for _, sp := range b.spans {
		sp.mu.Lock()
		inUse := sp.waiters > 0 || sp.fetching
		sz := int64(len(sp.data))
		sp.mu.Unlock()
		if inUse || sp.endOffset() > b.playhead || (sp.start <= b.playhead && sp.endOffset() > b.playhead) || sp.start >= protectedEnd {
			kept = append(kept, sp)
			continue
		}
		sp.release()
		freed += sz
	}
	b.spans = kept
	return freed
}

func (b *s3SlidingBuffer) computeWindowLenLocked(off int64, effectiveEnd int64, winSize int64) int64 {
	if effectiveEnd > 0 && off >= effectiveEnd {
		return 0
	}
	maxEnd := effectiveEnd
	for _, sp := range b.spans {
		if sp.start > off && (maxEnd <= 0 || sp.start < maxEnd) {
			maxEnd = sp.start
			break
		}
	}
	if b.chunkSize > 0 {
		chunkEnd := ((off / b.chunkSize) + 1) * b.chunkSize
		if maxEnd <= 0 || chunkEnd < maxEnd {
			maxEnd = chunkEnd
		}
	}
	if maxEnd <= 0 {
		if winSize <= 0 {
			return b.initialWinSize()
		}
		return winSize
	}
	if maxEnd <= off {
		return 0
	}
	avail := maxEnd - off
	if winSize <= 0 {
		winSize = b.initialWinSize()
	}
	if avail < winSize {
		return avail
	}
	return winSize
}

func (b *s3SlidingBuffer) nextFetchTargetLocked() (gapStart int64, winLen int64, ok bool) {
	effEnd := b.effectiveEndLocked(0)
	if effEnd > 0 && b.playhead >= effEnd {
		return 0, 0, false
	}

	aheadLimit := b.playhead + b.aheadBytes
	if effEnd > 0 && aheadLimit > effEnd {
		aheadLimit = effEnd
	}
	if b.hasBounded && b.limitEnd > 0 && aheadLimit > b.limitEnd {
		aheadLimit = b.limitEnd
	}

	cursor := b.playhead
	for cursor < aheadLimit {
		sp := b.spanCoversLocked(cursor)
		if sp != nil {
			cursor = sp.endOffset()
			continue
		}
		winSize := b.nextWinSize
		if cursor == b.playhead && winSize > s3ReadMinWindowBytes && !b.hasSpanAtLocked(b.playhead) {
			winSize = b.initialWinSize()
		}
		maxAvail := aheadLimit - cursor
		if b.ephemeral && b.hasBounded && b.limitEnd > 0 {
			maxAvail = b.limitEnd - cursor
		}
		if winSize > maxAvail && maxAvail > 0 {
			winSize = maxAvail
		}
		wLen := b.computeWindowLenLocked(cursor, aheadLimit, winSize)
		if wLen <= 0 {
			return 0, 0, false
		}
		return cursor, wLen, true
	}
	return 0, 0, false
}

func (b *s3SlidingBuffer) prefetchLoop(runCtx context.Context, wg *sync.WaitGroup) {
	defer func() {
		b.mu.Lock()
		b.prefetchRun = false
		b.jumpCancel = nil
		b.signalSpanChangeLocked()
		b.mu.Unlock()
		wg.Done()
	}()

	for {
		if runCtx.Err() != nil {
			return
		}

		b.mu.Lock()
		if b.closed || b.prefetchStop || runCtx.Err() != nil {
			b.mu.Unlock()
			return
		}
		gapStart, winLen, ok := b.nextFetchTargetLocked()
		if !ok {
			b.mu.Unlock()
			select {
			case <-b.prefetchWake:
				continue
			case <-runCtx.Done():
				return
			}
		}

		mgr := b.manager
		b.mu.Unlock()
		if mgr != nil && !b.ephemeral {
			mgr.EnforceGlobalCap()
		}

		b.mu.Lock()
		if b.closed || b.prefetchStop || runCtx.Err() != nil {
			b.mu.Unlock()
			return
		}
		gapStart, winLen, ok = b.nextFetchTargetLocked()
		if !ok {
			b.mu.Unlock()
			continue
		}

		span := newS3BufSpan(gapStart, winLen)
		span.fetching = true
		b.insertSpanLocked(span)

		nextWin := b.nextWinSize * 2
		if nextWin < s3ReadMinWindowBytes {
			nextWin = s3ReadMinWindowBytes
		}
		if nextWin > s3ReadMaxWindowBytes {
			nextWin = s3ReadMaxWindowBytes
		}
		if b.aheadBytes > 0 && nextWin > b.aheadBytes {
			nextWin = b.aheadBytes
		}
		b.nextWinSize = nextWin

		fetchCtx, fetchCancel := context.WithCancel(runCtx)
		b.jumpCancel = fetchCancel
		idleTimeout := b.idleTimeout
		opener := b.opener
		recordHealth := b.recordHealth
		allowShortEOF := b.totalSize <= 0
		b.mu.Unlock()

		var app *App
		if b.manager != nil {
			app = b.manager.runtimeApp()
		}
		success := fetchSpanStreaming(app, fetchCtx, span, opener, idleTimeout, recordHealth, allowShortEOF)
		fetchCancel()

		b.mu.Lock()
		b.jumpCancel = nil
		if !success {
			span.mu.Lock()
			emptyOrErr := len(span.data) == 0 && span.err != nil
			waiters := span.waiters
			spanErr := span.err
			span.mu.Unlock()
			isPlayheadSpan := b.playhead >= span.start && b.playhead < span.endOffset()
			if emptyOrErr && waiters == 0 && (!isPlayheadSpan || errors.Is(spanErr, context.Canceled)) {
				b.removeSpanLocked(span)
			}
			if spanErr != nil && !errors.Is(spanErr, context.Canceled) && runCtx.Err() == nil && !b.prefetchStop {
				b.mu.Unlock()
				select {
				case <-b.prefetchWake:
				case <-runCtx.Done():
					return
				}
				continue
			}
		} else {
			b.evictOutsideWindowLocked(b.playhead, false)
		}
		b.mu.Unlock()
	}
}

func (b *s3SlidingBuffer) prepareReadTargetLocked(ctx context.Context, off int64, limitEnd int64, startPrefetch bool) (*s3BufSpan, int64) {
	effEnd := b.effectiveEndLocked(limitEnd)
	if effEnd > 0 && off >= effEnd {
		return nil, effEnd
	}
	if limitEnd > 0 && (!b.hasBounded || limitEnd < b.limitEnd) {
		b.hasBounded = true
		b.limitEnd = limitEnd
	}

	oldPlayhead := b.playhead
	covering := b.spanCoversLocked(off)
	inWindow := covering != nil || (off >= oldPlayhead-b.lookbackBytes && off <= oldPlayhead+b.aheadBytes)
	b.playhead = off

	if !inWindow {
		if b.jumpCancel != nil {
			b.jumpCancel()
			b.jumpCancel = nil
		}
		b.evictOutsideWindowLocked(off, true)
		b.nextWinSize = b.initialWinSize()
	} else {
		b.evictOutsideWindowLocked(off, false)
	}

	if startPrefetch {
		b.ensurePrefetchLocked(ctx)
		b.signalPrefetchLocked()
	}
	return covering, effEnd
}

func (b *s3SlidingBuffer) ReadSomeAt(ctx context.Context, p []byte, off int64, limitEnd int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if ctx != nil {
		if cerr := ctx.Err(); cerr != nil {
			return 0, cerr
		}
	}

	for {
		b.mu.Lock()
		if b.closed || b.prefetchStop {
			b.mu.Unlock()
			return 0, io.ErrClosedPipe
		}
		covering, effEnd := b.prepareReadTargetLocked(ctx, off, limitEnd, true)
		if effEnd > 0 && off >= effEnd {
			b.mu.Unlock()
			return 0, io.EOF
		}

		dst := p
		if effEnd > 0 && off+int64(len(dst)) > effEnd {
			dst = dst[:effEnd-off]
		}

		if covering == nil {
			if b.spanNotify == nil {
				b.spanNotify = make(chan struct{})
			}
			ch := b.spanNotify
			b.signalPrefetchLocked()
			b.mu.Unlock()
			if ctx != nil {
				select {
				case <-ch:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			} else {
				<-ch
			}
			continue
		}
		b.mu.Unlock()

		n, retry, err := covering.waitAndRead(ctx, off, dst)
		if n > 0 {
			b.mu.Lock()
			b.totalServed += int64(n)
			newHead := off + int64(n)
			if newHead > b.playhead {
				b.playhead = newHead
			}
			b.evictOutsideWindowLocked(b.playhead, false)
			b.signalPrefetchLocked()
			b.mu.Unlock()
			return n, nil
		}
		if retry {
			continue
		}
		if err != nil {
			if ctx == nil || ctx.Err() == nil {
				b.mu.Lock()
				b.removeSpanLocked(covering)
				b.mu.Unlock()
			}
			return 0, err
		}
	}
}

func (b *s3SlidingBuffer) ReadFullAt(ctx context.Context, p []byte, off int64, limitEnd int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if ctx != nil {
		if cerr := ctx.Err(); cerr != nil {
			return 0, cerr
		}
	}

	b.mu.Lock()
	effEnd := b.effectiveEndLocked(limitEnd)
	b.mu.Unlock()
	if effEnd > 0 && off >= effEnd {
		return 0, io.EOF
	}

	want := len(p)
	shortEOF := false
	if effEnd > 0 && off+int64(want) > effEnd {
		want = int(effEnd - off)
		shortEOF = true
	}

	total := 0
	for total < want {
		n, err := b.ReadSomeAt(ctx, p[total:want], off+int64(total), limitEnd)
		total += n
		if err != nil {
			return total, err
		}
	}
	if shortEOF {
		return total, io.EOF
	}
	return total, nil
}

func (b *s3SlidingBuffer) HasBufferedChunk(chunkIdx int, chunkSize int64) bool {
	if b == nil || chunkSize <= 0 || chunkIdx < 0 {
		return false
	}
	chunkStart := int64(chunkIdx) * chunkSize
	chunkEnd := chunkStart + chunkSize
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, sp := range b.spans {
		if sp.endOffset() > chunkStart && sp.start < chunkEnd && sp.bufferedBytes() > 0 {
			return true
		}
	}
	return false
}

// s3ReadBufferManager manages per-client-head sliding buffers, multi-head isolation,
// shallow span sharing, LIVE_SESSION_GRACE retention, and the global RAM guardrail.
type s3ReadBufferManager struct {
	mu               sync.Mutex
	buckets          map[s3ClientBucketKey][]*s3SlidingBuffer
	bufSize          int64
	aheadSize        int64
	lookbackSize     int64
	maxTotalBytes    int64
	idleTimeout      time.Duration
	graceTTLOverride time.Duration
	minThresholdOver int64
	app              atomic.Pointer[App]
}

// BindApp wires this s3ReadBufferManager to an owning App runtime.
func (m *s3ReadBufferManager) BindApp(app *App) {
	if m == nil {
		return
	}
	m.app.Store(app)
}

func (m *s3ReadBufferManager) runtimeApp() *App {
	if m == nil {
		return nil
	}
	return m.app.Load()
}

func newS3ReadBufferManager(cfg S3Config, idleTimeout time.Duration) *s3ReadBufferManager {
	bufSize, aheadSize, lookbackSize, maxTotal := effectiveS3ReadBufferConfig(cfg)
	if idleTimeout <= 0 {
		idleTimeout = defaultS3ReadIdleTimeout
	}
	return &s3ReadBufferManager{
		buckets:       make(map[s3ClientBucketKey][]*s3SlidingBuffer),
		bufSize:       bufSize,
		aheadSize:     aheadSize,
		lookbackSize:  lookbackSize,
		maxTotalBytes: maxTotal,
		idleTimeout:   idleTimeout,
	}
}

func (m *s3ReadBufferManager) graceTTL() time.Duration {
	if m != nil && m.graceTTLOverride > 0 {
		return m.graceTTLOverride
	}
	ttl := 120 * time.Second
	if cfg := m.runtimeApp().runtimeConfig(); cfg != nil {
		if g := cfg.GetLiveSessionGrace(); g > 0 {
			ttl = g
		}
	}
	return ttl
}

func (m *s3ReadBufferManager) minGraceBytes() int64 {
	if m != nil && m.minThresholdOver > 0 {
		return m.minThresholdOver
	}
	if cfg := m.runtimeApp().runtimeConfig(); cfg != nil {
		return cfg.GetMinReadThresholdBytes()
	}
	return 5 * 1024 * 1024
}

func (m *s3ReadBufferManager) totalUniqueBytesLocked() int64 {
	seen := make(map[*s3BufSpan]struct{})
	var total int64
	for _, heads := range m.buckets {
		for _, h := range heads {
			h.mu.Lock()
			for _, sp := range h.spans {
				if _, ok := seen[sp]; ok {
					continue
				}
				seen[sp] = struct{}{}
				total += sp.bufferedBytes()
			}
			h.mu.Unlock()
		}
	}
	return total
}

func (m *s3ReadBufferManager) removeHeadLocked(b *s3SlidingBuffer) {
	heads := m.buckets[b.bucketKey]
	for i, h := range heads {
		if h == b {
			heads = append(heads[:i], heads[i+1:]...)
			break
		}
	}
	if len(heads) == 0 {
		delete(m.buckets, b.bucketKey)
	} else {
		m.buckets[b.bucketKey] = heads
	}
}

func (m *s3ReadBufferManager) sweepExpiredLocked(now time.Time) {
	ttl := m.graceTTL()
	for bKey, heads := range m.buckets {
		kept := heads[:0]
		for _, h := range heads {
			h.mu.Lock()
			expired := h.activeConns == 0 && !h.idleSince.IsZero() && now.Sub(h.idleSince) >= ttl
			if expired {
				ua := h.bucketKey.UserAgent
				if h.graceTimer != nil {
					h.graceTimer.Stop()
					h.graceTimer = nil
				}
				h.closed = true
				h.clearSpansLocked()
				h.mu.Unlock()
				if gt := m.runtimeApp().runtimeGraceTelemetry(); gt != nil {
					gt.RecordS3Expired(ua)
				}
				continue
			}
			h.mu.Unlock()
			kept = append(kept, h)
		}
		if len(kept) == 0 {
			delete(m.buckets, bKey)
		} else {
			m.buckets[bKey] = kept
		}
	}
}

func (m *s3ReadBufferManager) expireHead(b *s3SlidingBuffer) {
	if m == nil || b == nil {
		return
	}
	m.mu.Lock()
	b.mu.Lock()
	if b.activeConns == 0 && !b.closed && !b.idleSince.IsZero() && time.Since(b.idleSince) >= m.graceTTL() {
		ua := b.bucketKey.UserAgent
		b.graceTimer = nil
		b.closed = true
		b.clearSpansLocked()
		b.mu.Unlock()
		m.removeHeadLocked(b)
		m.mu.Unlock()
		if gt := m.runtimeApp().runtimeGraceTelemetry(); gt != nil {
			gt.RecordS3Expired(ua)
		}
		return
	}
	b.mu.Unlock()
	m.mu.Unlock()
}

func (m *s3ReadBufferManager) EnforceGlobalCap() {
	if m == nil || m.maxTotalBytes <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.enforceGlobalCapLocked()
}

func (m *s3ReadBufferManager) enforceGlobalCapLocked() {
	if m.maxTotalBytes <= 0 {
		return
	}
	m.sweepExpiredLocked(time.Now())
	curTotal := m.totalUniqueBytesLocked()
	if curTotal <= m.maxTotalBytes {
		return
	}

	// Tier 1: Evict oldest idle grace-held heads first.
	for curTotal > m.maxTotalBytes {
		var oldestIdle *s3SlidingBuffer
		var oldestTime time.Time
		for _, heads := range m.buckets {
			for _, h := range heads {
				h.mu.Lock()
				isIdle := h.activeConns == 0 && !h.closed
				idleAt := h.idleSince
				h.mu.Unlock()
				if isIdle && (oldestIdle == nil || idleAt.Before(oldestTime)) {
					oldestIdle = h
					oldestTime = idleAt
				}
			}
		}
		if oldestIdle == nil {
			break
		}
		ua := oldestIdle.bucketKey.UserAgent
		oldestIdle.mu.Lock()
		if oldestIdle.graceTimer != nil {
			oldestIdle.graceTimer.Stop()
			oldestIdle.graceTimer = nil
		}
		oldestIdle.closed = true
		oldestIdle.clearSpansLocked()
		oldestIdle.mu.Unlock()
		m.removeHeadLocked(oldestIdle)
		if gt := m.runtimeApp().runtimeGraceTelemetry(); gt != nil {
			gt.RecordS3EvictedCap(ua)
		}
		curTotal = m.totalUniqueBytesLocked()
	}

	// Tier 2: Trim lookback spans from active heads while keeping a forward floor.
	if curTotal > m.maxTotalBytes {
		minFloor := int64(4 * 1024 * 1024)
		if m.aheadSize/2 < minFloor {
			minFloor = m.aheadSize / 2
		}
		for _, heads := range m.buckets {
			for _, h := range heads {
				h.mu.Lock()
				h.trimLookbackLocked(minFloor)
				h.mu.Unlock()
				curTotal = m.totalUniqueBytesLocked()
				if curTotal <= m.maxTotalBytes {
					return
				}
			}
		}
	}
}

func (m *s3ReadBufferManager) Acquire(
	ctx context.Context,
	key string,
	totalSize int64,
	chunkSize int64,
	info S3ReadClientInfo,
	opener s3RangeOpener,
) *s3SlidingBuffer {
	startOffset := info.RangeStart
	if startOffset < 0 {
		startOffset = 0
	}
	limitEnd := int64(0)
	if info.HasBoundedRange && info.RangeEnd >= info.RangeStart {
		limitEnd = info.RangeEnd + 1
		if totalSize > 0 && limitEnd > totalSize {
			limitEnd = totalSize
		}
	}
	isProbe := info.IsProbe || (info.HasBoundedRange && (limitEnd <= startOffset || (limitEnd-startOffset) <= s3ProbeMaxBytes))
	disabled := m == nil || m.bufSize <= 0

	if isProbe || disabled {
		var bufCap, ahead int64
		if isProbe {
			ahead = limitEnd - startOffset
			if !info.HasBoundedRange || ahead <= 0 || ahead > s3ProbeMaxBytes {
				ahead = s3ProbeMaxBytes
			}
			bufCap = ahead
		} else {
			bufCap = s3ReadMinWindowBytes
			ahead = s3ReadMinWindowBytes
		}
		buf := newS3SlidingBuffer(
			m,
			makeS3ClientBucketKey(key, info),
			key,
			totalSize,
			chunkSize,
			bufCap,
			ahead,
			0,
			m.idleTimeoutOrDefault(),
			startOffset,
			limitEnd,
			info.HasBoundedRange,
			true,
			true,
			opener,
		)
		buf.mu.Lock()
		buf.activeConns = 1
		buf.attachLocked(ctx)
		buf.mu.Unlock()
		return buf
	}

	bKey := makeS3ClientBucketKey(key, info)

	m.mu.Lock()
	m.sweepExpiredLocked(time.Now())

	heads := m.buckets[bKey]
	var matched *s3SlidingBuffer
	bestCovers := false
	var bestDist int64 = 1<<62 - 1

	nearForward := m.aheadSize
	if nearForward > s3ReadNearForwardBytes {
		nearForward = s3ReadNearForwardBytes
	}
	if nearForward < s3ReadMinWindowBytes {
		nearForward = s3ReadMinWindowBytes
	}

	for _, h := range heads {
		h.mu.Lock()
		if h.activeConns != 0 || h.closed {
			h.mu.Unlock()
			continue
		}
		sp := h.spanCoversLocked(startOffset)
		covers := sp != nil && sp.isUsable()
		nearPlayhead := startOffset >= h.playhead-h.lookbackBytes && startOffset <= h.playhead+nearForward
		dist := startOffset - h.playhead
		if dist < 0 {
			dist = -dist
		}
		h.mu.Unlock()

		if !covers && !nearPlayhead {
			continue
		}
		if matched == nil || (covers && !bestCovers) || (covers == bestCovers && dist < bestDist) {
			matched = h
			bestCovers = covers
			bestDist = dist
		}
	}

	if matched != nil {
		matched.mu.Lock()
		prevIdleSince := matched.idleSince
		ua := matched.bucketKey.UserAgent
		matched.activeConns = 1
		matched.opener = opener
		matched.chunkSize = chunkSize
		if totalSize > 0 {
			matched.totalSize = totalSize
		}
		matched.hasBounded = info.HasBoundedRange
		matched.limitEnd = limitEnd
		matched.attachLocked(ctx)
		matched.prepareReadTargetLocked(ctx, startOffset, limitEnd, false)
		matched.mu.Unlock()
		m.mu.Unlock()
		if !prevIdleSince.IsZero() {
			if gt := m.runtimeApp().runtimeGraceTelemetry(); gt != nil {
				gt.RecordS3Reattach(ua, time.Since(prevIdleSince), bestCovers)
			}
		}
		return matched
	}

	newBuf := newS3SlidingBuffer(
		m,
		bKey,
		key,
		totalSize,
		chunkSize,
		m.bufSize,
		m.aheadSize,
		m.lookbackSize,
		m.idleTimeout,
		startOffset,
		limitEnd,
		info.HasBoundedRange,
		false,
		true,
		opener,
	)

	winStart := startOffset - m.lookbackSize
	if winStart < 0 {
		winStart = 0
	}
	winEnd := startOffset + m.aheadSize

	var shared []*s3BufSpan
	for _, sib := range heads {
		sib.mu.Lock()
		for _, sp := range sib.spans {
			sp.mu.Lock()
			completed := sp.done && sp.err == nil && int64(len(sp.data)) > 0
			sp.mu.Unlock()
			if !completed {
				continue
			}
			if sp.endOffset() <= winStart || sp.start >= winEnd {
				continue
			}
			overlaps := false
			for _, existing := range shared {
				if sp.start < existing.endOffset() && sp.endOffset() > existing.start {
					overlaps = true
					break
				}
			}
			if overlaps {
				continue
			}
			sp.retain()
			shared = append(shared, sp)
		}
		sib.mu.Unlock()
	}

	newBuf.mu.Lock()
	newBuf.activeConns = 1
	if len(shared) > 0 {
		sort.Slice(shared, func(i, j int) bool {
			return shared[i].start < shared[j].start
		})
		newBuf.spans = shared
	}
	newBuf.attachLocked(ctx)
	newBuf.mu.Unlock()

	m.buckets[bKey] = append(heads, newBuf)
	m.enforceGlobalCapLocked()
	m.mu.Unlock()
	return newBuf
}

func (m *s3ReadBufferManager) idleTimeoutOrDefault() time.Duration {
	if m != nil && m.idleTimeout > 0 {
		return m.idleTimeout
	}
	return defaultS3ReadIdleTimeout
}

func (m *s3ReadBufferManager) Release(b *s3SlidingBuffer) {
	if b == nil {
		return
	}
	if b.ephemeral || m == nil {
		b.mu.Lock()
		wg := b.detachLocked()
		b.activeConns = 0
		b.closed = true
		b.clearSpansLocked()
		b.mu.Unlock()
		if wg != nil {
			wg.Wait()
		}
		return
	}

	m.mu.Lock()
	b.mu.Lock()
	wg := b.detachLocked()
	if b.activeConns > 0 {
		b.activeConns--
	}
	b.pruneFailedSpansLocked()
	shouldRetain := !b.closed && b.activeConns == 0 && b.totalServed >= m.minGraceBytes() && len(b.spans) > 0
	if !shouldRetain && b.activeConns == 0 {
		if b.graceTimer != nil {
			b.graceTimer.Stop()
			b.graceTimer = nil
		}
		b.closed = true
		b.clearSpansLocked()
		b.mu.Unlock()
		m.removeHeadLocked(b)
		m.mu.Unlock()
		if wg != nil {
			wg.Wait()
		}
		return
	}

	enteredGrace := false
	graceUA := ""
	if b.activeConns == 0 && !b.closed {
		ttl := m.graceTTL()
		b.idleSince = time.Now()
		enteredGrace = true
		graceUA = b.bucketKey.UserAgent
		if b.graceTimer != nil {
			b.graceTimer.Stop()
		}
		b.graceTimer = time.AfterFunc(ttl, func() {
			m.expireHead(b)
		})
	}
	b.mu.Unlock()
	m.enforceGlobalCapLocked()
	m.mu.Unlock()

	if enteredGrace {
		if gt := m.runtimeApp().runtimeGraceTelemetry(); gt != nil {
			gt.RecordS3HoldStarted(graceUA)
		}
	}

	if wg != nil {
		wg.Wait()
	}
}

// Discard immediately tears down and removes b without entering LIVE_SESSION_GRACE.
// Used for internal reader handoffs (e.g. chunked-to-monolithic S3 transition) where
// the client remains connected on a replacement head.
func (m *s3ReadBufferManager) Discard(b *s3SlidingBuffer) {
	if b == nil {
		return
	}
	if b.ephemeral || m == nil {
		b.mu.Lock()
		wg := b.detachLocked()
		b.activeConns = 0
		b.closed = true
		b.clearSpansLocked()
		b.mu.Unlock()
		if wg != nil {
			wg.Wait()
		}
		return
	}

	m.mu.Lock()
	b.mu.Lock()
	wg := b.detachLocked()
	if b.activeConns > 0 {
		b.activeConns--
	}
	if b.activeConns == 0 {
		if b.graceTimer != nil {
			b.graceTimer.Stop()
			b.graceTimer = nil
		}
		b.closed = true
		b.clearSpansLocked()
		b.mu.Unlock()
		m.removeHeadLocked(b)
		m.mu.Unlock()
	} else {
		b.mu.Unlock()
		m.mu.Unlock()
	}
	if wg != nil {
		wg.Wait()
	}
}

func (m *s3ReadBufferManager) EvictKey(key string) {
	if m == nil || key == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for bKey, heads := range m.buckets {
		if bKey.Key != key {
			continue
		}
		kept := heads[:0]
		for _, h := range heads {
			h.mu.Lock()
			if h.activeConns == 0 {
				if h.graceTimer != nil {
					h.graceTimer.Stop()
					h.graceTimer = nil
				}
				h.closed = true
				h.clearSpansLocked()
				h.mu.Unlock()
				continue
			}
			h.mu.Unlock()
			kept = append(kept, h)
		}
		if len(kept) == 0 {
			delete(m.buckets, bKey)
		} else {
			m.buckets[bKey] = kept
		}
	}
}

type S3SessionBufferSnapshot struct {
	LookbackBytes    int64
	AheadBytes       int64
	BufferedBytes    int64
	LookbackCapBytes int64
	AheadCapBytes    int64
	CapacityBytes    int64
	Playhead         int64
	Active           bool
}

type s3ByteInterval struct {
	start int64
	end   int64
}

func (m *s3ReadBufferManager) SnapshotForSession(key, clientIP, userAgent, username string, sessOffset int64) (S3SessionBufferSnapshot, bool) {
	if m == nil || key == "" {
		return S3SessionBufferSnapshot{}, false
	}
	bKey := makeS3ClientBucketKey(key, S3ReadClientInfo{
		ClientIP:  clientIP,
		UserAgent: userAgent,
		Username:  username,
	})

	m.mu.Lock()
	defer m.mu.Unlock()

	pickBest := func(candidates []*s3SlidingBuffer) *s3SlidingBuffer {
		var bestHead *s3SlidingBuffer
		bestActive := false
		var bestDist int64 = 1<<62 - 1

		for _, h := range candidates {
			if h == nil {
				continue
			}
			h.mu.Lock()
			closed := h.closed
			active := h.activeConns > 0
			playhead := h.playhead
			hasData := len(h.spans) > 0
			h.mu.Unlock()
			if closed || (!active && !hasData) {
				continue
			}
			dist := playhead - sessOffset
			if dist < 0 {
				dist = -dist
			}
			if bestHead == nil || (active && !bestActive) || (active == bestActive && dist < bestDist) {
				bestHead = h
				bestActive = active
				bestDist = dist
			}
		}
		return bestHead
	}

	bestHead := pickBest(m.buckets[bKey])
	if bestHead == nil {
		var fallback []*s3SlidingBuffer
		for k, heads := range m.buckets {
			if k == bKey || len(heads) == 0 {
				continue
			}
			if k.Key != bKey.Key || k.ClientIP != bKey.ClientIP {
				continue
			}
			if !userAgentsMatch(k.UserAgent, bKey.UserAgent) {
				continue
			}
			if !(k.Username == "" || bKey.Username == "" || k.Username == bKey.Username) {
				continue
			}
			fallback = append(fallback, heads...)
		}
		bestHead = pickBest(fallback)
	}

	if bestHead == nil {
		return S3SessionBufferSnapshot{}, false
	}

	bestHead.mu.Lock()
	intervals := make([]s3ByteInterval, 0, len(bestHead.spans))
	for _, sp := range bestHead.spans {
		if sp == nil {
			continue
		}
		n := sp.bufferedBytes()
		if n > 0 {
			intervals = append(intervals, s3ByteInterval{
				start: sp.start,
				end:   sp.start + n,
			})
		}
	}
	refPos := sessOffset
	if refPos <= 0 && bestHead.playhead > 0 {
		refPos = bestHead.playhead
	}
	snap := S3SessionBufferSnapshot{
		LookbackCapBytes: bestHead.lookbackBytes,
		AheadCapBytes:    bestHead.aheadBytes,
		CapacityBytes:    bestHead.maxBufferBytes,
		Playhead:         bestHead.playhead,
		Active:           bestHead.activeConns > 0,
	}
	bestHead.mu.Unlock()

	if len(intervals) > 0 {
		sort.Slice(intervals, func(i, j int) bool {
			if intervals[i].start == intervals[j].start {
				return intervals[i].end < intervals[j].end
			}
			return intervals[i].start < intervals[j].start
		})
		merged := intervals[:0]
		for _, iv := range intervals {
			if len(merged) == 0 || iv.start > merged[len(merged)-1].end {
				merged = append(merged, iv)
			} else if iv.end > merged[len(merged)-1].end {
				merged[len(merged)-1].end = iv.end
			}
		}
		for _, iv := range merged {
			if iv.end <= refPos {
				snap.LookbackBytes += iv.end - iv.start
			} else if iv.start >= refPos {
				snap.AheadBytes += iv.end - iv.start
			} else {
				snap.LookbackBytes += refPos - iv.start
				snap.AheadBytes += iv.end - refPos
			}
		}
		snap.BufferedBytes = snap.LookbackBytes + snap.AheadBytes
	}

	return snap, true
}

func (m *s3ReadBufferManager) StatsSnapshot() S3ReadBufferLiveStats {
	if m == nil {
		return S3ReadBufferLiveStats{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var stats S3ReadBufferLiveStats
	seenAll := make(map[*s3BufSpan]struct{})
	seenIdle := make(map[*s3BufSpan]struct{})
	for _, heads := range m.buckets {
		for _, h := range heads {
			if h == nil {
				continue
			}
			h.mu.Lock()
			closed := h.closed
			active := h.activeConns > 0
			idle := !closed && h.activeConns == 0 && !h.idleSince.IsZero()
			if !closed {
				if active {
					stats.ActiveHeads++
				} else if idle {
					stats.IdleGraceHeads++
				}
				for _, sp := range h.spans {
					if sp == nil {
						continue
					}
					n := sp.bufferedBytes()
					if n <= 0 {
						continue
					}
					if _, ok := seenAll[sp]; !ok {
						seenAll[sp] = struct{}{}
						stats.TotalBufferedBytes += n
					}
					if idle {
						if _, ok := seenIdle[sp]; !ok {
							seenIdle[sp] = struct{}{}
							stats.IdleGraceBytes += n
						}
					}
				}
			}
			h.mu.Unlock()
		}
	}
	return stats
}
