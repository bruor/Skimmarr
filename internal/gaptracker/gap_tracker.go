package gaptracker

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"skimmarr/internal/rangeset"
)

// MaxDeadZoneSkip is the absolute maximum byte span the reader is allowed to zero-fill (16MB).
const MaxDeadZoneSkip = 16 * 1024 * 1024

// MaxQuarantineGapSpan is the absolute maximum byte span workers may quarantine and skip
// ahead past during hydration (64MB). Quarantined spans > MaxDeadZoneSkip are never zero-filled.
const MaxQuarantineGapSpan = 64 * 1024 * 1024

func maxSpanForStatus(status GapStatus) int64 {
	if status == GapDeadZeroFill {
		return MaxDeadZoneSkip
	}
	return MaxQuarantineGapSpan
}

// GapStatus represents the lifecycle state of a known unreadable/stalled byte range.
type GapStatus string

const (
	// GapQuarantined skips the range temporarily while workers build downstream runway
	// and periodically retry healing it. Readers never zero-fill quarantined gaps.
	GapQuarantined GapStatus = "quarantined"
	// GapDeadZeroFill allows readers to synthesize zeroes across [Start, End) immediately
	// to avoid stalling playback, while workers continue retrying to heal it before commit.
	GapDeadZeroFill GapStatus = "dead"
)

var (
	RetryBaseInterval           = 15 * time.Second
	PrehydrateRetryBaseInterval = 45 * time.Second
	PrehydrateRetryMaxInterval  = 5 * time.Minute
	PrehydrateHealFailCooldown  = 30 * time.Second
)

// RetryBackoff computes the live-playback exponential retry delay for attempts (1-indexed).
func RetryBackoff(attempts int) time.Duration {
	base := RetryBaseInterval
	if base <= 0 {
		base = 15 * time.Second
	}
	return RetryBackoffWithLimits(attempts, base, base<<3)
}

// RetryBackoffWithLimits computes an exponential retry delay bounded by base and maxBackoff.
func RetryBackoffWithLimits(attempts int, base, maxBackoff time.Duration) time.Duration {
	if base <= 0 {
		base = 15 * time.Second
	}
	if attempts <= 1 {
		if maxBackoff > 0 && base > maxBackoff {
			return maxBackoff
		}
		return base
	}
	shift := attempts - 1
	if shift > 30 {
		shift = 30
	}
	d := base
	for i := 0; i < shift; i++ {
		if maxBackoff > 0 && d >= maxBackoff/2 {
			return maxBackoff
		}
		d <<= 1
	}
	if maxBackoff > 0 && d > maxBackoff {
		return maxBackoff
	}
	return d
}

// TrackedGap represents a disjoint [Start, End) byte range that stalled upstream.
// Its span is bounded by MaxDeadZoneSkip (16MB) for GapDeadZeroFill and MaxQuarantineGapSpan (64MB) for GapQuarantined.
type TrackedGap struct {
	Start         int64
	End           int64
	Status        GapStatus
	DetectedAt    time.Time
	LastAttemptAt time.Time
	RetryAfter    time.Time
	Attempts      int
	HadZeroFill   bool
}

// HealedGapEvent describes a tracked gap that was fully covered by real upstream bytes.
type HealedGapEvent struct {
	Start       int64
	End         int64
	WasDead     bool
	HadZeroFill bool
	TimeToHeal  time.Duration
}

// DashboardGap is the JSON representation of a tracked gap exposed to the UI and /debug/state.
type DashboardGap struct {
	Start      int64     `json:"start"`
	End        int64     `json:"end"`
	Status     GapStatus `json:"status"`
	Attempts   int       `json:"attempts"`
	RetryInSec int       `json:"retry_in_sec"`
}

// GapTracker tracks quarantined and dead (zero-fillable) byte intervals for a FileCacheState.
// Lock ordering invariant: mu is a strict leaf lock (never acquires any other lock while held).
type GapTracker struct {
	mu     sync.Mutex
	gaps   []*TrackedGap
	hasAny atomic.Bool
}

// NewGapTracker creates an empty GapTracker.
func NewGapTracker() *GapTracker {
	return &GapTracker{}
}

// HasAny returns true in O(1) if any tracked gap exists.
func (gt *GapTracker) HasAny() bool {
	if gt == nil {
		return false
	}
	return gt.hasAny.Load()
}

// Count returns the number of currently tracked gap intervals.
func (gt *GapTracker) Count() int {
	if gt == nil || !gt.hasAny.Load() {
		return 0
	}
	gt.mu.Lock()
	n := len(gt.gaps)
	gt.mu.Unlock()
	return n
}

func (gt *GapTracker) sortAndUpdateFlagLocked() {
	if len(gt.gaps) > 1 {
		sort.Slice(gt.gaps, func(i, j int) bool {
			return gt.gaps[i].Start < gt.gaps[j].Start
		})
	}
	gt.hasAny.Store(len(gt.gaps) > 0)
}

// Record inserts or updates [start, end) with the requested status, keeping tracked intervals
// sorted, disjoint, and individually bounded (16MB for GapDeadZeroFill, 64MB for GapQuarantined).
// Never downgrades GapDeadZeroFill back to GapQuarantined.
func (gt *GapTracker) Record(start, end int64, status GapStatus, now time.Time) (created bool, promotedToDead bool) {
	base := RetryBaseInterval
	if base <= 0 {
		base = 15 * time.Second
	}
	return gt.RecordWithBackoff(start, end, status, now, base, base<<3)
}

// RecordWithBackoff inserts or updates [start, end) using caller-supplied retry backoff bounds.
func (gt *GapTracker) RecordWithBackoff(start, end int64, status GapStatus, now time.Time, base, maxBackoff time.Duration) (created bool, promotedToDead bool) {
	if status == "" {
		status = GapQuarantined
	}
	if gt == nil || start < 0 || start >= end || (end-start) > maxSpanForStatus(status) {
		return false, false
	}
	if now.IsZero() {
		now = time.Now()
	}

	gt.mu.Lock()
	defer gt.mu.Unlock()

	var touching []*TrackedGap
	var untouched []*TrackedGap
	hasStrictOverlap := false

	for _, g := range gt.gaps {
		if g.Start <= end && g.End >= start {
			touching = append(touching, g)
			if g.Start < end && g.End > start {
				hasStrictOverlap = true
			}
		} else {
			untouched = append(untouched, g)
		}
	}

	if len(touching) == 0 {
		g := &TrackedGap{
			Start:         start,
			End:           end,
			Status:        status,
			DetectedAt:    now,
			LastAttemptAt: now,
			RetryAfter:    now.Add(RetryBackoffWithLimits(1, base, maxBackoff)),
			Attempts:      1,
		}
		gt.gaps = append(gt.gaps, g)
		gt.sortAndUpdateFlagLocked()
		return true, false
	}

	// Fast path: existing gap already covers [start, end)
	if len(touching) == 1 && touching[0].Start <= start && end <= touching[0].End {
		g := touching[0]
		if status == GapDeadZeroFill && g.Status != GapDeadZeroFill {
			g.Status = GapDeadZeroFill
			promotedToDead = true
		}
		g.LastAttemptAt = now
		if g.RetryAfter.IsZero() {
			g.RetryAfter = now.Add(RetryBackoffWithLimits(g.Attempts, base, maxBackoff))
		}
		return false, promotedToDead
	}

	unionStart, unionEnd := start, end
	for _, g := range touching {
		if g.Start < unionStart {
			unionStart = g.Start
		}
		if g.End > unionEnd {
			unionEnd = g.End
		}
	}

	mergedStatus := status
	for _, g := range touching {
		if g.Status == GapDeadZeroFill {
			mergedStatus = GapDeadZeroFill
			break
		}
	}

	if (unionEnd - unionStart) <= maxSpanForStatus(mergedStatus) {
		merged := &TrackedGap{
			Start:         unionStart,
			End:           unionEnd,
			Status:        status,
			DetectedAt:    now,
			LastAttemptAt: now,
			Attempts:      1,
		}
		for _, g := range touching {
			if !g.DetectedAt.IsZero() && g.DetectedAt.Before(merged.DetectedAt) {
				merged.DetectedAt = g.DetectedAt
			}
			if g.Attempts > merged.Attempts {
				merged.Attempts = g.Attempts
			}
			if g.HadZeroFill {
				merged.HadZeroFill = true
			}
			if g.Status == GapDeadZeroFill {
				merged.Status = GapDeadZeroFill
			} else if status == GapDeadZeroFill && g.Start < end && g.End > start {
				promotedToDead = true
			}
			if g.RetryAfter.After(merged.RetryAfter) {
				merged.RetryAfter = g.RetryAfter
			}
		}
		if merged.RetryAfter.IsZero() {
			merged.RetryAfter = now.Add(RetryBackoffWithLimits(merged.Attempts, base, maxBackoff))
		}
		gt.gaps = append(untouched, merged)
		gt.sortAndUpdateFlagLocked()
		return !hasStrictOverlap, promotedToDead
	}

	// Combined span exceeds max allowed span for merged status: keep existing gaps disjoint
	// and insert only uncovered residual portions of [start, end).
	type seg struct{ s, e int64 }
	var residuals []seg
	cur := start
	sort.Slice(touching, func(i, j int) bool { return touching[i].Start < touching[j].Start })
	for _, g := range touching {
		if g.Start < end && g.End > start {
			if status == GapDeadZeroFill && g.Status != GapDeadZeroFill {
				g.Status = GapDeadZeroFill
				promotedToDead = true
			}
			g.LastAttemptAt = now
			if cur < g.Start {
				residuals = append(residuals, seg{s: cur, e: g.Start})
			}
			if g.End > cur {
				cur = g.End
			}
		}
	}
	if cur < end {
		residuals = append(residuals, seg{s: cur, e: end})
	}

	for _, r := range residuals {
		if r.e > r.s && (r.e-r.s) <= maxSpanForStatus(status) {
			created = true
			gt.gaps = append(gt.gaps, &TrackedGap{
				Start:         r.s,
				End:           r.e,
				Status:        status,
				DetectedAt:    now,
				LastAttemptAt: now,
				RetryAfter:    now.Add(RetryBackoffWithLimits(1, base, maxBackoff)),
				Attempts:      1,
			})
		}
	}
	gt.sortAndUpdateFlagLocked()
	return created, promotedToDead
}

// PromoteToDead upgrades the tracked gap containing offset to GapDeadZeroFill.
// Returns the gap's end offset and true if it transitioned from GapQuarantined to GapDeadZeroFill.
func (gt *GapTracker) PromoteToDead(offset int64) (gapEnd int64, promoted bool) {
	if gt == nil || !gt.hasAny.Load() {
		return 0, false
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if offset >= g.Start && offset < g.End {
			if (g.End - g.Start) > MaxDeadZoneSkip {
				return 0, false
			}
			if g.Status != GapDeadZeroFill {
				g.Status = GapDeadZeroFill
				return g.End, true
			}
			return g.End, false
		}
		if offset < g.Start {
			break
		}
	}
	return 0, false
}

// CheckZeroFill returns the gap end offset and true ONLY when offset falls inside a GapDeadZeroFill
// gap whose length is <= MaxDeadZoneSkip. Quarantined gaps never allow zero-fill.
func (gt *GapTracker) CheckZeroFill(offset int64) (gapEnd int64, ok bool) {
	if gt == nil || !gt.hasAny.Load() {
		return 0, false
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if offset >= g.Start && offset < g.End {
			if g.Status == GapDeadZeroFill && (g.End-g.Start) <= MaxDeadZoneSkip {
				g.HadZeroFill = true
				return g.End, true
			}
			return 0, false
		}
		if offset < g.Start {
			break
		}
	}
	return 0, false
}

// Contains returns a copy of the tracked gap covering offset, if any.
func (gt *GapTracker) Contains(offset int64) (TrackedGap, bool) {
	if gt == nil || !gt.hasAny.Load() {
		return TrackedGap{}, false
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if offset >= g.Start && offset < g.End {
			return *g, true
		}
		if offset < g.Start {
			break
		}
	}
	return TrackedGap{}, false
}

// NextGapIntersecting returns the earliest tracked gap intersecting [start, end), if any.
func (gt *GapTracker) NextGapIntersecting(start, end int64) (TrackedGap, bool) {
	if gt == nil || start >= end || !gt.hasAny.Load() {
		return TrackedGap{}, false
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if g.End > start && g.Start < end {
			return *g, true
		}
		if g.Start >= end {
			break
		}
	}
	return TrackedGap{}, false
}

// InspectRange reports whether any tracked gap intersects [start, end) and whether
// any intersecting gap is permanently dead or has reached exhaustAttempts retries.
func (gt *GapTracker) InspectRange(start, end int64, exhaustAttempts int) (hasGap bool, hasExhausted bool) {
	if gt == nil || start >= end || !gt.hasAny.Load() {
		return false, false
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if g.End <= start {
			continue
		}
		if g.Start >= end {
			break
		}
		hasGap = true
		if g.Status == GapDeadZeroFill || (exhaustAttempts > 0 && g.Attempts >= exhaustAttempts) {
			return true, true
		}
	}
	return hasGap, false
}

// IsCoolingDown checks whether offset lies within a tracked gap whose RetryAfter is in the future.
func (gt *GapTracker) IsCoolingDown(offset int64, now time.Time) (skipEnd int64, cooling bool) {
	if gt == nil || !gt.hasAny.Load() {
		return 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if offset >= g.Start && offset < g.End {
			if now.Before(g.RetryAfter) {
				return g.End, true
			}
			return 0, false
		}
		if offset < g.Start {
			break
		}
	}
	return 0, false
}

// MarkAttemptStarted records that a worker is actively attempting to heal the gap covering offset.
func (gt *GapTracker) MarkAttemptStarted(offset int64, now time.Time) {
	if gt == nil || !gt.hasAny.Load() {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if offset >= g.Start && offset < g.End {
			g.LastAttemptAt = now
			return
		}
		if offset < g.Start {
			break
		}
	}
}

// MarkAttemptFailed records a failed heal attempt for the gap covering offset and schedules the next RetryAfter.
func (gt *GapTracker) MarkAttemptFailed(offset int64, now time.Time) (backoff time.Duration, found bool) {
	base := RetryBaseInterval
	if base <= 0 {
		base = 15 * time.Second
	}
	return gt.MarkAttemptFailedWithBackoff(offset, now, base, base<<3)
}

// MarkAttemptFailedWithBackoff records a failed heal attempt using caller-supplied retry backoff bounds.
func (gt *GapTracker) MarkAttemptFailedWithBackoff(offset int64, now time.Time, base, maxBackoff time.Duration) (backoff time.Duration, found bool) {
	if gt == nil || !gt.hasAny.Load() {
		return 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if offset >= g.Start && offset < g.End {
			g.Attempts++
			g.LastAttemptAt = now
			b := RetryBackoffWithLimits(g.Attempts, base, maxBackoff)
			g.RetryAfter = now.Add(b)
			return b, true
		}
		if offset < g.Start {
			break
		}
	}
	return 0, false
}

// ClampRetryAfter shortens any tracked gap RetryAfter timestamps beyond deadline
// (used when a background prehydrate is promoted to live playback).
func (gt *GapTracker) ClampRetryAfter(deadline time.Time) {
	if gt == nil || !gt.hasAny.Load() || deadline.IsZero() {
		return
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if g.RetryAfter.After(deadline) {
			g.RetryAfter = deadline
		}
	}
}

// NextDueGap returns the next tracked gap matching statusFilter (or any status if empty)
// whose RetryAfter <= now and that is not excluded by the optional callback, rotating
// round-robin by oldest LastAttemptAt (breaking ties by Start).
func (gt *GapTracker) NextDueGap(now time.Time, statusFilter GapStatus, exclude func(start, end int64) bool) (start, end int64, found bool) {
	return gt.NextDueGapForReaders(now, statusFilter, nil, exclude)
}

// NextDueGapForReaders selects the highest-priority due gap matching statusFilter:
//   - When active readerOffsets are present and any due gap lies ahead of (or contains)
//     the earliest reader offset, picks the closest such gap ahead of playback.
//   - Otherwise (background prehydration, EOF cleanup, or all due gaps behind readers),
//     rotates round-robin by oldest LastAttemptAt (tie-breaking by smallest Start).
func (gt *GapTracker) NextDueGapForReaders(now time.Time, statusFilter GapStatus, readerOffsets []int64, exclude func(start, end int64) bool) (start, end int64, found bool) {
	if gt == nil || !gt.hasAny.Load() {
		return 0, 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()

	var due []*TrackedGap
	for _, g := range gt.gaps {
		if statusFilter != "" && g.Status != statusFilter {
			continue
		}
		if now.Before(g.RetryAfter) {
			continue
		}
		if exclude != nil && exclude(g.Start, g.End) {
			continue
		}
		due = append(due, g)
	}
	if len(due) == 0 {
		return 0, 0, false
	}

	if len(readerOffsets) > 0 {
		minReader := readerOffsets[0]
		for _, off := range readerOffsets[1:] {
			if off < minReader {
				minReader = off
			}
		}
		// gt.gaps is sorted ascending by Start, so the first due gap with End > minReader
		// is the closest unhealed gap ahead of (or containing) the earliest active reader.
		for _, g := range due {
			if g.End > minReader {
				return g.Start, g.End, true
			}
		}
	}

	best := due[0]
	for _, g := range due[1:] {
		if g.LastAttemptAt.Before(best.LastAttemptAt) ||
			(g.LastAttemptAt.Equal(best.LastAttemptAt) && g.Start < best.Start) {
			best = g
		}
	}
	return best.Start, best.End, true
}

// NextApproachingQuarantinedGap returns the earliest GapQuarantined gap that an active reader
// is approaching within proximityBytes (readerOff <= g.Start && g.Start-readerOff <= proximityBytes)
// and that has not been retried within minRetrySpacing.
func (gt *GapTracker) NextApproachingQuarantinedGap(readerOffsets []int64, proximityBytes int64, now time.Time, minRetrySpacing time.Duration) (start, end int64, found bool) {
	if gt == nil || !gt.hasAny.Load() || len(readerOffsets) == 0 || proximityBytes <= 0 {
		return 0, 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	for _, g := range gt.gaps {
		if g.Status != GapQuarantined {
			continue
		}
		if minRetrySpacing > 0 && !g.LastAttemptAt.IsZero() && now.Sub(g.LastAttemptAt) < minRetrySpacing {
			continue
		}
		for _, off := range readerOffsets {
			if off <= g.Start && (g.Start-off) <= proximityBytes {
				return g.Start, g.End, true
			}
		}
	}
	return 0, 0, false
}

// EarliestRetryAt returns the earliest RetryAfter timestamp among currently tracked gaps.
func (gt *GapTracker) EarliestRetryAt() (time.Time, bool) {
	if gt == nil || !gt.hasAny.Load() {
		return time.Time{}, false
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	var earliest time.Time
	for _, g := range gt.gaps {
		if !g.RetryAfter.IsZero() && (earliest.IsZero() || g.RetryAfter.Before(earliest)) {
			earliest = g.RetryAfter
		}
	}
	if earliest.IsZero() {
		return time.Time{}, false
	}
	return earliest, true
}

// ReconcileWithRangeSet shrinks or deletes tracked gaps as verified upstream bytes enter rs.
// Returns events for any gaps that became 100% covered in rs.
func (gt *GapTracker) ReconcileWithRangeSet(rs *rangeset.RangeSet, now time.Time) []HealedGapEvent {
	if gt == nil || rs == nil || !gt.hasAny.Load() {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	// Clone covered ranges BEFORE taking gt.mu so gt.mu remains a strict leaf lock.
	covered := rs.Clone()
	if len(covered) == 0 {
		return nil
	}

	gt.mu.Lock()
	defer gt.mu.Unlock()

	if len(gt.gaps) == 0 {
		return nil
	}

	type seg struct{ s, e int64 }
	uncoveredSegments := func(start, end int64) []seg {
		var rem []seg
		cur := start
		for _, r := range covered {
			if r.End <= cur {
				continue
			}
			if r.Start >= end {
				break
			}
			if r.Start > cur {
				rem = append(rem, seg{s: cur, e: r.Start})
			}
			if r.End > cur {
				cur = r.End
			}
			if cur >= end {
				break
			}
		}
		if cur < end {
			rem = append(rem, seg{s: cur, e: end})
		}
		return rem
	}

	var healed []HealedGapEvent
	nextGaps := make([]*TrackedGap, 0, len(gt.gaps))
	for _, g := range gt.gaps {
		rem := uncoveredSegments(g.Start, g.End)
		if len(rem) == 0 {
			dur := time.Duration(0)
			if !g.DetectedAt.IsZero() && now.After(g.DetectedAt) {
				dur = now.Sub(g.DetectedAt)
			}
			healed = append(healed, HealedGapEvent{
				Start:       g.Start,
				End:         g.End,
				WasDead:     g.Status == GapDeadZeroFill,
				HadZeroFill: g.HadZeroFill,
				TimeToHeal:  dur,
			})
			continue
		}
		if len(rem) == 1 && rem[0].s == g.Start && rem[0].e == g.End {
			nextGaps = append(nextGaps, g)
			continue
		}
		for i, segRem := range rem {
			if i == 0 {
				g.Start = segRem.s
				g.End = segRem.e
				nextGaps = append(nextGaps, g)
			} else {
				cp := *g
				cp.Start = segRem.s
				cp.End = segRem.e
				nextGaps = append(nextGaps, &cp)
			}
		}
	}

	gt.gaps = nextGaps
	gt.sortAndUpdateFlagLocked()
	return healed
}

// Snapshot returns a UI/diagnostic snapshot of all tracked gaps.
func (gt *GapTracker) Snapshot(now time.Time) []DashboardGap {
	if gt == nil || !gt.hasAny.Load() {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	if len(gt.gaps) == 0 {
		return nil
	}
	out := make([]DashboardGap, 0, len(gt.gaps))
	for _, g := range gt.gaps {
		retryIn := 0
		if now.Before(g.RetryAfter) {
			rem := g.RetryAfter.Sub(now)
			retryIn = int((rem + time.Second - 1) / time.Second)
		}
		out = append(out, DashboardGap{
			Start:      g.Start,
			End:        g.End,
			Status:     g.Status,
			Attempts:   g.Attempts,
			RetryInSec: retryIn,
		})
	}
	return out
}
