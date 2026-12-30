package gaptracker

import (
	"testing"
	"time"

	"skimmarr/internal/rangeset"
)

func TestGapTrackerLifecycleAndReconcile(t *testing.T) {
	oldBase := RetryBaseInterval
	RetryBaseInterval = 15 * time.Second
	defer func() { RetryBaseInterval = oldBase }()

	gt := NewGapTracker()
	now := time.Unix(1_700_000_000, 0)

	// Rejects > MaxDeadZoneSkip for GapDeadZeroFill and > MaxQuarantineGapSpan for GapQuarantined.
	if created, _ := gt.Record(0, MaxDeadZoneSkip+1, GapDeadZeroFill, now); created || gt.HasAny() {
		t.Fatalf("expected dead gap > MaxDeadZoneSkip to be rejected")
	}
	if created, _ := gt.Record(0, MaxQuarantineGapSpan+1, GapQuarantined, now); created || gt.HasAny() {
		t.Fatalf("expected quarantined gap > MaxQuarantineGapSpan to be rejected")
	}
	// Quarantined 32MB gap is accepted, but never promotable to dead zero-fill.
	if created, _ := gt.Record(0, 32*1024*1024, GapQuarantined, now); !created {
		t.Fatalf("expected 32MB quarantined gap to be accepted")
	}
	if end, ok := gt.PromoteToDead(1024); ok || end != 0 {
		t.Fatalf("expected 32MB quarantined gap to refuse PromoteToDead, got (%d, %v)", end, ok)
	}
	if end, ok := gt.CheckZeroFill(1024); ok || end != 0 {
		t.Fatalf("expected 32MB quarantined gap to refuse CheckZeroFill, got (%d, %v)", end, ok)
	}
	// Reset tracker for lifecycle checks.
	gt = NewGapTracker()

	// Record quarantined gap; never allows zero-fill.
	created, promoted := gt.Record(100, 500, GapQuarantined, now)
	if !created || promoted || gt.Count() != 1 {
		t.Fatalf("unexpected Record result: created=%v promoted=%v count=%d", created, promoted, gt.Count())
	}
	if _, ok := gt.CheckZeroFill(200); ok {
		t.Fatalf("quarantined gap must not allow zero-fill")
	}

	// Not due yet at now+1s; due at now+15s.
	if _, _, found := gt.NextDueGap(now.Add(time.Second), GapQuarantined, nil); found {
		t.Fatalf("expected gap to be cooling down")
	}
	if s, e, found := gt.NextDueGap(now.Add(15*time.Second), GapQuarantined, nil); !found || s != 100 || e != 500 {
		t.Fatalf("expected due gap [100,500), got [%d,%d) found=%v", s, e, found)
	}

	// Promote to dead -> enables zero-fill and records HadZeroFill.
	if end, ok := gt.PromoteToDead(250); !ok || end != 500 {
		t.Fatalf("expected PromoteToDead(250) -> (500, true), got (%d, %v)", end, ok)
	}
	if end, ok := gt.CheckZeroFill(250); !ok || end != 500 {
		t.Fatalf("expected CheckZeroFill(250) -> (500, true), got (%d, %v)", end, ok)
	}

	// Reconcile partial coverage splits gap into two disjoint intervals.
	rs := rangeset.NewRangeSet()
	rs.Add(200, 300)
	healed := gt.ReconcileWithRangeSet(rs, now.Add(2*time.Second))
	if len(healed) != 0 || gt.Count() != 2 {
		t.Fatalf("expected split into 2 gaps with 0 healed, got healed=%d count=%d", len(healed), gt.Count())
	}

	snap := gt.Snapshot(now)
	if len(snap) != 2 || snap[0].Start != 100 || snap[0].End != 200 || snap[1].Start != 300 || snap[1].End != 500 {
		t.Fatalf("unexpected snapshot after split: %+v", snap)
	}

	// Reconcile full coverage heals both gaps and reports HadZeroFill/WasDead.
	rs.Add(100, 500)
	healed = gt.ReconcileWithRangeSet(rs, now.Add(5*time.Second))
	if len(healed) != 2 || gt.HasAny() {
		t.Fatalf("expected 2 healed events and empty tracker, got healed=%+v hasAny=%v", healed, gt.HasAny())
	}
	if !healed[0].WasDead || !healed[0].HadZeroFill || healed[0].TimeToHeal != 5*time.Second {
		t.Fatalf("unexpected healed event metadata: %+v", healed[0])
	}
}

func TestGapTrackerInspectRange(t *testing.T) {
	gt := NewGapTracker()
	now := time.Unix(1_700_000_000, 0)

	if hasGap, hasExhausted := gt.InspectRange(0, 1000, 3); hasGap || hasExhausted {
		t.Fatalf("empty tracker expected (false, false), got (%v, %v)", hasGap, hasExhausted)
	}
	if hasGap, hasExhausted := (*GapTracker)(nil).InspectRange(0, 1000, 3); hasGap || hasExhausted {
		t.Fatalf("nil tracker expected (false, false), got (%v, %v)", hasGap, hasExhausted)
	}

	gt.Record(100, 200, GapQuarantined, now)
	gt.Record(500, 600, GapDeadZeroFill, now)
	gt.Record(900, 1000, GapQuarantined, now)
	gt.MarkAttemptFailed(900, now)
	gt.MarkAttemptFailed(900, now) // Attempts is now 3

	cases := []struct {
		name          string
		start, end    int64
		exhaust       int
		wantGap       bool
		wantExhausted bool
	}{
		{"invalid_range", 200, 100, 3, false, false},
		{"before_all", 0, 100, 3, false, false},
		{"between_gaps", 200, 500, 3, false, false},
		{"quarantined_below_threshold", 150, 250, 3, true, false},
		{"quarantined_equal_threshold", 100, 200, 1, true, true},
		{"dead_gap", 550, 700, 99, true, true},
		{"attempts_exhausted", 850, 950, 3, true, true},
		{"spanning_quarantined_and_dead", 100, 600, 3, true, true},
		{"after_all", 1000, 1200, 3, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotGap, gotExhausted := gt.InspectRange(tc.start, tc.end, tc.exhaust)
			if gotGap != tc.wantGap || gotExhausted != tc.wantExhausted {
				t.Fatalf("InspectRange(%d,%d,%d) = (%v,%v), want (%v,%v)",
					tc.start, tc.end, tc.exhaust, gotGap, gotExhausted, tc.wantGap, tc.wantExhausted)
			}
		})
	}
}

func TestGapTrackerNextDueGapForReadersPlaybackOrderAndRoundRobin(t *testing.T) {
	gt := NewGapTracker()
	t0 := time.Unix(1_700_000_000, 0)

	gt.Record(1000, 2000, GapQuarantined, t0)
	gt.Record(5000, 6000, GapQuarantined, t0)
	gt.Record(9000, 10000, GapQuarantined, t0)

	// Mark gap 1 as more recently attempted than gap 2 and gap 3, and make all due.
	gt.MarkAttemptStarted(1000, t0.Add(5*time.Second))
	gt.MarkAttemptStarted(5000, t0.Add(1*time.Second))
	gt.MarkAttemptStarted(9000, t0.Add(3*time.Second))
	dueNow := t0.Add(time.Minute)

	// 1. No readers (prehydrate/EOF cleanup): rotates by oldest LastAttemptAt -> gap 2 [5000, 6000)
	s, e, ok := gt.NextDueGapForReaders(dueNow, GapQuarantined, nil, nil)
	if !ok || s != 5000 || e != 6000 {
		t.Fatalf("Expected round-robin oldest LastAttemptAt [5000,6000), got [%d,%d) ok=%v", s, e, ok)
	}
	// After attempting [5000,6000) at t0+10s, next round-robin should pick [9000,10000) (t0+3s)
	gt.MarkAttemptStarted(5000, t0.Add(10*time.Second))
	s, e, ok = gt.NextDueGapForReaders(dueNow, GapQuarantined, nil, nil)
	if !ok || s != 9000 || e != 10000 {
		t.Fatalf("Expected next round-robin [9000,10000), got [%d,%d) ok=%v", s, e, ok)
	}

	// 2. Active live reader at offset 500 (before gap 1): must pick closest ahead [1000,2000)
	//    even though gap 3 has an older LastAttemptAt.
	s, e, ok = gt.NextDueGapForReaders(dueNow, GapQuarantined, []int64{500}, nil)
	if !ok || s != 1000 || e != 2000 {
		t.Fatalf("Expected closest gap ahead of reader [1000,2000), got [%d,%d) ok=%v", s, e, ok)
	}

	// 3. Active live reader at offset 2500 (past gap 1, before gap 2): picks [5000,6000)
	s, e, ok = gt.NextDueGapForReaders(dueNow, GapQuarantined, []int64{2500}, nil)
	if !ok || s != 5000 || e != 6000 {
		t.Fatalf("Expected closest gap ahead of reader 2500 -> [5000,6000), got [%d,%d) ok=%v", s, e, ok)
	}

	// 4. Active live reader past all gaps (offset 20000): falls back to round-robin oldest LastAttemptAt [9000,10000)
	s, e, ok = gt.NextDueGapForReaders(dueNow, GapQuarantined, []int64{20000}, nil)
	if !ok || s != 9000 || e != 10000 {
		t.Fatalf("Expected round-robin fallback when all gaps behind reader -> [9000,10000), got [%d,%d) ok=%v", s, e, ok)
	}
}
