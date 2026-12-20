package main

import (
	"time"

	"skimmarr/internal/gaptracker"
)

type GapStatus = gaptracker.GapStatus

const (
	GapQuarantined  = gaptracker.GapQuarantined
	GapDeadZeroFill = gaptracker.GapDeadZeroFill
)

type TrackedGap = gaptracker.TrackedGap
type HealedGapEvent = gaptracker.HealedGapEvent
type DashboardGap = gaptracker.DashboardGap
type GapTracker = gaptracker.GapTracker

func NewGapTracker() *GapTracker {
	return gaptracker.NewGapTracker()
}

func gapRetryBackoff(attempts int) time.Duration {
	return gaptracker.RetryBackoff(attempts)
}

func gapRetryBackoffWithLimits(attempts int, base, maxBackoff time.Duration) time.Duration {
	return gaptracker.RetryBackoffWithLimits(attempts, base, maxBackoff)
}
