package main

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SlotPriority defines the unified admission and preemption hierarchy for upstream connections.
type SlotPriority int

const (
	SlotPriorityLivePrimary  SlotPriority = 1 // Active human VOD primary worker & Cache MISS probe
	SlotPriorityBoost        SlotPriority = 2 // 2nd+ parallel worker (TailPrefetch, parallel seek, manual +Worker) & HIT revalidation
	SlotPriorityLiveGrace    SlotPriority = 3 // 0-client LIVE_SESSION_GRACE hold
	SlotPriorityPrehydration SlotPriority = 4 // Queued background episode prehydration
)

// CapacityView represents a normalized snapshot of upstream provider headroom.
type CapacityView struct {
	Known           bool
	FromDispatcharr bool
	MaxSlots        int // 0 means unlimited when Known is true
	ActiveLocal     int // Active workers across GlobalRegistry.Files + GlobalInFlightProbes
	Available       int
	LiveClients     int
	Reservation     int
}

var (
	arbiterWarnMu          sync.Mutex
	lastWarnedCapacitySig  string
	arbiterPreemptWaitTime = 1500 * time.Millisecond
)

func resetArbiterWarningStateForTest() {
	arbiterWarnMu.Lock()
	lastWarnedCapacitySig = ""
	arbiterWarnMu.Unlock()
}

func maybeLogCapacityReservationWarning(view CapacityView) {
	if !view.Known || view.MaxSlots <= 0 || view.MaxSlots > view.Reservation {
		return
	}
	sig := fmt.Sprintf("%v:%d:%d", view.FromDispatcharr, view.MaxSlots, view.Reservation)
	arbiterWarnMu.Lock()
	if lastWarnedCapacitySig == sig {
		arbiterWarnMu.Unlock()
		return
	}
	lastWarnedCapacitySig = sig
	arbiterWarnMu.Unlock()

	log.Printf("[Arbiter] WARNING: Capacity limit (%d) <= PREHYDRATE_CAPACITY_RESERVATION (%d): background prehydration has 0 available slots and will stay paused. Set PREHYDRATE_CAPACITY_RESERVATION=0 to allow idle prehydration (warning: on a single-slot account, active prehydration will occupy the sole upstream slot and can conflict with Live TV / Catch-Up viewing).",
		view.MaxSlots, view.Reservation)
}

func countActiveLocalUpstreamSlots() int {
	return countActiveLocalUpstreamSlotsForApp(nil)
}

func countActiveLocalUpstreamSlotsForApp(app *App) int {
	active := int(app.inFlightProbesCount())
	if active < 0 {
		active = 0
	}
	reg := app.runtimeRegistry()
	if reg == nil {
		return active
	}

	reg.Lock.RLock()
	files := make([]*FileCacheState, 0, len(reg.Files))
	for _, fs := range reg.Files {
		if fs != nil {
			files = append(files, fs)
		}
	}
	reg.Lock.RUnlock()

	for _, fs := range files {
		fs.WorkersLock.Lock()
		active += len(fs.ActiveWorkers)
		fs.WorkersLock.Unlock()
	}
	return active
}

// SnapshotUpstreamCapacity builds a unified view of upstream capacity from Dispatcharr
// (when available), standalone MAX_UPSTREAM_CONNECTIONS, or blind optimistic mode.
func SnapshotUpstreamCapacity(targetURL string) CapacityView {
	return SnapshotUpstreamCapacityForApp(nil, targetURL)
}

func SnapshotUpstreamCapacityForApp(app *App, targetURL string) CapacityView {
	return snapshotUpstreamCapacityForAppWithPM(app, targetURL, app.runtimePrehydration())
}

func snapshotUpstreamCapacityFromPM(targetURL string, pm *PrehydrationManager) CapacityView {
	return snapshotUpstreamCapacityForAppWithPM(pm.runtimeApp(), targetURL, pm)
}

func snapshotUpstreamCapacityForAppWithPM(app *App, targetURL string, pm *PrehydrationManager) CapacityView {
	if app == nil && pm != nil {
		app = pm.runtimeApp()
	}
	cfg := app.runtimeConfig()
	activeLocal := countActiveLocalUpstreamSlotsForApp(app)

	var report *ProviderCapacityReport
	var startedSincePoll int
	if pm != nil {
		report, startedSincePoll = pm.snapshotCapacityState()
	}

	if report != nil && report.Status == "ok" {
		res := 1
		if cfg != nil {
			res = cfg.GetEffectivePrehydrateCapacityReservation(true)
		}
		if report.TotalMaxStreams >= 999 || report.TotalMaxStreams <= 0 {
			avail := report.TotalAvailableStreams
			if avail <= 0 {
				avail = 999
			}
			return CapacityView{
				Known:           true,
				FromDispatcharr: true,
				MaxSlots:        0,
				ActiveLocal:     activeLocal,
				Available:       avail,
				LiveClients:     report.LiveClients,
				Reservation:     res,
			}
		}

		avail := report.TotalAvailableStreams
		if report.TargetAvailableStreams > 0 && report.TargetAvailableStreams < avail {
			avail = report.TargetAvailableStreams
		}
		avail -= startedSincePoll
		if avail < 0 {
			avail = 0
		}

		view := CapacityView{
			Known:           true,
			FromDispatcharr: true,
			MaxSlots:        report.TotalMaxStreams,
			ActiveLocal:     activeLocal,
			Available:       avail,
			LiveClients:     report.LiveClients,
			Reservation:     res,
		}
		maybeLogCapacityReservationWarning(view)
		return view
	}

	hasDispatcharrCfg := cfg != nil && strings.TrimSpace(cfg.GetDispatcharrURL()) != ""
	res := 0
	if cfg != nil {
		res = cfg.GetEffectivePrehydrateCapacityReservation(hasDispatcharrCfg)
	} else if hasDispatcharrCfg {
		res = 1
	}

	if cfg != nil && cfg.GetMaxUpstreamConnections() > 0 {
		maxSlots := cfg.GetMaxUpstreamConnections()
		avail := maxSlots - activeLocal
		if avail < 0 {
			avail = 0
		}
		view := CapacityView{
			Known:           true,
			FromDispatcharr: false,
			MaxSlots:        maxSlots,
			ActiveLocal:     activeLocal,
			Available:       avail,
			Reservation:     res,
		}
		maybeLogCapacityReservationWarning(view)
		return view
	}

	return CapacityView{
		Known:           false,
		FromDispatcharr: false,
		ActiveLocal:     activeLocal,
		Reservation:     res,
	}
}

func hasPrehydrationSlotHeadroom(view CapacityView) bool {
	if !view.Known || view.MaxSlots == 0 {
		return true
	}
	if view.Reservation == 0 && view.LiveClients > 0 && view.Available <= 1 {
		return false
	}
	return view.Available >= view.Reservation+1
}

// CanAcquireUpstreamSlot evaluates whether work at `priority` may open an upstream connection.
func CanAcquireUpstreamSlot(priority SlotPriority, targetURL string) bool {
	return CanAcquireUpstreamSlotForApp(nil, priority, targetURL)
}

func CanAcquireUpstreamSlotForApp(app *App, priority SlotPriority, targetURL string) bool {
	return canAcquireUpstreamSlotForAppWithPM(app, priority, targetURL, app.runtimePrehydration())
}

func canAcquireUpstreamSlotWithPM(priority SlotPriority, targetURL string, pm *PrehydrationManager) bool {
	return canAcquireUpstreamSlotForAppWithPM(pm.runtimeApp(), priority, targetURL, pm)
}

func canAcquireUpstreamSlotForAppWithPM(app *App, priority SlotPriority, targetURL string, pm *PrehydrationManager) bool {
	view := snapshotUpstreamCapacityForAppWithPM(app, targetURL, pm)

	switch priority {
	case SlotPriorityLivePrimary:
		return true
	case SlotPriorityBoost:
		if !view.Known || view.MaxSlots == 0 {
			return true
		}
		return view.Available >= 1
	case SlotPriorityPrehydration:
		if !view.Known {
			if pm != nil {
				return pm.activePrehydrationCount() == 0
			}
			return true
		}
		return hasPrehydrationSlotHeadroom(view)
	case SlotPriorityLiveGrace:
		if !view.Known || view.MaxSlots == 0 {
			return true
		}
		return view.Available >= view.Reservation
	default:
		return true
	}
}

// CanContinuePrehydrationSlot reports whether an already-active background prehydration
// may open a retry/probe/heal connection without encroaching on reserved live headroom.
// Unlike CanAcquireUpstreamSlot(SlotPriorityPrehydration, ...), unknown uncapped standalone
// mode remains allowed even while the prehydration itself is in activePrehydrations.
func CanContinuePrehydrationSlot(targetURL string) bool {
	return CanContinuePrehydrationSlotForApp(nil, targetURL)
}

func CanContinuePrehydrationSlotForApp(app *App, targetURL string) bool {
	return canContinuePrehydrationSlotForAppWithPM(app, targetURL, app.runtimePrehydration())
}

func canContinuePrehydrationSlotWithPM(targetURL string, pm *PrehydrationManager) bool {
	return canContinuePrehydrationSlotForAppWithPM(pm.runtimeApp(), targetURL, pm)
}

func canContinuePrehydrationSlotForAppWithPM(app *App, targetURL string, pm *PrehydrationManager) bool {
	return hasPrehydrationSlotHeadroom(snapshotUpstreamCapacityForAppWithPM(app, targetURL, pm))
}

// EffectiveLiveSessionGrace caps LIVE_SESSION_GRACE to a short reconnect window when capacity is tight.
func EffectiveLiveSessionGrace(targetURL string, configuredGrace time.Duration) time.Duration {
	return EffectiveLiveSessionGraceForApp(nil, targetURL, configuredGrace)
}

func EffectiveLiveSessionGraceForApp(app *App, targetURL string, configuredGrace time.Duration) time.Duration {
	if configuredGrace <= 0 {
		return 0
	}
	view := SnapshotUpstreamCapacityForApp(app, targetURL)
	if view.Known && view.MaxSlots > 0 && view.Available < view.Reservation {
		if configuredGrace > 3*time.Second {
			return 3 * time.Second
		}
	}
	return configuredGrace
}

// WaitForWorkerDone waits until w exits (after its upstream socket closes), ctx cancels, or timeout expires.
func WaitForWorkerDone(w *Worker, ctx context.Context, timeout time.Duration) {
	if w == nil || w.done == nil {
		return
	}
	waitForWorkerDones(ctx, []chan struct{}{w.done}, timeout)
}

func waitForWorkerDones(ctx context.Context, doneChs []chan struct{}, timeout time.Duration) {
	if len(doneChs) == 0 {
		return
	}
	if timeout <= 0 {
		timeout = arbiterPreemptWaitTime
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for _, ch := range doneChs {
		if ch == nil {
			continue
		}
		if ctx != nil {
			select {
			case <-ch:
			case <-ctx.Done():
				return
			case <-timer.C:
				return
			}
		} else {
			select {
			case <-ch:
			case <-timer.C:
				return
			}
		}
	}
}

func yieldFileForArbiter(fs *FileCacheState, reason string) {
	yieldFileForArbiterForApp(nil, fs, reason)
}

func yieldFileForArbiterForApp(app *App, fs *FileCacheState, reason string) {
	if fs == nil {
		return
	}
	if app == nil {
		app = fs.runtimeApp()
	}
	if pm := app.runtimePrehydration(); pm != nil {
		pm.YieldState(fs, reason)
		return
	}
	fs.Lock.Lock()
	cancel := fs.Cancel
	fs.Cancel = nil
	fs.IsYielding = true
	wasInHold := !fs.LiveHoldUntil.IsZero()
	fs.LiveHoldUntil = time.Time{}
	fs.LiveHoldStartedAt = time.Time{}
	fs.WriterActive = false
	fs.Lock.Unlock()
	if wasInHold {
		if gt := app.runtimeGraceTelemetry(); gt != nil {
			gt.RecordLiveHydrationPreempted()
		}
	}
	fs.SetUpstreamStatus("Yielding")
	if cancel != nil {
		cancel()
	}
}

func snapshotWorkerDoneChs(fs *FileCacheState) []chan struct{} {
	if fs == nil {
		return nil
	}
	fs.WorkersLock.Lock()
	defer fs.WorkersLock.Unlock()
	if len(fs.ActiveWorkers) == 0 {
		return nil
	}
	chs := make([]chan struct{}, 0, len(fs.ActiveWorkers))
	for _, w := range fs.ActiveWorkers {
		if w != nil && w.done != nil {
			chs = append(chs, w.done)
		}
	}
	return chs
}

type graceCandidate struct {
	fs        *FileCacheState
	holdUntil time.Time
}

// sortPreemptionP4Candidates orders background prehydrations oldest-progress first
// (3s bucket), then lowest completion %, then canonical key.
func sortPreemptionP4Candidates(candidates []*FileCacheState) {
	sort.Slice(candidates, func(i, j int) bool {
		progI := atomic.LoadInt64(&candidates[i].LastProgressTimeNano)
		progJ := atomic.LoadInt64(&candidates[j].LastProgressTimeNano)
		diff := progI - progJ
		if diff < -int64(3*time.Second) {
			return true
		}
		if diff > int64(3*time.Second) {
			return false
		}
		var pctI, pctJ float64
		if candidates[i].TotalSize > 0 {
			pctI = float64(candidates[i].RangeSet.TotalBytes()) / float64(candidates[i].TotalSize)
		}
		if candidates[j].TotalSize > 0 {
			pctJ = float64(candidates[j].RangeSet.TotalBytes()) / float64(candidates[j].TotalSize)
		}
		if pctI != pctJ {
			return pctI < pctJ
		}
		return candidates[i].Key < candidates[j].Key
	})
}

// sortPreemptionP3Candidates orders 0-socket grace-held files earliest-expiring first, then by key.
func sortPreemptionP3Candidates(candidates []graceCandidate) {
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].holdUntil.Equal(candidates[j].holdUntil) {
			return candidates[i].holdUntil.Before(candidates[j].holdUntil)
		}
		return candidates[i].fs.Key < candidates[j].fs.Key
	})
}

// PreemptLowerPrioritySlot yields the lowest-priority active holder strictly below `requester`
// and waits for its upstream socket(s) to close cleanly before returning true.
func PreemptLowerPrioritySlot(ctx context.Context, requester SlotPriority, excludeKey string, reason string) bool {
	return PreemptLowerPrioritySlotForApp(nil, ctx, requester, excludeKey, reason)
}

func PreemptLowerPrioritySlotForApp(app *App, ctx context.Context, requester SlotPriority, excludeKey string, reason string) bool {
	reg := app.runtimeRegistry()
	if requester >= SlotPriorityPrehydration || reg == nil {
		return false
	}

	reg.Lock.RLock()
	files := make([]*FileCacheState, 0, len(reg.Files))
	for _, fs := range reg.Files {
		if fs != nil {
			files = append(files, fs)
		}
	}
	reg.Lock.RUnlock()

	type boostCandidate struct {
		fs            *FileCacheState
		clientOffsets []int64
	}

	var p4Candidates []*FileCacheState
	var p3Candidates []graceCandidate
	var p2Candidates []boostCandidate

	for _, fs := range files {
		fs.Lock.Lock()
		if fs.Key == excludeKey || fs.IsProbe || fs.IsYielding || fs.IsCommitting || !fs.WriterActive {
			fs.Lock.Unlock()
			continue
		}
		clientCount := len(fs.Clients)
		isPrehydrating := fs.IsPrehydrating
		holdUntil := fs.LiveHoldUntil
		var offsets []int64
		if clientCount > 0 && requester == SlotPriorityLivePrimary {
			for _, off := range fs.ClientOffsets {
				offsets = append(offsets, off)
			}
		}
		fs.Lock.Unlock()

		if clientCount == 0 && isPrehydrating {
			p4Candidates = append(p4Candidates, fs)
		} else if clientCount == 0 && !isPrehydrating && !holdUntil.IsZero() {
			p3Candidates = append(p3Candidates, graceCandidate{fs: fs, holdUntil: holdUntil})
		} else if clientCount > 0 && requester == SlotPriorityLivePrimary {
			fs.WorkersLock.Lock()
			workerCount := len(fs.ActiveWorkers)
			fs.WorkersLock.Unlock()
			if workerCount >= 2 {
				p2Candidates = append(p2Candidates, boostCandidate{fs: fs, clientOffsets: offsets})
			}
		}
	}

	// Tier 1: Yield P4 background prehydration (oldest progress, then lowest completion %)
	if len(p4Candidates) > 0 && requester < SlotPriorityPrehydration {
		sortPreemptionP4Candidates(p4Candidates)
		victim := p4Candidates[0]
		doneChs := snapshotWorkerDoneChs(victim)
		log.Printf("[Arbiter] Preempting P4 prehydration %s (%s)", victim.Key, reason)
		yieldFileForArbiterForApp(app, victim, reason)
		waitForWorkerDones(ctx, doneChs, arbiterPreemptWaitTime)
		return true
	}

	// Tier 2: Yield P3 live session grace hold (earliest-expiring first)
	if len(p3Candidates) > 0 && requester < SlotPriorityLiveGrace {
		sortPreemptionP3Candidates(p3Candidates)
		victim := p3Candidates[0].fs
		doneChs := snapshotWorkerDoneChs(victim)
		log.Printf("[Arbiter] Preempting P3 grace hold %s (%s)", victim.Key, reason)
		yieldFileForArbiterForApp(app, victim, reason)
		waitForWorkerDones(ctx, doneChs, arbiterPreemptWaitTime)
		return true
	}

	// Tier 3: Trim a secondary P2 boost worker on another active file, leaving its primary P1 worker running
	if requester == SlotPriorityLivePrimary && len(p2Candidates) > 0 {
		for _, cand := range p2Candidates {
			cand.fs.WorkersLock.Lock()
			if len(cand.fs.ActiveWorkers) < 2 {
				cand.fs.WorkersLock.Unlock()
				continue
			}
			var victimWorker *Worker
			victimIdx := -1
			var maxDist int64 = -1
			for idx, w := range cand.fs.ActiveWorkers {
				if w == nil {
					continue
				}
				wCur := atomic.LoadInt64(&w.currentOffset)
				var minDist int64 = 1<<62 - 1
				if len(cand.clientOffsets) == 0 {
					minDist = wCur
				} else {
					for _, co := range cand.clientOffsets {
						d := co - wCur
						if d < 0 {
							d = -d
						}
						if d < minDist {
							minDist = d
						}
					}
				}
				if minDist >= maxDist {
					maxDist = minDist
					victimWorker = w
					victimIdx = idx
				}
			}
			if victimWorker != nil && victimIdx >= 0 {
				cand.fs.ActiveWorkers = append(cand.fs.ActiveWorkers[:victimIdx], cand.fs.ActiveWorkers[victimIdx+1:]...)
				cand.fs.WorkersLock.Unlock()
				log.Printf("[Arbiter] Preempting P2 secondary worker %d on %s (%s)", victimWorker.id, cand.fs.Key, reason)
				if victimWorker.cancel != nil {
					victimWorker.cancel()
				}
				WaitForWorkerDone(victimWorker, ctx, arbiterPreemptWaitTime)
				return true
			}
			cand.fs.WorkersLock.Unlock()
		}
	}

	return false
}

// PrepareForLiveUpstreamRequest clears lower-priority background/boost work before an incoming
// live P1 VOD request probes or connects when known capacity headroom is exhausted.
func PrepareForLiveUpstreamRequest(ctx context.Context, targetURL string, excludeKey string) bool {
	return PrepareForLiveUpstreamRequestForApp(nil, ctx, targetURL, excludeKey)
}

func PrepareForLiveUpstreamRequestForApp(app *App, ctx context.Context, targetURL string, excludeKey string) bool {
	view := SnapshotUpstreamCapacityForApp(app, targetURL)
	if view.Known && view.MaxSlots > 0 && view.Available < 1 {
		return PreemptLowerPrioritySlotForApp(app, ctx, SlotPriorityLivePrimary, excludeKey, "Preempted for incoming live VOD playback")
	}
	return false
}
