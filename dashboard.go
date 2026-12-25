package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type SSEEvent struct {
	Type string
	Data string
}

type LogBroker struct {
	lock             sync.Mutex
	listeners        map[chan SSEEvent]bool
	stdout           io.Writer
	broadcasting     atomic.Int32
	broadcastPending atomic.Int32

	history             []string
	maxHistory          int
	logPath             string
	maxFileBytes        int64
	fileCh              chan string
	stopCh              chan struct{}
	stopOnce            sync.Once
	writerWg            sync.WaitGroup
	listenerWake        chan struct{}
	activityWake        chan struct{}
	stateActiveInterval time.Duration
	stateIdleInterval   time.Duration
	statePayloadBuilder func() ([]byte, error) // nil defaults to buildStatePayload
	activityCheck       func() bool            // nil falls back to GlobalRegistry / GlobalHybridDemoter
}

// SetStatePayloadBuilder wires the SSE state payload builder for this LogBroker.
func (lb *LogBroker) SetStatePayloadBuilder(fn func() ([]byte, error)) {
	if lb == nil {
		return
	}
	lb.lock.Lock()
	lb.statePayloadBuilder = fn
	lb.lock.Unlock()
}

// SetActivityCheck wires the active/idle cadence predicate for stateBroadcasterLoop.
func (lb *LogBroker) SetActivityCheck(fn func() bool) {
	if lb == nil {
		return
	}
	lb.lock.Lock()
	lb.activityCheck = fn
	lb.lock.Unlock()
}

var GlobalLogBroker *LogBroker
var ServerInstanceID = fmt.Sprintf("%d", time.Now().UnixNano())

// NewLogBroker initializes a LogBroker with an in-memory tail ring buffer and optional
// 2-file size-capped disk persistence (logPath + logPath+".1").
func NewLogBroker(stdout io.Writer, logPath string, maxBytes int64, maxHistory int) *LogBroker {
	if stdout == nil {
		stdout = io.Discard
	}
	if maxHistory <= 0 {
		maxHistory = 500
	}
	var rollBytes int64
	if logPath != "" && maxBytes > 0 {
		rollBytes = maxBytes / 2
		if rollBytes <= 0 {
			rollBytes = 1
		}
	}

	lb := &LogBroker{
		listeners:           make(map[chan SSEEvent]bool),
		stdout:              stdout,
		maxHistory:          maxHistory,
		logPath:             logPath,
		maxFileBytes:        rollBytes,
		stopCh:              make(chan struct{}),
		listenerWake:        make(chan struct{}, 1),
		activityWake:        make(chan struct{}, 1),
		stateActiveInterval: 250 * time.Millisecond,
		stateIdleInterval:   3 * time.Second,
	}

	if lb.logPath != "" && lb.maxFileBytes > 0 {
		lb.history = readTailLinesFromFiles([]string{lb.logPath + ".1", lb.logPath}, lb.maxHistory)
		lb.fileCh = make(chan string, 1024)
		lb.writerWg.Add(1)
		go lb.fileWriterLoop()
	}

	lb.writerWg.Add(1)
	go lb.stateBroadcasterLoop()

	return lb
}

// NewLogBrokerForConfig constructs a LogBroker configured from cfg without
// touching package-level globals or redirecting the global standard logger.
func NewLogBrokerForConfig(cfg *Config, out io.Writer) *LogBroker {
	var logPath string
	var maxBytes int64
	if cfg != nil {
		maxBytes = cfg.GetLogMaxBytes()
		if stateDir := cfg.GetStateDir(); stateDir != "" && maxBytes > 0 {
			logPath = filepath.Join(stateDir, "skimmarr.log")
		}
	}
	return NewLogBroker(out, logPath, maxBytes, 500)
}

func InitLogBroker() {
	if old := GlobalLogBroker; old != nil {
		old.Stop()
	}
	GlobalLogBroker = NewLogBrokerForConfig(GlobalConfig, os.Stderr)
	// Direct all Go log output to our broker
	log.SetOutput(GlobalLogBroker)
}

// Stop flushes queued log lines to disk and stops the background file writer.
func (lb *LogBroker) Stop() {
	if lb == nil {
		return
	}
	lb.stopOnce.Do(func() {
		if lb.stopCh != nil {
			close(lb.stopCh)
		}
	})
	lb.writerWg.Wait()
}

// SnapshotHistory returns a copy of the retained recent log lines.
func (lb *LogBroker) SnapshotHistory() []string {
	if lb == nil {
		return nil
	}
	lb.lock.Lock()
	defer lb.lock.Unlock()
	if len(lb.history) == 0 {
		return nil
	}
	out := make([]string, len(lb.history))
	copy(out, lb.history)
	return out
}

func readTailLinesFromFiles(paths []string, maxLines int) []string {
	if maxLines <= 0 {
		return nil
	}
	ring := make([]string, 0, maxLines)
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			line := strings.TrimRight(scanner.Text(), "\r")
			if strings.TrimSpace(line) == "" {
				continue
			}
			if len(ring) < maxLines {
				ring = append(ring, line)
			} else {
				copy(ring, ring[1:])
				ring[len(ring)-1] = line
			}
		}
		_ = f.Close()
	}
	return ring
}

func (lb *LogBroker) openLogFileForAppend() (*os.File, int64, error) {
	if dir := filepath.Dir(lb.logPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, 0, err
		}
	}
	f, err := os.OpenFile(lb.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, 0, err
	}
	var curSize int64
	if st, err := f.Stat(); err == nil {
		curSize = st.Size()
	}
	return f, curSize, nil
}

func (lb *LogBroker) fileWriterLoop() {
	defer lb.writerWg.Done()

	var f *os.File
	var curSize int64
	var warnOnce sync.Once
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()

	writeLine := func(line string) {
		lineBytes := []byte(line + "\n")
		if f == nil {
			opened, sz, err := lb.openLogFileForAppend()
			if err != nil {
				warnOnce.Do(func() {
					_, _ = fmt.Fprintf(lb.stdout, "[LogBroker] Failed to open persistent log %s: %v\n", lb.logPath, err)
				})
				return
			}
			f = opened
			curSize = sz
		}

		if curSize > 0 && curSize+int64(len(lineBytes)) > lb.maxFileBytes {
			_ = f.Close()
			f = nil
			backupPath := lb.logPath + ".1"
			_ = os.Remove(backupPath)
			_ = os.Rename(lb.logPath, backupPath)
			opened, sz, err := lb.openLogFileForAppend()
			if err != nil {
				warnOnce.Do(func() {
					_, _ = fmt.Fprintf(lb.stdout, "[LogBroker] Failed to rotate persistent log %s: %v\n", lb.logPath, err)
				})
				return
			}
			f = opened
			curSize = sz
		}

		if _, err := f.Write(lineBytes); err != nil {
			_ = f.Close()
			f = nil
			warnOnce.Do(func() {
				_, _ = fmt.Fprintf(lb.stdout, "[LogBroker] Failed writing persistent log %s: %v\n", lb.logPath, err)
			})
			return
		}
		curSize += int64(len(lineBytes))
	}

	for {
		select {
		case line := <-lb.fileCh:
			writeLine(line)
		case <-lb.stopCh:
			for {
				select {
				case line := <-lb.fileCh:
					writeLine(line)
				default:
					return
				}
			}
		}
	}
}

func (lb *LogBroker) Write(p []byte) (n int, err error) {
	// Write to console
	n, err = lb.stdout.Write(p)

	rawLines := strings.Split(string(p), "\n")
	lines := make([]string, 0, len(rawLines))
	for _, raw := range rawLines {
		line := strings.TrimRight(raw, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		lines = append(lines, line)
	}
	if len(lines) == 0 {
		return n, err
	}

	// Record history, enqueue disk persistence, and broadcast to active SSE listeners
	lb.lock.Lock()
	defer lb.lock.Unlock()
	maxHist := lb.maxHistory
	if maxHist <= 0 {
		maxHist = 500
	}
	for _, line := range lines {
		lb.history = append(lb.history, line)
		if lb.fileCh != nil {
			select {
			case <-lb.stopCh:
			default:
				select {
				case lb.fileCh <- line:
				default:
				}
			}
		}
		evt := SSEEvent{
			Type: "log",
			Data: line,
		}
		for listener := range lb.listeners {
			select {
			case listener <- evt:
			default:
				// Client channel full, skip to avoid blocking
			}
		}
	}
	if len(lb.history) > maxHist {
		trimmed := make([]string, maxHist)
		copy(trimmed, lb.history[len(lb.history)-maxHist:])
		lb.history = trimmed
	}
	return n, err
}

func (lb *LogBroker) Register(ch chan SSEEvent) {
	lb.lock.Lock()
	lb.listeners[ch] = true
	shouldWake := len(lb.listeners) == 1 && lb.listenerWake != nil
	lb.lock.Unlock()
	if shouldWake {
		select {
		case lb.listenerWake <- struct{}{}:
		default:
		}
	}
}

func (lb *LogBroker) Unregister(ch chan SSEEvent) {
	lb.lock.Lock()
	delete(lb.listeners, ch)
	shouldStopTimer := len(lb.listeners) == 0 && lb.activityWake != nil
	lb.lock.Unlock()
	if shouldStopTimer {
		select {
		case lb.activityWake <- struct{}{}:
		default:
		}
	}
}

func (lb *LogBroker) stateBroadcasterLoop() {
	defer lb.writerWg.Done()

	for {
		lb.lock.Lock()
		hasListeners := len(lb.listeners) > 0
		activeInterval := lb.stateActiveInterval
		idleInterval := lb.stateIdleInterval
		lb.lock.Unlock()

		if !hasListeners {
			select {
			case <-lb.listenerWake:
			case <-lb.stopCh:
				return
			}
			continue
		}

		if activeInterval <= 0 {
			activeInterval = 250 * time.Millisecond
		}
		if idleInterval <= 0 {
			idleInterval = 3 * time.Second
		}

		interval := idleInterval
		lb.lock.Lock()
		actCheck := lb.activityCheck
		lb.lock.Unlock()
		var hasActivity bool
		if actCheck != nil {
			hasActivity = actCheck()
		} else {
			hasActivity = GlobalRegistry != nil && GlobalRegistry.HasActiveActivity()
			if !hasActivity {
				if d := getGlobalHybridDemoter(); d != nil && d.HasActiveTransfers() {
					hasActivity = true
				}
			}
		}
		if hasActivity {
			interval = activeInterval
		}

		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
			lb.broadcastStateUpdate(false)
		case <-lb.activityWake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-lb.stopCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		}
	}
}

func (a *App) handleSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")

	// Ensure the connection is closeable / check if flusher is supported
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	broker := a.LogBroker
	eventChan := make(chan SSEEvent, 200)
	if broker != nil {
		broker.Register(eventChan)
		defer broker.Unregister(eventChan)
		if hist := broker.SnapshotHistory(); len(hist) > 0 {
			if histBytes, err := json.Marshal(hist); err == nil {
				if _, werr := fmt.Fprintf(w, "event: log_history\ndata: %s\n\n", string(histBytes)); werr != nil {
					return
				}
				flusher.Flush()
			}
		}
	}

	// Send initial state immediately for first paint; subsequent ticks arrive via
	// the single shared LogBroker.stateBroadcasterLoop().
	if err := a.sendStateUpdate(w, flusher); err != nil {
		return
	}

	// Handle SSE Stream
	for {
		select {
		case evt := <-eventChan:
			// Format as SSE data
			_, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evt.Type, evt.Data)
			if err != nil {
				return
			}
			flusher.Flush()

		case <-r.Context().Done():
			// Client disconnected
			return
		}
	}
}

func handleSSE(w http.ResponseWriter, r *http.Request) {
	globalAppView().handleSSE(w, r)
}

func (lb *LogBroker) BroadcastStateUpdate() {
	lb.broadcastStateUpdate(true)
}

func (lb *LogBroker) broadcastStateUpdate(wakeLoop bool) {
	if lb == nil {
		return
	}
	if lb.stopCh != nil {
		select {
		case <-lb.stopCh:
			return
		default:
		}
	}

	lb.lock.Lock()
	hasListeners := len(lb.listeners) > 0
	builder := lb.statePayloadBuilder
	lb.lock.Unlock()
	if !hasListeners {
		return
	}
	if wakeLoop && lb.activityWake != nil {
		select {
		case lb.activityWake <- struct{}{}:
		default:
		}
	}
	if builder == nil {
		builder = buildStatePayload
	}

	lb.broadcastPending.Store(1)
	if !lb.broadcasting.CompareAndSwap(0, 1) {
		return
	}
	defer lb.broadcasting.Store(0)

	for lb.broadcastPending.Swap(0) == 1 {
		if lb.stopCh != nil {
			select {
			case <-lb.stopCh:
				return
			default:
			}
		}
		payload, err := builder()
		if err != nil {
			return
		}

		evt := SSEEvent{
			Type: "state",
			Data: string(payload),
		}

		lb.lock.Lock()
		if len(lb.listeners) == 0 {
			lb.lock.Unlock()
			return
		}
		for listener := range lb.listeners {
			select {
			case listener <- evt:
			default:
			}
		}
		lb.lock.Unlock()
	}
}

func (a *App) sendStateUpdate(w http.ResponseWriter, flusher http.Flusher) error {
	payload, err := a.buildStatePayload()
	if err != nil {
		return err
	}

	_, err = fmt.Fprintf(w, "event: state\ndata: %s\n\n", string(payload))
	if err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func sendStateUpdate(w http.ResponseWriter, flusher http.Flusher) error {
	return globalAppView().sendStateUpdate(w, flusher)
}

type dashboardClientPos struct {
	ID         string `json:"id"`
	Offset     int64  `json:"offset"`
	RemoteAddr string `json:"remote_addr"`
	UserAgent  string `json:"user_agent"`
	Username   string `json:"username,omitempty"`
	IsStarving bool   `json:"is_starving"`
}

type dashboardWorker struct {
	ID              int    `json:"id"`
	CurrentOffset   int64  `json:"current_offset"`
	TargetEndOffset int64  `json:"target_end_offset"`
	Speed           int64  `json:"speed"`
	Status          string `json:"status"`
}

type dashboardFile struct {
	Key                  string               `json:"key"`
	URL                  string               `json:"url"`
	Title                string               `json:"title,omitempty"`
	MediaType            string               `json:"media_type,omitempty"`
	TotalSize            int64                `json:"total_size"`
	Ranges               [][]int64            `json:"ranges"`
	DownloadedBytes      int64                `json:"downloaded_bytes"`
	ActiveWriter         bool                 `json:"active_writer"`
	ActiveClients        int                  `json:"active_clients"`
	ActiveWorkers        int                  `json:"active_workers"`
	MaxWorkers           int                  `json:"max_workers"`
	CanAddWorker         bool                 `json:"can_add_worker"`
	AddWorkerBlockReason string               `json:"add_worker_block_reason,omitempty"`
	StarvingQueue        []int64              `json:"starving_queue"`
	StarvingList         map[string]int64     `json:"starving_clients"`
	DownloadSpeed        int64                `json:"download_speed"`
	AvgDownloadSpeed     int64                `json:"avg_download_speed"`
	UpstreamStatus       string               `json:"upstream_status"`
	IsStalled            bool                 `json:"is_stalled"`
	StalledSeconds       int                  `json:"stalled_seconds"`
	ClientPositions      []dashboardClientPos `json:"client_positions"`
	ConnectionsLast30s   int                  `json:"connections_last_30s"`
	ObservedCooldown     float64              `json:"observed_cooldown"`
	UpstreamUserAgent    string               `json:"upstream_user_agent"`
	IsPrehydrating       bool                 `json:"is_prehydrating"`
	IsYielding           bool                 `json:"is_yielding"`
	QueuedPrehydrations  int                  `json:"queued_prehydrations"`
	NextURLs             []string             `json:"next_urls,omitempty"`
	CommitProgress       *CommitProgress      `json:"commit_progress,omitempty"`
	TargetTier           string               `json:"target_tier,omitempty"`
	StagingTarget        string               `json:"staging_target,omitempty"`
	StagedRanges         [][]int64            `json:"staged_ranges,omitempty"`
	StagedChunks         int                  `json:"staged_chunks,omitempty"`
	TotalChunks          int                  `json:"total_chunks,omitempty"`
	RAMBufferBytes       int64                `json:"ram_buffer_bytes,omitempty"`
	TmpScratchBytes      int64                `json:"tmp_scratch_bytes,omitempty"`
	TmpScratchMaxBytes   int64                `json:"tmp_scratch_max_bytes,omitempty"`
	DiskWrittenBytes     int64                `json:"disk_written_bytes,omitempty"`
	LiveHoldRemainingSec int                  `json:"live_hold_remaining_sec,omitempty"`
	TransferKind         string               `json:"transfer_kind,omitempty"`
	Workers              []dashboardWorker    `json:"workers,omitempty"`
	Gaps                 []DashboardGap       `json:"gaps,omitempty"`
}

type dashboardProbeBuffer struct {
	Key            string   `json:"key"`
	URL            string   `json:"url"`
	Title          string   `json:"title,omitempty"`
	MediaType      string   `json:"media_type,omitempty"`
	TotalSize      int64    `json:"total_size"`
	RAMBytes       int64    `json:"ram_bytes"`
	UpstreamStatus string   `json:"upstream_status"`
	IdleSeconds    int      `json:"idle_seconds"`
	NextURLs       []string `json:"next_urls,omitempty"`
}

type dashboardQueuedPrehydration struct {
	Key       string   `json:"key"`
	URL       string   `json:"url"`
	Title     string   `json:"title,omitempty"`
	MediaType string   `json:"media_type,omitempty"`
	NextURLs  []string `json:"next_urls,omitempty"`
	NotBefore int64    `json:"not_before,omitempty"`
	Attempts  int      `json:"probe_attempts,omitempty"`
}

type dashboardSession struct {
	ClientSession
	Title               string `json:"title,omitempty"`
	MediaType           string `json:"media_type,omitempty"`
	BufferKind          string `json:"buffer_kind,omitempty"`
	BufferLookbackBytes int64  `json:"buffer_lookback_bytes,omitempty"`
	BufferAheadBytes    int64  `json:"buffer_ahead_bytes,omitempty"`
	BufferBytes         int64  `json:"buffer_bytes,omitempty"`
	BufferCapacityBytes int64  `json:"buffer_capacity_bytes,omitempty"`
	BufferLookbackCap   int64  `json:"buffer_lookback_cap_bytes,omitempty"`
	BufferAheadCap      int64  `json:"buffer_ahead_cap_bytes,omitempty"`
}

type dashboardStorageInfo struct {
	EffectiveBackend   string `json:"effective_backend"`
	TmpDir             string `json:"tmp_dir"`
	TmpUsedBytes       int64  `json:"tmp_used_bytes"`
	TmpObjects         int    `json:"tmp_objects"`
	TmpFileMaxBytes    int64  `json:"tmp_file_max_bytes"`
	TmpFreeBytes       uint64 `json:"tmp_free_bytes"`
	TmpMinFreeBytes    int64  `json:"tmp_min_free_bytes"`
	CacheEnabled       bool   `json:"cache_enabled"`
	CacheDir           string `json:"cache_dir"`
	CacheUsedBytes     int64  `json:"cache_used_bytes"`
	CacheObjects       int    `json:"cache_objects"`
	CacheMaxBytes      int64  `json:"cache_max_bytes"`
	CacheFreeBytes     uint64 `json:"cache_free_bytes"`
	CacheMinFreeBytes  int64  `json:"cache_min_free_bytes"`
	CacheHealthy       bool   `json:"cache_healthy"`
	S3Enabled          bool   `json:"s3_enabled"`
	S3Bucket           string `json:"s3_bucket,omitempty"`
	S3Endpoint         string `json:"s3_endpoint,omitempty"`
	S3UsedBytes        int64  `json:"s3_used_bytes"`
	S3Objects          int    `json:"s3_objects"`
	S3MaxBytes           int64   `json:"s3_max_bytes"`
	S3Healthy            bool    `json:"s3_healthy"`
	CacheMaxIdleAgeSec   int64   `json:"cache_max_idle_age_seconds"`
	CacheBytesDownloaded int64   `json:"cache_bytes_downloaded"`
	CacheBytesServed     int64   `json:"cache_bytes_served"`
	CacheBytesServedDisk int64   `json:"cache_bytes_served_disk"`
	CacheBytesServedS3   int64   `json:"cache_bytes_served_s3"`
	CacheRatio           float64 `json:"cache_ratio"`
	CacheHitRatioPct     float64 `json:"cache_hit_ratio_pct"`
	DemotedDiskToS3      int64   `json:"demoted_disk_to_s3"`
	DemotedDiskToS3Bytes int64   `json:"demoted_disk_to_s3_bytes"`
	EvictedCapacity      int64   `json:"evicted_capacity"`
	EvictedCapacityBytes int64   `json:"evicted_capacity_bytes"`
	EvictedTTL              int64   `json:"evicted_ttl"`
	EvictedTTLBytes         int64   `json:"evicted_ttl_bytes"`
	L1BackedObjects         int     `json:"l1_backed_objects,omitempty"`
	L1BackedBytes           int64   `json:"l1_backed_bytes,omitempty"`
	HybridLifecyclePrestage bool    `json:"hybrid_lifecycle_prestage,omitempty"`
	EvictionPolicy          string  `json:"eviction_policy,omitempty"`
	SameFilesystem           bool    `json:"same_filesystem"`
	CacheIsRemote            bool    `json:"cache_is_remote"`
	CacheFSType              string  `json:"cache_fs_type,omitempty"`
	TmpFSType                string  `json:"tmp_fs_type,omitempty"`
}

type dashboardSnapshot struct {
	StorageBackend    string                 `json:"storage_backend"`
	TotalCacheSize    int64                  `json:"total_cache_size_bytes"`
	MaxCacheSize      int64                  `json:"max_cache_size_bytes"`
	MaxObservedSpeed  int64                  `json:"max_observed_speed"`
	DiskFreeBytes     uint64                 `json:"disk_free_bytes"`
	MinDiskFreeBytes  int64                  `json:"min_disk_free_bytes"`
	Storage                 dashboardStorageInfo          `json:"storage"`
	ActiveFiles             []dashboardFile               `json:"active_downloads"`
	ActiveSessions          []dashboardSession            `json:"active_connections"`
	QueuedPrehydrationsList []dashboardQueuedPrehydration `json:"queued_prehydrations_list,omitempty"`
	ActiveVODClients        int                           `json:"active_vod_clients"`
	ActiveVODUpstream int                    `json:"active_vod_upstream"`
	ActiveVODProbes   int                    `json:"active_vod_probes"`
	ProbeActive       bool                   `json:"probe_active"`
	ProbeBuffers      []dashboardProbeBuffer `json:"probe_buffers"`
	ProviderCapacity  interface{}            `json:"provider_capacity,omitempty"`
	NASHealthy        bool                   `json:"nas_healthy"`
	S3Healthy         bool                   `json:"s3_healthy"`
	NASCircuitOpen    bool                   `json:"nas_circuit_open"`
	S3CircuitOpen     bool                   `json:"s3_circuit_open"`
	NASLastError      string                 `json:"nas_last_error,omitempty"`
	S3LastError       string                 `json:"s3_last_error,omitempty"`
}

func (s dashboardSnapshot) toBaseMap() map[string]interface{} {
	data := map[string]interface{}{
		"storage_backend":        s.StorageBackend,
		"total_cache_size_bytes": s.TotalCacheSize,
		"max_cache_size_bytes":   s.MaxCacheSize,
		"disk_free_bytes":        s.DiskFreeBytes,
		"storage":                s.Storage,
		"active_downloads":       s.ActiveFiles,
		"active_connections":     s.ActiveSessions,
		"active_vod_clients":     s.ActiveVODClients,
		"active_vod_upstream":    s.ActiveVODUpstream,
		"active_vod_probes":      s.ActiveVODProbes,
		"probe_active":           s.ProbeActive,
		"probe_buffers":          s.ProbeBuffers,
		"nas_healthy":            s.NASHealthy,
		"s3_healthy":             s.S3Healthy,
		"nas_circuit_open":       s.NASCircuitOpen,
		"s3_circuit_open":        s.S3CircuitOpen,
	}
	if s.NASLastError != "" {
		data["nas_last_error"] = s.NASLastError
	}
	if s.S3LastError != "" {
		data["s3_last_error"] = s.S3LastError
	}
	if len(s.QueuedPrehydrationsList) > 0 {
		data["queued_prehydrations_list"] = s.QueuedPrehydrationsList
	}
	if s.ProviderCapacity != nil {
		data["provider_capacity"] = s.ProviderCapacity
	}
	return data
}

func resolveMetadataForDashboard(cacheKey, rawURL string, fallbackHint *VODMetadata, missingURLs *[]string) (title, mediaType string) {
	return resolveMetadataForDashboardWith(GlobalVODMetadataCache, getGlobalCacheIndex(), cacheKey, rawURL, fallbackHint, missingURLs)
}

func resolveMetadataForDashboardWith(metaCache *VODMetadataCache, idx *CacheIndex, cacheKey, rawURL string, fallbackHint *VODMetadata, missingURLs *[]string) (title, mediaType string) {
	mediaType = inferFallbackMediaType(rawURL)
	var resolved VODMetadata
	hasResolved := false

	if metaCache != nil {
		if meta, ok := metaCache.LookupByKeyOrURL(cacheKey, rawURL); ok {
			resolved = meta
			hasResolved = true
		}
	}
	if fallbackHint != nil && HasAnyMetadata(*fallbackHint) {
		if hasResolved {
			resolved = MergeVODMetadata(resolved, *fallbackHint)
		} else {
			resolved = *fallbackHint
			hasResolved = true
		}
	}
	if idx != nil && cacheKey != "" {
		if entry, ok := idx.Get(cacheKey); ok && entry != nil {
			em := vodMetadataFromEntry(entry)
			if HasAnyMetadata(em) {
				if hasResolved {
					resolved = MergeVODMetadata(resolved, em)
				} else {
					resolved = em
					hasResolved = true
				}
			}
		}
	}

	if hasResolved {
		if resolved.MediaType != "" {
			mediaType = resolved.MediaType
		}
		title = strings.TrimSpace(resolved.Title)
		if title == "" {
			title = FormatDisplayTitle(resolved)
		}
		if title != "" {
			return title, mediaType
		}
	}

	if missingURLs != nil && rawURL != "" {
		*missingURLs = append(*missingURLs, rawURL)
	}
	return "", mediaType
}

func collectDashboardSnapshot() dashboardSnapshot {
	return globalAppView().collectDashboardSnapshot()
}

func (a *App) collectDashboardSnapshot() dashboardSnapshot {
	if a == nil {
		a = globalAppView()
	}
	cfg := a.Config
	reg := a.Registry
	storage := a.Storage
	cacheIdx := a.CacheIndex
	demoter := a.HybridDemoter
	pm := a.Prehydration
	hm := a.StorageHealth
	metaCache := a.VODMetadata

	var activeSessions []ClientSession
	if reg != nil {
		activeSessions = reg.GetActiveSessions()
	}

	var files []*FileCacheState
	if reg != nil {
		reg.Lock.RLock()
		files = make([]*FileCacheState, 0, len(reg.Files))
		for _, fileState := range reg.Files {
			files = append(files, fileState)
		}
		reg.Lock.RUnlock()
	}

	var activeFiles []dashboardFile
	seenActiveKeys := make(map[string]bool)
	probeFileKeys := make(map[string]bool)
	var probeBuffers []dashboardProbeBuffer
	liveBufByKey := make(map[string]*LiveBuffer)
	var missingMetaURLs []string
	activeVODUpstream := 0
	activeVODProbes := 0
	var tmpUsedBytes int64
	var tmpObjects int
	var inFlightDiskBytes int64
	var inFlightDiskUnaccountedBytes int64
	var unsyncedDL, unsyncedSV, unsyncedSVDisk, unsyncedSVS3 int64
	stallTimeout := 10 * time.Second
	if cfg != nil {
		stallTimeout = cfg.GetUpstreamStallTimeout()
	}
	for _, fileState := range files {
		fileDL, fileSV := fileState.UnsyncedTransferBytes()
		unsyncedDL += fileDL
		unsyncedSV += fileSV
		if fileSV > 0 {
			switch fileState.GetTargetTier() {
			case TierS3:
				unsyncedSVS3 += fileSV
			case TierDisk:
				unsyncedSVDisk += fileSV
			}
		}

		// Snapshot live workers under WorkersLock BEFORE acquiring fileState.Lock (lock ordering).
		var workerInfos []dashboardWorker
		fileState.WorkersLock.Lock()
		if len(fileState.ActiveWorkers) > 0 {
			workerInfos = make([]dashboardWorker, 0, len(fileState.ActiveWorkers))
			for _, w := range fileState.ActiveWorkers {
				if w == nil {
					continue
				}
				workerInfos = append(workerInfos, dashboardWorker{
					ID:              w.id,
					CurrentOffset:   atomic.LoadInt64(&w.currentOffset),
					TargetEndOffset: atomic.LoadInt64(&w.targetEndOffset),
					Speed:           atomic.LoadInt64(&w.speed),
					Status:          w.StatusString(stallTimeout),
				})
			}
			sort.Slice(workerInfos, func(i, j int) bool {
				return workerInfos[i].ID < workerInfos[j].ID
			})
		}
		fileState.WorkersLock.Unlock()

		fileState.Lock.Lock()
		if fileState.LiveBuffer != nil {
			liveBufByKey[fileState.Key] = fileState.LiveBuffer
		}
		if fileState.ChunkManager != nil {
			tmpUsedBytes += fileState.ChunkManager.GetInFlightBytes()
			tmpObjects++
		} else if fileState.DiskMaterialized {
			var diskBytes int64
			if fileState.DiskRangeSet != nil {
				diskBytes = fileState.DiskRangeSet.TotalBytes()
			} else if fileState.RangeSet != nil {
				diskBytes = fileState.RangeSet.TotalBytes()
			}
			if fileState.targetTierLocked() == TierDisk && fileState.Path != "" {
				inFlightDiskBytes += diskBytes
				if unaccounted := diskBytes - atomic.LoadInt64(&fileState.AccountedCacheBytes); unaccounted > 0 {
					inFlightDiskUnaccountedBytes += unaccounted
				}
			} else {
				tmpUsedBytes += diskBytes
				tmpObjects++
			}
		}
		if fileState.IsProbe {
			probeFileKeys[fileState.Key] = true
			ramBytes := int64(0)
			if fileState.LiveBuffer != nil {
				ramBytes = fileState.LiveBuffer.GetCurBytes()
			}
			lastProg := atomic.LoadInt64(&fileState.LastProgressTimeNano)
			idleSec := 0
			if lastProg > 0 {
				idleSec = int(time.Since(time.Unix(0, lastProg)).Seconds())
			}
			probeHint := fileState.MetaHint
			probeTitle, probeMediaType := resolveMetadataForDashboardWith(metaCache, cacheIdx, fileState.Key, fileState.URL, &probeHint, &missingMetaURLs)
			probeBuffers = append(probeBuffers, dashboardProbeBuffer{
				Key:            fileState.Key,
				URL:            redactUpstreamURL(fileState.URL),
				Title:          probeTitle,
				MediaType:      probeMediaType,
				TotalSize:      fileState.TotalSize,
				RAMBytes:       ramBytes,
				UpstreamStatus: fileState.UpstreamStatus,
				IdleSeconds:    idleSec,
				NextURLs:       redactUpstreamURLs(fileState.NextURLs),
			})
			fileActiveConns := 0
			for _, conn := range fileState.RecentConnections {
				if conn.Closed.IsZero() {
					fileActiveConns++
				}
			}
			activeVODUpstream += fileActiveConns
			activeVODProbes += fileActiveConns
			fileState.Lock.Unlock()
			continue
		}

		isDiskMat := fileState.DiskMaterialized
		isProbeFile := !isDiskMat && !fileState.IsPrehydrating && !fileState.IsYielding && fileState.UpstreamStatus != "Committing" && fileState.UpstreamStatus != "Pending Recompose"
		fileActiveConns := 0
		for _, conn := range fileState.RecentConnections {
			if conn.Closed.IsZero() {
				fileActiveConns++
			}
		}
		activeVODUpstream += fileActiveConns
		if isProbeFile {
			if fileActiveConns > 0 {
				activeVODProbes += fileActiveConns
			} else {
				activeVODProbes++
			}
		}
		k := fileState.Key
		downloaded := fileState.RangeSet.TotalBytes()
		isCompleted := fileState.RangeSet.IsComplete(fileState.TotalSize)

		if isCompleted && fileState.UpstreamStatus != "Committing" && fileState.UpstreamStatus != "Pending Recompose" {
			fileState.Lock.Unlock()
			continue
		}

		// Do not draw hydrations until we are sure that they aren't probes:
		// A file is drawn only if it has materialized on disk, is explicitly
		// prehydrating/yielding, or is committing.
		if isProbeFile {
			probeFileKeys[fileState.Key] = true
			fileState.Lock.Unlock()
			continue
		}

		ranges := fileState.RangeSet.ToSlices()

		// Collect display-starving offsets (gate transient live-edge waits behind 2s or upstream stall).
		nowSnap := time.Now()
		isUpstreamStalled := fileState.ZeroSpeedSec >= 3
		starveSet := make(map[int64]bool)
		var starveQueue []int64
		starvingCopy := make(map[string]int64)
		for clientID, offset := range fileState.Starving {
			if !isDisplayStarving(offset, fileState.StarvingSince[clientID], isUpstreamStalled, nowSnap) {
				continue
			}
			starvingCopy[clientID] = offset
			if !starveSet[offset] {
				starveSet[offset] = true
				starveQueue = append(starveQueue, offset)
			}
		}

		// Collect client playback positions for this file
		var clientPositions []dashboardClientPos
		for _, sess := range activeSessions {
			if sess.Key == k && !sess.PendingProbe && !probeFileKeys[sess.Key] {
				clientPositions = append(clientPositions, dashboardClientPos{
					ID:         sess.ID,
					Offset:     sess.Offset,
					RemoteAddr: sess.RemoteAddr,
					UserAgent:  sess.UserAgent,
					Username:   sess.Username,
					IsStarving: sess.StarvingOffset != -1,
				})
			}
		}

		// Count active connections and those closed within the last 30s without mutating state.
		activeCount := 0
		closedInLast30sCount := 0
		cutoff := time.Now().Add(-30 * time.Second)
		for _, conn := range fileState.RecentConnections {
			if conn == nil {
				continue
			}
			if conn.Closed.IsZero() {
				activeCount++
			} else if conn.Closed.After(cutoff) {
				closedInLast30sCount++
			}
		}

		effectiveUA := fileState.UpstreamUserAgent
		if effectiveUA == "" {
			effectiveUA = cfg.GetUpstreamUserAgent()
		}

		status := fileState.UpstreamStatus
		if status == "" || status == "Idle" || status == "Throttled" {
			status = "Downloading"
		}

		var commitProgress *CommitProgress
		if status == "Committing" && fileState.ChunkManager != nil {
			commitProgress = fileState.ChunkManager.GetCommitProgress()
		}

		targetTier := string(fileState.targetTierLocked())
		ramBufferBytes := int64(0)
		if fileState.LiveBuffer != nil {
			ramBufferBytes = fileState.LiveBuffer.GetCurBytes()
		}

		var (
			stagingTarget      string
			stagedRanges       [][]int64
			stagedChunks       int
			totalChunks        int
			tmpScratchBytes    int64
			tmpScratchMaxBytes int64
			diskWrittenBytes   int64
		)
		if fileState.ChunkManager != nil {
			stagingTarget = fileState.ChunkManager.TargetName()
			stagedRanges = fileState.ChunkManager.GetUploadedRanges()
			stagedChunks = fileState.ChunkManager.GetUploadedChunkCount()
			totalChunks = fileState.ChunkManager.TotalParts()
			tmpScratchBytes = fileState.ChunkManager.GetInFlightBytes()
			tmpScratchMaxBytes = fileState.ChunkManager.GetMaxInFlightBytes()
			if stagingTarget == "nas" {
				for _, r := range stagedRanges {
					if len(r) == 2 && r[1] > r[0] {
						diskWrittenBytes += r[1] - r[0]
					}
				}
			}
		} else {
			var flushedBytes int64
			if fileState.DiskRangeSet != nil {
				flushedBytes = fileState.DiskRangeSet.TotalBytes()
			}
			if targetTier == string(TierDisk) {
				diskWrittenBytes = flushedBytes
			} else if targetTier == string(TierTmp) {
				tmpScratchBytes = flushedBytes
				if cfg != nil {
					tmpScratchMaxBytes = cfg.GetTmpFileMaxBytes()
				}
			}
		}

		liveHoldRemainingSec := 0
		if !fileState.LiveHoldUntil.IsZero() {
			if rem := time.Until(fileState.LiveHoldUntil); rem > 0 {
				liveHoldRemainingSec = int((rem + time.Second - 1) / time.Second)
			}
		}

		gaps := fileState.Gaps.Snapshot(time.Now())

		seenActiveKeys[k] = true
		fileHint := fileState.MetaHint
		fileTitle, fileMediaType := resolveMetadataForDashboardWith(metaCache, cacheIdx, k, fileState.URL, &fileHint, &missingMetaURLs)
		reportedWorkers := len(workerInfos)
		if reportedWorkers == 0 {
			reportedWorkers = activeCount
		}
		entry := dashboardFile{
			Key:                  k,
			URL:                  redactUpstreamURL(fileState.URL),
			Title:                fileTitle,
			MediaType:            fileMediaType,
			TotalSize:            fileState.TotalSize,
			Ranges:               ranges,
			DownloadedBytes:      downloaded,
			ActiveWriter:         fileState.WriterActive,
			ActiveClients:        len(fileState.Clients),
			ActiveWorkers:        reportedWorkers,
			MaxWorkers:           cfg.GetMaxUpstreamWorkers(),
			StarvingQueue:        starveQueue,
			StarvingList:         starvingCopy,
			DownloadSpeed:        fileState.DownloadSpeed,
			AvgDownloadSpeed:     fileState.AvgDownloadSpeed,
			UpstreamStatus:       status,
			IsStalled:            fileState.ZeroSpeedSec >= 3,
			StalledSeconds:       fileState.ZeroSpeedSec,
			ClientPositions:      clientPositions,
			ConnectionsLast30s:   activeCount + closedInLast30sCount,
			ObservedCooldown:     fileState.ObservedCooldown,
			UpstreamUserAgent:    effectiveUA,
			IsPrehydrating:       fileState.IsPrehydrating,
			IsYielding:           fileState.IsYielding,
			QueuedPrehydrations:  len(fileState.NextURLs),
			NextURLs:             redactUpstreamURLs(fileState.NextURLs),
			CommitProgress:       commitProgress,
			TargetTier:           targetTier,
			StagingTarget:        stagingTarget,
			StagedRanges:         stagedRanges,
			StagedChunks:         stagedChunks,
			TotalChunks:          totalChunks,
			RAMBufferBytes:       ramBufferBytes,
			TmpScratchBytes:      tmpScratchBytes,
			TmpScratchMaxBytes:   tmpScratchMaxBytes,
			DiskWrittenBytes:     diskWrittenBytes,
			LiveHoldRemainingSec: liveHoldRemainingSec,
			Workers:              workerInfos,
			Gaps:                 gaps,
		}
		fileState.Lock.Unlock()
		if !isCompleted {
			entry.CanAddWorker, entry.AddWorkerBlockReason, _ = evaluateAddWorkerEligibility(fileState)
		}
		activeFiles = append(activeFiles, entry)
	}

	if demoter != nil {
		for _, tr := range demoter.SnapshotActiveTransfers() {
			if seenActiveKeys[tr.Key] {
				continue
			}
			stage := tr.Stage
			if stage == "" {
				stage = "uploading"
			}
			totalParts := tr.Total
			if totalParts <= 0 {
				totalParts = 1
			}
			stagedChunks := tr.Completed
			cardTotalChunks := totalParts
			if tr.TotalParts > 0 {
				stagedChunks = tr.UploadedParts
				cardTotalChunks = tr.TotalParts
			}
			var ranges [][]int64
			if tr.TotalSize > 0 {
				ranges = [][]int64{{0, tr.TotalSize}}
			}
			transferURL := tr.URL
			if transferURL == "" {
				transferURL = tr.Key
			}
			trTitle, trMediaType := resolveMetadataForDashboardWith(metaCache, cacheIdx, tr.Key, transferURL, nil, &missingMetaURLs)
			activeFiles = append(activeFiles, dashboardFile{
				Key:              tr.Key,
				URL:              redactUpstreamURL(transferURL),
				Title:            trTitle,
				MediaType:        trMediaType,
				TotalSize:        tr.TotalSize,
				Ranges:           ranges,
				DownloadedBytes:  tr.TotalSize,
				DownloadSpeed:    tr.Speed,
				AvgDownloadSpeed: tr.Speed,
				UpstreamStatus:   "Committing",
				TargetTier:       string(TierS3),
				StagingTarget:    "s3",
				StagedChunks:     stagedChunks,
				TotalChunks:      cardTotalChunks,
				DiskWrittenBytes: tr.TotalSize,
				TransferKind:     tr.Kind,
				CommitProgress: &CommitProgress{
					Stage:     stage,
					Completed: tr.Completed,
					Total:     totalParts,
				},
			})
		}
	}

	// Sort active files from most complete to least complete (descending)
	sort.Slice(activeFiles, func(i, j int) bool {
		compI := 0.0
		if activeFiles[i].TotalSize > 0 {
			compI = float64(activeFiles[i].DownloadedBytes) / float64(activeFiles[i].TotalSize)
		}
		compJ := 0.0
		if activeFiles[j].TotalSize > 0 {
			compJ = float64(activeFiles[j].DownloadedBytes) / float64(activeFiles[j].TotalSize)
		}
		if compI == compJ {
			return activeFiles[i].Key < activeFiles[j].Key
		}
		return compI > compJ
	})

	liveSessions := make([]ClientSession, 0, len(activeSessions))
	for _, sess := range activeSessions {
		if sess.PendingProbe || probeFileKeys[sess.Key] {
			continue
		}
		liveSessions = append(liveSessions, sess)
	}

	// Sort active sessions by start time (oldest first)
	sort.Slice(liveSessions, func(i, j int) bool {
		return liveSessions[i].StartTime < liveSessions[j].StartTime
	})

	var s3BufMgr *s3ReadBufferManager
	if s3b := extractS3Backend(storage); s3b != nil {
		s3BufMgr = s3b.readBuffers
	}

	dashSessions := make([]dashboardSession, 0, len(liveSessions))
	for _, sess := range liveSessions {
		sTitle, sMediaType := resolveMetadataForDashboardWith(metaCache, cacheIdx, sess.Key, sess.URL, nil, &missingMetaURLs)
		sess.URL = redactUpstreamURL(sess.URL)
		ds := dashboardSession{
			ClientSession: sess,
			Title:         sTitle,
			MediaType:     sMediaType,
		}
		if !seenActiveKeys[sess.Key] && ds.CacheSource == "" && cacheIdx != nil {
			if entry, ok := cacheIdx.Get(sess.Key); ok && entry != nil && !entry.PendingRecompose {
				switch entry.Tier {
				case IndexTierS3:
					ds.CacheSource = string(TierS3)
				case IndexTierDisk, IndexTierBoth:
					ds.CacheSource = string(TierDisk)
				}
			}
		}
		if ds.ReadSource == "" {
			if ds.InCache {
				if ds.CacheSource != "" {
					ds.ReadSource = ds.CacheSource
				} else {
					ds.ReadSource = string(TierDisk)
				}
			}
		}

		if sess.ReadSource == "ram" {
			if lb := liveBufByKey[sess.Key]; lb != nil {
				lbBack, lbAhead, lbTotal, lbCap := lb.WindowAround(sess.Offset)
				if lbTotal > 0 || lbCap > 0 {
					ds.BufferKind = "live_ram"
					ds.BufferLookbackBytes = lbBack
					ds.BufferAheadBytes = lbAhead
					ds.BufferBytes = lbTotal
					ds.BufferCapacityBytes = lbCap
				}
			}
		}

		if ds.BufferKind == "" && s3BufMgr != nil {
			if snapBuf, ok := s3BufMgr.SnapshotForSession(sess.Key, sess.RemoteAddr, sess.UserAgent, sess.Username, sess.Offset); ok && (snapBuf.BufferedBytes > 0 || snapBuf.Active) {
				ds.BufferKind = "s3_ram"
				ds.BufferLookbackBytes = snapBuf.LookbackBytes
				ds.BufferAheadBytes = snapBuf.AheadBytes
				ds.BufferBytes = snapBuf.BufferedBytes
				ds.BufferCapacityBytes = snapBuf.CapacityBytes
				ds.BufferLookbackCap = snapBuf.LookbackCapBytes
				ds.BufferAheadCap = snapBuf.AheadCapBytes
			}
		}

		if ds.BufferKind == "" {
			if lb := liveBufByKey[sess.Key]; lb != nil {
				lbBack, lbAhead, lbTotal, lbCap := lb.WindowAround(sess.Offset)
				if lbTotal > 0 {
					ds.BufferKind = "live_ram"
					ds.BufferLookbackBytes = lbBack
					ds.BufferAheadBytes = lbAhead
					ds.BufferBytes = lbTotal
					ds.BufferCapacityBytes = lbCap
				}
			}
		}

		dashSessions = append(dashSessions, ds)
	}

	var queuedList []dashboardQueuedPrehydration
	if pm != nil {
		for _, qt := range pm.SnapshotQueue() {
			qKey, qExt := getCacheKeyAndExt(qt.TargetURL)
			qtHint := qt.MetaHint
			qTitle, qMediaType := resolveMetadataForDashboardWith(metaCache, cacheIdx, qKey+qExt, qt.TargetURL, &qtHint, &missingMetaURLs)
			var notBeforeUnix int64
			if !qt.NotBefore.IsZero() {
				notBeforeUnix = qt.NotBefore.Unix()
			}
			queuedList = append(queuedList, dashboardQueuedPrehydration{
				Key:       qKey + qExt,
				URL:       redactUpstreamURL(qt.TargetURL),
				Title:     qTitle,
				MediaType: qMediaType,
				NextURLs:  redactUpstreamURLs(qt.NextURLs),
				NotBefore: notBeforeUnix,
				Attempts:  qt.ProbeAttempts,
			})
		}
	}

	if metaCache != nil && len(missingMetaURLs) > 0 {
		metaCache.EnqueueMissing(missingMetaURLs)
	}

	activeVODClients := 0
	for _, sess := range liveSessions {
		if sess.ActiveConns > 0 {
			activeVODClients++
		}
	}

	inFlightHeaderProbes := int(a.inFlightProbesCount())
	activeVODProbes += inFlightHeaderProbes
	activeVODUpstream += inFlightHeaderProbes

	probeActive := activeVODProbes > 0
	if !probeActive && reg != nil {
		probeActive = reg.IsProbeActive()
	}

	healthSnap := StorageHealthSnapshot{NASHealthy: true, S3Healthy: true}
	if hm != nil {
		healthSnap = hm.Snapshot()
	}

	var diskObjects, s3Objects, l1BackedObjects int
	var diskIdxBytes, s3UsedBytes, l1BackedBytes int64
	var totalDL, totalSV, servedDisk, servedS3 int64
	var lifecycleStats CacheLifecycleStats
	if cacheIdx != nil {
		diskObjects, diskIdxBytes, s3Objects, s3UsedBytes, _ = cacheIdx.StatsByTier()
		l1BackedObjects, l1BackedBytes = cacheIdx.BothStats()
		totalDL, totalSV, servedDisk, servedS3 = cacheIdx.TransferStats()
		lifecycleStats = cacheIdx.LifecycleStats()
	}
	totalDL += unsyncedDL
	totalSV += unsyncedSV
	servedDisk += unsyncedSVDisk
	servedS3 += unsyncedSVS3
	var cacheRatio float64
	if totalDL > 0 {
		cacheRatio = float64(totalSV) / float64(totalDL)
	}
	var hitRatioPct float64
	if totalSV > 0 && totalSV > totalDL {
		hitRatioPct = float64(totalSV-totalDL) / float64(totalSV) * 100.0
	}

	effBackend := cfg.EffectiveStorageBackend()
	topo := a.runtimeStorageTopology()
	tmpDir := cfg.GetTmpDir()
	cacheDir := cfg.GetCacheDir()
	if topo != nil {
		if topo.TmpDir != "" {
			tmpDir = topo.TmpDir
		}
		if topo.CacheDir != "" {
			cacheDir = topo.CacheDir
		}
	}
	cacheEnabled := effBackend == "disk" || effBackend == "hybrid"
	s3Enabled := effBackend == "s3" || effBackend == "hybrid"

	cacheUsedBytes := int64(0)
	if reg != nil {
		cacheUsedBytes = reg.GetTotalSize()
	}
	if cacheUsedBytes == 0 && diskIdxBytes > 0 {
		cacheUsedBytes = diskIdxBytes + inFlightDiskBytes
	} else {
		cacheUsedBytes += inFlightDiskUnaccountedBytes
	}
	s3Cfg := cfg.GetS3Config()

	hybridLifecyclePrestage := cacheEnabled && s3Enabled

	sameFS := false
	cacheFSType := ""
	tmpFSType := ""
	if topo != nil {
		sameFS = cacheEnabled && topo.SameFilesystem
		if topo.TmpFSType != "" && topo.TmpFSType != "none" {
			tmpFSType = topo.TmpFSType
		}
		if cacheEnabled && topo.CacheFSType != "" && topo.CacheFSType != "none" {
			cacheFSType = topo.CacheFSType
		}
	}
	cacheIsRemote := cacheEnabled && isRemoteFSType(cacheFSType)

	var tmpFreeBytes, diskFreeBytes uint64
	if reg != nil {
		tmpFreeBytes = reg.TmpDiskFreeBytes()
		diskFreeBytes = reg.DiskFreeBytes()
	} else if a == nil || a.isGlobalView {
		tmpFreeBytes = atomic.LoadUint64(&GlobalTmpDiskFreeBytes)
		diskFreeBytes = atomic.LoadUint64(&GlobalDiskFreeBytes)
	}

	storageInfo := dashboardStorageInfo{
		EffectiveBackend:        effBackend,
		TmpDir:                  tmpDir,
		TmpUsedBytes:            tmpUsedBytes,
		TmpObjects:              tmpObjects,
		TmpFileMaxBytes:         cfg.GetTmpFileMaxBytes(),
		TmpFreeBytes:            tmpFreeBytes,
		TmpMinFreeBytes:         EffectiveTmpMinDiskFreeBytes(cfg, topo),
		CacheEnabled:            cacheEnabled,
		CacheDir:                cacheDir,
		CacheUsedBytes:          cacheUsedBytes,
		CacheObjects:            diskObjects,
		CacheMaxBytes:           cfg.GetCacheMaxBytes(),
		CacheFreeBytes:          diskFreeBytes,
		CacheMinFreeBytes:       EffectiveCacheMinDiskFreeBytes(cfg, topo),
		CacheHealthy:            healthSnap.NASHealthy,
		S3Enabled:               s3Enabled,
		S3Bucket:                s3Cfg.Bucket,
		S3Endpoint:              s3Cfg.Endpoint,
		S3UsedBytes:             s3UsedBytes,
		S3Objects:               s3Objects,
		S3MaxBytes:              s3Cfg.MaxBytes,
		S3Healthy:               healthSnap.S3Healthy,
		CacheMaxIdleAgeSec:      int64(cfg.GetCacheMaxIdleAge().Seconds()),
		CacheBytesDownloaded:    totalDL,
		CacheBytesServed:        totalSV,
		CacheBytesServedDisk:    servedDisk,
		CacheBytesServedS3:      servedS3,
		CacheRatio:              cacheRatio,
		CacheHitRatioPct:        hitRatioPct,
		DemotedDiskToS3:         lifecycleStats.DemotedDiskToS3,
		DemotedDiskToS3Bytes:    lifecycleStats.DemotedDiskToS3Bytes,
		EvictedCapacity:         lifecycleStats.EvictedCapacity,
		EvictedCapacityBytes:    lifecycleStats.EvictedCapacityBytes,
		EvictedTTL:              lifecycleStats.EvictedTTL,
		EvictedTTLBytes:         lifecycleStats.EvictedTTLBytes,
		L1BackedObjects:         l1BackedObjects,
		L1BackedBytes:           l1BackedBytes,
		HybridLifecyclePrestage: hybridLifecyclePrestage,
		EvictionPolicy:          cfg.GetEvictionPolicy(),
		SameFilesystem:          sameFS,
		CacheIsRemote:           cacheIsRemote,
		CacheFSType:             cacheFSType,
		TmpFSType:               tmpFSType,
	}

	var totalCacheSize int64
	var maxObservedSpeed int64
	if reg != nil {
		totalCacheSize = reg.GetTotalSize()
		maxObservedSpeed = reg.GetMaxObservedSpeed()
	}

	snap := dashboardSnapshot{
		StorageBackend:          cfg.GetStorageBackend(),
		TotalCacheSize:          totalCacheSize,
		MaxCacheSize:            cfg.GetCacheMaxBytes(),
		MaxObservedSpeed:        maxObservedSpeed,
		DiskFreeBytes:           diskFreeBytes,
		MinDiskFreeBytes:        cfg.GetCacheMinDiskFreeBytes(),
		Storage:                 storageInfo,
		ActiveFiles:             activeFiles,
		ActiveSessions:          dashSessions,
		QueuedPrehydrationsList: queuedList,
		ActiveVODClients:        activeVODClients,
		ActiveVODUpstream:       activeVODUpstream,
		ActiveVODProbes:         activeVODProbes,
		ProbeActive:             probeActive,
		ProbeBuffers:            probeBuffers,
		NASHealthy:              healthSnap.NASHealthy,
		S3Healthy:               healthSnap.S3Healthy,
		NASCircuitOpen:          healthSnap.NASCircuitOpen,
		S3CircuitOpen:           healthSnap.S3CircuitOpen,
		NASLastError:            healthSnap.NASLastError,
		S3LastError:             healthSnap.S3LastError,
	}
	if pm != nil {
		if capReport := pm.GetLatestCapacity(); capReport != nil {
			snap.ProviderCapacity = capReport
		}
	}
	return snap
}

func (a *App) buildStatePayload() ([]byte, error) {
	snap := a.collectDashboardSnapshot()
	data := snap.toBaseMap()
	data["server_instance_id"] = ServerInstanceID
	data["max_observed_speed"] = snap.MaxObservedSpeed
	data["min_disk_free_bytes"] = snap.MinDiskFreeBytes
	return json.Marshal(data)
}

func buildStatePayload() ([]byte, error) {
	return globalAppView().buildStatePayload()
}
