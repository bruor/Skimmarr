package health

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

// ErrCircuitOpen indicates the requested persistent storage tier circuit breaker is open.
var ErrCircuitOpen = errors.New("storage tier circuit breaker open")

// Snapshot describes current circuit-breaker status for dashboard and diagnostics.
type Snapshot struct {
	NASMonitored   bool   `json:"nas_monitored"`
	NASHealthy     bool   `json:"nas_healthy"`
	NASCircuitOpen bool   `json:"nas_circuit_open"`
	NASLastError   string `json:"nas_last_error,omitempty"`
	S3Monitored    bool   `json:"s3_monitored"`
	S3Healthy      bool   `json:"s3_healthy"`
	S3CircuitOpen  bool   `json:"s3_circuit_open"`
	S3LastError    string `json:"s3_last_error,omitempty"`
}

// Options configures a Monitor instance with explicit callbacks and zero global state.
type Options struct {
	CacheDir         string
	NASMonitored     bool
	S3Monitored      bool
	NASProbeTimeout  time.Duration
	NASProbeInterval time.Duration
	NASProbeFn       func(dir string) error
	DiskFreeFn       func(dir string) (uint64, error)
	S3OpenCooldown   time.Duration
	S3ProbeTimeout   time.Duration
	S3ProbeInterval  time.Duration
	S3ProbeFn        func(ctx context.Context) error
	IgnoreS3Err      func(err error) bool
	OnRecovery       func(tier string)
	OnOutageTripped  func()
	Logf             func(format string, args ...any)
}

// Monitor runs bounded non-blocking health probes for NAS/disk and S3 tiers.
type Monitor struct {
	cacheDir     string
	nasMonitored bool
	s3Monitored  bool
	diskFreeFn   func(dir string) (uint64, error)
	ignoreS3Err  func(err error) bool
	onRecovery   func(tier string)
	onOutage     func()
	logf         func(format string, args ...any)

	mu               sync.RWMutex
	nasOpen          bool
	nasLastErr       string
	nasOpenedAt      time.Time
	nasProbeInFlight bool
	nasProbeTimeout  time.Duration
	nasProbeInterval time.Duration
	nasProbeFn       func(dir string) error

	s3Open          bool
	s3LastErr       string
	s3OpenedAt      time.Time
	s3OpenCooldown  time.Duration
	s3ProbeTimeout  time.Duration
	s3ProbeInterval time.Duration
	s3ProbeInFlight bool
	s3ProbeFn       func(ctx context.Context) error

	ctx      context.Context
	cancel   context.CancelFunc
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewMonitor constructs a Monitor with sensible defaults for timeouts and probe intervals.
func NewMonitor(opts Options) *Monitor {
	if opts.NASProbeTimeout <= 0 {
		opts.NASProbeTimeout = 3 * time.Second
	}
	if opts.NASProbeInterval <= 0 {
		opts.NASProbeInterval = 10 * time.Second
	}
	if opts.S3OpenCooldown <= 0 {
		opts.S3OpenCooldown = 30 * time.Second
	}
	if opts.S3ProbeTimeout <= 0 {
		opts.S3ProbeTimeout = 5 * time.Second
	}
	if opts.S3ProbeInterval <= 0 {
		opts.S3ProbeInterval = 10 * time.Second
	}
	logf := opts.Logf
	if logf == nil {
		logf = log.Printf
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Monitor{
		cacheDir:         opts.CacheDir,
		nasMonitored:     opts.NASMonitored,
		s3Monitored:      opts.S3Monitored,
		diskFreeFn:       opts.DiskFreeFn,
		ignoreS3Err:      opts.IgnoreS3Err,
		onRecovery:       opts.OnRecovery,
		onOutage:         opts.OnOutageTripped,
		logf:             logf,
		nasProbeTimeout:  opts.NASProbeTimeout,
		nasProbeInterval: opts.NASProbeInterval,
		nasProbeFn:       opts.NASProbeFn,
		s3OpenCooldown:   opts.S3OpenCooldown,
		s3ProbeTimeout:   opts.S3ProbeTimeout,
		s3ProbeInterval:  opts.S3ProbeInterval,
		s3ProbeFn:        opts.S3ProbeFn,
		ctx:              ctx,
		cancel:           cancel,
	}
}

// SetNASProbeConfig updates NAS probe timing and function safely under lock.
func (m *Monitor) SetNASProbeConfig(timeout, interval time.Duration, fn func(string) error) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if timeout > 0 {
		m.nasProbeTimeout = timeout
	}
	if interval > 0 {
		m.nasProbeInterval = interval
	}
	if fn != nil {
		m.nasProbeFn = fn
	}
	m.mu.Unlock()
}

// SetS3ProbeConfig updates S3 probe timing and function safely under lock.
func (m *Monitor) SetS3ProbeConfig(cooldown, timeout, interval time.Duration, fn func(context.Context) error) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if cooldown > 0 {
		m.s3OpenCooldown = cooldown
	}
	if timeout > 0 {
		m.s3ProbeTimeout = timeout
	}
	if interval > 0 {
		m.s3ProbeInterval = interval
	}
	if fn != nil {
		m.s3ProbeFn = fn
	}
	m.mu.Unlock()
}

// SetNASOpen explicitly opens or closes the NAS circuit breaker.
func (m *Monitor) SetNASOpen(open bool, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.nasOpen = open
	if open {
		m.nasLastErr = reason
		if m.nasOpenedAt.IsZero() {
			m.nasOpenedAt = time.Now()
		}
	} else {
		m.nasLastErr = ""
		m.nasOpenedAt = time.Time{}
	}
	m.mu.Unlock()
}

// SetS3Open explicitly opens or closes the S3 circuit breaker.
func (m *Monitor) SetS3Open(open bool, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.s3Open = open
	if open {
		m.s3LastErr = reason
		if m.s3OpenedAt.IsZero() {
			m.s3OpenedAt = time.Now()
		}
	} else {
		m.s3LastErr = ""
		m.s3OpenedAt = time.Time{}
	}
	m.mu.Unlock()
}

// Start begins periodic background NAS and S3 recovery probing.
func (m *Monitor) Start() {
	if m == nil || (!m.nasMonitored && !m.s3Monitored) {
		return
	}
	m.wg.Add(1)
	go m.watchdogLoop()
}

// Stop terminates the background watchdog loop cleanly without blocking on stalled OS probes.
func (m *Monitor) Stop() {
	if m == nil {
		return
	}
	m.stopOnce.Do(func() {
		m.cancel()
	})
	m.wg.Wait()
}

func (m *Monitor) watchdogLoop() {
	defer m.wg.Done()

	m.mu.RLock()
	interval := m.nasProbeInterval
	if m.s3ProbeInterval > 0 && (interval <= 0 || m.s3ProbeInterval < interval) {
		interval = m.s3ProbeInterval
	}
	m.mu.RUnlock()
	if interval <= 0 {
		interval = 10 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			if m.nasMonitored {
				_ = m.ProbeNASOnce(m.ctx)
			}
			if m.s3Monitored {
				m.mu.RLock()
				s3Open := m.s3Open
				openedAt := m.s3OpenedAt
				cooldown := m.s3OpenCooldown
				m.mu.RUnlock()
				if s3Open && (cooldown <= 0 || time.Since(openedAt) >= cooldown) {
					_ = m.ProbeS3Once(m.ctx)
				}
			}
		}
	}
}

// IsNASHealthy reports whether the NAS circuit breaker is currently closed.
func (m *Monitor) IsNASHealthy() bool {
	if m == nil {
		return true
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return !m.nasOpen
}

// IsS3Healthy reports whether the S3 circuit breaker is currently closed.
func (m *Monitor) IsS3Healthy() bool {
	if m == nil {
		return true
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return !m.s3Open
}

// Snapshot returns an atomic copy of current NAS and S3 health states.
func (m *Monitor) Snapshot() Snapshot {
	if m == nil {
		return Snapshot{NASHealthy: true, S3Healthy: true}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return Snapshot{
		NASMonitored:   m.nasMonitored,
		NASHealthy:     !m.nasOpen,
		NASCircuitOpen: m.nasOpen,
		NASLastError:   m.nasLastErr,
		S3Monitored:    m.s3Monitored,
		S3Healthy:      !m.s3Open,
		S3CircuitOpen:  m.s3Open,
		S3LastError:    m.s3LastErr,
	}
}

func (m *Monitor) shouldIgnoreErr(err error, checkS3 bool) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrCircuitOpen) || os.IsNotExist(err) {
		return true
	}
	if checkS3 && m.ignoreS3Err != nil && m.ignoreS3Err(err) {
		return true
	}
	return false
}

// RecordNASFailure opens the NAS circuit breaker on unexpected I/O failures.
func (m *Monitor) RecordNASFailure(err error) {
	if m == nil || !m.nasMonitored || m.shouldIgnoreErr(err, false) {
		return
	}
	m.mu.Lock()
	newlyOpened := !m.nasOpen
	m.nasOpen = true
	m.nasLastErr = err.Error()
	m.nasOpenedAt = time.Now()
	m.mu.Unlock()

	if newlyOpened {
		m.logf("[StorageHealth] NAS/disk circuit breaker OPENED (%s): %v", m.cacheDir, err)
	}
	m.triggerOutage()
}

// RecordNASSuccess closes the NAS circuit breaker if previously open.
func (m *Monitor) RecordNASSuccess() {
	if m == nil || !m.nasMonitored {
		return
	}
	m.mu.Lock()
	wasOpen := m.nasOpen
	if wasOpen {
		m.nasOpen = false
		m.nasLastErr = ""
		m.nasOpenedAt = time.Time{}
	}
	m.mu.Unlock()

	if wasOpen {
		m.logf("[StorageHealth] NAS/disk circuit breaker CLOSED (recovered: %s)", m.cacheDir)
		m.triggerRecovery("nas")
	}
}

// RecordS3Failure opens the S3 circuit breaker on unexpected S3 errors.
func (m *Monitor) RecordS3Failure(err error) {
	if m == nil || !m.s3Monitored || m.shouldIgnoreErr(err, true) {
		return
	}
	m.mu.Lock()
	newlyOpened := !m.s3Open
	m.s3Open = true
	m.s3LastErr = err.Error()
	m.s3OpenedAt = time.Now()
	m.mu.Unlock()

	if newlyOpened {
		m.logf("[StorageHealth] S3 circuit breaker OPENED: %v", err)
	}
	m.triggerOutage()
}

// RecordS3Success closes the S3 circuit breaker if previously open.
func (m *Monitor) RecordS3Success() {
	if m == nil || !m.s3Monitored {
		return
	}
	m.mu.Lock()
	wasOpen := m.s3Open
	if wasOpen {
		m.s3Open = false
		m.s3LastErr = ""
		m.s3OpenedAt = time.Time{}
	}
	m.mu.Unlock()

	if wasOpen {
		m.logf("[StorageHealth] S3 circuit breaker CLOSED (recovered)")
		m.triggerRecovery("s3")
	}
}

// ProbeNASOnce runs a bounded-timeout probe against CACHE_DIR in an isolated goroutine.
func (m *Monitor) ProbeNASOnce(ctx context.Context) error {
	return m.probeNAS(ctx, false)
}

// ProbeNASBootstrap runs a bounded-timeout startup probe against CACHE_DIR,
// creating the directory if it does not yet exist on a healthy mount.
func (m *Monitor) ProbeNASBootstrap(ctx context.Context) error {
	return m.probeNAS(ctx, true)
}

func (m *Monitor) probeNAS(ctx context.Context, ensureDir bool) error {
	if m == nil || !m.nasMonitored || m.cacheDir == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if m.nasProbeInFlight {
		newlyOpened := !m.nasOpen
		m.nasOpen = true
		m.nasLastErr = "nas health probe still blocked (possible D-state hang)"
		if m.nasOpenedAt.IsZero() {
			m.nasOpenedAt = time.Now()
		}
		m.mu.Unlock()
		if newlyOpened {
			m.logf("[StorageHealth] NAS probe still stuck in flight; keeping circuit breaker OPEN (%s)", m.cacheDir)
		}
		m.triggerOutage()
		return errors.New("nas health probe still blocked (possible D-state hang)")
	}
	m.nasProbeInFlight = true
	dir := m.cacheDir
	timeout := m.nasProbeTimeout
	probeFn := m.nasProbeFn
	diskFreeFn := m.diskFreeFn
	m.mu.Unlock()

	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	if probeFn == nil {
		probeFn = func(d string) error {
			if ensureDir {
				if _, err := os.Stat(d); os.IsNotExist(err) {
					if mkErr := os.MkdirAll(d, 0755); mkErr != nil {
						return mkErr
					}
				}
			}
			if _, err := os.Stat(d); err != nil {
				return err
			}
			if diskFreeFn != nil {
				_, err := diskFreeFn(d)
				return err
			}
			return nil
		}
	}

	resultCh := make(chan error, 1)
	go func() {
		err := probeFn(dir)
		var recovered, tripped, newlyOpened bool
		m.mu.Lock()
		m.nasProbeInFlight = false
		if err == nil {
			wasOpen := m.nasOpen
			m.nasOpen = false
			m.nasLastErr = ""
			m.nasOpenedAt = time.Time{}
			recovered = wasOpen
		} else {
			newlyOpened = !m.nasOpen
			m.nasOpen = true
			m.nasLastErr = err.Error()
			m.nasOpenedAt = time.Now()
			tripped = true
		}
		m.mu.Unlock()

		if m.ctx.Err() == nil {
			if recovered {
				m.logf("[StorageHealth] NAS/disk watchdog probe recovered (%s)", dir)
				m.triggerRecovery("nas")
			} else if tripped {
				if newlyOpened {
					m.logf("[StorageHealth] NAS/disk watchdog probe failed (%s): %v", dir, err)
				}
				m.triggerOutage()
			}
		}
		resultCh <- err
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case err := <-resultCh:
		return err
	case <-timer.C:
		err := fmt.Errorf("nas health probe timed out after %s (possible D-state hang)", timeout)
		m.mu.Lock()
		newlyOpened := !m.nasOpen
		m.nasOpen = true
		m.nasLastErr = err.Error()
		m.nasOpenedAt = time.Now()
		m.mu.Unlock()
		if newlyOpened {
			m.logf("[StorageHealth] %v (%s)", err, dir)
		}
		m.triggerOutage()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ProbeS3Once checks S3 connectivity with a bounded timeout and closes/keeps open the S3 breaker.
func (m *Monitor) ProbeS3Once(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if !m.s3Monitored || m.s3ProbeFn == nil || m.s3ProbeInFlight {
		m.mu.Unlock()
		return nil
	}
	m.s3ProbeInFlight = true
	probeFn := m.s3ProbeFn
	timeout := m.s3ProbeTimeout
	m.mu.Unlock()

	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err := probeFn(probeCtx)

	var recovered, tripped, newlyOpened bool
	m.mu.Lock()
	m.s3ProbeInFlight = false
	if err == nil {
		wasOpen := m.s3Open
		m.s3Open = false
		m.s3LastErr = ""
		m.s3OpenedAt = time.Time{}
		recovered = wasOpen
	} else {
		newlyOpened = !m.s3Open
		m.s3Open = true
		m.s3LastErr = err.Error()
		m.s3OpenedAt = time.Now()
		tripped = true
	}
	m.mu.Unlock()

	if recovered {
		m.logf("[StorageHealth] S3 watchdog probe recovered")
		m.triggerRecovery("s3")
	} else if tripped {
		if newlyOpened {
			m.logf("[StorageHealth] S3 watchdog probe failed: %v", err)
		}
		m.triggerOutage()
	}
	return err
}

func (m *Monitor) triggerRecovery(tier string) {
	if m.onRecovery != nil {
		m.onRecovery(tier)
	}
}

func (m *Monitor) triggerOutage() {
	if m.onOutage != nil {
		m.onOutage()
	}
}
