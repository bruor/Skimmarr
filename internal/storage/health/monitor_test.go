package health

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMonitorDStateTimeoutRecoveryAndS3Callbacks(t *testing.T) {
	var hang atomic.Bool
	hang.Store(true)
	hangCh := make(chan struct{})
	var closeOnce sync.Once
	release := func() {
		hang.Store(false)
		closeOnce.Do(func() { close(hangCh) })
	}

	var calls atomic.Int32
	var outages atomic.Int32
	var recoveries atomic.Int32
	recoveredTier := make(chan string, 4)

	m := NewMonitor(Options{
		CacheDir:         t.TempDir(),
		NASMonitored:     true,
		S3Monitored:      true,
		NASProbeTimeout:  50 * time.Millisecond,
		NASProbeInterval: 40 * time.Millisecond,
		NASProbeFn: func(string) error {
			calls.Add(1)
			if hang.Load() {
				<-hangCh
			}
			return nil
		},
		S3OpenCooldown:  20 * time.Millisecond,
		S3ProbeTimeout:  50 * time.Millisecond,
		S3ProbeInterval: 40 * time.Millisecond,
		S3ProbeFn: func(context.Context) error {
			return nil
		},
		OnOutageTripped: func() { outages.Add(1) },
		OnRecovery: func(tier string) {
			recoveries.Add(1)
			recoveredTier <- tier
		},
		Logf: func(string, ...any) {},
	})
	defer func() {
		m.Stop()
		release()
	}()

	if err := m.ProbeNASOnce(context.Background()); err == nil {
		t.Fatalf("expected timeout error on hung NAS probe")
	}
	if m.IsNASHealthy() {
		t.Fatalf("expected NAS breaker open after timeout")
	}
	if err := m.ProbeNASOnce(context.Background()); err == nil {
		t.Fatalf("expected error on duplicate probe while hung")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected single in-flight probe goroutine, got %d", got)
	}

	m.Start()
	release()

	select {
	case tier := <-recoveredTier:
		if tier != "nas" {
			t.Fatalf("expected nas recovery, got %q", tier)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for NAS recovery callback")
	}
	if !m.IsNASHealthy() {
		t.Fatalf("expected NAS healthy after recovery")
	}

	m.RecordS3Failure(errors.New("503 unavailable"))
	if m.IsS3Healthy() {
		t.Fatalf("expected S3 breaker open after 503 failure")
	}
	if err := m.ProbeS3Once(context.Background()); err != nil {
		t.Fatalf("expected S3 recovery probe to succeed, got %v", err)
	}
	if !m.IsS3Healthy() || outages.Load() == 0 || recoveries.Load() < 2 {
		t.Fatalf("unexpected monitor state: s3Healthy=%v outages=%d recoveries=%d", m.IsS3Healthy(), outages.Load(), recoveries.Load())
	}
}
