package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestWritebackPipelineBackpressureFlushAndCancelNoDeadlock(t *testing.T) {
	t.Run("ContextCancelOnFullQueue", func(t *testing.T) {
		wp := &WritebackPipeline{
			queue:  make(chan writeReq, 1),
			stopCh: make(chan struct{}),
		}
		if err := wp.WriteChunkContext(context.Background(), 0, []byte("fill")); err != nil {
			t.Fatalf("fill write failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- wp.WriteChunkContext(ctx, 4, []byte("blocked"))
		}()

		time.Sleep(15 * time.Millisecond)
		cancel()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("WriteChunkContext hung on full queue after context cancel")
		}
	})

	t.Run("FlushAndCloseUnblocksFullQueue", func(t *testing.T) {
		wp := &WritebackPipeline{
			queue:  make(chan writeReq, 1),
			stopCh: make(chan struct{}),
		}
		if err := wp.WriteChunkContext(context.Background(), 0, []byte("fill")); err != nil {
			t.Fatalf("fill write failed: %v", err)
		}

		// Simulate a stalled disk consumer that stays blocked until after the writer returns os.ErrClosed.
		releaseConsumer := make(chan struct{})
		wp.wg.Add(1)
		go func() {
			defer wp.wg.Done()
			<-releaseConsumer
			for req := range wp.queue {
				if req.owner != nil {
					req.owner.release()
				}
			}
		}()

		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- wp.WriteChunkContext(context.Background(), 4, []byte("blocked"))
		}()
		time.Sleep(15 * time.Millisecond)

		flushDone := make(chan error, 1)
		go func() {
			flushDone <- wp.FlushAndClose()
		}()

		select {
		case err := <-writeErrCh:
			if !errors.Is(err, os.ErrClosed) {
				close(releaseConsumer)
				t.Fatalf("expected os.ErrClosed from blocked WriteChunkContext, got %v", err)
			}
		case <-time.After(1 * time.Second):
			close(releaseConsumer)
			t.Fatal("blocked WriteChunkContext deadlocked during FlushAndClose")
		}
		close(releaseConsumer)
		select {
		case err := <-flushDone:
			if err != nil {
				t.Fatalf("FlushAndClose returned unexpected error: %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("FlushAndClose deadlocked waiting for blocked WriteChunkContext")
		}
	})
}

func TestWritebackPipelineConcurrentWritersAndFlushRace(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "concurrent.part"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	state := &FileCacheState{
		Key:          "concurrent.mkv",
		RangeSet:     NewRangeSet(),
		DiskRangeSet: NewRangeSet(),
	}
	wp := NewWritebackPipeline(f, state, 256*1024)

	var wg sync.WaitGroup
	payload := make([]byte, 4096)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				off := int64((worker*64 + i) * len(payload))
				err := wp.WriteChunkContext(context.Background(), off, payload)
				if err != nil && !errors.Is(err, os.ErrClosed) {
					t.Errorf("unexpected error from WriteChunkContext: %v", err)
					return
				}
			}
		}(g)
	}

	time.Sleep(5 * time.Millisecond)
	if err := wp.FlushAndClose(); err != nil {
		t.Fatalf("FlushAndClose error: %v", err)
	}
	wg.Wait()
}
