package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestCacheReaderLiveBufferPartialReadSkipsUnflushedDiskHole(t *testing.T) {
	dir := t.TempDir()
	partPath := filepath.Join(dir, "video.mkv.part")
	f, err := os.Create(partPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(16384); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rs := NewRangeSet()
	rs.Add(0, 16384)
	lb := NewLiveBuffer(64 * 1024)
	defer lb.Clear()
	abChunk := bytes.Repeat([]byte{0xAB}, 4096)
	lb.PutSlice(0, abChunk, false)

	state := &FileCacheState{
		Key:              "video.mkv",
		PartPath:         partPath,
		TotalSize:        16384,
		DiskMaterialized: true,
		RangeSet:         rs,
		DiskRangeSet:     NewRangeSet(),
		LiveBuffer:       lb,
		Clients:          map[string]chan struct{}{"test-client": make(chan struct{}, 1)},
		ClientOffsets:    make(map[string]int64),
		NotifyChan:       make(chan struct{}, 1),
	}

	reader := &CacheReader{
		state:    state,
		clientID: "test-client",
		ctx:      context.Background(),
	}
	defer func() {
		reader.fileMu.Lock()
		if reader.file != nil {
			_ = reader.file.Close()
			reader.file = nil
		}
		reader.fileMu.Unlock()
	}()

	// 1. Trailing span [4096, 8192) is NOT yet tracked in DiskRangeSet -> must return only the 4096 RAM bytes.
	buf := make([]byte, 8192)
	res1 := reader.readAtAttempt(buf, 0)
	if res1.err != nil {
		t.Fatalf("unexpected error on partial RAM read: %v", res1.err)
	}
	if res1.n != 4096 {
		t.Fatalf("expected short read of 4096 bytes skipping unflushed disk hole, got %d", res1.n)
	}
	if !bytes.Equal(buf[:4096], abChunk) {
		t.Fatalf("RAM prefix corrupted")
	}

	// 2. Once [4096, 8192) is written to .part and recorded in DiskRangeSet, full 8192-byte read merges cleanly.
	cdChunk := bytes.Repeat([]byte{0xCD}, 4096)
	wf, err := os.OpenFile(partPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wf.WriteAt(cdChunk, 4096); err != nil {
		_ = wf.Close()
		t.Fatal(err)
	}
	if err := wf.Close(); err != nil {
		t.Fatal(err)
	}
	state.DiskRangeSet.Add(4096, 8192)

	res2 := reader.readAtAttempt(buf, 0)
	if res2.err != nil {
		t.Fatalf("unexpected error on merged RAM+disk read: %v", res2.err)
	}
	if res2.n != 8192 {
		t.Fatalf("expected 8192 bytes after DiskRangeSet flush, got %d", res2.n)
	}
	if !bytes.Equal(buf[:4096], abChunk) || !bytes.Equal(buf[4096:8192], cdChunk) {
		t.Fatalf("merged RAM+disk bytes corrupted")
	}
}
