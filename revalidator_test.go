package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestEvictCachedFileRemovesSynchronously(t *testing.T) {
	oldStorage := GlobalStorage
	oldRegistry := GlobalRegistry
	oldConfig := GlobalConfig
	t.Cleanup(func() {
		GlobalStorage = oldStorage
		GlobalRegistry = oldRegistry
		GlobalConfig = oldConfig
	})

	dir := t.TempDir()
	GlobalStorage = nil
	GlobalRegistry = &CacheRegistry{
		Files:       make(map[string]*FileCacheState),
		Connections: make(map[string]*ClientConnection),
	}
	GlobalConfig = nil

	mediaPath := filepath.Join(dir, "sample.mkv")
	metaPath := mediaPath + ".json"
	if err := os.WriteFile(mediaPath, []byte("video"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, []byte(`{"url":"http://example/v.mkv"}`), 0644); err != nil {
		t.Fatal(err)
	}

	evictCachedFile(mediaPath, metaPath)

	if _, err := os.Stat(mediaPath); !os.IsNotExist(err) {
		t.Fatalf("expected media file removed synchronously before return, stat err=%v", err)
	}
	if _, err := os.Stat(metaPath); !os.IsNotExist(err) {
		t.Fatalf("expected meta file removed synchronously before return, stat err=%v", err)
	}

	// Re-creating the file immediately must persist without an async delete racing it.
	if err := os.WriteFile(mediaPath, []byte("new-video"), 0644); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(mediaPath)
	if err != nil || string(got) != "new-video" {
		t.Fatalf("re-created file corrupted/missing: got=%q err=%v", string(got), err)
	}
}
