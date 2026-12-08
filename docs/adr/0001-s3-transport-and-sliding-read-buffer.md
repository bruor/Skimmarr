# ADR 0001: S3 Transport Isolation, Sliding Per-Head Read Buffer, and NAS Staging FD Reuse

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

Live production diagnostics on an active `hybrid` deployment backed by OVH S3 (`s3.bhs.io.cloud.ovh.net`) revealed client video buffering despite uncongested local/upstream networks and zero IPTV origin errors:

1. **Shared HTTP/2 S3 transport causing TCP head-of-line blocking:** `NewS3StorageBackend` created a single `s3.Client` with `ForceAttemptHTTP2: true`. Go's `http.Transport` multiplexes HTTP/2 requests to the same host over a single TCP connection, so concurrent client `GetObject` streams and 8-way `HybridDemoter` 64 MB multipart uploads (`UploadPart`) contended on one TCP congestion/flow-control window.
2. **Synchronous 2 MB stop-and-wait reads (`io.ReadAll`):** All three S3 read paths (`s3ReadSeeker`, `s3ChunkReadSeeker`, and `CacheReader`'s in-flight S3 chunk reads) blocked inside `io.ReadAll` to buffer a full 2 MB window before returning bytes to the client, with zero background read-ahead and zero lookback.
3. **No transient retry before failing streams or opening the circuit breaker:** A single mid-body reset or read timeout on an S3 `GetObject` immediately failed the client stream and called `RecordS3Failure`.
4. **Rewind / multi-head player behavior:** Players such as ExoPlayer (`backBufferDurationMs=0` by default) and VLC (`1-2m` burst-and-pause or skip-back reconnects) reopen HTTP `Range` requests on skip-backs, while Emby (`Lavf`) and shared-WAN IPTVDeck users can hold multiple independent playback heads against the same `(fileKey, clientIP, normalizedUA, username)`.
5. **Cross-FS NAS staging FD churn:** `NASStagingTarget.ReadCommittedChunk` opened and closed `CACHE_DIR/<key>.staging` on every read call instead of reusing the open `stagingFile` FD.

## Decisions

### 1. Segregated HTTP/1.1 Keep-Alive S3 Pools (`storage_s3.go`)
Replace the single HTTP/2 `s3.Client` with three isolated `s3.Client` / `*http.Transport` instances, each enforcing HTTP/1.1 keep-alive (`ForceAttemptHTTP2: false` and explicit non-nil empty `TLSNextProto` map, `IdleConnTimeout: 60s`):
- **`readClient`** (`MaxIdleConns: 64`, `MaxIdleConnsPerHost: 32`, `ReadBufferSize: 512KB`, `ResponseHeaderTimeout: 15s`): exclusively serves `GetObject` reads (`s3SlidingBuffer`, `OpenRange`, `OpenChunkRange`). Active read loops enforce a per-read idle timeout (`15s` default) via `time.AfterFunc` reset on every received slice so idle pooled sockets stay reusable for 60s while hung active transfers abort promptly.
- **`writeClient`** (`MaxIdleConns: 32`, `MaxIdleConnsPerHost: 16`, `WriteBufferSize: 512KB`): exclusively serves bulk uploads (`UploadChunk`, `UploadFromFile` `PutObject`/`UploadPart`), unblocking parallel `HybridDemoter` uploads onto independent TCP connections without interfering with live `readClient` streams.
- **`controlClient`** (`MaxIdleConns: 32`, `MaxIdleConnsPerHost: 16`): serves `HeadObject`, `ListObjectsV2`, `Ping`, `DeleteObject(s)`, multipart lifecycle RPCs, and `UploadPartCopy` recomposition.

### 2. Per-Head 128 MB Sliding S3 Read Buffer & Streaming Prefetch (`s3_read_buffer.go`, `storage_s3.go`, `cache_reader.go`)
Unify all three S3 read paths (`s3ReadSeeker`, `s3ChunkReadSeeker`, and `CacheReader` in-flight S3 chunk reads) onto a single streaming sliding-window engine (`s3SlidingBuffer`):
- **Default geometry & env vars:** `S3_READ_BUFFER_SIZE=128MB`, `S3_READ_AHEAD_SIZE=0` (auto = 25% of buffer size, clamped `[4MB, 32MB]` when buffer >= 16 MB → **32 MB ahead + 96 MB lookback** at 128 MB), and `S3_READ_BUFFER_MAX_BYTES=2GB` (`0`/`off`/`none`/`disabled` disables).
- **Streaming + adaptive windows:** Fetches start at `2 MB` on open or after an out-of-window seek, ramp `4 MB -> 8 MB` sequentially, and stream 64 KB slices into the span with immediate channel notifications (eliminating the `io.ReadAll` barrier).
- **Transient retries:** Transient `GetObject` errors (timeouts, resets, unexpected EOF, 5xx) retry up to 2 times (`150ms`, `350ms`) from the exact unread byte offset before failing the reader or recording an S3 health failure (`404`/`NoSuchKey`, 4xx, and `context.Canceled` never retry).
- **Sliding & scrubbing eviction:** Spans are allocated lazily and anchored to `[playhead - lookbackBytes, playhead + aheadBytes)`. Normal playback and in-window skip-backs retain the ahead runway (avoiding duplicate S3 fetches); out-of-window jumps immediately drop distant spans, cancel stale prefetch, and reset the window size to `2 MB`.
- **Multi-head isolation & `LIVE_SESSION_GRACE`:**
  - Heads are bucketed by `(fileKey, clientIP, normalizedUA, username)` under `s3ReadBufferManager`.
  - Bounded/metadata probes (`HEAD` or `<= 256 KB`) bypass head registration and free immediately on `Close()`.
  - Active heads (`activeConns > 0`) are never hijacked. On reconnect, only idle heads (`activeConns == 0`) covering `startOffset` or within `[playhead - lookbackBytes, playhead + 16MB]` reattach—protecting multi-head Emby and shared-WAN IPTVDeck viewers on distant timestamps from colliding.
  - Overlapping skip-backs or same-timestamp multi-viewer opens shallow-share immutable completed spans via refcounting (`refCount`), avoiding duplicate S3 fetches and duplicate RAM.
  - Disconnecting pauses prefetch immediately. Only heads that served at least `MIN_READ_THRESHOLD_BYTES` (`5 MB`) enter `LIVE_SESSION_GRACE` (`2m` default, `120s` fallback when `0s`); sub-threshold forward scrub hops free immediately.
  - Under `S3_READ_BUFFER_MAX_BYTES`, idle grace heads evict oldest-idle first before trimming lookback from active heads.

### 3. `NASStagingTarget` File Descriptor Reuse (`nas_staging_target.go`)
Keep `stagingFile` open for concurrent `ReadCommittedChunk` reads via `io.NewSectionReader` (`pread64`) guarded by a `sync.WaitGroup` (`readWg`), draining active readers before closing/renaming in `Commit()` and `Cleanup()`.

## Invariants to Preserve

- **Never re-enable HTTP/2 (`ForceAttemptHTTP2: true` or nil `TLSNextProto`) on S3 data clients (`readClient` / `writeClient`).**
- **Never revert S3 reads to synchronous `io.ReadAll` blocking per window.**
- **Never collapse S3 read buffers to one global buffer per IP/file; preserve multi-head isolation for Emby and shared-WAN clients.**
- **Never evict retained ahead spans when a skip-back lands inside `[playhead - lookbackBytes, maxBuffered)`.**
- **Do not replace per-slice active idle deadlines with an idle-conn deadline wrapper on `readClient`'s pooled `net.Conn` (which breaks HTTP/1.1 keep-alive pooling).**
