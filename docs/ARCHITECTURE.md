# Skimmarr VOD Proxy — System Architecture & Operating Requirements

This document defines the core operating requirements, architectural design invariants, and implementation internals for the **Skimmarr** VOD caching proxy (`module skimmarr`) and its companion Dispatcharr plugin (`integrations/dispatcharr/`). All maintainers and coding agents must read, respect, and keep this document updated alongside code changes.

> **Internal Engineering Records:** Also consult [`docs/adr/`](adr/README.md) (especially [ADR-0001](adr/0001-s3-transport-and-sliding-read-buffer.md)) and [`S3_STORAGE_BACKEND_PLAN.md`](../S3_STORAGE_BACKEND_PLAN.md) before modifying S3 transport isolation, sliding read buffers, chunk staging, access indexing, or tiered storage behavior.

---

## 1. Project Overview & Routes

- **Goal:** High-throughput HTTP VOD caching proxy that downloads, deduplicates, and caches IPTV/HTTP video streams on demand across RAM, fast temporary scratch (`TMP_DIR`), persistent local/NAS disk (`CACHE_DIR`), and S3-compatible object storage while sharing active upstream downloads across concurrent players.
- **Core Proxy Routes (`server.go`):**
  - Query string route: `/stream?url=<encoded_url>` (supports optional `&user=<username>` and `&next_url=<encoded_url>` sequential episode prehydration hints).
  - Base64 route: `/u/<base64_encoded_url>` (supports standard and URL-safe Base64).
- **Diagnostics & Control Endpoints:**
  - `/` (SSE Web Dashboard), `/dashboard/sse` (live state + log stream), `/api/version`, `/api/sessions`, `/api/hydration/cancel`, `/api/hydration/add-worker`.
  - `/debug/state` (JSON registry, active files, connections, scheduler snapshot, and persistent `grace_telemetry`), `POST /debug/grace-telemetry/reset`, and `/debug/pprof/*`.
- **Trusted Reverse-Proxy IP Resolution (`getClientAddr`):** Resolves client IP from `X-Forwarded-For` / `X-Real-IP` only when the peer IP is loopback, private, or link-local.

---

## 2. Core Operating Requirements & Design Decisions

### A. Blockless Continuous Byte-Range Engine & Registry (`rangeset.go`, `cache_registry.go`)
- **Continuous Sparse Ranges:** Tracks downloaded intervals with exact continuous byte spans (`RangeSet` for in-memory/active visibility and `DiskRangeSet` for persisted bytes) rather than fixed multi-megabyte blocks, enabling sub-20ms TTFB via 128 KB streaming network slices and arbitrary byte-accurate seeking in sparse `.part` files paired with `<key>.json` metadata.
- **Central Registry (`CacheRegistry`):** Indexes completed assets and active `FileCacheState` entries, manages client session accounting, enforces O(1) pre-eviction in LRU order before hydration allocates disk quota (`CACHE_MAX_BYTES` / `CACHE_MIN_DISK_FREE_BYTES`), and performs automatic garbage collection of incomplete `.part` + `.json` files if aborted downloads have 0 remaining clients.

### B. Unified Multi-Worker Upstream Coordinator (`coordinator.go`)
- **Configurable Worker Pool:** `MAX_UPSTREAM_WORKERS` (default `2`) governs concurrent upstream range sockets per file via a single unified `Worker` struct with atomic state tracking (`connecting`, `downloading`, `retrying`, `stalled` evaluated against `STARVATION_STALL_TIMEOUT`, default `35s`, plus `STALL_TEARDOWN_COOLDOWN`, default `5s`).
- **Gap Coordination, Leapfrogging & Clamping:** `FindNextUnclaimedGap` assigns disjoint uncached intervals; workers arriving at already-cached spans automatically leapfrog to the next gap, trailing workers dynamically clamp (`targetEndOffset`) at downstream workers' claimed offsets, and remaining earlier gaps are backfilled until the asset is 100% complete.
- **Jump Suppression & Debounced Fair Starvation Scheduling:** When an active worker is already streaming toward a starved offset within `CLIENT_HYDRATION_WAIT` (default `2s`), spawning new sockets is suppressed. `SCHEDULER_MIN_TIME` (default `2s`) debounces preemption and acts as a startup grace period on reconnects so competing seeks do not thrash upstream connections.
- **Starvation Stall Breakout & Dead-Zone Probing:** If all workers covering a starved offset stall without progress for `>= STARVATION_STALL_TIMEOUT`, the coordinator preempts stalled worker(s) first, reaps sockets cleanly, and reconnects at the starving offset. If a worker hits an unreadable CDN dead zone, `probeNextReadableOffset` probes exponentially ahead (`+256 KB` up to `+16 MB`) to locate readable bytes.
- **Single-Worker & Constrained-Slot Safety (`MAX_UPSTREAM_WORKERS=1` / `slot_arbiter.go`):** Never spawns speculative tail prefetching or secondary `P2` boost workers when `MAX_UPSTREAM_WORKERS=1` or global slot headroom is exhausted; waits boundedly (`WaitForWorkerDone` via per-worker `done` channel) for preempted upstream sockets to close before seeking.
- **Opt-In Speculative Tail Prefetching (`ENABLE_TAIL_PREFETCH`):** Default `false`. When enabled and `MAX_UPSTREAM_WORKERS >= 2`, container header sniffing (`sniff.go`) inspects the initial 128 KB slice for non-faststart MP4 `moov` atoms or MKV `Cues` and spawns a regular worker at that offset (no special helper worker type; trailing workers clamp and exit cleanly).
- **Range-Ignoring Origin Protection (`HTTP 200 OK`):** If an upstream ignores `Range` and replies `200 OK` from byte `0` while another worker is active, secondary workers abort cleanly without retrying or corrupting offsets; a sole worker resumes by skipping leading prefix bytes to align byte-for-byte.
- **Socket Timeouts & Tempered Retries:** `UPSTREAM_READ_TIMEOUT` (`0s` unlimited by default for burst/pause IPTV providers) detects hung TCP sockets when configured; `MAX_UPSTREAM_RETRIES` (`0` unlimited by default) drives exponential backoff (`2s` to `30s`) while exiting immediately on permanent CDN errors (`403`, `404`, `410`).

### C. Interruptible Reads & Unified Accounting (`cache_reader.go`)
- **Context-Aware `ReadAt`:** `CacheReader.ReadAt()` selects on data notifications and `ctx.Done()`, immediately unregistering from starvation tracking on client disconnect.
- **Single Post-Read Accounting (`recordRead()`):** Every successful read exit updates connection byte counters and probe-vs-live thresholds uniformly across RAM (`LiveBuffer`), local disk, and S3-staged reads.

### D. Asynchronous Writeback, `LiveBuffer` & Linux Page Cache Pacing (`writeback_pipeline.go`, `fadvise_linux.go`)
- **Decoupled Writeback Queue:** Upstream chunks stream into a bounded producer-consumer `WritebackPipeline` sized from `WRITEBACK_BUFFER_SIZE` (default `64MB`), preventing slow disks or NAS shares from stalling upstream TCP reads.
- **Zero-Copy RAM `LiveBuffer` Fast-Path:** Recent chunks live in an in-memory sliding `LiveBuffer` window so players reading near the live hydration edge read directly from RAM with sub-millisecond TTFB.
- **Linux Continuous Writeback Pacing (`fadvise_linux.go`):** On Linux, paces disk writes in 8 MB windows via `unix.SyncFileRange(SYNC_FILE_RANGE_WRITE)` followed by `SYNC_FILE_RANGE_WAIT_BEFORE|WRITE|WAIT_AFTER` and `unix.Fadvise(..., POSIX_FADV_DONTNEED)` to evict clean page-cache pages immediately and avoid host RAM bloat / cgroup OOM kills (no-op stubs on non-Linux hosts).
- **Non-Blocking Finalization (`finalizeAndCommitCache`):** Once `RangeSet.IsComplete(TotalSize)` becomes true, `runCoordinator` hands final commit (`.part` atomic rename / S3 recomposition) to a background goroutine (`Committing` state) and tears down the coordinator immediately without stalling active transfers (`fsync` barriers are avoided on local renames).

### E. Tiered Storage Backends, Staging & Outage Resilience (`storage*.go`, `scratch_chunk_manager.go`, `nas_staging_target.go`, `hybrid_demoter.go`, `storage_health.go`)
- **Storage Modes (`STORAGE_BACKEND`):**
  - `tmp`: Ephemeral hole-punched ring buffer in `TMP_DIR` (also selected automatically when `STORAGE_BACKEND=disk` with `CACHE_DIR` empty/`none`/`off`/`disabled`).
  - `disk`: Persistent local/NAS cache in `CACHE_DIR` backed by `TMP_DIR` scratch.
  - `s3`: Direct S3-compatible object storage backed by `TMP_DIR` hole-punched chunk staging (also selected automatically when `STORAGE_BACKEND=hybrid` with `CACHE_DIR` disabled).
  - `hybrid`: Warm L1 `CACHE_DIR` + L2 S3 tiering.
- **Segregated S3 HTTP/1.1 Transports & Per-Head Sliding Read Buffer (`storage_s3.go`, `s3_read_buffer.go`, ADR-0001):**
  - Enforces three isolated HTTP/1.1 keep-alive clients (`readClient`, `writeClient`, `controlClient`, `ForceAttemptHTTP2: false`, empty `TLSNextProto`) so concurrent S3 playback never suffers HTTP/2 TCP head-of-line blocking against multipart `HybridDemoter` uploads.
  - Unifies `s3ReadSeeker`, `s3ChunkReadSeeker`, and `CacheReader` in-flight S3 chunk reads on a lazy per-head sliding buffer (`S3_READ_BUFFER_SIZE` default `128MB`, `S3_READ_AHEAD_SIZE=0` auto 25% clamped `[4MB, 32MB]` → `32MB` ahead + `96MB` lookback, global guardrail `S3_READ_BUFFER_MAX_BYTES=2GB`), adaptive `2MB -> 4MB -> 8MB` streaming windows (zero `io.ReadAll` stalls), 2 transient retries, multi-head `(key, IP, UA, username)` isolation, and `MIN_READ_THRESHOLD_BYTES`-gated `LIVE_SESSION_GRACE` retention.
- **`ScratchChunkManager` & `ChunkTarget` Staging:**
  - `S3ChunkTarget`: Uploads completed chunks (`S3_CHUNK_SIZE`, default `64MB`, concurrency `S3_UPLOAD_CONCURRENCY`) to S3, finalizes via server-side multipart `UploadPartCopy` (`S3_RECOMPOSE_CONCURRENCY`), and reclaims `TMP_DIR` space via Linux `fallocate(FALLOC_FL_PUNCH_HOLE)` (`TMP_FILE_MAX_BYTES` / `TMP_MIN_DISK_FREE_BYTES`).
  - `NASChunkTarget` (`NASStagingTarget`): Activated automatically when `TMP_DIR` and `CACHE_DIR` live on separate filesystems (`fs_detect*.go`), staging chunks progressively to `CACHE_DIR/<key>.staging` (`NAS_SEQUENTIAL_STAGE`) while reusing the open `stagingFile` FD via ref-counted `io.NewSectionReader` (`pread64`) reads so commit is an atomic same-FS rename without `EXDEV` delays.
  - Targetless Ring-Buffer Fallback & Health Circuit Breakers (`storage_health.go`): A `3s` bounded watchdog isolates kernel `D`-state hangs on stalled NFS/SMB mounts while tracking S3 availability. When a tier trips, incoming streams automatically route around the failed tier (S3 in `hybrid` mode or a bounded `TMP_DIR` hole-punched ring buffer), auto-pause background prehydration, preserve forward playback without re-fetching punched segments, and recover automatically when storage returns.
- **Hybrid Tiered Demotion (`HybridDemoter`):** Demotes cold L1 entries to L2 S3 above `HYBRID_DEMOTE_THRESHOLD` (defaults to `max(50, 100 - CACHE_MAX_ITEM_PCT)`, or `100` if `CACHE_MAX_ITEM_PCT` is `0`/`100`) and supports `HYBRID_EAGER_S3_BACKUP=true` (`Tier: "both"`), bounded optionally by `S3_MAX_BYTES`.
- **Revalidation, Adaptive CDN Probing & Metadata Recovery (`revalidator.go`, `http_client.go`):**
  - Periodically revalidates cached items (`CACHE_REVALIDATE_INTERVAL`, default `1h`) via `ETag` / `Last-Modified` (`If-None-Match` / `If-Modified-Since`).
  - Strips conflicting client headers (e.g. `Accept-Encoding: gzip`), learns per-host optimal probing (`Range: bytes=0-0` vs `GET` header-inspect-and-close), and caches permanent (`PROBE_FAILURE_COOLDOWN=10m`) vs transient (`PROBE_TRANSIENT_COOLDOWN=30s`) probe failures.
  - If a cached media file's companion `.json` metadata file is missing, regenerates it dynamically from file size and disk `ModTime` without evicting or re-downloading the video.

### F. Probe Gating, Episode Prehydration, Slot Arbiter & Live Session Grace (`prehydration.go`, `slot_arbiter.go`, `grace_telemetry.go`)
- **Probe Bypass (`MIN_READ_THRESHOLD_BYTES`, default `5MB`):** Header scans (`ffprobe`) stay strictly in `LiveBuffer` RAM (`MAX_PROBE_BUFFERS=128`) without creating `.part` scratch files or triggering disk/S3 writes.
- **Unified Tail-Probe Policy & Container `TailMetaOffset`:** Captures trailing MP4 `moov` / MKV `Cues` offsets (in the final 20% of the file) into `FileCacheState.TailMetaOffset` and persists `tail_meta_offset` in metadata (falling back to `min(10MB, TotalSize/10)` for files `> 15MB`), keeping `PendingProbe` and tail probes isolated from `LIVE_SESSION_GRACE` holds and `/api/sessions` until graduation.
- **Immediate Completed-Session Teardown (`isSessionCompleted`):** Closing the last socket at EOF or within `min(2MB, TotalSize/50)` of `TailMetaOffset` (or fallback tail zone) removes the `ClientSession` immediately rather than holding `LIVE_SESSION_GRACE`.
- **Unified Live Promotion:** Crossing `MIN_READ_THRESHOLD_BYTES` calls `PromoteToLivePlayback()`, clearing `IsPrehydrating`/`IsYielding`, shifting status to `Downloading` (or `Pending Recompose`), and materializing scratch storage.
- **Live Session Grace (`LIVE_SESSION_GRACE`, default `5m`, `0s` disables):** Retains live priority briefly after sockets drop to `0` (preventing pause/burst thrashing). Capacity pressure executes a **2-tier yield**: Tier-1 yields background `P4` prehydration first (`PREHYDRATE_YIELD_BACKOFF=30s`, `EVICT_YIELDED_PARTS=false` keeps partial files for resume); Tier-2 yields 0-socket grace-held files oldest-idle first. Tight headroom caps grace holds to `3s`. Distinct non-empty usernames on the same IP/UA/key never merge.
- **Persistent Grace-Gap Telemetry (`grace_telemetry.go`):** Records disconnect-to-reconnect gap buckets and `p50`/`p90`/`p95`/`p99`/`max` stats across client sessions, S3 sliding buffers, and Cache-MISS `P3` holds, flushed atomically every 60s when dirty to `STATE_DIR/grace_telemetry.json` and exposed solely via `/debug/state` (reset via `POST /debug/grace-telemetry/reset`).
- **Unified Priority Upstream Slot Arbiter (`slot_arbiter.go`):**
  - Enforces strict admission priority: **`P1` (`SlotPriorityLivePrimary`: live VOD & MISS probes) > `P2` (`SlotPriorityBoost`: parallel seek/boost workers, tail-prefetch, expired HIT revalidation) > `P3` (`SlotPriorityLiveGrace`) > `P4` (`SlotPriorityPrehydration`)**.
  - Combines `MAX_UPSTREAM_CONNECTIONS` (standalone limit) and Dispatcharr `/plugins/skimmarr/provider-capacity` polling (`DISPATCHARR_POLL_INTERVAL=5s`).
  - `GetEffectivePrehydrateCapacityReservation` defaults unset `PREHYDRATE_CAPACITY_RESERVATION` to `1` when `DISPATCHARR_URL` is configured (protecting Live TV / Catch-Up on 1-slot accounts) and `0` in standalone mode, while honoring explicit `0` (with a deduplicated warning if `MaxSlots <= Reservation`).
  - Synchronously yields `P4`/`P3`/`P2` (waiting for `Worker.done`) before incoming `P1` requests (`PrepareForLiveUpstreamRequest`), gates `P2` boost/revalidation on spare slots (`CanAcquireUpstreamSlot`), and reactively preempts lower-priority leases on `503`/`429` or constrained `403` backpressure while keeping blind standalone `403`/`404`/`410` fast-fail semantics intact.
- **Proxy-Only Dispatcharr Plugin (`integrations/dispatcharr/plugin.py` v1.2.0+):**
  - Intercepts `/movie/` and `/series/` XC routes solely via in-line Dispatcharr Proxy mode (`X-Accel-Buffering: no`, native Redis session tracking, stream-limit termination, `X-Forwarded-For` from `get_client_ip(request)`). Preserves omitted `User-Agent` headers as `""` so `python-requests` never injects a synthetic UA that splits Emby `Lavf` + Direct Play sessions. (Redirect mode was removed in `v1.2.0`.)
  - Capacity telemetry validates `live:channel:*:metadata` (`state` not stopped/stopping/error and active `m3u_profile`) and `timeshift:pool:*` (`busy == "1"`), reporting true Redis `profile_connections` counts without inflated orphaned keys.

### G. Client Signature Emulation, Dashboard & Logging (`http_client.go`, `dashboard.go`, `vod_metadata.go`, `web/index.html`)
- **Client Signature Propagation:** `UPSTREAM_USER_AGENT_MODE` (`smart` rewrites bot/Lavf/FFmpeg UAs to `UPSTREAM_USER_AGENT`, `force` always overrides, `passthrough` forwards non-empty UAs) plus redirect header/cookie propagation.
- **3-Second Rolling Speed Window:** Smooths bursty reads while dropping `DownloadSpeed` cleanly to `0 B/s` at `ZeroSpeedSec >= 3` (triggering the dashboard stall halo).
- **Async Dispatcharr Title Enrichment (`vod_metadata.go`):** Batches `/proxy/vod/{movie|episode}/{uuid}` lookups via `/plugins/skimmarr/vod-metadata` (with 5m miss cache and 10m 404/unavailable backoff for standalone deployments).
- **Unified SSE Dashboard (`/dashboard/sse`):** Streams `event: state` (250ms active / 3s idle cadence), `event: log`, and `event: log_history` (up to 500 recent lines).
- **Capped Persistent Logs (`LOG_MAX_BYTES`, default `10MB`):** Rotates `STATE_DIR/skimmarr.log` + `.1` across restarts.
