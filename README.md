# Skimmarr — On-Demand VOD Caching Proxy

**Skimmarr** is a high-performance HTTP VOD caching proxy written in Go that turns slow, bursty, or connection-limited IPTV and HTTP video streams into instant-seeking, locally or S3-cached playback — complete with sequential next-episode prehydration and a real-time web dashboard.

## Why Skimmarr?

Streaming remote VOD libraries directly from IPTV or HTTP providers introduces latency, fragility, and unnecessary connection overhead. Skimmarr sits in front of your upstream sources to solve four everyday pain points:

- **Faster Emby & Jellyfin Startup:** Media servers routinely probe a stream with `ffprobe` before launching `ffmpeg` or direct playback, causing redundant upstream round-trips and sluggish start times. Skimmarr caches the probed header and container metadata in memory so the immediate playback handoff hits cache instead of re-fetching from origin, making startup and seeking noticeably faster.
- **Resilient Movies & Binge Sessions:** Provider hiccups, throttling, or mid-evening outages don't have to kill a movie halfway through or stall a series marathon. Skimmarr buffers the active file ahead of the playback position as quickly as the upstream allows and proactively prehydrates upcoming episodes in the background so playback continues smoothly even if the provider drops.
- **Surviving Corrupt or Unreadable Segments:** Upstream providers occasionally fail to serve a damaged byte range mid-file, causing normal players to stall indefinitely or abort playback. Skimmarr detects dead zones, leapfrogs past unreadable segments to keep buffering ahead, and gracefully zero-fills unrecoverable gaps so clients glide past bad blocks instead of choking.
- **Deduplicated Upstream Activity:** When multiple users watch a hot new release or popular episode at the same time — or replay it later — Skimmarr collapses concurrent viewers onto a single upstream connection and serves repeat plays directly from disk or S3, preserving tight provider slot limits and cutting upstream bandwidth.

---

## How Skimmarr Fits Into the Ecosystem

**Skimmarr** works standalone with any video player or `.strm` setup, or as the high-speed VOD caching layer alongside **[Dispatcharr](https://github.com/Dispatcharr/Dispatcharr)**, **[Fencerr](https://github.com/bruor/Fencerr)**, and **[Trimarr](https://github.com/bruor/Trimarr)**:

```mermaid
flowchart LR
    Players["Video Players & XC Apps"] -->|"Live / VOD / Catch-Up"| Dispatcharr
    Players -->|"Direct /stream or /u/ (Standalone)"| Skimmarr
    Emby["Emby Server"] -->|"Reads .strm & hits /play"| Fencerr["Fencerr (Optional)"]

    Fencerr -.->|"Dispatcharr mode: 302 to XC routes"| Dispatcharr
    Fencerr -.->|"Direct XC mode: /stream + next_url"| Skimmarr

    subgraph Dispatcharr["Dispatcharr (Optional)"]
        SkimmarrPlug["Skimmarr Plugin (Optional)"]
        FencerrPlug["Fencerr Plugin (Optional)"]
        TrimarrPlug["Trimarr Plugin (Optional)"]
    end

    Dispatcharr <-->|"In-line VOD cache, capacity API & titles"| Skimmarr["Skimmarr (This Repo)"]
    Skimmarr -->|"Only on Cache Miss"| Providers["Upstream IPTV / HTTP / CDN"]
    Dispatcharr -->|"Live TV / Catch-Up (Balanced by Trimarr)"| Providers

    style Skimmarr stroke:#2563eb,stroke-width:3px
    style SkimmarrPlug stroke:#2563eb,stroke-width:2px
    style Fencerr stroke-dasharray: 5 5
    style Dispatcharr stroke-dasharray: 5 5
    style FencerrPlug stroke-dasharray: 5 5
    style TrimarrPlug stroke-dasharray: 5 5
```

### Deployment Scenarios

| Scenario | Components Used | What You Gain |
| :--- | :--- | :--- |
| **Recommended Full Stack** | Players + Emby via [Fencerr](https://github.com/bruor/Fencerr) + Dispatcharr (**Skimmarr Plugin**, Fencerr Plugin, [Trimarr](https://github.com/bruor/Trimarr)) + **Skimmarr** | Single shared cache across Emby and native XC players, zero upstream provider connections on cache hits, live Dispatcharr capacity-aware prehydration, balanced cache-miss fetches, and human-readable VOD titles on the dashboard. |
| **Partial — Dispatcharr + Skimmarr Plugin (No Fencerr)** | XC Players (TiviMate, AerioTV, IPTV Deck, etc.) + Dispatcharr (**Skimmarr Plugin**) + **Skimmarr** | Transparent VOD caching, fast seeking, and next-episode prehydration for native XC apps without needing Emby or Fencerr. |
| **Partial — Direct XC + Fencerr (No Dispatcharr)** | Emby + [Fencerr](https://github.com/bruor/Fencerr) (`SKIMMARR_URL` set) + **Skimmarr** → Upstream XC | Emby VOD caching and sequential episode prehydration directly against an XC provider (`MAX_UPSTREAM_CONNECTIONS` enforces your provider slot limit). |
| **Standalone — Generic HTTP VOD Proxy** | VLC, MPV, Kodi, HTML5, or custom `.strm` → **Skimmarr** → Any HTTP/MP4/MKV source | Drop-in byte-range caching proxy via `/stream?url=...` or `/u/<base64>` with zero external dependencies. |

---

## How Caching & Tiered Storage Work

Unlike block-based proxies that force players to wait for multi-megabyte chunks to finish downloading, **Skimmarr** streams 128 KB slices immediately into RAM (`LiveBuffer`) for instant playback while persisting to your chosen storage tier:

```mermaid
flowchart LR
    Client["Media Player"] -->|"HTTP GET / Range"| Proxy["Skimmarr Proxy"]
    Proxy -->|"Probe <= 5MB (ffprobe)"| RAMOnly["RAM Probe Buffer (Never written to disk)"]
    Proxy -->|"Cache HIT"| Tiers
    Proxy -->|"Cache MISS"| Upstream["Upstream Server / Dispatcharr"]
    Upstream -->|"128KB Slices"| LiveRAM["RAM LiveBuffer (Sub-ms playback edge)"]
    LiveRAM -->|"Async Writeback"| Tmp["TMP_DIR Scratch (SSD/NVMe hole-punched)"]

    subgraph Tiers["Persistent Cache Tiers (STORAGE_BACKEND)"]
        Disk["L1 Disk / NAS (disk / hybrid)"]
        S3["L2 Object Storage (s3 / hybrid)"]
        Disk -.->|"Cold demotion / eager backup"| S3
    end

    Tmp -->|"Atomic commit / chunk upload"| Tiers

    style Proxy stroke:#2563eb,stroke-width:3px
    style RAMOnly stroke-dasharray: 5 5
    style S3 stroke-dasharray: 5 5
```

### Storage Backends at a Glance (`STORAGE_BACKEND`)

| Mode | Where Cache Lives | Best For |
| :--- | :--- | :--- |
| **`disk`** *(default)* | `CACHE_DIR` (local disk or NAS share), staged through `TMP_DIR` | Most home servers — persistent library cache on HDD, SSD, or NAS. |
| **`tmp`** | `TMP_DIR` only (bounded ephemeral ring buffer; auto-selected if `CACHE_DIR` is disabled) | Zero-persistence acceleration — fast seeking & shared active streams without long-term storage. |
| **`s3`** | S3-compatible bucket (`S3_BUCKET`) using `TMP_DIR` for chunk staging | Stateless or low-storage nodes offloading cached media to S3 / MinIO / R2 / OVH. |
| **`hybrid`** | Warm L1 in `CACHE_DIR` + cold L2 tier in `S3_BUCKET` | Fast LAN playback for recent movies/episodes with automatic cold offload to S3. |

---

## Key Highlights

- **Instant Playback & Seeking:** Streams live-edge playback straight from RAM (`LiveBuffer`) and fills byte ranges continuously without waiting for multi-megabyte blocks.
- **Shared Downloads & Pre-Buffering:** Multiple viewers watching the same movie/episode share a single upstream download, and `&next_url=` prehydrates upcoming episodes in the background when spare provider slots exist.
- **Probe Isolation:** Short `ffprobe` / player header checks stay strictly in memory (`MIN_READ_THRESHOLD_BYTES`), never polluting disk or S3.
- **NAS & S3 Outage Protection:** Bounded watchdogs isolate stalled NFS/SMB mounts or S3 outages, seamlessly keeping playback running via `TMP_DIR` or fallback tiers until storage recovers.
- **Real-Time SSE Web Dashboard:** Monitor active client sessions, live download/buffer range bars, storage tiers, and logs at `http://localhost:8080/`.
- **Optional Dispatcharr Plugin:** Intercepts Dispatcharr XC VOD traffic transparently with shared cache keys, stream-limit enforcement, and capacity telemetry ([`integrations/dispatcharr/`](integrations/dispatcharr/README.md)).

---

## Quick Start

### Docker Compose (Recommended)

A complete annotated template is in [`docker-compose.yml`](docker-compose.yml). Minimal starter:

```yaml
services:
  skimmarr:
    build:
      context: https://github.com/bruor/Skimmarr.git#main
    container_name: skimmarr
    restart: unless-stopped
    ports:
      - "8080:8080"
    volumes:
      - ./cache:/var/cache/skimmarr/files # Persistent L1 cache (disk / hybrid)
      - ./tmp:/var/cache/skimmarr/tmp     # Keep on native host SSD/NVMe (supports hole-punching)
    environment:
      - PORT=8080
      - STORAGE_BACKEND=disk
      - CACHE_DIR=/var/cache/skimmarr/files
      - TMP_DIR=/var/cache/skimmarr/tmp
      - CACHE_MAX_BYTES=50GB
      # - DISPATCHARR_URL=http://dispatcharr:9191 # Enables capacity-aware prehydration & VOD titles
      # - MAX_UPSTREAM_CONNECTIONS=1              # Set to match provider limit if NOT using DISPATCHARR_URL
      # - ALLOWED_HOSTS=dispatcharr:9191          # Recommended when proxying specific upstreams
```

> [!TIP]
> Always keep `TMP_DIR` mounted on a native host SSD/NVMe filesystem so scratch writes never bloat Docker's container layer. If `CACHE_DIR` points at an NFS or SMB/CIFS share, mount it on the host with `soft` timeout options (e.g. `soft,timeo=30`) so NAS reboots recover cleanly.

### Local Go Build

```bash
go mod tidy
go test -v ./...
go build -o skimmarr .
./skimmarr
```

### Proxy URL Formats

- **Query Parameter:** `http://localhost:8080/stream?url=https%3A%2F%2Fexample.com%2Fvideo.mp4`
- **Base64 Path (Clean URLs):** `http://localhost:8080/u/<base64_encoded_url>`

---

## Dispatcharr Companion Plugin

If you run Dispatcharr, install `Skimmarr-<version>.zip` from [GitHub Releases](https://github.com/bruor/Skimmarr/releases/latest) to transparently proxy XC VOD requests (`/movie/...`, `/series/...`) through Skimmarr while keeping native Dispatcharr stream-limit enforcement and sharing cache keys with Fencerr.

See [`integrations/dispatcharr/README.md`](integrations/dispatcharr/README.md) for installation, plugin settings, and reverse-proxy hardening (`ALLOWED_HOSTS`).

---

## Configuration Reference

### Essential Configuration

| Variable | Default | Description |
| :--- | :---: | :--- |
| `PORT` | `:8080` | HTTP listen address/port for the proxy and dashboard. |
| `STORAGE_BACKEND` | `disk` | Storage mode: `tmp`, `disk`, `s3`, or `hybrid` (`disk` with disabled `CACHE_DIR` uses `tmp`; `hybrid` with disabled `CACHE_DIR` uses `s3`). |
| `CACHE_DIR` | `./cache/files` | Persistent L1 cache directory (`disk` and `hybrid` modes). |
| `TMP_DIR` | `./cache/tmp` | Active scratch directory (mount on native SSD/NVMe supporting hole-punching). |
| `CACHE_MAX_BYTES` | `50GB` | Maximum L1 disk cache size (`50GB`, `1TB`, etc., or `0`/`none`/`off`/`disabled` for free-space-only bounds). |
| `DISPATCHARR_URL` | `""` | Dispatcharr base URL (e.g. `http://dispatcharr:9191`) for live provider-capacity checks and VOD title enrichment. |
| `MAX_UPSTREAM_CONNECTIONS` | `0` (`unlimited` / Dispatcharr-governed) | Optional global cap across active Skimmarr upstream connections. Set to `1` or `2` when running standalone without `DISPATCHARR_URL` on slot-limited providers. |
| `ALLOWED_HOSTS` | `""` | Optional comma-separated allowlist of upstream hostnames (e.g. `dispatcharr:9191,cdn.example.com`) to prevent open-proxy abuse. |

> [!NOTE]
> **Single-Connection & Constrained Providers:**
> - **With Dispatcharr (`DISPATCHARR_URL` set):** Skimmarr discovers account slot limits automatically and reserves `1` slot for human viewers (`PREHYDRATE_CAPACITY_RESERVATION=1`), keeping background prehydration paused on 1-slot accounts so Live TV and Catch-Up remain unobstructed.
> - **Without Dispatcharr (Standalone):** Set `MAX_UPSTREAM_CONNECTIONS=1` (or your provider's limit). Skimmarr disables extra parallel workers when full, cleanly closes active sockets before seeking, and preempts idle background prehydration whenever live playback arrives.

### Advanced & Tuning Configuration

<details>
<summary><strong>State Directories &amp; Logging</strong> — <em>Durable index location, log rotation, and scheduler trace debugging</em></summary>

> **When to tune these:** Set `STATE_DIR` separately if you recreate `TMP_DIR` across boots but want `cache_index.json` and telemetry preserved; enable `LOG_VERBOSE` only while diagnosing seek/scheduler behavior.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `STATE_DIR` | `<TMP_DIR>/state` | Directory for durable internal state (`cache_index.json`, `grace_telemetry.json`, rotating logs), kept independent of `CACHE_DIR`. |
| `LOG_MAX_BYTES` | `10MB` | Max size of persistent rotating log (`STATE_DIR/skimmarr.log` + `.1`). Set `0`/`off` to disable file logging. |
| `LOG_VERBOSE` | `false` | Enables verbose per-packet scheduler and trace logging. |

</details>

<details>
<summary><strong>Scratch Budget, RAM Writeback &amp; NAS Staging</strong> — <em>Controlling SSD scratch footprint, live RAM buffering, and SMB/CIFS write patterns</em></summary>

> **When to tune these:** Raise `WRITEBACK_BUFFER_SIZE` (recommended `16MB`–`256MB`) if your LAN players burst ahead aggressively or disk I/O lags behind fast downloads; set `NAS_SEQUENTIAL_STAGE=true` if writing to a network share where random-offset chunk copying hurts throughput.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `TMP_FILE_MAX_BYTES` | `512MB` | Per-file scratch budget in `TMP_DIR` before hole-punching catches up (floored to ≥ `2 × chunk size`; `1GB`–`2GB` recommended for heavy multi-stream/deadzone workloads). On shared volumes, also sizes L1's elastic cushion above the OS reserve. |
| `TMP_MIN_DISK_FREE_BYTES` | `2GB` | Free-space floor monitored on `TMP_DIR` (auto-clamped to 25% of mount size on small SSD/tmpfs mounts). On a shared volume with `CACHE_DIR`, `max(TMP_MIN_DISK_FREE_BYTES, CACHE_MIN_DISK_FREE_BYTES)` is the hard OS reserve. |
| `WRITEBACK_BUFFER_SIZE` | `64MB` | In-memory writeback ring buffer and `LiveBuffer` sliding window serving live-edge playback from RAM. |
| `NAS_SEQUENTIAL_STAGE` | `auto` | Cross-filesystem `TMP_DIR` → `CACHE_DIR` staging order (`auto` enforces sequential offset order on CIFS/SMB/FUSE mounts; `true`/`false` overrides). |

</details>

<details>
<summary><strong>Persistent L1 Cache Bounds, Eviction &amp; Revalidation</strong> — <em>Disk safety buffers, huge-file protection, and upstream freshness</em></summary>

> **When to tune these:** Lower `CACHE_MAX_ITEM_PCT` if giant 4K remuxes evict too many smaller episodes from your L1 cache; raise `CACHE_REVALIDATE_INTERVAL` if your provider doesn't replace files in place and you want fewer `ETag`/`Last-Modified` header checks.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `CACHE_MAX_ITEM_PCT` | `50` | Hard safety ceiling: max % of effective L1 capacity allowed for any single disk item (`0` disables; larger files stream via `tmp`/S3). |
| `EVICTION_POLICY` | `scored` | Cache eviction/demotion ordering policy (`scored` uses the Unified v2 retention scorer across L1 & S3; `lru` enables legacy strict-LRU ordering). |
| `CACHE_MIN_DISK_FREE_BYTES` | `2GB` | Physical free-space safety buffer reserved on `CACHE_DIR`. On a shared volume with `TMP_DIR`, `osReserve = max(TMP_MIN_DISK_FREE_BYTES, CACHE_MIN_DISK_FREE_BYTES)` and L1 proactively yields whenever free space drops below `osReserve + TMP_FILE_MAX_BYTES`; on separate volumes each limit guards its own mount independently. |
| `CACHE_MAX_IDLE_AGE` | `720h` | Maximum idle age (`30d`) before unplayed cached files are evicted. |
| `CACHE_EVICT_INTERVAL` | `6h` | Background interval between idle-age and stale-chunk cleanup sweeps. |
| `CACHE_REVALIDATE_INTERVAL` | `1h` | Age threshold before revalidating cached items against upstream `ETag`/`Last-Modified`. |

</details>

<details>
<summary><strong>S3 &amp; Hybrid Tiered Storage</strong> — <em>Bucket credentials, S3 read-ahead RAM buffers, concurrency, and L1 → S3 demotion</em></summary>

> **When to tune these:** Required for `s3` and `hybrid` modes. Tune `S3_READ_BUFFER_SIZE` / `S3_READ_BUFFER_MAX_BYTES` if many simultaneous S3 viewers push RAM usage up; adjust `S3_CHUNK_SIZE` / `S3_UPLOAD_CONCURRENCY` / `S3_RECOMPOSE_CONCURRENCY` for your S3 provider's throughput. In `hybrid` mode, L1 fills up to 100% of effective capacity using watermark-free lifecycle S3 pre-staging (`Tier="both"`) and score-based L1 admission.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `S3_ENDPOINT` | `""` | S3-compatible endpoint URL (for AWS, MinIO, R2, OVH, Backblaze, etc.). |
| `S3_BUCKET` | `""` | Target S3 bucket name. |
| `S3_REGION` | `us-east-1` | S3 region name. |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | `""` | Static S3 access credentials. |
| `S3_USE_PATH_STYLE` | `true` | Use path-style addressing (`endpoint/bucket/key`). |
| `S3_DISABLE_SSL` | `false` | Use HTTP when `S3_ENDPOINT` omits a scheme. |
| `S3_CHUNK_SIZE` | `64MB` | Multipart upload chunk size (`>= 5MB` in production). |
| `S3_MAX_BYTES` | `0` (disabled) | Max cached bytes in S3 (`500GB`, `2TB`, `3.5TB`, or `0`/`none`/`off` for idle-age only). |
| `S3_READ_BUFFER_SIZE` | `128MB` | Per-playback-head sliding RAM read buffer (lookback + ahead combined). |
| `S3_READ_AHEAD_SIZE` | `0` (auto) | Forward read-ahead slice (`0` = 25% of buffer clamped `[4MB, 32MB]`, i.e., `32MB` ahead + `96MB` lookback at `128MB`). |
| `S3_READ_BUFFER_MAX_BYTES` | `2GB` | Global RAM cap across all active/grace S3 read buffers (`0`/`none`/`off` disables). |
| `S3_UPLOAD_CONCURRENCY` | `4` | Parallel chunk `PutObject` uploads per stream (`1`–`16`). |
| `S3_RECOMPOSE_CONCURRENCY` | `6` | Parallel server-side `UploadPartCopy` workers during multipart recomposition (`1`–`16`). |
| `S3_REQUEST_TIMEOUT` | `120s` | Per-request S3 HTTP timeout. |
| `S3_RESPONSE_HEADER_TIMEOUT` | `60s` | Timeout waiting for S3 response headers. |
| `S3_RECOMPOSE_TIMEOUT` | `30m` | Overall timeout for server-side multipart recomposition. |

*Note:* `HYBRID_DEMOTE_THRESHOLD` and `HYBRID_EAGER_S3_BACKUP` are deprecated and ignored (startup logs a warning if set). Hybrid mode now automatically pre-stages lifecycle-ready L1 items to S3 while keeping local SSD copies warm, admits arrivals whenever L1 has free space or when `ScoreL1Admission` beats the displaced resident(s) by `L1AdmissionMargin` (default `5.0`), and reclaims pre-staged local copies instantaneously up to 100% of effective L1 capacity.

</details>

<details>
<summary><strong>Upstream Coordinator, Retries &amp; Seek Scheduling</strong> — <em>Fixing provider throttling, seek thrashing, and non-faststart MP4/MKV stalls</em></summary>

> **When to tune these:** Lower `MAX_UPSTREAM_WORKERS` to `1` if your upstream strictly forbids parallel range connections per file; enable `ENABLE_TAIL_PREFETCH=true` (when `MAX_UPSTREAM_WORKERS >= 2`) if you play many non-faststart MP4s with `moov` at the end; set `UPSTREAM_READ_TIMEOUT` (e.g. `30s`–`90s`) if a CDN hangs TCP sockets silently instead of closing them.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `MAX_UPSTREAM_WORKERS` | `2` | Max concurrent upstream range workers per file (constrained automatically by provider slot limits). |
| `ENABLE_TAIL_PREFETCH` | `false` | Speculatively prefetch trailing MP4 `moov` / MKV `Cues` headers when `MAX_UPSTREAM_WORKERS >= 2`. |
| `CLIENT_HYDRATION_WAIT` | `2s` | Wait time for an approaching worker to catch up to a seek offset before opening a new socket. |
| `SCHEDULER_MIN_TIME` | `2s` | Minimum run time before preempting a worker (`0`/`none` disables). Prevents rapid seek churn. |
| `UPSTREAM_STALL_TIMEOUT` | `10s` | Base upstream stall threshold (`1×` urgent at edge, `2×` proactive while buffered, `3×` background prehydration; legacy alias: `STARVATION_STALL_TIMEOUT`). |
| `STALL_TEARDOWN_COOLDOWN` | `2s` | Base cooldown between repeated stall-breakout socket teardowns when dead-zone probing finds no readable offset ahead. |
| `STALL_ABANDON_TIMEOUT` | `30m` | Overall zero-progress timeout (after clients disconnect and `LIVE_SESSION_GRACE` expires) before abandoning an unhealed file, purging `.part` & S3/NAS staged chunks, and passing the binge baton. Idle `Probed (Idle)` RAM buffers stay capped at `5m` in code. |
| `UPSTREAM_READ_TIMEOUT` | `0s` (`unlimited`) | Inactivity read timeout on upstream sockets (`0s` tolerates burst/pause IPTV throttling). |
| `MAX_UPSTREAM_RETRIES` | `0` (`unlimited`) | Consecutive retry limit per worker before termination (`0` retries with exponential backoff). |

</details>

<details>
<summary><strong>Upstream Probing &amp; Client Identity</strong> — <em>Bypassing CDN bot filters and filtering short media probes</em></summary>

> **When to tune these:** Increase `MIN_READ_THRESHOLD_BYTES` if aggressive scanners trigger unwanted disk writes; adjust `UPSTREAM_USER_AGENT_MODE` / `UPSTREAM_USER_AGENT` if an origin CDN rejects `VLC` or requires exact client user-agent passthrough.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `MIN_READ_THRESHOLD_BYTES` | `5MB` | Bytes a client must read before a RAM probe graduates into persistent disk/S3 caching. |
| `MAX_PROBE_BUFFERS` | `128` | Maximum in-memory probe buffers retained in LRU before evicting oldest probes. |
| `PROBE_FAILURE_COOLDOWN` | `5s` | Refreshable quiet-window cooldown dampening retry storms after confirmed probe failures (capped at `max(12×cooldown, 60s)`; `0s` disables). |
| `UPSTREAM_USER_AGENT_MODE` | `smart` | `smart` (rewrites `Lavf`/`FFmpeg`/`Unknown`), `force` (always use `UPSTREAM_USER_AGENT`), or `passthrough`. |
| `UPSTREAM_USER_AGENT` | `VLC/3.0.20 LibVLC/3.0.20` | Fallback / spoofed User-Agent string sent to upstream CDNs. |

</details>

<details>
<summary><strong>Episode Prehydration &amp; Session Grace</strong> — <em>Tuning background next-episode preloading and pause/resume hold behavior</em></summary>

> **When to tune these:** Set `PREHYDRATE_CAPACITY_RESERVATION=0` only if you intentionally want idle prehydration enabled on a 1-slot Dispatcharr account (knowing it will occupy the single slot until preempted); lower `LIVE_SESSION_GRACE` if bursty players hold slots idle for too long after stopping playback.

| Variable | Default | Description |
| :--- | :---: | :--- |
| `DISPATCHARR_POLL_INTERVAL` | `5s` | How frequently Skimmarr polls Dispatcharr's capacity endpoint. |
| `ENABLE_EPISODE_PREHYDRATION` | `true` | Master toggle for background next-episode prehydration via `&next_url=`. |
| `PREHYDRATE_CAPACITY_RESERVATION` | `1` (with `DISPATCHARR_URL`), `0` (standalone) | Free provider slots reserved for live viewers; background prehydration waits until `available >= reservation + 1`. |
| `PREHYDRATE_YIELD_BACKOFF` | `30s` | Stabilization cooldown after prehydration yields a slot to live traffic. |
| `EVICT_YIELDED_PARTS` | `false` | When `false`, preserves yielded partial prehydration files so they resume cleanly later. |
| `LIVE_SESSION_GRACE` | `2m` | Duration to hold live playback priority after sockets disconnect (`0s` disables). |

</details>

---

## Diagnostics & Architecture

- **Web Dashboard:** `http://localhost:8080/` — Live SSE telemetry for active streams, continuous byte-range progress bars, storage tier utilization, client sessions, and logs.
- **Diagnostics Endpoints:** `/debug/state` (JSON registry, active connections, scheduler state, and grace-gap telemetry), `/api/sessions`, and `/debug/pprof/` (Go runtime profiler).
- **Technical & Agent Architecture Reference:** See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for deep technical details on the byte-range coordinator, slot arbiter, writeback pacing, S3 sliding buffer design, and Dispatcharr plugin internals.
