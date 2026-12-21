# Skimmarr Dispatcharr Plugin

**[Skimmarr](../../README.md)** includes a native [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) companion plugin (`manifest_version: 2`) that transparently intercepts incoming Xtream Codes (XC) Video-on-Demand (VOD) playback requests from XC players (TiviMate, AerioTV, IPTV Deck, Smarters, or Emby via **[Fencerr](https://github.com/bruor/Fencerr)**) and routes them in-line through **[Skimmarr](https://github.com/bruor/Skimmarr)** using canonical Dispatcharr playback URLs (`X-Accel-Buffering: no`, native Redis session tracking, stream-limit enforcement, and `Terminate on Limit Exceeded` support).

When paired with **[Trimarr](https://github.com/bruor/Trimarr)**, any upstream provider connection Skimmarr opens on a cache miss is also automatically load-balanced across your active M3U account profiles.

By routing clients through Skimmarr via Dispatcharr's canonical `/proxy/vod/...` playback URL, the plugin provides:
* **Zero Upstream Overhead on Cache Hits:** If a movie or episode is already cached in Skimmarr, Dispatcharr's upstream fetcher and your IPTV provider stay **100% idle**.
* **100% Shared Cache with Direct `.strm` Clients:** Content cached via `/proxy/vod/...` produces the exact same MD5 cache key in Skimmarr whether a user connects through Dispatcharr or via Fencerr, eliminating duplicate downloads.
* **Natural Loop Prevention:** End-user XC requests enter via `/movie/...` and `/series/...` (intercepted by this plugin), while Skimmarr fetches `/proxy/vod/...` on cache misses (which passes straight to the upstream provider without looping back into Skimmarr).

---

## Architecture & Stream Flow

```mermaid
sequenceDiagram
    autonumber
    actor Player as XC Client (TiviMate / IPTV Deck / Emby via Fencerr)
    participant Dispatcharr as Dispatcharr (+ Skimmarr Plugin)
    participant Skimmarr as Skimmarr
    participant Provider as Upstream IPTV Provider

    Note over Player,Dispatcharr: Step 1: In-Line XC Interception (Proxy Mode)
    Player->>Dispatcharr: GET /movie/{user}/{pass}/{stream_id}.mp4
    Note over Dispatcharr: Skimmarr plugin intercepts stream_vod -> enforces limits & tracks Redis session
    Dispatcharr->>Skimmarr: GET /stream?url=http%3A%2F%2Fdispatcharr%3A9191%2Fproxy%2Fvod%2Fmovie%2F{uuid}&user=...

    Note over Dispatcharr,Skimmarr: Step 2: Skimmarr Resolution
    Note over Skimmarr: Calculates MD5(http://dispatcharr:9191/proxy/vod/movie/{uuid})

    alt Cache Hit (L1 Disk or L2 S3)
        Skimmarr-->>Dispatcharr: 200 OK / 206 Partial Content
        Dispatcharr-->>Player: Stream bytes (X-Accel-Buffering: no)
        Note over Dispatcharr,Provider: Zero provider connections consumed!
    else Cache Miss
        Skimmarr->>Dispatcharr: GET /proxy/vod/movie/{uuid}
        Note over Dispatcharr: Path is /proxy/vod/ -> NOT intercepted -> streams from provider
        Dispatcharr->>Provider: Request stream
        Provider-->>Dispatcharr: Stream chunks
        Dispatcharr-->>Skimmarr: Stream chunks
        Skimmarr-->>Dispatcharr: Stream bytes while caching
        Dispatcharr-->>Player: Stream bytes (X-Accel-Buffering: no)
    end
```

---

## Installation

1. Download the latest `Skimmarr-<version>.zip` from [GitHub Releases](https://github.com/bruor/Skimmarr/releases/latest).
2. In the Dispatcharr Web UI, navigate to **Settings → Plugins → Import Plugin**.
3. Upload `Skimmarr-<version>.zip`.
4. Toggle **Skimmarr** to **Enabled**.

> [!NOTE]
> Installs, enables, updates, disables, and removals propagate across Dispatcharr workers automatically without restarting Dispatcharr (within Dispatcharr's 10s revision poll, or immediately on the first request after disable/removal). Dispatcharr's UI shows a generic "A restart of Dispatcharr may be required" message for all plugins; Skimmarr does not require a restart.
>
> If upgrading from an older pre-rename plugin installation, record your settings, disable and delete the previous plugin entry in the Dispatcharr Web UI before enabling **Skimmarr**, and ensure your Skimmarr container points `DISPATCHARR_URL` at Dispatcharr so Skimmarr polls `/plugins/skimmarr/provider-capacity`.

---

## Configuration Settings

Skimmarr automatically renders these settings in the Dispatcharr Web UI under **Plugins → Skimmarr**:

| Setting | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| **Enable Skimmarr Interceptor** (`enabled`) | `boolean` | `true` | Master switch to enable or disable XC VOD proxying through Skimmarr. Disabling immediately restores standard Dispatcharr playback without container restarts. |
| **Skimmarr Base URL** (`skimmarr_base_url`) | `string` | `http://skimmarr:8080` | Internal container/LAN address Dispatcharr uses to reach Skimmarr. |
| **Dispatcharr Base URL** (`dispatcharr_stream_url`) | `string` | `http://dispatcharr:9191` | Canonical Dispatcharr base URL placed inside `?url=` for Skimmarr `/proxy/vod/...` cache-miss fetches. Matching this with Fencerr ensures identical MD5 cache keys across all clients. |
| **Next Episode Prehydration Count** (`prehydrate_count`) | `number` | `1` | Number of upcoming sequential episodes attached via `&next_url=` for completion-gated prehydration. |
| **Plugin Log Level** (`log_level`) | `select` | `standard` | Controls plugin verbosity in Dispatcharr logs (`minimal`, `standard`, or `verbose`) without altering Dispatcharr's global `LOG_LEVEL`. |

---

## Security & Skimmarr Hardening

Because all XC client traffic proxies in-line through Dispatcharr over the container/LAN network, **Skimmarr does not need `/stream` or any other endpoint exposed to the WAN** when used exclusively with this plugin.

### 1. Restrict Upstream Hosts in Skimmarr (`ALLOWED_HOSTS`)
Skimmarr fetches media from the URL supplied in `?url=`. Restrict `ALLOWED_HOSTS` in your Skimmarr environment so only your Dispatcharr host can be proxied:
```bash
ALLOWED_HOSTS="dispatcharr:9191,dp.yourdomain.ca"
```
Requests targeting unapproved hosts are rejected with `403 Forbidden Host`.

### 2. Keep Skimmarr Endpoints LAN / VPN Only
At your reverse proxy (Traefik, Nginx, Caddy, etc.), keep Skimmarr's routes restricted to your internal network or VPN:
* `/stream` and `/u/*` (Media proxy endpoints)
* `/` and `/dashboard/*` (Web Dashboard & SSE telemetry)
* `/api/*` (Hydration controls & session API)
* `/debug/*` (Go diagnostics, grace telemetry & pprof)

---

## Administrative Actions

Available in the **Skimmarr** plugin card inside Dispatcharr:
* **Query Provider Capacity (`provider_capacity`):** Reports live Dispatcharr M3U provider connection counts and capacity limits.
* **Check Hook Status (`status_check`):** Verifies active hooks, database enablement, and current settings.
* **Ping Skimmarr (`ping_skimmarr`):** Tests HTTP connectivity from Dispatcharr to `Skimmarr Base URL`.

---

## Running Automated Tests

```bash
python3 -m unittest discover -s tests -v
```

---

## License

MIT
