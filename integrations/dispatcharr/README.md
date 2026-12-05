# Skimmarr Dispatcharr Plugin

**Skimmarr** includes a high-performance [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) plugin that transparently intercepts incoming Xtream Codes (XC) Video-on-Demand (VOD) playback requests from XC clients (such as AerioTV, IPTV Deck, Tivimate, and Emby/Fencerr) and proxies them in-line through [Skimmarr](https://github.com/bruor/Skimmarr) using canonical Dispatcharr playback URLs (`X-Accel-Buffering: no`, native Redis session tracking, stream-limit enforcement, and `Terminate on Limit Exceeded` support).

By routing clients through Skimmarr with Dispatcharr's canonical `/proxy/vod/...` playback URL, the plugin provides:
* **Zero Upstream Overhead on Cache Hits**: If a movie or episode is already in the cache, Dispatcharr's upstream fetcher and your IPTV provider are **100% idle**.
* **100% Shared Cache with Direct `.strm` Clients**: Content cached via `/proxy/vod/...` produces the exact same MD5 cache key in Skimmarr regardless of how a client connected, eliminating redundant downloads.
* **Natural Loop Prevention**: End-user XC requests enter via `/movie/...` and `/series/...` (which the Skimmarr plugin intercepts), while Skimmarr queries `/proxy/vod/...` on cache misses (which passes through to the provider without proxying back into Skimmarr).

---

## Architecture & Stream Flow

```mermaid
sequenceDiagram
    autonumber
    actor Player as XC Client (Roku / IPTV Deck / Emby via Fencerr)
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

1. Download the latest `Skimmarr-<version>.zip` from the [Releases](https://github.com/bruor/Skimmarr/releases/latest) page.
2. In the Dispatcharr Web UI, navigate to **Plugins** -> **Import Plugin**.
3. Upload `Skimmarr-<version>.zip`.
4. Toggle **Skimmarr** to **Enabled**.

> [!NOTE]
> If upgrading from an older pre-rename plugin installation, record your settings, disable and delete the previous plugin entry in the Dispatcharr Web UI before enabling `Skimmarr`, and ensure your proxy points `DISPATCHARR_URL` at Skimmarr (`1.0.0`+) using `/plugins/skimmarr/provider-capacity`.

---

## Configuration Settings

Skimmarr automatically renders a configuration interface in the Dispatcharr web UI under **Plugins -> Skimmarr**:

| Setting | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| **Enable Skimmarr Interceptor** | `boolean` | `true` | Master switch to enable or disable XC VOD proxying through Skimmarr. Disabling immediately restores standard Dispatcharr playback without container restarts. |
| **Skimmarr Base URL** | `string` | `http://skimmarr:8080` | The internal container/LAN address Dispatcharr uses to connect to Skimmarr (e.g., `http://skimmarr:8080`). |
| **Dispatcharr Base URL** | `string` | `http://dispatcharr:9191` | The canonical Dispatcharr base URL passed inside the target `?url=` parameter that Skimmarr uses to fetch media via `/proxy/vod/...` on cache misses. Setting this explicitly to match direct `.strm` URLs ensures identical MD5 cache keys regardless of how a client connected. |
| **Next Episode Prehydration Count** | `number` | `1` | Number of upcoming sequential episodes to pass via `&next_url=` to Skimmarr for completion-gated prehydration. |
| **Plugin Log Level** | `select` | `standard` | Controls Skimmarr log verbosity in Dispatcharr's Python/container logs (`minimal`: errors, rejections & lifecycle; `standard`: adds interceptions, prehydration & actions; `verbose`: adds passthrough reasons, Redis tracking & capacity polls at `INFO` without changing Dispatcharr's global `LOG_LEVEL`). |

---

## 🔒 Security & Skimmarr Hardening

Because all XC client traffic proxies in-line through Dispatcharr over the container/LAN network, **Skimmarr does not need `/stream` or any other endpoint exposed to the WAN** when used exclusively with this plugin.

### 1. Restrict Upstream Hosts in Skimmarr (`ALLOWED_HOSTS`)
Skimmarr fetches media from the target URL provided in the `?url=` query parameter. To prevent your instance from acting as an open proxy or SSRF vector, configure `ALLOWED_HOSTS` in your Skimmarr environment to **only** allow your Dispatcharr instance:
```bash
ALLOWED_HOSTS="dispatcharr:9191,dp.yourdomain.ca"
```
Any request attempting to stream from an unapproved upstream host will immediately be rejected with `403 Forbidden Host`.

### 2. Keep Skimmarr Endpoints LAN / VPN Only
At your reverse proxy (Traefik, Nginx, Caddy, etc.), keep Skimmarr's endpoints restricted to your internal network or VPN (no WAN `/stream` exposure required in Proxy mode):

* **Restrict to LAN / VPN / Docker internal network**:
  * `/stream` (and `/u/*` if base64 routes are used)
  * `/` (Web Dashboard)
  * `/dashboard/*` (Live SSE metrics)
  * `/api/*` (Download hydration controls & sessions)
  * `/debug/*` (Go runtime diagnostics, grace-gap telemetry, and pprof profiling)

---

## Administrative Actions

From the Skimmarr plugin card in the Dispatcharr UI, diagnostic actions are available:
* **Query Provider Capacity**: Reports live Dispatcharr M3U provider connection capacity metrics.
* **Check Hook Status**: Verifies that runtime method wrapping is active, checks database enablement, and displays current configuration.
* **Ping Skimmarr**: Sends an HTTP probe from Dispatcharr to the configured `Skimmarr Base URL` to verify network connectivity.

---

## Running Automated Tests

The plugin includes a standalone unit test suite that verifies hook injection, URL formatting, cache key compatibility with Skimmarr, loop avoidance, and fallback error handling:

```bash
python3 -m unittest discover -s tests -v
```

---

## License

MIT
