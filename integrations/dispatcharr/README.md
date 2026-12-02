# Skimmarr Dispatcharr Plugin

**Skimmarr** includes a high-performance [Dispatcharr](https://github.com/Dispatcharr/Dispatcharr) plugin that transparently intercepts incoming Xtream Codes (XC) Video-on-Demand (VOD) playback requests from XC clients (such as AerioTV, IPTV Deck, Tivimate, etc.) and redirects or proxies them through [Skimmarr](https://github.com/bruor/Skimmarr) using canonical Dispatcharr playback URLs.

By routing clients through Skimmarr with Dispatcharr's canonical `/proxy/vod/...` playback URL, the plugin provides:
* **Zero Upstream Overhead on Cache Hits**: If a movie or episode is already in the cache, Dispatcharr and your upstream IPTV provider are **100% idle**.
* **100% Shared Cache with Emby (`dp2strm`)**: Content cached by Emby via [dp2strm](https://github.com/bruor/dp2strm) produces the exact same MD5 cache key in Skimmarr as streams requested through XC clients (AerioTV, IPTV Deck, Tivimate), eliminating redundant downloads.
* **Natural Loop Prevention**: End-user XC requests enter via `/movie/...` and `/series/...` (which the Skimmarr plugin intercepts), while Skimmarr queries `/proxy/vod/...` on cache misses (which passes through to the provider without redirecting).

---

## Architecture & Stream Flow

```mermaid
sequenceDiagram
    autonumber
    actor Player as XC Client (AerioTV / IPTV Deck / Tivimate)
    participant Dispatcharr as Dispatcharr (+ Skimmarr Plugin)
    participant Skimmarr as Skimmarr
    participant Provider as Upstream IPTV Provider

    Note over Player,Dispatcharr: Step 1: Interception & 302 Redirection
    Player->>Dispatcharr: GET /movie/{user}/{pass}/{stream_id}.mp4
    Note over Dispatcharr: Skimmarr plugin intercepts stream_vod -> issues 302 Redirect
    Dispatcharr-->>Player: HTTP 302 Found -> http://skimmarr:8080/stream?url=http%3A%2F%2Fdispatcharr%3A9191%2Fproxy%2Fvod%2Fmovie%2F{uuid}

    Note over Player,Skimmarr: Step 2: Skimmarr Resolution
    Player->>Skimmarr: GET /stream?url=...
    Note over Skimmarr: Calculates MD5(http://dispatcharr:9191/proxy/vod/movie/{uuid})

    alt Cache Hit (Cached via Emby/dp2strm or prior playback)
        Skimmarr-->>Player: 200 OK / 206 Partial Content (Direct from disk)
        Note over Skimmarr,Provider: Zero provider connections consumed!
    else Cache Miss
        Skimmarr->>Dispatcharr: GET /proxy/vod/movie/{uuid}
        Note over Dispatcharr: Path is /proxy/vod/ -> NOT redirected -> streams from provider
        Dispatcharr->>Provider: Request stream
        Provider-->>Dispatcharr: Stream chunks
        Dispatcharr-->>Skimmarr: Stream chunks
        Skimmarr-->>Player: Stream to player while saving to disk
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
| **Enable Skimmarr Interceptor** | `boolean` | `true` | Master switch to enable or disable XC VOD redirection to Skimmarr. Disabling immediately restores standard Dispatcharr playback without container restarts. |
| **Delivery Mode** | `select` | `proxy` | Choose delivery mode: <br>• **`proxy` (Default)**: In-line streams through Dispatcharr with `X-Accel-Buffering: no` (zero Nginx temp disk buffering). Native connection limits and Dispatcharr's **Terminate on Limit Exceeded** feature work 100% natively.<br>• **`redirect`**: Offloads raw video streaming directly to Skimmarr via `HTTP 302`. Because streams are served outside Dispatcharr, external connections cannot be forcefully terminated; instead, Skimmarr enforces an **admission gate** that rejects new streams with `HTTP 429` when user stream limits are reached. |
| **Skimmarr Base URL** | `string` | `http://skimmarr:8080` | In `proxy` mode, the container address Dispatcharr uses to connect to Skimmarr. In `redirect` mode, the publicly accessible Skimmarr endpoint that XC clients will be redirected to (e.g., `https://skimmarr.yourdomain.ca`). |
| **Dispatcharr Base URL** | `string` | `http://dispatcharr:9191` | The canonical Dispatcharr base URL passed inside the target `?url=` parameter that Skimmarr uses to fetch media via `/proxy/vod/...` on cache misses. Setting this explicitly to match `dp2strm` ensures all requests use identical pathing and produce identical MD5 cache keys regardless of how a client connected. |
| **Next Episode Prehydration Count** | `number` | `1` | Number of upcoming sequential episodes to pass via `&next_url=` to Skimmarr for completion-gated prehydration. |
| **Plugin Log Level** | `select` | `standard` | Controls Skimmarr log verbosity in Dispatcharr's Python/container logs (`minimal`: errors, rejections & lifecycle; `standard`: adds interceptions, prehydration & actions; `verbose`: adds passthrough reasons, Redis tracking, limit-hook merges & capacity polls at `INFO` without changing Dispatcharr's global `LOG_LEVEL`). |

---

## 🔒 Security & Skimmarr Hardening

If your XC clients connect to Skimmarr over the public internet (WAN), make sure to harden your Skimmarr deployment:

### 1. Restrict Upstream Hosts in Skimmarr (`ALLOWED_HOSTS`)
Skimmarr fetches media from the target URL provided in the `?url=` query parameter. To prevent your instance from acting as an open proxy or SSRF vector, configure `ALLOWED_HOSTS` in your Skimmarr environment to **only** allow your Dispatcharr instance:
```bash
ALLOWED_HOSTS="dispatcharr:9191,dp.yourdomain.ca"
```
Any request attempting to stream from an unapproved upstream host will immediately be rejected with `403 Forbidden Host`.

### 2. Lock Down Sensitive Endpoints at the Reverse Proxy
Skimmarr serves both playback routes and internal administrative/debug endpoints on the same port. At your reverse proxy (Traefik, Nginx, Caddy, etc.), **only expose the playback endpoints to the WAN**:

* **Expose to WAN**:
  * `/stream` (and `/u/*` if base64 routes are used)
* **Restrict to LAN / VPN only**:
  * `/` (Web Dashboard)
  * `/dashboard/*` (Live SSE metrics)
  * `/api/*` (Download hydration controls)
  * `/debug/*` (Go runtime diagnostics and pprof profiling)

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
