from collections.abc import Mapping
from datetime import date, datetime, timezone
from decimal import Decimal
import importlib
import sys
import uuid
import logging
import re
import socket
import time
import random
import weakref
import urllib.request
import urllib.error
from urllib.parse import quote
from functools import wraps
import requests

try:
    from requests.adapters import HTTPAdapter
except ImportError:
    HTTPAdapter = None

logger = logging.getLogger(__name__)


def _create_http_session():
    session_factory = getattr(requests, "Session", None)
    if callable(session_factory):
        sess = session_factory()
        if HTTPAdapter is not None and hasattr(sess, "mount"):
            try:
                adapter = HTTPAdapter(pool_connections=32, pool_maxsize=64)
                sess.mount("http://", adapter)
                sess.mount("https://", adapter)
            except Exception:
                pass
        return sess
    return requests


_http_session = _create_http_session()


def _get_http_session():
    return _http_session

# Weak reference to the active plugin instance so PluginManager._registry holds
# the sole strong reference and sibling-worker unloads trigger weakref.finalize.
_ACTIVE_PLUGIN_REF = None


def _get_active_plugin():
    return _ACTIVE_PLUGIN_REF() if _ACTIVE_PLUGIN_REF is not None else None


def __getattr__(name: str):
    if name == "ACTIVE_PLUGIN":
        return _get_active_plugin()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

# Default settings fallback
DEFAULT_SETTINGS = {
    "enabled": True,
    "skimmarr_base_url": "http://skimmarr:8080",
    "dispatcharr_stream_url": "http://dispatcharr:9191",
    "prehydrate_count": 1,
    "prefetch_count": 1,
    "log_level": "standard",
}

LOG_LEVEL_TIERS = {
    "minimal": 0,
    "standard": 1,
    "verbose": 2,
}

STATELESS_VOD_REDIS_PREFIX = "skimmarr:stateless_vod:"
STATELESS_VOD_MARKER_TTL = 60
STATELESS_VOD_WORKER_SESSION_PREFIX = "skimmarr_w_"
STATELESS_VOD_WORKER_CONN_PREFIX = f"vod_persistent_connection:{STATELESS_VOD_WORKER_SESSION_PREFIX}"
STATELESS_VOD_USER_ID = "skimmarr"
STATELESS_VOD_WORKER_TTL = 60
STATELESS_VOD_WORKER_REFRESH_INTERVAL = 5.0
STATELESS_PROBE_MAX_BYTES = 64 * 1024
_VOD_PROXY_STREAM_PATTERN_NAMES = frozenset(
    {
        "vod_stream",
        "vod_stream_with_profile",
        "vod_stream_with_session",
        "vod_stream_with_session_and_profile",
    }
)
_INJECTED_ROUTE_NAMES = frozenset(
    {
        "skimmarr_provider_capacity",
        "skimmarr_vod_metadata",
    }
)
_INJECTED_ROUTE_PATTERNS = (
    "plugins/skimmarr/provider-capacity",
    "plugins/skimmarr/vod-metadata",
)
_STATELESS_PASSTHROUGH_HEADERS = (
    "Content-Type",
    "Content-Range",
    "Content-Length",
    "Accept-Ranges",
    "ETag",
    "Last-Modified",
)


def _active_log_level() -> str:
    active = _get_active_plugin()
    if active is not None:
        try:
            raw = active.get_setting("log_level", "standard")
            lvl = str(raw or "standard").strip().lower()
            if lvl in LOG_LEVEL_TIERS:
                return lvl
        except Exception:
            pass
    return "standard"


def _skimmarr_log(
    tier: str,
    level: int,
    message: str,
    *,
    context_logger=None,
    exc_info: bool = False,
    configured_level: str = None,
) -> None:
    """
    Emit a `[Skimmarr]` log message governed by the plugin's `log_level` setting.

    When `log_level` is `"verbose"`, diagnostic `"verbose"` events are emitted at
    `INFO` with `[Skimmarr][verbose]` so users can inspect them in Dispatcharr's
    Log Viewer without raising Dispatcharr's global LOG_LEVEL to DEBUG.
    """
    target = context_logger or logger
    if configured_level is not None:
        lvl = str(configured_level).strip().lower()
        configured = lvl if lvl in LOG_LEVEL_TIERS else "standard"
    else:
        configured = _active_log_level()
    configured_rank = LOG_LEVEL_TIERS.get(configured, 1)
    tier_rank = LOG_LEVEL_TIERS.get(tier, 1)

    # Always emit WARNING/ERROR regardless of tier filter
    if level < logging.WARNING:
        if configured_rank < tier_rank:
            if tier == "verbose" and configured == "standard":
                target.debug(f"[Skimmarr] {message}")
            return

    if tier == "verbose" and configured == "verbose" and level < logging.WARNING:
        target.info(f"[Skimmarr][verbose] {message}", exc_info=exc_info)
        return

    target.log(level, f"[Skimmarr] {message}", exc_info=exc_info)

try:
    from django.http import HttpResponse, StreamingHttpResponse, JsonResponse
except ImportError:
    class _HeaderDict(dict):
        def __getitem__(self, key):
            for k, v in self.items():
                if k.lower() == key.lower():
                    return v
            raise KeyError(key)

        def __setitem__(self, key, value):
            for k in list(self.keys()):
                if k.lower() == key.lower():
                    super().__delitem__(k)
                    break
            super().__setitem__(key, str(value))

        def __delitem__(self, key):
            for k in list(self.keys()):
                if k.lower() == key.lower():
                    super().__delitem__(k)
                    return
            raise KeyError(key)

        def get(self, key, default=None):
            for k, v in self.items():
                if k.lower() == key.lower():
                    return v
            return default

        def __contains__(self, key):
            return any(k.lower() == key.lower() for k in self.keys())

    class HttpResponse:
        def __init__(self, content=b"", status=200, content_type=None):
            self.content = content
            self.status_code = status
            self.headers = _HeaderDict()
            if content_type:
                self.headers["Content-Type"] = content_type

        def __getitem__(self, item):
            return self.headers[item]

        def __setitem__(self, item, value):
            self.headers[item] = value

        def get(self, item, default=None):
            return self.headers.get(item, default)

        def __contains__(self, item):
            return item in self.headers

    class StreamingHttpResponse:
        def __init__(self, streaming_content=(), status=200, content_type=None):
            self.streaming_content = streaming_content
            self.status_code = status
            self.headers = _HeaderDict()
            if content_type:
                self.headers["Content-Type"] = content_type

        def __getitem__(self, item):
            return self.headers[item]

        def __setitem__(self, item, value):
            self.headers[item] = value

        def get(self, item, default=None):
            return self.headers.get(item, default)

        def __contains__(self, item):
            return item in self.headers

    class JsonResponse:
        def __init__(self, data, status=200):
            import json
            self.status_code = status
            self.content = json.dumps(data)
            self._data = data
            self.headers = _HeaderDict({"Content-Type": "application/json"})

        def __getitem__(self, item):
            return self.headers[item]

        def __setitem__(self, item, value):
            self.headers[item] = value

        def get(self, item, default=None):
            return self.headers.get(item, default)

        def __contains__(self, item):
            return item in self.headers

        def json(self):
            return self._data

try:
    from django.urls import path
except ImportError:
    def path(route, view, name=None):
        class _Pattern:
            def __init__(self, r, v, n):
                self.pattern = r
                self.callback = v
                self.name = n
        return _Pattern(route, view, name)

try:
    from django.db.models import Q
except ImportError:
    class Q:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

        def __or__(self, other):
            return self

        def __and__(self, other):
            return self

try:
    from django.db import close_old_connections
except ImportError:
    def close_old_connections():
        pass


def _extract_req_header(req, header_name: str, meta_name: str):
    if hasattr(req, "headers") and req.headers is not None:
        if hasattr(req.headers, "get"):
            v = req.headers.get(header_name) or req.headers.get(header_name.lower())
            if v:
                return v
        if isinstance(req.headers, dict):
            for k, v in req.headers.items():
                if k.lower() == header_name.lower():
                    return v
    if hasattr(req, "META") and req.META is not None:
        if meta_name in req.META:
            return req.META[meta_name]
        alt_meta = "HTTP_" + header_name.upper().replace("-", "_")
        if alt_meta in req.META:
            return req.META[alt_meta]
    return None


def _resolve_client_ip(request) -> str:
    """Resolve client IP using Dispatcharr's get_client_ip(), with header fallback."""
    try:
        dispatcharr_utils = importlib.import_module("dispatcharr.utils")
        get_client_ip_fn = getattr(dispatcharr_utils, "get_client_ip", None)
        if callable(get_client_ip_fn):
            resolved = get_client_ip_fn(request)
            if isinstance(resolved, str) and resolved.strip():
                return resolved.strip()
    except Exception:
        pass

    xff = _extract_req_header(request, "X-Forwarded-For", "HTTP_X_FORWARDED_FOR")
    if isinstance(xff, str) and xff.strip():
        first_hop = xff.split(",")[0].strip()
        if first_hop:
            return first_hop

    real_ip = _extract_req_header(request, "X-Real-IP", "HTTP_X_REAL_IP")
    if isinstance(real_ip, str) and real_ip.strip():
        return real_ip.strip()

    meta = getattr(request, "META", None)
    if isinstance(meta, Mapping):
        remote = meta.get("REMOTE_ADDR", "")
        if isinstance(remote, str) and remote.strip():
            return remote.strip()

    return ""


def _decode_redis_str(val) -> str:
    """Decode a Redis string/bytes/scalar value cleanly, returning '' for None or non-scalar values."""
    if val is None or isinstance(val, bool) or not isinstance(val, (str, bytes, int, float)):
        return ""
    if isinstance(val, bytes):
        val = val.decode("utf-8", errors="replace")
    return str(val).strip()


def _scan_redis_keys(redis_client, pattern: str) -> list:
    """List Redis keys matching `pattern` using scan_iter when available, falling back to keys()."""
    if hasattr(redis_client, "scan_iter"):
        return list(redis_client.scan_iter(match=pattern, count=1000))
    if hasattr(redis_client, "keys"):
        return list(redis_client.keys(pattern) or [])
    return []


def _is_timeshift_pool_busy(redis_client, sess_id: str) -> bool:
    """Return True when a timeshift pool entry has an active stream hold (v0.35+) or legacy busy='1'."""
    if not redis_client or not sess_id:
        return False
    pool_key = f"timeshift:pool:{sess_id}"
    try:
        if hasattr(redis_client, "hkeys"):
            raw_fields = redis_client.hkeys(pool_key)
            if isinstance(raw_fields, (list, tuple, set, frozenset)):
                fields = [_decode_redis_str(f) for f in raw_fields]
                if any(f.startswith("hold:") for f in fields):
                    return True
                if fields and "busy" not in fields:
                    return False
        if hasattr(redis_client, "hget"):
            return _decode_redis_str(redis_client.hget(pool_key, "busy")) == "1"
    except Exception:
        return False
    return False


def _resolve_upstream_defaults(core_utils_mod) -> tuple:
    """Resolve Dispatcharr v0.35+ default Accept and User-Agent headers with safe fallbacks."""
    accept_val = "*/*"
    default_ua = "Dispatcharr"
    if core_utils_mod is not None:
        raw_accept = getattr(core_utils_mod, "ACCEPT_MEDIA", None)
        if isinstance(raw_accept, str) and raw_accept.strip():
            accept_val = raw_accept.strip()
        ua_fn = getattr(core_utils_mod, "dispatcharr_user_agent", None)
        if callable(ua_fn):
            try:
                raw_ua = ua_fn()
                if isinstance(raw_ua, str) and raw_ua.strip():
                    default_ua = raw_ua.strip()
            except Exception:
                pass
    return accept_val, default_ua


def _unhook_instance(cleanup_state: dict, ctx_logger=None, reason: str = "manual") -> None:
    """
    Idempotently remove only this plugin instance's monkey-patches and routes.

    Accepts only `cleanup_state` (no strong reference to `Plugin`) so it can be
    used identically by `Plugin.stop()` and `weakref.finalize()` on sibling workers.
    Never queries the database.
    """
    global _ACTIVE_PLUGIN_REF
    if not cleanup_state or cleanup_state.get("stopped"):
        return
    cleanup_state["stopped"] = True

    url_caches_dirty = False
    my_wrapper = cleanup_state.get("patched_stream_vod")
    vod_views = Plugin._import_module("apps.proxy.vod_proxy.views")
    if vod_views is not None and my_wrapper is not None and hasattr(vod_views, "_skimmarr_orig_stream_vod"):
        orig_stream_vod = vod_views._skimmarr_orig_stream_vod
        if getattr(vod_views, "stream_vod", None) is my_wrapper:
            vod_views.stream_vod = orig_stream_vod
            delattr(vod_views, "_skimmarr_orig_stream_vod")
            _skimmarr_log(
                "minimal",
                logging.INFO,
                "Restored original stream_vod function.",
                context_logger=ctx_logger,
                configured_level="minimal",
            )
        vod_urls_mod = Plugin._import_module("apps.proxy.vod_proxy.urls")
        if vod_urls_mod is not None:
            if getattr(vod_urls_mod, "stream_vod", None) is my_wrapper:
                vod_urls_mod.stream_vod = orig_stream_vod
                url_caches_dirty = True
            for pattern in getattr(vod_urls_mod, "urlpatterns", []) or []:
                if (
                    getattr(pattern, "name", None) in _VOD_PROXY_STREAM_PATTERN_NAMES
                    and getattr(pattern, "callback", None) is my_wrapper
                ):
                    pattern.callback = orig_stream_vod
                    if hasattr(pattern, "__dict__"):
                        pattern.__dict__.pop("lookup_str", None)
                    url_caches_dirty = True

    my_views = cleanup_state.get("injected_views") or set()
    if my_views:
        try:
            urls_mod = Plugin._import_module("dispatcharr.urls")
            if urls_mod is not None and hasattr(urls_mod, "urlpatterns"):
                before_len = len(urls_mod.urlpatterns)
                remaining = [
                    p for p in urls_mod.urlpatterns
                    if getattr(p, "callback", None) not in my_views
                ]
                if len(remaining) != before_len:
                    urls_mod.urlpatterns[:] = remaining
                    url_caches_dirty = True
                    _skimmarr_log(
                        "minimal",
                        logging.INFO,
                        "Removed Skimmarr plugin routes from dispatcharr.urls.",
                        context_logger=ctx_logger,
                        configured_level="minimal",
                    )
        except Exception:
            pass

    if url_caches_dirty:
        _clear_url_caches()

    cleanup_state["patched_stream_vod"] = None
    cleanup_state["injected_views"] = set()

    my_ref = cleanup_state.get("plugin_ref")
    if _ACTIVE_PLUGIN_REF is not None and (
        _ACTIVE_PLUGIN_REF() is None or _ACTIVE_PLUGIN_REF is my_ref
    ):
        _ACTIVE_PLUGIN_REF = None

    http_session = cleanup_state.get("http_session")
    if _get_active_plugin() is None and http_session is not None and hasattr(http_session, "close"):
        try:
            http_session.close()
        except Exception:
            pass

    _skimmarr_log(
        "minimal",
        logging.INFO,
        f"Plugin stopped (reason={reason or 'manual'}).",
        context_logger=ctx_logger,
        configured_level="minimal",
    )


def _make_guarded_route_view(base_view, plugin_ref, cleanup_state):
    """Wrap an injected route view without holding a strong reference to `Plugin`."""
    @wraps(base_view)
    def guarded_view(request, *args, **kwargs):
        plugin = plugin_ref()
        if plugin is None or cleanup_state.get("stopped") or not plugin.is_dispatcharr_enabled():
            _unhook_instance(cleanup_state, reason="auto_unhook")
            return HttpResponse("Not Found", status=404)
        return base_view(request, *args, **kwargs)

    return guarded_view


def _is_vod_connection_active(redis_client, key) -> bool:
    """Return True unless Redis explicitly records `active_streams <= 0` (idle settle/TTL hash)."""
    if not hasattr(redis_client, "hget"):
        return True
    try:
        raw_active = redis_client.hget(key, "active_streams")
    except Exception:
        return True
    if raw_active is None or isinstance(raw_active, bool) or not isinstance(raw_active, (str, bytes, int, float)):
        return True
    if isinstance(raw_active, bytes):
        raw_active = raw_active.decode("utf-8", errors="replace")
    try:
        return int(str(raw_active).strip() or 0) > 0
    except (ValueError, TypeError):
        return False


def _get_vod_stop_keys(session_id: str) -> tuple:
    """Resolve Dispatcharr's canonical VOD client stop key plus legacy fallback."""
    canonical = f"vod_proxy:client:{session_id}:stop"
    try:
        from apps.proxy.vod_proxy.multi_worker_connection_manager import get_vod_client_stop_key
        resolved = get_vod_client_stop_key(session_id)
        if isinstance(resolved, str) and resolved:
            canonical = resolved
    except Exception:
        pass
    legacy = f"vod_client_stop_key:{session_id}"
    return (canonical, legacy) if legacy != canonical else (canonical,)


_CONTENT_RANGE_RE = re.compile(r"^\s*bytes\s+(\d+)-(\d+)/(\d+|\*)\s*$", re.IGNORECASE)


def _get_header_ci(headers, name: str) -> str:
    """Safely look up an HTTP header case-insensitively from a mapping."""
    if not isinstance(headers, Mapping):
        return ""
    val = headers.get(name)
    if isinstance(val, (str, bytes, int, float)) and not isinstance(val, bool):
        return _decode_redis_str(val)
    val_low = headers.get(name.lower())
    if isinstance(val_low, (str, bytes, int, float)) and not isinstance(val_low, bool):
        return _decode_redis_str(val_low)
    try:
        target = name.lower()
        for k, v in headers.items():
            if (
                isinstance(k, str)
                and k.lower() == target
                and isinstance(v, (str, bytes, int, float))
                and not isinstance(v, bool)
            ):
                return _decode_redis_str(v)
    except Exception:
        pass
    return ""


def _parse_stream_byte_bounds(resp_headers, req_range: str = "") -> tuple:
    """Extract (start_byte, total_content_size) from upstream Content-Range or Content-Length."""
    cr = _get_header_ci(resp_headers, "Content-Range")
    if cr:
        m = _CONTENT_RANGE_RE.match(cr)
        if m:
            start_byte = int(m.group(1))
            total_raw = m.group(3)
            total_size = int(total_raw) if total_raw != "*" else 0
            return start_byte, total_size

    cl = _get_header_ci(resp_headers, "Content-Length")
    if cl and cl.isdigit():
        cl_int = int(cl)
        if cl_int > 0:
            return 0, cl_int
    return 0, 0


def _trigger_vod_stats_update() -> None:
    """Ask Dispatcharr's MultiWorkerVODConnectionManager to push a vod_stats WebSocket update."""
    try:
        mgr_mod = importlib.import_module("apps.proxy.vod_proxy.multi_worker_connection_manager")
        mgr_cls = getattr(mgr_mod, "MultiWorkerVODConnectionManager", None)
        if mgr_cls is not None and hasattr(mgr_cls, "get_instance"):
            mgr = mgr_cls.get_instance()
            if mgr is not None and hasattr(mgr, "_trigger_vod_stats_update"):
                mgr._trigger_vod_stats_update()
    except Exception:
        pass


def _write_redis_hash(redis_client, key: str, mapping: dict, ttl: int = 60) -> None:
    """Write or update fields on a Redis hash key and refresh its TTL."""
    if hasattr(redis_client, "hset"):
        redis_client.hset(key, mapping=mapping)
    elif hasattr(redis_client, "hmset"):
        redis_client.hmset(key, mapping)
    if hasattr(redis_client, "expire"):
        redis_client.expire(key, ttl)


def _poll_and_refresh_vod_redis(
    redis_client,
    conn_key: str,
    stop_keys: tuple,
    ttl: int,
    now_wall: float,
    current_bytes_sent: int,
    start_byte: int,
    total_size: int,
    stop_log_message: str,
    stream_log_level: str,
) -> bool:
    """Check VOD stop keys and refresh Redis stream progress/TTL.

    Returns True when a stop key requested termination.
    """
    try:
        if hasattr(redis_client, "exists") and any(redis_client.exists(sk) for sk in stop_keys):
            _skimmarr_log(
                "minimal",
                logging.INFO,
                stop_log_message,
                configured_level=stream_log_level,
            )
            return True
        progress_update = {
            "last_activity": str(now_wall),
            "bytes_sent": str(current_bytes_sent),
            "last_position_update": str(now_wall),
        }
        if total_size > 0:
            current_byte = min(start_byte + current_bytes_sent, total_size)
            pct = min(100.0, (current_byte / total_size) * 100.0)
            progress_update["total_content_size"] = str(total_size)
            progress_update["last_seek_byte"] = str(current_byte)
            progress_update["last_seek_percentage"] = f"{pct:.2f}"
            progress_update["last_seek_timestamp"] = str(now_wall)
        _write_redis_hash(redis_client, conn_key, progress_update, ttl=ttl)
        _trigger_vod_stats_update()
    except Exception:
        pass
    return False


def _clear_url_caches():
    try:
        from django.urls import clear_url_caches
        clear_url_caches()
    except Exception:
        pass


def _resolve_server_group_id(account):
    gid = getattr(account, "server_group_id", None)
    if isinstance(gid, (int, str)) and not isinstance(gid, bool):
        return gid
    grp = getattr(account, "server_group", None)
    if grp is not None:
        gid = getattr(grp, "id", None)
        if isinstance(gid, (int, str)) and not isinstance(gid, bool):
            return gid
    return None


def _aggregate_capacity(unpooled_max: int, unpooled_active: int, unpooled_avail: int, pools: dict):
    total_max = unpooled_max
    total_active = unpooled_active
    total_avail = unpooled_avail
    for members, pool_active in pools.values():
        if not members:
            continue
        member_max = max(m[0] for m in members)
        member_active_sum = sum(m[1] for m in members)
        member_avail_sum = sum(m[2] for m in members)
        total_max += member_max
        total_active += max(pool_active, member_active_sum)
        total_avail += min(member_avail_sum, max(0, member_max - pool_active))
    return total_max, total_active, total_avail


def get_provider_capacity(content_type: str = None, content_id: str = None) -> dict:
    """
    Computes provider connection capacity across all active M3UAccountProfiles.
    Optionally scopes to providers capable of serving content_type/content_id.
    """
    now = int(time.time())
    result = {
        "status": "ok",
        "timestamp": now,
        "total_max_streams": 0,
        "total_active_streams": 0,
        "total_available_streams": 0,
        "target_available_streams": 0,
        "providers": [],
    }

    try:
        from apps.m3u.models import M3UAccount, M3UAccountProfile
        from core.utils import RedisClient
        redis_client = RedisClient.get_client()
    except Exception as e:
        logger.warning(f"[Skimmarr] Failed to import Dispatcharr models for provider capacity: {e}")
        result["status"] = "unavailable"
        result["error"] = str(e)
        result["message"] = f"Provider capacity unavailable: {e}"
        return result

    try:
        conn_pool_mod = importlib.import_module("apps.m3u.connection_pool")
        profile_connections_key = getattr(
            conn_pool_mod, "profile_connections_key", lambda pid: f"profile_connections:{pid}"
        )
        server_group_connections_key = getattr(
            conn_pool_mod,
            "server_group_connections_key",
            lambda gid, fp: f"server_group_connections:{gid}:{str(fp)[:16]}",
        )
        get_profile_credential_fingerprint = getattr(
            conn_pool_mod, "get_profile_credential_fingerprint", None
        )
    except ImportError:
        def profile_connections_key(pid):
            return f"profile_connections:{pid}"

        def server_group_connections_key(gid, fp):
            return f"server_group_connections:{gid}:{str(fp)[:16]}"

        get_profile_credential_fingerprint = None

    try:
        raw_accounts = M3UAccount.objects.filter(is_active=True).prefetch_related("profiles")

        def is_acc_locked(a):
            val = getattr(a, "locked", False)
            return bool(val) if isinstance(val, (bool, int)) else False

        # Exclude Dispatcharr's internal locked custom account (used for custom local channels)
        active_accounts = [
            acc for acc in raw_accounts
            if not is_acc_locked(acc)
            and getattr(acc, "name", "").strip().lower() != "custom"
        ]
        # If user ONLY has custom accounts and no external providers, fall back to raw accounts
        if not active_accounts and raw_accounts:
            active_accounts = list(raw_accounts)

        # Count active live, timeshift (catch-up), and VOD client connections in Dispatcharr
        live_clients = 0
        live_streams = 0
        vod_streams = 0
        vod_clients = 0
        skipped_idle_vod = 0
        if redis_client:
            try:
                inactive_live_states = {"stopped", "stopping", "error"}
                active_live_meta_channels = set()
                upstream_live_channels = set()
                for k in _scan_redis_keys(redis_client, "live:channel:*:metadata"):
                    k_str = _decode_redis_str(k)
                    if not k_str.endswith(":metadata"):
                        continue
                    chan_prefix = k_str[:-len(":metadata")]
                    state_val = ""
                    prof_val = ""
                    if hasattr(redis_client, "hget"):
                        try:
                            state_val = _decode_redis_str(redis_client.hget(k_str, "state"))
                            prof_val = _decode_redis_str(redis_client.hget(k_str, "m3u_profile"))
                        except Exception:
                            pass
                    if state_val.lower() not in inactive_live_states:
                        active_live_meta_channels.add(chan_prefix)
                        if prof_val:
                            upstream_live_channels.add(chan_prefix)

                for k in _scan_redis_keys(redis_client, "live:channel:*:clients:*"):
                    k_str = _decode_redis_str(k)
                    marker_idx = k_str.find(":clients:")
                    if marker_idx != -1 and k_str[:marker_idx] in active_live_meta_channels:
                        live_clients += 1

                active_timeshift_meta_channels = set()
                for k in _scan_redis_keys(redis_client, "timeshift:channel:*:metadata"):
                    k_str = _decode_redis_str(k)
                    if k_str.endswith(":metadata"):
                        active_timeshift_meta_channels.add(k_str[:-len(":metadata")])

                seen_timeshift_channels = set()
                for k in _scan_redis_keys(redis_client, "timeshift:channel:*:clients:*"):
                    k_str = _decode_redis_str(k)
                    marker_idx = k_str.find(":clients:")
                    if marker_idx != -1:
                        chan_prefix = k_str[:marker_idx]
                        if chan_prefix in active_timeshift_meta_channels:
                            live_clients += 1
                            seen_timeshift_channels.add(chan_prefix)

                upstream_timeshift_channels = set()
                if hasattr(redis_client, "hkeys") or hasattr(redis_client, "hget"):
                    for chan in seen_timeshift_channels:
                        try:
                            stats_chan = chan[len("timeshift:channel:"):]
                            sess_id = stats_chan.split("_", 1)[1] if "_" in stats_chan else stats_chan
                            if _is_timeshift_pool_busy(redis_client, sess_id):
                                upstream_timeshift_channels.add(chan)
                        except Exception:
                            pass

                live_streams = len(upstream_live_channels) + len(upstream_timeshift_channels)

                skipped_idle_vod = 0
                for k in _scan_redis_keys(redis_client, "vod_persistent_connection:*"):
                    if not _is_vod_connection_active(redis_client, k):
                        skipped_idle_vod += 1
                        continue
                    k_str = _decode_redis_str(k)
                    is_skimmarr_worker = k_str.startswith(STATELESS_VOD_WORKER_CONN_PREFIX)
                    if not is_skimmarr_worker and hasattr(redis_client, "hget"):
                        try:
                            if _decode_redis_str(redis_client.hget(k, "connection_type")) == "skimmarr_stateless":
                                is_skimmarr_worker = True
                        except Exception:
                            pass
                    if is_skimmarr_worker:
                        vod_streams += 1
                        continue
                    vod_clients += 1
                    m3u_prof = None
                    if hasattr(redis_client, "hget"):
                        try:
                            m3u_prof = redis_client.hget(k, "m3u_profile_id")
                        except Exception:
                            pass
                    if _decode_redis_str(m3u_prof):
                        vod_streams += 1

                for _ in _scan_redis_keys(redis_client, f"{STATELESS_VOD_REDIS_PREFIX}*"):
                    vod_streams += 1
            except Exception as le:
                logger.debug(f"[Skimmarr] Error scanning live/VOD clients: {le}")

        global_unpooled_max = 0
        global_unpooled_active = 0
        global_unpooled_avail = 0
        global_pools = {}
        pool_count_cache = {}
        has_unlimited = False

        provider_list = []
        account_map = {}

        for acc in active_accounts:
            acc_profiles = []
            acc_unpooled_max = 0
            acc_unpooled_active = 0
            acc_unpooled_avail = 0
            acc_pools = {}
            acc_has_unlimited = False
            group_id = _resolve_server_group_id(acc)

            profiles = acc.profiles.filter(is_active=True) if hasattr(acc.profiles, "filter") else acc.profiles
            for prof in profiles:
                pid = prof.id
                p_max = prof.max_streams  # 0 means unlimited
                p_active = 0
                if redis_client:
                    try:
                        raw_cnt = redis_client.get(profile_connections_key(pid))
                        if raw_cnt:
                            p_active = int(raw_cnt)
                    except Exception:
                        pass

                pool_key = None
                pool_active = 0
                if p_max == 0:
                    p_avail = 999
                    acc_has_unlimited = True
                    has_unlimited = True
                    acc_unpooled_active += p_active
                    acc_unpooled_avail += p_avail
                    global_unpooled_active += p_active
                    global_unpooled_avail += p_avail
                else:
                    if group_id is not None and callable(get_profile_credential_fingerprint):
                        fp = None
                        try:
                            fp = get_profile_credential_fingerprint(prof)
                        except Exception:
                            fp = None
                        if isinstance(fp, str) and fp:
                            pool_key = (group_id, fp)
                            if pool_key not in pool_count_cache:
                                cached_pool_active = 0
                                if redis_client:
                                    try:
                                        raw_pool_cnt = redis_client.get(
                                            server_group_connections_key(group_id, fp)
                                        )
                                        if raw_pool_cnt:
                                            cached_pool_active = int(raw_pool_cnt)
                                    except Exception:
                                        cached_pool_active = 0
                                pool_count_cache[pool_key] = cached_pool_active
                            pool_active = pool_count_cache[pool_key]

                    if pool_key is not None:
                        p_avail = max(0, p_max - max(p_active, pool_active))
                        entry = (p_max, p_active, p_avail)
                        acc_pools.setdefault(pool_key, ([], pool_active))[0].append(entry)
                        global_pools.setdefault(pool_key, ([], pool_active))[0].append(entry)
                    else:
                        p_avail = max(0, p_max - p_active)
                        acc_unpooled_max += p_max
                        acc_unpooled_active += p_active
                        acc_unpooled_avail += p_avail
                        global_unpooled_max += p_max
                        global_unpooled_active += p_active
                        global_unpooled_avail += p_avail

                acc_profiles.append({
                    "profile_id": pid,
                    "name": prof.name,
                    "max_streams": p_max,
                    "active_streams": p_active,
                    "available_streams": p_avail,
                })

            acc_max, acc_active, acc_available = _aggregate_capacity(
                acc_unpooled_max, acc_unpooled_active, acc_unpooled_avail, acc_pools
            )
            if acc_has_unlimited:
                acc_max = 999

            acc_entry = {
                "account_id": acc.id,
                "account_name": acc.name,
                "max_streams": acc_max,
                "active_streams": acc_active,
                "available_streams": acc_available,
                "profiles": acc_profiles,
            }
            provider_list.append(acc_entry)
            account_map[acc.id] = acc_entry

        total_max, total_active, total_available = _aggregate_capacity(
            global_unpooled_max, global_unpooled_active, global_unpooled_avail, global_pools
        )
        if has_unlimited:
            total_max = 999

        result["live_clients"] = live_clients
        result["live_streams"] = live_streams
        result["vod_streams"] = vod_streams
        result["vod_clients"] = vod_clients
        result["total_max_streams"] = total_max
        result["total_active_streams"] = total_active
        result["total_available_streams"] = total_available
        result["target_available_streams"] = total_available
        result["providers"] = provider_list

        prov_parts = []
        for p in provider_list:
            acc_str = f"{p['account_name']}: {p['available_streams']}/{p['max_streams'] if p['max_streams'] != 999 else '∞'} free"
            if len(p.get("profiles", [])) > 1:
                prof_str = ", ".join(
                    f"{prof['name']}: {prof['available_streams']}/{prof['max_streams'] if prof['max_streams'] != 0 else '∞'}"
                    for prof in p.get("profiles", [])
                )
                acc_str += f" [{prof_str}]"
            prov_parts.append(acc_str)

        prov_summary = ", ".join(prov_parts) if prov_parts else "No active M3U providers"

        max_display = "∞" if total_max >= 999 else str(total_max)
        avail_display = "∞" if total_available >= 999 else str(total_available)

        result["message"] = (
            f"Provider Capacity: {avail_display}/{max_display} streams available "
            f"({total_active} active). {prov_summary}."
        )

        # If content_type and content_id are supplied, resolve candidate accounts for this item
        if content_type and content_id:
            try:
                from apps.proxy.vod_proxy.views import _get_content_and_relation
                _obj, _rel, candidates = _get_content_and_relation(content_type, content_id)
                if candidates:
                    target_account_ids = {c.m3u_account_id for c in candidates if c.m3u_account_id}
                    cand_avails = [
                        account_map[aid]["available_streams"]
                        for aid in target_account_ids
                        if aid in account_map
                    ]
                    if cand_avails:
                        result["target_available_streams"] = max(cand_avails)
                    else:
                        result["target_available_streams"] = 0
            except Exception as ce:
                _skimmarr_log("verbose", logging.DEBUG, f"Could not resolve candidate accounts for {content_type}/{content_id}: {ce}")

        scope_suffix = ""
        if content_type and content_id:
            scope_suffix = f", target={content_type}/{content_id} target_avail={result['target_available_streams']}"
        _skimmarr_log(
            "verbose",
            logging.INFO,
            f"Provider capacity: avail={avail_display}/{max_display}, active={total_active}, "
            f"live_clients={live_clients}, live_streams={live_streams}, "
            f"vod_clients={vod_clients}, vod_streams={vod_streams}, idle_vod_skipped={skipped_idle_vod}"
            f"{scope_suffix}",
        )

    except Exception as e:
        _skimmarr_log("minimal", logging.ERROR, f"Error computing provider capacity: {e}", exc_info=True)
        result["status"] = "error"
        result["error"] = str(e)
        result["message"] = f"Error computing provider capacity: {e}"

    return result


def provider_capacity_view(request):
    """Django view returning real-time provider capacity metrics."""
    active = _get_active_plugin()
    if active is not None and not active.is_dispatcharr_enabled():
        return HttpResponse("Not Found", status=404)
    content_type = None
    content_id = None
    if hasattr(request, "GET"):
        content_type = request.GET.get("content_type")
        content_id = request.GET.get("content_id")
    data = get_provider_capacity(content_type=content_type, content_id=content_id)
    return JsonResponse(data, status=200)


def _valid_uuid_subset(raw_ids: list) -> list:
    valid = []
    for item in raw_ids:
        try:
            uuid.UUID(str(item))
            valid.append(item)
        except Exception:
            continue
    return valid


_SCALAR_META_TYPES = (str, bytes, int, float, bool, datetime, date, uuid.UUID, Decimal)


def _clean_meta_attr(obj, attr: str):
    if obj is None:
        return None
    val = getattr(obj, attr, None)
    if val is None or not isinstance(val, _SCALAR_META_TYPES):
        return None
    return val


def _extract_unix_ts(dt_val) -> int:
    if isinstance(dt_val, datetime):
        try:
            ts = int(dt_val.timestamp())
            return ts if ts > 0 else 0
        except Exception:
            return 0
    if isinstance(dt_val, (int, float)) and not isinstance(dt_val, bool) and dt_val > 0:
        ts = int(dt_val)
        return ts // 1000 if ts > 1_000_000_000_000 else ts
    return 0


def _parse_xc_unix_ts(val) -> int:
    if isinstance(val, bool) or val is None:
        return 0
    if isinstance(val, (int, float)):
        ts = int(val)
    elif isinstance(val, str):
        raw = val.strip()
        if not raw:
            return 0
        try:
            ts = int(float(raw)) if "." in raw else int(raw)
        except ValueError:
            return 0
    else:
        return 0
    if ts <= 0:
        return 0
    return ts // 1000 if ts > 1_000_000_000_000 else ts


def _extract_iso_date(val) -> tuple[str, int]:
    if val is None:
        return "", 0
    if isinstance(val, datetime):
        try:
            return val.date().isoformat(), int(val.year)
        except Exception:
            return "", 0
    if isinstance(val, date):
        try:
            return val.isoformat()[:10], int(val.year)
        except Exception:
            return "", 0
    if isinstance(val, str):
        candidate = val.strip()[:10]
        if len(candidate) != 10:
            return "", 0
        try:
            parsed = datetime.strptime(candidate, "%Y-%m-%d").date()
            return parsed.isoformat(), int(parsed.year)
        except ValueError:
            return "", 0
    return "", 0


def _extract_air_date_and_year(air_date_val):
    return _extract_iso_date(air_date_val)


def _min_possible_age_days_for_year(year: int, now_dt: datetime) -> float:
    year_end = date(year, 12, 31)
    age_days = float((now_dt.date() - year_end).days)
    return age_days if age_days > 0.0 else 0.0


def _extract_mapping_attr(obj, attr: str):
    if obj is None:
        return None
    val = getattr(obj, attr, None)
    return val if isinstance(val, Mapping) else None


def _extract_movie_relation_signals(movie, rel_props_list=None) -> tuple[str, int, int]:
    release_iso = ""
    release_yr = 0
    earliest_added = 0

    sources = []
    if rel_props_list:
        for props in rel_props_list:
            if not isinstance(props, Mapping):
                continue
            detailed = props.get("detailed_info")
            basic = props.get("basic_data")
            if isinstance(detailed, Mapping):
                sources.append(detailed)
            if isinstance(basic, Mapping):
                sources.append(basic)
            sources.append(props)

            for added_map in (basic, detailed, props):
                if not isinstance(added_map, Mapping):
                    continue
                ts = _parse_xc_unix_ts(added_map.get("added"))
                if ts > 0 and (earliest_added == 0 or ts < earliest_added):
                    earliest_added = ts
                    break

    movie_props = _extract_mapping_attr(movie, "custom_properties")
    if movie_props is not None:
        sources.append(movie_props)

    for src in sources:
        for key in ("releasedate", "release_date", "releaseDate"):
            iso, yr = _extract_iso_date(src.get(key))
            if iso:
                release_iso, release_yr = iso, yr
                break
        if release_iso:
            break

    return release_iso, release_yr, earliest_added


def _extract_episode_rel_info(rel_props) -> tuple[str, int, int]:
    if not isinstance(rel_props, Mapping):
        return "", 0, 0
    info = rel_props.get("info")
    search_maps = [info, rel_props] if isinstance(info, Mapping) else [rel_props]

    air_iso = ""
    air_yr = 0
    xc_added = 0
    for mp in search_maps:
        if not air_iso:
            for key in ("air_date", "releasedate", "release_date"):
                iso, yr = _extract_iso_date(mp.get(key))
                if iso:
                    air_iso, air_yr = iso, yr
                    break
        if xc_added == 0:
            ts = _parse_xc_unix_ts(mp.get("added"))
            if ts > 0:
                xc_added = ts
    return air_iso, air_yr, xc_added


def _extract_series_premiere_age_days(series, now_dt: datetime):
    if series is None:
        return None
    s_props = _extract_mapping_attr(series, "custom_properties")
    if s_props is not None:
        for key in ("releaseDate", "releasedate", "release_date"):
            iso, _ = _extract_iso_date(s_props.get(key))
            if iso:
                parsed = datetime.strptime(iso, "%Y-%m-%d").date()
                return float((now_dt.date() - parsed).days)
    s_year = _clean_meta_attr(series, "year")
    if s_year is not None and not isinstance(s_year, bool):
        try:
            yr = int(s_year)
            if 1880 <= yr <= now_dt.year + 2:
                return _min_possible_age_days_for_year(yr, now_dt)
        except (TypeError, ValueError):
            pass
    return None


def _serialize_movie_metadata(m, rel_props_list=None) -> dict | None:
    name = str(_clean_meta_attr(m, "name") or "").strip()
    if not name:
        return None
    release_iso, release_yr, earliest_xc_added = _extract_movie_relation_signals(m, rel_props_list)
    year = _clean_meta_attr(m, "year")
    eff_year = 0
    if year is not None and not isinstance(year, bool):
        try:
            eff_year = int(year)
        except (TypeError, ValueError):
            eff_year = 0
    if eff_year <= 0 and release_yr > 0:
        eff_year = release_yr
    title = f"{name} ({eff_year})" if (eff_year and f"({eff_year})" not in name) else name
    entry = {
        "title": title,
        "media_type": "movie",
    }
    if eff_year > 0:
        entry["year"] = eff_year
    if release_iso:
        entry["air_date"] = release_iso
    dur = _clean_meta_attr(m, "duration_secs")
    if dur is not None:
        try:
            if int(dur) > 0:
                entry["duration_secs"] = int(dur)
        except (TypeError, ValueError):
            pass
    genre = str(_clean_meta_attr(m, "genre") or "").strip()
    if genre:
        entry["genre"] = genre
    rating = str(_clean_meta_attr(m, "rating") or "").strip()
    if rating:
        entry["rating"] = rating
    added_ts = earliest_xc_added
    if added_ts <= 0:
        added_ts = _extract_unix_ts(_clean_meta_attr(m, "created_at"))
    if added_ts > 0:
        entry["catalog_added_at"] = added_ts
    return entry


def _serialize_episode_metadata(
    ep,
    ep_xc_added: int = 0,
    series_min_ep_added: int = 0,
    ep_rel_air_date: str = "",
    now_dt: datetime | None = None,
) -> dict | None:
    if now_dt is None:
        now_dt = datetime.now(timezone.utc)
    ep_name = str(_clean_meta_attr(ep, "name") or "").strip()
    series = getattr(ep, "series", None)
    series_name = str(_clean_meta_attr(series, "name") or "").strip() if series is not None else ""
    s_num = _clean_meta_attr(ep, "season_number")
    e_num = _clean_meta_attr(ep, "episode_number")

    if series_name and s_num is not None and e_num is not None:
        try:
            title = f"{series_name} · S{int(s_num):02d}E{int(e_num):02d}"
        except (TypeError, ValueError):
            title = f"{series_name} · {ep_name}" if ep_name else series_name
    elif series_name and ep_name:
        title = f"{series_name} · {ep_name}"
    else:
        title = ep_name or series_name

    if not title:
        return None
    entry = {
        "title": title,
        "media_type": "series",
    }
    if series_name:
        entry["series_name"] = series_name
    if ep_name:
        entry["episode_name"] = ep_name
    if s_num is not None:
        try:
            entry["season_number"] = int(s_num)
        except (TypeError, ValueError):
            pass
    if e_num is not None:
        try:
            entry["episode_number"] = int(e_num)
        except (TypeError, ValueError):
            pass
    s_uuid = str(_clean_meta_attr(series, "uuid") or "").strip().lower() if series is not None else ""
    if s_uuid:
        entry["series_id"] = s_uuid
    else:
        s_pk = _clean_meta_attr(series, "id") if series is not None else None
        if s_pk is not None:
            entry["series_id"] = f"dp:{s_pk}"

    air_date_iso, ep_year = _extract_air_date_and_year(_clean_meta_attr(ep, "air_date"))
    if not air_date_iso and ep_rel_air_date:
        air_date_iso, ep_year = _extract_iso_date(ep_rel_air_date)
    if not air_date_iso:
        ep_props = _extract_mapping_attr(ep, "custom_properties")
        if ep_props is not None:
            for key in ("air_date", "releasedate", "release_date"):
                iso, yr = _extract_iso_date(ep_props.get(key))
                if iso:
                    air_date_iso, ep_year = iso, yr
                    break
    if air_date_iso:
        entry["air_date"] = air_date_iso
    if ep_year <= 0 and series is not None:
        s_year = _clean_meta_attr(series, "year")
        if s_year:
            try:
                ep_year = int(s_year)
            except (TypeError, ValueError):
                ep_year = 0
    if ep_year > 0:
        entry["year"] = ep_year

    dur = _clean_meta_attr(ep, "duration_secs")
    if dur is not None:
        try:
            if int(dur) > 0:
                entry["duration_secs"] = int(dur)
        except (TypeError, ValueError):
            pass
    genre = str(_clean_meta_attr(series, "genre") or "").strip() if series is not None else ""
    if genre:
        entry["genre"] = genre
    rating = str(_clean_meta_attr(ep, "rating") or "").strip()
    if not rating and series is not None:
        rating = str(_clean_meta_attr(series, "rating") or "").strip()
    if rating:
        entry["rating"] = rating

    if ep_xc_added > 0:
        if air_date_iso:
            entry["catalog_added_at"] = ep_xc_added
        else:
            is_incremental = series_min_ep_added > 0 and ep_xc_added > series_min_ep_added + 86400
            premiere_age = _extract_series_premiere_age_days(series, now_dt)
            is_new_premiere = premiere_age is not None and -7.0 <= premiere_age <= 180.0
            if is_incremental or is_new_premiere:
                entry["catalog_added_at"] = ep_xc_added
    return entry


def get_vod_metadata(items: list) -> dict:
    """Resolve movie and episode metadata by UUID or XC stream/model ID from Dispatcharr's VOD catalog."""
    movie_ids = []
    episode_ids = []
    xc_movie_ids = []
    xc_episode_ids = []
    seen = set()

    for raw in items or []:
        if not isinstance(raw, str) or ":" not in raw:
            continue
        c_type, raw_id = raw.split(":", 1)
        c_type = c_type.strip().lower()
        norm_id = raw_id.strip().lower()
        if c_type not in ("movie", "episode", "xc_movie", "xc_episode") or not norm_id:
            continue
        key = f"{c_type}:{norm_id}"
        if key in seen:
            continue
        seen.add(key)
        if c_type == "movie":
            movie_ids.append(norm_id)
        elif c_type == "episode":
            episode_ids.append(norm_id)
        elif c_type == "xc_movie":
            xc_movie_ids.append(norm_id)
        else:
            xc_episode_ids.append(norm_id)
        if len(seen) >= 100:
            break

    resolved = {}
    if not (movie_ids or episode_ids or xc_movie_ids or xc_episode_ids):
        return {"status": "ok", "items": resolved}

    try:
        vod_models = importlib.import_module("apps.vod.models")
    except Exception as exc:
        _skimmarr_log("verbose", logging.WARNING, f"Could not import apps.vod.models for vod-metadata: {exc}")
        return {"status": "ok", "items": resolved}

    Movie = getattr(vod_models, "Movie", None)
    Episode = getattr(vod_models, "Episode", None)
    M3UMovieRelation = getattr(vod_models, "M3UMovieRelation", None)
    M3UEpisodeRelation = getattr(vod_models, "M3UEpisodeRelation", None)

    now_dt = datetime.now(timezone.utc)
    movie_rows = []
    episode_rows = []

    if Movie is not None and movie_ids:
        movies = []
        try:
            movies = list(Movie.objects.filter(uuid__in=movie_ids))
        except Exception:
            valid_movies = _valid_uuid_subset(movie_ids)
            if valid_movies:
                try:
                    movies = list(Movie.objects.filter(uuid__in=valid_movies))
                except Exception:
                    movies = []
        for m in movies:
            m_uuid = str(_clean_meta_attr(m, "uuid") or "").strip().lower()
            if not m_uuid:
                continue
            movie_rows.append((f"movie:{m_uuid}", m, None))

    if Episode is not None and episode_ids:
        episodes = []
        try:
            episodes = list(Episode.objects.select_related("series").filter(uuid__in=episode_ids))
        except Exception:
            valid_eps = _valid_uuid_subset(episode_ids)
            if valid_eps:
                try:
                    episodes = list(Episode.objects.select_related("series").filter(uuid__in=valid_eps))
                except Exception:
                    episodes = []
        for ep in episodes:
            ep_uuid = str(_clean_meta_attr(ep, "uuid") or "").strip().lower()
            if not ep_uuid:
                continue
            episode_rows.append((f"episode:{ep_uuid}", ep, None))

    def _collect_xc_vod_relations(
        xc_ids, prefix, rel_model, rel_select, rel_attr, fallback_model, fallback_select, dest_rows
    ):
        matched_ids = set()
        seen_keys = {k for k, _, _ in dest_rows}
        if rel_model is not None:
            rels = []
            try:
                qs = rel_model.objects.select_related(*rel_select).filter(stream_id__in=xc_ids)
                if hasattr(qs, "order_by"):
                    try:
                        qs = qs.order_by("-m3u_account__priority", "id")
                    except Exception:
                        pass
                rels = list(qs)
            except Exception:
                rels = []
            for rel in rels:
                sid = str(_clean_meta_attr(rel, "stream_id") or "").strip().lower()
                item_key = f"{prefix}:{sid}"
                if not sid or item_key in seen_keys:
                    continue
                target = getattr(rel, rel_attr, None)
                if target is None:
                    continue
                rel_props = _extract_mapping_attr(rel, "custom_properties")
                dest_rows.append((item_key, target, rel_props))
                seen_keys.add(item_key)
                matched_ids.add(sid)

        if fallback_model is not None:
            unmatched_pks = [int(sid) for sid in xc_ids if sid not in matched_ids and sid.isdigit()]
            if unmatched_pks:
                try:
                    mgr = fallback_model.objects
                    if fallback_select:
                        mgr = mgr.select_related(*fallback_select)
                    for obj in list(mgr.filter(id__in=unmatched_pks)):
                        pk_val = _clean_meta_attr(obj, "id")
                        if pk_val is None:
                            continue
                        item_key = f"{prefix}:{str(pk_val).lower()}"
                        if item_key in seen_keys:
                            continue
                        dest_rows.append((item_key, obj, None))
                        seen_keys.add(item_key)
                except Exception:
                    pass

    if xc_movie_ids:
        _collect_xc_vod_relations(
            xc_movie_ids, "xc_movie", M3UMovieRelation, ("movie",), "movie", Movie, (), movie_rows
        )

    if xc_episode_ids:
        _collect_xc_vod_relations(
            xc_episode_ids,
            "xc_episode",
            M3UEpisodeRelation,
            ("episode", "episode__series"),
            "episode",
            Episode,
            ("series",),
            episode_rows,
        )

    # Batch-fetch upstream relation properties (1 query per model, zero N+1).
    movie_rel_props_by_pk = {}
    movie_pks = []
    seen_movie_pks = set()
    for _, m, rel_props in movie_rows:
        m_pk = _clean_meta_attr(m, "id")
        if isinstance(m_pk, int) and not isinstance(m_pk, bool):
            if m_pk not in seen_movie_pks:
                seen_movie_pks.add(m_pk)
                movie_pks.append(m_pk)
            if rel_props is not None:
                movie_rel_props_by_pk.setdefault(m_pk, []).append(rel_props)

    if M3UMovieRelation is not None and movie_pks:
        try:
            qs = M3UMovieRelation.objects.filter(movie_id__in=movie_pks)
            if hasattr(qs, "values_list"):
                for row in list(qs.values_list("movie_id", "custom_properties")):
                    if isinstance(row, (tuple, list)) and len(row) == 2:
                        row_pk, props = row
                        if isinstance(row_pk, int) and not isinstance(row_pk, bool) and isinstance(props, Mapping):
                            movie_rel_props_by_pk.setdefault(row_pk, []).append(props)
        except Exception:
            pass

    for item_key, m, direct_rel_props in movie_rows:
        m_pk = _clean_meta_attr(m, "id")
        props_list = []
        if isinstance(m_pk, int) and not isinstance(m_pk, bool):
            props_list.extend(movie_rel_props_by_pk.get(m_pk, ()))
        if direct_rel_props is not None and direct_rel_props not in props_list:
            props_list.append(direct_rel_props)
        entry = _serialize_movie_metadata(m, rel_props_list=props_list or None)
        if entry is not None:
            resolved[item_key] = entry

    ep_min_added_by_id = {}
    ep_rel_air_by_id = {}
    series_min_added_by_id = {}
    series_pks = []
    seen_series_pks = set()
    for _, ep, rel_props in episode_rows:
        ep_pk = _clean_meta_attr(ep, "id")
        series = getattr(ep, "series", None)
        s_pk = _clean_meta_attr(series, "id") if series is not None else None
        if isinstance(s_pk, int) and not isinstance(s_pk, bool) and s_pk not in seen_series_pks:
            seen_series_pks.add(s_pk)
            series_pks.append(s_pk)
        if rel_props is not None:
            air_iso, _, xc_added = _extract_episode_rel_info(rel_props)
            if isinstance(ep_pk, int) and not isinstance(ep_pk, bool):
                if air_iso and ep_pk not in ep_rel_air_by_id:
                    ep_rel_air_by_id[ep_pk] = air_iso
                if xc_added > 0 and (ep_pk not in ep_min_added_by_id or xc_added < ep_min_added_by_id[ep_pk]):
                    ep_min_added_by_id[ep_pk] = xc_added
            if isinstance(s_pk, int) and not isinstance(s_pk, bool) and xc_added > 0:
                if s_pk not in series_min_added_by_id or xc_added < series_min_added_by_id[s_pk]:
                    series_min_added_by_id[s_pk] = xc_added

    if M3UEpisodeRelation is not None and series_pks:
        try:
            qs = M3UEpisodeRelation.objects.filter(episode__series_id__in=series_pks)
            if hasattr(qs, "values_list"):
                for row in list(qs.values_list("episode_id", "episode__series_id", "custom_properties")):
                    if isinstance(row, (tuple, list)) and len(row) == 3:
                        row_ep_pk, row_s_pk, props = row
                        if not isinstance(props, Mapping):
                            continue
                        air_iso, _, xc_added = _extract_episode_rel_info(props)
                        if isinstance(row_ep_pk, int) and not isinstance(row_ep_pk, bool):
                            if air_iso and row_ep_pk not in ep_rel_air_by_id:
                                ep_rel_air_by_id[row_ep_pk] = air_iso
                            if xc_added > 0 and (row_ep_pk not in ep_min_added_by_id or xc_added < ep_min_added_by_id[row_ep_pk]):
                                ep_min_added_by_id[row_ep_pk] = xc_added
                        if isinstance(row_s_pk, int) and not isinstance(row_s_pk, bool) and xc_added > 0:
                            if row_s_pk not in series_min_added_by_id or xc_added < series_min_added_by_id[row_s_pk]:
                                series_min_added_by_id[row_s_pk] = xc_added
        except Exception:
            pass

    for item_key, ep, direct_rel_props in episode_rows:
        ep_pk = _clean_meta_attr(ep, "id")
        series = getattr(ep, "series", None)
        s_pk = _clean_meta_attr(series, "id") if series is not None else None
        ep_xc_added = ep_min_added_by_id.get(ep_pk, 0) if isinstance(ep_pk, int) and not isinstance(ep_pk, bool) else 0
        ep_rel_air = ep_rel_air_by_id.get(ep_pk, "") if isinstance(ep_pk, int) and not isinstance(ep_pk, bool) else ""
        if direct_rel_props is not None:
            d_air, _, d_added = _extract_episode_rel_info(direct_rel_props)
            if not ep_rel_air and d_air:
                ep_rel_air = d_air
            if d_added > 0 and (ep_xc_added == 0 or d_added < ep_xc_added):
                ep_xc_added = d_added
        series_min_added = series_min_added_by_id.get(s_pk, 0) if isinstance(s_pk, int) and not isinstance(s_pk, bool) else 0
        entry = _serialize_episode_metadata(
            ep,
            ep_xc_added=ep_xc_added,
            series_min_ep_added=series_min_added,
            ep_rel_air_date=ep_rel_air,
            now_dt=now_dt,
        )
        if entry is not None:
            resolved[item_key] = entry

    return {"status": "ok", "items": resolved}


def vod_metadata_view(request):
    """Django view resolving batch VOD titles by movie/episode UUID."""
    active = _get_active_plugin()
    if active is not None and not active.is_dispatcharr_enabled():
        return HttpResponse("Not Found", status=404)
    raw_items = ""
    if hasattr(request, "GET") and hasattr(request.GET, "get"):
        raw_items = request.GET.get("items", "") or ""
    items = [p.strip() for p in str(raw_items).split(",") if p.strip()]
    return JsonResponse(get_vod_metadata(items), status=200)


def _is_timeout_exception(exc, timeout_exc=TimeoutError) -> bool:
    """Return True for direct or wrapped socket/urllib3 read-timeout exceptions."""
    if exc is None:
        return False
    seen = set()
    stack = [(exc, 0)]
    while stack:
        cur, depth = stack.pop()
        if cur is None or id(cur) in seen or depth > 6:
            continue
        seen.add(id(cur))
        if isinstance(cur, (timeout_exc, TimeoutError, socket.timeout)):
            return True
        if "timeout" in type(cur).__name__.lower():
            return True
        if "timed out" in str(cur).lower():
            return True
        cause = getattr(cur, "__cause__", None)
        if isinstance(cause, BaseException):
            stack.append((cause, depth + 1))
        context = getattr(cur, "__context__", None)
        if isinstance(context, BaseException):
            stack.append((context, depth + 1))
        for arg in getattr(cur, "args", ()) or ():
            if isinstance(arg, BaseException):
                stack.append((arg, depth + 1))
    return False


def _parse_skimmarr_read_timeout(request, mode: str) -> tuple:
    default_timeout = 2.0 if mode == "probe" else 10.0
    raw = _extract_req_header(
        request, "X-Skimmarr-Read-Timeout", "HTTP_X_SKIMMARR_READ_TIMEOUT"
    )
    read_timeout = default_timeout
    if raw:
        try:
            read_timeout = float(str(raw).strip())
        except (TypeError, ValueError):
            read_timeout = default_timeout
    if read_timeout < 1.0:
        read_timeout = 1.0
    elif read_timeout > 30.0:
        read_timeout = 30.0
    return (min(read_timeout, 10.0), read_timeout)


def _parse_exclude_profile_ids(request) -> set:
    raw = _extract_req_header(
        request, "X-Skimmarr-Exclude-Profiles", "HTTP_X_SKIMMARR_EXCLUDE_PROFILES"
    )
    if not raw:
        return set()
    excluded = set()
    for part in str(raw).split(","):
        part = part.strip()
        if part.isdigit():
            pid = int(part)
            if pid > 0:
                excluded.add(pid)
    return excluded


def _parse_range_length(range_header: str):
    if not range_header:
        return None
    s = str(range_header).strip()
    if not s.lower().startswith("bytes="):
        return None
    spec = s[6:].strip()
    if "," in spec or "-" not in spec:
        return None
    start_s, end_s = spec.split("-", 1)
    start_s, end_s = start_s.strip(), end_s.strip()
    if not start_s.isdigit() or not end_s.isdigit():
        return None
    start_b, end_b = int(start_s), int(end_s)
    if end_b < start_b:
        return None
    return end_b - start_b + 1


def _get_active_profile_ids_for_account(vod_views, m3u_account) -> set:
    profile_cls = getattr(vod_views, "M3UAccountProfile", None)
    if profile_cls is not None and hasattr(profile_cls, "objects"):
        try:
            rows = profile_cls.objects.filter(
                m3u_account=m3u_account, is_active=True
            ).values_list("id", flat=True)
            ids = {int(pid) for pid in rows if str(pid).isdigit() and int(pid) > 0}
            if ids:
                return ids
        except Exception:
            pass
    try:
        profs = getattr(m3u_account, "profiles", None)
        if profs is not None and hasattr(profs, "filter"):
            return {
                int(p.id)
                for p in profs.filter(is_active=True)
                if getattr(p, "id", None) is not None and str(p.id).isdigit() and int(p.id) > 0
            }
    except Exception:
        pass
    return set()


def _select_stateless_vod_candidate(
    vod_views,
    content_type,
    content_id,
    preferred_m3u_account_id=None,
    preferred_stream_id=None,
    profile_id=None,
    soft_exclude_profile_ids=None,
    hard_exclude_profile_ids=None,
):
    get_content = getattr(vod_views, "_get_content_and_relation", None)
    order_cands = getattr(vod_views, "_order_candidates", None)
    get_profile = getattr(vod_views, "_get_m3u_profile", None)
    build_url = getattr(vod_views, "_build_vod_stream_url", None)
    if not all(callable(fn) for fn in (get_content, order_cands, get_profile, build_url)):
        return None

    content_obj, relation, candidates = get_content(
        content_type, content_id, preferred_m3u_account_id, preferred_stream_id
    )
    if not content_obj or not relation:
        return None

    ordered = list(order_cands(candidates, relation))
    soft_excludes = set(soft_exclude_profile_ids or ())
    hard_excludes = set(hard_exclude_profile_ids or ())

    def _try_candidate(cand, restrict_ids, req_profile_id):
        cand_account = cand.m3u_account
        profile_result = get_profile(
            cand_account,
            req_profile_id,
            session_id=None,
            restrict_to_profile_ids=restrict_ids,
        )
        if not profile_result or not profile_result[0]:
            return None
        m3u_profile = profile_result[0]
        if getattr(m3u_profile, "id", None) in hard_excludes:
            return None
        final_stream_url = build_url(cand, m3u_profile, content_type)
        if not final_stream_url or not str(final_stream_url).startswith(("http://", "https://")):
            return None
        return {
            "content_obj": content_obj,
            "m3u_account": cand_account,
            "m3u_profile": m3u_profile,
            "final_stream_url": final_stream_url,
        }

    combined_excludes = soft_excludes | hard_excludes
    fallback_candidates = []
    for cand in ordered:
        cand_account = cand.m3u_account
        if profile_id is None and combined_excludes:
            active_ids = _get_active_profile_ids_for_account(vod_views, cand_account)
            if active_ids:
                allowed_ids = active_ids - combined_excludes
                if allowed_ids:
                    res = _try_candidate(cand, allowed_ids, None)
                    if res is not None:
                        return res
                if soft_excludes:
                    fallback_allowed = active_ids - hard_excludes
                    if fallback_allowed:
                        fallback_candidates.append((cand, fallback_allowed))
                continue
        res = _try_candidate(cand, None, profile_id)
        if res is not None:
            return res

    # If all non-excluded profiles are full, fall back to soft-excluded profiles
    # (never retrying profiles that already failed atomic reservation).
    for cand, fallback_allowed in fallback_candidates:
        res = _try_candidate(cand, fallback_allowed, None)
        if res is not None:
            return res

    return None


def _copy_stateless_headers(resp_headers, target_resp, *, include_content_length: bool = True) -> None:
    headers = _STATELESS_PASSTHROUGH_HEADERS if include_content_length else tuple(
        h for h in _STATELESS_PASSTHROUGH_HEADERS if h != "Content-Length"
    )
    for hdr in headers:
        val = _get_header_ci(resp_headers, hdr)
        if val:
            target_resp[hdr] = val


def _handle_stateless_vod_request(
    request,
    vod_views,
    content_type,
    content_id,
    profile_id=None,
    user=None,
    check_network=True,
):
    req_method = (getattr(request, "method", "GET") or "GET").upper()
    if req_method != "GET":
        return None

    mode = str(
        _extract_req_header(
            request, "X-Skimmarr-Upstream-Mode", "HTTP_X_SKIMMARR_UPSTREAM_MODE"
        )
        or ""
    ).strip().lower()
    if mode not in ("worker", "probe"):
        return None

    # Require Dispatcharr's core selection helpers; return None to fall back to orig_stream_vod.
    if not all(
        callable(getattr(vod_views, name, None))
        for name in (
            "_get_content_and_relation",
            "_order_candidates",
            "_get_m3u_profile",
            "_build_vod_stream_url",
        )
    ):
        return None

    network_allowed_fn = getattr(vod_views, "network_access_allowed", None)
    if check_network and callable(network_allowed_fn) and not network_allowed_fn(request, "STREAMS"):
        return JsonResponse({"error": "Forbidden"}, status=403)

    user_resolver = getattr(vod_views, "_user_from_vod_request", None)
    if callable(user_resolver):
        user = user_resolver(request, user)
    playback_allowed_fn = getattr(vod_views, "_vod_playback_allowed", None)
    if callable(playback_allowed_fn) and not playback_allowed_fn(content_type, user):
        return JsonResponse({"error": "Forbidden"}, status=403)

    stream_log_level = _active_log_level()
    connect_timeout, read_timeout = _parse_skimmarr_read_timeout(request, mode)
    soft_excludes = _parse_exclude_profile_ids(request)

    preferred_m3u_account_id = None
    preferred_stream_id = None
    parse_pref_fn = getattr(vod_views, "_parse_preferred_vod_params", None)
    if callable(parse_pref_fn):
        preferred_m3u_account_id, preferred_stream_id = parse_pref_fn(request)
    elif hasattr(request, "GET") and hasattr(request.GET, "get"):
        raw_acc = request.GET.get("m3u_account_id")
        raw_stream = request.GET.get("stream_id")
        if raw_acc and str(raw_acc).isdigit():
            preferred_m3u_account_id = int(raw_acc)
        if raw_stream and str(raw_stream).isdigit():
            preferred_stream_id = int(raw_stream)

    range_header = _extract_req_header(request, "Range", "HTTP_RANGE")
    if_none_match = _extract_req_header(request, "If-None-Match", "HTTP_IF_NONE_MATCH")
    if_modified_since = _extract_req_header(request, "If-Modified-Since", "HTTP_IF_MODIFIED_SINCE")
    client_ua = _extract_req_header(request, "User-Agent", "HTTP_USER_AGENT")

    conn_pool_mod = Plugin._import_module("apps.m3u.connection_pool")
    reserve_slot = getattr(conn_pool_mod, "reserve_profile_slot", None) if conn_pool_mod else None
    release_slot = getattr(conn_pool_mod, "release_profile_slot", None) if conn_pool_mod else None

    redis_client = None
    core_utils = Plugin._import_module("core.utils")
    redis_cls = getattr(core_utils, "RedisClient", None) if core_utils else None
    if redis_cls is not None and hasattr(redis_cls, "get_client"):
        try:
            redis_client = redis_cls.get_client()
        except Exception:
            redis_client = None

    hard_excludes = set()
    selected = None
    slot_reserved = False
    for _ in range(8):
        candidate = _select_stateless_vod_candidate(
            vod_views,
            content_type,
            content_id,
            preferred_m3u_account_id=preferred_m3u_account_id,
            preferred_stream_id=preferred_stream_id,
            profile_id=profile_id,
            soft_exclude_profile_ids=soft_excludes,
            hard_exclude_profile_ids=hard_excludes,
        )
        if not candidate:
            break
        m3u_profile = candidate["m3u_profile"]
        if redis_client is not None and callable(reserve_slot):
            reserved, _, _reason = reserve_slot(m3u_profile, redis_client)
            if not reserved:
                pid = getattr(m3u_profile, "id", None)
                if pid is not None:
                    hard_excludes.add(int(pid))
                continue
            slot_reserved = True
        selected = candidate
        break

    if not selected:
        close_old_connections()
        resp = HttpResponse("No available stream", status=503)
        resp["X-Skimmarr-Stateless-Proxy"] = "1"
        resp["Cache-Control"] = "no-cache"
        return resp

    m3u_account = selected["m3u_account"]
    m3u_profile = selected["m3u_profile"]
    final_stream_url = selected["final_stream_url"]
    selected_pid = getattr(m3u_profile, "id", None)
    selected_pid_str = str(selected_pid) if selected_pid is not None else ""

    raw_prof_name = _clean_meta_attr(m3u_profile, "name")
    selected_profile_name = str(raw_prof_name).strip() if raw_prof_name is not None else ""
    client_ip = _resolve_client_ip(request)
    raw_client_ua = str(client_ua).strip() if client_ua else ""
    if raw_client_ua and not raw_client_ua.lower().startswith("skimmarr"):
        worker_ua = f"Skimmarr Worker ({raw_client_ua})"
    else:
        worker_ua = raw_client_ua or "Skimmarr Worker"

    is_worker = mode == "worker"
    marker_key = None
    marker_created = False
    worker_session_id = None
    worker_conn_key = None
    worker_stop_keys = ()
    worker_conn_created = False
    if is_worker:
        worker_session_id = f"{STATELESS_VOD_WORKER_SESSION_PREFIX}{uuid.uuid4().hex[:16]}"
        worker_conn_key = f"vod_persistent_connection:{worker_session_id}"
        worker_stop_keys = _get_vod_stop_keys(worker_session_id)
        if redis_client is not None:
            now_init = time.time()
            worker_data = {
                "session_id": worker_session_id,
                "user_id": STATELESS_VOD_USER_ID,
                "content_uuid": str(content_id),
                "content_obj_type": str(content_type),
                "client_id": worker_session_id,
                "client_ip": str(client_ip or "Skimmarr"),
                "client_user_agent": worker_ua,
                "m3u_profile_id": selected_pid_str,
                "m3u_profile_name": selected_profile_name,
                "connection_type": "skimmarr_stateless",
                "content_length": "",
                "total_content_size": "0",
                "bytes_sent": "0",
                "position_seconds": "0",
                "last_position_update": str(now_init),
                "last_seek_byte": "0",
                "last_seek_percentage": "0.00",
                "last_seek_timestamp": "0.0",
                "created_at": str(now_init),
                "last_activity": str(now_init),
                "active_streams": "1",
            }
            try:
                _write_redis_hash(
                    redis_client,
                    worker_conn_key,
                    worker_data,
                    ttl=STATELESS_VOD_WORKER_TTL,
                )
                worker_conn_created = True
                _trigger_vod_stats_update()
            except Exception as exc:
                logger.warning(
                    f"[Skimmarr] Failed to register stateless VOD worker {worker_conn_key}: {exc}"
                )
    else:
        marker_key = f"{STATELESS_VOD_REDIS_PREFIX}{uuid.uuid4().hex}"
        if redis_client is not None and hasattr(redis_client, "setex"):
            try:
                redis_client.setex(marker_key, STATELESS_VOD_MARKER_TTL, selected_pid_str or "1")
                marker_created = True
            except Exception:
                marker_created = False

    upstream_resp = None
    released = False

    def release_once():
        nonlocal released
        if released:
            return
        released = True
        if upstream_resp is not None:
            try:
                upstream_resp.close()
            except Exception:
                pass
        if slot_reserved and selected_pid is not None and redis_client is not None and callable(release_slot):
            try:
                release_slot(selected_pid, redis_client)
            except Exception as exc:
                logger.warning(
                    f"[Skimmarr] Failed to release stateless VOD slot for profile {selected_pid}: {exc}"
                )
        if marker_created and redis_client is not None and hasattr(redis_client, "delete"):
            try:
                redis_client.delete(marker_key)
            except Exception:
                pass
        if worker_conn_created and redis_client is not None:
            try:
                if hasattr(redis_client, "delete"):
                    redis_client.delete(worker_conn_key)
                    for sk in worker_stop_keys:
                        redis_client.delete(sk)
                _trigger_vod_stats_update()
            except Exception:
                pass

    m3u_ua = None
    get_ua_fn = getattr(m3u_account, "get_user_agent_string", None)
    if callable(get_ua_fn):
        try:
            raw_ua = get_ua_fn()
            if isinstance(raw_ua, str) and raw_ua.strip():
                m3u_ua = raw_ua.strip()
        except Exception:
            m3u_ua = None

    accept_header, default_ua = _resolve_upstream_defaults(core_utils)
    upstream_headers = {
        "Accept": accept_header,
        "User-Agent": m3u_ua or (str(client_ua).strip() if client_ua else "") or default_ua,
    }
    if range_header:
        upstream_headers["Range"] = str(range_header)
    if if_none_match:
        upstream_headers["If-None-Match"] = str(if_none_match)
    if if_modified_since:
        upstream_headers["If-Modified-Since"] = str(if_modified_since)

    # Release ORM checkout before dialing upstream.
    close_old_connections()

    req_excs = getattr(requests, "exceptions", None)
    timeout_exc = getattr(req_excs, "Timeout", TimeoutError)
    request_exc = getattr(req_excs, "RequestException", OSError)

    def _error_response(msg: str, status: int):
        r = HttpResponse(msg, status=status)
        r["X-Skimmarr-Stateless-Proxy"] = "1"
        if selected_pid_str:
            r["X-Skimmarr-Profile-Id"] = selected_pid_str
        r["Cache-Control"] = "no-cache"
        return r

    _skimmarr_log(
        "verbose",
        logging.INFO,
        f"Stateless VOD {mode} {content_type}/{content_id} profile={selected_pid_str or '?'} "
        f"range={range_header or 'full'} timeout=({connect_timeout:.1f}s,{read_timeout:.1f}s) "
        f"excluded={sorted(soft_excludes)}",
        configured_level=stream_log_level,
    )

    try:
        upstream_resp = _get_http_session().get(
            final_stream_url,
            headers=upstream_headers,
            stream=True,
            timeout=(connect_timeout, read_timeout),
            allow_redirects=True,
        )
    except timeout_exc:
        release_once()
        _skimmarr_log(
            "verbose",
            logging.INFO,
            f"Stateless VOD {mode} timeout on {content_type}/{content_id} profile={selected_pid_str or '?'} range={range_header or 'full'}",
            configured_level=stream_log_level,
        )
        return _error_response("Upstream read timeout", 504)
    except request_exc as exc:
        release_once()
        if _is_timeout_exception(exc, timeout_exc):
            _skimmarr_log(
                "verbose",
                logging.INFO,
                f"Stateless VOD {mode} wrapped timeout on {content_type}/{content_id} profile={selected_pid_str or '?'} range={range_header or 'full'}",
                configured_level=stream_log_level,
            )
            return _error_response("Upstream read timeout", 504)
        _skimmarr_log(
            "verbose",
            logging.INFO,
            f"Stateless VOD {mode} upstream error on {content_type}/{content_id} profile={selected_pid_str or '?'}: {type(exc).__name__}",
            configured_level=stream_log_level,
        )
        return _error_response("Upstream connection error", 502)

    resp_status = getattr(upstream_resp, "status_code", 200)
    resp_headers = getattr(upstream_resp, "headers", {}) or {}
    req_range_len = _parse_range_length(range_header)
    raw_cl = _get_header_ci(resp_headers, "Content-Length")
    resp_cl = int(raw_cl) if raw_cl and raw_cl.isdigit() else None

    is_bounded_probe = mode == "probe" and (
        resp_status not in (200, 206)
        or (resp_cl is not None and resp_cl <= STATELESS_PROBE_MAX_BYTES)
        or (
            resp_status == 206
            and req_range_len is not None
            and req_range_len <= STATELESS_PROBE_MAX_BYTES
        )
    )
    if is_bounded_probe:
        buf = bytearray()
        try:
            if resp_status in (200, 206):
                for chunk in upstream_resp.iter_content(chunk_size=16384):
                    if not chunk:
                        continue
                    buf.extend(chunk)
                    if len(buf) >= STATELESS_PROBE_MAX_BYTES:
                        del buf[STATELESS_PROBE_MAX_BYTES:]
                        break
        except timeout_exc:
            return _error_response("Upstream read timeout", 504)
        except request_exc as exc:
            if _is_timeout_exception(exc, timeout_exc):
                return _error_response("Upstream read timeout", 504)
            return _error_response("Upstream connection error", 502)
        finally:
            release_once()

        response = HttpResponse(bytes(buf), status=resp_status)
        response.status_code = resp_status
        response["X-Skimmarr-Stateless-Proxy"] = "1"
        if selected_pid_str:
            response["X-Skimmarr-Profile-Id"] = selected_pid_str
        response["Cache-Control"] = "no-cache"
        _copy_stateless_headers(
            resp_headers,
            response,
            include_content_length=False,
        )
        if resp_status in (200, 206):
            response["Content-Length"] = str(len(buf))
        return response

    if resp_status not in (200, 206):
        release_once()
        response = HttpResponse(b"", status=resp_status)
        response.status_code = resp_status
        response["X-Skimmarr-Stateless-Proxy"] = "1"
        if selected_pid_str:
            response["X-Skimmarr-Profile-Id"] = selected_pid_str
        response["Cache-Control"] = "no-cache"
        _copy_stateless_headers(resp_headers, response, include_content_length=False)
        return response

    start_byte, total_size = _parse_stream_byte_bounds(resp_headers, range_header or "")
    if worker_conn_created and redis_client is not None and (total_size > 0 or start_byte > 0):
        now_hdr = time.time()
        init_pct = (
            min(100.0, (start_byte / total_size) * 100.0)
            if (total_size > 0 and start_byte > 0)
            else 0.0
        )
        hdr_update = {
            "total_content_size": str(total_size),
            "last_seek_byte": str(start_byte),
            "last_seek_percentage": f"{init_pct:.2f}",
            "last_activity": str(now_hdr),
        }
        if total_size > 0:
            hdr_update["content_length"] = str(total_size)
        if total_size > 0 and start_byte > 0:
            hdr_update["last_seek_timestamp"] = str(now_hdr)
        try:
            _write_redis_hash(
                redis_client,
                worker_conn_key,
                hdr_update,
                ttl=STATELESS_VOD_WORKER_TTL,
            )
        except Exception:
            pass

    def stateless_stream_iterator():
        last_refresh = time.monotonic()
        bytes_streamed = 0
        try:
            if worker_conn_created and redis_client is not None and hasattr(redis_client, "exists"):
                try:
                    if any(redis_client.exists(sk) for sk in worker_stop_keys):
                        _skimmarr_log(
                            "minimal",
                            logging.INFO,
                            f"Terminating stateless VOD worker {worker_session_id} per stop key.",
                            configured_level=stream_log_level,
                        )
                        return
                except Exception:
                    pass
            for chunk in upstream_resp.iter_content(chunk_size=65536):
                if not chunk:
                    continue
                now_m = time.monotonic()
                if worker_conn_created and redis_client is not None:
                    if now_m - last_refresh >= STATELESS_VOD_WORKER_REFRESH_INTERVAL:
                        last_refresh = now_m
                        if _poll_and_refresh_vod_redis(
                            redis_client,
                            worker_conn_key,
                            worker_stop_keys,
                            STATELESS_VOD_WORKER_TTL,
                            time.time(),
                            bytes_streamed + len(chunk),
                            start_byte,
                            total_size,
                            f"Terminating stateless VOD worker {worker_session_id} per stop key.",
                            stream_log_level,
                        ):
                            break
                elif marker_created and redis_client is not None and hasattr(redis_client, "setex"):
                    if now_m - last_refresh >= 15.0:
                        last_refresh = now_m
                        try:
                            redis_client.setex(
                                marker_key, STATELESS_VOD_MARKER_TTL, selected_pid_str or "1"
                            )
                        except Exception:
                            pass
                bytes_streamed += len(chunk)
                yield chunk
        except (timeout_exc, request_exc):
            # 0 internal retries: Skimmarr owns stall breakout, gap healing, and reconnects.
            _skimmarr_log(
                "verbose",
                logging.INFO,
                f"Stateless VOD {mode} stream ended on upstream error ({content_type}/{content_id}, profile={selected_pid_str or '?'})",
                configured_level=stream_log_level,
            )
            return
        finally:
            release_once()
            try:
                close_old_connections()
            except Exception:
                pass

    response = StreamingHttpResponse(stateless_stream_iterator(), status=resp_status)
    response.status_code = resp_status
    response["X-Accel-Buffering"] = "no"
    response["X-Skimmarr-Stateless-Proxy"] = "1"
    if selected_pid_str:
        response["X-Skimmarr-Profile-Id"] = selected_pid_str
    response["Cache-Control"] = "no-cache"
    _copy_stateless_headers(resp_headers, response, include_content_length=True)

    orig_close = getattr(response, "close", None)

    def _wrapped_close():
        release_once()
        if callable(orig_close):
            return orig_close()

    response.close = _wrapped_close
    return response


class Plugin:
    name = "Skimmarr"
    version = "1.4.5"
    description = "Intercepts Xtream Codes (XC) VOD playback requests and proxies players through Skimmarr using canonical Dispatcharr playback URLs."
    author = "bruor"
    help_url = "https://github.com/bruor/Skimmarr"

    fields = [
        {
            "id": "enabled",
            "label": "Enable Skimmarr Interceptor",
            "type": "boolean",
            "default": True,
            "help_text": "Master switch to enable or disable XC VOD proxying through Skimmarr.",
            "description": "Master switch to enable or disable XC VOD proxying through Skimmarr.",
        },
        {
            "id": "skimmarr_base_url",
            "label": "Skimmarr Base URL",
            "type": "string",
            "default": "http://skimmarr:8080",
            "placeholder": "http://skimmarr:8080",
            "help_text": "The address Dispatcharr uses to connect to Skimmarr (e.g., http://skimmarr:8080).",
            "description": "The address Dispatcharr uses to connect to Skimmarr (e.g., http://skimmarr:8080).",
        },
        {
            "id": "dispatcharr_stream_url",
            "label": "Dispatcharr Base URL",
            "type": "string",
            "default": "http://dispatcharr:9191",
            "placeholder": "https://dispatcharr.yourdomain.ca",
            "help_text": "The canonical Dispatcharr base URL passed inside the target ?url= parameter that Skimmarr uses to fetch media via /proxy/vod/... on cache misses. Setting this explicitly to match Fencerr ensures all requests use identical pathing and produce identical MD5 cache keys regardless of how a client connected.",
            "description": "The canonical Dispatcharr base URL passed inside the target ?url= parameter that Skimmarr uses to fetch media via /proxy/vod/... on cache misses. Setting this explicitly to match Fencerr ensures all requests use identical pathing and produce identical MD5 cache keys regardless of how a client connected.",
        },
        {
            "id": "prehydrate_count",
            "type": "number",
            "label": "Next Episode Prehydration Count",
            "description": "Number of upcoming sequential episodes to pass via &next_url= to Skimmarr for prehydration.",
            "help_text": "Number of upcoming sequential episodes to pass via &next_url= to Skimmarr for prehydration.",
            "default": 1,
            "min": 0,
            "step": 1,
        },
        {
            "id": "log_level",
            "type": "select",
            "label": "Plugin Log Level",
            "description": "Controls Skimmarr logging verbosity in Dispatcharr logs without changing Dispatcharr's global log level.",
            "help_text": "Minimal: errors, fallbacks, 429 rejections, stop-key kills, and startup/stop. Standard (Default): adds XC stream interceptions, next-episode prehydration, and admin actions. Verbose: logs passthrough reasons, Redis session tracking, and capacity polls at INFO level.",
            "default": "standard",
            "options": [
                {"label": "Minimal (Errors, Rejections & Lifecycle)", "value": "minimal"},
                {"label": "Standard (Default - Interceptions, Prehydration & Actions)", "value": "standard"},
                {"label": "Verbose (Passthroughs, Redis State & Capacity Polls)", "value": "verbose"},
            ],
        },
    ]

    actions = [
        {
            "id": "provider_capacity",
            "label": "Query Provider Capacity",
            "description": "Report current Dispatcharr M3U provider connection capacity metrics.",
            "button_label": "Check Capacity",
            "button_variant": "outline",
            "button_color": "blue",
        },
        {
            "id": "status_check",
            "label": "Check Hook Status",
            "description": "Verify interceptor status, active settings, and runtime method wrapping state.",
            "button_label": "Check Status",
            "button_variant": "filled",
            "button_color": "blue",
        },
        {
            "id": "ping_skimmarr",
            "label": "Ping Skimmarr",
            "description": "Test HTTP connectivity from Dispatcharr to the configured Skimmarr URL.",
            "button_label": "Ping Skimmarr",
            "button_variant": "outline",
            "button_color": "green",
        },
    ]

    def __init__(self):
        global _ACTIVE_PLUGIN_REF
        plugin_ref = weakref.ref(self)
        _ACTIVE_PLUGIN_REF = plugin_ref
        self._cached_settings = {}
        self._cleanup_state = {
            "stopped": False,
            "patched_stream_vod": None,
            "injected_views": set(),
            "plugin_ref": plugin_ref,
            "http_session": _http_session,
        }
        self._inject_hooks()
        self._finalizer = weakref.finalize(
            self, _unhook_instance, self._cleanup_state, None, "gc_unload"
        )
        self._finalizer.atexit = False
        logger.info("[Skimmarr] Plugin initialized and registered as active instance.")

    @staticmethod
    def _import_module(module_path: str):
        """Import a module via importlib so Python's import lock waits for in-flight initialization."""
        try:
            return importlib.import_module(module_path)
        except ImportError:
            return None

    @classmethod
    def _get_vod_views_module(cls):
        return cls._import_module("apps.proxy.vod_proxy.views")

    @classmethod
    def _get_vod_urls_module(cls):
        return cls._import_module("apps.proxy.vod_proxy.urls")

    @classmethod
    def _get_proxy_utils_module(cls):
        return cls._import_module("apps.proxy.utils")

    def _get_plugin_config_with_status(self):
        """
        Look up the persisted PluginConfig row from Dispatcharr's database.
        Returns (config, db_checked), where db_checked is True when PluginConfig
        was imported and queried without raising an exception.
        """
        try:
            from apps.plugins.models import PluginConfig

            if __name__.startswith("_dispatcharr_plugin_"):
                runtime_key = __name__[len("_dispatcharr_plugin_"):].split(".", 1)[0]
                config = PluginConfig.objects.filter(key=runtime_key).first()
                if config is not None:
                    return config, True

            if __name__.startswith("plugins."):
                runtime_key = __name__.split(".", 1)[1]
                config = PluginConfig.objects.filter(key=runtime_key).first()
                if config is not None:
                    return config, True

            config = PluginConfig.objects.filter(key__iexact="skimmarr").first()
            if config is not None:
                return config, True

            return PluginConfig.objects.filter(name__iexact="skimmarr").first(), True
        except Exception:
            return None, False

    def _get_plugin_config(self):
        return self._get_plugin_config_with_status()[0]

    def _inject_hooks(self):
        """
        Dynamically wraps `stream_vod` for XC VOD interception and installs
        Skimmarr's HTTP endpoints in `dispatcharr.urls`.
        """
        plugin_ref = weakref.ref(self)
        cleanup_state = self._cleanup_state
        cleanup_state["stopped"] = False
        cleanup_state["plugin_ref"] = plugin_ref

        vod_views = self._get_vod_views_module()
        url_caches_dirty = False
        if vod_views is not None:
            # Store the original unwrapped stream_vod function once
            if not hasattr(vod_views, "_skimmarr_orig_stream_vod"):
                vod_views._skimmarr_orig_stream_vod = vod_views.stream_vod

            orig_stream_vod = vod_views._skimmarr_orig_stream_vod

            @wraps(orig_stream_vod)
            def patched_stream_vod(request, content_type, content_id, *args, **kwargs):
                plugin = plugin_ref()
                if plugin is None or cleanup_state.get("stopped") or not plugin.is_dispatcharr_enabled():
                    _unhook_instance(cleanup_state, reason="auto_unhook")
                    _skimmarr_log(
                        "verbose",
                        logging.INFO,
                        f"Passthrough to Dispatcharr default stream_vod for {content_type}/{content_id} (reason=plugin disabled or removed)",
                        configured_level="minimal",
                    )
                    return orig_stream_vod(request, content_type, content_id, *args, **kwargs)

                # Check if in-plugin interceptor toggle is enabled
                if not plugin.is_enabled():
                    _skimmarr_log(
                        "verbose",
                        logging.INFO,
                        f"Passthrough to Dispatcharr default stream_vod for {content_type}/{content_id} (reason=plugin disabled)",
                    )
                    return orig_stream_vod(request, content_type, content_id, *args, **kwargs)

                # Check if incoming request is from an XC client route (/movie/ or /series/)
                req_path = getattr(request, "path", "") or ""
                is_xc_route = req_path.startswith("/movie/") or req_path.startswith("/series/")

                # Do not intercept internal Dispatcharr routes (/proxy/vod/...) for XC player redirection,
                # except opt-in stateless upstream fetches from Skimmarr workers/probes.
                if not is_xc_route:
                    if "/proxy/vod/" in req_path:
                        upstream_mode = str(
                            _extract_req_header(
                                request,
                                "X-Skimmarr-Upstream-Mode",
                                "HTTP_X_SKIMMARR_UPSTREAM_MODE",
                            )
                            or ""
                        ).strip().lower()
                        if upstream_mode in ("worker", "probe"):
                            stateless_profile_id = kwargs.get("profile_id")
                            if stateless_profile_id is None and len(args) >= 2:
                                stateless_profile_id = args[1]
                            stateless_user = kwargs.get("user")
                            if stateless_user is None and len(args) >= 3:
                                stateless_user = args[2]
                            check_network = kwargs.get("check_network", True)
                            try:
                                stateless_resp = _handle_stateless_vod_request(
                                    request,
                                    vod_views,
                                    content_type,
                                    content_id,
                                    profile_id=stateless_profile_id,
                                    user=stateless_user,
                                    check_network=check_network,
                                )
                            except Exception as exc:
                                logger.warning(
                                    f"[Skimmarr] Stateless VOD handler failed before commit ({exc}); falling back to Dispatcharr stream_vod."
                                )
                                stateless_resp = None
                            if stateless_resp is not None:
                                return stateless_resp
                    route_reason = (
                        "internal /proxy/vod/ route (loop avoidance)"
                        if "/proxy/vod/" in req_path
                        else "non-XC route"
                    )
                    _skimmarr_log(
                        "verbose",
                        logging.INFO,
                        f"Passthrough to Dispatcharr default stream_vod for {content_type}/{content_id} (reason={route_reason})",
                    )
                    return orig_stream_vod(request, content_type, content_id, *args, **kwargs)

                # Resolve user object from kwargs.get('user'), args, or request
                user = kwargs.get("user")
                if user is None:
                    if len(args) >= 3 and args[2] is not None:
                        user = args[2]
                    else:
                        for a in args:
                            if hasattr(a, "username") and not isinstance(a, type):
                                user = a
                                break
                if user is None:
                    if hasattr(request, "user") and request.user is not None:
                        user = request.user
                    elif hasattr(request, "_request") and hasattr(request._request, "user"):
                        user = request._request.user

                username = None
                if user is not None:
                    raw_name = user.get("username") if isinstance(user, Mapping) else getattr(user, "username", None)
                    if isinstance(raw_name, str) and raw_name:
                        username = raw_name

                user_id = None
                if user is not None:
                    raw_id = user.get("id") if isinstance(user, Mapping) else getattr(user, "id", None)
                    if isinstance(raw_id, (int, str, uuid.UUID)) and not isinstance(raw_id, bool):
                        user_id = raw_id

                next_urls = []
                req_method = getattr(request, "method", "GET") or "GET"
                if content_type == "episode":
                    if req_method.upper() == "HEAD":
                        _skimmarr_log(
                            "verbose",
                            logging.INFO,
                            f"Skipped episode prehydration for episode/{content_id} (method=HEAD probe)",
                        )
                    else:
                        raw_prehydrate = plugin.get_setting("prehydrate_count", 1)
                        if raw_prehydrate is None or str(raw_prehydrate).strip() == "":
                            prehydrate_cnt = 1
                        else:
                            try:
                                prehydrate_cnt = int(raw_prehydrate)
                            except (TypeError, ValueError):
                                prehydrate_cnt = 1
                        if prehydrate_cnt <= 0:
                            _skimmarr_log(
                                "verbose",
                                logging.INFO,
                                f"Skipped episode prehydration for episode/{content_id} (prehydrate_count={prehydrate_cnt})",
                            )
                        else:
                            next_urls = plugin.get_next_episode_urls(str(content_id), count=prehydrate_cnt)
                            if next_urls:
                                next_ids = ", ".join(u.rsplit("/", 1)[-1] for u in next_urls)
                                _skimmarr_log(
                                    "standard",
                                    logging.INFO,
                                    f"Queued {len(next_urls)} upcoming episode(s) for prehydration after episode/{content_id}: {next_ids}",
                                )
                            else:
                                _skimmarr_log(
                                    "verbose",
                                    logging.INFO,
                                    f"No upcoming episodes found for prehydration after episode/{content_id}",
                                )

                # Proxy mode
                try:
                    # Resolve or mint session_id
                    session_id = None
                    req_get = getattr(request, "GET", None)
                    if isinstance(req_get, Mapping):
                        raw_sess = req_get.get("session_id")
                        if isinstance(raw_sess, (str, int)) and not isinstance(raw_sess, bool) and str(raw_sess):
                            session_id = str(raw_sess)
                    if not session_id and kwargs.get("session_id"):
                        raw_sess = kwargs.get("session_id")
                        if isinstance(raw_sess, (str, int)) and not isinstance(raw_sess, bool) and str(raw_sess):
                            session_id = str(raw_sess)
                    if not session_id and len(args) >= 1 and args[0]:
                        raw_sess = args[0]
                        if isinstance(raw_sess, (str, int)) and not isinstance(raw_sess, bool) and str(raw_sess):
                            session_id = str(raw_sess)
                    if not session_id:
                        session_id = f"vod_{int(time.time() * 1000)}_{random.randint(1000, 9999)}"

                    # Enforce user stream limits in Proxy mode
                    raw_limit = getattr(user, "stream_limit", 0) if user else 0
                    stream_limit = (
                        int(raw_limit)
                        if isinstance(raw_limit, (int, float)) and not isinstance(raw_limit, bool)
                        else 0
                    )
                    if stream_limit > 0:
                        proxy_utils = plugin._get_proxy_utils_module()
                        check_limits_func = (
                            getattr(proxy_utils, "check_user_stream_limits", None)
                            if proxy_utils
                            else None
                        )
                        if check_limits_func is not None:
                            allowed = check_limits_func(user, session_id, media_id=str(content_id))
                            if not allowed:
                                _skimmarr_log(
                                    "minimal",
                                    logging.WARNING,
                                    f"User {username} exceeded stream limit via check_user_stream_limits. Returning 429.",
                                )
                                return JsonResponse(
                                    {
                                        "error": f"Stream limit exceeded ({stream_limit} concurrent streams allowed)"
                                    },
                                    status=429,
                                )
                        else:
                            get_conns_func = (
                                getattr(proxy_utils, "get_user_active_connections", None)
                                if proxy_utils
                                else None
                            )
                            active_conns = get_conns_func(user_id or username) if get_conns_func else []
                            if len(active_conns) >= stream_limit:
                                _skimmarr_log(
                                    "minimal",
                                    logging.WARNING,
                                    f"User {username} exceeded stream limit ({len(active_conns)}/{stream_limit} active). Returning 429.",
                                )
                                return JsonResponse(
                                    {
                                        "error": f"Stream limit exceeded ({stream_limit} concurrent streams allowed)"
                                    },
                                    status=429,
                                )
                        _skimmarr_log(
                            "verbose",
                            logging.INFO,
                            f"Proxy stream-limit check passed for user={username} (limit={stream_limit}, session={session_id}) on {content_type}/{content_id}",
                        )

                    client_ip = _resolve_client_ip(request)
                    forward_headers = {}
                    for hdr_name, meta_name in [
                        ("Range", "HTTP_RANGE"),
                        ("If-Range", "HTTP_IF_RANGE"),
                    ]:
                        val = _extract_req_header(request, hdr_name, meta_name)
                        if val:
                            forward_headers[hdr_name] = str(val)

                    ua_val = _extract_req_header(request, "User-Agent", "HTTP_USER_AGENT")
                    # Explicitly pass empty User-Agent when omitted so Python requests does not
                    # inject "python-requests/<version>" (Skimmarr normalizes "" to "Unknown").
                    forward_headers["User-Agent"] = str(ua_val) if ua_val else ""
                    if client_ip:
                        forward_headers["X-Forwarded-For"] = client_ip

                    upstream_url = plugin.build_skimmarr_stream_url(
                        content_type, str(content_id), username=username, next_urls=next_urls
                    )
                    range_desc = forward_headers.get("Range", "full")
                    _skimmarr_log(
                        "standard",
                        logging.INFO,
                        f"Intercepted XC {content_type} ({content_id}, user={username or 'anonymous'}, mode=proxy, session={session_id}, range={range_desc}, next_urls={len(next_urls)}) -> {upstream_url}",
                    )

                    session = _get_http_session()
                    if req_method.upper() == "HEAD":
                        upstream_resp = session.head(
                            upstream_url,
                            headers=forward_headers,
                            timeout=(10, 30),
                        )
                        try:
                            resp_status = getattr(upstream_resp, "status_code", 200)
                            resp_headers = getattr(upstream_resp, "headers", {}) or {}
                            if isinstance(resp_status, int) and resp_status >= 400:
                                _skimmarr_log(
                                    "minimal",
                                    logging.WARNING,
                                    f"Skimmarr returned HTTP {resp_status} for HEAD {content_type}/{content_id} (session={session_id}, range={range_desc})",
                                )
                            response = HttpResponse(b"", status=resp_status)
                            response.status_code = resp_status
                            response["X-Accel-Buffering"] = "no"
                            _copy_stateless_headers(resp_headers, response, include_content_length=True)
                            response["Cache-Control"] = "no-cache"
                        finally:
                            try:
                                upstream_resp.close()
                            except Exception:
                                pass
                        close_old_connections()
                        return response

                    upstream_resp = session.get(
                        upstream_url,
                        headers=forward_headers,
                        stream=True,
                        timeout=(10, 60),
                    )

                    resp_status = getattr(upstream_resp, "status_code", 200)
                    resp_headers = getattr(upstream_resp, "headers", {}) or {}
                    resp_range = _get_header_ci(resp_headers, "Content-Range")
                    resp_len = _get_header_ci(resp_headers, "Content-Length")
                    start_byte, total_size = _parse_stream_byte_bounds(resp_headers, forward_headers.get("Range", ""))
                    client_ua = (
                        forward_headers.get("User-Agent")
                        or _extract_req_header(request, "User-Agent", "HTTP_USER_AGENT")
                        or "Unknown"
                    )
                    if isinstance(resp_status, int) and resp_status >= 400:
                        _skimmarr_log(
                            "minimal",
                            logging.WARNING,
                            f"Skimmarr returned HTTP {resp_status} for {content_type}/{content_id} (session={session_id}, range={range_desc})",
                        )
                    else:
                        _skimmarr_log(
                            "verbose",
                            logging.INFO,
                            f"Skimmarr upstream response HTTP {resp_status} for {content_type}/{content_id} (session={session_id}, content_range={resp_range or 'none'}, content_length={resp_len or 'chunked'})",
                        )

                    # Connect to Redis to register VOD session state for connection tracking
                    redis_client = None
                    try:
                        from core.utils import RedisClient
                        redis_client = RedisClient.get_client()
                    except Exception:
                        pass

                    conn_key = f"vod_persistent_connection:{session_id}"
                    stop_keys = _get_vod_stop_keys(session_id)

                    if redis_client is not None and user_id is not None:
                        now_init = time.time()
                        initial_pct = (
                            min(100.0, (start_byte / total_size) * 100.0)
                            if (total_size > 0 and start_byte > 0)
                            else 0.0
                        )
                        conn_data = {
                            "user_id": str(user_id),
                            "username": str(username) if username else "",
                            "content_uuid": str(content_id),
                            "content_obj_type": str(content_type),
                            "client_id": str(session_id),
                            "client_ip": str(client_ip),
                            "client_user_agent": str(client_ua),
                            "content_length": str(total_size) if total_size > 0 else "",
                            "total_content_size": str(total_size),
                            "bytes_sent": "0",
                            "position_seconds": "0",
                            "last_position_update": str(now_init),
                            "last_seek_byte": str(start_byte),
                            "last_seek_percentage": f"{initial_pct:.2f}",
                            "last_seek_timestamp": str(now_init) if (total_size > 0 and start_byte > 0) else "0.0",
                            "created_at": str(now_init),
                            "last_activity": str(now_init),
                            "active_streams": "1",
                        }
                        try:
                            _write_redis_hash(redis_client, conn_key, conn_data, ttl=60)
                            _trigger_vod_stats_update()
                            _skimmarr_log(
                                "verbose",
                                logging.INFO,
                                f"Registered Redis VOD session {conn_key} (active_streams=1, user={username}, m3u_profile_id=none)",
                            )
                        except Exception as e:
                            _skimmarr_log("minimal", logging.WARNING, f"Error registering Redis VOD connection {conn_key}: {e}")

                    stream_log_level = _active_log_level()

                    def stream_iterator():
                        stream_started = time.time()
                        last_refresh = stream_started
                        bytes_streamed = 0
                        terminated_by_stop_key = False
                        try:
                            for chunk in upstream_resp.iter_content(chunk_size=65536):
                                if not chunk:
                                    continue
                                now = time.time()
                                if redis_client is not None and user_id is not None and now - last_refresh > 5:
                                    last_refresh = now
                                    if _poll_and_refresh_vod_redis(
                                        redis_client,
                                        conn_key,
                                        stop_keys,
                                        60,
                                        now,
                                        bytes_streamed + len(chunk),
                                        start_byte,
                                        total_size,
                                        f"Terminating VOD stream for {session_id} per stop key.",
                                        stream_log_level,
                                    ):
                                        terminated_by_stop_key = True
                                        break
                                bytes_streamed += len(chunk)
                                yield chunk
                        finally:
                            try:
                                upstream_resp.close()
                            except Exception:
                                pass
                            if redis_client is not None and user_id is not None:
                                try:
                                    if hasattr(redis_client, "delete"):
                                        redis_client.delete(conn_key)
                                        for sk in stop_keys:
                                            redis_client.delete(sk)
                                    _trigger_vod_stats_update()
                                except Exception:
                                    pass
                            _skimmarr_log(
                                "verbose",
                                logging.INFO,
                                f"Closed proxy stream {session_id} ({content_type}/{content_id}, user={username or 'anonymous'}, "
                                f"bytes={bytes_streamed}, elapsed={time.time() - stream_started:.1f}s, "
                                f"reason={'stop_key' if terminated_by_stop_key else 'eof_or_client_close'}); cleaned up Redis state",
                                configured_level=stream_log_level,
                            )
                            try:
                                close_old_connections()
                            except Exception:
                                pass

                    response = StreamingHttpResponse(
                        stream_iterator(),
                        status=upstream_resp.status_code,
                    )
                    response.status_code = upstream_resp.status_code
                    response["X-Accel-Buffering"] = "no"

                    _copy_stateless_headers(resp_headers, response, include_content_length=True)

                    response["Cache-Control"] = "no-cache"
                    close_old_connections()
                    return response
                except Exception as e:
                    logger.error(
                        f"[Skimmarr] Error proxying stream from Skimmarr: {e}. Falling back to default stream.",
                        exc_info=True,
                    )
                    return orig_stream_vod(request, content_type, content_id, *args, **kwargs)

            patched_stream_vod._is_skimmarr_patched = True
            cleanup_state["patched_stream_vod"] = patched_stream_vod
            vod_views.stream_vod = patched_stream_vod
            logger.info("[Skimmarr] stream_vod successfully wrapped for XC VOD interception.")

            vod_urls_mod = self._get_vod_urls_module()
            if vod_urls_mod is not None:
                bound_fn = getattr(vod_urls_mod, "stream_vod", None)
                if bound_fn is orig_stream_vod or getattr(bound_fn, "_is_skimmarr_patched", False) is True:
                    vod_urls_mod.stream_vod = patched_stream_vod
                    url_caches_dirty = True
                for pattern in getattr(vod_urls_mod, "urlpatterns", []) or []:
                    cb = getattr(pattern, "callback", None)
                    if (
                        getattr(pattern, "name", None) in _VOD_PROXY_STREAM_PATTERN_NAMES
                        and (cb is orig_stream_vod or getattr(cb, "_is_skimmarr_patched", False) is True)
                    ):
                        pattern.callback = patched_stream_vod
                        if hasattr(pattern, "__dict__"):
                            pattern.__dict__.pop("lookup_str", None)
                        url_caches_dirty = True
                if url_caches_dirty:
                    logger.info("[Skimmarr] vod_proxy.urls stream_vod callbacks updated for stateless upstream path.")

        # Atomically replace /plugins/skimmarr/* routes in dispatcharr.urls
        # so hot reloads across sibling workers (without stop()) refresh view callbacks
        # without a transient gap where routes disappear.
        try:
            urls_mod = self._import_module("dispatcharr.urls")
            if urls_mod is not None and hasattr(urls_mod, "urlpatterns"):
                cap_view = _make_guarded_route_view(provider_capacity_view, plugin_ref, cleanup_state)
                meta_view = _make_guarded_route_view(vod_metadata_view, plugin_ref, cleanup_state)
                cleanup_state["injected_views"] = {cap_view, meta_view}
                injected_routes = [
                    ("skimmarr_vod_metadata", "plugins/skimmarr/vod-metadata", meta_view),
                    ("skimmarr_provider_capacity", "plugins/skimmarr/provider-capacity", cap_view),
                ]
                remaining = [
                    p for p in urls_mod.urlpatterns
                    if getattr(p, "name", None) not in _INJECTED_ROUTE_NAMES
                    and not (
                        hasattr(p, "pattern")
                        and any(pat in str(p.pattern) for pat in _INJECTED_ROUTE_PATTERNS)
                    )
                ]
                new_patterns = [
                    path(route_pattern, route_view, name=route_name)
                    for route_name, route_pattern, route_view in injected_routes
                ]
                urls_mod.urlpatterns[:] = new_patterns + remaining
                for _, route_pattern, _ in injected_routes:
                    logger.info(f"[Skimmarr] Successfully installed /{route_pattern} in dispatcharr.urls.")
                url_caches_dirty = True
        except Exception as e:
            logger.warning(f"[Skimmarr] Could not inject plugin routes into dispatcharr.urls: {e}")

        if url_caches_dirty:
            _clear_url_caches()

    def stop(self, context=None):
        """
        Called by Dispatcharr's PluginManager when the plugin is disabled, reloaded, or deleted.
        Restores original functions and clears the active plugin reference.
        """
        finalizer = getattr(self, "_finalizer", None)
        if finalizer is not None:
            finalizer.detach()
        ctx_logger = context.get("logger") if isinstance(context, dict) else None
        reason = context.get("reason") if isinstance(context, dict) else None
        _unhook_instance(self._cleanup_state, ctx_logger=ctx_logger, reason=reason or "manual")

    def get_setting(self, key: str, default=None):
        """
        Retrieves a plugin setting.
        Always queries Dispatcharr's persisted PluginConfig first so settings updates
        made in the UI take effect immediately across all uWSGI worker processes.
        Falls back to in-memory `_cached_settings` (for standalone tests/overrides)
        and then `DEFAULT_SETTINGS`.
        """
        config = self._get_plugin_config()
        if config is not None and isinstance(config.settings, dict):
            val = config.settings.get(key)
            if val is not None:
                return val
            if key == "prehydrate_count":
                legacy = config.settings.get("prefetch_count")
                if legacy is not None:
                    return legacy

        if key in self._cached_settings:
            return self._cached_settings[key]
        if key == "prehydrate_count" and "prefetch_count" in self._cached_settings:
            return self._cached_settings["prefetch_count"]

        return DEFAULT_SETTINGS.get(key, default)

    def is_dispatcharr_enabled(self) -> bool:
        """
        Returns True if the plugin row exists and is enabled in Dispatcharr's PluginConfig.
        Fails closed when PluginConfig is queryable and deleted/disabled; returns True
        when PluginConfig cannot be imported (e.g. standalone unit tests).
        """
        config, db_checked = self._get_plugin_config_with_status()
        if db_checked:
            return bool(config is not None and config.enabled)
        if config is not None:
            return bool(config.enabled)
        return True

    def is_enabled(self) -> bool:
        """
        Returns True if the plugin is active both in Dispatcharr's DB model and in plugin settings.
        Fails closed when PluginConfig is queryable and the row has been deleted or disabled.
        """
        if not self.is_dispatcharr_enabled():
            return False

        val = self.get_setting("enabled", True)
        if isinstance(val, bool):
            return val
        if isinstance(val, str):
            return val.lower() in ("true", "1", "yes")
        return bool(val)

    def get_next_episode_urls(self, content_id: str, count: int = 1) -> list:
        """
        Looks up upcoming sequential episodes in the same series for prehydration.
        content_id can be episode UUID, numeric PK, or stream_id.
        """
        if count <= 0:
            return []
        urls = []
        try:
            from apps.vod.models import Episode, M3UEpisodeRelation

            cur_ep = Episode.objects.filter(uuid=content_id).first()
            if not cur_ep and str(content_id).isdigit():
                cur_ep = Episode.objects.filter(id=int(content_id)).first()
            if not cur_ep:
                rel = M3UEpisodeRelation.objects.filter(
                    stream_id=str(content_id), m3u_account__is_active=True
                ).select_related("episode").first()
                if rel:
                    cur_ep = rel.episode

            if not cur_ep:
                return []

            dp_base = str(
                self.get_setting("dispatcharr_stream_url", "http://dispatcharr:9191")
                or "http://dispatcharr:9191"
            ).strip().rstrip("/")

            season_num = cur_ep.season_number or 0
            ep_num = cur_ep.episode_number or 0

            next_eps = (
                Episode.objects.filter(series_id=cur_ep.series_id)
                .exclude(id=cur_ep.id)
                .filter(
                    Q(season_number=season_num, episode_number__gt=ep_num)
                    | Q(season_number__gt=season_num)
                )
                .order_by("season_number", "episode_number")[:count]
            )

            for ep in next_eps:
                urls.append(f"{dp_base}/proxy/vod/episode/{ep.uuid}")
        except Exception as e:
            logger.debug(f"[Skimmarr] Failed to resolve next episode URLs for {content_id}: {e}")
        return urls

    def build_skimmarr_stream_url(
        self,
        content_type: str,
        content_uuid: str,
        username: str = None,
        next_urls: list = None,
    ) -> str:
        """
        Constructs the Skimmarr upstream stream URL:
        http://{skimmarr_base}/stream?url={encoded_dispatcharr_url}[&user={username}][&next_url={encoded_next_url}...]
        matching the exact MD5 cache key format expected by Fencerr and Skimmarr.
        """
        sc_base = str(
            self.get_setting("skimmarr_base_url", "http://skimmarr:8080")
            or "http://skimmarr:8080"
        ).strip().rstrip("/")
        dp_base = str(
            self.get_setting("dispatcharr_stream_url", "http://dispatcharr:9191")
            or "http://dispatcharr:9191"
        ).strip().rstrip("/")

        # Build canonical Dispatcharr target URL
        target_url = f"{dp_base}/proxy/vod/{content_type}/{content_uuid}"

        # URL-encode the target for Skimmarr's ?url= query parameter
        escaped_target = quote(target_url, safe="")
        url = f"{sc_base}/stream?url={escaped_target}"
        if username:
            url += f"&user={quote(str(username))}"
        if next_urls:
            for nu in next_urls:
                if nu:
                    url += f"&next_url={quote(str(nu), safe='')}"
        return url

    build_skimmarr_redirect_url = build_skimmarr_stream_url

    def run(self, action: str, params: dict = None, context: dict = None) -> dict:
        """
        Handles synchronous administrative actions triggered from the Dispatcharr UI.
        """
        if context and isinstance(context.get("settings"), dict):
            self._cached_settings.update(context["settings"])

        ctx_logger = context.get("logger") if isinstance(context, dict) else None

        if action == "provider_capacity":
            content_type = (params or {}).get("content_type") if params else None
            content_id = (params or {}).get("content_id") if params else None
            res = get_provider_capacity(content_type=content_type, content_id=content_id)
            _skimmarr_log(
                "standard",
                logging.INFO if res.get("status") == "ok" else logging.WARNING,
                f"Action 'provider_capacity' completed (status={res.get('status')}): {res.get('message', '')}",
                context_logger=ctx_logger,
            )
            return res

        if action == "status_check":
            vod_views = self._get_vod_views_module()
            is_vod_hooked = bool(
                vod_views is not None
                and hasattr(vod_views, "_skimmarr_orig_stream_vod")
                and getattr(vod_views.stream_vod, "_is_skimmarr_patched", False)
            )
            vod_urls_mod = self._get_vod_urls_module()
            vod_proxy_urls_hooked = False
            if vod_urls_mod is not None:
                patterns = [
                    p for p in (getattr(vod_urls_mod, "urlpatterns", []) or [])
                    if getattr(p, "name", None) in _VOD_PROXY_STREAM_PATTERN_NAMES
                ]
                vod_proxy_urls_hooked = bool(
                    getattr(getattr(vod_urls_mod, "stream_vod", None), "_is_skimmarr_patched", False)
                    and patterns
                    and all(getattr(getattr(p, "callback", None), "_is_skimmarr_patched", False) for p in patterns)
                )

            routes_installed = False
            urls_mod = self._import_module("dispatcharr.urls")
            my_views = self._cleanup_state.get("injected_views") or set()
            if urls_mod is not None and hasattr(urls_mod, "urlpatterns") and my_views:
                installed_callbacks = {
                    getattr(p, "callback", None)
                    for p in urls_mod.urlpatterns
                    if getattr(p, "name", None) in _INJECTED_ROUTE_NAMES
                }
                routes_installed = my_views.issubset(installed_callbacks)

            sample_url = self.build_skimmarr_stream_url(
                "movie", "00000000-0000-0000-0000-000000000000"
            )
            log_level = _active_log_level()
            enabled = self.is_enabled()
            _skimmarr_log(
                "standard",
                logging.INFO,
                f"Action 'status_check': version={self.version}, enabled={enabled}, vod_hooked={is_vod_hooked}, "
                f"vod_proxy_urls_hooked={vod_proxy_urls_hooked}, routes_installed={routes_installed}, "
                f"mode=proxy, log_level={log_level}",
                context_logger=ctx_logger,
            )
            return {
                "status": "ok",
                "version": self.version,
                "is_hooked": is_vod_hooked,
                "hook_installed": is_vod_hooked,
                "vod_proxy_urls_hooked": vod_proxy_urls_hooked,
                "routes_installed": routes_installed,
                "mode": "proxy",
                "log_level": log_level,
                "is_enabled": enabled,
                "sample_url": sample_url,
                "message": (
                    f"Skimmarr v{self.version} is {'active and hooked' if (enabled and is_vod_hooked) else 'DISABLED or unhooked'} "
                    f"in proxy mode (stateless_vod_proxy={'on' if vod_proxy_urls_hooked else 'off'}, "
                    f"routes={'on' if routes_installed else 'off'}, "
                    f"log_level={log_level}). Sample stream URL: {sample_url}"
                ),
            }

        if action == "ping_skimmarr":
            sc_base = str(
                self.get_setting("skimmarr_base_url", "http://skimmarr:8080")
                or "http://skimmarr:8080"
            ).strip().rstrip("/")
            ping_url = f"{sc_base}/api/version"
            try:
                req = urllib.request.Request(ping_url, method="GET")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    code = resp.getcode()
            except urllib.error.HTTPError as e:
                # An HTTP response (e.g. 401/404) still proves HTTP reachability to Skimmarr
                code = e.code
            except Exception as e:
                _skimmarr_log(
                    "minimal",
                    logging.WARNING,
                    f"Action 'ping_skimmarr' failed for {ping_url}: {e}",
                    context_logger=ctx_logger,
                )
                return {
                    "status": "error",
                    "error": f"Skimmarr unreachable at {ping_url}: {e}",
                    "message": f"Skimmarr unreachable at {ping_url}: {e}",
                }

            _skimmarr_log(
                "standard",
                logging.INFO,
                f"Action 'ping_skimmarr' reached {sc_base} (HTTP {code}).",
                context_logger=ctx_logger,
            )
            return {
                "status": "ok",
                "message": f"Successfully reached Skimmarr at {sc_base} (HTTP {code}).",
            }

        _skimmarr_log(
            "minimal",
            logging.WARNING,
            f"Action '{action}' is unknown.",
            context_logger=ctx_logger,
        )
        return {
            "status": "error",
            "error": f"Unknown action: {action}",
            "message": f"Unknown action: {action}",
        }
