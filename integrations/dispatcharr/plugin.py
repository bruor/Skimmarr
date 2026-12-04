import importlib
import sys
import uuid
import logging
import re
import time
import random
import urllib.request
import urllib.error
from urllib.parse import quote
from functools import wraps
import requests

logger = logging.getLogger(__name__)

# Module-level pointer to the active plugin instance
ACTIVE_PLUGIN = None

# Default settings fallback
DEFAULT_SETTINGS = {
    "enabled": True,
    "delivery_mode": "proxy",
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


def _active_log_level() -> str:
    if ACTIVE_PLUGIN is not None:
        try:
            raw = ACTIVE_PLUGIN.get_setting("log_level", "standard")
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
) -> None:
    """
    Emit a `[Skimmarr]` log message governed by the plugin's `log_level` setting.

    When `log_level` is `"verbose"`, diagnostic `"verbose"` events are emitted at
    `INFO` with `[Skimmarr][verbose]` so users can inspect them in Dispatcharr's
    Log Viewer without raising Dispatcharr's global LOG_LEVEL to DEBUG.
    """
    target = context_logger or logger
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
    from django.http import HttpResponseRedirect, StreamingHttpResponse, JsonResponse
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

    class HttpResponseRedirect:
        def __init__(self, redirect_url, status=302):
            self.status_code = status
            self.url = redirect_url
            self.headers = _HeaderDict({"Location": redirect_url})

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
            if resolved and not type(resolved).__name__.startswith("MagicMock"):
                return str(resolved).strip()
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
    if meta is not None and not type(meta).__name__.startswith("MagicMock") and hasattr(meta, "get"):
        remote = meta.get("REMOTE_ADDR", "")
        if remote and not type(remote).__name__.startswith("MagicMock"):
            return str(remote).strip()

    return ""


def _decode_redis_str(val) -> str:
    """Decode a Redis string/bytes value cleanly, returning '' for None or MagicMock."""
    if val is None or type(val).__name__.startswith("MagicMock"):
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


def _is_vod_connection_active(redis_client, key) -> bool:
    """Return True unless Redis explicitly records `active_streams <= 0` (idle settle/TTL hash)."""
    if not hasattr(redis_client, "hget"):
        return True
    try:
        raw_active = redis_client.hget(key, "active_streams")
    except Exception:
        return True
    if raw_active is None or type(raw_active).__name__.startswith("MagicMock"):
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
    """Safely look up an HTTP header case-insensitively, ignoring MagicMock values."""
    if not headers or type(headers).__name__.startswith("MagicMock"):
        return ""
    if hasattr(headers, "get"):
        val = headers.get(name)
        if val is not None and not type(val).__name__.startswith("MagicMock"):
            return str(val).strip()
        val_low = headers.get(name.lower())
        if val_low is not None and not type(val_low).__name__.startswith("MagicMock"):
            return str(val_low).strip()
    if hasattr(headers, "items"):
        try:
            target = name.lower()
            for k, v in headers.items():
                if (
                    isinstance(k, str)
                    and k.lower() == target
                    and v is not None
                    and not type(v).__name__.startswith("MagicMock")
                ):
                    return str(v).strip()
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
        from apps.m3u.connection_pool import profile_connections_key
    except ImportError:
        def profile_connections_key(pid):
            return f"profile_connections:{pid}"

    try:
        raw_accounts = M3UAccount.objects.filter(is_active=True).prefetch_related("profiles")

        def is_acc_locked(a):
            val = getattr(a, "locked", False)
            if type(val).__name__.startswith("MagicMock"):
                return False
            return bool(val)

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
                if hasattr(redis_client, "hget"):
                    for chan in seen_timeshift_channels:
                        try:
                            stats_chan = chan[len("timeshift:channel:"):]
                            sess_id = stats_chan.split("_", 1)[1] if "_" in stats_chan else stats_chan
                            busy_val = _decode_redis_str(redis_client.hget(f"timeshift:pool:{sess_id}", "busy"))
                            if busy_val == "1":
                                upstream_timeshift_channels.add(chan)
                        except Exception:
                            pass

                live_streams = len(upstream_live_channels) + len(upstream_timeshift_channels)

                skipped_idle_vod = 0
                for k in _scan_redis_keys(redis_client, "vod_persistent_connection:*"):
                    if not _is_vod_connection_active(redis_client, k):
                        skipped_idle_vod += 1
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
            except Exception as le:
                logger.debug(f"[Skimmarr] Error scanning live/VOD clients: {le}")

        total_max = 0
        total_active = 0
        total_available = 0
        has_unlimited = False

        provider_list = []
        account_map = {}

        for acc in active_accounts:
            acc_profiles = []
            acc_max = 0
            acc_active = 0
            acc_available = 0
            acc_has_unlimited = False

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

                if p_max == 0:
                    p_avail = 999
                    acc_has_unlimited = True
                    has_unlimited = True
                else:
                    p_avail = max(0, p_max - p_active)
                    acc_max += p_max

                acc_active += p_active
                acc_available += p_avail

                acc_profiles.append({
                    "profile_id": pid,
                    "name": prof.name,
                    "max_streams": p_max,
                    "active_streams": p_active,
                    "available_streams": p_avail,
                })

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

            total_active += acc_active
            total_available += acc_available
            if not acc_has_unlimited:
                total_max += acc_max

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


def get_vod_metadata(items: list) -> dict:
    """Resolve movie and episode titles by UUID from Dispatcharr's VOD catalog."""
    movie_ids = []
    episode_ids = []
    seen = set()

    for raw in items or []:
        if not isinstance(raw, str) or ":" not in raw:
            continue
        c_type, raw_id = raw.split(":", 1)
        c_type = c_type.strip().lower()
        norm_id = raw_id.strip().lower()
        if c_type not in ("movie", "episode") or not norm_id:
            continue
        key = f"{c_type}:{norm_id}"
        if key in seen:
            continue
        seen.add(key)
        if c_type == "movie":
            movie_ids.append(norm_id)
        else:
            episode_ids.append(norm_id)
        if len(seen) >= 100:
            break

    resolved = {}
    if not movie_ids and not episode_ids:
        return {"status": "ok", "items": resolved}

    try:
        vod_models = importlib.import_module("apps.vod.models")
    except Exception as exc:
        _skimmarr_log("verbose", logging.WARNING, f"Could not import apps.vod.models for vod-metadata: {exc}")
        return {"status": "ok", "items": resolved}

    Movie = getattr(vod_models, "Movie", None)
    Episode = getattr(vod_models, "Episode", None)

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
            m_uuid = str(getattr(m, "uuid", "") or "").strip().lower()
            name = str(getattr(m, "name", "") or "").strip()
            if not m_uuid or not name:
                continue
            year = getattr(m, "year", None)
            title = f"{name} ({year})" if (year and f"({year})" not in name) else name
            entry = {
                "title": title,
                "media_type": "movie",
            }
            if year:
                try:
                    entry["year"] = int(year)
                except (TypeError, ValueError):
                    pass
            resolved[f"movie:{m_uuid}"] = entry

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
            ep_uuid = str(getattr(ep, "uuid", "") or "").strip().lower()
            if not ep_uuid:
                continue
            ep_name = str(getattr(ep, "name", "") or "").strip()
            series = getattr(ep, "series", None)
            series_name = str(getattr(series, "name", "") or "").strip() if series is not None else ""
            s_num = getattr(ep, "season_number", None)
            e_num = getattr(ep, "episode_number", None)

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
                continue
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
            resolved[f"episode:{ep_uuid}"] = entry

    return {"status": "ok", "items": resolved}


def vod_metadata_view(request):
    """Django view resolving batch VOD titles by movie/episode UUID."""
    raw_items = ""
    if hasattr(request, "GET") and hasattr(request.GET, "get"):
        raw_items = request.GET.get("items", "") or ""
    items = [p.strip() for p in str(raw_items).split(",") if p.strip()]
    return JsonResponse(get_vod_metadata(items), status=200)


class Plugin:
    name = "Skimmarr"
    version = "1.0.5"
    description = "Intercepts Xtream Codes (XC) VOD playback requests and redirects players to Skimmarr using canonical Dispatcharr playback URLs."
    author = "bruor"
    help_url = "https://github.com/bruor/Skimmarr"

    fields = [
        {
            "id": "enabled",
            "label": "Enable Skimmarr Interceptor",
            "type": "boolean",
            "default": True,
            "help_text": "Master switch to enable or disable XC VOD redirection to Skimmarr.",
            "description": "Master switch to enable or disable XC VOD redirection to Skimmarr.",
        },
        {
            "id": "delivery_mode",
            "type": "select",
            "label": "Delivery Mode",
            "description": "Choose delivery mode: 'Proxy' (Default) in-line streams through Dispatcharr with native stream termination and zero Nginx buffering; 'Redirect' offloads to Skimmarr with HTTP 429 gate rejection.",
            "help_text": "In Proxy mode, Dispatcharr manages the connection, supporting native 'Terminate on Limit Exceeded' to kill victim streams. In Redirect mode, streams are offloaded to Skimmarr; Dispatcharr cannot terminate external connections, so limit enforcement acts as an admission gate that rejects new streams with HTTP 429.",
            "default": "proxy",
            "options": [
                {
                    "label": "Proxy (Default - Native Connection Limits, Stream Termination & Zero Nginx Buffering)",
                    "value": "proxy",
                },
                {
                    "label": "Redirect (Direct Skimmarr Offload & HTTP 429 Abuse Gate)",
                    "value": "redirect",
                },
            ],
        },
        {
            "id": "skimmarr_base_url",
            "label": "Skimmarr Base URL",
            "type": "string",
            "default": "http://skimmarr:8080",
            "placeholder": "http://skimmarr:8080 or https://skimmarr.yourdomain.ca",
            "help_text": "In Proxy mode (Default), enter the address this container needs to use to connect to Skimmarr (e.g., http://skimmarr:8080). In Redirect mode, enter the address the player needs to use to connect to Skimmarr directly (e.g., https://skimmarr.yourdomain.ca). Note that in Redirect mode, this container must also be able to reach that address for session queries.",
            "description": "In Proxy mode, enter the address this container uses to connect to Skimmarr (e.g., http://skimmarr:8080). In Redirect mode, enter the address the player uses to connect to Skimmarr (e.g., https://skimmarr.yourdomain.ca).",
        },
        {
            "id": "dispatcharr_stream_url",
            "label": "Dispatcharr Base URL",
            "type": "string",
            "default": "http://dispatcharr:9191",
            "placeholder": "https://dispatcharr.yourdomain.ca",
            "help_text": "The canonical Dispatcharr base URL passed inside the target ?url= parameter that Skimmarr uses to fetch media via /proxy/vod/... on cache misses. Setting this explicitly to match dp2strm ensures all requests use identical pathing and produce identical MD5 cache keys regardless of how a client connected.",
            "description": "The canonical Dispatcharr base URL passed inside the target ?url= parameter that Skimmarr uses to fetch media via /proxy/vod/... on cache misses. Setting this explicitly to match dp2strm ensures all requests use identical pathing and produce identical MD5 cache keys regardless of how a client connected.",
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
            "help_text": "Minimal: errors, fallbacks, 429 rejections, stop-key kills, and startup/stop. Standard (Default): adds XC stream interceptions, next-episode prehydration, and admin actions. Verbose: logs passthrough reasons, Redis session tracking, limit-hook merges, and capacity polls at INFO level.",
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
        global ACTIVE_PLUGIN
        ACTIVE_PLUGIN = self
        self._cached_settings = {}
        self._user_cache = {}
        self._sessions_cache = {}
        self._inject_hooks()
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
    def _get_proxy_utils_module(cls):
        return cls._import_module("apps.proxy.utils")

    def resolve_username(self, user_id):
        """Resolves username for a given user or user_id."""
        if user_id is None or type(user_id).__name__.startswith("MagicMock"):
            return None
        if hasattr(user_id, "username"):
            raw = getattr(user_id, "username", None)
            if raw and not type(raw).__name__.startswith("MagicMock"):
                return str(raw)
        if user_id in self._user_cache:
            return self._user_cache[user_id]
        try:
            from apps.accounts.models import User
            u = User.objects.filter(id=user_id).first()
            if u and hasattr(u, "username"):
                uname = str(u.username)
                self._user_cache[user_id] = uname
                return uname
        except Exception:
            pass
        if isinstance(user_id, str):
            return user_id
        return str(user_id)

    def get_skimmarr_sessions(self, username: str) -> list:
        """
        Queries Skimmarr GET /api/sessions?user={username} with a 2-second in-memory cache.
        """
        if not username:
            return []
        now = time.time()
        cached = self._sessions_cache.get(username)
        if cached is not None:
            ts, data = cached
            if now - ts < 2.0:
                return data

        sc_base = str(
            self.get_setting("skimmarr_base_url", "http://skimmarr:8080")
            or "http://skimmarr:8080"
        ).strip().rstrip("/")
        url = f"{sc_base}/api/sessions?user={quote(str(username))}"
        try:
            resp = requests.get(url, timeout=2)
            if resp.status_code == 200:
                raw_data = resp.json()
                if isinstance(raw_data, dict):
                    data = raw_data.get("sessions", [])
                    if not isinstance(data, list):
                        data = []
                elif isinstance(raw_data, list):
                    data = raw_data
                else:
                    data = []
                self._sessions_cache[username] = (now, data)
                return data
            else:
                logger.warning(
                    f"[Skimmarr] Skimmarr /api/sessions returned HTTP {resp.status_code} for user {username}"
                )
                return []
        except Exception as e:
            logger.warning(
                f"[Skimmarr] Error querying Skimmarr sessions for user {username}: {e}"
            )
            if cached is not None:
                return cached[1]
            return []

    def _get_plugin_config(self):
        """
        Look up the persisted PluginConfig row from Dispatcharr's database.
        Matches by module key (if loaded as `_dispatcharr_plugin_<key>.plugin` or `plugins.<key>`),
        `key='skimmarr'`, or `name='Skimmarr'`.
        """
        try:
            from apps.plugins.models import PluginConfig

            if __name__.startswith("_dispatcharr_plugin_"):
                runtime_key = __name__[len("_dispatcharr_plugin_"):].split(".", 1)[0]
                config = PluginConfig.objects.filter(key=runtime_key).first()
                if config is not None:
                    return config

            if __name__.startswith("plugins."):
                runtime_key = __name__.split(".", 1)[1]
                config = PluginConfig.objects.filter(key=runtime_key).first()
                if config is not None:
                    return config

            config = PluginConfig.objects.filter(key__iexact="skimmarr").first()
            if config is not None:
                return config

            return PluginConfig.objects.filter(name__iexact="skimmarr").first()
        except Exception:
            return None

    def _inject_hooks(self):
        """
        Dynamically wraps `stream_vod` and `get_user_active_connections`.
        """
        vod_views = self._get_vod_views_module()
        if vod_views is not None:
            # Store the original unwrapped stream_vod function once
            if not hasattr(vod_views, "_skimmarr_orig_stream_vod"):
                vod_views._skimmarr_orig_stream_vod = vod_views.stream_vod

            orig_stream_vod = vod_views._skimmarr_orig_stream_vod

            @wraps(orig_stream_vod)
            def patched_stream_vod(request, content_type, content_id, *args, **kwargs):
                # Check if active plugin instance is enabled
                if not ACTIVE_PLUGIN or not ACTIVE_PLUGIN.is_enabled():
                    _skimmarr_log(
                        "verbose",
                        logging.INFO,
                        f"Passthrough to Dispatcharr default stream_vod for {content_type}/{content_id} (reason=plugin disabled)",
                    )
                    return orig_stream_vod(request, content_type, content_id, *args, **kwargs)

                # Check if incoming request is from an XC client route (/movie/ or /series/)
                req_path = getattr(request, "path", "") or ""
                is_xc_route = req_path.startswith("/movie/") or req_path.startswith("/series/")

                # Do not intercept internal Dispatcharr routes (/proxy/vod/...) or non-XC requests
                if not is_xc_route:
                    route_reason = (
                        "internal /proxy/vod/ route (loop avoidance)"
                        if req_path.startswith("/proxy/vod/")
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
                        # If Django request, verify authenticated user or not MagicMock
                        u = request.user
                        if not isinstance(u, type(None)):
                            user = u
                    elif hasattr(request, "_request") and hasattr(request._request, "user"):
                        user = request._request.user

                username = None
                if user is not None:
                    raw_name = None
                    if hasattr(user, "username"):
                        raw_name = getattr(user, "username", None)
                    elif isinstance(user, dict):
                        raw_name = user.get("username")
                    if raw_name is not None and not type(raw_name).__name__.startswith("MagicMock"):
                        username = str(raw_name)

                user_id = None
                if user is not None:
                    raw_id = getattr(user, "id", None) if not isinstance(user, dict) else user.get("id")
                    if raw_id is not None and not type(raw_id).__name__.startswith("MagicMock"):
                        user_id = raw_id

                if user_id is not None and username:
                    ACTIVE_PLUGIN._user_cache[user_id] = username

                delivery_mode = ACTIVE_PLUGIN.get_setting("delivery_mode", "proxy")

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
                        prehydrate_cnt = int(ACTIVE_PLUGIN.get_setting("prehydrate_count", 1) or 1)
                        if prehydrate_cnt <= 0:
                            _skimmarr_log(
                                "verbose",
                                logging.INFO,
                                f"Skipped episode prehydration for episode/{content_id} (prehydrate_count={prehydrate_cnt})",
                            )
                        else:
                            next_urls = ACTIVE_PLUGIN.get_next_episode_urls(str(content_id), count=prehydrate_cnt)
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

                if delivery_mode == "redirect":
                    try:
                        raw_limit = getattr(user, "stream_limit", 0) if user else 0
                        stream_limit = (
                            int(raw_limit)
                            if (isinstance(raw_limit, (int, float)) and not type(raw_limit).__name__.startswith("MagicMock"))
                            else 0
                        )
                        if stream_limit > 0:
                            proxy_utils = ACTIVE_PLUGIN._get_proxy_utils_module()
                            get_conns_func = (
                                getattr(proxy_utils, "get_user_active_connections", None)
                                if proxy_utils
                                else None
                            )
                            lookup_id = user_id or username
                            if get_conns_func is not None:
                                active_conns = get_conns_func(lookup_id)
                            else:
                                active_conns = []
                                if username:
                                    sc_sessions = ACTIVE_PLUGIN.get_skimmarr_sessions(username)
                                    for s in sc_sessions:
                                        active_conns.append({
                                            "media_id": s["key"],
                                            "client_id": s["id"],
                                            "connected_at": time.time(),
                                            "type": "vod",
                                        })

                            if len(active_conns) >= stream_limit:
                                _skimmarr_log(
                                    "minimal",
                                    logging.WARNING,
                                    f"User {username} exceeded stream limit ({stream_limit} allowed, {len(active_conns)} active). Returning 429.",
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
                                f"Redirect stream-limit check passed for user={username} ({len(active_conns)}/{stream_limit} active) on {content_type}/{content_id}",
                            )

                        redirect_url = ACTIVE_PLUGIN.build_skimmarr_redirect_url(
                            content_type, str(content_id), username=username, next_urls=next_urls
                        )
                        _skimmarr_log(
                            "standard",
                            logging.INFO,
                            f"Intercepted XC {content_type} ({content_id}, user={username or 'anonymous'}, mode=redirect, next_urls={len(next_urls)}) -> {redirect_url}",
                        )
                        close_old_connections()
                        return HttpResponseRedirect(redirect_url, status=302)
                    except Exception as e:
                        _skimmarr_log(
                            "minimal",
                            logging.ERROR,
                            f"Error generating Skimmarr redirect: {e}. Falling back to default stream.",
                            exc_info=True,
                        )
                        return orig_stream_vod(request, content_type, content_id, *args, **kwargs)

                # Default to Proxy mode
                try:
                    # Resolve or mint session_id
                    session_id = None
                    if hasattr(request, "GET") and not type(request.GET).__name__.startswith("MagicMock"):
                        if hasattr(request.GET, "get"):
                            raw_sess = request.GET.get("session_id")
                            if raw_sess and not type(raw_sess).__name__.startswith("MagicMock"):
                                session_id = str(raw_sess)
                    if not session_id and kwargs.get("session_id"):
                        raw_sess = kwargs.get("session_id")
                        if raw_sess and not type(raw_sess).__name__.startswith("MagicMock"):
                            session_id = str(raw_sess)
                    if not session_id and len(args) >= 1 and args[0]:
                        raw_sess = args[0]
                        if (
                            isinstance(raw_sess, (str, int))
                            and not isinstance(raw_sess, bool)
                            and not type(raw_sess).__name__.startswith("MagicMock")
                        ):
                            session_id = str(raw_sess)
                    if not session_id:
                        session_id = f"vod_{int(time.time() * 1000)}_{random.randint(1000, 9999)}"

                    # Enforce user stream limits in Proxy mode
                    raw_limit = getattr(user, "stream_limit", 0) if user else 0
                    stream_limit = (
                        int(raw_limit)
                        if (isinstance(raw_limit, (int, float)) and not type(raw_limit).__name__.startswith("MagicMock"))
                        else 0
                    )
                    if stream_limit > 0:
                        proxy_utils = ACTIVE_PLUGIN._get_proxy_utils_module()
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

                    forward_headers = {}
                    for hdr_name, meta_name in [
                        ("Range", "HTTP_RANGE"),
                        ("If-Range", "HTTP_IF_RANGE"),
                        ("User-Agent", "HTTP_USER_AGENT"),
                    ]:
                        val = _extract_req_header(request, hdr_name, meta_name)
                        if val:
                            forward_headers[hdr_name] = str(val)

                    upstream_url = ACTIVE_PLUGIN.build_skimmarr_redirect_url(
                        content_type, str(content_id), username=username, next_urls=next_urls
                    )
                    range_desc = forward_headers.get("Range", "full")
                    _skimmarr_log(
                        "standard",
                        logging.INFO,
                        f"Intercepted XC {content_type} ({content_id}, user={username or 'anonymous'}, mode=proxy, session={session_id}, range={range_desc}, next_urls={len(next_urls)}) -> {upstream_url}",
                    )

                    upstream_resp = requests.get(
                        upstream_url,
                        headers=forward_headers,
                        stream=True,
                        timeout=10,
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
                    client_ip = _resolve_client_ip(request)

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
                                    try:
                                        if hasattr(redis_client, "exists") and any(redis_client.exists(sk) for sk in stop_keys):
                                            terminated_by_stop_key = True
                                            _skimmarr_log("minimal", logging.INFO, f"Terminating VOD stream for {session_id} per stop key.")
                                            break
                                        current_bytes_sent = bytes_streamed + len(chunk)
                                        progress_update = {
                                            "last_activity": str(now),
                                            "bytes_sent": str(current_bytes_sent),
                                            "last_position_update": str(now),
                                        }
                                        if total_size > 0:
                                            current_byte = min(start_byte + current_bytes_sent, total_size)
                                            pct = min(100.0, (current_byte / total_size) * 100.0)
                                            progress_update["total_content_size"] = str(total_size)
                                            progress_update["last_seek_byte"] = str(current_byte)
                                            progress_update["last_seek_percentage"] = f"{pct:.2f}"
                                            progress_update["last_seek_timestamp"] = str(now)
                                        _write_redis_hash(redis_client, conn_key, progress_update, ttl=60)
                                        _trigger_vod_stats_update()
                                    except Exception:
                                        pass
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
                            )

                    response = StreamingHttpResponse(
                        stream_iterator(),
                        status=upstream_resp.status_code,
                    )
                    response.status_code = upstream_resp.status_code
                    response["X-Accel-Buffering"] = "no"

                    for hdr in ("Content-Type", "Content-Range", "Content-Length", "Accept-Ranges"):
                        if hdr in upstream_resp.headers:
                            response[hdr] = upstream_resp.headers[hdr]

                    response["Cache-Control"] = "no-cache"
                    response["Connection"] = "keep-alive"
                    close_old_connections()
                    return response
                except Exception as e:
                    logger.error(
                        f"[Skimmarr] Error proxying stream from Skimmarr: {e}. Falling back to default stream.",
                        exc_info=True,
                    )
                    return orig_stream_vod(request, content_type, content_id, *args, **kwargs)

            patched_stream_vod._is_skimmarr_patched = True
            vod_views.stream_vod = patched_stream_vod
            logger.info("[Skimmarr] stream_vod successfully wrapped for XC VOD interception.")

        proxy_utils = self._get_proxy_utils_module()
        if proxy_utils is not None:
            if not hasattr(proxy_utils, "_skimmarr_orig_get_user_active_connections"):
                proxy_utils._skimmarr_orig_get_user_active_connections = proxy_utils.get_user_active_connections

            orig_get_conns = proxy_utils._skimmarr_orig_get_user_active_connections

            @wraps(orig_get_conns)
            def patched_get_user_active_connections(user_id=None, *args, **kwargs):
                conns = orig_get_conns(user_id, *args, **kwargs)
                connections = list(conns) if conns is not None else []

                if not ACTIVE_PLUGIN or not ACTIVE_PLUGIN.is_enabled():
                    return connections

                delivery_mode = ACTIVE_PLUGIN.get_setting("delivery_mode", "proxy")
                if delivery_mode == "redirect" and user_id:
                    username = ACTIVE_PLUGIN.resolve_username(user_id)
                    if username:
                        sc_sessions = ACTIVE_PLUGIN.get_skimmarr_sessions(username)
                        for s in sc_sessions:
                            connections.append({
                                "media_id": s["key"],
                                "client_id": s["id"],
                                "connected_at": time.time(),
                                "type": "vod",
                            })
                        if sc_sessions:
                            _skimmarr_log(
                                "verbose",
                                logging.INFO,
                                f"Augmented get_user_active_connections for user={username} (user_id={user_id}): "
                                f"+{len(sc_sessions)} Skimmarr session(s) (total={len(connections)})",
                            )

                return connections

            patched_get_user_active_connections._is_skimmarr_patched = True
            proxy_utils.get_user_active_connections = patched_get_user_active_connections

            for mod_name in ("apps.output.views", "apps.timeshift.views"):
                if mod_name not in sys.modules:
                    continue
                mod = self._import_module(mod_name)
                if mod is not None and hasattr(mod, "get_user_active_connections"):
                    if not hasattr(mod, "_skimmarr_orig_get_user_active_connections"):
                        mod._skimmarr_orig_get_user_active_connections = mod.get_user_active_connections
                    mod.get_user_active_connections = patched_get_user_active_connections

            logger.info("[Skimmarr] get_user_active_connections successfully wrapped.")

        # Dynamically inject /plugins/skimmarr/* routes into dispatcharr.urls
        try:
            urls_mod = self._import_module("dispatcharr.urls")
            if urls_mod is not None and hasattr(urls_mod, "urlpatterns"):
                injected_routes = [
                    ("skimmarr_provider_capacity", "plugins/skimmarr/provider-capacity", provider_capacity_view),
                    ("skimmarr_vod_metadata", "plugins/skimmarr/vod-metadata", vod_metadata_view),
                ]
                for route_name, route_pattern, route_view in injected_routes:
                    already_installed = any(
                        getattr(p, "name", None) == route_name
                        or (hasattr(p, "pattern") and route_pattern in str(p.pattern))
                        for p in urls_mod.urlpatterns
                    )
                    if not already_installed:
                        urls_mod.urlpatterns.insert(
                            0,
                            path(route_pattern, route_view, name=route_name),
                        )
                        logger.info(f"[Skimmarr] Successfully inserted /{route_pattern} into dispatcharr.urls.")
        except Exception as e:
            logger.warning(f"[Skimmarr] Could not inject plugin routes into dispatcharr.urls: {e}")

    def stop(self, context=None):
        """
        Called by Dispatcharr's PluginManager when the plugin is disabled, reloaded, or deleted.
        Restores original functions and clears the active plugin reference.
        """
        global ACTIVE_PLUGIN
        ctx_logger = context.get("logger") if isinstance(context, dict) else None
        vod_views = self._get_vod_views_module()
        if vod_views is not None and hasattr(vod_views, "_skimmarr_orig_stream_vod"):
            vod_views.stream_vod = vod_views._skimmarr_orig_stream_vod
            delattr(vod_views, "_skimmarr_orig_stream_vod")
            _skimmarr_log("minimal", logging.INFO, "Restored original stream_vod function.", context_logger=ctx_logger)

        proxy_utils = self._get_proxy_utils_module()
        orig_conns = None
        if proxy_utils is not None and hasattr(proxy_utils, "_skimmarr_orig_get_user_active_connections"):
            orig_conns = proxy_utils._skimmarr_orig_get_user_active_connections
            proxy_utils.get_user_active_connections = orig_conns
            delattr(proxy_utils, "_skimmarr_orig_get_user_active_connections")
            _skimmarr_log("minimal", logging.INFO, "Restored original get_user_active_connections function.", context_logger=ctx_logger)

        for mod_name in ("apps.output.views", "apps.timeshift.views"):
            mod = sys.modules.get(mod_name)
            if mod is not None:
                if hasattr(mod, "_skimmarr_orig_get_user_active_connections"):
                    mod.get_user_active_connections = mod._skimmarr_orig_get_user_active_connections
                    delattr(mod, "_skimmarr_orig_get_user_active_connections")
                elif orig_conns is not None and getattr(getattr(mod, "get_user_active_connections", None), "_is_skimmarr_patched", False):
                    mod.get_user_active_connections = orig_conns

        # Clean up injected plugin routes in place so cached URLResolver lists see the removal
        try:
            urls_mod = sys.modules.get("dispatcharr.urls")
            if urls_mod is not None and hasattr(urls_mod, "urlpatterns"):
                urls_mod.urlpatterns[:] = [
                    p for p in urls_mod.urlpatterns
                    if getattr(p, "name", None) not in ("skimmarr_provider_capacity", "skimmarr_vod_metadata")
                    and not (
                        hasattr(p, "pattern")
                        and (
                            "plugins/skimmarr/provider-capacity" in str(p.pattern)
                            or "plugins/skimmarr/vod-metadata" in str(p.pattern)
                        )
                    )
                ]
                _skimmarr_log("minimal", logging.INFO, "Removed Skimmarr plugin routes from dispatcharr.urls.", context_logger=ctx_logger)
        except Exception:
            pass

        reason = context.get("reason") if isinstance(context, dict) else None
        _skimmarr_log("minimal", logging.INFO, f"Plugin stopped (reason={reason or 'manual'}).", context_logger=ctx_logger)
        if ACTIVE_PLUGIN is self:
            ACTIVE_PLUGIN = None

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

    def is_enabled(self) -> bool:
        """
        Returns True if the plugin is active both in Dispatcharr's DB model and in plugin settings.
        """
        config = self._get_plugin_config()
        if config is not None and not config.enabled:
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

    def build_skimmarr_redirect_url(
        self,
        content_type: str,
        content_uuid: str,
        username: str = None,
        next_urls: list = None,
    ) -> str:
        """
        Constructs the Skimmarr redirect URL:
        http://{skimmarr_base}/stream?url={encoded_dispatcharr_url}[&user={username}][&next_url={encoded_next_url}...]
        matching the exact MD5 cache key format expected by dp2strm and Skimmarr.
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
            proxy_utils = self._get_proxy_utils_module()
            is_utils_hooked = bool(
                proxy_utils is not None
                and hasattr(proxy_utils, "_skimmarr_orig_get_user_active_connections")
                and getattr(
                    proxy_utils.get_user_active_connections, "_is_skimmarr_patched", False
                )
            )

            sample_url = self.build_skimmarr_redirect_url(
                "movie", "00000000-0000-0000-0000-000000000000"
            )
            delivery_mode = self.get_setting("delivery_mode", "proxy")
            log_level = _active_log_level()
            enabled = self.is_enabled()
            _skimmarr_log(
                "standard",
                logging.INFO,
                f"Action 'status_check': enabled={enabled}, vod_hooked={is_vod_hooked}, "
                f"connections_hooked={is_utils_hooked}, mode={delivery_mode}, log_level={log_level}",
                context_logger=ctx_logger,
            )
            return {
                "status": "ok",
                "is_hooked": is_vod_hooked,
                "hook_installed": is_vod_hooked,
                "connections_hooked": is_utils_hooked,
                "delivery_mode": delivery_mode,
                "log_level": log_level,
                "is_enabled": enabled,
                "sample_redirect": sample_url,
                "message": (
                    f"Skimmarr is {'active and hooked' if (enabled and is_vod_hooked) else 'DISABLED or unhooked'} "
                    f"in {delivery_mode} mode (log_level={log_level}). Sample redirect: {sample_url}"
                ),
            }

        if action == "ping_skimmarr":
            sc_base = str(
                self.get_setting("skimmarr_base_url", "http://skimmarr:8080")
                or "http://skimmarr:8080"
            ).strip().rstrip("/")
            ping_url = f"{sc_base}/"
            try:
                req = urllib.request.Request(ping_url, method="GET")
                with urllib.request.urlopen(req, timeout=5) as resp:
                    code = resp.getcode()
            except urllib.error.HTTPError as e:
                # Skimmarr root returns 404/400 when no route matches /, which proves HTTP reachability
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
