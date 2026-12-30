import sys
import unittest
from unittest.mock import MagicMock, patch, ANY
import types
import hashlib
import json
import time
from urllib.parse import urlparse, unquote

try:
    import requests  # noqa: F401
except ModuleNotFoundError:
    _mock_requests = types.ModuleType("requests")
    _mock_requests.get = MagicMock()
    _mock_requests.head = MagicMock()

    def _mock_session_factory():
        sess = MagicMock()
        sess.get = MagicMock()
        sess.head = MagicMock()
        sess.mount = MagicMock()
        return sess

    _mock_requests.Session = _mock_session_factory
    sys.modules["requests"] = _mock_requests


class TestSkimmarrPlugin(unittest.TestCase):
    def setUp(self):
        # Create mock apps.proxy.vod_proxy.views module if not present
        if "apps.proxy.vod_proxy.views" not in sys.modules:
            mock_vod_views = types.ModuleType("apps.proxy.vod_proxy.views")
            self.orig_stream_vod_mock = MagicMock(return_value="ORIGINAL_STREAM_CALLED")
            mock_vod_views.stream_vod = self.orig_stream_vod_mock
            sys.modules["apps.proxy.vod_proxy.views"] = mock_vod_views
        else:
            mock_vod_views = sys.modules["apps.proxy.vod_proxy.views"]
            self.orig_stream_vod_mock = MagicMock(return_value="ORIGINAL_STREAM_CALLED")
            mock_vod_views.stream_vod = self.orig_stream_vod_mock
            if hasattr(mock_vod_views, "_skimmarr_orig_stream_vod"):
                delattr(mock_vod_views, "_skimmarr_orig_stream_vod")

        # Create mock apps.proxy.utils module if not present
        if "apps.proxy.utils" not in sys.modules:
            mock_proxy_utils = types.ModuleType("apps.proxy.utils")
            self.orig_get_user_active_conns_mock = MagicMock(return_value=[])
            mock_proxy_utils.get_user_active_connections = self.orig_get_user_active_conns_mock
            sys.modules["apps.proxy.utils"] = mock_proxy_utils
        else:
            mock_proxy_utils = sys.modules["apps.proxy.utils"]
            self.orig_get_user_active_conns_mock = MagicMock(return_value=[])
            mock_proxy_utils.get_user_active_connections = self.orig_get_user_active_conns_mock
            if hasattr(mock_proxy_utils, "_skimmarr_orig_get_user_active_connections"):
                delattr(mock_proxy_utils, "_skimmarr_orig_get_user_active_connections")

        # Clean up any mocked apps.plugins.models between tests
        sys.modules.pop("apps.plugins.models", None)

        # Import plugin
        import plugin
        self.plugin_mod = plugin
        self.plugin = plugin.Plugin()

    def tearDown(self):
        # Restore original stream_vod in views module
        if "apps.proxy.vod_proxy.views" in sys.modules:
            mock_vod_views = sys.modules["apps.proxy.vod_proxy.views"]
            if hasattr(mock_vod_views, "_skimmarr_orig_stream_vod"):
                mock_vod_views.stream_vod = mock_vod_views._skimmarr_orig_stream_vod
                delattr(mock_vod_views, "_skimmarr_orig_stream_vod")
        # Restore original get_user_active_connections in utils module
        if "apps.proxy.utils" in sys.modules:
            mock_proxy_utils = sys.modules["apps.proxy.utils"]
            mock_proxy_utils.get_user_active_connections = self.orig_get_user_active_conns_mock
        sys.modules.pop("apps.plugins.models", None)

    def test_hook_injection(self):
        """Verify stream_vod is wrapped and get_user_active_connections is NOT monkey-patched."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        proxy_utils = sys.modules["apps.proxy.utils"]
        self.assertTrue(hasattr(vod_views, "_skimmarr_orig_stream_vod"))
        self.assertNotEqual(vod_views.stream_vod, self.orig_stream_vod_mock)
        self.assertFalse(hasattr(proxy_utils, "_skimmarr_orig_get_user_active_connections"))
        self.assertIs(proxy_utils.get_user_active_connections, self.orig_get_user_active_conns_mock)

    def test_xc_series_episode_proxying(self):
        """Verify XC episode requests are intercepted and proxied through Skimmarr."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/series/testuser/testpass/555.mkv"
        req.headers = {"User-Agent": "Roku/DVP-12.5"}
        req.META = {"REMOTE_ADDR": "198.51.100.25"}
        req.GET = {}
        req.user = None

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "https://dp.domain.ca",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/x-matroska"}
        mock_upstream.iter_content.return_value = [b"mkvbytes"]

        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            resp = vod_views.stream_vod(req, "episode", "ep-uuid-456")
            chunks = list(resp.streaming_content)

        self.orig_stream_vod_mock.assert_not_called()
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(chunks, [b"mkvbytes"])
        call_url = mock_get.call_args[0][0]
        extracted_url = unquote(call_url.split("url=")[1])
        self.assertEqual(extracted_url, "https://dp.domain.ca/proxy/vod/episode/ep-uuid-456")

    def test_xc_series_episode_head_request_skips_prehydration(self):
        """Verify XC episode HEAD requests do not query or append next_urls for prehydration."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/series/testuser/testpass/555.mkv"
        req.method = "HEAD"
        req.headers = {}
        req.META = {}
        req.user = None

        self.plugin._cached_settings = {
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "https://dp.domain.ca",
            "prehydrate_count": 2,
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {
            "Content-Type": "video/x-matroska",
            "Content-Length": "12345",
            "ETag": '"ep-etag"',
            "Last-Modified": "Wed, 21 Oct 2015 07:28:00 GMT",
        }

        mock_redis = MagicMock()
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {"core.utils": mock_core_utils}), \
             patch.object(self.plugin, "get_next_episode_urls", return_value=["http://dp/next1", "http://dp/next2"]) as mock_next, \
             patch.object(self.plugin_mod._http_session, "head", return_value=mock_upstream) as mock_head, \
             patch.object(self.plugin_mod._http_session, "get") as mock_get:
            resp = vod_views.stream_vod(req, "episode", "ep-uuid-456")
            mock_next.assert_not_called()

        mock_head.assert_called_once()
        mock_get.assert_not_called()
        mock_upstream.close.assert_called_once()
        mock_redis.hset.assert_not_called()
        mock_redis.hmset.assert_not_called()
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.content, b"")
        self.assertEqual(resp["Content-Type"], "video/x-matroska")
        self.assertEqual(resp["Content-Length"], "12345")
        self.assertEqual(resp["ETag"], '"ep-etag"')
        self.assertEqual(resp["Last-Modified"], "Wed, 21 Oct 2015 07:28:00 GMT")
        self.assertNotIn("Connection", resp)
        call_url = mock_head.call_args[0][0]
        self.assertNotIn("next_url", call_url)
        self.assertIn("url=", call_url)

    def test_proxy_mode_streaming_response(self):
        """Verify proxy mode in-line streaming with Range headers, status 206, and X-Accel-Buffering: no."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/testuser/testpass/101.mp4"
        req.headers = {
            "Range": "bytes=100-200",
            "If-Range": "etag-999",
            "User-Agent": "VLC/3.0.18",
        }
        req.META = {}
        req.user = None

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 206
        mock_upstream.headers = {
            "Content-Type": "video/mp4",
            "Content-Range": "bytes 100-200/5000",
            "Content-Length": "101",
            "Accept-Ranges": "bytes",
            "ETag": '"movie-etag-1"',
            "Last-Modified": "Wed, 21 Oct 2015 07:28:00 GMT",
        }
        mock_upstream.iter_content.return_value = [b"chunk1", b"chunk2"]

        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-999")

            self.orig_stream_vod_mock.assert_not_called()
            mock_get.assert_called_once()
            call_url = mock_get.call_args[0][0]
            call_kwargs = mock_get.call_args[1]

            # Upstream URL check
            self.assertTrue(call_url.startswith("http://skimmarr:8080/stream?url="))
            extracted_url = unquote(call_url.split("url=")[1])
            self.assertEqual(extracted_url, "http://dispatcharr:9191/proxy/vod/movie/movie-uuid-999")

            # Forwarded headers check
            self.assertEqual(call_kwargs["headers"].get("Range"), "bytes=100-200")
            self.assertEqual(call_kwargs["headers"].get("If-Range"), "etag-999")
            self.assertEqual(call_kwargs["headers"].get("User-Agent"), "VLC/3.0.18")
            self.assertTrue(call_kwargs.get("stream"))
            self.assertEqual(call_kwargs.get("timeout"), (10, 60))

            # Response verification
            self.assertEqual(resp.status_code, 206)
            self.assertEqual(resp["X-Accel-Buffering"], "no")
            self.assertEqual(resp["Content-Type"], "video/mp4")
            self.assertEqual(resp["Content-Range"], "bytes 100-200/5000")
            self.assertEqual(resp["Content-Length"], "101")
            self.assertEqual(resp["Accept-Ranges"], "bytes")
            self.assertEqual(resp["ETag"], '"movie-etag-1"')
            self.assertEqual(resp["Last-Modified"], "Wed, 21 Oct 2015 07:28:00 GMT")
            self.assertEqual(resp["Cache-Control"], "no-cache")
            self.assertNotIn("Connection", resp)

            # Verify chunk streaming and close
            chunks = list(resp.streaming_content)
            self.assertEqual(chunks, [b"chunk1", b"chunk2"])
            mock_upstream.close.assert_called_once()

    def test_proxy_mode_redis_connection_lifecycle(self):
        """Verify proxy mode registers VOD connection in Redis and cleans it up upon completion."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/admin/testpass/101.mp4"
        req.headers = {}
        req.GET = {}
        req.META = {"REMOTE_ADDR": "192.168.1.100"}
        user_mock = MagicMock()
        user_mock.id = 42
        user_mock.username = "admin"
        user_mock.stream_limit = 0
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"chunkA", b"chunkB"]

        mock_redis = MagicMock()
        # Create core.utils module if missing for test
        if "core.utils" not in sys.modules:
            mock_core_utils = types.ModuleType("core.utils")
            sys.modules["core.utils"] = mock_core_utils
        else:
            mock_core_utils = sys.modules["core.utils"]

        mock_redis_client_cls = MagicMock()
        mock_redis_client_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_client_cls

        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream):
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-999", session_id="test_sess_1", user=user_mock)

            self.assertEqual(resp.status_code, 200)

            # Verify Redis registration
            mock_redis.hset.assert_called_once()
            call_key = mock_redis.hset.call_args[0][0]
            call_mapping = mock_redis.hset.call_args[1]["mapping"]
            self.assertEqual(call_key, "vod_persistent_connection:test_sess_1")
            self.assertEqual(call_mapping["user_id"], "42")
            self.assertEqual(call_mapping["username"], "admin")
            self.assertEqual(call_mapping["content_uuid"], "movie-uuid-999")
            mock_redis.expire.assert_called_with("vod_persistent_connection:test_sess_1", 60)

            # Consume stream to trigger finally block
            chunks = list(resp.streaming_content)
            self.assertEqual(chunks, [b"chunkA", b"chunkB"])

            # Verify Redis cleanup
            mock_redis.delete.assert_any_call("vod_persistent_connection:test_sess_1")
            mock_redis.delete.assert_any_call("vod_proxy:client:test_sess_1:stop")
            mock_redis.delete.assert_any_call("vod_client_stop_key:test_sess_1")

    def test_proxy_mode_stream_limit_rejection_429(self):
        """Verify proxy mode rejects with 429 when check_user_stream_limits rejects."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        proxy_utils = sys.modules["apps.proxy.utils"]

        req = MagicMock()
        req.path = "/movie/alice/testpass/101.mp4"
        req.headers = {}
        req.META = {}
        user_mock = MagicMock()
        user_mock.id = 99
        user_mock.username = "alice"
        user_mock.stream_limit = 1
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        # Mock check_user_stream_limits returning False (limit exceeded)
        with patch.object(proxy_utils, "check_user_stream_limits", create=True, return_value=False):
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-999", user=user_mock)
            self.assertEqual(resp.status_code, 429)
            self.assertIn("Stream limit exceeded", resp.content)

    def test_proxy_mode_is_default_without_explicit_setting(self):
        """Verify that omitting delivery_mode uses proxy mode by default."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/testuser/testpass/101.mp4"
        req.headers = {}
        req.META = {}
        req.user = None

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"data"]

        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-999")

            mock_get.assert_called_once()
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp["X-Accel-Buffering"], "no")

    def test_proxy_mode_forwards_empty_ua_and_xff_headers(self):
        """Verify proxy mode preserves omitted UA as '' (blocking python-requests UA) and forwards real UA + X-Forwarded-For."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/x-matroska"}
        mock_upstream.iter_content.return_value = [b"bytes"]

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        # 1. Missing User-Agent (e.g., Emby Direct Play .NET HttpClient) must send explicit ""
        req_no_ua = MagicMock()
        req_no_ua.path = "/series/emby2/pass/101.mkv"
        req_no_ua.headers = {}
        req_no_ua.GET = {}
        req_no_ua.META = {"REMOTE_ADDR": "172.20.0.10"}
        req_no_ua.user = None

        with patch.dict(sys.modules, {"dispatcharr.utils": None}), \
             patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            resp = vod_views.stream_vod(req_no_ua, "episode", "ep-uuid-1")
            list(resp.streaming_content)
            headers_sent = mock_get.call_args[1]["headers"]
            self.assertIn("User-Agent", headers_sent)
            self.assertEqual(headers_sent["User-Agent"], "")
            self.assertEqual(headers_sent.get("X-Forwarded-For"), "172.20.0.10")

        # 2. Explicit player User-Agents (Lavf, Roku) and resolved X-Forwarded-For are forwarded verbatim
        for ua, ip in [("Lavf/59.27.100", "203.0.113.55"), ("Roku/DVP-12.5", "198.51.100.77")]:
            req_ua = MagicMock()
            req_ua.path = "/movie/alice/pass/202.mp4"
            req_ua.headers = {"User-Agent": ua}
            req_ua.GET = {}
            req_ua.META = {"REMOTE_ADDR": ip}
            req_ua.user = None

            with patch.dict(sys.modules, {"dispatcharr.utils": None}), \
                 patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
                resp = vod_views.stream_vod(req_ua, "movie", "mov-uuid-2")
                list(resp.streaming_content)
                headers_sent = mock_get.call_args[1]["headers"]
                self.assertEqual(headers_sent.get("User-Agent"), ua)
                self.assertEqual(headers_sent.get("X-Forwarded-For"), ip)

    def test_legacy_delivery_mode_redirect_setting_ignored(self):
        """Verify persisted legacy delivery_mode='redirect' in DB settings is ignored and still proxies."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        mock_config = MagicMock()
        mock_config.enabled = True
        mock_config.settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }
        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.return_value.first.return_value = mock_config
        mock_models.PluginConfig = mock_plugin_config_cls

        req = MagicMock()
        req.path = "/movie/alice/pass/101.mp4"
        req.headers = {}
        req.META = {}
        req.GET = {}
        req.user = None

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"ok"]

        with patch.dict(sys.modules, {"apps.plugins.models": mock_models}), \
             patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-legacy")
            chunks = list(resp.streaming_content)

        mock_get.assert_called_once()
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(chunks, [b"ok"])
        self.assertEqual(resp["X-Accel-Buffering"], "no")

    def test_skimmarr_md5_cache_key_compatibility(self):
        """
        Verify that Skimmarr's MD5 algorithm yields the exact same cache key
        for URLs generated by Skimmarr (without ?api_key=) as it does for dp2strm (with ?api_key=).
        """
        self.plugin._cached_settings = {
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "https://dp.domain.ca",
        }

        stream_url = self.plugin.build_skimmarr_stream_url("movie", "uuid-777")
        self.assertEqual(self.plugin.build_skimmarr_redirect_url("movie", "uuid-777"), stream_url)
        extracted_target = unquote(stream_url.split("url=")[1])

        # Simulate Skimmarr's getCacheKeyAndExt logic:
        # cleanURL := parsed.Scheme + "://" + parsed.Host + parsed.Path
        # key := md5(cleanURL)
        parsed_skimmarr = urlparse(extracted_target)
        clean_skimmarr_url = f"{parsed_skimmarr.scheme}://{parsed_skimmarr.netloc}{parsed_skimmarr.path}"
        skimmarr_md5 = hashlib.md5(clean_skimmarr_url.encode("utf-8")).hexdigest()

        # Simulate dp2strm target URL (which includes ?api_key=...)
        dp2strm_target = "https://dp.domain.ca/proxy/vod/movie/uuid-777?api_key=some-secret-key"
        parsed_dp2strm = urlparse(dp2strm_target)
        clean_dp2strm_url = f"{parsed_dp2strm.scheme}://{parsed_dp2strm.netloc}{parsed_dp2strm.path}"
        dp2strm_md5 = hashlib.md5(clean_dp2strm_url.encode("utf-8")).hexdigest()

        self.assertEqual(skimmarr_md5, dp2strm_md5)

    def test_internal_playback_route_not_redirected(self):
        """
        Verify internal routes (/proxy/vod/...) are NEVER intercepted.
        This ensures Skimmarr can pull from Dispatcharr on a cache miss without looping.
        """
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/proxy/vod/movie/movie-uuid-999"
        req.headers = {}
        req.GET = {}

        res = vod_views.stream_vod(req, "movie", "movie-uuid-999")

        # Must call original stream_vod directly
        self.orig_stream_vod_mock.assert_called_once()
        self.assertEqual(res, "ORIGINAL_STREAM_CALLED")

    def test_disabled_plugin_falls_back_to_original(self):
        """Verify toggling enabled to False immediately disables interception."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/testuser/testpass/101.mp4"
        req.headers = {}
        req.GET = {}

        self.plugin._cached_settings["enabled"] = False

        res = vod_views.stream_vod(req, "movie", "movie-uuid-999")

        self.orig_stream_vod_mock.assert_called_once()
        self.assertEqual(res, "ORIGINAL_STREAM_CALLED")

    def test_live_db_settings_update_not_stale_cached(self):
        """
        Verify that updating PluginConfig.settings in Dispatcharr's database
        is immediately reflected on the very next request without requiring a restart.
        """
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        mock_config = MagicMock()
        mock_config.enabled = True
        mock_config.settings = {
            "enabled": True,
            "skimmarr_base_url": "http://old-cache:8080",
            "dispatcharr_stream_url": "http://old-dp:9191",
        }

        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.return_value.first.return_value = mock_config
        mock_models.PluginConfig = mock_plugin_config_cls
        sys.modules["apps.plugins.models"] = mock_models

        req = MagicMock()
        req.path = "/movie/testuser/testpass/101.mp4"
        req.headers = {}
        req.META = {}
        req.GET = {}
        req.user = None

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"ok"]

        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            vod_views.stream_vod(req, "movie", "movie-uuid-999")
            self.assertIn("http://old-cache:8080/stream?url=", mock_get.call_args[0][0])

            # Simulate user saving new settings in the Dispatcharr Web UI
            mock_config.settings = {
                "enabled": True,
                "skimmarr_base_url": "http://new-cache:8080",
                "dispatcharr_stream_url": "http://new-dp:9191",
            }

            vod_views.stream_vod(req, "movie", "movie-uuid-999")
            new_url = mock_get.call_args[0][0]
            self.assertIn("http://new-cache:8080/stream?url=", new_url)
            extracted_url = unquote(new_url.split("url=")[1])
            self.assertEqual(extracted_url, "http://new-dp:9191/proxy/vod/movie/movie-uuid-999")

    def test_plugin_stop_restores_original_functions(self):
        """Verify calling stop() unhooks stream_vod and clears ACTIVE_PLUGIN."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        self.assertNotEqual(vod_views.stream_vod, self.orig_stream_vod_mock)

        self.plugin.stop(context={"reason": "disable"})

        self.assertEqual(vod_views.stream_vod, self.orig_stream_vod_mock)
        self.assertIsNone(self.plugin_mod.ACTIVE_PLUGIN)

    def test_proxy_mode_upstream_error_fallback(self):
        """Verify proxy mode falls back to orig_stream_vod if Skimmarr connection fails."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/testuser/testpass/101.mp4"
        req.headers = {}
        req.META = {}
        req.user = None

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        with patch.object(self.plugin_mod._http_session, "get", side_effect=Exception("Skimmarr connection failed")):
            res = vod_views.stream_vod(req, "movie", "movie-uuid-999")
            self.orig_stream_vod_mock.assert_called_once()
            self.assertEqual(res, "ORIGINAL_STREAM_CALLED")

    def test_stream_vod_resolves_user_from_positional_args(self):
        """Verify user object is properly extracted from positional arguments."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/testuser/testpass/101.mp4"
        req.headers = {}
        req.META = {}
        req.user = None

        user_mock = MagicMock()
        user_mock.id = 99
        user_mock.username = "david"
        user_mock.stream_limit = 0

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"ok"]

        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            # stream_vod signature: (request, content_type, content_id, session_id, profile_id, user)
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-123", "session-xyz", 1, user_mock)
            list(resp.streaming_content)
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(mock_get.call_args[0][0].endswith("&user=david"))

    def test_status_check_action(self):
        """Verify status_check action returns diagnostic info for proxy-only mode."""
        result = self.plugin.run("status_check", {}, {})
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["version"], "1.4.5")
        self.assertTrue(result["is_hooked"])
        self.assertTrue(result["is_enabled"])
        self.assertEqual(result["mode"], "proxy")
        self.assertIn("routes_installed", result)
        self.assertNotIn("connections_hooked", result)
        self.assertNotIn("delivery_mode", result)
        self.assertIn("sample_url", result)
        self.assertIn("active and hooked", result["message"])

    def test_build_skimmarr_stream_url_with_next_urls(self):
        """Verify build_skimmarr_stream_url correctly appends &next_url= parameters."""
        url = self.plugin.build_skimmarr_stream_url(
            "episode",
            "ep-uuid-1",
            username="alice",
            next_urls=[
                "http://dispatcharr:9191/proxy/vod/episode/ep-uuid-2",
                "http://dispatcharr:9191/proxy/vod/episode/ep-uuid-3",
            ],
        )
        self.assertIn("url=", url)
        self.assertIn("user=alice", url)
        self.assertIn("&next_url=http%3A%2F%2Fdispatcharr%3A9191%2Fproxy%2Fvod%2Fepisode%2Fep-uuid-2", url)
        self.assertIn("&next_url=http%3A%2F%2Fdispatcharr%3A9191%2Fproxy%2Fvod%2Fepisode%2Fep-uuid-3", url)

    def test_get_provider_capacity_metrics(self):
        """Verify provider capacity calculation aggregates profiles and Redis connection counts."""
        # Mock M3U models and RedisClient
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        acc1 = MagicMock()
        acc1.id = 1
        acc1.name = "Provider A"
        acc1.locked = False
        acc1.is_active = True

        prof1 = MagicMock()
        prof1.id = 10
        prof1.name = "Profile 1"
        prof1.max_streams = 2
        prof1.is_active = True

        acc1.profiles.filter.return_value = [prof1]

        acc2 = MagicMock()
        acc2.id = 2
        acc2.name = "Provider B (Unlimited)"
        acc2.locked = False
        acc2.is_active = True

        prof2 = MagicMock()
        prof2.id = 20
        prof2.name = "Unlimited Profile"
        prof2.max_streams = 0  # 0 = unlimited
        prof2.is_active = True

        acc2.profiles.filter.return_value = [prof2]

        acc_custom = MagicMock()
        acc_custom.id = 99
        acc_custom.name = "custom"
        acc_custom.locked = True
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc1, acc2, acc_custom]

        mock_redis_client = MagicMock()
        # Profile 1 has 1 active stream in Redis
        def fake_redis_get(key):
            if "10" in str(key):
                return b"1"
            return None
        mock_redis_client.get.side_effect = fake_redis_get
        def fake_scan_iter(match=None, count=None):
            m = str(match)
            if "live:channel:*:metadata" in m:
                return iter(["live:channel:1:metadata"])
            if "live:channel:*:clients:*" in m:
                return iter(["live:channel:1:clients:c1", "live:channel:1:clients:c2"])
            if "vod_persistent_connection:" in m:
                return iter(["vod_persistent_connection:v1", "vod_persistent_connection:v2", "vod_persistent_connection:v3"])
            return iter([])
        mock_redis_client.scan_iter.side_effect = fake_scan_iter

        # v1 and v2 are proxied client sessions (no m3u_profile_id); v3 is a native provider stream
        def fake_redis_hget(key, field):
            if key == "live:channel:1:metadata":
                if field == "state":
                    return b"active"
                if field == "m3u_profile":
                    return b"10"
            if "v3" in str(key) and field == "m3u_profile_id":
                return b"10"
            return None
        mock_redis_client.hget.side_effect = fake_redis_hget

        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis_client
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "core.utils": mock_core_utils,
        }):
            data = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data["status"], "ok")
            self.assertEqual(len(data["providers"]), 2)

            # Provider A: max=2, active=1, available=1
            pA = next(p for p in data["providers"] if p["account_id"] == 1)
            self.assertEqual(pA["max_streams"], 2)
            self.assertEqual(pA["active_streams"], 1)
            self.assertEqual(pA["available_streams"], 1)

            # Provider B: unlimited (max_streams=0) -> avail=999
            pB = next(p for p in data["providers"] if p["account_id"] == 2)
            self.assertEqual(pB["available_streams"], 999)

            # Total available includes unlimited -> 999
            self.assertGreaterEqual(data["total_available_streams"], 999)
            self.assertEqual(data["live_clients"], 2)
            self.assertEqual(data["live_streams"], 1)
            self.assertEqual(data["vod_streams"], 1)
            self.assertEqual(data["vod_clients"], 3)

            # Also verify via plugin.run action "provider_capacity"
            action_res = self.plugin.run("provider_capacity", {}, {})
            self.assertEqual(action_res["status"], "ok")
            self.assertEqual(action_res["providers"][0]["account_id"], 1)

    def test_get_provider_capacity_proxied_vod_zero_upstream(self):
        """Verify proxied XC client sessions without m3u_profile_id do not increment vod_streams."""
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        acc1 = MagicMock(id=1, name="Provider A", locked=False)
        acc1.profiles.filter.return_value = [MagicMock(id=10, name="P1", max_streams=2, is_active=True)]
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc1]

        mock_redis_client = MagicMock()
        mock_redis_client.get.return_value = None
        # All 2 sessions are purely proxied downstream clients (no m3u_profile_id)
        mock_redis_client.scan_iter.side_effect = lambda match=None, count=None: iter(
            ["vod_persistent_connection:sess1", "vod_persistent_connection:sess2"]
            if "vod_persistent_connection:" in str(match) else []
        )
        mock_redis_client.hget.return_value = None

        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis_client
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "core.utils": mock_core_utils,
        }):
            data = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data["status"], "ok")
            self.assertEqual(data["vod_streams"], 0)
            self.assertEqual(data["vod_clients"], 2)
            self.assertEqual(data["total_active_streams"], 0)

    def test_get_provider_capacity_includes_catchup_profile_connections(self):
        """Verify catch-up (timeshift) counts toward live_clients while only busy pools count toward live_streams/slots."""
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        p1 = MagicMock(id=34, name="wflx1", max_streams=5, is_active=True)
        p2 = MagicMock(id=35, name="wflx2", max_streams=5, is_active=True)
        acc_inf = MagicMock(id=1, name="Infinity", locked=False)
        acc_inf.profiles.filter.return_value = [p1, p2]
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc_inf]

        mock_redis_client = MagicMock()
        # Redis has 2 live streams on wflx1, 1 live stream on wflx2 (catch-up pool is idle between bursts)
        def fake_redis_get(k):
            if k == "profile_connections:34":
                return "2"
            if k == "profile_connections:35":
                return "1"
            return None
        mock_redis_client.get.side_effect = fake_redis_get

        # 3 live channels + 1 timeshift channel, with active metadata and clients
        def fake_scan_iter(match=None, count=None):
            m = str(match)
            if "live:channel:*:metadata" in m:
                return iter([
                    "live:channel:10:metadata",
                    "live:channel:20:metadata",
                    "live:channel:30:metadata",
                ])
            if "live:channel:*:clients:*" in m:
                return iter([
                    "live:channel:10:clients:c1",
                    "live:channel:20:clients:c2",
                    "live:channel:30:clients:c3",
                ])
            if "timeshift:channel:*:metadata" in m:
                return iter(["timeshift:channel:50_xyz:metadata"])
            if "timeshift:channel:*:clients:*" in m:
                return iter(["timeshift:channel:50_xyz:clients:c4"])
            return iter([])
        mock_redis_client.scan_iter.side_effect = fake_scan_iter

        hashes = {
            "live:channel:10:metadata": {"state": "active", "m3u_profile": "34"},
            "live:channel:20:metadata": {"state": "active", "m3u_profile": "34"},
            "live:channel:30:metadata": {"state": "active", "m3u_profile": "35"},
            "timeshift:channel:50_xyz:metadata": {"m3u_profile": "35"},
            "timeshift:pool:xyz": {"busy": "0"},
        }
        mock_redis_client.hget.side_effect = lambda k, field: hashes.get(k, {}).get(field)

        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis_client
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "core.utils": mock_core_utils,
        }):
            data = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data["status"], "ok")
            # 3 live + 1 idle catch-up viewer present in stats
            self.assertEqual(data["live_clients"], 4)
            # Only the 3 active live channels have open upstream slots; idle catch-up is 0 up
            self.assertEqual(data["live_streams"], 3)
            # wflx1: 2 active (3 free)
            self.assertEqual(data["providers"][0]["profiles"][0]["active_streams"], 2)
            self.assertEqual(data["providers"][0]["profiles"][0]["available_streams"], 3)
            # wflx2: 1 active (4 free) - no timeshift_uncounted slot inflation
            self.assertEqual(data["providers"][0]["profiles"][1]["active_streams"], 1)
            self.assertEqual(data["providers"][0]["profiles"][1]["available_streams"], 4)
            # Infinity account: 3 active (7 free)
            self.assertEqual(data["providers"][0]["active_streams"], 3)
            self.assertEqual(data["providers"][0]["available_streams"], 7)
            self.assertEqual(data["total_active_streams"], 3)
            self.assertEqual(data["total_available_streams"], 7)

            # Test when timeshift pool IS busy (profile_connections:35 is now 2 and busy == "1" legacy fallback)
            mock_redis_client.get.side_effect = lambda k: "2" if k in ("profile_connections:34", "profile_connections:35") else None
            hashes["timeshift:pool:xyz"] = {"busy": "1"}

            data_busy = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data_busy["status"], "ok")
            self.assertEqual(data_busy["live_clients"], 4)
            self.assertEqual(data_busy["live_streams"], 4)
            self.assertEqual(data_busy["providers"][0]["profiles"][1]["active_streams"], 2)
            self.assertEqual(data_busy["providers"][0]["active_streams"], 4)
            self.assertEqual(data_busy["total_active_streams"], 4)
            self.assertEqual(data_busy["total_available_streams"], 6)

            # Test Dispatcharr v0.35.0+ hold:<token> pool schema (idle vs str hold vs bytes hold)
            hashes["timeshift:pool:xyz"] = {"user_id": "1", "profile_id": "35"}
            mock_redis_client.hkeys.side_effect = lambda k: list(hashes.get(k, {}).keys())
            data_v35_idle = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data_v35_idle["live_clients"], 4)
            self.assertEqual(data_v35_idle["live_streams"], 3)

            hashes["timeshift:pool:xyz"] = {"user_id": "1", "hold:tok1": "1"}
            data_v35_busy = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data_v35_busy["live_clients"], 4)
            self.assertEqual(data_v35_busy["live_streams"], 4)

            mock_redis_client.hkeys.side_effect = lambda k: [b"user_id", b"hold:tok2"] if k == "timeshift:pool:xyz" else []
            data_v35_bytes = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data_v35_bytes["live_clients"], 4)
            self.assertEqual(data_v35_bytes["live_streams"], 4)

    def test_get_provider_capacity_ignores_orphaned_and_stopped_live_keys(self):
        """Verify orphaned client keys, stopped channels, and metadata missing m3u_profile are not falsely counted as upstream."""
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        acc = MagicMock(id=1, name="Provider A", locked=False)
        acc.profiles.filter.return_value = [MagicMock(id=10, name="P1", max_streams=5, is_active=True)]
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc]

        mock_redis_client = MagicMock()
        mock_redis_client.get.return_value = b"1"

        def fake_scan_iter(match=None, count=None):
            m = str(match)
            if "live:channel:*:metadata" in m:
                return iter([
                    "live:channel:stopped_ch:metadata",
                    "live:channel:released_ch:metadata",
                    "live:channel:good_ch:metadata",
                ])
            if "live:channel:*:clients:*" in m:
                return iter([
                    "live:channel:orphan:clients:c1",
                    "live:channel:stopped_ch:clients:c2",
                    "live:channel:released_ch:clients:c3",
                    "live:channel:good_ch:clients:c4",
                ])
            return iter([])
        mock_redis_client.scan_iter.side_effect = fake_scan_iter

        hashes = {
            "live:channel:stopped_ch:metadata": {"state": "stopped", "m3u_profile": "10"},
            "live:channel:released_ch:metadata": {"state": "active"},  # m3u_profile removed on release
            "live:channel:good_ch:metadata": {"state": "active", "m3u_profile": "10"},
        }
        mock_redis_client.hget.side_effect = lambda k, field: hashes.get(k, {}).get(field)

        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis_client
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "core.utils": mock_core_utils,
        }):
            data = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data["status"], "ok")
            # Only good_ch has active upstream metadata with m3u_profile
            self.assertEqual(data["live_streams"], 1)
            # released_ch + good_ch have non-stopped metadata; orphan and stopped_ch are excluded
            self.assertEqual(data["live_clients"], 2)

    def test_get_provider_capacity_scoped_to_content(self):
        """Verify target_available_streams scopes to the provider backing the requested content."""
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        acc1 = MagicMock()
        acc1.id = 1
        acc1.name = "Provider A"
        acc1.locked = False
        acc1.profiles.filter.return_value = [MagicMock(id=10, name="P1", max_streams=1, is_active=True)]

        acc2 = MagicMock()
        acc2.id = 2
        acc2.name = "Provider B"
        acc2.locked = False
        acc2.profiles.filter.return_value = [MagicMock(id=20, name="P2", max_streams=5, is_active=True)]

        acc_custom = MagicMock()
        acc_custom.id = 99
        acc_custom.name = "custom"
        acc_custom.locked = True
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc1, acc2, acc_custom]

        mock_redis_client = MagicMock()
        # Provider A has 1 active stream (so available = 0)
        # Provider B has 0 active streams (so available = 5)
        def fake_redis_get(key):
            if "10" in str(key):
                return b"1"
            return b"0"
        mock_redis_client.get.side_effect = fake_redis_get

        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis_client
        mock_core_utils.RedisClient = mock_redis_cls

        # Mock _get_content_and_relation to indicate episode is ONLY served by Provider A (account_id=1)
        mock_cand = MagicMock()
        mock_cand.m3u_account_id = 1
        fake_vod_views = types.ModuleType("apps.proxy.vod_proxy.views")
        fake_vod_views._get_content_and_relation = MagicMock(return_value=(MagicMock(), MagicMock(), [mock_cand]))

        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "core.utils": mock_core_utils,
            "apps.proxy.vod_proxy.views": fake_vod_views,
        }):
            data = self.plugin_mod.get_provider_capacity(content_type="episode", content_id="ep-uuid-1")
            self.assertEqual(data["status"], "ok")
            # Global available is Provider A (0) + Provider B (5) = 5
            self.assertEqual(data["total_available_streams"], 5)
            # Target available is strictly Provider A (0)
            self.assertEqual(data["target_available_streams"], 0)

    def test_get_provider_capacity_multi_profile_formatting(self):
        """Verify multi-profile providers format profile breakdowns and exclude locked custom accounts."""
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        acc_inf = MagicMock()
        acc_inf.id = 1
        acc_inf.name = "Infinity"
        acc_inf.locked = False
        prof1 = MagicMock(id=10, max_streams=5, is_active=True)
        prof1.name = "Profile 1"
        prof2 = MagicMock(id=11, max_streams=5, is_active=True)
        prof2.name = "Profile 2"
        acc_inf.profiles.filter.return_value = [prof1, prof2]

        acc_custom = MagicMock()
        acc_custom.id = 99
        acc_custom.name = "custom"
        acc_custom.locked = True
        prof_custom = MagicMock(id=999, max_streams=0, is_active=True)
        prof_custom.name = "custom"
        acc_custom.profiles.filter.return_value = [prof_custom]

        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc_inf, acc_custom]

        mock_redis_client = MagicMock()
        # Profile 1 has 1 active stream, Profile 2 has 1 active stream (2 active total, 8 available total)
        def fake_redis_get(key):
            if "10" in str(key):
                return b"1"
            if "11" in str(key):
                return b"1"
            return None
        mock_redis_client.get.side_effect = fake_redis_get

        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis_client
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "core.utils": mock_core_utils,
        }):
            data = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data["status"], "ok")
            self.assertEqual(len(data["providers"]), 1)
            self.assertEqual(data["total_max_streams"], 10)
            self.assertEqual(data["total_active_streams"], 2)
            self.assertEqual(data["total_available_streams"], 8)
            # Verify human-readable message contains accurate capacity and profile breakdown
            self.assertIn("Provider Capacity: 8/10 streams available (2 active).", data["message"])
            self.assertIn("Infinity: 8/10 free [Profile 1: 4/5, Profile 2: 4/5]", data["message"])
            self.assertNotIn("custom", data["message"])

    def test_get_next_episode_urls(self):
        """Verify get_next_episode_urls queries upcoming episodes in sequence order."""
        mock_vod_models = types.ModuleType("apps.vod.models")
        mock_ep_cls = MagicMock()
        mock_vod_models.Episode = mock_ep_cls
        mock_vod_models.M3UEpisodeRelation = MagicMock()

        cur_ep = MagicMock()
        cur_ep.id = 100
        cur_ep.uuid = "cur-ep-uuid"
        cur_ep.series_id = 42
        cur_ep.season_number = 1
        cur_ep.episode_number = 1

        next_ep1 = MagicMock(id=101, uuid="next-uuid-1", season_number=1, episode_number=2)
        next_ep2 = MagicMock(id=102, uuid="next-uuid-2", season_number=1, episode_number=3)

        filter_mock = MagicMock()
        filter_mock.first.return_value = cur_ep
        filter_mock.exclude.return_value.filter.return_value.order_by.return_value.__getitem__.return_value = [
            next_ep1,
            next_ep2,
        ]
        mock_ep_cls.objects.filter.return_value = filter_mock

        with patch.dict(sys.modules, {"apps.vod.models": mock_vod_models}):
            urls = self.plugin.get_next_episode_urls("cur-ep-uuid", count=2)
            self.assertEqual(len(urls), 2)
            self.assertIn("next-uuid-1", urls[0])
            self.assertIn("next-uuid-2", urls[1])

    def test_route_injection_in_dispatcharr_urls(self):
        """Verify provider-capacity route is inserted into dispatcharr.urls and cleaned up on stop."""
        mock_urls_mod = types.ModuleType("dispatcharr.urls")
        mock_urls_mod.urlpatterns = []

        with patch.dict(sys.modules, {"dispatcharr.urls": mock_urls_mod}):
            self.plugin._inject_hooks()
            route_names = [getattr(p, "name", None) for p in mock_urls_mod.urlpatterns]
            self.assertIn("skimmarr_provider_capacity", route_names)
            self.assertIn("skimmarr_vod_metadata", route_names)

            # Test stop cleans it up in place without rebinding urlpatterns
            urlpatterns_id = id(mock_urls_mod.urlpatterns)
            self.plugin.stop()
            self.assertEqual(id(mock_urls_mod.urlpatterns), urlpatterns_id)
            route_names_after = [getattr(p, "name", None) for p in mock_urls_mod.urlpatterns]
            self.assertNotIn("skimmarr_provider_capacity", route_names_after)
            self.assertNotIn("skimmarr_vod_metadata", route_names_after)

    def test_plugin_manifest_v2_and_version_sync(self):
        """Verify plugin.json declares manifest_version=2, required capabilities, and matches Plugin.version."""
        import os

        manifest_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "plugin.json")
        with open(manifest_path, "r", encoding="utf-8") as f:
            manifest = json.load(f)

        self.assertEqual(manifest.get("manifest_version"), 2)
        self.assertEqual(manifest.get("name"), "Skimmarr")
        self.assertEqual(manifest.get("name"), self.plugin.name)
        self.assertEqual(manifest.get("version"), "1.4.5")
        self.assertEqual(manifest.get("version"), self.plugin.version)
        self.assertEqual(manifest.get("help_url"), self.plugin.help_url)
        caps = set(manifest.get("capabilities", []))
        self.assertTrue({"outbound_network", "proxy_internals", "user_data"}.issubset(caps))
        manifest_field_ids = {f.get("id") for f in manifest.get("fields", [])}
        plugin_field_ids = {f.get("id") for f in self.plugin.fields}
        self.assertNotIn("delivery_mode", manifest_field_ids)
        self.assertNotIn("delivery_mode", plugin_field_ids)
        self.assertNotIn("delivery_mode", self.plugin_mod.DEFAULT_SETTINGS)

    def test_proxy_mode_terminates_on_dispatcharr_vod_stop_key(self):
        """Verify proxy mode stops streaming when Dispatcharr sets vod_proxy:client:{session_id}:stop."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/alice/testpass/101.mp4"
        req.headers = {}
        req.GET = {}
        req.META = {"REMOTE_ADDR": "192.168.1.50"}
        user_mock = MagicMock(id=7, username="alice", stream_limit=0)
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"chunk1", b"chunk2", b"chunk3"]

        mock_redis = MagicMock()
        mock_redis.exists.side_effect = lambda k: k == "vod_proxy:client:test_sess_stop:stop"
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_cls

        # Advance time past the 15s refresh interval on chunk iterations
        tick = {"t": 1000.0}
        def fake_time():
            tick["t"] += 20.0
            return tick["t"]

        with patch.dict(sys.modules, {"core.utils": mock_core_utils}), \
             patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream), \
             patch("plugin.time.time", side_effect=fake_time):
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-1", session_id="test_sess_stop", user=user_mock)
            chunks = list(resp.streaming_content)

        # Loop must break before yielding chunk1 because stop key existed on first check
        self.assertEqual(chunks, [])
        mock_upstream.close.assert_called_once()
        mock_redis.delete.assert_any_call("vod_persistent_connection:test_sess_stop")
        mock_redis.delete.assert_any_call("vod_proxy:client:test_sess_stop:stop")

    def test_proxy_mode_resolves_positional_session_id(self):
        """Verify stream_vod extracts positional session_id passed by stream_xc_movie/episode."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/series/alice/testpass/202.mkv"
        req.headers = {}
        req.GET = {}
        req.META = {"REMOTE_ADDR": "192.168.1.51"}
        user_mock = MagicMock(id=8, username="alice", stream_limit=0)
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/x-matroska"}
        mock_upstream.iter_content.return_value = [b"data"]

        mock_redis = MagicMock()
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {"core.utils": mock_core_utils}), \
             patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream):
            resp = vod_views.stream_vod(req, "episode", "ep-uuid-2", "pos_sess_99", None, user_mock, check_network=False)
            list(resp.streaming_content)

        mock_redis.hset.assert_called_once()
        self.assertEqual(mock_redis.hset.call_args[0][0], "vod_persistent_connection:pos_sess_99")

    def test_get_provider_capacity_skips_idle_vod_sessions(self):
        """Verify idle Redis hashes with active_streams=0 are skipped while active=1 Skimmarr sessions count."""
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        acc1 = MagicMock(id=1, name="Provider A", locked=False)
        acc1.profiles.filter.return_value = [MagicMock(id=10, name="P1", max_streams=2, is_active=True)]
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc1]

        mock_redis_client = MagicMock()
        mock_redis_client.get.return_value = b"1"
        mock_redis_client.scan_iter.side_effect = lambda match=None, count=None: iter(
            [
                "vod_persistent_connection:skimmarr_active",
                "vod_persistent_connection:dispatcharr_idle",
                "vod_persistent_connection:dispatcharr_active",
            ]
            if "vod_persistent_connection:" in str(match) else []
        )

        hashes = {
            "vod_persistent_connection:skimmarr_active": {"active_streams": b"1"},
            "vod_persistent_connection:dispatcharr_idle": {"active_streams": b"0", "m3u_profile_id": b"10"},
            "vod_persistent_connection:dispatcharr_active": {"active_streams": b"1", "m3u_profile_id": b"10"},
        }
        mock_redis_client.hget.side_effect = lambda key, field: hashes.get(key, {}).get(field)

        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis_client
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {"apps.m3u.models": mock_m3u_mod, "core.utils": mock_core_utils}):
            data = self.plugin_mod.get_provider_capacity()
            self.assertEqual(data["vod_clients"], 2)
            self.assertEqual(data["vod_streams"], 1)

    def test_logging_tiers_and_no_password_leak(self):
        """Verify minimal/standard/verbose log tiers, impact messages, and XC password omission."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        proxy_utils = sys.modules["apps.proxy.utils"]

        req_xc = MagicMock()
        req_xc.path = "/movie/alice/supersecretpass99/101.mp4"
        req_xc.method = "GET"
        req_xc.headers = {}
        req_xc.META = {}
        req_xc.GET = {}
        req_xc.user = MagicMock(id=5, username="alice", stream_limit=0)

        req_internal = MagicMock()
        req_internal.path = "/proxy/vod/movie/movie-uuid-999"
        req_internal.method = "GET"
        req_internal.headers = {}
        req_internal.META = {}
        req_internal.GET = {}

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"data"]

        # 1. Minimal suppresses standard interception INFO logs, keeps 429 warnings
        self.plugin._cached_settings = {
            "enabled": True,
            "log_level": "minimal",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }
        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream), \
             self.assertLogs(self.plugin_mod.logger, level="DEBUG") as cm_min:
            vod_views.stream_vod(req_xc, "movie", "movie-uuid-999")
            req_xc.user.stream_limit = 1
            with patch.object(proxy_utils, "check_user_stream_limits", create=True, return_value=False):
                resp_429 = vod_views.stream_vod(req_xc, "movie", "movie-uuid-999")
                self.assertEqual(resp_429.status_code, 429)
        min_text = "\n".join(cm_min.output)
        self.assertNotIn("Intercepted XC", min_text)
        self.assertIn("exceeded stream limit", min_text)
        self.assertNotIn("supersecretpass99", min_text)

        # 2. Standard logs XC interception, suppresses verbose passthroughs at INFO
        req_xc.user.stream_limit = 0
        self.plugin._cached_settings["log_level"] = "standard"
        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream), \
             self.assertLogs(self.plugin_mod.logger, level="INFO") as cm_std:
            vod_views.stream_vod(req_xc, "movie", "movie-uuid-999")
            vod_views.stream_vod(req_internal, "movie", "movie-uuid-999")
        std_text = "\n".join(cm_std.output)
        self.assertIn("Intercepted XC movie (movie-uuid-999", std_text)
        self.assertNotIn("Passthrough to Dispatcharr default stream_vod", std_text)
        self.assertNotIn("supersecretpass99", std_text)

        # 3. Verbose logs passthrough reason and HEAD skip at INFO
        self.plugin._cached_settings["log_level"] = "verbose"
        req_head = MagicMock()
        req_head.path = "/series/alice/supersecretpass99/202.mkv"
        req_head.method = "HEAD"
        req_head.headers = {}
        req_head.META = {}
        req_head.GET = {}
        req_head.user = MagicMock(id=5, username="alice", stream_limit=0)

        with patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream), \
             self.assertLogs(self.plugin_mod.logger, level="INFO") as cm_verb:
            vod_views.stream_vod(req_internal, "movie", "movie-uuid-999")
            vod_views.stream_vod(req_head, "episode", "ep-uuid-2")
        verb_text = "\n".join(cm_verb.output)
        self.assertIn("[Skimmarr][verbose] Passthrough to Dispatcharr default stream_vod", verb_text)
        self.assertIn("loop avoidance", verb_text)
        self.assertIn("Skipped episode prehydration for episode/ep-uuid-2 (method=HEAD probe)", verb_text)
        self.assertNotIn("supersecretpass99", verb_text)

    def test_action_uses_context_logger_when_provided(self):
        """Verify UI actions log to context['logger'] per Dispatcharr 0.34.1 guidelines."""
        ctx_logger = MagicMock()
        self.plugin._cached_settings = {"enabled": True, "log_level": "standard"}
        res = self.plugin.run("status_check", {}, {"logger": ctx_logger})
        self.assertEqual(res["status"], "ok")
        ctx_logger.log.assert_called_once()
        logged_msg = ctx_logger.log.call_args[0][1]
        self.assertIn("[Skimmarr]", logged_msg)
        self.assertIn("Action 'status_check'", logged_msg)


    def test_prehydrate_count_setting_and_legacy_fallback(self):
        """Verify prehydrate_count setting is used and falls back to prefetch_count if needed."""
        # 1. Default when neither set
        self.plugin._cached_settings = {}
        val_default = self.plugin.get_setting("prehydrate_count")
        self.assertEqual(int(val_default or 1), 1)

        # 2. Modern prehydrate_count setting
        self.plugin._cached_settings = {"prehydrate_count": 3}
        val_modern = self.plugin.get_setting("prehydrate_count")
        self.assertEqual(int(val_modern or 1), 3)

        # 3. Legacy prefetch_count fallback
        self.plugin._cached_settings = {"prefetch_count": 2}
        val_legacy = self.plugin.get_setting("prehydrate_count")
        self.assertEqual(int(val_legacy or 1), 2)

    def test_import_module_waits_for_partially_initialized_module(self):
        """Verify _import_module blocks on Python's import lock while another thread initializes a module."""
        import importlib
        import os
        import tempfile
        import threading

        started = threading.Event()
        pkg_name = "_skimmarr_race_test_pkg"
        mod_name = f"{pkg_name}.views"

        with tempfile.TemporaryDirectory() as tmpdir:
            pkg_dir = os.path.join(tmpdir, pkg_name)
            os.makedirs(pkg_dir)
            with open(os.path.join(pkg_dir, "__init__.py"), "w", encoding="utf-8") as f:
                f.write("")
            with open(os.path.join(pkg_dir, "views.py"), "w", encoding="utf-8") as f:
                f.write(
                    "import time\n"
                    f"import sys\n"
                    "sys._skimmarr_race_started.set()\n"
                    "time.sleep(0.08)\n"
                    "def stream_vod():\n"
                    "    return 'ready'\n"
                )

            sys._skimmarr_race_started = started
            sys.path.insert(0, tmpdir)
            importlib.invalidate_caches()
            errors = []

            def loader():
                try:
                    importlib.import_module(mod_name)
                except Exception as exc:
                    errors.append(exc)

            try:
                t = threading.Thread(target=loader)
                t.start()
                self.assertTrue(started.wait(timeout=2.0), "Background import did not start in time")

                # Module is now in sys.modules but partially initialized; _import_module must wait
                mod = self.plugin_mod.Plugin._import_module(mod_name)
                t.join(timeout=2.0)

                self.assertEqual(errors, [])
                self.assertIsNotNone(mod)
                self.assertTrue(hasattr(mod, "stream_vod"))
                self.assertEqual(mod.stream_vod(), "ready")
            finally:
                if tmpdir in sys.path:
                    sys.path.remove(tmpdir)
                sys.modules.pop(mod_name, None)
                sys.modules.pop(pkg_name, None)
                if hasattr(sys, "_skimmarr_race_started"):
                    delattr(sys, "_skimmarr_race_started")

    def test_proxy_mode_uses_dispatcharr_get_client_ip(self):
        """Verify proxy mode resolves client_ip via dispatcharr.utils.get_client_ip when available."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/series/katie/testpass/303.mkv"
        req.headers = {}
        req.GET = {}
        req.META = {
            "REMOTE_ADDR": "172.20.0.5",
            "HTTP_X_FORWARDED_FOR": "203.0.113.42",
        }
        user_mock = MagicMock(id=12, username="katie", stream_limit=0)
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/x-matroska"}
        mock_upstream.iter_content.return_value = [b"data"]

        mock_redis = MagicMock()
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_cls

        mock_dispatcharr_utils = types.ModuleType("dispatcharr.utils")
        mock_dispatcharr_utils.get_client_ip = MagicMock(return_value="203.0.113.42")

        with patch.dict(
            sys.modules,
            {"core.utils": mock_core_utils, "dispatcharr.utils": mock_dispatcharr_utils},
        ), patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
            resp = vod_views.stream_vod(
                req, "episode", "ep-uuid-303", session_id="xff_sess_1", user=user_mock
            )
            list(resp.streaming_content)

        mock_dispatcharr_utils.get_client_ip.assert_called_once_with(req)
        self.assertEqual(mock_get.call_args[1]["headers"].get("X-Forwarded-For"), "203.0.113.42")
        call_mapping = mock_redis.hset.call_args[1]["mapping"]
        self.assertEqual(call_mapping["client_ip"], "203.0.113.42")

    def test_resolve_client_ip_header_fallback(self):
        """Verify _resolve_client_ip falls back to X-Forwarded-For, X-Real-IP, then REMOTE_ADDR."""
        resolve = self.plugin_mod._resolve_client_ip

        # Hide dispatcharr.utils to exercise header fallback
        with patch.dict(sys.modules, {"dispatcharr.utils": None}):
            req_xff = MagicMock()
            req_xff.headers = {}
            req_xff.META = {
                "REMOTE_ADDR": "172.20.0.5",
                "HTTP_X_FORWARDED_FOR": "198.51.100.7, 172.20.0.5",
                "HTTP_X_REAL_IP": "198.51.100.8",
            }
            self.assertEqual(resolve(req_xff), "198.51.100.7")

            req_real = MagicMock()
            req_real.headers = {"X-Real-IP": "192.168.1.55"}
            req_real.META = {"REMOTE_ADDR": "172.20.0.5"}
            self.assertEqual(resolve(req_real), "192.168.1.55")

            req_remote = MagicMock()
            req_remote.headers = {}
            req_remote.META = {"REMOTE_ADDR": "192.168.1.100"}
            self.assertEqual(resolve(req_remote), "192.168.1.100")

    def test_vod_metadata_view_resolves_movies_and_episodes(self):
        """Verify vod-metadata endpoint formats movies and series episodes cleanly by UUID."""
        from datetime import date, datetime, timezone
        mock_vod_models = types.ModuleType("apps.vod.models")
        movie_row = types.SimpleNamespace(
            uuid="11111111-1111-1111-1111-111111111111",
            name="Dune: Part Two",
            year=2024,
            duration_secs=9960,
            genre="Sci-Fi",
            rating="8.6",
            created_at=datetime(2025, 1, 15, 12, 0, tzinfo=timezone.utc),
        )
        movie_no_year = types.SimpleNamespace(
            uuid="22222222-2222-2222-2222-222222222222",
            name="Untitled Preview",
            year=None,
        )
        movie_dup_year = types.SimpleNamespace(
            uuid="44444444-4444-4444-4444-444444444444",
            name="Furiosa (2024)",
            year=2024,
        )
        ep_row = types.SimpleNamespace(
            uuid="33333333-3333-3333-3333-333333333333",
            name="The We We Are",
            season_number=1,
            episode_number=9,
            air_date=date(2022, 4, 8),
            duration_secs=2820,
            rating="9.4",
            created_at=datetime(2025, 2, 1, 8, 30, tzinfo=timezone.utc),
            series=types.SimpleNamespace(
                uuid="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                name="Severance",
                year=2022,
                genre="Drama, Thriller",
            ),
        )
        ep_minimal = types.SimpleNamespace(
            uuid="55555555-5555-5555-5555-555555555555",
            name="Pilot",
            season_number=1,
            episode_number=1,
            series=types.SimpleNamespace(id=77, name="Fallback Show", year=2020),
        )

        mock_movie_mgr = MagicMock()
        mock_movie_mgr.filter.return_value = [movie_row, movie_no_year, movie_dup_year]
        mock_ep_qs = MagicMock()
        mock_ep_qs.filter.return_value = [ep_row, ep_minimal]
        mock_ep_mgr = MagicMock()
        mock_ep_mgr.select_related.return_value = mock_ep_qs

        mock_vod_models.Movie = types.SimpleNamespace(objects=mock_movie_mgr)
        mock_vod_models.Episode = types.SimpleNamespace(objects=mock_ep_mgr)

        req = MagicMock()
        req.GET = {
            "items": (
                "movie:11111111-1111-1111-1111-111111111111,"
                "movie:22222222-2222-2222-2222-222222222222,"
                "movie:44444444-4444-4444-4444-444444444444,"
                "episode:33333333-3333-3333-3333-333333333333,"
                "episode:55555555-5555-5555-5555-555555555555,"
                "invalid:999,"
                "movie:"
            )
        }

        with patch.dict(sys.modules, {"apps.vod.models": mock_vod_models}):
            resp = self.plugin_mod.vod_metadata_view(req)

        self.assertEqual(resp.status_code, 200)
        raw_content = resp.content.decode("utf-8") if isinstance(resp.content, bytes) else resp.content
        payload = json.loads(raw_content)
        self.assertEqual(payload["status"], "ok")
        items = payload["items"]
        self.assertEqual(items["movie:11111111-1111-1111-1111-111111111111"]["title"], "Dune: Part Two (2024)")
        self.assertEqual(items["movie:11111111-1111-1111-1111-111111111111"]["media_type"], "movie")
        self.assertEqual(items["movie:11111111-1111-1111-1111-111111111111"]["duration_secs"], 9960)
        self.assertEqual(items["movie:11111111-1111-1111-1111-111111111111"]["genre"], "Sci-Fi")
        self.assertEqual(items["movie:11111111-1111-1111-1111-111111111111"]["rating"], "8.6")
        self.assertEqual(items["movie:11111111-1111-1111-1111-111111111111"]["catalog_added_at"], int(datetime(2025, 1, 15, 12, 0, tzinfo=timezone.utc).timestamp()))
        self.assertEqual(items["movie:22222222-2222-2222-2222-222222222222"]["title"], "Untitled Preview")
        self.assertEqual(items["movie:44444444-4444-4444-4444-444444444444"]["title"], "Furiosa (2024)")
        ep_item = items["episode:33333333-3333-3333-3333-333333333333"]
        self.assertEqual(ep_item["title"], "Severance · S01E09")
        self.assertEqual(ep_item["media_type"], "series")
        self.assertEqual(ep_item["season_number"], 1)
        self.assertEqual(ep_item["episode_number"], 9)
        self.assertEqual(ep_item["series_id"], "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
        self.assertEqual(ep_item["air_date"], "2022-04-08")
        self.assertEqual(ep_item["year"], 2022)
        self.assertEqual(ep_item["duration_secs"], 2820)
        self.assertEqual(ep_item["genre"], "Drama, Thriller")
        self.assertEqual(ep_item["rating"], "9.4")
        ep_min_item = items["episode:55555555-5555-5555-5555-555555555555"]
        self.assertEqual(ep_min_item["series_id"], "dp:77")
        self.assertEqual(ep_min_item["year"], 2020)

    def test_vod_metadata_view_resolves_xc_stream_and_model_ids(self):
        """Verify vod-metadata resolves xc_movie:<id> and xc_episode:<id> via M3U relation and PK fallback."""
        mock_vod_models = types.ModuleType("apps.vod.models")

        rel_movie = types.SimpleNamespace(
            stream_id="9001",
            movie=types.SimpleNamespace(name="Heat", year=1995, duration_secs=10200, genre="Crime"),
        )
        pk_movie = types.SimpleNamespace(id=42, name="Alien", year=1979)

        rel_ep = types.SimpleNamespace(
            stream_id="8001",
            episode=types.SimpleNamespace(
                name="Andor Premiere",
                season_number=1,
                episode_number=1,
                series=types.SimpleNamespace(uuid="bbbb-cccc", name="Andor", year=2022),
            ),
        )
        pk_ep = types.SimpleNamespace(
            id=88,
            name="The Eye",
            season_number=1,
            episode_number=6,
            series=types.SimpleNamespace(uuid="bbbb-cccc", name="Andor", year=2022),
        )

        mock_rel_movie_qs = MagicMock()
        mock_rel_movie_qs.filter.return_value = [rel_movie]
        mock_rel_movie_mgr = MagicMock()
        mock_rel_movie_mgr.select_related.return_value = mock_rel_movie_qs

        mock_rel_ep_qs = MagicMock()
        mock_rel_ep_qs.filter.return_value = [rel_ep]
        mock_rel_ep_mgr = MagicMock()
        mock_rel_ep_mgr.select_related.return_value = mock_rel_ep_qs

        mock_movie_mgr = MagicMock()
        mock_movie_mgr.filter.return_value = [pk_movie]
        mock_ep_qs = MagicMock()
        mock_ep_qs.filter.return_value = [pk_ep]
        mock_ep_mgr = MagicMock()
        mock_ep_mgr.select_related.return_value = mock_ep_qs

        mock_vod_models.M3UMovieRelation = types.SimpleNamespace(objects=mock_rel_movie_mgr)
        mock_vod_models.M3UEpisodeRelation = types.SimpleNamespace(objects=mock_rel_ep_mgr)
        mock_vod_models.Movie = types.SimpleNamespace(objects=mock_movie_mgr)
        mock_vod_models.Episode = types.SimpleNamespace(objects=mock_ep_mgr)

        req = MagicMock()
        req.GET = {"items": "xc_movie:9001,xc_movie:42,xc_episode:8001,xc_episode:88"}

        with patch.dict(sys.modules, {"apps.vod.models": mock_vod_models}):
            resp = self.plugin_mod.vod_metadata_view(req)

        self.assertEqual(resp.status_code, 200)
        raw_content = resp.content.decode("utf-8") if isinstance(resp.content, bytes) else resp.content
        payload = json.loads(raw_content)
        items = payload["items"]
        self.assertEqual(items["xc_movie:9001"]["title"], "Heat (1995)")
        self.assertEqual(items["xc_movie:9001"]["duration_secs"], 10200)
        self.assertEqual(items["xc_movie:42"]["title"], "Alien (1979)")
        self.assertEqual(items["xc_episode:8001"]["title"], "Andor · S01E01")
        self.assertEqual(items["xc_episode:8001"]["year"], 2022)
        self.assertEqual(items["xc_episode:88"]["title"], "Andor · S01E06")

    def test_vod_metadata_upstream_dates_and_back_catalog_guard(self):
        """Verify movie releasedate/added and series incremental vs premiere vs back-catalog rules."""
        from datetime import datetime, timedelta, timezone

        now_dt = datetime.now(timezone.utc)
        old_ts = int((now_dt - timedelta(days=60)).timestamp())
        recent_ts = int((now_dt - timedelta(days=3)).timestamp())
        premiere_iso = (now_dt - timedelta(days=20)).date().isoformat()
        movie_rel_iso = (now_dt - timedelta(days=51)).date().isoformat()

        mock_vod_models = types.ModuleType("apps.vod.models")

        movie_obj = types.SimpleNamespace(
            id=101,
            uuid="aaaa1111-1111-1111-1111-111111111111",
            name="I Play Rocky",
            year=2026,
            created_at=now_dt,
        )
        frasier_ep = types.SimpleNamespace(
            id=201,
            uuid="bbbb1111-1111-1111-1111-111111111111",
            name="The Good Son",
            season_number=1,
            episode_number=1,
            air_date=None,
            created_at=now_dt,
            series=types.SimpleNamespace(
                id=10,
                uuid="cccc1111-1111-1111-1111-111111111111",
                name="Frasier",
                year=1993,
                custom_properties={"releaseDate": "1993-09-16"},
            ),
        )
        tulsa_ep_new = types.SimpleNamespace(
            id=202,
            uuid="bbbb2222-2222-2222-2222-222222222222",
            name="Finale",
            season_number=4,
            episode_number=10,
            air_date=None,
            created_at=now_dt,
            series=types.SimpleNamespace(
                id=20,
                uuid="cccc2222-2222-2222-2222-222222222222",
                name="Tulsa King",
                year=2022,
                custom_properties={"releaseDate": "2022-11-13"},
            ),
        )
        new_show_ep = types.SimpleNamespace(
            id=203,
            uuid="bbbb3333-3333-3333-3333-333333333333",
            name="Pilot",
            season_number=1,
            episode_number=1,
            air_date=None,
            created_at=now_dt,
            series=types.SimpleNamespace(
                id=30,
                uuid="cccc3333-3333-3333-3333-333333333333",
                name="Winter Debut",
                year=now_dt.year,
                custom_properties={"releaseDate": premiere_iso},
            ),
        )

        mock_movie_mgr = MagicMock()
        mock_movie_mgr.filter.return_value = [movie_obj]

        mock_ep_qs = MagicMock()
        mock_ep_qs.filter.return_value = [frasier_ep, tulsa_ep_new, new_show_ep]
        mock_ep_mgr = MagicMock()
        mock_ep_mgr.select_related.return_value = mock_ep_qs

        mock_rel_movie_qs = MagicMock()
        mock_rel_movie_qs.values_list.return_value = [
            (101, {"detailed_info": {"releasedate": movie_rel_iso}, "basic_data": {"added": str(recent_ts)}}),
            (101, {"basic_data": {"added": str(old_ts)}}),
        ]
        mock_rel_movie_mgr = MagicMock()
        mock_rel_movie_mgr.filter.return_value = mock_rel_movie_qs

        mock_rel_ep_qs = MagicMock()
        mock_rel_ep_qs.values_list.return_value = [
            (201, 10, {"info": {"added": str(old_ts)}}),
            (200, 20, {"info": {"added": str(old_ts)}}),
            (202, 20, {"info": {"added": str(recent_ts)}}),
            (203, 30, {"info": {"added": str(recent_ts)}}),
        ]
        mock_rel_ep_mgr = MagicMock()
        mock_rel_ep_mgr.filter.return_value = mock_rel_ep_qs

        mock_vod_models.Movie = types.SimpleNamespace(objects=mock_movie_mgr)
        mock_vod_models.Episode = types.SimpleNamespace(objects=mock_ep_mgr)
        mock_vod_models.M3UMovieRelation = types.SimpleNamespace(objects=mock_rel_movie_mgr)
        mock_vod_models.M3UEpisodeRelation = types.SimpleNamespace(objects=mock_rel_ep_mgr)

        req = MagicMock()
        req.GET = {
            "items": (
                "movie:aaaa1111-1111-1111-1111-111111111111,"
                "episode:bbbb1111-1111-1111-1111-111111111111,"
                "episode:bbbb2222-2222-2222-2222-222222222222,"
                "episode:bbbb3333-3333-3333-3333-333333333333"
            )
        }
        with patch.dict(sys.modules, {"apps.vod.models": mock_vod_models}):
            resp = self.plugin_mod.vod_metadata_view(req)

        self.assertEqual(resp.status_code, 200)
        raw_content = resp.content.decode("utf-8") if isinstance(resp.content, bytes) else resp.content
        items = json.loads(raw_content)["items"]

        # Movie picks detailed_info.releasedate and earliest basic_data.added across relations.
        m_item = items["movie:aaaa1111-1111-1111-1111-111111111111"]
        self.assertEqual(m_item["air_date"], movie_rel_iso)
        self.assertEqual(m_item["catalog_added_at"], old_ts)

        # Back-catalog episode omits catalog_added_at even when Episode.created_at is today.
        self.assertNotIn("catalog_added_at", items["episode:bbbb1111-1111-1111-1111-111111111111"])

        # Ongoing show incremental arrival (> series_min + 86400) emits real info.added.
        self.assertEqual(items["episode:bbbb2222-2222-2222-2222-222222222222"]["catalog_added_at"], recent_ts)

        # Brand-new premiere batch (releaseDate <= 180d) emits real info.added.
        self.assertEqual(items["episode:bbbb3333-3333-3333-3333-333333333333"]["catalog_added_at"], recent_ts)

        # Dec -> Jan rollover check for year-only premiere fallback.
        jan_now = datetime(2027, 1, 15, 12, 0, tzinfo=timezone.utc)
        year_only_ep = types.SimpleNamespace(
            id=204,
            name="Ep 1",
            season_number=1,
            episode_number=1,
            air_date=None,
            series=types.SimpleNamespace(id=40, name="Dec Drop", year=2026),
        )
        serialized = self.plugin_mod._serialize_episode_metadata(
            year_only_ep,
            ep_xc_added=recent_ts,
            series_min_ep_added=recent_ts,
            now_dt=jan_now,
        )
        self.assertEqual(serialized["catalog_added_at"], recent_ts)

    def test_parse_stream_byte_bounds(self):
        """Verify _parse_stream_byte_bounds handles 206 Content-Range, wildcard totals, 200 Content-Length, and malformed inputs."""
        parse = self.plugin_mod._parse_stream_byte_bounds
        self.assertEqual(parse({"Content-Range": "bytes 500-999/2000"}, "bytes=500-"), (500, 2000))
        self.assertEqual(parse({"content-range": "bytes 256-511/*"}, "bytes=256-511"), (256, 0))
        self.assertEqual(parse({"Content-Length": "4096"}), (0, 4096))
        self.assertEqual(parse({"content-length": "8192"}, "bytes=0-"), (0, 8192))
        self.assertEqual(parse({"Content-Range": "bytes invalid", "Content-Length": "abc"}), (0, 0))
        self.assertEqual(parse({}), (0, 0))
        self.assertEqual(parse(MagicMock()), (0, 0))

    def test_proxy_mode_206_seek_writes_initial_progress_and_user_agent(self):
        """Verify proxy mode 206 seek records UA, seek offset/percentage, and triggers vod_stats on open and close."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/alice/testpass/101.mp4"
        req.headers = {"Range": "bytes=250-", "User-Agent": "Lavf/60.3.100"}
        req.GET = {}
        req.META = {"REMOTE_ADDR": "192.168.1.55"}
        user_mock = MagicMock(id=9, username="alice", stream_limit=0)
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 206
        mock_upstream.headers = {
            "Content-Type": "video/mp4",
            "Content-Range": "bytes 250-999/1000",
            "Content-Length": "750",
        }
        mock_upstream.iter_content.return_value = [b"A" * 100]

        mock_redis = MagicMock()
        mock_redis.exists.return_value = False
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_cls

        mock_mgr_instance = MagicMock()
        mock_mgr_cls = MagicMock()
        mock_mgr_cls.get_instance.return_value = mock_mgr_instance
        mock_mgr_mod = types.ModuleType("apps.proxy.vod_proxy.multi_worker_connection_manager")
        mock_mgr_mod.MultiWorkerVODConnectionManager = mock_mgr_cls

        with patch.dict(
            sys.modules,
            {
                "core.utils": mock_core_utils,
                "apps.proxy.vod_proxy.multi_worker_connection_manager": mock_mgr_mod,
            },
        ), patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream), patch("plugin.time.time", return_value=2000.0):
            resp = vod_views.stream_vod(req, "movie", "movie-seek-1", session_id="seek_sess_1", user=user_mock)
            self.assertEqual(resp.status_code, 206)

            mock_redis.hset.assert_called_once()
            mapping = mock_redis.hset.call_args[1]["mapping"]
            self.assertEqual(mapping["client_user_agent"], "Lavf/60.3.100")
            self.assertEqual(mapping["content_length"], "1000")
            self.assertEqual(mapping["total_content_size"], "1000")
            self.assertEqual(mapping["bytes_sent"], "0")
            self.assertEqual(mapping["last_seek_byte"], "250")
            self.assertEqual(mapping["last_seek_percentage"], "25.00")
            self.assertEqual(mapping["last_seek_timestamp"], "2000.0")
            self.assertEqual(mock_mgr_instance._trigger_vod_stats_update.call_count, 1)

            chunks = list(resp.streaming_content)
            self.assertEqual(len(chunks), 1)
            self.assertEqual(mock_mgr_instance._trigger_vod_stats_update.call_count, 2)
            mock_redis.delete.assert_any_call("vod_persistent_connection:seek_sess_1")

    def test_proxy_mode_periodic_progress_updates_redis_and_stats(self):
        """Verify proxy mode refreshes Redis progress fields (>5s) and triggers vod_stats WebSocket updates."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/bob/testpass/202.mp4"
        req.headers = {"User-Agent": "Emby/4.8"}
        req.GET = {}
        req.META = {"REMOTE_ADDR": "192.168.1.77"}
        user_mock = MagicMock(id=12, username="bob", stream_limit=0)
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {
            "Content-Type": "video/mp4",
            "Content-Length": "1000",
        }
        mock_upstream.iter_content.return_value = [b"1" * 400, b"2" * 200, b"3" * 100]

        mock_redis = MagicMock()
        mock_redis.exists.return_value = False
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_cls

        mock_mgr_instance = MagicMock()
        mock_mgr_cls = MagicMock()
        mock_mgr_cls.get_instance.return_value = mock_mgr_instance
        mock_mgr_mod = types.ModuleType("apps.proxy.vod_proxy.multi_worker_connection_manager")
        mock_mgr_mod.MultiWorkerVODConnectionManager = mock_mgr_cls

        # Sequence: now_init, stream_started, chunk1, chunk2 (>5s), chunk3, finally elapsed
        times = iter([1000.0, 1000.0, 1001.0, 1006.5, 1008.0, 1009.0])

        with patch.dict(
            sys.modules,
            {
                "core.utils": mock_core_utils,
                "apps.proxy.vod_proxy.multi_worker_connection_manager": mock_mgr_mod,
            },
        ), patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream), patch("plugin.time.time", side_effect=lambda: next(times)):
            resp = vod_views.stream_vod(req, "movie", "movie-prog-1", session_id="prog_sess_1", user=user_mock)
            chunks = list(resp.streaming_content)

        self.assertEqual(len(chunks), 3)
        # Initial registration + 1 periodic (>5s) progress update
        self.assertEqual(mock_redis.hset.call_count, 2)
        prog_key = mock_redis.hset.call_args_list[1][0][0]
        prog_mapping = mock_redis.hset.call_args_list[1][1]["mapping"]
        self.assertEqual(prog_key, "vod_persistent_connection:prog_sess_1")
        self.assertEqual(prog_mapping["bytes_sent"], "600")
        self.assertEqual(prog_mapping["total_content_size"], "1000")
        self.assertEqual(prog_mapping["last_seek_byte"], "600")
        self.assertEqual(prog_mapping["last_seek_percentage"], "60.00")
        self.assertEqual(prog_mapping["last_seek_timestamp"], "1006.5")
        self.assertEqual(prog_mapping["last_activity"], "1006.5")
        self.assertEqual(prog_mapping["last_position_update"], "1006.5")
        self.assertEqual(mock_redis.expire.call_count, 2)
        mock_redis.expire.assert_called_with("vod_persistent_connection:prog_sess_1", 60)
        # Triggered at registration, periodic update, and cleanup
        self.assertEqual(mock_mgr_instance._trigger_vod_stats_update.call_count, 3)

    def test_prehydrate_count_zero_is_respected(self):
        """Verify explicit prehydrate_count 0 or '0' disables prehydration instead of falling back to 1."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        for raw_val in (0, "0"):
            with self.subTest(prehydrate_count=raw_val):
                req = MagicMock()
                req.path = "/series/testuser/testpass/555.mkv"
                req.method = "GET"
                req.headers = {}
                req.META = {}
                req.GET = {}
                req.user = None

                self.plugin._cached_settings = {
                    "enabled": True,
                    "skimmarr_base_url": "http://skimmarr:8080",
                    "dispatcharr_stream_url": "https://dp.domain.ca",
                    "prehydrate_count": raw_val,
                }
                mock_upstream = MagicMock()
                mock_upstream.status_code = 200
                mock_upstream.headers = {"Content-Type": "video/x-matroska"}
                mock_upstream.iter_content.return_value = [b"data"]

                with patch.object(self.plugin, "get_next_episode_urls", return_value=["http://dp/next1"]) as mock_next, \
                     patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream) as mock_get:
                    resp = vod_views.stream_vod(req, "episode", "ep-uuid-zero")
                    list(resp.streaming_content)
                    mock_next.assert_not_called()
                    self.assertNotIn("next_url", mock_get.call_args[0][0])

    def test_stream_iterator_snapshots_log_level_and_closes_db_in_finally(self):
        """Verify stream_iterator makes zero PluginConfig ORM queries and closes DB connections in finally."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        mock_config = MagicMock()
        mock_config.enabled = True
        mock_config.settings = {
            "enabled": True,
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
            "log_level": "verbose",
        }
        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.return_value.first.return_value = mock_config
        mock_models.PluginConfig = mock_plugin_config_cls

        for scenario in ("eof", "stop_key"):
            with self.subTest(scenario=scenario):
                mock_plugin_config_cls.objects.filter.reset_mock()
                req = MagicMock()
                req.path = "/movie/testuser/testpass/101.mp4"
                req.method = "GET"
                req.headers = {}
                req.META = {}
                req.GET = {}
                user_mock = MagicMock(id=7, username="alice", stream_limit=0)

                mock_upstream = MagicMock()
                mock_upstream.status_code = 200
                mock_upstream.headers = {"Content-Type": "video/mp4", "Content-Length": "10"}
                if scenario == "stop_key":
                    mock_upstream.iter_content.return_value = [b"chunk1", b"chunk2"]
                else:
                    mock_upstream.iter_content.return_value = [b"chunk1"]

                mock_redis = MagicMock()
                mock_redis.exists.return_value = (scenario == "stop_key")
                mock_core_utils = types.ModuleType("core.utils")
                mock_redis_cls = MagicMock()
                mock_redis_cls.get_client.return_value = mock_redis
                mock_core_utils.RedisClient = mock_redis_cls

                times = iter([1000.0, 1000.0, 1006.0, 1007.0, 1008.0])
                with patch.dict(sys.modules, {"apps.plugins.models": mock_models, "core.utils": mock_core_utils}), \
                     patch.object(self.plugin_mod._http_session, "get", return_value=mock_upstream), \
                     patch.object(self.plugin_mod, "close_old_connections") as mock_close_db, \
                     patch("plugin.time.time", side_effect=lambda: next(times, 1010.0)):
                    resp = vod_views.stream_vod(req, "movie", "movie-db-1", session_id="sess_db_1", user=user_mock)
                    self.assertEqual(mock_close_db.call_count, 1)
                    calls_before_iter = mock_plugin_config_cls.objects.filter.call_count
                    list(resp.streaming_content)
                    self.assertEqual(mock_plugin_config_cls.objects.filter.call_count, calls_before_iter)
                    self.assertEqual(mock_close_db.call_count, 2)

    def test_ping_skimmarr_hits_api_version(self):
        """Verify ping_skimmarr probes /api/version instead of /."""
        self.plugin._cached_settings = {"skimmarr_base_url": "http://skimmarr:8080/"}
        mock_resp = MagicMock()
        mock_resp.getcode.return_value = 200
        mock_resp.__enter__.return_value = mock_resp
        mock_resp.__exit__.return_value = False

        with patch("urllib.request.urlopen", return_value=mock_resp) as mock_urlopen:
            res = self.plugin.run("ping_skimmarr")

        self.assertEqual(res.get("status"), "ok")
        req_obj = mock_urlopen.call_args[0][0]
        self.assertEqual(req_obj.full_url, "http://skimmarr:8080/api/version")

    def test_route_injection_and_stop_clear_url_caches_and_guard_restore(self):
        """Verify clear_url_caches is called on inject/stop, stop skips DB queries, and foreign wrappers are preserved."""
        mock_urls_mod = types.ModuleType("dispatcharr.urls")
        mock_urls_mod.urlpatterns = []
        mock_django_urls = types.ModuleType("django.urls")
        mock_clear_caches = MagicMock()
        mock_django_urls.clear_url_caches = mock_clear_caches

        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_models.PluginConfig = mock_plugin_config_cls

        with patch.dict(sys.modules, {
            "dispatcharr.urls": mock_urls_mod,
            "django.urls": mock_django_urls,
            "apps.plugins.models": mock_models,
        }):
            self.plugin._inject_hooks()
            self.assertEqual(mock_clear_caches.call_count, 1)

            mock_plugin_config_cls.objects.filter.reset_mock()
            self.plugin.stop()
            self.assertEqual(mock_clear_caches.call_count, 2)
            mock_plugin_config_cls.objects.filter.assert_not_called()

        # Now ensure stop() does NOT clobber a non-Skimmarr wrapper on stream_vod
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        vod_views._skimmarr_orig_stream_vod = self.orig_stream_vod_mock
        foreign_wrapper = MagicMock(return_value="FOREIGN_WRAPPER")
        vod_views.stream_vod = foreign_wrapper

        self.plugin.stop()
        self.assertIs(vod_views.stream_vod, foreign_wrapper)
        self.assertTrue(hasattr(vod_views, "_skimmarr_orig_stream_vod"))

    def test_is_enabled_fails_closed_when_plugin_config_deleted(self):
        """Verify is_enabled returns False when PluginConfig is queryable and returns None."""
        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.return_value.first.return_value = None
        mock_models.PluginConfig = mock_plugin_config_cls

        self.plugin._cached_settings = {"enabled": True}
        with patch.dict(sys.modules, {"apps.plugins.models": mock_models}):
            self.assertFalse(self.plugin.is_enabled())

    def test_get_provider_capacity_server_group_shared_credential_pool(self):
        """Verify ServerGroup accounts sharing credentials deduplicate pool limits while distinct logins remain independent."""
        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_account_cls = MagicMock()
        mock_m3u_mod.M3UAccount = mock_account_cls
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        p_shared_1 = MagicMock(id=101, name="A1", max_streams=3, is_active=True)
        p_shared_2 = MagicMock(id=102, name="B1", max_streams=3, is_active=True)
        p_other = MagicMock(id=103, name="C1", max_streams=2, is_active=True)
        p_unlimited = MagicMock(id=104, name="U1", max_streams=0, is_active=True)

        acc_a = MagicMock(id=1, name="AccA", locked=False, server_group_id=7)
        acc_a.profiles.filter.return_value = [p_shared_1]
        acc_b = MagicMock(id=2, name="AccB", locked=False, server_group_id=7)
        acc_b.profiles.filter.return_value = [p_shared_2]
        acc_c = MagicMock(id=3, name="AccC", locked=False, server_group_id=7)
        acc_c.profiles.filter.return_value = [p_other]
        acc_u = MagicMock(id=4, name="AccU", locked=False, server_group_id=7)
        acc_u.profiles.filter.return_value = [p_unlimited]
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc_a, acc_b, acc_c]

        fp_shared = "aaaaaaaaaaaaaaaa1111111111111111"
        fp_other = "bbbbbbbbbbbbbbbb2222222222222222"
        mock_conn_pool = types.ModuleType("apps.m3u.connection_pool")
        mock_conn_pool.profile_connections_key = lambda pid: f"profile_connections:{pid}"
        mock_conn_pool.server_group_connections_key = lambda gid, fp: f"server_group_connections:{gid}:{fp[:16]}"
        mock_conn_pool.get_profile_credential_fingerprint = lambda prof: (
            fp_other if prof.id == 103 else fp_shared
        )

        redis_data = {
            "profile_connections:101": "1",
            "profile_connections:102": "1",
            "profile_connections:103": "0",
            f"server_group_connections:7:{fp_shared[:16]}": "2",
            f"server_group_connections:7:{fp_other[:16]}": "0",
        }
        mock_redis = MagicMock()
        mock_redis.get.side_effect = lambda k: redis_data.get(k)
        mock_redis.scan_iter.return_value = iter([])
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = mock_redis
        mock_core_utils.RedisClient = mock_redis_cls

        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "apps.m3u.connection_pool": mock_conn_pool,
            "core.utils": mock_core_utils,
        }):
            data = self.plugin_mod.get_provider_capacity()

        self.assertEqual(data["status"], "ok")
        # Shared pool (max 3, active 2, avail 1) + distinct login (max 2, active 0, avail 2)
        self.assertEqual(data["total_max_streams"], 5)
        self.assertEqual(data["total_active_streams"], 2)
        self.assertEqual(data["total_available_streams"], 3)
        by_id = {p["account_id"]: p for p in data["providers"]}
        self.assertEqual(by_id[1]["available_streams"], 1)
        self.assertEqual(by_id[2]["available_streams"], 1)
        self.assertEqual(by_id[3]["available_streams"], 2)

        # Verify max_streams=0 skips credential cap (remains unlimited)
        mock_account_cls.objects.filter.return_value.prefetch_related.return_value = [acc_a, acc_u]
        with patch.dict(sys.modules, {
            "apps.m3u.models": mock_m3u_mod,
            "apps.m3u.connection_pool": mock_conn_pool,
            "core.utils": mock_core_utils,
        }):
            data_u = self.plugin_mod.get_provider_capacity()
        self.assertEqual(data_u["total_max_streams"], 999)
        self.assertGreaterEqual(data_u["total_available_streams"], 999)

    def test_dispatcharr_upstream_contract_parity(self):
        """AST-check sibling Dispatcharr repo signatures and Redis key constants when present."""
        import ast
        import os

        repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))
        dispatcharr_dir = os.path.join(repo_root, "Dispatcharr")
        if not os.path.isdir(dispatcharr_dir):
            self.skipTest("Sibling Dispatcharr repo not present")

        views_path = os.path.join(dispatcharr_dir, "apps", "proxy", "vod_proxy", "views.py")
        with open(views_path, "r", encoding="utf-8") as f:
            views_tree = ast.parse(f.read(), filename=views_path)
        stream_vod_fn = next(
            node for node in views_tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "stream_vod"
        )
        pos_args = [a.arg for a in stream_vod_fn.args.args]
        self.assertEqual(pos_args[:3], ["request", "content_type", "content_id"])
        self.assertIn("session_id", pos_args)
        self.assertIn("user", pos_args)

        pool_path = os.path.join(dispatcharr_dir, "apps", "m3u", "connection_pool.py")
        with open(pool_path, "r", encoding="utf-8") as f:
            pool_tree = ast.parse(f.read(), filename=pool_path)
        constants = {}
        pool_funcs = set()
        for node in pool_tree.body:
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        constants[tgt.id] = node.value.value
            elif isinstance(node, ast.FunctionDef):
                pool_funcs.add(node.name)
        self.assertEqual(constants.get("PROFILE_CONNECTIONS_KEY"), "profile_connections:{profile_id}")
        self.assertEqual(
            constants.get("SERVER_GROUP_CONNECTIONS_KEY"),
            "server_group_connections:{group_id}:{fingerprint}",
        )
        self.assertIn("reserve_profile_slot", pool_funcs)
        self.assertIn("release_profile_slot", pool_funcs)

        view_funcs = {
            node.name for node in views_tree.body if isinstance(node, ast.FunctionDef)
        }
        for required_fn in (
            "_get_content_and_relation",
            "_order_candidates",
            "_get_m3u_profile",
            "_build_vod_stream_url",
            "_user_from_vod_request",
            "_vod_playback_allowed",
            "_parse_preferred_vod_params",
        ):
            self.assertIn(required_fn, view_funcs)

        vod_urls_path = os.path.join(dispatcharr_dir, "apps", "proxy", "vod_proxy", "urls.py")
        with open(vod_urls_path, "r", encoding="utf-8") as f:
            vod_urls_src = f.read()
        for pattern_name in self.plugin_mod._VOD_PROXY_STREAM_PATTERN_NAMES:
            self.assertIn(f"name='{pattern_name}'", vod_urls_src)

        timeshift_views_path = os.path.join(dispatcharr_dir, "apps", "timeshift", "views.py")
        with open(timeshift_views_path, "r", encoding="utf-8") as f:
            ts_tree = ast.parse(f.read(), filename=timeshift_views_path)
        ts_constants = {}
        ts_funcs = set()
        for node in ts_tree.body:
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        ts_constants[tgt.id] = node.value.value
            elif isinstance(node, ast.FunctionDef):
                ts_funcs.add(node.name)
        self.assertEqual(ts_constants.get("_HOLD_FIELD_PREFIX"), "hold:")
        self.assertIn("_pool_active_streams", ts_funcs)
        self.assertIn("_pool_session_busy", ts_funcs)

        core_utils_path = os.path.join(dispatcharr_dir, "core", "utils.py")
        with open(core_utils_path, "r", encoding="utf-8") as f:
            cu_tree = ast.parse(f.read(), filename=core_utils_path)
        cu_names = set()
        for node in cu_tree.body:
            if isinstance(node, ast.Assign):
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        cu_names.add(tgt.id)
            elif isinstance(node, ast.FunctionDef):
                cu_names.add(node.name)
        self.assertIn("ACCEPT_MEDIA", cu_names)
        self.assertIn("dispatcharr_user_agent", cu_names)

    def _make_stateless_env(self, profiles, *, reserve_side_effect=None, network_allowed=True):
        mock_vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        mock_vod_views.network_access_allowed = MagicMock(return_value=network_allowed)
        mock_vod_views._user_from_vod_request = lambda req, user=None: user
        mock_vod_views._vod_playback_allowed = MagicMock(return_value=True)
        mock_vod_views._parse_preferred_vod_params = MagicMock(return_value=(None, None))

        account = MagicMock(id=34, name="Infinity")
        account.get_user_agent_string.return_value = "VLC/3.0.21"
        account.profiles.filter.return_value = profiles

        cand = MagicMock(m3u_account=account)
        content_obj = MagicMock(name="Movie")
        mock_vod_views._get_content_and_relation = MagicMock(return_value=(content_obj, cand, [cand]))
        mock_vod_views._order_candidates = MagicMock(return_value=[cand])

        def _fake_get_profile(acc, profile_id=None, session_id=None, restrict_to_profile_ids=None):
            for p in profiles:
                if profile_id is not None and p.id != profile_id:
                    continue
                if restrict_to_profile_ids is not None and p.id not in restrict_to_profile_ids:
                    continue
                return (p, 0)
            return None

        mock_vod_views._get_m3u_profile = MagicMock(side_effect=_fake_get_profile)
        mock_vod_views._build_vod_stream_url = MagicMock(
            side_effect=lambda c, p, ct: f"http://provider.example/movie/secretuser/secretpass/{p.id}.mkv"
        )

        mock_profile_cls = MagicMock()
        mock_profile_cls.objects.filter.return_value.values_list.return_value = [p.id for p in profiles]
        mock_vod_views.M3UAccountProfile = mock_profile_cls

        mock_conn_pool = types.ModuleType("apps.m3u.connection_pool")
        if reserve_side_effect is not None:
            mock_conn_pool.reserve_profile_slot = MagicMock(side_effect=reserve_side_effect)
        else:
            mock_conn_pool.reserve_profile_slot = MagicMock(return_value=(True, 1, None))
        mock_conn_pool.release_profile_slot = MagicMock(return_value=True)

        redis_store = {}
        mock_redis = MagicMock()
        mock_redis.setex.side_effect = lambda k, ttl, v: redis_store.__setitem__(k, v)

        def _hset(k, mapping=None):
            d = redis_store.setdefault(k, {})
            if not isinstance(d, dict):
                d = {}
                redis_store[k] = d
            for mk, mv in (mapping or {}).items():
                d[str(mk)] = str(mv)

        mock_redis.hset.side_effect = _hset
        mock_redis.hget.side_effect = lambda k, field: (
            redis_store[k].get(field) if isinstance(redis_store.get(k), dict) else None
        )
        mock_redis.hgetall.side_effect = lambda k: (
            dict(redis_store[k]) if isinstance(redis_store.get(k), dict) else {}
        )
        mock_redis.expire.side_effect = lambda k, ttl: k in redis_store
        mock_redis.exists.side_effect = lambda k: 1 if k in redis_store else 0
        mock_redis.delete.side_effect = lambda k: redis_store.pop(k, None)
        mock_redis.scan_iter.side_effect = lambda match=None, count=None: iter(
            [k for k in list(redis_store) if match is None or k.startswith(match.rstrip("*"))]
        )
        mock_core_utils = types.ModuleType("core.utils")
        mock_core_utils.RedisClient = MagicMock()
        mock_core_utils.RedisClient.get_client.return_value = mock_redis

        return mock_vod_views, mock_conn_pool, mock_core_utils, mock_redis, redis_store

    def test_proxy_vod_without_skimmarr_header_passes_through(self):
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        req = MagicMock()
        req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        req.method = "GET"
        req.headers = {"User-Agent": "VLC/3.0"}
        req.META = {}
        req.GET = {}
        req.user = None

        res = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")
        self.assertEqual(res, "ORIGINAL_STREAM_CALLED")
        self.orig_stream_vod_mock.assert_called_once()

    def test_stateless_vod_probe_mode_and_timeout_release_slot(self):
        p36 = MagicMock(id=36, name="user2", max_streams=5, is_active=True)
        vod_views, mock_pool, mock_core_utils, _mock_redis, redis_store = self._make_stateless_env([p36])

        class _FakeTimeout(Exception):
            pass

        class _FakeReqExc(Exception):
            pass

        fake_excs = types.SimpleNamespace(Timeout=_FakeTimeout, RequestException=_FakeReqExc)

        upstream_resp = MagicMock()
        upstream_resp.status_code = 206
        upstream_resp.headers = {
            "Content-Type": "video/x-matroska",
            "Content-Range": "bytes 0-3/10000",
            "Content-Length": "4",
        }
        upstream_resp.iter_content.return_value = [b"abcd"]

        fake_session = MagicMock()
        fake_session.get.return_value = upstream_resp

        req = MagicMock()
        req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        req.method = "GET"
        req.headers = {
            "X-Skimmarr-Upstream-Mode": "probe",
            "X-Skimmarr-Read-Timeout": "2",
            "Range": "bytes=0-3",
        }
        req.META = {}
        req.GET = {}
        req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod.requests, "exceptions", fake_excs, create=True
        ), patch.object(self.plugin_mod, "close_old_connections") as mock_close_db:
            resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")

        self.assertEqual(resp.status_code, 206)
        self.assertEqual(resp.content, b"abcd")
        self.assertEqual(resp["X-Skimmarr-Stateless-Proxy"], "1")
        self.assertEqual(resp["X-Skimmarr-Profile-Id"], "36")
        self.assertEqual(fake_session.get.call_args.kwargs["timeout"], (2.0, 2.0))
        mock_close_db.assert_called_once()
        mock_pool.reserve_profile_slot.assert_called_once()
        mock_pool.release_profile_slot.assert_called_once_with(36, _mock_redis)
        upstream_resp.close.assert_called_once()
        self.assertEqual(redis_store, {})

        # Verify timeout returns 504 and still releases slot & marker immediately
        mock_pool.reserve_profile_slot.reset_mock()
        mock_pool.release_profile_slot.reset_mock()
        fake_session.get.side_effect = _FakeTimeout("read timed out")
        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod.requests, "exceptions", fake_excs, create=True
        ):
            t_resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")
        self.assertEqual(t_resp.status_code, 504)
        self.assertEqual(t_resp["X-Skimmarr-Stateless-Proxy"], "1")
        self.assertEqual(t_resp["X-Skimmarr-Profile-Id"], "36")
        mock_pool.release_profile_slot.assert_called_once_with(36, _mock_redis)
        self.assertEqual(redis_store, {})

        # Verify urllib3 ReadTimeoutError wrapped inside requests ConnectionError during
        # iter_content() returns 504 (not 502) and still releases the slot & marker.
        class _FakeConnErr(_FakeReqExc):
            pass

        class _FakeReadTimeoutError(Exception):
            pass

        mock_pool.reserve_profile_slot.reset_mock()
        mock_pool.release_profile_slot.reset_mock()
        wrapped_resp = MagicMock()
        wrapped_resp.status_code = 206
        wrapped_resp.headers = {
            "Content-Type": "video/x-matroska",
            "Content-Range": "bytes 0-3/10000",
            "Content-Length": "4",
        }
        wrapped_resp.iter_content.side_effect = _FakeConnErr(
            _FakeReadTimeoutError("HTTPConnectionPool(host='p', port=80): Read timed out.")
        )
        fake_session.get.side_effect = None
        fake_session.get.return_value = wrapped_resp
        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod.requests, "exceptions", fake_excs, create=True
        ):
            w_resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")
        self.assertEqual(w_resp.status_code, 504)
        self.assertEqual(w_resp["X-Skimmarr-Stateless-Proxy"], "1")
        self.assertEqual(w_resp["X-Skimmarr-Profile-Id"], "36")
        wrapped_resp.close.assert_called_once()
        mock_pool.release_profile_slot.assert_called_once_with(36, _mock_redis)
        self.assertEqual(redis_store, {})

    def test_stateless_vod_worker_streaming_close_and_capacity_marker(self):
        p39 = MagicMock(id=39, max_streams=5, is_active=True)
        p39.name = "user3"
        vod_views, mock_pool, mock_core_utils, mock_redis, redis_store = self._make_stateless_env([p39])

        upstream_resp = MagicMock()
        upstream_resp.status_code = 206
        upstream_resp.headers = {
            "Content-Type": "video/x-matroska",
            "Content-Range": "bytes 0-9/10",
            "Content-Length": "10",
        }
        upstream_resp.iter_content.return_value = [b"12345", b"67890"]
        fake_session = MagicMock()
        fake_session.get.return_value = upstream_resp

        req = MagicMock()
        req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        req.method = "GET"
        req.headers = {
            "X-Skimmarr-Upstream-Mode": "worker",
            "X-Skimmarr-Read-Timeout": "10",
            "Range": "bytes=0-9",
        }
        req.META = {}
        req.GET = {}
        req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod, "close_old_connections"
        ) as mock_close_db, patch.object(
            self.plugin_mod, "_trigger_vod_stats_update"
        ) as mock_trigger_stats:
            resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")
            self.assertEqual(resp["X-Accel-Buffering"], "no")
            self.assertEqual(resp["X-Skimmarr-Stateless-Proxy"], "1")
            self.assertEqual(resp["X-Skimmarr-Profile-Id"], "39")
            self.assertEqual(fake_session.get.call_args.kwargs["timeout"], (10.0, 10.0))
            self.assertEqual(mock_close_db.call_count, 1)
            self.assertEqual(mock_trigger_stats.call_count, 1)

            # While active, worker registers a Dispatcharr vod_persistent_connection:skimmarr_w_* hash
            self.assertEqual(len(redis_store), 1)
            worker_key = next(iter(redis_store))
            self.assertTrue(worker_key.startswith("vod_persistent_connection:skimmarr_w_"))
            worker_session_id = worker_key.replace("vod_persistent_connection:", "", 1)
            self.assertNotIn(":", worker_session_id)
            worker_data = redis_store[worker_key]
            self.assertEqual(worker_data["user_id"], "skimmarr")
            with self.assertRaises(ValueError):
                int(worker_data["user_id"])
            self.assertEqual(worker_data["m3u_profile_id"], "39")
            self.assertEqual(worker_data["m3u_profile_name"], "user3")
            self.assertEqual(worker_data["content_obj_type"], "movie")
            self.assertEqual(worker_data["content_uuid"], "11111111-1111-1111-1111-111111111111")
            self.assertEqual(worker_data["connection_type"], "skimmarr_stateless")
            self.assertEqual(worker_data["active_streams"], "1")
            self.assertTrue(worker_data["client_user_agent"].startswith("Skimmarr Worker"))
            self.assertEqual(worker_data["total_content_size"], "10")

            mock_m3u_mod = types.ModuleType("apps.m3u.models")
            mock_m3u_mod.M3UAccount = MagicMock()
            mock_m3u_mod.M3UAccount.objects.filter.return_value.prefetch_related.return_value = []
            mock_m3u_mod.M3UAccountProfile = MagicMock()
            with patch.dict(sys.modules, {"apps.m3u.models": mock_m3u_mod}):
                cap = self.plugin_mod.get_provider_capacity()
                self.assertEqual(cap["vod_streams"], 1)
                self.assertEqual(cap["vod_clients"], 0)

                # Adding a viewer connection and a probe marker verifies no double-counting
                redis_store["vod_persistent_connection:vod_viewer1"] = {
                    "active_streams": "1",
                    "user_id": "42",
                }
                redis_store["skimmarr:stateless_vod:probe1"] = "39"
                cap2 = self.plugin_mod.get_provider_capacity()
                self.assertEqual(cap2["vod_clients"], 1)
                self.assertEqual(cap2["vod_streams"], 2)
                redis_store.pop("vod_persistent_connection:vod_viewer1", None)
                redis_store.pop("skimmarr:stateless_vod:probe1", None)

            # Consume iterator and call close() twice; release_profile_slot and stats update fire once each.
            chunks = list(resp.streaming_content)
            self.assertEqual(b"".join(chunks), b"1234567890")
            resp.close()
            resp.close()
            self.assertEqual(mock_trigger_stats.call_count, 2)

        mock_pool.release_profile_slot.assert_called_once_with(39, mock_redis)
        self.assertEqual(redis_store, {})

        # Verify response.close() without iterating still releases the slot and cleans up Redis.
        mock_pool.reserve_profile_slot.reset_mock()
        mock_pool.release_profile_slot.reset_mock()
        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod, "_trigger_vod_stats_update"
        ) as mock_trigger_stats2:
            resp2 = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")
            resp2.close()
            self.assertEqual(mock_trigger_stats2.call_count, 2)
        mock_pool.release_profile_slot.assert_called_once_with(39, mock_redis)
        self.assertEqual(redis_store, {})

    def test_stateless_vod_worker_stop_key_and_probe_isolation(self):
        p39 = MagicMock(id=39, max_streams=5, is_active=True)
        p39.name = "user3"
        vod_views, mock_pool, mock_core_utils, mock_redis, redis_store = self._make_stateless_env([p39])

        # 1. Probe mode keeps only skimmarr:stateless_vod:* markers (never vod_persistent_connection:*)
        seen_keys_during_probe = []
        probe_resp = MagicMock()
        probe_resp.status_code = 206
        probe_resp.headers = {
            "Content-Type": "video/x-matroska",
            "Content-Range": "bytes 0-3/10000",
            "Content-Length": "4",
        }

        def _probe_iter(chunk_size=16384):
            seen_keys_during_probe.extend(list(redis_store.keys()))
            yield b"abcd"

        probe_resp.iter_content.side_effect = _probe_iter
        fake_session = MagicMock()
        fake_session.get.return_value = probe_resp

        probe_req = MagicMock()
        probe_req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        probe_req.method = "GET"
        probe_req.headers = {
            "X-Skimmarr-Upstream-Mode": "probe",
            "Range": "bytes=0-3",
        }
        probe_req.META = {}
        probe_req.GET = {}
        probe_req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod, "_trigger_vod_stats_update"
        ) as mock_trigger_probe:
            resp = vod_views.stream_vod(probe_req, "movie", "11111111-1111-1111-1111-111111111111")
        self.assertEqual(resp.status_code, 206)
        self.assertEqual(len(seen_keys_during_probe), 1)
        self.assertTrue(seen_keys_during_probe[0].startswith("skimmarr:stateless_vod:"))
        self.assertFalse(any(k.startswith("vod_persistent_connection:") for k in seen_keys_during_probe))
        mock_trigger_probe.assert_not_called()
        self.assertEqual(redis_store, {})

        # 2. Stop key set before first chunk terminates worker immediately and cleans up
        mock_pool.release_profile_slot.reset_mock()
        worker_resp_pre = MagicMock()
        worker_resp_pre.status_code = 206
        worker_resp_pre.headers = {
            "Content-Type": "video/x-matroska",
            "Content-Range": "bytes 0-9/10",
            "Content-Length": "10",
        }
        worker_resp_pre.iter_content.return_value = [b"12345", b"67890"]
        fake_session.get.return_value = worker_resp_pre

        worker_req = MagicMock()
        worker_req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        worker_req.method = "GET"
        worker_req.headers = {
            "X-Skimmarr-Upstream-Mode": "worker",
            "Range": "bytes=0-9",
        }
        worker_req.META = {}
        worker_req.GET = {}
        worker_req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod, "_trigger_vod_stats_update"
        ):
            resp_pre = vod_views.stream_vod(worker_req, "movie", "11111111-1111-1111-1111-111111111111")
            w_key = next(iter(redis_store))
            w_sid = w_key.replace("vod_persistent_connection:", "", 1)
            stop_key = f"vod_proxy:client:{w_sid}:stop"
            redis_store[stop_key] = "true"
            self.assertEqual(list(resp_pre.streaming_content), [])
            resp_pre.close()

        worker_resp_pre.close.assert_called_once()
        mock_pool.release_profile_slot.assert_called_once_with(39, mock_redis)
        self.assertEqual(redis_store, {})

        # 3. Stop key set mid-stream terminates worker on the periodic refresh and cleans up
        mock_pool.release_profile_slot.reset_mock()
        worker_resp_mid = MagicMock()
        worker_resp_mid.status_code = 206
        worker_resp_mid.headers = {
            "Content-Type": "video/x-matroska",
            "Content-Range": "bytes 0-14/15",
            "Content-Length": "15",
        }
        mid_stop_key_holder = []

        def _mid_iter(chunk_size=65536):
            yield b"12345"
            redis_store[mid_stop_key_holder[0]] = "true"
            yield b"67890"
            yield b"abcde"

        worker_resp_mid.iter_content.side_effect = _mid_iter
        fake_session.get.return_value = worker_resp_mid

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session), patch.object(
            self.plugin_mod, "_trigger_vod_stats_update"
        ), patch.object(self.plugin_mod, "STATELESS_VOD_WORKER_REFRESH_INTERVAL", 0.0):
            resp_mid = vod_views.stream_vod(worker_req, "movie", "11111111-1111-1111-1111-111111111111")
            w_key = next(iter(redis_store))
            w_sid = w_key.replace("vod_persistent_connection:", "", 1)
            mid_stop_key_holder.append(f"vod_proxy:client:{w_sid}:stop")
            chunks = list(resp_mid.streaming_content)
            resp_mid.close()

        self.assertEqual(chunks, [b"12345"])
        worker_resp_mid.close.assert_called_once()
        mock_pool.release_profile_slot.assert_called_once_with(39, mock_redis)
        self.assertEqual(redis_store, {})

    def test_stateless_vod_exclude_profile_fallback_and_reserve_race(self):
        p36 = MagicMock(id=36, name="user2", max_streams=5, is_active=True)
        p39 = MagicMock(id=39, name="user3", max_streams=5, is_active=True)
        # First call selects p39 (excluding p36); reserve fails once on p39 -> retry falls back to p36!
        calls = []

        def _reserve(prof, _redis):
            calls.append(prof.id)
            if prof.id == 39:
                return (False, 5, "profile_full")
            return (True, 1, None)

        vod_views, mock_pool, mock_core_utils, mock_redis, _store = self._make_stateless_env(
            [p36, p39], reserve_side_effect=_reserve
        )
        upstream_resp = MagicMock()
        upstream_resp.status_code = 206
        upstream_resp.headers = {"Content-Length": "4"}
        upstream_resp.iter_content.return_value = [b"test"]
        fake_session = MagicMock()
        fake_session.get.return_value = upstream_resp

        req = MagicMock()
        req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        req.method = "GET"
        req.headers = {
            "X-Skimmarr-Upstream-Mode": "probe",
            "X-Skimmarr-Exclude-Profiles": "36",
            "Range": "bytes=0-3",
        }
        req.META = {}
        req.GET = {}
        req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session):
            resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")

        self.assertEqual(resp.status_code, 206)
        self.assertEqual(resp["X-Skimmarr-Profile-Id"], "36")
        self.assertEqual(calls, [39, 36])
        # Verify first call passed restrict_to_profile_ids={39} and session_id=None (Trimarr-aware)
        first_call = vod_views._get_m3u_profile.call_args_list[0]
        self.assertIsNone(first_call.kwargs["session_id"])
        self.assertEqual(first_call.kwargs["restrict_to_profile_ids"], {39})
        mock_pool.release_profile_slot.assert_called_once_with(36, mock_redis)

    def test_stateless_vod_network_gate_and_deleted_config_fail_closed(self):
        p36 = MagicMock(id=36, name="user2", max_streams=5, is_active=True)
        vod_views, mock_pool, mock_core_utils, _mock_redis, _store = self._make_stateless_env(
            [p36], network_allowed=False
        )
        req = MagicMock()
        req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        req.method = "GET"
        req.headers = {"X-Skimmarr-Upstream-Mode": "probe"}
        req.META = {}
        req.GET = {}
        req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }):
            resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")
        self.assertEqual(resp.status_code, 403)

        # Deleted PluginConfig fails closed to orig_stream_vod
        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.return_value.first.return_value = None
        mock_models.PluginConfig = mock_plugin_config_cls
        with patch.dict(sys.modules, {"apps.plugins.models": mock_models}):
            res = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")
        self.assertEqual(res, "ORIGINAL_STREAM_CALLED")

    def test_hot_reload_replaces_vod_proxy_urls_and_dispatcharr_routes(self):
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        mock_vod_urls = types.ModuleType("apps.proxy.vod_proxy.urls")
        mock_vod_urls.stream_vod = self.orig_stream_vod_mock
        p1 = types.SimpleNamespace(name="vod_stream", callback=self.orig_stream_vod_mock)
        p2 = types.SimpleNamespace(name="vod_stream_with_session", callback=self.orig_stream_vod_mock)
        p_stats = types.SimpleNamespace(name="vod_stats", callback=MagicMock())
        mock_vod_urls.urlpatterns = [p1, p2, p_stats]

        mock_urls_mod = types.ModuleType("dispatcharr.urls")
        stale_cb = MagicMock()
        mock_urls_mod.urlpatterns = [
            types.SimpleNamespace(name="skimmarr_provider_capacity", pattern="plugins/skimmarr/provider-capacity", callback=stale_cb),
        ]
        mock_django_urls = types.ModuleType("django.urls")
        mock_clear_caches = MagicMock()
        mock_django_urls.clear_url_caches = mock_clear_caches

        with patch.dict(sys.modules, {
            "apps.proxy.vod_proxy.urls": mock_vod_urls,
            "dispatcharr.urls": mock_urls_mod,
            "django.urls": mock_django_urls,
        }):
            self.plugin._inject_hooks()
            self.assertIs(mock_vod_urls.stream_vod, vod_views.stream_vod)
            self.assertIs(p1.callback, vod_views.stream_vod)
            self.assertIs(p2.callback, vod_views.stream_vod)
            self.assertIsNot(p_stats.callback, vod_views.stream_vod)
            self.assertEqual(len(mock_urls_mod.urlpatterns), 2)
            # Old stale callback replaced cleanly with current provider_capacity_view
            self.assertTrue(all(p.callback is not stale_cb for p in mock_urls_mod.urlpatterns))
            # Calling _inject_hooks again without stop() keeps exactly 2 routes (no duplicates)
            self.plugin._inject_hooks()
            self.assertEqual(len(mock_urls_mod.urlpatterns), 2)

            res = self.plugin.run("status_check")
            self.assertTrue(res["vod_proxy_urls_hooked"])
            self.assertTrue(res["routes_installed"])
            self.assertEqual(res["version"], "1.4.5")

            # stop() restores vod_proxy.urls callbacks and removes injected routes
            self.plugin.stop()
            self.assertIs(mock_vod_urls.stream_vod, self.orig_stream_vod_mock)
            self.assertIs(p1.callback, self.orig_stream_vod_mock)
            self.assertIs(p2.callback, self.orig_stream_vod_mock)
            self.assertEqual(mock_urls_mod.urlpatterns, [])

    def test_stateless_vod_uses_dispatcharr_accept_media_and_user_agent(self):
        p36 = MagicMock(id=36, name="user2", max_streams=5, is_active=True)
        vod_views, mock_pool, mock_core_utils, _mock_redis, _store = self._make_stateless_env([p36])
        vod_views._get_content_and_relation.return_value[1].m3u_account.get_user_agent_string.return_value = ""
        mock_core_utils.ACCEPT_MEDIA = "video/*, audio/*, application/octet-stream, */*;q=0.1"
        mock_core_utils.dispatcharr_user_agent = MagicMock(return_value="Dispatcharr/0.35.0")

        upstream_resp = MagicMock()
        upstream_resp.status_code = 206
        upstream_resp.headers = {"Content-Length": "4"}
        upstream_resp.iter_content.return_value = [b"test"]
        fake_session = MagicMock()
        fake_session.get.return_value = upstream_resp

        req = MagicMock()
        req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        req.method = "GET"
        req.headers = {"X-Skimmarr-Upstream-Mode": "probe", "Range": "bytes=0-3"}
        req.META = {}
        req.GET = {}
        req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session):
            resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")

        self.assertEqual(resp.status_code, 206)
        sent_headers = fake_session.get.call_args.kwargs["headers"]
        self.assertEqual(sent_headers["Accept"], "video/*, audio/*, application/octet-stream, */*;q=0.1")
        self.assertEqual(sent_headers["User-Agent"], "Dispatcharr/0.35.0")

    def test_stateless_vod_soft_exclude_fallback_beyond_three_profile_races(self):
        """With 4+ profiles where 3 non-excluded profiles race to full, reservation retries must still reach the soft-excluded profile."""
        profiles = [
            MagicMock(id=101, name="p1", max_streams=1, is_active=True),
            MagicMock(id=102, name="p2", max_streams=1, is_active=True),
            MagicMock(id=103, name="p3", max_streams=1, is_active=True),
            MagicMock(id=104, name="p4", max_streams=1, is_active=True),
        ]
        vod_views, mock_pool, mock_core_utils, _mock_redis, _store = self._make_stateless_env(profiles)

        def reserve_side_effect(profile, _redis):
            if profile.id in (101, 102, 103):
                return (False, 1, "limit_reached")
            return (True, 1, None)

        mock_pool.reserve_profile_slot.side_effect = reserve_side_effect

        upstream_resp = MagicMock()
        upstream_resp.status_code = 206
        upstream_resp.headers = {"Content-Length": "4"}
        upstream_resp.iter_content.return_value = [b"test"]
        fake_session = MagicMock()
        fake_session.get.return_value = upstream_resp

        req = MagicMock()
        req.path = "/proxy/vod/movie/11111111-1111-1111-1111-111111111111"
        req.method = "GET"
        req.headers = {
            "X-Skimmarr-Upstream-Mode": "probe",
            "X-Skimmarr-Exclude-Profiles": "104",
            "Range": "bytes=0-3",
        }
        req.META = {}
        req.GET = {}
        req.user = None

        with patch.dict(sys.modules, {
            "apps.m3u.connection_pool": mock_pool,
            "core.utils": mock_core_utils,
        }), patch.object(self.plugin_mod, "_get_http_session", return_value=fake_session):
            resp = vod_views.stream_vod(req, "movie", "11111111-1111-1111-1111-111111111111")

        self.assertEqual(resp.status_code, 206)
        self.assertEqual(resp["X-Skimmarr-Profile-Id"], "104")
        mock_pool.release_profile_slot.assert_called_once()

    def test_sibling_worker_gc_unload_restores_hooks_and_routes(self):
        import gc

        self.plugin.stop()
        del self.plugin

        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        mock_vod_urls = types.ModuleType("apps.proxy.vod_proxy.urls")
        mock_vod_urls.stream_vod = self.orig_stream_vod_mock
        p_vod = types.SimpleNamespace(
            name="vod_stream",
            callback=self.orig_stream_vod_mock,
            lookup_str="apps.proxy.vod_proxy.views.stream_vod",
        )
        mock_vod_urls.urlpatterns = [p_vod]

        mock_urls_mod = types.ModuleType("dispatcharr.urls")
        mock_urls_mod.urlpatterns = []
        mock_django_urls = types.ModuleType("django.urls")
        mock_clear_caches = MagicMock()
        mock_django_urls.clear_url_caches = mock_clear_caches
        mock_session = MagicMock()

        with patch.dict(sys.modules, {
            "apps.proxy.vod_proxy.urls": mock_vod_urls,
            "dispatcharr.urls": mock_urls_mod,
            "django.urls": mock_django_urls,
        }), patch.object(self.plugin_mod, "_http_session", mock_session):
            sibling_instance = self.plugin_mod.Plugin()
            self.assertIsNot(vod_views.stream_vod, self.orig_stream_vod_mock)
            self.assertIs(mock_vod_urls.stream_vod, vod_views.stream_vod)
            self.assertNotIn("lookup_str", p_vod.__dict__)
            self.assertEqual(len(mock_urls_mod.urlpatterns), 2)
            self.assertIs(self.plugin_mod.ACTIVE_PLUGIN, sibling_instance)
            caches_after_inject = mock_clear_caches.call_count
            self.assertGreaterEqual(caches_after_inject, 1)

            # Simulate sibling worker dropping the plugin from PluginManager._registry without stop()
            del sibling_instance
            gc.collect()

            self.assertIs(vod_views.stream_vod, self.orig_stream_vod_mock)
            self.assertFalse(hasattr(vod_views, "_skimmarr_orig_stream_vod"))
            self.assertIs(mock_vod_urls.stream_vod, self.orig_stream_vod_mock)
            self.assertIs(p_vod.callback, self.orig_stream_vod_mock)
            self.assertEqual(mock_urls_mod.urlpatterns, [])
            self.assertGreater(mock_clear_caches.call_count, caches_after_inject)
            self.assertIsNone(self.plugin_mod.ACTIVE_PLUGIN)
            mock_session.close.assert_called_once()

    def test_hot_update_without_stop_preserves_new_instance_on_old_gc_and_stop(self):
        import gc

        self.plugin.stop()
        del self.plugin

        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        mock_vod_urls = types.ModuleType("apps.proxy.vod_proxy.urls")
        mock_vod_urls.stream_vod = self.orig_stream_vod_mock
        p_vod = types.SimpleNamespace(name="vod_stream", callback=self.orig_stream_vod_mock)
        mock_vod_urls.urlpatterns = [p_vod]

        mock_urls_mod = types.ModuleType("dispatcharr.urls")
        mock_urls_mod.urlpatterns = []
        mock_django_urls = types.ModuleType("django.urls")
        mock_django_urls.clear_url_caches = MagicMock()
        mock_session = MagicMock()

        with patch.dict(sys.modules, {
            "apps.proxy.vod_proxy.urls": mock_vod_urls,
            "dispatcharr.urls": mock_urls_mod,
            "django.urls": mock_django_urls,
        }), patch.object(self.plugin_mod, "_http_session", mock_session):
            p1 = self.plugin_mod.Plugin()
            p1_wrapper = vod_views.stream_vod
            p2 = self.plugin_mod.Plugin()
            p2_wrapper = vod_views.stream_vod
            p2_route_cbs = {p.callback for p in mock_urls_mod.urlpatterns}

            self.assertIsNot(p1_wrapper, p2_wrapper)
            self.assertEqual(len(mock_urls_mod.urlpatterns), 2)
            self.assertIs(self.plugin_mod.ACTIVE_PLUGIN, p2)

            # Dropping p1 without stop() must NOT touch p2's hooks, routes, or HTTP session
            del p1
            gc.collect()
            self.assertIs(vod_views.stream_vod, p2_wrapper)
            self.assertIs(mock_vod_urls.stream_vod, p2_wrapper)
            self.assertIs(p_vod.callback, p2_wrapper)
            self.assertEqual({p.callback for p in mock_urls_mod.urlpatterns}, p2_route_cbs)
            self.assertIs(self.plugin_mod.ACTIVE_PLUGIN, p2)
            mock_session.close.assert_not_called()

            # Explicit stop() on a superseded still-alive instance must NOT clobber p3 either
            p3 = self.plugin_mod.Plugin()
            p3_wrapper = vod_views.stream_vod
            p3_route_cbs = {p.callback for p in mock_urls_mod.urlpatterns}
            p2.stop(context={"reason": "reload"})
            self.assertIs(vod_views.stream_vod, p3_wrapper)
            self.assertIs(mock_vod_urls.stream_vod, p3_wrapper)
            self.assertIs(p_vod.callback, p3_wrapper)
            self.assertEqual({p.callback for p in mock_urls_mod.urlpatterns}, p3_route_cbs)
            self.assertIs(self.plugin_mod.ACTIVE_PLUGIN, p3)
            mock_session.close.assert_not_called()

            p3.stop()
            self.assertIs(vod_views.stream_vod, self.orig_stream_vod_mock)
            self.assertEqual(mock_urls_mod.urlpatterns, [])
            mock_session.close.assert_called_once()

    def test_guarded_routes_self_unhook_on_disable_or_delete_and_stay_up_for_xc_toggle(self):
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        mock_vod_urls = types.ModuleType("apps.proxy.vod_proxy.urls")
        mock_vod_urls.stream_vod = self.orig_stream_vod_mock
        p_vod = types.SimpleNamespace(name="vod_stream", callback=self.orig_stream_vod_mock)
        mock_vod_urls.urlpatterns = [p_vod]
        mock_urls_mod = types.ModuleType("dispatcharr.urls")
        mock_urls_mod.urlpatterns = []
        mock_django_urls = types.ModuleType("django.urls")
        mock_clear_caches = MagicMock()
        mock_django_urls.clear_url_caches = mock_clear_caches

        mock_models = types.ModuleType("apps.plugins.models")
        mock_cfg = MagicMock(enabled=True, settings={"enabled": False})
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.return_value.first.return_value = mock_cfg
        mock_models.PluginConfig = mock_plugin_config_cls

        mock_m3u_mod = types.ModuleType("apps.m3u.models")
        mock_m3u_mod.M3UAccount = MagicMock()
        mock_m3u_mod.M3UAccount.objects.filter.return_value.prefetch_related.return_value = []
        mock_m3u_mod.M3UAccountProfile = MagicMock()

        req = MagicMock()
        req.GET = {}
        req.path = "/movie/u/p/1.mp4"
        req.headers = {}

        with patch.dict(sys.modules, {
            "apps.proxy.vod_proxy.urls": mock_vod_urls,
            "dispatcharr.urls": mock_urls_mod,
            "django.urls": mock_django_urls,
            "apps.plugins.models": mock_models,
            "apps.m3u.models": mock_m3u_mod,
        }):
            self.plugin._inject_hooks()
            route_map = {p.name: p.callback for p in mock_urls_mod.urlpatterns}

            # In-plugin XC toggle off: routes stay live (200), stream_vod passes through without unhooking
            self.assertEqual(route_map["skimmarr_provider_capacity"](req).status_code, 200)
            self.assertEqual(route_map["skimmarr_vod_metadata"](req).status_code, 200)
            self.assertEqual(vod_views.stream_vod(req, "movie", "m1"), "ORIGINAL_STREAM_CALLED")
            self.assertIsNot(vod_views.stream_vod, self.orig_stream_vod_mock)
            self.assertEqual(len(mock_urls_mod.urlpatterns), 2)

            # Dispatcharr PluginConfig disabled: hitting provider-capacity returns 404 and self-unhooks
            mock_cfg.enabled = False
            caches_before = mock_clear_caches.call_count
            self.assertEqual(route_map["skimmarr_provider_capacity"](req).status_code, 404)
            self.assertIs(vod_views.stream_vod, self.orig_stream_vod_mock)
            self.assertIs(mock_vod_urls.stream_vod, self.orig_stream_vod_mock)
            self.assertEqual(mock_urls_mod.urlpatterns, [])
            self.assertGreater(mock_clear_caches.call_count, caches_before)

            # Re-hook and test PluginConfig deleted (None) via vod-metadata route
            mock_cfg.enabled = True
            self.plugin._inject_hooks()
            route_map = {p.name: p.callback for p in mock_urls_mod.urlpatterns}
            mock_plugin_config_cls.objects.filter.return_value.first.return_value = None
            caches_before = mock_clear_caches.call_count
            self.assertEqual(route_map["skimmarr_vod_metadata"](req).status_code, 404)
            self.assertIs(vod_views.stream_vod, self.orig_stream_vod_mock)
            self.assertEqual(mock_urls_mod.urlpatterns, [])
            self.assertGreater(mock_clear_caches.call_count, caches_before)

    def test_stream_vod_self_unhooks_when_plugin_config_disabled_or_deleted(self):
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        mock_vod_urls = types.ModuleType("apps.proxy.vod_proxy.urls")
        mock_vod_urls.stream_vod = self.orig_stream_vod_mock
        p_vod = types.SimpleNamespace(name="vod_stream", callback=self.orig_stream_vod_mock)
        mock_vod_urls.urlpatterns = [p_vod]
        mock_urls_mod = types.ModuleType("dispatcharr.urls")
        mock_urls_mod.urlpatterns = []
        mock_django_urls = types.ModuleType("django.urls")
        mock_django_urls.clear_url_caches = MagicMock()

        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.return_value.first.return_value = None
        mock_models.PluginConfig = mock_plugin_config_cls

        req = MagicMock()
        req.path = "/movie/u/p/1.mp4"
        req.headers = {}
        req.GET = {}

        with patch.dict(sys.modules, {
            "apps.proxy.vod_proxy.urls": mock_vod_urls,
            "dispatcharr.urls": mock_urls_mod,
            "django.urls": mock_django_urls,
            "apps.plugins.models": mock_models,
        }):
            self.plugin._inject_hooks()
            res = vod_views.stream_vod(req, "movie", "m1")
            self.assertEqual(res, "ORIGINAL_STREAM_CALLED")
            self.assertIs(vod_views.stream_vod, self.orig_stream_vod_mock)
            self.assertIs(mock_vod_urls.stream_vod, self.orig_stream_vod_mock)
            self.assertEqual(mock_urls_mod.urlpatterns, [])


if __name__ == "__main__":
    unittest.main()
