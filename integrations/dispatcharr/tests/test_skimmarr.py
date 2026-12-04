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
            if hasattr(mock_proxy_utils, "_skimmarr_orig_get_user_active_connections"):
                mock_proxy_utils.get_user_active_connections = mock_proxy_utils._skimmarr_orig_get_user_active_connections
                delattr(mock_proxy_utils, "_skimmarr_orig_get_user_active_connections")
        sys.modules.pop("apps.plugins.models", None)

    def test_hook_injection(self):
        """Verify stream_vod and get_user_active_connections are wrapped and originals preserved."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        proxy_utils = sys.modules["apps.proxy.utils"]
        self.assertTrue(hasattr(vod_views, "_skimmarr_orig_stream_vod"))
        self.assertNotEqual(vod_views.stream_vod, self.orig_stream_vod_mock)
        self.assertTrue(hasattr(proxy_utils, "_skimmarr_orig_get_user_active_connections"))
        self.assertNotEqual(proxy_utils.get_user_active_connections, self.orig_get_user_active_conns_mock)

    def test_delivery_mode_default_is_proxy(self):
        """Verify delivery_mode default setting is 'proxy'."""
        self.assertEqual(self.plugin_mod.DEFAULT_SETTINGS["delivery_mode"], "proxy")
        self.assertEqual(self.plugin.get_setting("delivery_mode"), "proxy")

    def test_xc_movie_redirection(self):
        """Verify XC movie requests are intercepted and redirected to Skimmarr in redirect mode."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/testuser/testpass/101.mp4"
        req.headers = {}
        req.GET = {}
        req.user = None

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "https://skimmarr.domain.ca",
            "dispatcharr_stream_url": "https://dp.domain.ca",
        }

        resp = vod_views.stream_vod(req, "movie", "movie-uuid-999")

        # Must not call the original upstream stream
        self.orig_stream_vod_mock.assert_not_called()

        # Must return an HTTP 302 redirect
        self.assertEqual(resp.status_code, 302)
        location = resp["Location"]

        # Expected target URL embedded in Skimmarr ?url= query parameter
        self.assertTrue(location.startswith("https://skimmarr.domain.ca/stream?url="))
        extracted_url = unquote(location.split("url=")[1])
        self.assertEqual(extracted_url, "https://dp.domain.ca/proxy/vod/movie/movie-uuid-999")

    def test_xc_series_episode_redirection(self):
        """Verify XC episode requests are intercepted and redirected to Skimmarr in redirect mode."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/series/testuser/testpass/555.mkv"
        req.headers = {}
        req.GET = {}
        req.user = None

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "https://skimmarr.domain.ca",
            "dispatcharr_stream_url": "https://dp.domain.ca",
        }

        resp = vod_views.stream_vod(req, "episode", "ep-uuid-456")

        self.orig_stream_vod_mock.assert_not_called()
        self.assertEqual(resp.status_code, 302)

        location = resp["Location"]
        extracted_url = unquote(location.split("url=")[1])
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
            "delivery_mode": "redirect",
            "skimmarr_base_url": "https://skimmarr.domain.ca",
            "dispatcharr_stream_url": "https://dp.domain.ca",
            "prehydrate_count": 2,
        }

        with patch.object(self.plugin, "get_next_episode_urls", return_value=["http://dp/next1", "http://dp/next2"]) as mock_next:
            resp = vod_views.stream_vod(req, "episode", "ep-uuid-456")
            mock_next.assert_not_called()

        self.assertEqual(resp.status_code, 302)
        location = resp["Location"]
        self.assertNotIn("next_url", location)
        self.assertIn("url=", location)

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
            "delivery_mode": "proxy",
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
        }
        mock_upstream.iter_content.return_value = [b"chunk1", b"chunk2"]

        with patch("requests.get", return_value=mock_upstream) as mock_get:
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
            self.assertEqual(call_kwargs.get("timeout"), 10)

            # Response verification
            self.assertEqual(resp.status_code, 206)
            self.assertEqual(resp["X-Accel-Buffering"], "no")
            self.assertEqual(resp["Content-Type"], "video/mp4")
            self.assertEqual(resp["Content-Range"], "bytes 100-200/5000")
            self.assertEqual(resp["Content-Length"], "101")
            self.assertEqual(resp["Accept-Ranges"], "bytes")
            self.assertEqual(resp["Cache-Control"], "no-cache")
            self.assertEqual(resp["Connection"], "keep-alive")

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
            "delivery_mode": "proxy",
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

        with patch("requests.get", return_value=mock_upstream):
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
            "delivery_mode": "proxy",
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
            # delivery_mode omitted to test default fallback
        }

        mock_upstream = MagicMock()
        mock_upstream.status_code = 200
        mock_upstream.headers = {"Content-Type": "video/mp4"}
        mock_upstream.iter_content.return_value = [b"data"]

        with patch("requests.get", return_value=mock_upstream) as mock_get:
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-999")

            mock_get.assert_called_once()
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp["X-Accel-Buffering"], "no")

    def test_redirect_mode_with_user_parameter(self):
        """Verify redirect mode appends &user=alice when user object is provided."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/alice/pass123/101.mp4"
        req.headers = {}
        req.GET = {}

        user_mock = MagicMock()
        user_mock.id = 10
        user_mock.username = "alice"
        user_mock.stream_limit = 0  # unlimited
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        resp = vod_views.stream_vod(req, "movie", "movie-uuid-123", user=user_mock)

        self.assertEqual(resp.status_code, 302)
        location = resp["Location"]
        self.assertTrue(location.endswith("&user=alice"))

    def test_redirect_mode_stream_limit_rejection_429(self):
        """Verify redirect mode returns 429 when user stream limit is reached or exceeded."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        proxy_utils = sys.modules["apps.proxy.utils"]

        req = MagicMock()
        req.path = "/movie/alice/pass123/101.mp4"
        req.headers = {}
        req.GET = {}

        user_mock = MagicMock()
        user_mock.id = 10
        user_mock.username = "alice"
        user_mock.stream_limit = 1  # max 1 concurrent stream
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        # Mock proxy_utils.get_user_active_connections to return 1 active session
        self.orig_get_user_active_conns_mock.return_value = [
            {"media_id": "live-channel-1", "client_id": "c1", "connected_at": time.time(), "type": "live"}
        ]

        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = []

        with patch("requests.get", return_value=mock_resp):
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-123", user=user_mock)

        self.assertEqual(resp.status_code, 429)
        data = json.loads(resp.content) if hasattr(resp, "content") else resp.json()
        self.assertIn("Stream limit exceeded (1 concurrent streams allowed)", data["error"])

    def test_redirect_mode_within_stream_limit_allowed(self):
        """Verify redirect mode allows playback when user is below stream limit."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/alice/pass123/101.mp4"
        req.headers = {}
        req.GET = {}

        user_mock = MagicMock()
        user_mock.id = 10
        user_mock.username = "alice"
        user_mock.stream_limit = 2  # limit is 2
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        # 1 active session in Dispatcharr
        self.orig_get_user_active_conns_mock.return_value = [
            {"media_id": "live-channel-1", "client_id": "c1", "connected_at": time.time(), "type": "live"}
        ]

        # 0 sessions in Skimmarr
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = []

        with patch("requests.get", return_value=mock_resp):
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-123", user=user_mock)

            self.assertEqual(resp.status_code, 302)
            self.assertTrue(resp["Location"].endswith("&user=alice"))

    def test_get_user_active_connections_merges_skimmarr_sessions(self):
        """
        Verify get_user_active_connections merges active sessions from Skimmarr
        when delivery_mode is 'redirect', with 2-second caching.
        """
        proxy_utils = sys.modules["apps.proxy.utils"]

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        # Populate user cache for user_id 5 -> "charlie"
        self.plugin._user_cache[5] = "charlie"

        # Dispatcharr native active streams
        self.orig_get_user_active_conns_mock.return_value = [
            {"media_id": "chan-99", "client_id": "client-99", "connected_at": 1000.0, "type": "live"}
        ]

        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "count": 1,
            "user": "charlie",
            "sessions": [{"id": "sc-session-42", "key": "movie-cache-key-101"}],
        }

        with patch("requests.get", return_value=mock_resp) as mock_get:
            conns = proxy_utils.get_user_active_connections(user_id=5)

            # Check HTTP call was made
            mock_get.assert_called_once_with(
                "http://skimmarr:8080/api/sessions?user=charlie",
                timeout=2,
            )

            # Check merged connections
            self.assertEqual(len(conns), 2)
            self.assertEqual(conns[0]["type"], "live")
            self.assertEqual(conns[0]["media_id"], "chan-99")
            self.assertEqual(conns[1]["type"], "vod")
            self.assertEqual(conns[1]["media_id"], "movie-cache-key-101")
            self.assertEqual(conns[1]["client_id"], "sc-session-42")

            # Test 2-second in-memory cache: second call does not query HTTP again
            mock_get.reset_mock()
            conns_cached = proxy_utils.get_user_active_connections(user_id=5)
            mock_get.assert_not_called()
            self.assertEqual(len(conns_cached), 2)

    def test_get_user_active_connections_in_proxy_mode_does_not_query_skimmarr(self):
        """Verify get_user_active_connections does NOT query Skimmarr in proxy mode."""
        proxy_utils = sys.modules["apps.proxy.utils"]

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "proxy",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        self.plugin._user_cache[5] = "charlie"
        self.orig_get_user_active_conns_mock.return_value = [
            {"media_id": "chan-99", "client_id": "client-99", "connected_at": 1000.0, "type": "live"}
        ]

        with patch("requests.get") as mock_get:
            conns = proxy_utils.get_user_active_connections(user_id=5)
            mock_get.assert_not_called()
            self.assertEqual(len(conns), 1)
            self.assertEqual(conns[0]["media_id"], "chan-99")

    def test_skimmarr_md5_cache_key_compatibility(self):
        """
        Verify that Skimmarr's MD5 algorithm yields the exact same cache key
        for URLs generated by Skimmarr (without ?api_key=) as it does for dp2strm (with ?api_key=).
        """
        self.plugin._cached_settings = {
            "skimmarr_base_url": "https://skimmarr.domain.ca",
            "dispatcharr_stream_url": "https://dp.domain.ca",
        }

        redirect_url = self.plugin.build_skimmarr_redirect_url("movie", "uuid-777")
        extracted_target = unquote(redirect_url.split("url=")[1])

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
        Verify internal routes (/proxy/vod/...) are NEVER redirected.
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
        """Verify toggling enabled to False immediately disables redirection."""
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
            "delivery_mode": "redirect",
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
        req.GET = {}
        req.user = None

        resp1 = vod_views.stream_vod(req, "movie", "movie-uuid-999")
        self.assertIn("http://old-cache:8080/stream?url=", resp1["Location"])

        # Simulate user saving new settings in the Dispatcharr Web UI
        mock_config.settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://new-cache:8080",
            "dispatcharr_stream_url": "http://new-dp:9191",
        }

        resp2 = vod_views.stream_vod(req, "movie", "movie-uuid-999")
        self.assertIn("http://new-cache:8080/stream?url=", resp2["Location"])
        extracted_url = unquote(resp2["Location"].split("url=")[1])
        self.assertEqual(extracted_url, "http://new-dp:9191/proxy/vod/movie/movie-uuid-999")

    def test_plugin_stop_restores_original_functions(self):
        """Verify calling stop() unhooks stream_vod and get_user_active_connections, and clears ACTIVE_PLUGIN."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        proxy_utils = sys.modules["apps.proxy.utils"]
        self.assertNotEqual(vod_views.stream_vod, self.orig_stream_vod_mock)
        self.assertNotEqual(proxy_utils.get_user_active_connections, self.orig_get_user_active_conns_mock)

        self.plugin.stop(context={"reason": "disable"})

        self.assertEqual(vod_views.stream_vod, self.orig_stream_vod_mock)
        self.assertEqual(proxy_utils.get_user_active_connections, self.orig_get_user_active_conns_mock)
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
            "delivery_mode": "proxy",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        with patch("requests.get", side_effect=Exception("Skimmarr connection failed")):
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
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        # stream_vod signature: (request, content_type, content_id, session_id, profile_id, user)
        resp = vod_views.stream_vod(req, "movie", "movie-uuid-123", "session-xyz", 1, user_mock)
        self.assertEqual(resp.status_code, 302)
        self.assertTrue(resp["Location"].endswith("&user=david"))
        self.assertEqual(self.plugin._user_cache.get(99), "david")

    def test_redirect_mode_limit_exceeded_via_skimmarr_sessions(self):
        """Verify redirect mode detects stream limit exceeded when active session is in Skimmarr."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        req = MagicMock()
        req.path = "/movie/david/pass/101.mp4"
        req.headers = {}
        req.META = {}

        user_mock = MagicMock()
        user_mock.id = 77
        user_mock.username = "david"
        user_mock.stream_limit = 1
        req.user = user_mock

        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }

        # Dispatcharr has 0 active connections
        self.orig_get_user_active_conns_mock.return_value = []

        # Skimmarr has 1 active session
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "count": 1,
            "user": "david",
            "sessions": [{"id": "sc-sess-1", "key": "some-media-key"}],
        }

        with patch("requests.get", return_value=mock_resp):
            resp = vod_views.stream_vod(req, "movie", "movie-uuid-123", user=user_mock)

        self.assertEqual(resp.status_code, 429)
        data = json.loads(resp.content) if hasattr(resp, "content") else resp.json()
        self.assertIn("Stream limit exceeded (1 concurrent streams allowed)", data["error"])

    def test_status_check_action(self):
        """Verify status_check action returns diagnostic info."""
        result = self.plugin.run("status_check", {}, {})
        self.assertEqual(result["status"], "ok")
        self.assertTrue(result["is_hooked"])
        self.assertTrue(result["is_enabled"])
        self.assertTrue(result["connections_hooked"])
        self.assertEqual(result["delivery_mode"], "proxy")
        self.assertIn("active and hooked", result["message"])

    def test_build_skimmarr_redirect_url_with_next_urls(self):
        """Verify build_skimmarr_redirect_url correctly appends &next_url= parameters."""
        url = self.plugin.build_skimmarr_redirect_url(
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

            # Test when timeshift pool IS busy (profile_connections:35 is now 2 and busy == "1")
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
        self.assertEqual(manifest.get("version"), self.plugin.version)
        self.assertEqual(manifest.get("help_url"), self.plugin.help_url)
        caps = set(manifest.get("capabilities", []))
        self.assertTrue({"outbound_network", "proxy_internals", "user_data"}.issubset(caps))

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
            "delivery_mode": "proxy",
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
             patch("requests.get", return_value=mock_upstream), \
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
            "delivery_mode": "proxy",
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
             patch("requests.get", return_value=mock_upstream):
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

    def test_stop_unhooks_late_imported_views_modules(self):
        """Verify stop() restores get_user_active_connections even on modules imported after _inject_hooks."""
        proxy_utils = sys.modules["apps.proxy.utils"]
        late_output_mod = types.ModuleType("apps.output.views")
        late_output_mod.get_user_active_connections = proxy_utils.get_user_active_connections

        with patch.dict(sys.modules, {"apps.output.views": late_output_mod}):
            self.plugin.stop()
            self.assertIs(late_output_mod.get_user_active_connections, self.orig_get_user_active_conns_mock)

    def test_logging_tiers_and_no_password_leak(self):
        """Verify minimal/standard/verbose log tiers, impact messages, and XC password omission."""
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        proxy_utils = sys.modules["apps.proxy.utils"]

        req_xc = MagicMock()
        req_xc.path = "/movie/alice/supersecretpass99/101.mp4"
        req_xc.method = "GET"
        req_xc.headers = {}
        req_xc.GET = {}
        req_xc.user = MagicMock(id=5, username="alice", stream_limit=0)

        req_internal = MagicMock()
        req_internal.path = "/proxy/vod/movie/movie-uuid-999"
        req_internal.method = "GET"
        req_internal.headers = {}
        req_internal.GET = {}

        # 1. Minimal suppresses standard interception INFO logs, keeps 429 warnings
        self.plugin._cached_settings = {
            "enabled": True,
            "delivery_mode": "redirect",
            "log_level": "minimal",
            "skimmarr_base_url": "http://skimmarr:8080",
            "dispatcharr_stream_url": "http://dispatcharr:9191",
        }
        with self.assertLogs(self.plugin_mod.logger, level="DEBUG") as cm_min:
            # Emit one forced warning to satisfy assertLogs when INFO is skipped
            vod_views.stream_vod(req_xc, "movie", "movie-uuid-999")
            req_xc.user.stream_limit = 1
            with patch.object(proxy_utils, "get_user_active_connections", return_value=[{"id": "x"}]):
                resp_429 = vod_views.stream_vod(req_xc, "movie", "movie-uuid-999")
                self.assertEqual(resp_429.status_code, 429)
        min_text = "\n".join(cm_min.output)
        self.assertNotIn("Intercepted XC", min_text)
        self.assertIn("exceeded stream limit", min_text)
        self.assertNotIn("supersecretpass99", min_text)

        # 2. Standard logs XC interception, suppresses verbose passthroughs at INFO
        req_xc.user.stream_limit = 0
        self.plugin._cached_settings["log_level"] = "standard"
        with self.assertLogs(self.plugin_mod.logger, level="INFO") as cm_std:
            vod_views.stream_vod(req_xc, "movie", "movie-uuid-999")
            vod_views.stream_vod(req_internal, "movie", "movie-uuid-999")
        std_text = "\n".join(cm_std.output)
        self.assertIn("Intercepted XC movie (movie-uuid-999", std_text)
        self.assertNotIn("Passthrough to Dispatcharr default stream_vod", std_text)
        self.assertNotIn("supersecretpass99", std_text)

        # 3. Verbose logs passthrough reason, HEAD skip, and get_user_active_connections merge at INFO
        self.plugin._cached_settings["log_level"] = "verbose"
        req_head = MagicMock()
        req_head.path = "/series/alice/supersecretpass99/202.mkv"
        req_head.method = "HEAD"
        req_head.headers = {}
        req_head.GET = {}
        req_head.user = MagicMock(id=5, username="alice", stream_limit=0)

        with self.assertLogs(self.plugin_mod.logger, level="INFO") as cm_verb:
            vod_views.stream_vod(req_internal, "movie", "movie-uuid-999")
            vod_views.stream_vod(req_head, "episode", "ep-uuid-2")
            with patch.object(self.plugin, "get_skimmarr_sessions", return_value=[{"key": "k1", "id": "c1"}]):
                proxy_utils.get_user_active_connections(5)
        verb_text = "\n".join(cm_verb.output)
        self.assertIn("[Skimmarr][verbose] Passthrough to Dispatcharr default stream_vod", verb_text)
        self.assertIn("loop avoidance", verb_text)
        self.assertIn("Skipped episode prehydration for episode/ep-uuid-2 (method=HEAD probe)", verb_text)
        self.assertIn("Augmented get_user_active_connections for user=alice", verb_text)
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
            "delivery_mode": "proxy",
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
        ), patch("requests.get", return_value=mock_upstream):
            resp = vod_views.stream_vod(
                req, "episode", "ep-uuid-303", session_id="xff_sess_1", user=user_mock
            )
            list(resp.streaming_content)

        mock_dispatcharr_utils.get_client_ip.assert_called_once_with(req)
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
        mock_vod_models = types.ModuleType("apps.vod.models")
        movie_row = types.SimpleNamespace(
            uuid="11111111-1111-1111-1111-111111111111",
            name="Dune: Part Two",
            year=2024,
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
            series=types.SimpleNamespace(name="Severance"),
        )

        mock_movie_mgr = MagicMock()
        mock_movie_mgr.filter.return_value = [movie_row, movie_no_year, movie_dup_year]
        mock_ep_qs = MagicMock()
        mock_ep_qs.filter.return_value = [ep_row]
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
        self.assertEqual(items["movie:22222222-2222-2222-2222-222222222222"]["title"], "Untitled Preview")
        self.assertEqual(items["movie:44444444-4444-4444-4444-444444444444"]["title"], "Furiosa (2024)")
        self.assertEqual(items["episode:33333333-3333-3333-3333-333333333333"]["title"], "Severance · S01E09")
        self.assertEqual(items["episode:33333333-3333-3333-3333-333333333333"]["media_type"], "series")
        self.assertEqual(items["episode:33333333-3333-3333-3333-333333333333"]["season_number"], 1)
        self.assertEqual(items["episode:33333333-3333-3333-3333-333333333333"]["episode_number"], 9)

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
            "delivery_mode": "proxy",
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
        ), patch("requests.get", return_value=mock_upstream), patch("plugin.time.time", return_value=2000.0):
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
            "delivery_mode": "proxy",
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
        ), patch("requests.get", return_value=mock_upstream), patch("plugin.time.time", side_effect=lambda: next(times)):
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


if __name__ == "__main__":
    unittest.main()
