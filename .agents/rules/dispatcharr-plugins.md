---
trigger: model_decision
description: Guidelines for developing, editing, testing, or packaging Dispatcharr Python plugins (manifest_version 2, capability declarations, hook verification, and self-contained ZIP packaging).
---

# Dispatcharr Plugin Development Rules

Follow these rules whenever creating, modifying, testing, or packaging a Dispatcharr Python plugin (`plugin.json`, `plugin.py`, `tests/`):

1. **Verify against Dispatcharr upstream:**
   - Before writing or changing runtime hooks, monkey-patches, Redis keys, Django model/view imports, or `plugin.json` fields/actions/capabilities, verify exact signatures and behavior against Dispatcharr's `Plugins.md` and `apps/plugins/` / `apps/` source (use the sibling `../Dispatcharr/` checkout if present locally).
   - Never assume undocumented internal method signatures without checking Dispatcharr source.

2. **Manifest v2, Capabilities & Manifest-Driven Releases:**
   - Declare `"manifest_version": 2` in `plugin.json` and list all required capabilities accurately (e.g. `outbound_network`, `proxy_internals`, `user_data`, `background_tasks`, `filesystem_write`).
   - Use pure numeric dotted semver strings (`X.Y.Z`) so Dispatcharr's `version_utils.get_plugin_status()` can accurately compare installed vs. repository versions.
   - Keep `version` identical between `plugin.json` and `Plugin.version` in `plugin.py`.
   - **Manifest-driven release rule:** GitHub Actions only builds and publishes a release ZIP when the corresponding tag (`plugin-v<version>` for Skimmarr) does not already exist on `origin`. Before committing/pushing plugin code changes intended for release, increment `version` in **both** `plugin.json` and `plugin.py`.

3. **Self-Contained ZIP Packaging:**
   - Plugins are distributed as ZIP archives (`build/<slug>/` containing `plugin.json`, `plugin.py`, `README.md`, and optional `logo.png`).
   - Keep runtime dependencies self-contained: use only the Python standard library or packages already bundled by Dispatcharr (such as `requests`, `django`, `redis`, `celery`). Do not rely on `external_dependencies` to auto-install third-party packages.

4. **Lifecycle, Streaming & Safety:**
   - Always implement `stop(context)` to cleanly unhook/restore wrapped Dispatcharr functions (only overwriting an attribute if it is still your wrapper), remove injected routes, and call `django.urls.clear_url_caches()` whenever mutating `urlpatterns`. Keep `stop()` fast and avoid closing DB connections.
   - Always import Dispatcharr modules via `importlib.import_module(...)` rather than reading `sys.modules.get(...)` before importing, so Python's per-module import lock waits for any concurrent startup initialization across `PluginManager` / `plugin-leader-election` threads and never returns a partially initialized module.
   - Read settings dynamically from `PluginConfig`, but snapshot settings before entering streaming generators (never query ORM inside `stream_iterator` log helpers) and close stale DB connections cleanly in `finally`. Handle falsy `0` values explicitly (`is None`, not `or default`), preserve HTTP methods (`HEAD` vs `GET`), and account for `ServerGroup` shared credential pools (`apps.m3u.connection_pool`) in capacity reporting.
   - Remember Dispatcharr v0.34+ multi-worker realities: manual `run()` actions run on **Celery workers** (not HTTP/uWSGI proxy workers), and sibling workers unload deleted plugins without calling `stop()`—fail closed if `PluginConfig` is queryable and absent. Prefer pooled `requests.Session()` over unpooled `requests.get()`, and avoid forbidden hop-by-hop WSGI headers like `Connection`.
   - Log through `context.get("logger")` in `run()` actions when provided, and never log credentials or stream passwords.

5. **Testing Against Reality:**
   - Verify hook signatures, Redis keys, and `ServerGroup`/stream-limit behavior against `../Dispatcharr/` rather than encoding assumptions into mirror mocks. Cover `0` settings, `HEAD` requests, DB cleanup after streaming, and `stop()` restoration.
