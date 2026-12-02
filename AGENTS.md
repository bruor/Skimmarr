# Skimmarr Workspace Rules

Skimmarr is a Go VOD caching proxy (`streamcache` module) paired with an embedded Python Dispatcharr plugin under `integrations/dispatcharr/`.

## Repository Layout
- **Repo root (`go.mod` `module streamcache`)**: Standalone Go HTTP VOD caching proxy, S3 tiered storage backend, and SSE web dashboard.
- **`integrations/dispatcharr/`**: Python Dispatcharr plugin (imported via `git subtree` from `stasharr`), versioned independently in `integrations/dispatcharr/plugin.json` and `integrations/dispatcharr/plugin.py`.
- **`.github/workflows/dispatcharr-plugin-release.yml`**: CI test & ZIP release workflow for `integrations/dispatcharr/` (triggered on `plugin-v*` tags, `workflow_dispatch`, or changes to `integrations/dispatcharr/**`).

## Architecture & Operating Requirements
- Read and keep `.antigravity.md` up to date when modifying core proxy behavior (single-upstream-connection coordination, sparse/continuous range caching, debounced scheduling, async writeback/LiveBuffer, Linux `SyncFileRange`/`Fadvise`, prehydration).
- Consult `S3_STORAGE_BACKEND_PLAN.md` when working on S3 chunking, access index, or tiered storage behavior.
- Maintain independent versioning between the Go app and `integrations/dispatcharr/` (`plugin.json` and `plugin.py` must stay in sync).

## Verification Commands
- **Go proxy tests**: `go test ./...`
- **Go build**: `go build -o streamcache`
- **Dispatcharr plugin tests**: `cd integrations/dispatcharr && python3 -m unittest discover -s tests -v` (requires `requests` in the Python environment).
