# Skimmarr Workspace Rules

Skimmarr is a Go VOD caching proxy (`skimmarr` module) paired with an embedded Python Dispatcharr plugin under `integrations/dispatcharr/`.

## Repository Layout
- **Repo root (`go.mod` `module skimmarr`)**: Standalone Go HTTP VOD caching proxy, S3 tiered storage backend, and SSE web dashboard (`web/index.html`).
- **`docs/ARCHITECTURE.md`**: System architecture, operating requirements, priority arbiter, byte-range coordinator, and plugin invariants.
- **`docs/adr/`**: Architecture Decision Records ([`docs/adr/README.md`](docs/adr/README.md)) capturing intentional design invariants (S3 transport isolation, per-head sliding read buffering, etc.).
- **`integrations/dispatcharr/`**: Python Dispatcharr plugin (`Skimmarr-<version>.zip`), versioned independently in `integrations/dispatcharr/plugin.json` and `integrations/dispatcharr/plugin.py`.
- **`.github/workflows/dispatcharr-plugin-release.yml`**: CI test & ZIP release workflow for `integrations/dispatcharr/` (triggered on `plugin-v*` tags, `workflow_dispatch`, or changes to `integrations/dispatcharr/**`).

## Architecture & Operating Requirements
- Read and keep `docs/ARCHITECTURE.md` up to date when modifying core proxy behavior (single-upstream-connection coordination, sparse/continuous range caching, debounced scheduling, async writeback/LiveBuffer, Linux `SyncFileRange`/`Fadvise`, prehydration, slot arbitration).
- Consult `docs/adr/` (especially [ADR-0001](docs/adr/0001-s3-transport-and-sliding-read-buffer.md)) before modifying S3 transport, S3 read buffering, chunking, access index, or tiered storage invariants.
- Prefer explicit dependency structs, narrow interfaces, and cohesive files/packages (moving incrementally toward `internal/` boundaries) over adding new `Global*` singletons or expanding >1.5k LOC monoliths. Keep test mocks strictly in `*_test.go`.
- Avoid blocking/latency traps on streaming hot paths (no `runtime.GC()`/`debug.FreeOSMemory()` per stream, no exclusive locks across cross-FS copies or blocking channel sends) and redact upstream URL credentials in logs, telemetry, and metadata.
- Maintain independent versioning between the Go app and `integrations/dispatcharr/` (`plugin.json` and `plugin.py` must stay in sync).
- **Manifest-driven plugin releases:** `.github/workflows/dispatcharr-plugin-release.yml` only creates a new `plugin-v<version>` GitHub Release and `Skimmarr-<version>.zip` when `plugin-v<version>` does not already exist on `origin`. Always bump `version` (`X.Y.Z`) in both `integrations/dispatcharr/plugin.json` and `integrations/dispatcharr/plugin.py` when shipping plugin changes for release.
- Import Dispatcharr internal modules via `importlib.import_module(...)` (not `sys.modules.get(...)` before importing) to avoid partial-module races during concurrent worker/leader startup.

## Verification Commands
- **Go static check & race tests**: `go vet ./... && go test -race ./...`
- **Go build**: `go build ./...` (or `CGO_ENABLED=0 go build -o skimmarr`)
- **Dispatcharr plugin tests**: `cd integrations/dispatcharr && python3 -m unittest discover -s tests -v` (requires `requests` in the Python environment).
