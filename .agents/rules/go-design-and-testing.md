---
trigger: model_decision
description: Directional Go architecture, concurrency, security, and testing guidelines for Skimmarr (use when adding features, modifying streaming/storage/coordinator code, refactoring, or writing Go tests).
---

# Skimmarr Go Design & Testing Guidelines

Use these as directional principles when evolving Skimmarr—prefer incremental improvement along clean seams when touching an area rather than unrequested full rewrites:

1. **Incremental Modularization & State Ownership:**
   - Skimmarr grew in a flat root `package main` wired through package-level globals. When adding features or refactoring, prefer explicit dependency structs, narrow interfaces, and cohesive files or `internal/` packages over introducing new `Global*` singletons or growing >1.5k LOC monoliths (`cache_registry.go`, `coordinator.go`, `s3_access_index.go`, `cache_analytics.go`, `web/index.html`).
   - Keep test mocks and `httptest` helpers strictly in `*_test.go` files so they never compile into the production binary. Avoid `reflect` checks on function pointers in production code.

2. **Concurrency, Locking & Performance Hygiene:**
   - Enforce consistent locking on shared `FileCacheState` fields and never hold locks across blocking I/O, cross-FS copies, or blocking channel sends (`WritebackPipeline`).
   - Respect `ctx.Done()` in producer/consumer loops and track background goroutines (`finalizeAndCommitCache`, telemetry flushers, etc.) so shutdown and tests can drain cleanly without races.
   - Avoid STW `runtime.GC()` / `debug.FreeOSMemory()` calls on per-stream hot paths, keep eviction/revalidation off synchronous playback reads, and share dashboard snapshot ticks rather than multiplying work per SSE tab.

3. **Protocol, Input & Security Boundaries:**
   - Guard binary/header parsers (`sniff.go`, byte ranges, URL/cache keys) against integer overflow, malformed inputs, and query-parameter collisions; preserve deterministic `ETag`/`Last-Modified` for HTTP `If-Range`.
   - Re-check `ALLOWED_HOSTS` across HTTP redirects, bound POST JSON bodies (`http.MaxBytesReader`), avoid sharing one global `cookiejar` across unrelated users/streams, and scrub upstream URL credentials before logging or persisting to SSE/debug/S3 metadata.

4. **Real-World Testing Direction:**
   - Always verify changes with `go vet ./...` and `go test -race ./...`.
   - Prefer isolated per-test state (`t.TempDir()`, local structs enabling `t.Parallel()`) and channels/conditions over mutating globals or adding `time.Sleep` waits.
   - Name test files by subsystem (not implementation phase) and cover adversarial/real-world edges: malformed binary headers (`Fuzz*`), backpressure + cancellation, LiveBuffer partial-hit + unflushed disk holes, `If-Range`, and storage outages.
