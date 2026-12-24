# CLAUDE.md — logira-sdk-go

Go client library for the Logira logging API.

## Package

- Module: `github.com/logirasdk/logira-sdk-go`
- Import: `import logira "github.com/logirasdk/logira-sdk-go"`
- Go version: 1.21+

## Commands

```bash
go test ./... -race                        # run tests with race detector
go run scripts/consume-test/main.go       # send 80 test logs across 4 services
```

## Structure

```
logger.go           # Logger struct, New(), Info/Warn/Error/Debug/Custom(), flush(), Shutdown()
types.go            # Config struct, LogEntry struct, LogLevel constants
logger_test.go      # 47 unit tests; all tests silence SDK logs via log.New(io.Discard, "", 0)
scripts/
  consume-test/
    main.go         # 80 logs across 4 services
    go.mod          # standalone module with replace directive → ../../
example/
  main.go           # minimal usage example
```

## Architecture

- `New(Config)` validates config, starts a `time.Ticker` goroutine (`run()`); `done` channel signals shutdown; initialises `cfg.Logger` before endpoint validation so construction-time warnings can be emitted via the caller-supplied logger
- `sync.Mutex` (`mu`) protects the queue; `sync.Mutex` (`flushMu`) serialises concurrent flushes; all `l.logger.Printf` calls are made **outside** `l.mu` to avoid I/O while holding the lock
- `flush()` chunks the queue into slices of `maxBatchSize` (100) — the API's hard per-request limit
- On transient send failure, the failed chunk plus all unsent entries are re-prepended to the queue using a three-index slice (`all[i:len(all):len(all)]`) to prevent the new `l.queue` from aliasing `all`'s backing array and retaining already-delivered entries in memory
- `errPermanent` sentinel marks unrecoverable errors — JSON marshal failures, request build errors, HTTP 3xx responses (redirects are disabled; a 3xx means misconfigured endpoint), and HTTP 4xx responses except 429; `flush()` logs the dropped entry count and drops those batches instead of re-prepending, preventing infinite retry loops; 429 Too Many Requests is explicitly treated as transient
- `enqueue()` validates and deep-copies metadata via a JSON round-trip before queuing; this catches non-serializable values early and prevents caller mutation of queued data or data races with a concurrent `sendBatch`
- When the queue is full, the oldest entry's slot is **zeroed** (`l.queue[0] = LogEntry{}`) before advancing the slice — this releases the `Metadata map[string]any` and `CreatedAt *time.Time` references immediately rather than keeping them alive in the backing array until its next reallocation; a diagnostic is logged after releasing `l.mu`; the same zeroing pattern applies in the re-prepend trim path (`flush()`) where the leading `droppedCount` slots of the new backing array are zeroed before advancing — omitting either zeroing leaves map/pointer references alive until the backing array is next reallocated
- `Shutdown()` cancels in-flight HTTP requests (via `context.WithCancel`), waits for the background goroutine, sets `closed = true`, drains any batch-triggered goroutines with a second `wg.Wait()`, then performs a final drain with `context.Background()`; calls `CloseIdleConnections()` after the final flush to release pooled keep-alive connections
- Response body consumption in `sendBatch` is capped at 4 KiB total via a single shared `io.LimitReader`; both the error snippet read (up to 256 B) and the defer drain count against the same budget
- `sendBatch` is unexported; HTTP via `net/http` standard library — no external dependencies
- TLS 1.2 minimum enforced on the HTTP transport; HTTP/2 opted in via `ForceAttemptHTTP2: true`; redirects disabled via `CheckRedirect: func(...) error { return http.ErrUseLastResponse }` — Go does not strip arbitrary custom headers (e.g. `x-api-key`) on cross-host redirects the way it strips `Authorization`, so following a redirect could leak credentials to an unintended host
- `User-Agent: logira-sdk-go/<sdkVersion>` header is set on every request; `sdkVersion` constant in `logger.go`
- `New()` warns via `cfg.Logger` when `Endpoint` uses plain HTTP (credentials transmitted unencrypted)

## Key constants

| Constant | Value | Purpose |
|----------|-------|---------|
| `maxBatchSize` | 100 | API's hard per-request limit; `flush()` chunks at this size |
| `maxQueueSizeCap` | 1,000,000 | Upper bound for `Config.MaxQueueSize` |
| `sdkVersion` | `"0.1.0"` | Embedded in `User-Agent` header |

## Config defaults

| Field | Default | Notes |
|-------|---------|-------|
| `BatchSize` | 20 | Clamped to [1, 100] |
| `FlushInterval` | 5s | Must be > 0 |
| `MaxQueueSize` | 10,000 | Clamped to [1, 1,000,000] |
| `Timeout` | 10s | Per-request HTTP timeout |
| `Endpoint` | `https://api.logirasdk.com` | Must be a valid http/https URL; trailing slashes are stripped; do NOT include `/v1` — the SDK appends `/v1/logs/batch` itself, so including it produces `/v1/v1/logs/batch` |
| `Environment` | `""` → `APP_ENV` env var | Falls back to `APP_ENV` when empty |

## Gotchas

- The consume-test has its own `go.mod` with a `replace` directive pointing to `../../` — run it from `scripts/consume-test/`, not the root
- `Shutdown()` must be called explicitly (e.g. `defer logger.Shutdown()`) — Go has no equivalent of `atexit` for goroutines
- `Shutdown()` can block for up to `ceil(queueLen/100) × Timeout` in the worst case (each HTTP attempt is bounded by `Config.Timeout`)
- Metadata is validated at `enqueue()` time via a JSON round-trip deep copy; entries with non-serializable values (chan, func, NaN, Inf) are dropped with a diagnostic log rather than causing flush-time marshal failures; callers may safely mutate their map after the call returns
- `String()` / `%v` formatting intentionally omits the API key — use `l.String()` safely in logs
- `BatchSize > 100` is silently clamped to 100 at construction; `MaxQueueSize > 1,000,000` is silently clamped to 1,000,000
- All test configs must include `Logger: log.New(io.Discard, "", 0)` to prevent SDK diagnostic output leaking to stderr during `go test`; test servers created with `httptest.NewServer` use plain HTTP so the HTTP-warning is emitted at construction — reset the capture buffer before the action under test if checking for unexpected output
- **3xx and 4xx responses (except 429) are permanent**: redirects are disabled so a 3xx means the endpoint is permanently misconfigured; 4xx means a client error that retrying cannot fix; 429 is transient and will be re-prepended. Do not change this classification without updating both `sendBatch` and the corresponding tests
- **Never call `l.logger.Printf` while holding `l.mu`**: the standard `log.Logger` has its own internal mutex; calling it under `l.mu` creates an ordering dependency that blocks concurrent enqueuers on I/O. Capture any values needed for the log message inside the lock, release `l.mu`, then log
- **Re-prepend uses a three-index slice**: `all[i:len(all):len(all)]` caps the capacity of the failed slice so `append` always allocates fresh memory. Using `all[i:]` instead would let `append` extend `all`'s backing in-place, keeping already-delivered entries (`all[0:i]`) live in memory until the next flush
- **`Shutdown()` calls `CloseIdleConnections()`**: programs that create and shut down multiple logger instances benefit from explicit transport cleanup; without it, pooled connections linger until server-side timeout
- **Zeroing evicted queue slots is mandatory in both eviction paths**: (1) `enqueue()` eviction: advancing `l.queue = l.queue[1:]` without first zeroing `l.queue[0]` leaves `Metadata` and `CreatedAt` references alive in the backing array — with `maxQueueSize=10,000` and Go's 2× doubling, up to ~6,384 dead entries can accumulate before the array reallocates; (2) `flush()` re-prepend trim: `append(failed, l.queue...)` creates a fresh backing array; without zeroing the leading `droppedCount` slots before advancing, those `Metadata`/`CreatedAt` pointers stay live until the next flush reallocates. Both paths must zero before advancing; removing either zeroing introduces a memory retention bug
- **HTTP handler goroutines accessing shared test variables need a mutex**: writes from `httptest.NewServer` handler goroutines and reads from the test goroutine are on different goroutines; protect shared variables with `sync.Mutex` even when `net/http` happens to provide a happens-before in practice
