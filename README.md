# logira-sdk-go

Official Go client library for [Logira](https://logirasdk.com) — structured logging as a service.

## Installation

```bash
go get github.com/logirasdk/logira-sdk-go
```

Requires Go 1.21 or later. No external dependencies — standard library only.

## Quick start

```go
package main

import (
	"log"

	logira "github.com/logirasdk/logira-sdk-go"
)

func main() {
	logger, err := logira.New(logira.Config{
		APIKey:  "lgr_live_your_api_key_here",
		Service: "my-service",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer logger.Shutdown()

	logger.Info("Server started", map[string]any{"port": 8080})
	logger.Warn("High memory usage", map[string]any{"percent": 87.5})
	logger.Error("Database connection failed", map[string]any{"host": "db.example.com"})
	logger.Debug("Cache miss", map[string]any{"key": "user:42"})
}
```

## Configuration

Pass a `Config` struct to `New()`. Only `APIKey` is required.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `APIKey` | `string` | — | **Required.** Your Logira project API key (`lgr_live_...` or `lgr_sandbox_...`). |
| `Endpoint` | `string` | `https://api.logirasdk.com` | Base URL of the Logira API. Must be a valid `http` or `https` URL. Do **not** include a `/v1` path prefix — the SDK appends `/v1/logs/batch` automatically. |
| `BatchSize` | `int` | `20` | Number of queued entries that triggers an automatic flush. Clamped to `[1, 100]`. |
| `FlushInterval` | `time.Duration` | `5s` | How often the background goroutine drains the queue regardless of batch size. |
| `Service` | `string` | `""` | Tag appended to every log entry identifying the originating service (e.g. `"api-gateway"`). |
| `Environment` | `string` | `""` → `APP_ENV` env var | Environment tag on every entry (e.g. `"production"`, `"staging"`). Falls back to the `APP_ENV` environment variable when empty. |
| `MaxQueueSize` | `int` | `10000` | Maximum in-memory queue depth. When full, the oldest entry is dropped. Clamped to `[1, 1,000,000]`. |
| `Timeout` | `time.Duration` | `10s` | Per-request HTTP timeout for each batch send. |
| `Logger` | `*log.Logger` | `log.Default()` | Receives SDK-internal diagnostic messages (failed sends, dropped entries). Pass `log.New(io.Discard, "", 0)` to silence. |

```go
logger, err := logira.New(logira.Config{
	APIKey:        "lgr_live_your_api_key_here",
	Service:       "billing-service",
	Environment:   "production",
	BatchSize:     50,
	FlushInterval: 10 * time.Second,
	MaxQueueSize:  25000,
	Timeout:       15 * time.Second,
})
```

### MustNew

`MustNew` panics on invalid configuration instead of returning an error. Use it for package-level initialization where an error return is inconvenient.

```go
var logger = logira.MustNew(logira.Config{
	APIKey:  "lgr_live_your_api_key_here",
	Service: "worker",
})
```

## Log levels

The SDK provides four named helpers and a `Custom` method for arbitrary levels.

```go
logger.Info("User signed in", map[string]any{"user_id": "u_123"})
logger.Warn("Rate limit approaching", map[string]any{"remaining": 42})
logger.Error("Payment failed", map[string]any{"order_id": "ord_456", "code": "insufficient_funds"})
logger.Debug("Cache lookup", map[string]any{"key": "session:789", "hit": false})

// Arbitrary level string
logger.Custom("trace", "SQL query executed", map[string]any{"duration_ms": 3.2})
```

All methods accept an optional trace ID as a variadic last argument:

```go
logger.Info("Order created", map[string]any{"order_id": "ord_789"}, "trace-abc-123")
```

## Batching and flushing

Log entries are buffered in memory and sent in batches of up to 100 (the API's per-request limit). A flush is triggered automatically in two ways:

- **Batch size threshold** — when the queue depth reaches `BatchSize`, a background goroutine sends immediately.
- **Ticker interval** — every `FlushInterval`, the background goroutine drains whatever is in the queue.

Call `Flush()` to drain the queue on demand without blocking the caller:

```go
logger.Flush()
```

## Shutdown

Always call `Shutdown()` before your program exits to ensure queued entries are delivered. The idiomatic pattern is a `defer` immediately after construction:

```go
logger, err := logira.New(logira.Config{APIKey: "lgr_live_..."})
if err != nil {
    log.Fatal(err)
}
defer logger.Shutdown()
```

`Shutdown()` stops the background ticker, waits for in-flight goroutines, and performs a final flush with no deadline. Each HTTP attempt is bounded by `Config.Timeout` (default 10 s). `Shutdown()` is safe to call multiple times; subsequent calls are no-ops.

## Raw HTTP API

If you prefer to send logs without the SDK, use the HTTP API directly:

```bash
curl -X POST https://api.logirasdk.com/v1/logs/batch \
  -H "Content-Type: application/json" \
  -H "x-api-key: lgr_live_your_api_key_here" \
  -d '{
    "logs": [
      {
        "level": "info",
        "message": "Server started",
        "service": "my-service",
        "environment": "production",
        "metadata": {"port": 8080}
      }
    ]
  }'
```

See the [API reference](https://logirasdk.com/api-reference) for the full log entry schema, rate limits, and error codes.
