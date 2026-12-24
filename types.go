package logira

import (
	"log"
	"time"
)

// LogLevel is the severity of a log entry.
type LogLevel string

// Log level constants for use with Info, Warn, Error, Debug, and Custom.
const (
	LevelInfo  LogLevel = "info"
	LevelWarn  LogLevel = "warn"
	LevelError LogLevel = "error"
	LevelDebug LogLevel = "debug"
)

// Config holds the settings for creating a Logger.
type Config struct {
	// APIKey authenticates every request to the Logira ingest API. Required.
	APIKey string
	// Endpoint is the base URL of the Logira API. Defaults to
	// "https://api.logirasdk.com". Must be a valid HTTP/HTTPS URL; New() returns
	// an error if it cannot be parsed.
	//
	// Do NOT include a path prefix such as /v1 — the SDK appends
	// "/v1/logs/batch" via string concatenation. Including /v1 would produce a
	// doubled path (e.g. /v1/v1/logs/batch) and cause 404 errors. Trailing
	// slashes are stripped automatically.
	Endpoint string
	// BatchSize is the number of queued entries that triggers an automatic async
	// flush. Values ≤ 0 default to 20; values > 100 are clamped to 100 (the
	// API's per-request limit). The periodic ticker also flushes regardless of
	// queue depth.
	BatchSize int
	// FlushInterval controls how often the background goroutine drains the
	// queue. Values ≤ 0 default to 5s.
	FlushInterval time.Duration
	// Service is an optional tag appended to every log entry that identifies
	// the originating service or component (e.g. "api-gateway", "worker").
	Service string
	// Environment sets the environment tag on every log entry (e.g. "production",
	// "staging"). Falls back to the APP_ENV environment variable when empty.
	Environment string
	// MaxQueueSize caps the in-memory queue. When the queue is full the oldest
	// entry is dropped. Values ≤ 0 default to 10,000; values > 1,000,000 are
	// clamped to 1,000,000.
	// Note: 0 or negative means "use default (10,000)", not "unlimited".
	MaxQueueSize int
	// Timeout sets the per-request HTTP timeout for sendBatch. Defaults to 10s.
	Timeout time.Duration
	// Logger receives SDK-internal diagnostic messages (e.g. failed send attempts).
	// Defaults to log.Default(). Use log.New(io.Discard, "", 0) to silence.
	Logger *log.Logger
}

// LogEntry represents a single log message sent to the Logira API.
// Most callers do not construct LogEntry values directly — use the logger
// methods (Info, Warn, Error, Debug, Custom) instead.
type LogEntry struct {
	Level       LogLevel       `json:"level"`
	Message     string         `json:"message"`
	Metadata    map[string]any `json:"metadata,omitempty"`
	Environment string         `json:"environment,omitempty"`
	Service     string         `json:"service,omitempty"`
	Hostname    string         `json:"hostname,omitempty"`
	TraceID     string         `json:"trace_id,omitempty"`
	// CreatedAt is the client-side wall-clock time the entry was created.
	// Stamped by enqueue() so each entry carries its true log time, not the
	// server receipt time. Omitted when nil (e.g. entries constructed directly
	// in tests).
	CreatedAt *time.Time `json:"created_at,omitempty"`
}
