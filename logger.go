// Package logira provides a client library for the Logira structured logging API.
// It buffers log entries in memory and flushes them in batches over HTTP.
//
// Quick start:
//
//	logger, err := logira.New(logira.Config{APIKey: os.Getenv("LOGIRA_API_KEY")})
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer logger.Shutdown()
//	logger.Info("Server started", map[string]any{"port": 8080})
package logira

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	// maxBatchSize is the hard per-request limit imposed by the Logira API
	// (POST /v1/logs/batch accepts 1–100 entries). flush() chunks the queue into
	// slices of this size so a large queue never produces an oversized request.
	maxBatchSize = 100

	// maxQueueSizeCap is the upper bound accepted for Config.MaxQueueSize.
	// 1 M entries × ~500 B average entry ≈ 500 MB — a reasonable ceiling that
	// prevents accidental OOM during sustained outages.
	maxQueueSizeCap = 1_000_000

	// sdkVersion is embedded in the User-Agent header so the Logira API can
	// identify the SDK client and version in server-side diagnostics.
	sdkVersion = "0.1.0"
)

// errPermanent marks errors from which recovery is impossible: JSON marshal
// failures, malformed request construction, HTTP 3xx responses (since redirects
// are disabled, they always indicate a misconfigured endpoint), and HTTP 4xx
// responses (except 429 Too Many Requests). flush() logs and drops batches
// carrying this sentinel rather than re-prepending them, preventing an
// infinite retry loop.
var errPermanent = errors.New("permanent failure")

type Logger struct {
	apiKey       string
	endpoint     string
	batchSize    int
	service      string
	environment  string
	hostname     string
	maxQueueSize int
	logger       *log.Logger

	queue  []LogEntry
	mu     sync.Mutex
	closed bool

	flushMu      sync.Mutex
	shutdownOnce sync.Once

	ticker *time.Ticker
	done   chan struct{}
	wg     sync.WaitGroup

	// ctx is the logger's lifetime context. Storing a Context in a struct is a
	// known Go anti-pattern, but here it acts as a cancellation token for
	// in-flight HTTP requests during Shutdown(), where no call-site context
	// is available. The done channel separately handles goroutine lifecycle.
	ctx    context.Context
	cancel context.CancelFunc
	client *http.Client
}

// New creates a Logger. Returns an error if APIKey is empty or Endpoint is
// not a valid http/https URL.
func New(cfg Config) (*Logger, error) {
	if cfg.APIKey == "" {
		return nil, errors.New("logira: APIKey is required")
	}
	// Initialise the logger early so we can emit construction-time diagnostics.
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://api.logirasdk.com"
	}
	if u, err := url.ParseRequestURI(cfg.Endpoint); err != nil {
		return nil, fmt.Errorf("logira: invalid Endpoint %q: %w", cfg.Endpoint, err)
	} else if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("logira: invalid Endpoint %q: scheme must be http or https", cfg.Endpoint)
	} else if u.Scheme == "http" {
		cfg.Logger.Printf("[logira-sdk] WARNING: Endpoint %q uses plain HTTP; x-api-key header will be transmitted unencrypted", cfg.Endpoint)
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 20
	}
	if cfg.BatchSize > maxBatchSize {
		cfg.BatchSize = maxBatchSize
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 5 * time.Second
	}
	if cfg.MaxQueueSize <= 0 {
		cfg.MaxQueueSize = 10_000
	}
	if cfg.MaxQueueSize > maxQueueSizeCap {
		cfg.MaxQueueSize = maxQueueSizeCap
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}

	env := cfg.Environment
	if env == "" {
		env = os.Getenv("APP_ENV")
	}

	hostname, _ := os.Hostname()
	ctx, cancel := context.WithCancel(context.Background())

	l := &Logger{
		apiKey:       cfg.APIKey,
		endpoint:     strings.TrimRight(cfg.Endpoint, "/"),
		batchSize:    cfg.BatchSize,
		service:      cfg.Service,
		environment:  env,
		hostname:     hostname,
		maxQueueSize: cfg.MaxQueueSize,
		logger:       cfg.Logger,
		done:         make(chan struct{}),
		ctx:          ctx,
		cancel:       cancel,
		client: &http.Client{
			Timeout: cfg.Timeout,
			// Never follow redirects. The Logira ingest endpoint does not
			// redirect, and following one could silently forward x-api-key to
			// an unintended host (Go strips Authorization on cross-host
			// redirects but does NOT strip arbitrary custom headers).
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
				ForceAttemptHTTP2: true,
			},
		},
	}

	l.ticker = time.NewTicker(cfg.FlushInterval)
	l.wg.Add(1)
	go l.run()

	return l, nil
}

// MustNew is like New but panics on invalid configuration. Useful for
// package-level initialisers where an error return is inconvenient.
func MustNew(cfg Config) *Logger {
	l, err := New(cfg)
	if err != nil {
		panic(err)
	}
	return l
}

// String returns a safe representation of the Logger. It intentionally omits
// the API key so that fmt.Printf("%v", logger) never leaks credentials.
func (l *Logger) String() string {
	return fmt.Sprintf("logira.Logger{endpoint: %q, service: %q}", l.endpoint, l.service)
}

// Info enqueues an info-level log entry.
func (l *Logger) Info(message string, metadata map[string]any, traceID ...string) {
	l.enqueue(LevelInfo, message, metadata, traceID...)
}

// Warn enqueues a warn-level log entry.
func (l *Logger) Warn(message string, metadata map[string]any, traceID ...string) {
	l.enqueue(LevelWarn, message, metadata, traceID...)
}

// Error enqueues an error-level log entry.
func (l *Logger) Error(message string, metadata map[string]any, traceID ...string) {
	l.enqueue(LevelError, message, metadata, traceID...)
}

// Debug enqueues a debug-level log entry.
func (l *Logger) Debug(message string, metadata map[string]any, traceID ...string) {
	l.enqueue(LevelDebug, message, metadata, traceID...)
}

// Custom enqueues a log entry with an arbitrary level string.
func (l *Logger) Custom(level LogLevel, message string, metadata map[string]any, traceID ...string) {
	l.enqueue(level, message, metadata, traceID...)
}

// Flush sends all queued entries immediately. At most one flush runs at a time;
// concurrent callers block until the in-progress flush completes.
// Returns immediately if the logger has been shut down.
func (l *Logger) Flush() {
	// Acquire flushMu before checking closed so there is no window where
	// Shutdown can complete between the closed check and the flush call.
	l.flushMu.Lock()
	defer l.flushMu.Unlock()

	l.mu.Lock()
	closed := l.closed
	ctx := l.ctx
	l.mu.Unlock()

	if closed {
		return
	}
	l.flush(ctx)
}

// flush is the internal implementation; callers must hold flushMu.
// It drains the queue in chunks of maxBatchSize (the API's per-request limit).
// On the first failed chunk, the failed slice plus all remaining unsent entries
// are re-prepended to the queue; already-delivered chunks are not retried.
func (l *Logger) flush(ctx context.Context) {
	l.mu.Lock()
	if len(l.queue) == 0 {
		l.mu.Unlock()
		return
	}
	all := l.queue
	l.queue = nil
	l.mu.Unlock()

	for i := 0; i < len(all); i += maxBatchSize {
		end := i + maxBatchSize
		if end > len(all) {
			end = len(all)
		}
		if err := l.sendBatch(ctx, all[i:end]); err != nil {
			if errors.Is(err, errPermanent) {
				l.logger.Printf("[logira-sdk] dropping %d entries (permanent error): %v", len(all[i:end]), err)
				continue
			}
			if !errors.Is(err, context.Canceled) {
				l.logger.Printf("[logira-sdk] send failed: %v", err)
			}
			// Transient failure (network error, non-2xx). Re-prepend this chunk
			// and all entries not yet sent. Trim from the front (oldest entries)
			// if the combined length exceeds maxQueueSize.
			//
			// Three-index slice caps failed's capacity to its length so that
			// append(failed, l.queue...) always allocates a new backing array.
			// Without this, append may extend all's backing in-place, keeping
			// all[0:i] (already-delivered entries) alive in memory until the
			// next flush triggers a reallocation.
			failed := all[i:len(all):len(all)]
			l.mu.Lock()
			l.queue = append(failed, l.queue...)
			var droppedCount int
			if len(l.queue) > l.maxQueueSize {
				droppedCount = len(l.queue) - l.maxQueueSize
				// Zero the about-to-be-trimmed slots before advancing the slice.
				// append(failed, l.queue...) allocated a fresh backing array; without
				// zeroing, the Metadata map and CreatedAt pointer in each dropped slot
				// stay live in that array until the next flush reallocates — the same
				// memory-retention issue that enqueue()'s eviction path already fixes.
				for j := 0; j < droppedCount; j++ {
					l.queue[j] = LogEntry{}
				}
				l.queue = l.queue[droppedCount:]
			}
			l.mu.Unlock()
			if droppedCount > 0 {
				l.logger.Printf("[logira-sdk] queue overflow after failed flush: dropped %d oldest entries", droppedCount)
			}
			return
		}
	}
}

// Shutdown stops the ticker, waits for all goroutines to exit, and flushes
// any remaining entries. Safe to call multiple times — subsequent calls are
// no-ops.
//
// The final flush uses a background context with no deadline; each HTTP
// attempt is bounded by the Timeout in Config (default 10 s). In the worst
// case Shutdown can block for ceil(queueLen/100) × Timeout before returning.
func (l *Logger) Shutdown() {
	l.shutdownOnce.Do(func() {
		l.ticker.Stop()
		close(l.done)
		// Cancel in-flight HTTP requests BEFORE waiting so the run() goroutine
		// (which may be blocked inside sendBatch) unblocks promptly instead of
		// waiting for the full client timeout.
		l.cancel()
		// Wait for the background ticker goroutine.
		l.wg.Wait()

		// Block new enqueues. wg.Add for any batch-triggered Flush goroutine
		// is called under the same mutex, so setting closed=true here ensures
		// no new additions to wg after this point.
		l.mu.Lock()
		l.closed = true
		l.mu.Unlock()

		// Drain any batch-triggered goroutines that were started before closed
		// was set. Those that acquired flushMu will re-prepend their batches
		// (ctx is cancelled); those that lost the TryLock already returned with
		// their entries still in l.queue. Either way the final flush below
		// picks everything up.
		l.wg.Wait()

		// Final drain uses a fresh context — l.ctx is already cancelled.
		l.flushMu.Lock()
		defer l.flushMu.Unlock()
		l.flush(context.Background())
		// Release pooled keep-alive connections. Without this, idle connections
		// linger until their server-side timeout when programs create and shut
		// down multiple loggers during their lifetime.
		l.client.CloseIdleConnections()
	})
}

func (l *Logger) enqueue(level LogLevel, message string, metadata map[string]any, traceID ...string) {
	if level == "" {
		return
	}

	tid := ""
	if len(traceID) > 0 {
		tid = traceID[0]
	}

	var metaCopy map[string]any
	if len(metadata) > 0 {
		// json round-trip: validates serializability AND produces a deep copy so
		// the caller can mutate nested maps/slices after enqueue without affecting
		// queued data or causing data races with a concurrent sendBatch.
		encoded, err := json.Marshal(metadata)
		if err != nil {
			l.logger.Printf("[logira-sdk] dropping entry (metadata cannot serialize): %v", err)
			return
		}
		if err := json.Unmarshal(encoded, &metaCopy); err != nil {
			l.logger.Printf("[logira-sdk] dropping entry (metadata cannot deserialize): %v", err)
			return
		}
	}

	now := time.Now().UTC()
	entry := LogEntry{
		Level:       level,
		Message:     message,
		Metadata:    metaCopy,
		Environment: l.environment,
		Service:     l.service,
		Hostname:    l.hostname,
		TraceID:     tid,
		CreatedAt:   &now,
	}

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	// Drop the oldest entry before appending so the queue never exceeds the cap.
	// Zero the slot first to release Metadata map and CreatedAt pointer references;
	// without this the backing array keeps those allocations alive until its next
	// reallocation (potentially thousands of eviction cycles later).
	var dropped bool
	if len(l.queue) >= l.maxQueueSize {
		l.queue[0] = LogEntry{}
		l.queue = l.queue[1:]
		dropped = true
	}
	l.queue = append(l.queue, entry)
	shouldFlush := len(l.queue) >= l.batchSize
	// Increment wg under the same lock that guards closed, so Shutdown's
	// second wg.Wait() cannot return while a Flush goroutine is about to start.
	if shouldFlush {
		l.wg.Add(1)
	}
	l.mu.Unlock()
	// Log the drop outside the lock so I/O doesn't block concurrent enqueuers.
	if dropped {
		l.logger.Printf("[logira-sdk] queue full (maxQueueSize=%d): oldest entry dropped", l.maxQueueSize)
	}

	if shouldFlush {
		// Flush in a separate goroutine so the caller is never blocked by a
		// slow HTTP round-trip. TryLock avoids spawning a goroutine when a
		// flush is already in progress — the in-progress flush will drain the
		// entries we just added, so the extra goroutine would be a no-op.
		go func() {
			defer l.wg.Done()
			if !l.flushMu.TryLock() {
				// Another flush is running and will drain the queue.
				return
			}
			defer l.flushMu.Unlock()
			l.mu.Lock()
			closed := l.closed
			ctx := l.ctx
			l.mu.Unlock()
			if !closed {
				l.flush(ctx)
			}
		}()
	}
}

func (l *Logger) sendBatch(ctx context.Context, batch []LogEntry) error {
	body, err := json.Marshal(map[string]any{"logs": batch})
	if err != nil {
		// Wrap as permanent so flush() drops rather than re-prepends this batch.
		return fmt.Errorf("%w: marshal: %v", errPermanent, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.endpoint+"/v1/logs/batch", bytes.NewReader(body))
	if err != nil {
		// This branch is unreachable in normal operation: the URL is validated
		// once in New() and the method is a hardcoded constant. If somehow
		// reached, retrying will never help, so mark as permanent.
		return fmt.Errorf("%w: build request: %v", errPermanent, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", l.apiKey)
	req.Header.Set("User-Agent", "logira-sdk-go/"+sdkVersion)

	resp, err := l.client.Do(req)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	// Cap total body consumption at 4 KiB so the connection can be reused
	// without stalling on a misbehaving proxy. A single LimitReader is shared
	// between the error snippet read below and the drain defer so both reads
	// count against the same 4 KiB budget — total bytes read is always ≤ 4096.
	limitedBody := io.LimitReader(resp.Body, 4096)
	defer func() {
		io.Copy(io.Discard, limitedBody) //nolint:errcheck
		resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(limitedBody, 256))
		respBody := strings.TrimSpace(string(snippet))
		// Build the status string; only append the body snippet when non-empty
		// so the error message is never "HTTP 503: " with a dangling separator.
		var statusMsg string
		if respBody != "" {
			statusMsg = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, respBody)
		} else {
			statusMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		// 3xx: redirects are disabled (CheckRedirect returns ErrUseLastResponse),
		// so a redirect response means the endpoint is permanently misconfigured.
		// Retrying always gets the same redirect — treat as permanent so flush()
		// drops the batch instead of re-prepending it and looping forever.
		//
		// 4xx (except 429 Too Many Requests): permanent client errors that
		// retrying cannot fix.
		isPermanent := (resp.StatusCode >= 300 && resp.StatusCode < 400) ||
			(resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests)
		if isPermanent {
			return fmt.Errorf("%w: %s", errPermanent, statusMsg)
		}
		return errors.New(statusMsg)
	}

	return nil
}

func (l *Logger) run() {
	defer l.wg.Done()
	for {
		select {
		case <-l.ticker.C:
			l.Flush()
		case <-l.done:
			return
		}
	}
}
