package logira

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingServer returns a test server and a pointer to the number of log
// entries it has received.
func countingServer(t *testing.T) (*httptest.Server, *int32) {
	t.Helper()
	var count int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		atomic.AddInt32(&count, int32(len(body["logs"])))
		w.WriteHeader(http.StatusCreated)
	}))
	return srv, &count
}

func newTestLogger(t *testing.T, srv *httptest.Server, overrides ...func(*Config)) *Logger {
	t.Helper()
	cfg := Config{
		APIKey:        "test-api-key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	}
	for _, fn := range overrides {
		fn(&cfg)
	}
	l, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// --- construction ---

func TestNew_EmptyAPIKey(t *testing.T) {
	_, err := New(Config{})
	if err == nil {
		t.Fatal("expected error for empty APIKey, got nil")
	}
}

func TestNew_InvalidEndpoint(t *testing.T) {
	for _, bad := range []string{"not-a-url", "://missing-scheme", "ftp://wrong-scheme"} {
		_, err := New(Config{APIKey: "key", Endpoint: bad})
		if err == nil {
			t.Errorf("expected error for invalid Endpoint %q, got nil", bad)
			continue
		}
		if !strings.Contains(err.Error(), "invalid Endpoint") {
			t.Errorf("endpoint %q: error should mention 'invalid Endpoint', got: %v", bad, err)
		}
	}
}

func TestNew_MaxQueueSizeCapped(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, MaxQueueSize: 10_000_000, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if l.maxQueueSize != maxQueueSizeCap {
		t.Errorf("MaxQueueSize above cap: want %d, got %d", maxQueueSizeCap, l.maxQueueSize)
	}
}

func TestMustNew_PanicsOnEmptyAPIKey(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected MustNew to panic on empty APIKey")
		}
	}()
	MustNew(Config{})
}

func TestMustNew_ReturnsLogger(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l := MustNew(Config{APIKey: "key", Endpoint: srv.URL, Logger: log.New(io.Discard, "", 0)})
	l.Shutdown()
}

func TestNew_ValidConfig(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	l.Shutdown()
}

func TestNew_Defaults(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if l.batchSize != 20 {
		t.Errorf("batchSize: want 20, got %d", l.batchSize)
	}
	if l.maxQueueSize != 10_000 {
		t.Errorf("maxQueueSize: want 10000, got %d", l.maxQueueSize)
	}
	if l.hostname == "" {
		t.Error("hostname should be cached on construction, got empty")
	}
}

func TestNew_CustomTimeout(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, Timeout: 42 * time.Second, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if l.client.Timeout != 42*time.Second {
		t.Errorf("client.Timeout: want 42s, got %v", l.client.Timeout)
	}
}

func TestNew_EnvironmentFromConfig(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, Environment: "staging", Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if l.environment != "staging" {
		t.Errorf("expected environment 'staging', got %q", l.environment)
	}
}

func TestNew_EnvironmentFromEnvVar(t *testing.T) {
	t.Setenv("APP_ENV", "staging-from-env")

	srv, _ := countingServer(t)
	defer srv.Close()

	// cfg.Environment empty → should fall back to APP_ENV
	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if l.environment != "staging-from-env" {
		t.Errorf("expected environment from APP_ENV, got %q", l.environment)
	}
}

func TestNew_EnvironmentSentInPayload(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, Environment: "production", BatchSize: 100, FlushInterval: 10 * time.Second, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	l.Info("hello", nil)
	l.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(received))
	}
	if env, _ := received[0]["environment"].(string); env != "production" {
		t.Errorf("expected environment 'production' in payload, got %q", env)
	}
}

// --- flushing ---

func TestFlush_SendsAllLevels(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-api-key") != "my-key" {
			t.Errorf("expected x-api-key header 'my-key', got %q", r.Header.Get("x-api-key"))
		}
		if r.URL.Path != "/v1/logs/batch" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{APIKey: "my-key", Endpoint: srv.URL, BatchSize: 100, FlushInterval: 10 * time.Second, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	l.Info("info msg", nil)
	l.Warn("warn msg", map[string]any{"k": "v"})
	l.Error("error msg", nil, "trace-abc")
	l.Debug("debug msg", nil)
	l.Custom("custom", "custom msg", nil)
	l.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 5 {
		t.Fatalf("expected 5 entries, got %d", len(received))
	}
}

func TestFlush_AutoTriggerOnBatchSize(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv, func(c *Config) { c.BatchSize = 3 })
	defer l.Shutdown()

	l.Info("a", nil)
	l.Info("b", nil)
	// Third call reaches batchSize and fires an async flush.
	l.Info("c", nil)
	// Explicit Flush() acquires flushMu, ensuring the async flush has completed
	// before the assertion runs.
	l.Flush()

	if n := atomic.LoadInt32(count); n != 3 {
		t.Errorf("expected 3 entries sent, got %d", n)
	}
}

func TestFlush_AfterShutdown_NoOp(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv)
	l.Info("msg", nil)
	l.Shutdown()

	// Calling Flush after Shutdown must not send duplicates or loop.
	l.Flush()
	l.Flush()

	if n := atomic.LoadInt32(count); n != 1 {
		t.Errorf("expected 1 entry (no duplicates after shutdown), got %d", n)
	}
}

func TestFlush_SurvivesTransientFailure(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex
	var callCount int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&callCount, 1) == 1 {
			// Fail the first request; entry must be re-prepended.
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	l.Info("survive me", nil)

	// First flush: server returns 503, entry re-prepended.
	l.Flush()
	// Second flush: server returns 201, entry delivered.
	l.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Errorf("expected entry to survive transient failure and be delivered on retry, got %d entries", len(received))
	}
}

func TestFlush_ReprependTrimsToMaxQueueSize(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	const maxQ = 5
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		MaxQueueSize:  maxQ,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	// Fill queue to cap.
	for i := 0; i < maxQ; i++ {
		l.Info("fill", nil)
	}

	// Flush fails → batch (5 entries) is re-prepended to empty queue.
	// No trimming needed: 5 == maxQueueSize.
	l.Flush()

	l.mu.Lock()
	qLen := len(l.queue)
	l.mu.Unlock()

	if qLen != maxQ {
		t.Errorf("after failed flush, queue length: want %d, got %d", maxQ, qLen)
	}

	// Add one more entry directly (bypassing batch trigger) to push queue to maxQ+1
	// so the next re-prepend overflows and the trim must kick in.
	l.mu.Lock()
	l.queue = append(l.queue, LogEntry{Level: LevelInfo, Message: "extra"})
	l.mu.Unlock()

	// Another failed flush: re-prepend would push total to maxQ+1; trim must kick in.
	l.Flush()

	l.mu.Lock()
	qLen = len(l.queue)
	l.mu.Unlock()

	if qLen != maxQ {
		t.Errorf("queue length after re-prepend trim: want %d, got %d", maxQ, qLen)
	}
}

// --- shutdown ---

func TestShutdown_IdempotentNoPanic(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv)
	l.Shutdown()
	l.Shutdown() // must not panic
	l.Shutdown()
}

func TestShutdown_FlushesRemainingEntries(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv)
	l.Info("msg1", nil)
	l.Info("msg2", nil)
	l.Shutdown()

	if n := atomic.LoadInt32(count); n != 2 {
		t.Errorf("expected 2 entries flushed on shutdown, got %d", n)
	}
}

func TestShutdown_DropsSubsequentEnqueues(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv)
	l.Info("before", nil)
	l.Shutdown()
	l.Info("after", nil) // must be silently dropped

	if n := atomic.LoadInt32(count); n != 1 {
		t.Errorf("expected 1 entry (before shutdown only), got %d", n)
	}
}

// --- queue cap ---

func TestMaxQueueSize_NeverExceedsCap(t *testing.T) {
	// Server blocks until unblocked so no flush fires during enqueue.
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey: "key",
		Endpoint: srv.URL,
		// Any value > 4 prevents auto-flush during the enqueue sequence below;
		// use maxBatchSize so the value is not silently clamped and the intent
		// is explicit.
		BatchSize:     maxBatchSize,
		FlushInterval: 10 * time.Second,
		MaxQueueSize:  3,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	l.Info("first", nil)
	l.Info("second", nil)
	l.Info("third", nil)
	l.Info("fourth", nil) // should evict "first"

	l.mu.Lock()
	qLen := len(l.queue)
	l.mu.Unlock()

	// Unblock the server so Shutdown's final flush can complete cleanly.
	close(block)
	l.Shutdown()

	if qLen != 3 {
		t.Errorf("expected queue length 3, got %d", qLen)
	}
}

// --- non-2xx error body ---

// TestSendBatch_4xxLogContainsStatusAndBody verifies that the diagnostic log
// for a dropped 4xx batch includes both the status code and the response body
// snippet so operators can diagnose the root cause.
func TestSendBatch_4xxLogContainsStatusAndBody(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("invalid api key")) //nolint:errcheck
	}))
	defer srv.Close()

	var buf strings.Builder
	l, err := New(Config{
		APIKey:        "bad-key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Shutdown)

	l.Info("test", nil)
	l.Flush()
	l.Flush() // second flush must NOT resend — batch was permanently dropped

	// 401 is a permanent error: exactly one HTTP request must be made.
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Errorf("expected exactly 1 HTTP call (batch dropped, not retried), got %d", n)
	}
	if !strings.Contains(buf.String(), "401") {
		t.Errorf("expected log to contain '401', got: %q", buf.String())
	}
	if !strings.Contains(buf.String(), "invalid api key") {
		t.Errorf("expected log to contain response body snippet, got: %q", buf.String())
	}
	if !strings.Contains(buf.String(), "dropping") {
		t.Errorf("expected log to mention 'dropping', got: %q", buf.String())
	}
}

// --- context cancellation ---

func TestShutdown_CancelsContext(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv)
	l.Shutdown()

	select {
	case <-l.ctx.Done():
		// context was cancelled ✓
	default:
		t.Error("expected l.ctx to be cancelled after Shutdown")
	}
}

// --- custom level ---

func TestCustom_EmptyLevelDropped(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv)
	defer l.Shutdown()

	l.Custom("", "should be dropped", nil)
	l.Flush()

	if n := atomic.LoadInt32(count); n != 0 {
		t.Errorf("expected 0 entries for empty level, got %d", n)
	}
}

func TestNew_NegativeConfigValuesUseDefaults(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     -1,
		FlushInterval: -time.Second,
		MaxQueueSize:  -99,
		Timeout:       -time.Millisecond,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if l.batchSize != 20 {
		t.Errorf("batchSize: want 20, got %d", l.batchSize)
	}
	if l.maxQueueSize != 10_000 {
		t.Errorf("maxQueueSize: want 10000, got %d", l.maxQueueSize)
	}
	if l.client.Timeout != 10*time.Second {
		t.Errorf("client.Timeout: want 10s, got %v", l.client.Timeout)
	}
}

func TestShutdown_CancelledContextNotLogged(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	var buf strings.Builder
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	l.Info("msg", nil)
	buf.Reset() // discard construction-time warnings (e.g. HTTP endpoint); only check shutdown output
	l.Shutdown() // cancels context; re-prepended entry is drained via context.Background()

	if buf.Len() > 0 {
		t.Errorf("expected no log output during clean Shutdown, got: %q", buf.String())
	}
}

// --- batch chunking ---

// TestFlush_ChunksAtMaxBatchSize verifies that flush() splits a queue larger
// than 100 entries into multiple requests, each ≤100 entries, and that all
// entries are delivered even when the server enforces the API limit.
func TestFlush_ChunksAtMaxBatchSize(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if len(body["logs"]) > 100 {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte("batch too large")) //nolint:errcheck
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	// Directly fill the queue with 150 entries, bypassing the auto-flush trigger.
	l.mu.Lock()
	for i := 0; i < 150; i++ {
		l.queue = append(l.queue, LogEntry{Level: LevelInfo, Message: fmt.Sprintf("msg-%d", i)})
	}
	l.mu.Unlock()

	l.Flush()

	mu.Lock()
	n := len(received)
	mu.Unlock()
	if n != 150 {
		t.Errorf("expected all 150 entries delivered via chunked sends, got %d", n)
	}
}

// TestBatchSizeCappedAt100 verifies that New() silently clamps BatchSize to
// the API's hard limit of 100 entries per request.
func TestBatchSizeCappedAt100(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	l, err := New(Config{APIKey: "key", Endpoint: srv.URL, BatchSize: 500, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if l.batchSize != 100 {
		t.Errorf("BatchSize > 100 should be capped to 100, got %d", l.batchSize)
	}
}

// --- metadata safety ---

// TestEnqueue_DropsNonSerializableMetadata verifies that an entry whose
// metadata cannot be JSON-serialized is silently dropped at enqueue time
// (not re-queued) and that surrounding good entries are still delivered.
func TestEnqueue_DropsNonSerializableMetadata(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	var buf strings.Builder
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	l.Info("good-before", nil)
	l.Info("bad", map[string]any{"ch": make(chan int)}) // chan is not JSON-serializable
	l.Info("good-after", nil)
	l.Flush()

	if n := atomic.LoadInt32(count); n != 2 {
		t.Errorf("expected 2 good entries delivered, got %d", n)
	}
	if !strings.Contains(buf.String(), "cannot serialize") {
		t.Errorf("expected diagnostic log for bad entry, got: %q", buf.String())
	}
}

// TestEnqueue_MetadataCopied verifies that mutating the metadata map after
// calling Info/Warn/Error/Debug does not affect the value already queued.
func TestEnqueue_MetadataCopied(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	meta := map[string]any{"status": "original"}
	l.Info("msg", meta)
	meta["status"] = "mutated" // must not affect the queued entry
	l.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(received))
	}
	got, _ := received[0]["metadata"].(map[string]any)["status"].(string)
	if got != "original" {
		t.Errorf("metadata should capture value at enqueue time: want %q, got %q", "original", got)
	}
}

// --- created_at timestamp ---

// TestLogEntry_CreatedAtIsStamped verifies that every entry carries a
// client-side created_at timestamp within the expected time window.
func TestLogEntry_CreatedAtIsStamped(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	before := time.Now().UTC().Add(-time.Second)
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	l.Info("timestamped", nil)
	l.Flush()
	after := time.Now().UTC().Add(time.Second)

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(received))
	}
	raw, ok := received[0]["created_at"].(string)
	if !ok {
		t.Fatal("created_at field missing or not a string in JSON payload")
	}
	ts, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		t.Fatalf("created_at is not a valid RFC3339 timestamp: %v", err)
	}
	if ts.Before(before) || ts.After(after) {
		t.Errorf("created_at %v not in expected range [%v, %v]", ts, before, after)
	}
}

// --- API key safety ---

// TestLogger_StringDoesNotLeakAPIKey verifies that String() and %%v formatting
// never expose the API key in their output.
func TestLogger_StringDoesNotLeakAPIKey(t *testing.T) {
	srv, _ := countingServer(t)
	defer srv.Close()

	const secret = "super-secret-api-key"
	l, err := New(Config{APIKey: secret, Endpoint: srv.URL, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	if s := l.String(); strings.Contains(s, secret) {
		t.Errorf("String() must not expose the API key, got: %q", s)
	}
	if s := fmt.Sprintf("%v", l); strings.Contains(s, secret) {
		t.Errorf("%%v formatting must not expose the API key, got: %q", s)
	}
}

// --- concurrency ---

// TestSendBatch_3xxIsPermanent verifies that 3xx responses are treated as
// permanent errors. Since CheckRedirect is set to return ErrUseLastResponse,
// the client never follows redirects; retrying the same batch would always
// receive the same redirect, so we must drop rather than re-prepend.
func TestSendBatch_3xxIsPermanent(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		code := code
		t.Run(fmt.Sprintf("HTTP_%d", code), func(t *testing.T) {
			var calls int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&calls, 1)
				w.Header().Set("Location", "https://example.com/v1/logs/batch")
				w.WriteHeader(code)
			}))
			defer srv.Close()

			var buf strings.Builder
			l, err := New(Config{
				APIKey:        "key",
				Endpoint:      srv.URL,
				BatchSize:     100,
				FlushInterval: 10 * time.Second,
				Logger:        log.New(&buf, "", 0),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(l.Shutdown)

			l.Info("should be dropped", nil)
			l.Flush()
			l.Flush() // must NOT re-send

			if n := atomic.LoadInt32(&calls); n != 1 {
				t.Errorf("HTTP %d: expected exactly 1 request (batch dropped, not retried), got %d", code, n)
			}
			if !strings.Contains(buf.String(), "dropping") {
				t.Errorf("HTTP %d: expected 'dropping' diagnostic, got: %q", code, buf.String())
			}
		})
	}
}

// TestSendBatch_4xxIsPermanent verifies that HTTP 4xx responses (except 429)
// are treated as permanent errors: the batch is dropped rather than
// re-prepended, so subsequent Flush calls do not re-send the same entries.
func TestSendBatch_4xxIsPermanent(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusBadRequest, http.StatusUnprocessableEntity} {
		code := code
		t.Run(fmt.Sprintf("HTTP_%d", code), func(t *testing.T) {
			var calls int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&calls, 1)
				w.WriteHeader(code)
			}))
			defer srv.Close()

			var buf strings.Builder
			l, err := New(Config{
				APIKey:        "key",
				Endpoint:      srv.URL,
				BatchSize:     100,
				FlushInterval: 10 * time.Second,
				Logger:        log.New(&buf, "", 0),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(l.Shutdown)

			l.Info("should be dropped", nil)
			l.Flush()
			l.Flush() // second flush must not re-send the batch

			if n := atomic.LoadInt32(&calls); n != 1 {
				t.Errorf("HTTP %d: expected exactly 1 request (batch dropped, not retried), got %d", code, n)
			}
		})
	}
}

// TestSendBatch_EmptyBodyNoTrailingColon verifies that when the server returns
// a non-2xx status with no body the error message contains the status code but
// does NOT end with a bare ": " separator (e.g. "HTTP 503: " looks wrong in
// operator logs).
func TestSendBatch_EmptyBodyNoTrailingColon(t *testing.T) {
	for _, code := range []int{http.StatusServiceUnavailable, http.StatusUnauthorized} {
		code := code
		t.Run(fmt.Sprintf("HTTP_%d", code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code) // no body written
			}))
			defer srv.Close()

			var buf strings.Builder
			l, err := New(Config{
				APIKey:        "key",
				Endpoint:      srv.URL,
				BatchSize:     100,
				FlushInterval: 10 * time.Second,
				Logger:        log.New(&buf, "", 0),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(l.Shutdown)

			l.Info("test", nil)
			l.Flush()

			logged := buf.String()
			if strings.Contains(logged, ": \n") || strings.HasSuffix(strings.TrimSpace(logged), ":") {
				t.Errorf("error message has trailing bare colon for empty body, got: %q", logged)
			}
			if !strings.Contains(logged, fmt.Sprintf("%d", code)) {
				t.Errorf("error message should contain status code %d, got: %q", code, logged)
			}
		})
	}
}

// TestSendBatch_429IsTransient verifies that 429 Too Many Requests is NOT
// treated as permanent — the batch must be re-prepended for retry.
func TestSendBatch_429IsTransient(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&calls, 1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	l.Info("rate-limited", nil)
	l.Flush() // 429 → entry re-prepended
	l.Flush() // 201 → entry delivered

	l.mu.Lock()
	qLen := len(l.queue)
	l.mu.Unlock()
	if qLen != 0 {
		t.Errorf("after successful retry, queue should be empty, got %d entries", qLen)
	}
}

// TestEnqueue_DeepCopyMetadata verifies that mutating a nested map after
// calling Info() does not affect the value already queued (deep copy, not
// shallow copy).
func TestEnqueue_DeepCopyMetadata(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	nested := map[string]any{"status": "original"}
	meta := map[string]any{"response": nested}
	l.Info("msg", meta)
	nested["status"] = "mutated" // must NOT affect the queued entry
	l.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(received))
	}
	resp, _ := received[0]["metadata"].(map[string]any)["response"].(map[string]any)
	if resp == nil {
		t.Fatal("nested metadata key 'response' missing")
	}
	got, _ := resp["status"].(string)
	if got != "original" {
		t.Errorf("deep copy: nested metadata should be 'original', got %q", got)
	}
}

// TestEnqueue_QueueFullLogsDroppedEntry verifies that when the queue is at
// capacity a diagnostic message is emitted so operators know data is being lost.
func TestEnqueue_QueueFullLogsDroppedEntry(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-block
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	var buf strings.Builder
	const maxQ = 3
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     maxBatchSize, // prevent batch-triggered flushes
		FlushInterval: 10 * time.Second,
		MaxQueueSize:  maxQ,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	l.Info("a", nil)
	l.Info("b", nil)
	l.Info("c", nil)
	l.Info("d", nil) // must evict "a" and log a warning

	close(block)
	l.Shutdown()

	if !strings.Contains(buf.String(), "queue full") {
		t.Errorf("expected 'queue full' diagnostic when cap is exceeded, got: %q", buf.String())
	}
}

// TestFlush_ReprependTrimLogsDropped verifies that when a failed-flush
// re-prepend overflows the queue cap, a diagnostic message reports the number
// of entries dropped so operators know data was lost during an outage.
func TestFlush_ReprependTrimLogsDropped(t *testing.T) {
	// Server always fails so the re-prepend path is exercised on every flush.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	var buf strings.Builder
	const maxQ = 3
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     maxBatchSize,
		FlushInterval: 10 * time.Second,
		MaxQueueSize:  maxQ,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	// Fill queue to cap.
	for i := 0; i < maxQ; i++ {
		l.Info("fill", nil)
	}

	// First flush fails: 3 entries re-prepended to empty queue → len=3=maxQ, no overflow yet.
	l.Flush()

	// Add one entry directly (bypassing batchSize trigger) to push queue to maxQ+1.
	l.mu.Lock()
	l.queue = append(l.queue, LogEntry{Level: LevelInfo, Message: "extra"})
	l.mu.Unlock()

	// Second flush fails: 4 entries re-prepended, trimmed to maxQ=3 → 1 dropped → log emitted.
	l.Flush()

	if !strings.Contains(buf.String(), "dropped") {
		t.Errorf("expected 'dropped' diagnostic on re-prepend overflow, got: %q", buf.String())
	}
}

// TestSendBatch_ResponseBodyReadCappedAt4096 verifies that the total number of
// bytes consumed from the response body never exceeds 4096, even when the
// server returns an error status with a large body. The shared LimitReader
// must account for bytes read by the error snippet AND the drain defer.
func TestSendBatch_ResponseBodyReadCappedAt4096(t *testing.T) {
	const largeBody = 8192
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		body := make([]byte, largeBody)
		for i := range body {
			body[i] = 'x'
		}
		w.Write(body) //nolint:errcheck
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Shutdown)

	// Use a counting body wrapper to measure bytes actually read by the client.
	var clientRead int64
	origTransport := l.client.Transport
	l.client.Transport = &countingTransport{wrapped: origTransport, read: &clientRead}

	l.Info("test", nil)
	l.Flush()

	if clientRead > 4096 {
		t.Errorf("response body bytes read by client: want ≤ 4096, got %d", clientRead)
	}
}

// countingTransport wraps an http.RoundTripper and counts response body bytes read.
type countingTransport struct {
	wrapped http.RoundTripper
	read    *int64
}

func (ct *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := ct.wrapped.RoundTrip(req)
	if err != nil || resp == nil {
		return resp, err
	}
	resp.Body = &countingReader{ReadCloser: resp.Body, read: ct.read}
	return resp, nil
}

type countingReader struct {
	io.ReadCloser
	read *int64
}

func (cr *countingReader) Read(p []byte) (int, error) {
	n, err := cr.ReadCloser.Read(p)
	atomic.AddInt64(cr.read, int64(n))
	return n, err
}

func TestConcurrentEnqueue_RaceFree(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	l := newTestLogger(t, srv, func(c *Config) { c.BatchSize = 10 })
	defer l.Shutdown()

	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.Info("concurrent", nil)
		}()
	}
	wg.Wait()
	l.Flush()

	if n := atomic.LoadInt32(count); n != 200 {
		t.Errorf("expected 200 entries, got %d", n)
	}
}

// --- endpoint normalisation ---

// TestNew_EndpointTrailingSlashesStripped verifies that one or more trailing
// slashes on Endpoint are stripped before use, so the constructed batch URL
// is never malformed (e.g. "https://host//v1/logs/batch").
func TestNew_EndpointTrailingSlashesStripped(t *testing.T) {
	var (
		mu          sync.Mutex
		requestPath string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestPath = r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	for _, endpoint := range []string{srv.URL + "/", srv.URL + "//", srv.URL + "///"} {
		mu.Lock()
		requestPath = ""
		mu.Unlock()
		l, err := New(Config{
			APIKey:        "key",
			Endpoint:      endpoint,
			BatchSize:     100,
			FlushInterval: 10 * time.Second,
			Logger:        log.New(io.Discard, "", 0),
		})
		if err != nil {
			t.Fatalf("endpoint %q: unexpected error: %v", endpoint, err)
		}

		l.Info("test", nil)
		l.Flush()
		l.Shutdown()

		mu.Lock()
		got := requestPath
		mu.Unlock()
		if got != "/v1/logs/batch" {
			t.Errorf("endpoint %q: want path /v1/logs/batch, got %q", endpoint, got)
		}
	}
}

// --- mixed permanent/transient errors in one flush ---

// TestFlush_PermanentThenTransientInSameQueue verifies that when flush()
// encounters a permanent failure (dropped) followed by a transient failure
// (re-prepended) in the same queue snapshot, only the transient batch and
// everything after it are re-queued — the permanent batch is gone forever.
func TestFlush_PermanentThenTransientInSameQueue(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		switch n {
		case 1:
			w.WriteHeader(http.StatusUnauthorized) // permanent: batch 1 dropped
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable) // transient: batch 2 re-prepended
		default:
			w.WriteHeader(http.StatusCreated) // success on retry
		}
	}))
	defer srv.Close()

	var buf strings.Builder
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	// Directly fill the queue with 2 batches worth of entries.
	l.mu.Lock()
	for i := 0; i < maxBatchSize; i++ {
		l.queue = append(l.queue, LogEntry{Level: LevelInfo, Message: fmt.Sprintf("permanent-%d", i)})
	}
	for i := 0; i < maxBatchSize; i++ {
		l.queue = append(l.queue, LogEntry{Level: LevelInfo, Message: fmt.Sprintf("transient-%d", i)})
	}
	l.mu.Unlock()

	// First flush: batch 1 → 401 (permanent, dropped), batch 2 → 503 (transient, re-prepended).
	l.Flush()

	l.mu.Lock()
	qLen := len(l.queue)
	l.mu.Unlock()
	if qLen != maxBatchSize {
		t.Errorf("after first flush: want %d re-prepended entries (second batch only), got %d", maxBatchSize, qLen)
	}
	if !strings.Contains(buf.String(), "dropping") {
		t.Errorf("expected 'dropping' diagnostic for permanent error, got: %q", buf.String())
	}

	// Second flush: the re-prepended transient batch is now delivered.
	l.Flush()

	l.mu.Lock()
	qLen = len(l.queue)
	l.mu.Unlock()
	if qLen != 0 {
		t.Errorf("after second flush: queue should be empty, got %d entries", qLen)
	}
}

// --- Flush() concurrent with Shutdown() ---

// TestFlush_ConcurrentWithShutdown verifies that calling Flush() concurrently
// with Shutdown() neither deadlocks nor loses data. The final Shutdown flush
// must deliver every entry that was enqueued before Shutdown was called.
func TestFlush_ConcurrentWithShutdown(t *testing.T) {
	srv, count := countingServer(t)
	defer srv.Close()

	const numEntries = 50
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < numEntries; i++ {
		l.Info("entry", nil)
	}

	// Race Flush() against Shutdown() — either may win the flushMu acquire.
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.Flush()
	}()
	l.Shutdown()
	<-done

	if n := atomic.LoadInt32(count); n != numEntries {
		t.Errorf("expected all %d entries delivered, got %d", numEntries, n)
	}
}

// --- security: redirect handling ---

// TestSendBatch_RedirectNotFollowed verifies that the HTTP client does NOT
// follow server-issued redirects. Following a redirect could silently forward
// the x-api-key header to an unintended host, because Go strips Authorization
// on cross-host redirects but does not strip arbitrary custom headers.
func TestSendBatch_RedirectNotFollowed(t *testing.T) {
	var redirectHits, finalHits int32

	// finalSrv is a second server that must never receive the API key.
	finalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&finalHits, 1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer finalSrv.Close()

	// redirectSrv responds with a 302 pointing at finalSrv.
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&redirectHits, 1)
		http.Redirect(w, r, finalSrv.URL+"/v1/logs/batch", http.StatusFound)
	}))
	defer redirectSrv.Close()

	var buf strings.Builder
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      redirectSrv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Shutdown)

	l.Info("test", nil)
	l.Flush()

	if n := atomic.LoadInt32(&redirectHits); n != 1 {
		t.Errorf("expected exactly 1 hit on redirect server, got %d", n)
	}
	if n := atomic.LoadInt32(&finalHits); n != 0 {
		t.Errorf("redirect must not be followed: final server should have 0 hits, got %d", n)
	}
	// 302 is a 3xx — not a 4xx permanent error — so the batch is re-prepended,
	// not dropped. We just need to confirm the redirect was not followed.
}

// TestShutdown_ContextCancelledNotLogged verifies that when Shutdown() cancels
// the in-flight context, the resulting context.Canceled error from the HTTP
// transport is NOT logged as "send failed". The entry is silently re-prepended
// and delivered by the final background-context flush inside Shutdown().
func TestShutdown_ContextCancelledNotLogged(t *testing.T) {
	// Server blocks until released, ensuring that the HTTP request is in-flight
	// when Shutdown() cancels the context.
	block := make(chan struct{})
	var received int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
			return
		}
		atomic.AddInt32(&received, 1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	var buf strings.Builder
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	l.Info("msg", nil)
	buf.Reset()

	// Start a flush so an HTTP request is in-flight, then cancel via Shutdown.
	// Shutdown cancels l.ctx (causing context.Canceled) and then performs a
	// final flush with context.Background() that unblocks once we close block.
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		// Brief delay so the flush goroutine can start its HTTP round-trip.
		time.Sleep(10 * time.Millisecond)
		close(block)    // unblock the server for the final flush
		l.Shutdown()
	}()

	l.Flush() // may get context.Canceled or succeed; either is fine
	<-shutdownDone

	if strings.Contains(buf.String(), "send failed") {
		t.Errorf("context.Canceled must not produce 'send failed' log, got: %q", buf.String())
	}
}

// --- multi-batch all-permanent ---

// TestFlush_AllBatchesPermanent verifies that when every batch in a flush
// returns a permanent error (401), all entries are dropped, the queue is
// empty afterwards, and a second Flush makes no additional HTTP calls.
// This exercises the continue path through the entire flush loop — a scenario
// not covered by the single-batch permanent tests.
func TestFlush_AllBatchesPermanent(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	var buf strings.Builder
	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     100,
		FlushInterval: 10 * time.Second,
		Logger:        log.New(&buf, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Shutdown)

	// 250 entries → 3 batches (100 + 100 + 50), all permanent.
	l.mu.Lock()
	for i := 0; i < 250; i++ {
		l.queue = append(l.queue, LogEntry{Level: LevelInfo, Message: fmt.Sprintf("msg-%d", i)})
	}
	l.mu.Unlock()

	l.Flush()

	// All 3 batches dropped — queue must be empty.
	l.mu.Lock()
	qLen := len(l.queue)
	l.mu.Unlock()
	if qLen != 0 {
		t.Errorf("queue should be empty after all-permanent flush, got %d entries", qLen)
	}
	if n := atomic.LoadInt32(&calls); n != 3 {
		t.Errorf("expected exactly 3 HTTP calls (one per batch), got %d", n)
	}

	// Second flush must make no additional HTTP calls — nothing was re-prepended.
	l.Flush()
	if n := atomic.LoadInt32(&calls); n != 3 {
		t.Errorf("after second flush, call count should still be 3 (no retry), got %d", n)
	}
	if !strings.Contains(buf.String(), "dropping") {
		t.Errorf("expected 'dropping' diagnostic for each permanent batch, got: %q", buf.String())
	}
}

// --- MaxQueueSize=1 boundary ---

// TestMaxQueueSize_One verifies correct behaviour with the minimum meaningful
// queue size: every new enqueue evicts the previous entry, so only the most
// recent entry is ever sent.
func TestMaxQueueSize_One(t *testing.T) {
	var received []map[string]any
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string][]map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body["logs"]...)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	l, err := New(Config{
		APIKey:        "key",
		Endpoint:      srv.URL,
		BatchSize:     maxBatchSize, // prevent batch-triggered flushes
		FlushInterval: 10 * time.Second,
		MaxQueueSize:  1,
		Logger:        log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Shutdown()

	l.Info("first", nil)
	l.Info("second", nil)  // evicts "first"
	l.Info("third", nil)   // evicts "second"
	l.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("MaxQueueSize=1: expected exactly 1 entry sent (most recent), got %d", len(received))
	}
	if msg, _ := received[0]["message"].(string); msg != "third" {
		t.Errorf("MaxQueueSize=1: expected most recent entry 'third', got %q", msg)
	}
}
