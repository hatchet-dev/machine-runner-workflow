package otel

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
)

// ReplayStats is what Replay did.
type ReplayStats struct {
	// Files is how many *.otlp.gz files were read.
	Files int `json:"files"`
	// Messages is how many Export requests were sent (one HTTP POST each).
	Messages int `json:"messages"`
	// Records is the spans, data points and log records in those messages.
	Records int `json:"records"`
	// Failures is how many messages the endpoint rejected after retries.
	Failures int `json:"failures"`
}

// ReplayOptions tunes ReplayWithOptions. Replay uses the defaults.
type ReplayOptions struct {
	// Dir is the profiler's output directory (profiles/otel) holding the
	// traces/, metrics/ and logs/ subdirectories.
	Dir string
	// Endpoint is the OTLP/HTTP base URL; /v1/<signal> is appended.
	Endpoint string
	// Headers are added to every request (HyperDX: "authorization").
	Headers map[string]string
	// Logger receives progress and failures; nil discards them.
	Logger *slog.Logger
	// Concurrency is how many POSTs are in flight at once (default 4).
	Concurrency int
	// MaxAttempts is how often one message is tried on 429/5xx or a
	// connection error (default 5).
	MaxAttempts int
	// Backoff is the first retry delay; it doubles per attempt up to 10s
	// (default 500ms).
	Backoff time.Duration
	// Client is the HTTP client (default: 60s timeout).
	Client *http.Client
}

// Replay reads every *.otlp.gz file under <dir>/{traces,metrics,logs}/ (in
// name order, which is receive order) and POSTs each stored Export request to
// <endpoint>/v1/<signal> as gzip-compressed application/x-protobuf with the
// given headers, four at a time, retrying 429 and 5xx responses with backoff.
// It returns an error only when nothing could be read; rejected messages are
// counted in Failures.
func Replay(ctx context.Context, dir, endpoint string, headers map[string]string, logger *slog.Logger) (ReplayStats, error) {
	return ReplayWithOptions(ctx, ReplayOptions{Dir: dir, Endpoint: endpoint, Headers: headers, Logger: logger})
}

// ReplayWithOptions is Replay with every knob exposed.
func ReplayWithOptions(ctx context.Context, o ReplayOptions) (ReplayStats, error) {
	var stats ReplayStats
	if o.Dir == "" || o.Endpoint == "" {
		return stats, errors.New("replay: dir and endpoint are required")
	}
	if o.Concurrency <= 0 {
		o.Concurrency = 4
	}
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 5
	}
	if o.Backoff <= 0 {
		o.Backoff = 500 * time.Millisecond
	}
	if o.Client == nil {
		o.Client = &http.Client{Timeout: 60 * time.Second}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	o.Endpoint = strings.TrimRight(o.Endpoint, "/")

	type file struct {
		path   string
		signal Signal
	}
	var files []file
	for _, sig := range AllSignals {
		matches, err := filepath.Glob(filepath.Join(o.Dir, string(sig), "*.otlp.gz"))
		if err != nil {
			return stats, fmt.Errorf("replay: listing %s: %w", sig, err)
		}
		sort.Strings(matches)
		for _, m := range matches {
			files = append(files, file{path: m, signal: sig})
		}
	}
	if len(files) == 0 {
		return stats, fmt.Errorf("replay: no *.otlp.gz files under %s/{traces,metrics,logs}", o.Dir)
	}

	type job struct {
		signal Signal
		body   []byte
	}
	jobs := make(chan job)
	var sent, failed, records atomic.Int64
	var wg sync.WaitGroup
	r := &replayer{o: o}
	for i := 0; i < o.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if err := r.post(ctx, j.signal, j.body); err != nil {
					failed.Add(1)
					o.Logger.Warn("replay: message rejected", "signal", j.signal, "error", err)
					continue
				}
				sent.Add(1)
			}
		}()
	}

	var readErr error
	start := time.Now()
read:
	for _, f := range files {
		n, rec, err := readStream(ctx, f.path, f.signal, func(body []byte) {
			jobs <- job{signal: f.signal, body: body}
		})
		stats.Files++
		stats.Messages += n
		records.Add(int64(rec))
		if err != nil {
			readErr = fmt.Errorf("replay: %s: %w", f.path, err)
			break read
		}
		o.Logger.Info("replay: file queued", "file", f.path, "messages", n, "records", rec)
	}
	close(jobs)
	wg.Wait()

	stats.Records = int(records.Load())
	stats.Failures = int(failed.Load())
	o.Logger.Info("replay: done", "files", stats.Files, "messages", stats.Messages, "records", stats.Records, "failures", stats.Failures, "sent", sent.Load(), "elapsed", time.Since(start).Round(time.Millisecond))
	if readErr != nil {
		return stats, readErr
	}
	if err := ctx.Err(); err != nil {
		return stats, fmt.Errorf("replay: %w", err)
	}
	return stats, nil
}

// readStream decodes one stored file, calling fn with every message's raw
// bytes. It returns the message and record counts.
func readStream(ctx context.Context, path string, sig Signal, fn func(body []byte)) (messages, records int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return 0, 0, fmt.Errorf("gzip: %w", err)
	}
	defer func() { _ = zr.Close() }()
	br := bufio.NewReader(zr)
	for {
		if err := ctx.Err(); err != nil {
			return messages, records, err
		}
		body, err := readDelimited(br, maxRequestBytes)
		if errors.Is(err, io.EOF) {
			return messages, records, nil
		}
		if err != nil {
			return messages, records, fmt.Errorf("message %d: %w", messages+1, err)
		}
		msg := NewRequest(sig)
		if err := proto.Unmarshal(body, msg); err != nil {
			return messages, records, fmt.Errorf("message %d: decoding %s request: %w", messages+1, sig, err)
		}
		messages++
		records += countRecords(sig, msg)
		fn(body)
	}
}

type replayer struct {
	o ReplayOptions
}

// post sends one Export request, retrying 429, 5xx and transport errors.
func (r *replayer) post(ctx context.Context, sig Signal, body []byte) error {
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	if _, err := zw.Write(body); err != nil {
		return fmt.Errorf("gzip: %w", err)
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("gzip: %w", err)
	}
	url := r.o.Endpoint + "/v1/" + string(sig)

	var lastErr error
	for attempt := 1; attempt <= r.o.MaxAttempts; attempt++ {
		if attempt > 1 {
			delay := r.o.Backoff << (attempt - 2)
			if delay > 10*time.Second {
				delay = 10 * time.Second
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
			case <-time.After(delay):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(gz.Bytes()))
		if err != nil {
			return fmt.Errorf("building request: %w", err)
		}
		req.Header.Set("Content-Type", contentTypeProtobuf)
		req.Header.Set("Content-Encoding", "gzip")
		for k, v := range r.o.Headers {
			req.Header.Set(k, v)
		}
		resp, err := r.o.Client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("POST %s: %w", url, err)
			if ctx.Err() != nil {
				return lastErr
			}
			continue
		}
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		switch {
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			return nil
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			lastErr = fmt.Errorf("POST %s: HTTP %d: %s", url, resp.StatusCode, strings.TrimSpace(string(snippet)))
		default:
			return fmt.Errorf("POST %s: HTTP %d: %s", url, resp.StatusCode, strings.TrimSpace(string(snippet)))
		}
	}
	return fmt.Errorf("giving up after %d attempts: %w", r.o.MaxAttempts, lastErr)
}

// ReplayCmd is the otel-replay cobra command: it sends a run's dumped OTLP
// data to an OTLP/HTTP endpoint. The integrator adds it to the root command.
func ReplayCmd() *cobra.Command {
	var (
		dir         string
		endpoint    string
		headers     []string
		concurrency int
		logLevel    string
	)
	cmd := &cobra.Command{
		Use:   "otel-replay",
		Short: "Send the OTLP traces, metrics and logs the otel profiler dumped to an OTLP/HTTP endpoint",
		Long: `Reads the *.otlp.gz files the "otel" profiler exported under
<run export>/profiles/otel/{traces,metrics,logs}/ and POSTs every stored
Export request to <endpoint>/v1/{traces,metrics,logs} as gzip-compressed
protobuf, a few at a time, retrying on 429 and 5xx. Any OTLP/HTTP receiver
works; the data arrives exactly as the system under test exported it.

HyperDX (cloud) authenticates with the ingestion API key in an
"authorization" header:

  machine-runner otel-replay \
    --dir ./exports/my-run/<run id>/profiles/otel \
    --endpoint https://in-otel.hyperdx.io \
    --header authorization=$HYPERDX_API_KEY

ClickHouse takes OTLP through an OpenTelemetry Collector running the
clickhouse exporter (or a self-hosted HyperDX, which is the same thing);
point --endpoint at the collector's OTLP/HTTP port, no header needed:

  machine-runner otel-replay \
    --dir ./exports/my-run/<run id>/profiles/otel \
    --endpoint http://localhost:4318

Prints a JSON summary (files, messages, records, failures) and exits
non-zero when any message was rejected.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			hdrs := map[string]string{}
			for _, h := range headers {
				k, v, ok := strings.Cut(h, "=")
				k = strings.TrimSpace(k)
				if !ok || k == "" {
					return fmt.Errorf("--header %q: want key=value", h)
				}
				hdrs[k] = strings.TrimSpace(v)
			}
			var level slog.Level
			if err := level.UnmarshalText([]byte(logLevel)); err != nil {
				return fmt.Errorf("--log-level %q: %w", logLevel, err)
			}
			logger := slog.New(slog.NewTextHandler(cmd.ErrOrStderr(), &slog.HandlerOptions{Level: level}))

			stats, err := ReplayWithOptions(cmd.Context(), ReplayOptions{
				Dir:         dir,
				Endpoint:    endpoint,
				Headers:     hdrs,
				Logger:      logger,
				Concurrency: concurrency,
			})
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			if encErr := enc.Encode(stats); encErr != nil && err == nil {
				err = encErr
			}
			if err != nil {
				return err
			}
			if stats.Failures > 0 {
				return fmt.Errorf("%d of %d messages were rejected", stats.Failures, stats.Messages)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&dir, "dir", "", "the otel profiler's output directory: <run export>/profiles/otel (required)")
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "OTLP/HTTP base URL, e.g. https://in-otel.hyperdx.io or http://localhost:4318 (required)")
	cmd.Flags().StringArrayVar(&headers, "header", nil, "key=value header sent with every request (repeatable), e.g. --header authorization=$HYPERDX_API_KEY")
	cmd.Flags().IntVar(&concurrency, "concurrency", 4, "requests in flight at once")
	cmd.Flags().StringVar(&logLevel, "log-level", "info", "debug, info, warn or error")
	_ = cmd.MarkFlagRequired("dir")
	_ = cmd.MarkFlagRequired("endpoint")
	return cmd
}
