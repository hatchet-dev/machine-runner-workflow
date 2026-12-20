// Package otel is the "otel" profiling tool: an OTLP receiver that dumps the
// traces, metrics and logs the system under test exports during a benchmark
// into the run's export location, in OTLP wire format. The benchmark box
// usually has no route to HyperDX or ClickHouse (and must not pay for the
// network round trips while it is being measured), so the tool stands in for
// the collector: it speaks OTLP/gRPC and OTLP/HTTP (protobuf and JSON, plain
// or gzip) exactly like one, which means the system under test only needs
// OTEL_EXPORTER_OTLP_ENDPOINT pointed at it. Payloads are buffered in memory
// and exported in batches as gzip-compressed, length-delimited
// Export*ServiceRequest streams under profiles/otel/<signal>/, with an
// index.csv listing every file and its record counts. The otel-replay command
// (ReplayCmd) later POSTs those files to any OTLP/HTTP endpoint.
//
// A run config enables it with:
//
//	{"tool": "otel", "config": {"grpcListen": ":4317", "httpListen": ":4318", "flushInterval": "30s"}}
package otel

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// Name is the tool's registered name.
const Name = "otel"

// Defaults.
const (
	// The receiver listens on loopback unless told otherwise: it is
	// unauthenticated, and on EC2 the default security group lets other
	// members of the group reach it. Set grpcListen/httpListen to ":4317" /
	// ":4318" to accept telemetry from containers on the same host.
	DefaultGRPCListen     = "127.0.0.1:4317"
	DefaultHTTPListen     = "127.0.0.1:4318"
	DefaultFlushInterval  = 30 * time.Second
	DefaultMaxBufferBytes = 64 << 20

	// maxRequestBytes caps one Export request (compressed on the wire for
	// HTTP, after decoding for gRPC), well above the SDKs' default batch
	// sizes.
	maxRequestBytes = 64 << 20
	// maxExportAttempts is how many flushes a batch survives failing Put
	// before it is dropped.
	maxExportAttempts = 3
	// putTimeout bounds one Put during a periodic flush.
	putTimeout = 60 * time.Second
	// shutdownTimeout bounds the graceful listener shutdown at Stop.
	shutdownTimeout = 3 * time.Second
	// ContentType is the content type of the exported stream files.
	ContentType = "application/gzip"
	// IndexFile is the per-file index exported next to the signal directories.
	IndexFile = "index.csv"
)

// Signal is one OTLP signal; its name is the directory and the OTLP/HTTP path
// segment (/v1/<signal>).
type Signal string

// The signals the tool receives.
const (
	SignalTraces  Signal = "traces"
	SignalMetrics Signal = "metrics"
	SignalLogs    Signal = "logs"
)

// AllSignals lists the signals in export order.
var AllSignals = []Signal{SignalTraces, SignalMetrics, SignalLogs}

// Config is the tool's `config` block in a run config.
type Config struct {
	// GRPCListen is the OTLP/gRPC listen address (default "127.0.0.1:4317"); an empty
	// string disables the gRPC listener.
	GRPCListen *string `json:"grpcListen,omitempty"`
	// HTTPListen is the OTLP/HTTP listen address (default "127.0.0.1:4318"); an empty
	// string disables the HTTP listener.
	HTTPListen *string `json:"httpListen,omitempty"`
	// Signals are the signals to accept ("traces", "metrics", "logs"; default
	// all three). Requests for other signals get Unimplemented / 404.
	Signals []string `json:"signals,omitempty"`
	// FlushInterval is how often buffered payloads are exported (default 30s).
	FlushInterval profiler.Duration `json:"flushInterval,omitempty"`
	// MaxBufferBytes flushes early once the buffer holds this much (default
	// 64 MiB). When the exporter keeps failing, buffered data is capped at
	// about twice this: beyond that, payloads are dropped and counted.
	MaxBufferBytes int64 `json:"maxBufferBytes,omitempty"`
}

func init() {
	profiler.Register(Name, New)
}

// New builds the tool from a run config's config map.
func New(cfg map[string]any) (profiler.Profiler, error) {
	var c Config
	if err := profiler.DecodeConfig(cfg, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", Name, err)
	}
	return NewTool(c)
}

// NewTool builds the tool from a decoded Config, applying defaults.
func NewTool(c Config) (*Tool, error) {
	t := &Tool{
		cfg:      c,
		grpcAddr: DefaultGRPCListen,
		httpAddr: DefaultHTTPListen,
		signals:  map[Signal]bool{},
		pending:  map[Signal][]entry{},
		received: map[Signal]*counts{},
		kick:     make(chan struct{}, 1),
	}
	if c.GRPCListen != nil {
		t.grpcAddr = *c.GRPCListen
	}
	if c.HTTPListen != nil {
		t.httpAddr = *c.HTTPListen
	}
	if t.grpcAddr == "" && t.httpAddr == "" {
		return nil, fmt.Errorf("%s: both listeners are disabled", Name)
	}
	if len(c.Signals) == 0 {
		for _, s := range AllSignals {
			t.signals[s] = true
		}
	}
	for _, s := range c.Signals {
		switch sig := Signal(s); sig {
		case SignalTraces, SignalMetrics, SignalLogs:
			t.signals[sig] = true
		default:
			return nil, fmt.Errorf("%s: unknown signal %q (want traces, metrics or logs)", Name, s)
		}
	}
	t.flushInterval = c.FlushInterval.Duration()
	if t.flushInterval == 0 {
		t.flushInterval = DefaultFlushInterval
	}
	if t.flushInterval < 0 {
		return nil, fmt.Errorf("%s: flushInterval must be positive", Name)
	}
	t.maxBuffer = c.MaxBufferBytes
	if t.maxBuffer == 0 {
		t.maxBuffer = DefaultMaxBufferBytes
	}
	if t.maxBuffer < 0 {
		return nil, fmt.Errorf("%s: maxBufferBytes must be positive", Name)
	}
	for _, s := range AllSignals {
		t.received[s] = &counts{}
	}
	return t, nil
}

// counts tallies payloads and their records (spans, data points, log
// records).
type counts struct {
	payloads int
	records  int
}

// entry is one received Export request waiting for a flush.
type entry struct {
	raw        []byte
	records    int
	receivedAt time.Time
}

// batch is one encoded file waiting to be exported, or retried.
type batch struct {
	key      string
	signal   Signal
	data     []byte
	messages int
	records  int
	first    time.Time
	last     time.Time
	attempts int
}

// indexRow is one line of index.csv.
type indexRow struct {
	file     string
	signal   Signal
	messages int
	records  int
	bytes    int
	first    time.Time
	last     time.Time
}

// Tool is the running receiver. Build it with New or NewTool.
type Tool struct {
	cfg           Config
	grpcAddr      string
	httpAddr      string
	signals       map[Signal]bool
	flushInterval time.Duration
	maxBuffer     int64

	env     profiler.Env
	started time.Time

	grpcLis net.Listener
	httpLis net.Listener
	grpcSrv *grpc.Server
	httpSrv *http.Server
	serveWG sync.WaitGroup

	cancel context.CancelFunc
	done   chan struct{}
	kick   chan struct{}

	// mu guards everything below.
	mu              sync.Mutex
	pending         map[Signal][]entry
	pendingBytes    int64
	received        map[Signal]*counts
	dropped         counts
	droppedFiles    int
	errors          int
	lastErr         string
	files           []string
	rows            []indexRow
	indexExported   bool
	exportedBytes   int64
	outbox          []*batch
	seq             int
	outboxBytes     atomic.Int64
	stopped         bool
	finishedSummary *profiler.Summary
}

// Name implements profiler.Profiler.
func (t *Tool) Name() string { return Name }

// GRPCAddr is the address the OTLP/gRPC listener is bound to ("" when
// disabled or not started); with a ":0" config this is how to find the port.
func (t *Tool) GRPCAddr() string {
	if t.grpcLis == nil {
		return ""
	}
	return t.grpcLis.Addr().String()
}

// HTTPAddr is the address the OTLP/HTTP listener is bound to ("" when
// disabled or not started).
func (t *Tool) HTTPAddr() string {
	if t.httpLis == nil {
		return ""
	}
	return t.httpLis.Addr().String()
}

// Start implements profiler.Profiler: it binds the listeners and starts
// serving and the flush loop. A listener that cannot bind is a Start error
// (a port in use is a configuration problem, not a transient one).
func (t *Tool) Start(ctx context.Context, env profiler.Env) error {
	if env.Put == nil {
		return fmt.Errorf("%s: env has no Put", Name)
	}
	t.env = env
	t.started = t.now()

	if t.grpcAddr != "" {
		lis, err := net.Listen("tcp", t.grpcAddr)
		if err != nil {
			return fmt.Errorf("%s: listen grpc %s: %w", Name, t.grpcAddr, err)
		}
		t.grpcLis = lis
		t.grpcSrv = t.newGRPCServer()
	}
	if t.httpAddr != "" {
		lis, err := net.Listen("tcp", t.httpAddr)
		if err != nil {
			if t.grpcLis != nil {
				_ = t.grpcLis.Close()
				t.grpcLis = nil
			}
			return fmt.Errorf("%s: listen http %s: %w", Name, t.httpAddr, err)
		}
		t.httpLis = lis
		t.httpSrv = t.newHTTPServer()
	}

	if t.grpcSrv != nil {
		t.serveWG.Add(1)
		go func() {
			defer t.serveWG.Done()
			if err := t.grpcSrv.Serve(t.grpcLis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				t.recordError(fmt.Errorf("grpc server: %w", err))
			}
		}()
	}
	if t.httpSrv != nil {
		t.serveWG.Add(1)
		go func() {
			defer t.serveWG.Done()
			if err := t.httpSrv.Serve(t.httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
				t.recordError(fmt.Errorf("http server: %w", err))
			}
		}()
	}

	// the loop outlives a cancelled step context so a timed-out benchmark
	// still gets its data exported; Stop ends it
	loopCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	t.cancel = cancel
	t.done = make(chan struct{})
	go t.loop(loopCtx)

	t.logger().Info("otlp receiver listening", "grpc", t.GRPCAddr(), "http", t.HTTPAddr(), "signals", t.signalNames(), "flushInterval", t.flushInterval)
	return nil
}

func (t *Tool) loop(ctx context.Context) {
	defer close(t.done)
	ticker := time.NewTicker(t.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.flush(ctx)
		case <-t.kick:
			t.flush(ctx)
		}
	}
}

// Stop implements profiler.Profiler: it closes the listeners (letting
// in-flight requests finish briefly), exports everything still buffered and
// reports. Calling it twice returns the same Summary.
func (t *Tool) Stop(ctx context.Context) profiler.Summary {
	t.mu.Lock()
	if t.finishedSummary != nil {
		s := *t.finishedSummary
		t.mu.Unlock()
		return s
	}
	t.mu.Unlock()

	t.shutdownListeners(ctx)
	t.mu.Lock()
	t.stopped = true // nothing can arrive now; anything that still does is counted as dropped
	t.mu.Unlock()
	if t.cancel != nil {
		t.cancel()
		<-t.done
	}
	if t.env.Put != nil {
		t.flush(ctx)
		if len(t.outbox) > 0 {
			// Stop's context ran out before everything was exported
			t.mu.Lock()
			for _, b := range t.outbox {
				t.droppedFiles++
				t.dropped.payloads += b.messages
				t.dropped.records += b.records
			}
			t.outbox = nil
			t.mu.Unlock()
		}
	}

	s := t.summary()
	t.mu.Lock()
	t.finishedSummary = &s
	t.mu.Unlock()
	return s
}

func (t *Tool) shutdownListeners(ctx context.Context) {
	shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	var wg sync.WaitGroup
	if t.grpcSrv != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stopped := make(chan struct{})
			go func() {
				t.grpcSrv.GracefulStop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-shutCtx.Done():
				t.grpcSrv.Stop()
				<-stopped
			}
		}()
	}
	if t.httpSrv != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := t.httpSrv.Shutdown(shutCtx); err != nil {
				_ = t.httpSrv.Close()
			}
		}()
	}
	wg.Wait()
	t.serveWG.Wait()
}

// accept buffers one Export request. raw is its serialized form when the
// caller already has it (HTTP protobuf bodies); otherwise msg is marshalled.
// It never blocks on the export path.
func (t *Tool) accept(sig Signal, msg proto.Message, raw []byte) error {
	records := countRecords(sig, msg)
	if raw == nil {
		b, err := proto.Marshal(msg)
		if err != nil {
			t.recordError(fmt.Errorf("marshal %s request: %w", sig, err))
			return fmt.Errorf("marshal %s request: %w", sig, err)
		}
		raw = b
	}
	now := t.now()

	t.mu.Lock()
	c := t.received[sig]
	c.payloads++
	c.records += records
	// the bound counts what is already held, so one payload is always
	// accepted into an empty buffer; memory peaks at about 2x maxBufferBytes
	// plus one request
	if t.stopped || t.pendingBytes+t.outboxBytes.Load() > 2*t.maxBuffer {
		t.dropped.payloads++
		t.dropped.records += records
		n := t.dropped.payloads
		t.mu.Unlock()
		if n == 1 || n%1000 == 0 {
			t.logger().Warn("dropping payload: buffer over limit or receiver stopped", "signal", sig, "dropped", n, "maxBufferBytes", t.maxBuffer)
		}
		return nil
	}
	t.pending[sig] = append(t.pending[sig], entry{raw: raw, records: records, receivedAt: now})
	t.pendingBytes += int64(len(raw))
	kick := t.pendingBytes > t.maxBuffer
	t.mu.Unlock()

	if kick {
		select {
		case t.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

// flush encodes the pending payloads into one file per signal, exports every
// file in the outbox (new and previously failed) and re-exports the index. It
// runs on the flush goroutine or, after the loop has ended, in Stop.
func (t *Tool) flush(ctx context.Context) {
	t.mu.Lock()
	taken := t.pending
	t.pending = map[Signal][]entry{}
	t.pendingBytes = 0
	now := t.now()
	t.mu.Unlock()

	for _, sig := range AllSignals {
		entries := taken[sig]
		if len(entries) == 0 {
			continue
		}
		b, err := t.encode(sig, entries, now)
		if err != nil {
			t.recordError(err)
			continue
		}
		t.outbox = append(t.outbox, b)
		t.outboxBytes.Add(int64(len(b.data)))
	}
	if len(t.outbox) == 0 {
		return
	}

	var kept []*batch
	exported := false
	for i, b := range t.outbox {
		if ctx.Err() != nil {
			kept = append(kept, t.outbox[i:]...)
			break
		}
		putCtx, cancel := context.WithTimeout(ctx, putTimeout)
		err := t.env.Put(putCtx, b.key, bytes.NewReader(b.data), ContentType)
		cancel()
		if err == nil {
			exported = true
			t.outboxBytes.Add(-int64(len(b.data)))
			t.mu.Lock()
			t.files = append(t.files, b.key)
			t.exportedBytes += int64(len(b.data))
			t.rows = append(t.rows, indexRow{file: b.key, signal: b.signal, messages: b.messages, records: b.records, bytes: len(b.data), first: b.first, last: b.last})
			t.mu.Unlock()
			continue
		}
		b.attempts++
		t.recordError(fmt.Errorf("export %s (attempt %d/%d): %w", b.key, b.attempts, maxExportAttempts, err))
		if b.attempts >= maxExportAttempts {
			t.outboxBytes.Add(-int64(len(b.data)))
			t.mu.Lock()
			t.droppedFiles++
			t.dropped.payloads += b.messages
			t.dropped.records += b.records
			t.mu.Unlock()
			t.logger().Warn("dropping batch after repeated export failures", "file", b.key, "messages", b.messages, "records", b.records)
			continue
		}
		kept = append(kept, b)
	}
	t.outbox = kept
	if exported {
		t.exportIndex(ctx)
	}
}

// encode writes the entries as a gzip-compressed stream of length-delimited
// messages (uvarint length, then the serialized Export*ServiceRequest).
func (t *Tool) encode(sig Signal, entries []entry, now time.Time) (*batch, error) {
	t.mu.Lock()
	t.seq++
	seq := t.seq
	t.mu.Unlock()

	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", sig, err)
	}
	b := &batch{
		key:    fmt.Sprintf("%s/%d-%06d.otlp.gz", sig, now.Unix(), seq),
		signal: sig,
		first:  entries[0].receivedAt,
		last:   entries[0].receivedAt,
	}
	var hdr []byte
	for _, e := range entries {
		hdr = protowire.AppendVarint(hdr[:0], uint64(len(e.raw)))
		if _, err := zw.Write(hdr); err != nil {
			return nil, fmt.Errorf("encode %s: %w", sig, err)
		}
		if _, err := zw.Write(e.raw); err != nil {
			return nil, fmt.Errorf("encode %s: %w", sig, err)
		}
		b.messages++
		b.records += e.records
		if e.receivedAt.Before(b.first) {
			b.first = e.receivedAt
		}
		if e.receivedAt.After(b.last) {
			b.last = e.receivedAt
		}
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("encode %s: %w", sig, err)
	}
	b.data = buf.Bytes()
	return b, nil
}

// IndexHeader is the first line of index.csv.
var IndexHeader = []string{"file", "signal", "messages", "records", "bytes", "firstReceivedAt", "lastReceivedAt"}

func (t *Tool) exportIndex(ctx context.Context) {
	t.mu.Lock()
	rows := append([]indexRow(nil), t.rows...)
	t.mu.Unlock()

	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	_ = w.Write(IndexHeader)
	for _, r := range rows {
		_ = w.Write([]string{
			r.file, string(r.signal),
			strconv.Itoa(r.messages), strconv.Itoa(r.records), strconv.Itoa(r.bytes),
			r.first.UTC().Format(time.RFC3339Nano), r.last.UTC().Format(time.RFC3339Nano),
		})
	}
	w.Flush()
	if err := w.Error(); err != nil {
		t.recordError(fmt.Errorf("write %s: %w", IndexFile, err))
		return
	}
	putCtx, cancel := context.WithTimeout(ctx, putTimeout)
	defer cancel()
	if err := t.env.Put(putCtx, IndexFile, &buf, "text/csv"); err != nil {
		t.recordError(fmt.Errorf("export %s: %w", IndexFile, err))
		return
	}
	t.mu.Lock()
	if !t.indexExported {
		t.indexExported = true
		t.files = append(t.files, IndexFile)
	}
	t.mu.Unlock()
}

func (t *Tool) summary() profiler.Summary {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	s := profiler.Summary{
		Tool:       Name,
		Errors:     t.errors,
		Files:      append([]string(nil), t.files...),
		StartedAt:  t.started,
		FinishedAt: &now,
	}
	bySignal := map[string]any{}
	dataFiles := 0
	for _, sig := range AllSignals {
		if !t.signals[sig] {
			continue
		}
		c := t.received[sig]
		s.Samples += c.payloads
		bySignal[string(sig)] = map[string]any{"payloads": c.payloads, "records": c.records}
	}
	for _, f := range t.files {
		if f != IndexFile {
			dataFiles++
		}
	}
	s.Details = map[string]any{
		"grpcListen":     t.GRPCAddr(),
		"httpListen":     t.HTTPAddr(),
		"signals":        t.signalNames(),
		"flushInterval":  t.flushInterval.String(),
		"maxBufferBytes": t.maxBuffer,
		"received":       bySignal,
		"exportedBytes":  t.exportedBytes,
	}
	if t.dropped.payloads > 0 || t.droppedFiles > 0 {
		s.Details["dropped"] = map[string]any{"payloads": t.dropped.payloads, "records": t.dropped.records, "files": t.droppedFiles}
	}
	switch {
	case dataFiles == 0 && t.errors > 0:
		s.Status = profiler.StatusFailed
		s.Error = t.lastErr
	case t.errors > 0:
		s.Status = profiler.StatusPartial
		s.Error = t.lastErr
	default:
		s.Status = profiler.StatusOK
	}
	return s
}

func (t *Tool) recordError(err error) {
	t.mu.Lock()
	t.errors++
	t.lastErr = err.Error()
	t.mu.Unlock()
	t.logger().Warn("otel profiler error", "error", err)
}

func (t *Tool) signalNames() []string {
	out := make([]string, 0, len(t.signals))
	for _, s := range AllSignals {
		if t.signals[s] {
			out = append(out, string(s))
		}
	}
	return out
}

func (t *Tool) now() time.Time {
	if t.env.Now != nil {
		return t.env.Now()
	}
	return time.Now()
}

func (t *Tool) logger() *slog.Logger {
	if t.env.Logger != nil {
		return t.env.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// readDelimited reads one length-delimited message from the stream the tool
// writes: a uvarint length followed by that many bytes. It returns io.EOF at
// a clean end of stream.
func readDelimited(r *bufio.Reader, limit int) ([]byte, error) {
	n, err := readUvarint(r)
	if err != nil {
		return nil, err
	}
	if limit < 0 || n > uint64(limit) { //nolint:gosec // limit is checked non-negative first
		return nil, fmt.Errorf("message of %d bytes exceeds limit %d", n, limit)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("reading %d-byte message: %w", n, err)
	}
	return buf, nil
}

func readUvarint(r io.ByteReader) (uint64, error) {
	var x uint64
	var s uint
	for i := 0; i < 10; i++ {
		b, err := r.ReadByte()
		if err != nil {
			if i > 0 && errors.Is(err, io.EOF) {
				return 0, io.ErrUnexpectedEOF
			}
			return 0, err
		}
		if b < 0x80 {
			return x | uint64(b)<<s, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, errors.New("varint overflow")
}
