package otel

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// memStore is an in-memory Env.Put that records every exported object.
type memStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	types   map[string]string
	puts    []string
	fail    func(key string) error
}

func newMemStore() *memStore {
	return &memStore{objects: map[string][]byte{}, types: map[string]string{}}
}

func (m *memStore) Put(_ context.Context, key string, r io.Reader, ct string) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		if err := m.fail(key); err != nil {
			return err
		}
	}
	m.objects[key] = b
	m.types[key] = ct
	m.puts = append(m.puts, key)
	return nil
}

func (m *memStore) get(key string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objects[key]
	return b, ok
}

func (m *memStore) keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.objects))
	for k := range m.objects {
		out = append(out, k)
	}
	return out
}

func testEnv(t *testing.T, store *memStore) profiler.Env {
	t.Helper()
	return profiler.Env{
		Put:    store.Put,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:    time.Now,
		Step:   func() string { return "bench" },
	}
}

func strp(s string) *string { return &s }

func startTool(t *testing.T, c Config, store *memStore) *Tool {
	t.Helper()
	if c.GRPCListen == nil {
		c.GRPCListen = strp("127.0.0.1:0")
	}
	if c.HTTPListen == nil {
		c.HTTPListen = strp("127.0.0.1:0")
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = profiler.Duration(time.Hour) // only Stop flushes
	}
	tool, err := NewTool(c)
	require.NoError(t, err)
	require.NoError(t, tool.Start(context.Background(), testEnv(t, store)))
	return tool
}

func spans(names ...string) *coltracepb.ExportTraceServiceRequest {
	ss := &tracepb.ScopeSpans{Scope: &commonpb.InstrumentationScope{Name: "test"}}
	for i, n := range names {
		ss.Spans = append(ss.Spans, &tracepb.Span{
			TraceId:           bytes.Repeat([]byte{byte(i + 1)}, 16),
			SpanId:            bytes.Repeat([]byte{byte(i + 1)}, 8),
			Name:              n,
			Kind:              tracepb.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: 1_700_000_000_000_000_000,
			EndTimeUnixNano:   1_700_000_000_500_000_000,
			Attributes: []*commonpb.KeyValue{{
				Key:   "http.route",
				Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "/" + n}},
			}},
		})
	}
	return &coltracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{
			Key:   "service.name",
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "sut"}},
		}}},
		ScopeSpans: []*tracepb.ScopeSpans{ss},
	}}}
}

func gaugePoints(n int) *colmetricspb.ExportMetricsServiceRequest {
	g := &metricspb.Gauge{}
	for i := 0; i < n; i++ {
		g.DataPoints = append(g.DataPoints, &metricspb.NumberDataPoint{
			TimeUnixNano: uint64(1_700_000_000_000_000_000 + i),
			Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: float64(i)},
		})
	}
	return &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{
			Metrics: []*metricspb.Metric{{Name: "queue.depth", Data: &metricspb.Metric_Gauge{Gauge: g}}},
		}},
	}}}
}

func postOTLP(t *testing.T, url string, body []byte, contentType string, gzipBody bool) *http.Response {
	t.Helper()
	if gzipBody {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, err := zw.Write(body)
		require.NoError(t, err)
		require.NoError(t, zw.Close())
		body = buf.Bytes()
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", contentType)
	if gzipBody {
		req.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// decodeStream reads back a stored file into its messages.
func decodeStream(t *testing.T, data []byte, sig Signal) []proto.Message {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(data))
	require.NoError(t, err)
	br := bufio.NewReader(zr)
	var out []proto.Message
	for {
		raw, err := readDelimited(br, maxRequestBytes)
		if errors.Is(err, io.EOF) {
			return out
		}
		require.NoError(t, err)
		msg := NewRequest(sig)
		require.NoError(t, proto.Unmarshal(raw, msg))
		out = append(out, msg)
	}
}

func TestReceiveAndExport(t *testing.T) {
	store := newMemStore()
	tool := startTool(t, Config{}, store)
	ctx := context.Background()

	// 1. gRPC traces
	conn, err := grpc.NewClient(tool.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	grpcReq := spans("grpc-a", "grpc-b")
	_, err = coltracepb.NewTraceServiceClient(conn).Export(ctx, grpcReq)
	require.NoError(t, err)

	// 2. HTTP protobuf traces
	httpBase := "http://" + tool.HTTPAddr()
	pbReq := spans("http-pb")
	pbBody, err := proto.Marshal(pbReq)
	require.NoError(t, err)
	resp := postOTLP(t, httpBase+"/v1/traces", pbBody, "application/x-protobuf", false)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "application/x-protobuf", resp.Header.Get("Content-Type"))
	respBody, _ := io.ReadAll(resp.Body)
	require.NoError(t, proto.Unmarshal(respBody, &coltracepb.ExportTraceServiceResponse{}))

	// 3. HTTP JSON traces, gzip-encoded
	jsonReq := spans("http-json-a", "http-json-b", "http-json-c")
	jsonBody, err := protojson.Marshal(jsonReq)
	require.NoError(t, err)
	resp = postOTLP(t, httpBase+"/v1/traces", jsonBody, "application/json; charset=utf-8", true)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	respBody, _ = io.ReadAll(resp.Body)
	assert.JSONEq(t, "{}", string(respBody))

	// 4. HTTP protobuf metrics
	metricsReq := gaugePoints(5)
	metricsBody, err := proto.Marshal(metricsReq)
	require.NoError(t, err)
	resp = postOTLP(t, httpBase+"/v1/metrics", metricsBody, "application/x-protobuf", true)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// a bad request is rejected without affecting the counts
	resp = postOTLP(t, httpBase+"/v1/traces", []byte("not json"), "application/json", false)
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
	resp = postOTLP(t, httpBase+"/v1/traces", pbBody, "text/plain", false)
	assert.Equal(t, http.StatusUnsupportedMediaType, resp.StatusCode)

	stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s := tool.Stop(stopCtx)

	assert.Equal(t, Name, s.Tool)
	assert.Equal(t, profiler.StatusOK, s.Status, s.Error)
	assert.Equal(t, 4, s.Samples)
	assert.Equal(t, 0, s.Errors)
	require.NotNil(t, s.FinishedAt)
	require.Len(t, s.Files, 3, "one traces file, one metrics file, the index: %v", s.Files)
	assert.True(t, strings.HasPrefix(s.Files[0], "traces/"), s.Files[0])
	assert.True(t, strings.HasSuffix(s.Files[0], ".otlp.gz"), s.Files[0])
	assert.True(t, strings.HasPrefix(s.Files[1], "metrics/"), s.Files[1])
	assert.Equal(t, IndexFile, s.Files[2])
	assert.Equal(t, tool.GRPCAddr(), s.Details["grpcListen"])
	assert.Equal(t, tool.HTTPAddr(), s.Details["httpListen"])
	received := s.Details["received"].(map[string]any)
	assert.Equal(t, map[string]any{"payloads": 3, "records": 6}, received["traces"])
	assert.Equal(t, map[string]any{"payloads": 1, "records": 5}, received["metrics"])
	assert.Equal(t, map[string]any{"payloads": 0, "records": 0}, received["logs"])
	assert.Nil(t, s.Details["dropped"])

	// index.csv lists both files with their record counts
	idx, ok := store.get(IndexFile)
	require.True(t, ok)
	rows, err := csv.NewReader(bytes.NewReader(idx)).ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 3)
	assert.Equal(t, IndexHeader, rows[0])
	assert.Equal(t, []string{s.Files[0], "traces", "3", "6"}, rows[1][:4])
	assert.Equal(t, []string{s.Files[1], "metrics", "1", "5"}, rows[2][:4])
	for _, r := range rows[1:] {
		_, err := time.Parse(time.RFC3339Nano, r[5])
		assert.NoError(t, err, r[5])
		_, err = time.Parse(time.RFC3339Nano, r[6])
		assert.NoError(t, err, r[6])
	}
	assert.Equal(t, "text/csv", store.types[IndexFile])
	assert.Equal(t, ContentType, store.types[s.Files[0]])

	// the stored stream decodes to the same spans, in receive order
	data, ok := store.get(s.Files[0])
	require.True(t, ok)
	msgs := decodeStream(t, data, SignalTraces)
	require.Len(t, msgs, 3)
	assert.True(t, proto.Equal(grpcReq, msgs[0]), "gRPC payload")
	assert.True(t, proto.Equal(pbReq, msgs[1]), "HTTP protobuf payload")
	assert.True(t, proto.Equal(jsonReq, msgs[2]), "HTTP JSON payload converted to protobuf")

	data, ok = store.get(s.Files[1])
	require.True(t, ok)
	msgs = decodeStream(t, data, SignalMetrics)
	require.Len(t, msgs, 1)
	assert.True(t, proto.Equal(metricsReq, msgs[0]))

	// Stop is idempotent
	assert.Equal(t, s.Files, tool.Stop(ctx).Files)
}

func TestEarlyFlushOnBufferSize(t *testing.T) {
	store := newMemStore()
	// every payload exceeds the buffer, so each one triggers a flush
	tool := startTool(t, Config{MaxBufferBytes: 1}, store)
	httpBase := "http://" + tool.HTTPAddr()
	body, err := proto.Marshal(spans("a"))
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		resp := postOTLP(t, httpBase+"/v1/traces", body, "application/x-protobuf", false)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		// wait for the background flush so the files do not coalesce
		require.Eventually(t, func() bool { return len(store.keys()) >= (i+1)+1 }, 5*time.Second, 5*time.Millisecond)
	}
	s := tool.Stop(context.Background())
	assert.Equal(t, profiler.StatusOK, s.Status, s.Error)
	assert.Equal(t, 3, s.Samples)
	assert.Len(t, s.Files, 4)
	idx, _ := store.get(IndexFile)
	rows, err := csv.NewReader(bytes.NewReader(idx)).ReadAll()
	require.NoError(t, err)
	assert.Len(t, rows, 4)
}

func TestFailedExport(t *testing.T) {
	store := newMemStore()
	store.fail = func(string) error { return errors.New("bucket is gone") }
	tool := startTool(t, Config{}, store)
	body, err := proto.Marshal(spans("a"))
	require.NoError(t, err)
	resp := postOTLP(t, "http://"+tool.HTTPAddr()+"/v1/traces", body, "application/x-protobuf", false)
	require.Equal(t, http.StatusOK, resp.StatusCode, "a failing exporter must not be the SUT's problem")

	s := tool.Stop(context.Background())
	assert.Equal(t, profiler.StatusFailed, s.Status)
	assert.Contains(t, s.Error, "bucket is gone")
	assert.Equal(t, 1, s.Samples)
	assert.GreaterOrEqual(t, s.Errors, 1)
	assert.Empty(t, s.Files)
	assert.Empty(t, store.keys())
}

func TestRetryThenDrop(t *testing.T) {
	store := newMemStore()
	var attempts atomic.Int64
	store.fail = func(key string) error {
		if strings.HasPrefix(key, "traces/") {
			attempts.Add(1)
			return errors.New("transient")
		}
		return nil
	}
	// a fast ticker drives the retries
	tool := startTool(t, Config{FlushInterval: profiler.Duration(10 * time.Millisecond)}, store)
	body, err := proto.Marshal(spans("a"))
	require.NoError(t, err)
	resp := postOTLP(t, "http://"+tool.HTTPAddr()+"/v1/traces", body, "application/x-protobuf", false)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	// the batch is retried at every flush until it is dropped
	require.Eventually(t, func() bool { return attempts.Load() >= maxExportAttempts }, 5*time.Second, 2*time.Millisecond)

	// metrics export works, so the tool ends up partial, not failed
	metricsBody, err := proto.Marshal(gaugePoints(1))
	require.NoError(t, err)
	resp = postOTLP(t, "http://"+tool.HTTPAddr()+"/v1/metrics", metricsBody, "application/x-protobuf", false)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Eventually(t, func() bool {
		for _, k := range store.keys() {
			if strings.HasPrefix(k, "metrics/") {
				return true
			}
		}
		return false
	}, 5*time.Second, 2*time.Millisecond)

	s := tool.Stop(context.Background())
	assert.Equal(t, profiler.StatusPartial, s.Status)
	assert.Contains(t, s.Error, "transient")
	assert.EqualValues(t, maxExportAttempts, attempts.Load(), "no attempts after the drop")
	assert.Equal(t, maxExportAttempts, s.Errors)
	dropped := s.Details["dropped"].(map[string]any)
	assert.Equal(t, 1, dropped["files"])
	assert.Equal(t, 1, dropped["payloads"])
	assert.Equal(t, 1, dropped["records"])
	assert.Equal(t, 2, s.Samples)
	for _, f := range s.Files {
		assert.False(t, strings.HasPrefix(f, "traces/"), f)
	}
}

func TestDisabledSignalAndListener(t *testing.T) {
	store := newMemStore()
	tool := startTool(t, Config{GRPCListen: strp(""), Signals: []string{"traces"}}, store)
	assert.Equal(t, "", tool.GRPCAddr())
	body, err := proto.Marshal(gaugePoints(1))
	require.NoError(t, err)
	resp := postOTLP(t, "http://"+tool.HTTPAddr()+"/v1/metrics", body, "application/x-protobuf", false)
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	s := tool.Stop(context.Background())
	assert.Equal(t, profiler.StatusOK, s.Status)
	assert.Equal(t, 0, s.Samples)
	assert.Equal(t, []string{"traces"}, s.Details["signals"])
	assert.Equal(t, "", s.Details["grpcListen"])
}

func TestConfig(t *testing.T) {
	p, err := profiler.New("otel", map[string]any{
		"grpcListen":     "127.0.0.1:0",
		"httpListen":     "",
		"signals":        []any{"traces", "logs"},
		"flushInterval":  "5s",
		"maxBufferBytes": 1024,
	})
	require.NoError(t, err)
	tool := p.(*Tool)
	assert.Equal(t, "otel", tool.Name())
	assert.Equal(t, "127.0.0.1:0", tool.grpcAddr)
	assert.Equal(t, "", tool.httpAddr)
	assert.Equal(t, map[Signal]bool{SignalTraces: true, SignalLogs: true}, tool.signals)
	assert.Equal(t, 5*time.Second, tool.flushInterval)
	assert.EqualValues(t, 1024, tool.maxBuffer)

	p, err = profiler.New("otel", nil)
	require.NoError(t, err)
	tool = p.(*Tool)
	assert.Equal(t, DefaultGRPCListen, tool.grpcAddr)
	assert.Equal(t, DefaultHTTPListen, tool.httpAddr)
	assert.Len(t, tool.signals, 3)
	assert.Equal(t, DefaultFlushInterval, tool.flushInterval)
	assert.EqualValues(t, DefaultMaxBufferBytes, tool.maxBuffer)

	_, err = profiler.New("otel", map[string]any{"grpcListn": ":4317"})
	assert.ErrorContains(t, err, "unknown field")
	_, err = profiler.New("otel", map[string]any{"signals": []any{"profiles"}})
	assert.ErrorContains(t, err, `unknown signal "profiles"`)
	_, err = profiler.New("otel", map[string]any{"grpcListen": "", "httpListen": ""})
	assert.ErrorContains(t, err, "both listeners are disabled")
	_, err = profiler.New("otel", map[string]any{"flushInterval": "soon"})
	assert.Error(t, err)
}

func TestStartFailsOnPortInUse(t *testing.T) {
	store := newMemStore()
	first := startTool(t, Config{}, store)
	defer first.Stop(context.Background())
	tool, err := NewTool(Config{GRPCListen: strp(first.GRPCAddr()), HTTPListen: strp("127.0.0.1:0")})
	require.NoError(t, err)
	err = tool.Start(context.Background(), testEnv(t, store))
	require.ErrorContains(t, err, "listen grpc")
}
