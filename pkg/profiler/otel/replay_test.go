package otel

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// dirStore is an Env.Put that writes files under a directory, like the
// agent's fs exporter does for profiles/otel/.
func dirStore(dir string) func(context.Context, string, io.Reader, string) error {
	return func(_ context.Context, key string, r io.Reader, _ string) error {
		path := filepath.Join(dir, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		return os.WriteFile(path, b, 0o644)
	}
}

// dumpRun runs the tool against a directory and feeds it some data, so the
// replay tests read what the receiver really writes.
func dumpRun(t *testing.T) (dir string, traces []*coltracepb.ExportTraceServiceRequest, metrics *colmetricspb.ExportMetricsServiceRequest) {
	t.Helper()
	dir = t.TempDir()
	tool, err := NewTool(Config{GRPCListen: strp(""), HTTPListen: strp("127.0.0.1:0"), FlushInterval: profiler.Duration(time.Hour)})
	require.NoError(t, err)
	require.NoError(t, tool.Start(context.Background(), profiler.Env{Put: dirStore(dir), Now: time.Now}))
	base := "http://" + tool.HTTPAddr()
	traces = []*coltracepb.ExportTraceServiceRequest{spans("a", "b"), spans("c")}
	for _, req := range traces {
		body, err := proto.Marshal(req)
		require.NoError(t, err)
		resp := postOTLP(t, base+"/v1/traces", body, "application/x-protobuf", false)
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}
	metrics = gaugePoints(4)
	body, err := proto.Marshal(metrics)
	require.NoError(t, err)
	resp := postOTLP(t, base+"/v1/metrics", body, "application/x-protobuf", false)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	s := tool.Stop(context.Background())
	require.Equal(t, profiler.StatusOK, s.Status, s.Error)
	return dir, traces, metrics
}

// recorder is the OTLP/HTTP endpoint under test.
type recorder struct {
	mu       sync.Mutex
	received map[string][]proto.Message
	headers  []http.Header
	requests atomic.Int64
	// failFirst makes the first request fail with this status.
	failFirst  int
	failedOnce atomic.Bool
}

func (rec *recorder) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.requests.Add(1)
		if rec.failFirst != 0 && rec.failedOnce.CompareAndSwap(false, true) {
			http.Error(w, "try later", rec.failFirst)
			return
		}
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/x-protobuf", r.Header.Get("Content-Type"))
		assert.Equal(t, "gzip", r.Header.Get("Content-Encoding"))
		zr, err := gzip.NewReader(r.Body)
		if !assert.NoError(t, err) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(zr)
		if !assert.NoError(t, err) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sig := Signal(strings.TrimPrefix(r.URL.Path, "/v1/"))
		msg := NewRequest(sig)
		if msg == nil || proto.Unmarshal(body, msg) != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		rec.mu.Lock()
		rec.received[string(sig)] = append(rec.received[string(sig)], msg)
		rec.headers = append(rec.headers, r.Header.Clone())
		rec.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
}

func TestReplay(t *testing.T) {
	dir, traces, metrics := dumpRun(t)

	rec := &recorder{received: map[string][]proto.Message{}}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	stats, err := Replay(context.Background(), dir, srv.URL+"/", map[string]string{"authorization": "hdx-key"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	assert.Equal(t, ReplayStats{Files: 2, Messages: 3, Records: 7, Failures: 0}, stats)

	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.Len(t, rec.received["traces"], 2)
	require.Len(t, rec.received["metrics"], 1)
	// the receiver got the messages in file order; with concurrency they may
	// arrive in any order, so match as sets
	for _, want := range traces {
		found := false
		for _, got := range rec.received["traces"] {
			if proto.Equal(want, got) {
				found = true
			}
		}
		assert.True(t, found, "trace payload replayed")
	}
	assert.True(t, proto.Equal(metrics, rec.received["metrics"][0]))
	for _, h := range rec.headers {
		assert.Equal(t, "hdx-key", h.Get("Authorization"))
	}
}

func TestReplayRetries(t *testing.T) {
	dir, _, _ := dumpRun(t)
	rec := &recorder{received: map[string][]proto.Message{}, failFirst: http.StatusServiceUnavailable}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	stats, err := ReplayWithOptions(context.Background(), ReplayOptions{
		Dir: dir, Endpoint: srv.URL, Concurrency: 1, Backoff: time.Millisecond,
	})
	require.NoError(t, err)
	assert.Equal(t, 0, stats.Failures)
	assert.Equal(t, 3, stats.Messages)
	assert.EqualValues(t, 4, rec.requests.Load(), "one 503 plus three successes")
	rec.mu.Lock()
	assert.Len(t, rec.received["traces"], 2)
	assert.Len(t, rec.received["metrics"], 1)
	rec.mu.Unlock()
}

func TestReplayGivesUp(t *testing.T) {
	dir, _, _ := dumpRun(t)
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if strings.HasSuffix(r.URL.Path, "/metrics") {
			http.Error(w, "forbidden", http.StatusForbidden) // not retried
			return
		}
		http.Error(w, "overloaded", http.StatusTooManyRequests)
	}))
	defer srv.Close()

	stats, err := ReplayWithOptions(context.Background(), ReplayOptions{
		Dir: dir, Endpoint: srv.URL, MaxAttempts: 2, Backoff: time.Millisecond,
	})
	require.NoError(t, err)
	assert.Equal(t, 3, stats.Failures)
	assert.EqualValues(t, 2*2+1, hits.Load(), "two traces messages tried twice, metrics once")
}

func TestReplayNoFiles(t *testing.T) {
	_, err := Replay(context.Background(), t.TempDir(), "http://127.0.0.1:1", nil, nil)
	require.ErrorContains(t, err, "no *.otlp.gz files")
}

func TestReplayCmd(t *testing.T) {
	dir, _, _ := dumpRun(t)
	rec := &recorder{received: map[string][]proto.Message{}}
	srv := httptest.NewServer(rec.handler(t))
	defer srv.Close()

	cmd := ReplayCmd()
	assert.Equal(t, "otel-replay", cmd.Name())
	assert.Contains(t, cmd.Long, "in-otel.hyperdx.io")
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs([]string{"--dir", dir, "--endpoint", srv.URL, "--header", "authorization=k=v", "--header", "x-run=bench", "--concurrency", "2", "--log-level", "error"})
	require.NoError(t, cmd.Execute())
	assert.Contains(t, out.String(), `"messages": 3`)
	rec.mu.Lock()
	for _, h := range rec.headers {
		assert.Equal(t, "k=v", h.Get("Authorization"))
		assert.Equal(t, "bench", h.Get("X-Run"))
	}
	rec.mu.Unlock()

	cmd = ReplayCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--dir", dir, "--endpoint", srv.URL, "--header", "nokey"})
	require.ErrorContains(t, cmd.Execute(), "want key=value")

	cmd = ReplayCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--dir", dir})
	require.Error(t, cmd.Execute(), "endpoint is required")
}
