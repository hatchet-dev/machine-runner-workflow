package pprof

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// memPut records exported objects.
type memPut struct {
	mu   sync.Mutex
	objs map[string][]byte
}

func (m *memPut) put(_ context.Context, name string, r io.Reader, _ string) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.objs == nil {
		m.objs = map[string][]byte{}
	}
	m.objs[name] = b
	return nil
}

func (m *memPut) get(name string) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.objs[name]
}

func fakePprof(t *testing.T) (*httptest.Server, *int) {
	hits := 0
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		switch {
		case r.URL.Path == "/debug/pprof/goroutine" && r.URL.Query().Get("debug") == "1":
			fmt.Fprintln(w, "goroutine profile: total 42")
			fmt.Fprintln(w, "1 @ 0x1 0x2")
		case r.URL.Path == "/debug/pprof/goroutine" && r.URL.Query().Get("debug") == "2":
			fmt.Fprintln(w, "goroutine 1 [running]:\nmain.main()")
		case r.URL.Path == "/debug/pprof/profile":
			fmt.Fprint(w, "cpu-profile-bytes:"+r.URL.Query().Get("seconds"))
		case strings.HasPrefix(r.URL.Path, "/debug/pprof/"):
			fmt.Fprint(w, "profile-bytes:"+strings.TrimPrefix(r.URL.Path, "/debug/pprof/"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

var fakeNow = time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)

// epoch is the file-name prefix for fakeNow.
var epoch = fmt.Sprint(fakeNow.Unix())

func env(m *memPut) profiler.Env {
	return profiler.Env{
		Put:    m.put,
		Logger: slog.Default(),
		Now:    func() time.Time { return fakeNow },
		Step:   func() string { return "bench" },
	}
}

func TestNewValidatesConfig(t *testing.T) {
	_, err := New(map[string]any{})
	require.ErrorContains(t, err, "url is required")
	_, err = New(map[string]any{"url": "http://x:1", "interval": "1s"})
	require.ErrorContains(t, err, "5s minimum")
	_, err = New(map[string]any{"url": "http://x:1", "interval": "10s", "cpuSeconds": 10})
	require.ErrorContains(t, err, "shorter than the interval")
	_, err = New(map[string]any{"url": "http://x:1", "bogus": 1})
	require.ErrorContains(t, err, "unknown field")
	p, err := New(map[string]any{"url": "http://x:1"})
	require.NoError(t, err)
	assert.Equal(t, Name, p.Name())
}

func TestScrapesProfilesAndGoroutines(t *testing.T) {
	srv, _ := fakePprof(t)
	cfg := Config{URL: srv.URL, Interval: profiler.Duration(time.Hour), CPUSeconds: 2}
	require.NoError(t, cfg.setDefaults())
	tl := newTool(cfg, srv.Client())
	m := &memPut{}

	require.NoError(t, tl.Start(context.Background(), env(m)))
	// the first sample is taken at start; wait for it
	require.Eventually(t, func() bool { return m.get("goroutines.csv") != nil && m.get(epoch+"-cpu.pb.gz") != nil }, 5*time.Second, 10*time.Millisecond)
	s := tl.Stop(context.Background())

	assert.Equal(t, profiler.StatusOK, s.Status, s.Error)
	assert.Equal(t, 2, s.Samples, "one scrape plus the final dump")
	assert.Equal(t, 0, s.Errors)
	assert.ElementsMatch(t, []string{epoch + "-goroutine.pb.gz", epoch + "-heap.pb.gz", epoch + "-allocs.pb.gz", epoch + "-cpu.pb.gz", "goroutines-final.txt"}, s.Files)
	assert.Equal(t, "ts,step,goroutines\n2026-12-08T00:00:00Z,bench,42\n", string(m.get("goroutines.csv")))
	assert.Equal(t, "cpu-profile-bytes:2", string(m.get(epoch+"-cpu.pb.gz")))
	assert.Equal(t, "profile-bytes:heap", string(m.get(epoch+"-heap.pb.gz")))
	assert.Contains(t, string(m.get("goroutines-final.txt")), "main.main()")
	assert.Equal(t, srv.URL, s.Details["url"])
}

func TestUnreachableTargetIsCountedNotFatal(t *testing.T) {
	cfg := Config{URL: "http://127.0.0.1:1", Interval: profiler.Duration(time.Hour), Timeout: profiler.Duration(time.Second)}
	require.NoError(t, cfg.setDefaults())
	f := false
	cfg.FinalGoroutineDump = &f
	tl := newTool(cfg, &http.Client{Timeout: time.Second})
	m := &memPut{}
	require.NoError(t, tl.Start(context.Background(), env(m)))
	time.Sleep(50 * time.Millisecond)
	s := tl.Stop(context.Background())
	assert.Equal(t, profiler.StatusFailed, s.Status)
	assert.Equal(t, 0, s.Samples)
	assert.GreaterOrEqual(t, s.Errors, 1)
	assert.Contains(t, s.Error, "unreachable")
	assert.Empty(t, m.objs)
}
