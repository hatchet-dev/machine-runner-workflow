// Package pprof is the profiler that scrapes Go's net/http/pprof endpoints
// of the system under test every interval: goroutine, heap and allocs
// snapshots plus a CPU profile, written as <unix epoch>-<profile>.pb.gz, and
// a goroutines.csv with the live goroutine count per sample. The files are
// what `go tool pprof` reads; `-base` between the first and the last of a
// run shows what grew.
//
//	{"tool": "pprof", "config": {"url": "http://localhost:6060", "interval": "60s", "cpuSeconds": 30}}
//
// The target is usually not up when the run starts (the stack comes up in a
// step), so an unreachable endpoint is a counted, logged sample error, not a
// failure of the tool; it is retried every interval.
package pprof

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// Name is the registered tool name.
const Name = "pprof"

// Config is the tool's settings.
type Config struct {
	// URL of the pprof server, e.g. http://localhost:6060 (the /debug/pprof
	// path is appended). Required.
	URL string `json:"url"`
	// Interval between scrapes. Default 60s, minimum 5s.
	Interval profiler.Duration `json:"interval,omitempty"`
	// Profiles to fetch each interval. Default: goroutine, heap, allocs, cpu.
	// Any name under /debug/pprof works (mutex, block, threadcreate).
	Profiles []string `json:"profiles,omitempty"`
	// CPUSeconds is the CPU profile's duration. Default 30; it must be below
	// the interval.
	CPUSeconds int `json:"cpuSeconds,omitempty"`
	// FinalGoroutineDump also fetches the full goroutine stacks
	// (goroutine?debug=2) once at Stop, as goroutines-final.txt. Default
	// true: it is what shows a stalled component.
	FinalGoroutineDump *bool `json:"finalGoroutineDump,omitempty"`
	// Timeout for one request other than the CPU profile. Default 30s.
	Timeout profiler.Duration `json:"timeout,omitempty"`
}

// DefaultProfiles are fetched when the config lists none.
var DefaultProfiles = []string{"goroutine", "heap", "allocs", "cpu"}

func init() {
	profiler.Register(Name, New)
}

// New builds the tool from a spec config map.
func New(raw map[string]any) (profiler.Profiler, error) {
	var cfg Config
	if err := profiler.DecodeConfig(raw, &cfg); err != nil {
		return nil, err
	}
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	return newTool(cfg, http.DefaultClient), nil
}

func (c *Config) setDefaults() error {
	if strings.TrimSpace(c.URL) == "" {
		return fmt.Errorf("url is required (e.g. http://localhost:6060)")
	}
	u, err := url.Parse(c.URL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("url %q must be an http(s) URL", c.URL)
	}
	if c.Interval == 0 {
		c.Interval = profiler.Duration(60 * time.Second)
	}
	if c.Interval.Duration() < 5*time.Second {
		return fmt.Errorf("interval %s is below the 5s minimum", c.Interval.Duration())
	}
	if len(c.Profiles) == 0 {
		c.Profiles = append([]string(nil), DefaultProfiles...)
	}
	for _, p := range c.Profiles {
		if strings.ContainsAny(p, "/?&= ") || p == "" {
			return fmt.Errorf("profile name %q is invalid", p)
		}
	}
	if c.CPUSeconds == 0 {
		c.CPUSeconds = 30
	}
	if c.CPUSeconds < 1 {
		return fmt.Errorf("cpuSeconds must be positive")
	}
	if time.Duration(c.CPUSeconds)*time.Second >= c.Interval.Duration() {
		return fmt.Errorf("cpuSeconds %d must be shorter than the interval %s", c.CPUSeconds, c.Interval.Duration())
	}
	if c.Timeout == 0 {
		c.Timeout = profiler.Duration(30 * time.Second)
	}
	if c.FinalGoroutineDump == nil {
		t := true
		c.FinalGoroutineDump = &t
	}
	return nil
}

type tool struct {
	profiler.Collector
	cfg    Config
	client *http.Client

	mu         sync.Mutex
	goroutines bytes.Buffer // goroutines.csv so far
}

func newTool(cfg Config, client *http.Client) *tool {
	t := &tool{cfg: cfg, client: client}
	t.goroutines.WriteString("ts,step,goroutines\n")
	t.Collector = profiler.Collector{
		ToolName:      Name,
		Interval:      cfg.Interval.Duration(),
		Sample:        t.sample,
		Final:         t.final,
		SampleAtStart: true,
		Details: map[string]any{
			"url":        cfg.URL,
			"interval":   cfg.Interval.Duration().String(),
			"profiles":   cfg.Profiles,
			"cpuSeconds": cfg.CPUSeconds,
		},
	}
	return t
}

// sample fetches every configured profile once. The goroutine count comes
// from the goroutine profile's text form, so it costs one extra small
// request.
func (t *tool) sample(ctx context.Context, env profiler.Env) ([]string, error) {
	now := env.Now()
	epoch := strconv.FormatInt(now.Unix(), 10)
	var files []string
	var errs []string

	count, err := t.goroutineCount(ctx)
	if err != nil {
		// the target is down: one error for the whole sample, no point in
		// trying the other profiles
		return nil, fmt.Errorf("%s unreachable: %w", t.cfg.URL, err)
	}
	t.mu.Lock()
	fmt.Fprintf(&t.goroutines, "%s,%s,%d\n", now.UTC().Format(time.RFC3339), env.Step(), count)
	snapshot := append([]byte(nil), t.goroutines.Bytes()...)
	t.mu.Unlock()
	if err := env.Put(ctx, "goroutines.csv", bytes.NewReader(snapshot), "text/csv"); err != nil {
		errs = append(errs, "goroutines.csv: "+err.Error())
	}

	for _, p := range t.cfg.Profiles {
		name := epoch + "-" + p + ".pb.gz"
		body, err := t.fetch(ctx, p)
		if err != nil {
			errs = append(errs, p+": "+err.Error())
			continue
		}
		if err := env.Put(ctx, name, bytes.NewReader(body), "application/octet-stream"); err != nil {
			errs = append(errs, name+": "+err.Error())
			continue
		}
		files = append(files, name)
	}
	if len(errs) > 0 {
		return files, fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return files, nil
}

// final writes the full goroutine stacks once, if enabled.
func (t *tool) final(ctx context.Context, env profiler.Env) ([]string, error) {
	if t.cfg.FinalGoroutineDump == nil || !*t.cfg.FinalGoroutineDump {
		return nil, nil
	}
	body, err := t.get(ctx, "goroutine?debug=2", t.cfg.Timeout.Duration())
	if err != nil {
		return nil, fmt.Errorf("final goroutine dump: %w", err)
	}
	const name = "goroutines-final.txt"
	if err := env.Put(ctx, name, bytes.NewReader(body), "text/plain; charset=utf-8"); err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return []string{name}, nil
}

// fetch gets one binary profile; the CPU profile takes cpuSeconds.
func (t *tool) fetch(ctx context.Context, profile string) ([]byte, error) {
	path, timeout := profile, t.cfg.Timeout.Duration()
	if profile == "cpu" || profile == "profile" {
		path = "profile?seconds=" + strconv.Itoa(t.cfg.CPUSeconds)
		timeout = time.Duration(t.cfg.CPUSeconds)*time.Second + t.cfg.Timeout.Duration()
	}
	return t.get(ctx, path, timeout)
}

// goroutineCount reads the first line of the text goroutine profile:
// "goroutine profile: total N".
func (t *tool) goroutineCount(ctx context.Context) (int, error) {
	body, err := t.get(ctx, "goroutine?debug=1", t.cfg.Timeout.Duration())
	if err != nil {
		return 0, err
	}
	first, _ := bufio.NewReader(bytes.NewReader(body)).ReadString('\n')
	fields := strings.Fields(first)
	if len(fields) == 0 {
		return 0, fmt.Errorf("unexpected goroutine profile header %q", first)
	}
	n, err := strconv.Atoi(fields[len(fields)-1])
	if err != nil {
		return 0, fmt.Errorf("unexpected goroutine profile header %q", strings.TrimSpace(first))
	}
	return n, nil
}

func (t *tool) get(ctx context.Context, path string, timeout time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	u := strings.TrimRight(t.cfg.URL, "/") + "/debug/pprof/" + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("GET %s: %s: %s", u, resp.Status, strings.TrimSpace(string(msg)))
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("GET %s: %w", u, err)
	}
	return body, nil
}
