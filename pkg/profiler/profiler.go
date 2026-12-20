// Package profiler is the agent's pluggable profiling tooling. A run config
// lists the tools to run alongside its steps:
//
//	"profilers": [
//	  {"tool": "pprof", "config": {"url": "http://localhost:6060", "interval": "60s"}},
//	  {"tool": "pgstat", "steps": ["bench"], "config": {"url": "postgres://..."}}
//	]
//
// Every tool implements Profiler and registers a Factory under its name. The
// agent starts each tool when the run phase starts (or when one of its
// `steps` starts), stops it when the run phase ends (or the step ends), and
// records a Summary per tool in the manifest. Tools write what they collect
// through Env.Put under profiles/<tool>/ in the run's export location, so the
// results travel with the step logs and artifacts. A tool must never fail
// the run: it logs and counts its errors and reports them in its Summary.
package profiler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"
)

// Profiler is one running profiling tool.
type Profiler interface {
	// Name is the registered tool name.
	Name() string
	// Start begins collecting. It returns quickly; collection runs in the
	// background until Stop. A target that is not reachable yet (the stack
	// comes up in a later step) is not a Start error: the tool retries.
	Start(ctx context.Context, env Env) error
	// Stop ends collection, exports everything still buffered and reports.
	// ctx bounds the final export.
	Stop(ctx context.Context) Summary
}

// Env is what the agent gives a tool.
type Env struct {
	// Put exports an object under the tool's prefix: Put(ctx, "123-heap.pb.gz", r, "application/octet-stream")
	// writes profiles/<tool>/123-heap.pb.gz in the run's export location.
	Put func(ctx context.Context, name string, r io.Reader, contentType string) error
	// Logger is the agent's logger with the tool's name attached.
	Logger *slog.Logger
	// Now is the clock.
	Now func() time.Time
	// Step reports the step currently running ("" between steps); tools may
	// tag their samples with it.
	Step func() string
}

// Summary is what a tool reports into the manifest.
type Summary struct {
	Tool string `json:"tool"`
	// Status is "ok", "partial" (collected but with errors) or "failed"
	// (nothing collected).
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
	// Samples is the number of collection cycles / payloads / snapshots.
	Samples int `json:"samples"`
	// Errors is how many collection or export attempts failed.
	Errors int `json:"errors,omitempty"`
	// Files are the exported keys relative to the run prefix.
	Files []string `json:"files,omitempty"`
	// Details are tool-specific facts (target URL, interval, counts).
	Details    map[string]any `json:"details,omitempty"`
	StartedAt  time.Time      `json:"startedAt"`
	FinishedAt *time.Time     `json:"finishedAt,omitempty"`
}

// Status values.
const (
	StatusOK      = "ok"
	StatusPartial = "partial"
	StatusFailed  = "failed"
)

// Factory builds a tool from the spec's config map.
type Factory func(cfg map[string]any) (Profiler, error)

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
)

// Register adds a tool. It panics on a duplicate name; tools register from
// their package's init.
func Register(name string, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	if _, dup := registry[name]; dup {
		panic(fmt.Sprintf("profiler: tool %q registered twice", name))
	}
	registry[name] = f
}

// New builds the named tool. It fails for an unknown tool or an invalid
// config, which is how the run config is validated before anything runs.
func New(name string, cfg map[string]any) (Profiler, error) {
	registryMu.RLock()
	f, ok := registry[name]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown profiler %q (known: %v)", name, Names())
	}
	return f(cfg)
}

// Names lists the registered tools, sorted.
func Names() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(registry))
	for n := range registry {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// DecodeConfig fills dst (a pointer to a struct with json tags) from the
// spec's config map, rejecting unknown keys so a typo in a run config is an
// error rather than a silently ignored setting.
func DecodeConfig(cfg map[string]any, dst any) error {
	if cfg == nil {
		cfg = map[string]any{}
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytesReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	return nil
}

// Duration is a JSON duration ("30s", "1m") for tool configs.
type Duration time.Duration

// Duration converts to time.Duration.
func (d Duration) Duration() time.Duration { return time.Duration(d) }

// UnmarshalJSON accepts "30s" strings and integer nanoseconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	switch x := v.(type) {
	case string:
		parsed, err := time.ParseDuration(x)
		if err != nil {
			return fmt.Errorf("duration %q: %w", x, err)
		}
		*d = Duration(parsed)
	case float64:
		*d = Duration(time.Duration(x))
	default:
		return fmt.Errorf("duration: expected a string like \"30s\", got %T", v)
	}
	return nil
}

// MarshalJSON writes the "30s" form.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// Collector is the shared skeleton for tools that take a sample every
// interval: it owns the ticker goroutine, the error and sample counters and
// the file list, so a tool only implements its sample and (optional) final
// functions. Tools that are not periodic (a receiver) use their own loop and
// build a Summary directly.
type Collector struct {
	ToolName string
	Interval time.Duration
	// Sample takes one sample. It returns the exported file names (relative
	// to the tool prefix) and an error; both are counted.
	Sample func(ctx context.Context, env Env) ([]string, error)
	// Final runs once at Stop, after the last sample (a final snapshot, a
	// buffer flush). Optional.
	Final func(ctx context.Context, env Env) ([]string, error)
	// Details are copied into the Summary.
	Details map[string]any
	// SampleAtStart takes the first sample right away instead of after one
	// interval.
	SampleAtStart bool

	mu      sync.Mutex
	env     Env
	cancel  context.CancelFunc
	stop    chan struct{}
	done    chan struct{}
	started time.Time
	samples int
	errors  int
	files   []string
	lastErr string
}

// Name implements Profiler.
func (c *Collector) Name() string { return c.ToolName }

// Start implements Profiler.
func (c *Collector) Start(ctx context.Context, env Env) error {
	if c.Interval <= 0 {
		return fmt.Errorf("%s: interval must be positive", c.ToolName)
	}
	if c.Sample == nil {
		return fmt.Errorf("%s: no sample function", c.ToolName)
	}
	c.env = env
	c.started = env.Now()
	// the collector outlives a cancelled step context so a timed-out
	// benchmark still gets its last samples; Stop ends it. The stop channel
	// ends the loop without cutting a sample in flight (a CPU profile takes
	// cpuSeconds); the cancel is the hard stop when Stop's context runs out.
	loopCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c.cancel = cancel
	c.stop = make(chan struct{})
	c.done = make(chan struct{})
	go c.loop(loopCtx)
	return nil
}

func (c *Collector) loop(ctx context.Context) {
	defer close(c.done)
	if c.SampleAtStart {
		c.take(ctx)
	}
	ticker := time.NewTicker(c.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stop:
			return
		case <-ticker.C:
			c.take(ctx)
		}
	}
}

func (c *Collector) take(ctx context.Context) {
	files, err := c.Sample(ctx, c.env)
	c.record(files, err)
}

func (c *Collector) record(files []string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.files = append(c.files, files...)
	if err != nil {
		c.errors++
		c.lastErr = err.Error()
		if c.env.Logger != nil {
			c.env.Logger.Warn("sample failed", "tool", c.ToolName, "error", err)
		}
		return
	}
	c.samples++
}

// Stop implements Profiler.
func (c *Collector) Stop(ctx context.Context) Summary {
	if c.cancel != nil {
		close(c.stop)
		select {
		case <-c.done:
		case <-ctx.Done():
			c.cancel()
			<-c.done
		}
		c.cancel()
	}
	if c.Final != nil {
		// a final step that had nothing to do is not a sample
		if files, err := c.Final(ctx, c.env); err != nil || len(files) > 0 {
			c.record(files, err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.started
	if c.env.Now != nil {
		now = c.env.Now()
	}
	s := Summary{
		Tool:       c.ToolName,
		Samples:    c.samples,
		Errors:     c.errors,
		Files:      append([]string(nil), c.files...),
		Details:    c.Details,
		StartedAt:  c.started,
		FinishedAt: &now,
	}
	switch {
	case c.samples == 0 && c.errors > 0:
		s.Status = StatusFailed
		s.Error = c.lastErr
	case c.errors > 0:
		s.Status = StatusPartial
		s.Error = c.lastErr
	default:
		s.Status = StatusOK
	}
	return s
}
