package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// Export kinds. The export is also how the instance reports back, so every
// run has one; EC2 runs must use S3.
const (
	ExportS3 = "s3"
	ExportFS = "fs"
)

// RunConfig is the JSON document a benchmark run is triggered with. It is the
// input of the Hatchet workflow and must be self-contained: the runner spec
// is embedded rather than referenced.
type RunConfig struct {
	// Name identifies the benchmark, e.g. "hatchet-parent-child-100rps". It
	// becomes part of the export key and the instance tags.
	Name string `json:"name"`
	// Runner is the machine the benchmark runs on. Callers usually fill it
	// from a runner YAML (see ApplyRunner).
	Runner RunnerSpec `json:"runner"`
	// Inputs are objects in the export bucket the agent downloads into the
	// working directory before bootstrap: a source tarball, a dataset. Keys
	// are absolute within the bucket (not under the run prefix), so the
	// instance role needs s3:GetObject on them.
	Inputs []Input `json:"inputs,omitempty"`
	// Steps run on the instance after the runner's bootstrap, in order. This
	// is the benchmark itself: clone, start infrastructure, run, write
	// results somewhere under the working directory.
	Steps []Step `json:"steps"`
	// Artifacts are paths or globs, relative to the instance working
	// directory, downloaded after the steps and exported next to the
	// manifest. Typically the benchmark's result files.
	Artifacts []string `json:"artifacts,omitempty"`
	// Env is exported to every step; a step's own env overrides it. Handy
	// for knobs like RATE that a caller wants to vary per run.
	Env map[string]string `json:"env,omitempty"`
	// Metrics configures the resource-utilization sampler the agent runs
	// alongside the steps. Enabled by default. It is the same tool as the
	// "procstats" profiler; a profilers entry for procstats takes precedence.
	Metrics MetricsConfig `json:"metrics,omitempty"`
	// Profilers are the profiling tools the agent runs alongside the steps
	// (pprof scraping, pg_stat_statements snapshots, an OTLP receiver for
	// traces, process statistics). Each writes under profiles/<tool>/ in the
	// export location and reports into the manifest. A tool never fails the
	// run.
	Profilers []ProfilerSpec `json:"profilers,omitempty"`
	// Export says where results go. The instance writes there directly and
	// the worker watches it, so it is also the control channel.
	Export ExportConfig `json:"export"`
	// Timeout bounds the whole run on the instance (ready + bootstrap +
	// steps). Defaults to the runner's retention, capped at
	// MaxInstanceLifetime.
	Timeout Duration `json:"timeout,omitempty"`
	// Metadata is copied verbatim into the exported manifest, for whatever
	// the caller wants to correlate later (git sha, orchestrator version).
	Metadata map[string]string `json:"metadata,omitempty"`
}

// MetricsConfig configures per-process and system utilization sampling on
// the instance. Samples are exported as CSV timeseries under metrics/.
type MetricsConfig struct {
	// Disabled turns sampling off.
	Disabled bool `json:"disabled,omitempty"`
	// Interval between samples. Defaults to 5s; minimum 1s.
	Interval Duration `json:"interval,omitempty"`
	// FlushInterval is how often the CSVs so far are exported. Defaults to
	// 60s.
	FlushInterval Duration `json:"flushInterval,omitempty"`
	// MinCPUPercent and MinRSSBytes filter the per-process CSV: a process
	// appears in a sample when it is above either. Groups and system totals
	// always include everything. Defaults: 0.5% and 16 MiB.
	MinCPUPercent float64 `json:"minCpuPercent,omitempty"`
	MinRSSBytes   int64   `json:"minRssBytes,omitempty"`
}

// ProfilerSpec selects one profiling tool and configures it:
//
//	{"tool": "pprof", "config": {"url": "http://localhost:6060", "interval": "60s"}}
//	{"tool": "pgstat", "steps": ["bench"], "config": {"url": "postgres://..."}}
//
// Tool names and their config keys are documented in the profiler packages
// (pkg/profiler/<tool>); `machine-runner validate` checks them.
type ProfilerSpec struct {
	// Tool is the registered tool name: pprof, procstats, pgstat, otel.
	Tool string `json:"tool"`
	// Steps limits the tool to the named run steps: it starts when one of
	// them starts and stops when it ends. Empty runs it for the whole run
	// phase (after bootstrap, before artifact collection).
	Steps []string `json:"steps,omitempty"`
	// Config is the tool's own settings.
	Config map[string]any `json:"config,omitempty"`
}

// Input is one object to download onto the instance before bootstrap.
type Input struct {
	// Key is the object's key in the export bucket.
	Key string `json:"key"`
	// Dest is the file to write, relative to the working directory.
	Dest string `json:"dest"`
}

// ExportConfig selects and configures the results exporter.
type ExportConfig struct {
	// Kind is "s3" or "fs".
	Kind string    `json:"kind,omitempty"`
	S3   *S3Export `json:"s3,omitempty"`
	FS   *FSExport `json:"fs,omitempty"`
}

// S3Export exports to an S3 bucket. Objects are written under
// <prefix>/<run name>/<run id>/.
type S3Export struct {
	Bucket string `json:"bucket"`
	Prefix string `json:"prefix,omitempty"`
	// Region of the bucket; defaults to the worker's default region.
	Region string `json:"region,omitempty"`
}

// FSExport exports to a directory on the worker, using the same key layout
// as S3. Meant for local runs.
type FSExport struct {
	Dir string `json:"dir"`
}

// Validate checks the config, including the embedded runner, and fills in
// defaults in place.
func (c *RunConfig) Validate() error {
	var errs []error

	if c.Name == "" {
		errs = append(errs, errors.New("run name is required"))
	} else if strings.ContainsAny(c.Name, "/\\ ") {
		errs = append(errs, fmt.Errorf("run name %q must not contain spaces or path separators", c.Name))
	}

	if err := c.Runner.Validate(); err != nil {
		errs = append(errs, err)
	}

	if len(c.Steps) == 0 {
		errs = append(errs, errors.New("at least one step is required"))
	}
	errs = append(errs, validateSteps("run", c.Steps)...)

	for i, a := range c.Artifacts {
		if strings.TrimSpace(a) == "" {
			errs = append(errs, fmt.Errorf("artifacts[%d] is empty", i))
		}
	}
	for i, in := range c.Inputs {
		if strings.Trim(in.Key, "/") == "" {
			errs = append(errs, fmt.Errorf("inputs[%d].key is required", i))
		}
		if in.Dest == "" || strings.HasPrefix(in.Dest, "/") || strings.Contains(in.Dest, "..") {
			errs = append(errs, fmt.Errorf("inputs[%d].dest must be a relative path without '..', got %q", i, in.Dest))
		}
	}

	if c.Timeout == 0 {
		c.Timeout = c.Runner.Retention
	}
	if c.Timeout.Duration() <= 0 {
		errs = append(errs, errors.New("timeout must be positive"))
	}
	if c.Timeout.Duration() > MaxInstanceLifetime {
		errs = append(errs, fmt.Errorf("timeout %s exceeds the maximum instance lifetime of %s", c.Timeout, MaxInstanceLifetime))
	}
	if c.Runner.Retention != 0 && c.Timeout.Duration() > c.Runner.Retention.Duration() {
		errs = append(errs, fmt.Errorf("timeout %s exceeds the runner's retention %s; the instance would be reclaimed mid-run", c.Timeout, c.Runner.Retention))
	}

	errs = append(errs, c.Export.validate()...)

	if c.Metrics.Interval == 0 {
		c.Metrics.Interval = Duration(5 * time.Second)
	}
	if c.Metrics.Interval.Duration() < time.Second {
		errs = append(errs, fmt.Errorf("metrics.interval %s is below the 1s minimum", c.Metrics.Interval))
	}
	if c.Metrics.FlushInterval == 0 {
		c.Metrics.FlushInterval = Duration(60 * time.Second)
	}
	if c.Metrics.MinCPUPercent == 0 {
		c.Metrics.MinCPUPercent = 0.5
	}
	if c.Metrics.MinRSSBytes == 0 {
		c.Metrics.MinRSSBytes = 16 << 20
	}

	errs = append(errs, c.validateProfilers()...)

	if c.Runner.Provider == ProviderEC2 {
		if c.Export.Kind != ExportS3 {
			errs = append(errs, fmt.Errorf("ec2 runners require the s3 exporter (the instance has no other way to report), got %q", c.Export.Kind))
		} else if c.Export.S3 != nil && c.Export.S3.Region == "" && c.Runner.EC2 != nil {
			// the agent on the instance has no region in its environment
			c.Export.S3.Region = c.Runner.EC2.Region
		}
	}

	return errors.Join(errs...)
}

// validateProfilers checks the shape of the profiler specs: a tool name and
// step names that exist. The same tool may appear more than once (pgstat for
// two databases); the agent gives each start its own export prefix. The
// tool's own config is checked by the profiler registry (ValidateProfilers),
// which needs the tool packages linked in.
func (c *RunConfig) validateProfilers() []error {
	var errs []error
	stepNames := map[string]bool{}
	for _, st := range c.Steps {
		stepNames[st.Name] = true
	}
	for i, p := range c.Profilers {
		if strings.TrimSpace(p.Tool) == "" {
			errs = append(errs, fmt.Errorf("profilers[%d].tool is required", i))
			continue
		}
		for _, name := range p.Steps {
			if !stepNames[name] {
				errs = append(errs, fmt.Errorf("profilers[%d] (%s): no run step named %q", i, p.Tool, name))
			}
		}
	}
	return errs
}

// ProfilerValidator checks a tool's config; the agent package wires the
// profiler registry in so config stays free of tool dependencies.
type ProfilerValidator func(tool string, cfg map[string]any) error

// ValidateProfilers runs v over every profiler spec.
func (c *RunConfig) ValidateProfilers(v ProfilerValidator) error {
	var errs []error
	for i, p := range c.Profilers {
		if err := v(p.Tool, p.Config); err != nil {
			errs = append(errs, fmt.Errorf("profilers[%d] (%s): %w", i, p.Tool, err))
		}
	}
	return errors.Join(errs...)
}

func (e *ExportConfig) validate() []error {
	var errs []error
	switch e.Kind {
	case "":
		errs = append(errs, errors.New("export.kind is required (s3 or fs)"))
	case ExportS3:
		if e.S3 == nil || e.S3.Bucket == "" {
			errs = append(errs, errors.New("export.s3.bucket is required for the s3 exporter"))
		} else {
			e.S3.Prefix = strings.Trim(e.S3.Prefix, "/")
		}
	case ExportFS:
		if e.FS == nil || e.FS.Dir == "" {
			errs = append(errs, errors.New("export.fs.dir is required for the fs exporter"))
		}
	default:
		errs = append(errs, fmt.Errorf("unknown export kind %q (supported: %s, %s)", e.Kind, ExportS3, ExportFS))
	}
	return errs
}

// ApplyRunner embeds a runner spec into the config. The config's own runner
// block, if any, is replaced.
func (c *RunConfig) ApplyRunner(spec RunnerSpec) {
	c.Runner = spec
}

// RedactedValue replaces environment values in Redacted copies.
const RedactedValue = "<redacted>"

// Redacted returns a copy of the config with every environment value (the
// run's, each step's and each bootstrap step's) replaced by RedactedValue.
// It is what goes into manifests, workflow outputs and logs; only the plan
// the instance reads carries the real values.
func (c RunConfig) Redacted() RunConfig {
	out := c
	out.Env = redactEnv(c.Env)
	out.Steps = redactSteps(c.Steps)
	out.Runner.Bootstrap = redactSteps(c.Runner.Bootstrap)
	return out
}

func redactEnv(env map[string]string) map[string]string {
	if env == nil {
		return nil
	}
	out := make(map[string]string, len(env))
	for k := range env {
		out[k] = RedactedValue
	}
	return out
}

func redactSteps(steps []Step) []Step {
	if steps == nil {
		return nil
	}
	out := make([]Step, len(steps))
	for i, st := range steps {
		st.Env = redactEnv(st.Env)
		out[i] = st
	}
	return out
}

// EffectiveTimeout is the run's timeout after defaults.
func (c *RunConfig) EffectiveTimeout() time.Duration {
	if c.Timeout == 0 {
		return DefaultRetention
	}
	return c.Timeout.Duration()
}

// Plan is what the instance executes: the run config plus the identity and
// deadline the worker assigned. The worker exports it as plan.json and the
// agent on the instance reads it back.
type Plan struct {
	RunID     string    `json:"runId"`
	StartedAt time.Time `json:"startedAt"`
	// Deadline is when the run's timeout expires; the agent stops steps
	// at it and the worker gives up watching.
	Deadline time.Time `json:"deadline"`
	// Prefix is the export key prefix every object of the run shares.
	Prefix string    `json:"prefix"`
	Config RunConfig `json:"config"`
}

// LoadRunConfig reads a run config JSON file without validating it, so a
// runner can still be applied before Validate.
func LoadRunConfig(path string) (*RunConfig, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseRunConfig(b)
}

// ParseRunConfig parses a run config JSON document without validating it.
func ParseRunConfig(b []byte) (*RunConfig, error) {
	var c RunConfig
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parsing run config: %w", err)
	}
	return &c, nil
}
