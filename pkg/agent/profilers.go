package agent

import (
	"context"
	"fmt"
	"io"
	"path"
	"sync"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// ProcstatsTool is the profiler name of the built-in /proc utilization
// sampler. It is configured through the run config's `metrics` field or a
// profilers entry `{"tool": "procstats", "config": {<MetricsConfig>}}`; the
// entry wins. Its files stay under metrics/ (not profiles/procstats/) because
// dashboards import them from there.
const ProcstatsTool = "procstats"

// ProfilesPrefix is where the other tools write, as profiles/<tool>/.
const ProfilesPrefix = "profiles"

// ValidateProfilers checks every profiler spec's tool and config against the
// tool registry, so a bad run config fails at trigger time rather than on the
// instance. The tool packages must be linked in (import
// pkg/profiler/all).
func ValidateProfilers(cfg *config.RunConfig) error {
	return cfg.ValidateProfilers(func(tool string, raw map[string]any) error {
		if tool == ProcstatsTool {
			var mc config.MetricsConfig
			return profiler.DecodeConfig(raw, &mc)
		}
		p, err := profiler.New(tool, raw)
		if err != nil {
			return err
		}
		_ = p
		return nil
	})
}

// metricsConfig is the sampler's effective config: a procstats profilers
// entry overrides the metrics field.
func (a *Agent) metricsConfig() (config.MetricsConfig, error) {
	cfg := a.Plan.Config.Metrics
	for _, spec := range a.Plan.Config.Profilers {
		if spec.Tool != ProcstatsTool {
			continue
		}
		var mc config.MetricsConfig
		if err := profiler.DecodeConfig(spec.Config, &mc); err != nil {
			return cfg, fmt.Errorf("procstats: %w", err)
		}
		if mc.Interval == 0 {
			mc.Interval = cfg.Interval
		}
		if mc.FlushInterval == 0 {
			mc.FlushInterval = cfg.FlushInterval
		}
		if mc.MinCPUPercent == 0 {
			mc.MinCPUPercent = cfg.MinCPUPercent
		}
		if mc.MinRSSBytes == 0 {
			mc.MinRSSBytes = cfg.MinRSSBytes
		}
		return mc, nil
	}
	return cfg, nil
}

// profilerRun is one profilers entry of the run config while the run is in
// progress. A whole-run entry starts with the run phase; a step-scoped one
// starts and stops with each of its steps, so it can report more than once.
type profilerRun struct {
	spec    config.ProfilerSpec
	tool    profiler.Profiler
	running bool
	started time.Time
	// prefix is where this start writes: profiles/<tool> for a whole-run
	// entry, profiles/<tool>/<step> for a step-scoped one, with a -N suffix
	// when the run config lists the same tool twice for the same scope.
	prefix string
}

// profilerSet drives the run config's profilers.
type profilerSet struct {
	agent *Agent
	mu    sync.Mutex
	runs  []*profilerRun
	used  map[string]int
}

func (a *Agent) newProfilerSet(m *Manifest) *profilerSet {
	set := &profilerSet{agent: a, used: map[string]int{}}
	for _, spec := range a.Plan.Config.Profilers {
		if spec.Tool == ProcstatsTool {
			continue // the sampler, handled by the agent itself
		}
		run := &profilerRun{spec: spec}
		tool, err := profiler.New(spec.Tool, spec.Config)
		if err != nil {
			// validated before the run normally reaches the instance; record
			// and move on, a tool never fails the run
			now := a.now()
			m.Profilers = append(m.Profilers, profiler.Summary{Tool: spec.Tool, Status: profiler.StatusFailed, Error: err.Error(), StartedAt: now, FinishedAt: &now})
			a.logger().Warn("profiler not started", "tool", spec.Tool, "error", err)
			continue
		}
		run.tool = tool
		set.runs = append(set.runs, run)
	}
	return set
}

// prefixFor picks the export prefix of one start of an entry.
func (s *profilerSet) prefixFor(r *profilerRun, step string) string {
	base := path.Join(ProfilesPrefix, r.spec.Tool)
	if len(r.spec.Steps) > 0 && step != "" {
		base = path.Join(base, step)
	}
	n := s.used[base]
	s.used[base] = n + 1
	if n == 0 {
		return base
	}
	return fmt.Sprintf("%s-%d", base, n+1)
}

func (s *profilerSet) env(r *profilerRun) profiler.Env {
	a := s.agent
	prefix := r.prefix
	return profiler.Env{
		Put: func(ctx context.Context, name string, rd io.Reader, contentType string) error {
			return a.Exporter.Put(ctx, a.key(prefix, name), rd, contentType)
		},
		Logger: a.logger().With("tool", r.spec.Tool, "prefix", prefix),
		Now:    a.now,
		Step: func() string {
			if a.sampler != nil {
				return a.sampler.currentStep()
			}
			return a.currentStep()
		},
	}
}

// startRun starts the whole-run entries.
func (s *profilerSet) startRun(ctx context.Context, m *Manifest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.runs {
		if len(r.spec.Steps) == 0 {
			s.start(ctx, m, r, "")
		}
	}
}

// stepStarted starts the entries scoped to this step.
func (s *profilerSet) stepStarted(ctx context.Context, m *Manifest, step string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.runs {
		if r.hasStep(step) {
			s.start(ctx, m, r, step)
		}
	}
}

// stepFinished stops the entries scoped to this step.
func (s *profilerSet) stepFinished(ctx context.Context, m *Manifest, step string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.runs {
		if r.hasStep(step) {
			s.stop(ctx, m, r)
		}
	}
}

// stopAll stops whatever is still running (whole-run entries, and a
// step-scoped one whose step was cut short).
func (s *profilerSet) stopAll(ctx context.Context, m *Manifest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.runs {
		s.stop(ctx, m, r)
	}
}

func (r *profilerRun) hasStep(step string) bool {
	for _, st := range r.spec.Steps {
		if st == step {
			return true
		}
	}
	return false
}

func (s *profilerSet) start(ctx context.Context, m *Manifest, r *profilerRun, step string) {
	if r.running {
		return
	}
	a := s.agent
	r.started = a.now()
	r.prefix = s.prefixFor(r, step)
	if err := r.tool.Start(ctx, s.env(r)); err != nil {
		now := a.now()
		m.Profilers = append(m.Profilers, profiler.Summary{Tool: r.spec.Tool, Status: profiler.StatusFailed, Error: err.Error(), StartedAt: r.started, FinishedAt: &now})
		a.logger().Warn("profiler failed to start", "tool", r.spec.Tool, "error", err)
		return
	}
	r.running = true
	a.logger().Info("profiler started", "tool", r.spec.Tool, "prefix", r.prefix)
}

func (s *profilerSet) stop(ctx context.Context, m *Manifest, r *profilerRun) {
	if !r.running {
		return
	}
	r.running = false
	a := s.agent
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	sum := r.tool.Stop(stopCtx)
	sum.Tool = r.spec.Tool
	if sum.StartedAt.IsZero() {
		sum.StartedAt = r.started
	}
	if sum.FinishedAt == nil {
		now := a.now()
		sum.FinishedAt = &now
	}
	// file names are relative to the tool's prefix; the manifest lists
	// run-relative keys
	for i, f := range sum.Files {
		sum.Files[i] = path.Join(r.prefix, f)
	}
	if sum.Details == nil {
		sum.Details = map[string]any{}
	}
	sum.Details["prefix"] = r.prefix
	if len(r.spec.Steps) > 0 {
		sum.Details["steps"] = r.spec.Steps
	}
	m.Profilers = append(m.Profilers, sum)
	a.logger().Info("profiler stopped", "tool", r.spec.Tool, "status", sum.Status, "samples", sum.Samples, "errors", sum.Errors, "files", len(sum.Files))
}
