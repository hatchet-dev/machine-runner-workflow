// Package agent is the part of the machine runner that executes on the
// instance. It reads a plan, runs the runner's bootstrap steps and the run's
// steps on the local machine, and exports each step's log, the artifacts
// and a manifest as it goes. The worker never talks to the instance; it
// watches the manifest in the export location.
//
// On EC2 the agent is started from cloud-init as root. In local and mock
// mode the worker process runs it in a goroutine.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/transport"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/transport/localexec"
)

// MaxLogBytes is how much of a step's output is kept and exported.
const MaxLogBytes = 8 << 20

// LogFlushInterval is how often a running step's output so far is
// re-exported, so a long or hung step can be watched from outside.
const LogFlushInterval = 30 * time.Second

// ManifestKey is the manifest's key relative to the run prefix.
const ManifestKey = "manifest.json"

// Agent executes one plan.
type Agent struct {
	sampler   *sampler
	profilers *profilerSet

	stepMu sync.Mutex
	step   string

	Plan     config.Plan
	Exporter export.Exporter
	// WorkDir is where steps run.
	WorkDir string
	Logger  *slog.Logger
	// Now is the clock; defaults to time.Now.
	Now func() time.Time
	// LogFlushInterval overrides LogFlushInterval, for tests.
	LogFlushInterval time.Duration
	// ProcRoot overrides /proc for the utilization sampler, for tests.
	ProcRoot string
	// CgroupRoot overrides /sys/fs/cgroup for the sampler's per-container
	// block I/O, for tests.
	CgroupRoot string
}

// setCurrentStep records the step in progress for the profilers' samples.
func (a *Agent) setCurrentStep(name string) {
	a.stepMu.Lock()
	defer a.stepMu.Unlock()
	a.step = name
}

func (a *Agent) currentStep() string {
	a.stepMu.Lock()
	defer a.stepMu.Unlock()
	return a.step
}

func (a *Agent) newSampler() (*sampler, string) {
	cfg, err := a.metricsConfig()
	if err != nil {
		return nil, err.Error()
	}
	if a.ProcRoot != "" {
		// a fake /proc: the sampler runs anywhere
		if cfg.Disabled {
			return nil, "disabled by the run config"
		}
		cgroupRoot := a.CgroupRoot
		if cgroupRoot == "" {
			cgroupRoot = DefaultCgroupRoot
		}
		smp := &sampler{
			cfg:        cfg,
			procRoot:   a.ProcRoot,
			cgroupRoot: cgroupRoot,
			exporter:   a.Exporter,
			keyFn:      func(k string) string { return a.key(k) },
			now:        a.now,
			log:        a.logger().Warn,
			system:     newCSVBuffer(systemHeader),
			groups:     newCSVBuffer(groupsHeader),
			procs:      newCSVBuffer(processesHeader),
			containers: newCSVBuffer(containersHeader),
			containerNames: func(context.Context) map[string]string {
				return map[string]string{strings.Repeat("ab", 32): "bench-postgres-1"}
			},
		}
		return smp, ""
	}
	return newSampler(cfg, a.Exporter, func(k string) string { return a.key(k) }, a.logger().Warn)
}

func (a *Agent) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *Agent) logger() *slog.Logger {
	if a.Logger != nil {
		return a.Logger
	}
	return slog.Default()
}

func (a *Agent) key(parts ...string) string {
	return a.Plan.Prefix + "/" + path.Join(parts...)
}

// NewManifest starts a manifest for the plan.
func (a *Agent) NewManifest() *Manifest {
	cfg := a.Plan.Config
	return &Manifest{
		Version:   ManifestVersion,
		RunID:     a.Plan.RunID,
		Name:      cfg.Name,
		Status:    StatusProvisioning,
		Runner:    ManifestRunner{Name: cfg.Runner.Name, Provider: cfg.Runner.Provider, Labels: cfg.Runner.Labels},
		StartedAt: a.Plan.StartedAt,
		Deadline:  a.Plan.Deadline,
		Steps:     []StepResult{},
		Artifacts: []Artifact{},
		Metadata:  cfg.Metadata,
		Export: ManifestExport{
			Kind:     a.Exporter.Kind(),
			Prefix:   a.Plan.Prefix,
			Location: a.Exporter.Location(a.Plan.Prefix),
		},
		// the manifest travels further than the plan (workflow output,
		// boot log, dashboards): environment values stay out of it
		Config: cfg.Redacted(),
	}
}

// PutManifest exports the manifest.
func (a *Agent) PutManifest(ctx context.Context, m *Manifest) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return a.Exporter.Put(ctx, a.key(ManifestKey), bytes.NewReader(b), "application/json")
}

// ReadManifest reads the run's manifest back from the exporter.
func ReadManifest(ctx context.Context, exp export.Exporter, prefix string) (*Manifest, error) {
	b, err := exp.Get(ctx, prefix+"/"+ManifestKey)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("decoding manifest: %w", err)
	}
	return &m, nil
}

// Run executes the plan to completion and returns the final manifest. The
// manifest is exported when the agent starts, after bootstrap, and at the
// end, so a watcher sees progress and an instance that dies mid-run leaves
// a readable trail. The returned error is the run's failure, if any; the
// manifest always records it too.
func (a *Agent) Run(ctx context.Context) (*Manifest, error) {
	if a.Exporter == nil {
		return nil, errors.New("agent: no exporter")
	}
	m := a.NewManifest()
	m.Status = StatusRunning
	m.Agent = &ManifestAgent{StartedAt: a.now(), WorkDir: a.WorkDir}
	if err := a.PutManifest(ctx, m); err != nil {
		return m, fmt.Errorf("exporting initial manifest: %w", err)
	}

	err := a.run(ctx, m)

	now := a.now()
	m.FinishedAt = &now
	if err != nil {
		m.Status = StatusFailed
		m.Error = err.Error()
	} else {
		m.Status = StatusSucceeded
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	if perr := a.PutManifest(finishCtx, m); perr != nil {
		err = errors.Join(err, fmt.Errorf("exporting final manifest: %w", perr))
	}
	a.logger().Info("run finished", "run", a.Plan.RunID, "status", m.Status, "manifest", a.Exporter.Location(a.key(ManifestKey)))
	return m, err
}

func (a *Agent) run(ctx context.Context, m *Manifest) error {
	t, err := localexec.New(a.WorkDir)
	if err != nil {
		return err
	}
	defer func() { _ = t.Close() }()

	runCtx, cancel := context.WithDeadline(ctx, a.Plan.Deadline)
	defer cancel()

	cfg := a.Plan.Config

	// utilization sampling runs for the whole run and never fails it
	var (
		samplerDone  chan MetricsSummary
		stopSampling context.CancelFunc
	)
	if smp, reason := a.newSampler(); smp != nil {
		a.sampler = smp
		var sctx context.Context
		sctx, stopSampling = context.WithCancel(context.WithoutCancel(ctx))
		samplerDone = make(chan MetricsSummary, 1)
		go func() { samplerDone <- smp.run(sctx) }()
		m.Metrics = &MetricsSummary{Enabled: true, Interval: smp.cfg.Interval.Duration().String()}
	} else {
		m.Metrics = &MetricsSummary{Enabled: false, Reason: reason}
	}
	defer func() {
		if stopSampling != nil {
			stopSampling()
			summary := <-samplerDone
			m.Metrics = &summary
			a.sampler = nil
		}
	}()

	inputs, err := a.downloadInputs(runCtx, t)
	m.Inputs = inputs
	if err != nil {
		return err
	}
	_ = a.PutManifest(ctx, m)

	if err := a.runSteps(runCtx, t, m, PhaseBootstrap, cfg.Runner.Bootstrap); err != nil {
		return err
	}

	// the profiling tools run alongside the run steps (the stack they
	// observe comes up in those steps) and never fail the run
	a.profilers = a.newProfilerSet(m)
	a.profilers.startRun(runCtx, m)
	err = a.runSteps(runCtx, t, m, PhaseRun, cfg.Steps)
	a.profilers.stopAll(ctx, m)
	a.profilers = nil
	_ = a.PutManifest(context.WithoutCancel(ctx), m)
	if err != nil {
		// still save whatever results exist
		if artifacts, cerr := a.collect(ctx, t); cerr == nil {
			m.Artifacts = artifacts
		}
		return err
	}

	artifacts, err := a.collect(ctx, t)
	m.Artifacts = artifacts
	return err
}

// downloadInputs fetches the run config's inputs from the export location
// into the working directory.
func (a *Agent) downloadInputs(ctx context.Context, t transport.Transport) ([]InputResult, error) {
	results := make([]InputResult, 0, len(a.Plan.Config.Inputs))
	for _, in := range a.Plan.Config.Inputs {
		a.logger().Info("downloading input", "key", in.Key, "dest", in.Dest)
		b, err := a.Exporter.Get(ctx, in.Key)
		if err != nil {
			return results, fmt.Errorf("input %s: %w", in.Key, err)
		}
		if err := t.Upload(ctx, in.Dest, bytes.NewReader(b), 0o644); err != nil {
			return results, fmt.Errorf("input %s -> %s: %w", in.Key, in.Dest, err)
		}
		results = append(results, InputResult{Key: in.Key, Dest: in.Dest, Bytes: int64(len(b))})
	}
	return results, nil
}

// runSteps runs steps in order, appending each result to the manifest and
// re-exporting it, so a watcher sees progress step by step. It stops at the
// first failure unless the step has ContinueOnError.
func (a *Agent) runSteps(ctx context.Context, t transport.Transport, m *Manifest, phase string, steps []config.Step) error {
	for i, st := range steps {
		res := a.runStep(ctx, t, m, phase, i, st)
		m.Steps = append(m.Steps, res)
		m.Current = nil
		_ = a.PutManifest(context.WithoutCancel(ctx), m)
		if res.Status == StepFailed && !st.ContinueOnError {
			return fmt.Errorf("%s step %q failed: %s", phase, st.Name, res.Error)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

// stepEnv is the run's identity, then the run config's env, then the step's
// own env, later ones winning.
func (a *Agent) stepEnv(env map[string]string) map[string]string {
	out := map[string]string{
		"MACHINE_RUNNER_RUN_ID":   a.Plan.RunID,
		"MACHINE_RUNNER_RUN_NAME": a.Plan.Config.Name,
		"MACHINE_RUNNER_RUNNER":   a.Plan.Config.Runner.Name,
	}
	for k, v := range a.Plan.Config.Env {
		out[k] = v
	}
	for k, v := range env {
		out[k] = v
	}
	return out
}

func (a *Agent) runStep(ctx context.Context, t transport.Transport, m *Manifest, phase string, idx int, st config.Step) StepResult {
	stepCtx := ctx
	if st.Timeout > 0 {
		var cancel context.CancelFunc
		stepCtx, cancel = context.WithTimeout(ctx, st.Timeout.Duration())
		defer cancel()
	}

	logKey := path.Join("logs", phase, fmt.Sprintf("%02d-%s.log", idx+1, st.Name))
	out := &limitedBuffer{limit: MaxLogBytes}

	a.logger().Info("step starting", "phase", phase, "step", st.Name)
	started := a.now()
	a.setCurrentStep(phase + "/" + st.Name)
	if a.sampler != nil {
		a.sampler.setStep(phase + "/" + st.Name)
	}
	if a.profilers != nil && phase == PhaseRun {
		a.profilers.stepStarted(ctx, m, st.Name)
	}
	m.Current = &CurrentStep{Phase: phase, Name: st.Name, StartedAt: started, LogKey: logKey}
	_ = a.PutManifest(context.WithoutCancel(ctx), m)

	// while the step runs, export its output so far every LogFlushInterval
	flushCtx, stopFlushing := context.WithCancel(context.WithoutCancel(ctx))
	flushDone := make(chan struct{})
	go func() {
		defer close(flushDone)
		interval := a.LogFlushInterval
		if interval <= 0 {
			interval = LogFlushInterval
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var lastLen int
		for {
			select {
			case <-flushCtx.Done():
				return
			case <-ticker.C:
				snapshot := out.Bytes()
				if len(snapshot) == lastLen {
					continue
				}
				lastLen = len(snapshot)
				putCtx, cancel := context.WithTimeout(flushCtx, interval)
				_ = a.Exporter.Put(putCtx, a.key(logKey), bytes.NewReader(snapshot), "text/plain; charset=utf-8")
				cancel()
			}
		}
	}()

	_, err := t.Run(stepCtx, transport.Command{
		Script:  st.Run,
		Env:     a.stepEnv(st.Env),
		WorkDir: st.WorkDir,
		Stdout:  out,
		Stderr:  out,
	})
	finished := a.now()
	stopFlushing()
	<-flushDone
	if a.profilers != nil && phase == PhaseRun {
		a.profilers.stepFinished(ctx, m, st.Name)
	}
	a.setCurrentStep("")
	if a.sampler != nil {
		a.sampler.setStep("")
	}

	res := StepResult{
		Phase:      phase,
		Name:       st.Name,
		Status:     StepSucceeded,
		StartedAt:  started,
		FinishedAt: finished,
		DurationMS: finished.Sub(started).Milliseconds(),
		LogKey:     logKey,
		Truncated:  out.isTruncated(),
	}
	if err != nil {
		res.Status = StepFailed
		res.ExitCode = transport.ExitCode(err)
		if errors.Is(stepCtx.Err(), context.DeadlineExceeded) {
			res.Error = fmt.Sprintf("timed out after %s", finished.Sub(started).Round(time.Second))
		} else {
			res.Error = err.Error()
		}
		a.logger().Warn("step failed", "phase", phase, "step", st.Name, "after", finished.Sub(started).Round(time.Millisecond), "error", res.Error)
	} else {
		a.logger().Info("step succeeded", "phase", phase, "step", st.Name, "in", finished.Sub(started).Round(time.Millisecond))
	}

	// the log is exported with a context that outlives a cancelled step so
	// the output of a timed-out benchmark is still kept
	exportCtx, cancelExport := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancelExport()
	if perr := a.Exporter.Put(exportCtx, a.key(logKey), bytes.NewReader(out.Bytes()), "text/plain; charset=utf-8"); perr != nil {
		a.logger().Error("exporting step log failed", "step", st.Name, "error", perr)
		res.LogKey = ""
	}
	return res
}

// collect exports the files matching the run config's artifact patterns
// under artifacts/.
func (a *Agent) collect(ctx context.Context, t transport.Transport) ([]Artifact, error) {
	artifacts := []Artifact{}
	var errs []error
	seen := map[string]bool{}
	for _, pattern := range a.Plan.Config.Artifacts {
		matches, err := t.Glob(ctx, pattern)
		if err != nil {
			errs = append(errs, fmt.Errorf("artifact %q: %w", pattern, err))
			continue
		}
		if len(matches) == 0 {
			a.logger().Warn("artifact pattern matched nothing", "pattern", pattern)
		}
		for _, m := range matches {
			if seen[m] {
				continue
			}
			seen[m] = true
			art, err := a.collectOne(ctx, t, m)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			artifacts = append(artifacts, art)
		}
	}
	return artifacts, errors.Join(errs...)
}

func (a *Agent) collectOne(ctx context.Context, t transport.Transport, remote string) (Artifact, error) {
	rc, err := t.Download(ctx, remote)
	if err != nil {
		return Artifact{}, fmt.Errorf("artifact %q: %w", remote, err)
	}
	defer rc.Close()

	key := path.Join("artifacts", artifactKey(remote))
	cr := &countingReader{r: rc}
	if err := a.Exporter.Put(ctx, a.key(key), cr, contentType(remote)); err != nil {
		return Artifact{}, fmt.Errorf("artifact %q: %w", remote, err)
	}
	return Artifact{Path: remote, Key: key, Bytes: cr.n}, nil
}

// artifactKey turns a local path into a safe relative key.
func artifactKey(remote string) string {
	p := path.Clean("/" + strings.ReplaceAll(remote, "\\", "/"))
	return strings.TrimPrefix(p, "/")
}

func contentType(name string) string {
	if ct := mime.TypeByExtension(path.Ext(name)); ct != "" {
		return ct
	}
	return "application/octet-stream"
}

// limitedBuffer keeps the first limit bytes written to it. It is written by
// the step and read by the log flusher, hence the lock.
type limitedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(p)
	room := l.limit - l.buf.Len()
	if room <= 0 {
		l.truncated = true
		return n, nil
	}
	if len(p) > room {
		p = p[:room]
		l.truncated = true
	}
	l.buf.Write(p)
	return n, nil
}

func (l *limitedBuffer) Bytes() []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := append([]byte(nil), l.buf.Bytes()...)
	if l.truncated {
		out = append(out, []byte("\n[output truncated]\n")...)
	}
	return out
}

func (l *limitedBuffer) isTruncated() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncated
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
