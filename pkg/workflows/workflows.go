// Package workflows declares the Hatchet workflows: a DAG that runs one
// benchmark on a fresh instance, and a cron task that reclaims instances
// past their retention. Every task delegates to runner.Runner, so the same
// logic runs without Hatchet in local mode.
package workflows

import (
	"context"
	"errors"
	"fmt"
	"time"

	hatchet "github.com/hatchet-dev/hatchet/sdks/go"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/agent"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/runner"
)

// Default workflow names and schedules.
const (
	DefaultRunWorkflowName = "machine-runner-run"
	// ReportTaskName is the run workflow's final task, whose output is the
	// RunOutput.
	ReportTaskName         = "report"
	DefaultCleanupTaskName = "machine-runner-cleanup"
	DefaultCleanupCron     = "*/15 * * * *"
)

// Options configure the declared workflows.
type Options struct {
	// RunWorkflowName defaults to DefaultRunWorkflowName.
	RunWorkflowName string
	// CleanupTaskName defaults to DefaultCleanupTaskName.
	CleanupTaskName string
	// CleanupCron is the cleanup schedule; "" disables the cron trigger (the
	// task can still be run on demand). Defaults to DefaultCleanupCron.
	CleanupCron string
	// Cleanup is the input every cron run uses. MaxAge is capped at
	// config.MaxInstanceLifetime whatever is set here.
	Cleanup runner.CleanupOptions

	// Per-task execution timeouts. The run config's own timeout bounds the
	// run; these bound each Hatchet task.
	ProvisionTimeout time.Duration
	WatchTimeout     time.Duration
	TerminateTimeout time.Duration
}

func (o *Options) defaults() {
	if o.RunWorkflowName == "" {
		o.RunWorkflowName = DefaultRunWorkflowName
	}
	if o.CleanupTaskName == "" {
		o.CleanupTaskName = DefaultCleanupTaskName
	}
	if o.ProvisionTimeout == 0 {
		o.ProvisionTimeout = 15 * time.Minute
	}
	if o.WatchTimeout == 0 {
		// the plan's deadline is at most the maximum instance lifetime
		o.WatchTimeout = config.MaxInstanceLifetime + 15*time.Minute
	}
	if o.TerminateTimeout == 0 {
		o.TerminateTimeout = 10 * time.Minute
	}
}

// Workflows holds the declared workflows.
type Workflows struct {
	// Run is the benchmark workflow. Its input is a config.RunConfig and its
	// final task's output a RunOutput.
	Run *hatchet.Workflow
	// Cleanup is the cron task. Its input is a runner.CleanupOptions and its
	// output a runner.CleanupReport.
	Cleanup *hatchet.StandaloneTask
}

// All returns the workflows to register on a worker.
func (w *Workflows) All() []hatchet.WorkflowBase {
	return []hatchet.WorkflowBase{w.Run, w.Cleanup}
}

// ProvisionOutput is the output of the provision task. StartedAt lets the
// next task rebuild the same plan.
type ProvisionOutput struct {
	RunID     string             `json:"runId"`
	StartedAt time.Time          `json:"startedAt"`
	Instance  *provider.Instance `json:"instance"`
}

// WatchOutput is the output of the watch task.
type WatchOutput struct {
	ProvisionOutput
	Manifest *agent.Manifest `json:"manifest"`
}

// RunOutput is the output of the terminate task, i.e. of the workflow.
type RunOutput struct {
	Manifest   *agent.Manifest `json:"manifest"`
	Terminated bool            `json:"terminated"`
}

// FailureOutput is the output of the on-failure handler.
type FailureOutput struct {
	RunID      string            `json:"runId"`
	Terminated []string          `json:"terminated"`
	Errors     map[string]string `json:"errors,omitempty"`
	ManifestAt string            `json:"manifestAt,omitempty"`
}

// Register declares the workflows on the client. Call it once per process
// and pass All() to the worker.
func Register(client *hatchet.Client, r *runner.Runner, opts Options) *Workflows {
	opts.defaults()
	w := &Workflows{}
	w.Run = declareRun(client, r, opts)
	w.Cleanup = declareCleanup(client, r, opts)
	return w
}

func declareRun(client *hatchet.Client, r *runner.Runner, opts Options) *hatchet.Workflow {
	wf := client.NewWorkflow(opts.RunWorkflowName,
		hatchet.WithWorkflowDescription("Provision a machine that runs a benchmark and exports its results, watch it, terminate it"),
		hatchet.WithWorkflowVersion(fmt.Sprintf("manifest-v%d", agent.ManifestVersion)),
	)

	provision := wf.NewTask("provision", func(ctx hatchet.Context, cfg config.RunConfig) (ProvisionOutput, error) {
		run, err := r.NewRun(ctx, &cfg, ctx.WorkflowRunId())
		if err != nil {
			return ProvisionOutput{}, err
		}
		run.Log = ctx.Log
		inst, err := r.Provision(ctx, run)
		if err != nil {
			return ProvisionOutput{}, err
		}
		return ProvisionOutput{RunID: run.ID, StartedAt: run.Plan.StartedAt, Instance: inst}, nil
	},
		hatchet.WithRetries(2),
		hatchet.WithRetryBackoff(2, 60),
		hatchet.WithExecutionTimeout(opts.ProvisionTimeout),
	)

	watch := wf.NewTask("watch", func(ctx hatchet.Context, cfg config.RunConfig) (WatchOutput, error) {
		var in ProvisionOutput
		if err := ctx.ParentOutput(provision, &in); err != nil {
			return WatchOutput{}, err
		}
		run, err := r.NewRunAt(ctx, &cfg, in.RunID, in.StartedAt)
		if err != nil {
			return WatchOutput{}, err
		}
		run.Log = ctx.Log
		m, err := r.Watch(ctx, run, in.Instance)
		return WatchOutput{ProvisionOutput: in, Manifest: m}, err
	},
		hatchet.WithParents(provision),
		hatchet.WithExecutionTimeout(opts.WatchTimeout),
		// watching is idempotent: it re-reads the manifest. Retries with a
		// long backoff let a worker restarted with fresh credentials pick
		// the same run back up while the instance keeps going.
		hatchet.WithRetries(5),
		hatchet.WithRetryBackoff(4, 300),
	)

	terminate := wf.NewTask("terminate", func(ctx hatchet.Context, cfg config.RunConfig) (RunOutput, error) {
		var in WatchOutput
		if err := ctx.ParentOutput(watch, &in); err != nil {
			return RunOutput{}, err
		}
		run, err := r.NewRunAt(ctx, &cfg, in.RunID, in.StartedAt)
		if err != nil {
			return RunOutput{}, err
		}
		run.Log = ctx.Log
		terr := r.Terminate(ctx, run, in.Instance.ID)
		m, ferr := r.Finish(ctx, run, in.Manifest, in.Instance, nil)
		// only termination / export trouble fails (and retries) this task;
		// the benchmark's own verdict is the report task's
		return RunOutput{Manifest: m, Terminated: terr == nil}, errors.Join(terr, ferr)
	},
		hatchet.WithParents(watch),
		hatchet.WithRetries(3),
		hatchet.WithRetryBackoff(2, 30),
		hatchet.WithExecutionTimeout(opts.TerminateTimeout),
	)

	// the workflow's outcome is the benchmark's: a failed run fails the
	// workflow, after the machine is gone and the manifest written
	_ = wf.NewTask(ReportTaskName, func(ctx hatchet.Context, cfg config.RunConfig) (RunOutput, error) {
		var in RunOutput
		if err := ctx.ParentOutput(terminate, &in); err != nil {
			return RunOutput{}, err
		}
		if in.Manifest != nil && in.Manifest.Status == agent.StatusFailed {
			return in, errors.New(in.Manifest.Error)
		}
		return in, nil
	},
		hatchet.WithParents(terminate),
		hatchet.WithExecutionTimeout(time.Minute),
	)

	// Whatever failed, the machine must go. The handler cannot rely on task
	// outputs, so it finds the run's instances by tag.
	wf.OnFailure(func(ctx hatchet.Context, cfg config.RunConfig) (FailureOutput, error) {
		runID := ctx.WorkflowRunId()
		out := FailureOutput{RunID: runID, Terminated: []string{}, Errors: ctx.StepRunErrors()}
		logger := r.Logger.With("run", runID, "name", cfg.Name)
		logger.Warn("run failed; cleaning up", "errors", formatStepErrors(out.Errors))

		termCtx, cancel := context.WithTimeout(ctx, opts.TerminateTimeout)
		defer cancel()

		var errs []error
		// the input names its runner; the provider is only known once the
		// worker's spec is in place. A config this worker refuses never
		// provisioned anything, so there is nothing to find.
		if err := r.ResolveRunner(&cfg); err != nil {
			return out, nil
		}
		instances, err := r.FindInstances(termCtx, cfg.Runner.Provider, runID)
		if err != nil {
			errs = append(errs, fmt.Errorf("finding instances for run %s: %w", runID, err))
		}
		for _, inst := range instances {
			p, _ := r.Providers.Get(cfg.Runner.Provider)
			ctx.Log(fmt.Sprintf("terminating instance %s after failure", inst.ID))
			logger.Info("terminating instance after failure", "instance", inst.ID)
			if err := p.Terminate(termCtx, inst.ID); err != nil {
				errs = append(errs, fmt.Errorf("terminating %s: %w", inst.ID, err))
				logger.Error("terminating instance after failure", "instance", inst.ID, "error", err)
				continue
			}
			out.Terminated = append(out.Terminated, inst.ID)
		}

		// best-effort: make sure the export location tells the story. The
		// plan is rebuilt from scratch, so a manifest the agent wrote is
		// read back rather than replaced.
		if run, rerr := r.NewRun(termCtx, &cfg, runID); rerr == nil {
			run.Log = ctx.Log
			m, _ := r.ReadManifest(termCtx, run)
			var inst *provider.Instance
			if len(instances) > 0 {
				inst = instances[0]
			}
			if m == nil || !m.Terminal() || m.Instance == nil {
				if _, ferr := r.Finish(termCtx, run, m, inst, errors.New(formatStepErrors(out.Errors))); ferr != nil {
					errs = append(errs, ferr)
				}
			}
			out.ManifestAt = run.ManifestLocation()
		}

		return out, errors.Join(errs...)
	})

	return wf
}

func formatStepErrors(errs map[string]string) string {
	if len(errs) == 0 {
		return "workflow failed"
	}
	s := ""
	for step, msg := range errs {
		if s != "" {
			s += "; "
		}
		s += step + ": " + msg
	}
	return s
}

func declareCleanup(client *hatchet.Client, r *runner.Runner, opts Options) *hatchet.StandaloneTask {
	cleanupOpts := opts.Cleanup
	cleanupOpts.MaxAge = cleanupOpts.EffectiveMaxAge()

	taskOpts := []hatchet.StandaloneTaskOption{
		hatchet.WithWorkflowDescription(fmt.Sprintf("Terminate managed instances past their retention or older than %s", cleanupOpts.MaxAge)),
		hatchet.WithExecutionTimeout(15 * time.Minute),
		hatchet.WithRetries(1),
		// overlapping passes would race on the same instances; the newest
		// one is dropped
		hatchet.WithConcurrency(&hatchet.Concurrency{
			Expression:    "'cleanup'",
			MaxRuns:       int32Ptr(1),
			LimitStrategy: strategyPtr(hatchet.CancelNewest),
		}),
	}
	if opts.CleanupCron != "" {
		taskOpts = append(taskOpts,
			hatchet.WithWorkflowCron(opts.CleanupCron),
			hatchet.WithWorkflowCronInput(cleanupOpts),
		)
	}

	return client.NewStandaloneTask(opts.CleanupTaskName, func(ctx hatchet.Context, in runner.CleanupOptions) (runner.CleanupReport, error) {
		// an on-demand run may lower the cap but never raise it past the
		// worker's configuration
		if in.MaxAge <= 0 || in.MaxAge > cleanupOpts.MaxAge {
			in.MaxAge = cleanupOpts.MaxAge
		}
		report, err := r.Cleanup(ctx, in)
		if report != nil {
			ctx.Log(fmt.Sprintf("cleanup: scanned %d, terminated %d, kept %d (dry run: %t)", report.Scanned, report.Terminated, report.Kept, report.DryRun))
			for _, e := range report.Errors {
				ctx.Log("cleanup error: " + e)
			}
			return *report, err
		}
		return runner.CleanupReport{}, err
	}, taskOpts...)
}

func int32Ptr(v int32) *int32 { return &v }

func strategyPtr(s hatchet.ConcurrencyLimitStrategy) *hatchet.ConcurrencyLimitStrategy { return &s }
