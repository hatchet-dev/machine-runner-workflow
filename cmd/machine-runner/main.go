// Command machine-runner runs benchmarks on freshly provisioned machines.
//
//	machine-runner worker     start a Hatchet worker serving the run workflow and the cleanup cron
//	machine-runner run        trigger the run workflow on Hatchet with a JSON config
//	machine-runner local      execute a run config in this process, no Hatchet needed
//	machine-runner cleanup    run one cleanup pass in this process
//	machine-runner validate   validate a run config and print it with its runner resolved
//	machine-runner agent      (on the instance) execute a plan and export the results
//
// --mock-aws swaps EC2, SSM and S3 for in-memory fakes; mock instances are
// directories under --state-dir and their agent runs in this process.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	hatchet "github.com/hatchet-dev/hatchet/sdks/go"
	"github.com/rs/zerolog"
	"github.com/spf13/cobra"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/agent"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/app"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	_ "github.com/hatchet-dev/machine-runner-workflow/pkg/profiler/all" // every profiling tool
	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler/otel"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/runner"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/workflows"
)

// Version is the release this binary was built from; goreleaser sets it with
// -X main.Version={{.Version}}. Development builds report "dev".
var Version = "dev"

var (
	flagMockAWS      bool
	flagStateDir     string
	flagRegions      []string
	flagAgentURL     string
	flagPoll         time.Duration
	flagMockReady    time.Duration
	flagLogLevel     string
	flagConfig       string
	flagRunner       string
	flagRunnerName   string
	flagRunnersDir   string
	flagAllowLocal   bool
	flagAllowInline  bool
	flagMaxInstances int
	flagExportDir    string
	flagRunName      string
	flagBucket       string
	flagPrefix       string
	flagEnv          []string
)

func main() {
	root := &cobra.Command{
		Use:           "machine-runner",
		Short:         "Run benchmarks on freshly provisioned machines as Hatchet workflows",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	pf := root.PersistentFlags()
	pf.BoolVar(&flagMockAWS, "mock-aws", envBool("MACHINE_RUNNER_MOCK_AWS"), "use in-memory EC2 and S3 fakes; instances are directories under --state-dir ($MACHINE_RUNNER_MOCK_AWS)")
	pf.StringVar(&flagStateDir, "state-dir", envOr("MACHINE_RUNNER_STATE_DIR", ".machine-runner"), "directory for local provider instances and mock EC2 working directories ($MACHINE_RUNNER_STATE_DIR)")
	pf.StringSliceVar(&flagRegions, "regions", splitList(os.Getenv("MACHINE_RUNNER_REGIONS")), "AWS regions the cleanup scans for managed instances (default: the SDK's region) ($MACHINE_RUNNER_REGIONS)")
	pf.StringVar(&flagAgentURL, "agent-url", os.Getenv("MACHINE_RUNNER_AGENT_URL"), "where instances download the linux machine-runner binary: https://... or s3://bucket/key, with {os} and {arch} placeholders ($MACHINE_RUNNER_AGENT_URL)")
	pf.DurationVar(&flagPoll, "poll-interval", 0, "how often instance state and readiness are polled (default 5s, 200ms with --mock-aws)")
	pf.DurationVar(&flagMockReady, "mock-ready-after", 0, "how long mock EC2 instances stay pending")
	pf.StringVar(&flagLogLevel, "log-level", envOr("MACHINE_RUNNER_LOG_LEVEL", "info"), "debug, info, warn or error")
	pf.StringVar(&flagRunnersDir, "runners-dir", os.Getenv("MACHINE_RUNNER_RUNNERS_DIR"), "directory of runner YAML files the worker offers; run configs reference them by name ($MACHINE_RUNNER_RUNNERS_DIR)")
	pf.BoolVar(&flagAllowLocal, "allow-local", envBool("MACHINE_RUNNER_ALLOW_LOCAL"), "register the local provider on a real worker, so a run config with provider \"local\" executes in this process (implied by --mock-aws and by the local command) ($MACHINE_RUNNER_ALLOW_LOCAL)")
	pf.IntVar(&flagMaxInstances, "max-instances", envInt("MACHINE_RUNNER_MAX_INSTANCES", runner.DefaultMaxInstances), "refuse to provision while this many managed instances are alive, across all runs; -1 removes the cap ($MACHINE_RUNNER_MAX_INSTANCES)")
	pf.BoolVar(&flagAllowInline, "allow-inline-runners", envBool("MACHINE_RUNNER_ALLOW_INLINE_RUNNERS"), "accept run configs that carry a complete runner spec instead of a runner name (implied by the local command) ($MACHINE_RUNNER_ALLOW_INLINE_RUNNERS)")

	root.Version = Version
	root.AddCommand(workerCmd(), runCmd(), localCmd(), cleanupCmd(), validateCmd(), agentCmd(), versionCmd(), otel.ReplayCmd())

	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func addConfigFlags(cmd *cobra.Command) {
	cmd.Flags().StringVarP(&flagConfig, "config", "c", "", "run config JSON file (required)")
	cmd.Flags().StringVar(&flagRunner, "runner", "", "runner YAML file to embed into the config (replaces config.runner); a worker only accepts the result with --allow-inline-runners")
	cmd.Flags().StringVar(&flagRunnerName, "runner-name", "", "reference this runner by name (replaces config.runner); the worker resolves it from its own specs")
	cmd.Flags().StringVar(&flagRunName, "name", "", "override the run name")
	cmd.Flags().StringVar(&flagBucket, "bucket", os.Getenv("MACHINE_RUNNER_BUCKET"), "export to this S3 bucket instead of what the config says ($MACHINE_RUNNER_BUCKET)")
	cmd.Flags().StringVar(&flagPrefix, "prefix", "", "key prefix to use with --bucket (default: the config's, or none)")
	cmd.Flags().StringArrayVar(&flagEnv, "env", nil, "KEY=VALUE exported to every step, overriding the config's env (repeatable), e.g. --env RATE=10")
	_ = cmd.MarkFlagRequired("config")
}

func buildOptions() app.Options {
	poll := flagPoll
	if poll == 0 && flagMockAWS {
		poll = 200 * time.Millisecond
	}
	return app.Options{
		MockAWS:            flagMockAWS,
		StateDir:           flagStateDir,
		Regions:            flagRegions,
		AgentURL:           flagAgentURL,
		AllowLocal:         flagAllowLocal,
		RunnersDir:         flagRunnersDir,
		AllowInlineRunners: flagAllowInline,
		MockReadyAfter:     flagMockReady,
		PollInterval:       poll,
		Logger:             newLogger(),
	}
}

// inProcessOptions is buildOptions for commands that execute the run in
// this process (local): the local provider and inline runner specs are the
// point there, not a hazard.
func inProcessOptions() app.Options {
	o := buildOptions()
	o.AllowLocal = true
	o.AllowInlineRunners = true
	return o
}

func newLogger() *slog.Logger {
	var level slog.Level
	if err := level.UnmarshalText([]byte(flagLogLevel)); err != nil {
		level = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}

// loadConfig reads the run config and resolves its runner from --runner or
// --runners-dir, for the commands that execute or validate it here.
func loadConfig() (*config.RunConfig, error) {
	return loadConfigWith(true)
}

// loadConfigWith reads the run config. With resolve, a by-name runner is
// replaced by the spec from --runners-dir; without it the reference is kept
// (the worker resolves it from its own specs) and the rest of the config is
// checked against --runners-dir only when one is given.
func loadConfigWith(resolve bool) (*config.RunConfig, error) {
	cfg, err := config.LoadRunConfig(flagConfig)
	if err != nil {
		return nil, err
	}
	if flagRunName != "" {
		cfg.Name = flagRunName
	}

	if flagRunnerName != "" {
		cfg.Runner = config.RunnerSpec{Name: flagRunnerName}
	}

	byName := ""
	switch {
	case flagRunner != "":
		spec, err := config.LoadRunnerSpec(flagRunner)
		if err != nil {
			return nil, err
		}
		cfg.ApplyRunner(*spec)
	case cfg.Runner.Provider == "" && cfg.Runner.Name != "":
		byName = cfg.Runner.Name
		if flagRunnersDir == "" {
			if resolve {
				return nil, fmt.Errorf("config references runner %q by name: pass --runner <file> or --runners-dir <dir>", cfg.Runner.Name)
			}
			break
		}
		specs, err := config.LoadRunnerSpecs(flagRunnersDir)
		if err != nil {
			return nil, err
		}
		spec, ok := specs[cfg.Runner.Name]
		if !ok {
			return nil, fmt.Errorf("runner %q not found in %s (have: %s)", cfg.Runner.Name, flagRunnersDir, strings.Join(keys(specs), ", "))
		}
		cfg.ApplyRunner(*spec)
	case cfg.Runner.Provider == "":
		return nil, errors.New("config needs a runner: \"runner\": {\"name\": \"...\"} or --runner <file>")
	}

	if flagExportDir != "" {
		cfg.Export = config.ExportConfig{Kind: config.ExportFS, FS: &config.FSExport{Dir: flagExportDir}}
	}
	for _, kv := range flagEnv {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("--env %q: want KEY=VALUE", kv)
		}
		if cfg.Env == nil {
			cfg.Env = map[string]string{}
		}
		cfg.Env[k] = v
	}
	if flagBucket != "" {
		prefix := flagPrefix
		if prefix == "" && cfg.Export.S3 != nil {
			prefix = cfg.Export.S3.Prefix
		}
		cfg.Export = config.ExportConfig{Kind: config.ExportS3, S3: &config.S3Export{Bucket: flagBucket, Prefix: prefix}}
	}

	if byName != "" && cfg.Runner.Provider == "" {
		// nothing to check the runner against here; the worker resolves it
		return cfg, nil
	}
	// Validate fills defaults from the runner spec, including the export
	// region when the config left it empty. When the config is sent by name
	// the local spec is only a stand-in for the worker's, so what it filled
	// in must not travel: the worker derives those values from its own spec.
	var exportRegion string
	if cfg.Export.S3 != nil {
		exportRegion = cfg.Export.S3.Region
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := agent.ValidateProfilers(cfg); err != nil {
		return nil, err
	}
	if !resolve && byName != "" {
		// checked against the local copy of the spec; send the reference so
		// the worker's own copy is what runs
		cfg.Runner = config.RunnerSpec{Name: byName}
		if cfg.Export.S3 != nil {
			cfg.Export.S3.Region = exportRegion
		}
	}
	return cfg, nil
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func workerCmd() *cobra.Command {
	var (
		cron       string
		maxAge     time.Duration
		dryRun     bool
		slots      int
		workerName string
	)
	cmd := &cobra.Command{
		Use:   "worker",
		Short: "Start a Hatchet worker serving the run workflow and the cleanup cron",
		Long: `Starts a Hatchet worker (configured through the usual HATCHET_CLIENT_* environment
variables) that serves the "` + workflows.DefaultRunWorkflowName + `" workflow and the
"` + workflows.DefaultCleanupTaskName + `" cron task.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := signalContext()
			defer cancel()

			r, _, err := app.Build(ctx, buildOptions())
			if err != nil {
				return err
			}
			r.MaxInstances = flagMaxInstances
			if len(r.RunnerSpecs) == 0 && !r.AllowInlineRunners {
				return errors.New("a worker needs runner specs to offer: pass --runners-dir (or --allow-inline-runners to accept specs from run configs)")
			}

			nop := zerolog.Nop()
			client, err := hatchet.NewClient(hatchet.WithClientLogger(&nop))
			if err != nil {
				return fmt.Errorf("creating hatchet client: %w", err)
			}

			wfs := workflows.Register(client, r, workflows.Options{
				CleanupCron: cron,
				Cleanup:     runner.CleanupOptions{MaxAge: maxAge, DryRun: dryRun},
			})

			worker, err := client.NewWorker(workerName,
				hatchet.WithWorkflows(wfs.All()...),
				hatchet.WithSlots(slots),
			)
			if err != nil {
				return fmt.Errorf("creating worker: %w", err)
			}

			r.Logger.Info("worker starting", "version", Version, "name", workerName, "slots", slots, "mockAWS", flagMockAWS, "agentURL", r.AgentURL,
				"runners", strings.Join(keys(r.RunnerSpecs), ","), "allowInlineRunners", r.AllowInlineRunners, "allowLocal", flagAllowLocal || flagMockAWS, "maxInstances", r.MaxInstances,
				"cleanupCron", cron, "cleanupMaxAge", runner.CleanupOptions{MaxAge: maxAge}.EffectiveMaxAge())
			return worker.StartBlocking(ctx)
		},
	}
	cmd.Flags().StringVar(&cron, "cleanup-cron", envOr("MACHINE_RUNNER_CLEANUP_CRON", workflows.DefaultCleanupCron), "cleanup schedule; empty disables the cron ($MACHINE_RUNNER_CLEANUP_CRON)")
	cmd.Flags().DurationVar(&maxAge, "cleanup-max-age", config.MaxInstanceLifetime, "terminate instances older than this, whatever their retention (capped at 6h)")
	cmd.Flags().BoolVar(&dryRun, "cleanup-dry-run", false, "make the cron report instead of terminating")
	cmd.Flags().IntVar(&slots, "slots", 10, "concurrent tasks per worker")
	cmd.Flags().StringVar(&workerName, "worker-name", "machine-runner", "worker name registered with Hatchet")
	return cmd
}

func runCmd() *cobra.Command {
	var wait bool
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Trigger the run workflow on Hatchet with a JSON config",
		Long: `Triggers the "` + workflows.DefaultRunWorkflowName + `" workflow. The config's runner is sent
as a name and resolved by the worker from its own runner specs; --runner embeds a
spec instead, which the worker accepts only when started with --allow-inline-runners.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfigWith(false)
			if err != nil {
				return err
			}
			ctx, cancel := signalContext()
			defer cancel()

			nop := zerolog.Nop()
			client, err := hatchet.NewClient(hatchet.WithClientLogger(&nop))
			if err != nil {
				return fmt.Errorf("creating hatchet client: %w", err)
			}

			ref, err := client.RunNoWait(ctx, workflows.DefaultRunWorkflowName, cfg, hatchet.WithRunMetadata(map[string]string{
				"run-name": cfg.Name,
				"runner":   cfg.Runner.Name,
			}))
			if err != nil {
				return fmt.Errorf("triggering %s: %w", workflows.DefaultRunWorkflowName, err)
			}
			fmt.Fprintf(os.Stderr, "triggered %s run %s\n", workflows.DefaultRunWorkflowName, ref.RunId)
			if !wait {
				return printJSON(map[string]string{"runId": ref.RunId})
			}

			res, err := ref.ResultWithContext(ctx)
			if err != nil {
				if strings.TrimSpace(err.Error()) == "" {
					return fmt.Errorf("run %s failed; see the Hatchet dashboard for the step errors and the failure manifest", ref.RunId)
				}
				return fmt.Errorf("run %s: %w", ref.RunId, err)
			}
			var out workflows.RunOutput
			if err := res.TaskOutput(workflows.ReportTaskName).Into(&out); err != nil {
				return fmt.Errorf("decoding run output: %w", err)
			}
			return printJSON(out)
		},
	}
	addConfigFlags(cmd)
	cmd.Flags().BoolVar(&wait, "wait", false, "wait for the run to finish and print its manifest")
	return cmd
}

func localCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "local",
		Short: "Execute a run config in this process without Hatchet",
		Long: `Runs every phase (provision, watch, terminate) in this process, with the agent
for a local or mock instance running here too. With --mock-aws (or a local
runner) nothing leaves this machine: the steps run in the instance's working
directory under --state-dir.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, cancel := signalContext()
			defer cancel()

			r, fakes, err := app.Build(ctx, inProcessOptions())
			if err != nil {
				return err
			}
			r.MaxInstances = flagMaxInstances

			runID := uuid.NewString()
			m, runErr := r.Execute(ctx, cfg, runID)

			if fakes != nil && cfg.Export.Kind == config.ExportS3 {
				fmt.Fprintf(os.Stderr, "mock S3 objects in bucket %s:\n", cfg.Export.S3.Bucket)
				for _, k := range fakes.S3.Keys(cfg.Export.S3.Bucket) {
					fmt.Fprintf(os.Stderr, "  %s\n", k)
				}
			}
			if m != nil {
				if err := printJSON(m); err != nil {
					return err
				}
			}
			return runErr
		},
	}
	addConfigFlags(cmd)
	cmd.Flags().StringVar(&flagExportDir, "export-dir", "", "export to this directory instead of what the config says")
	return cmd
}

func cleanupCmd() *cobra.Command {
	var (
		maxAge     time.Duration
		dryRun     bool
		providers  []string
		viaHatchet bool
	)
	cmd := &cobra.Command{
		Use:   "cleanup",
		Short: "Run one cleanup pass in this process, or trigger the cleanup task on Hatchet with --hatchet",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := signalContext()
			defer cancel()

			opts := runner.CleanupOptions{MaxAge: maxAge, DryRun: dryRun, Providers: providers}

			if viaHatchet {
				nop := zerolog.Nop()
				client, err := hatchet.NewClient(hatchet.WithClientLogger(&nop))
				if err != nil {
					return fmt.Errorf("creating hatchet client: %w", err)
				}
				res, err := client.Run(ctx, workflows.DefaultCleanupTaskName, opts)
				if err != nil {
					return fmt.Errorf("running %s: %w", workflows.DefaultCleanupTaskName, err)
				}
				var report runner.CleanupReport
				if err := res.TaskOutput(workflows.DefaultCleanupTaskName).Into(&report); err != nil {
					return fmt.Errorf("decoding cleanup report: %w", err)
				}
				return printJSON(report)
			}

			r, _, err := app.Build(ctx, buildOptions())
			if err != nil {
				return err
			}
			report, err := r.Cleanup(ctx, opts)
			if report != nil {
				if perr := printJSON(report); perr != nil {
					return perr
				}
			}
			return err
		},
	}
	cmd.Flags().DurationVar(&maxAge, "max-age", config.MaxInstanceLifetime, "terminate instances older than this (capped at 6h)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "report without terminating")
	cmd.Flags().StringSliceVar(&providers, "providers", nil, "only these provider kinds (default: all)")
	cmd.Flags().BoolVar(&viaHatchet, "hatchet", false, "trigger the cleanup task on Hatchet and wait for its report instead of running here")
	return cmd
}

func validateCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "validate",
		Short: "Validate a run config and print it with its runner resolved",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			return printJSON(cfg)
		},
	}
	addConfigFlags(cmd)
	return cmd
}

func agentCmd() *cobra.Command {
	var (
		planPath string
		workDir  string
	)
	cmd := &cobra.Command{
		Use:   "agent",
		Short: "Execute a plan on this machine and export the results (what runs on the instance)",
		Long: `Reads the plan the worker exported, runs the runner's bootstrap steps and the
run's steps here, and exports step logs, artifacts and the manifest to the
plan's export location using this machine's credentials (the instance
profile on EC2). Cloud-init starts it on EC2; nothing needs to connect in.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := signalContext()
			defer cancel()

			b, err := os.ReadFile(planPath)
			if err != nil {
				return err
			}
			var plan config.Plan
			if err := json.Unmarshal(b, &plan); err != nil {
				return fmt.Errorf("parsing plan: %w", err)
			}
			if err := plan.Config.Validate(); err != nil {
				return fmt.Errorf("plan: %w", err)
			}
			if workDir == "" {
				workDir = plan.Config.Runner.WorkDir
			}
			if workDir == "" {
				workDir, _ = os.Getwd()
			}

			exp, err := app.NewAgentExporter(ctx, plan.Config.Export)
			if err != nil {
				return err
			}
			a := &agent.Agent{Plan: plan, Exporter: exp, WorkDir: workDir, Logger: newLogger()}
			m, runErr := a.Run(ctx)
			if m != nil {
				if err := printJSON(m); err != nil {
					return err
				}
			}
			return runErr
		},
	}
	cmd.Flags().StringVar(&planPath, "plan", "plan.json", "plan file the worker exported")
	cmd.Flags().StringVar(&workDir, "work-dir", "", "directory to run steps in (default: the runner's workDir)")
	return cmd
}

func versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the version this binary was built from",
		Run: func(cmd *cobra.Command, args []string) {
			_, _ = fmt.Fprintln(cmd.OutOrStdout(), Version)
		},
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	var n int
	if _, err := fmt.Sscanf(v, "%d", &n); err != nil {
		return def
	}
	return n
}

func envBool(key string) bool {
	switch strings.ToLower(os.Getenv(key)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}
