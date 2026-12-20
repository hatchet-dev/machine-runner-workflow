// Package app wires providers and exporters for the CLI and the worker:
// real AWS clients, or the in-memory fakes in mock mode. It also wires how
// local and mock instances "boot": the worker process runs the agent for
// them.
package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/agent"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export/s3export"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider/ec2"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider/local"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/runner"
)

// MockAgentURL is the agent URL mock instances are "given"; nothing fetches
// it.
const MockAgentURL = "https://mock.invalid/machine-runner-{os}-{arch}"

// Options select how the runner is wired.
type Options struct {
	// MockAWS replaces EC2, SSM and S3 with in-memory fakes. A mock EC2
	// "instance" is a directory under StateDir and its agent runs in this
	// process.
	MockAWS bool
	// StateDir holds local provider instances and mock EC2 working
	// directories. Defaults to ./.machine-runner.
	StateDir string
	// Regions the EC2 provider scans for managed instances during cleanup.
	// Defaults to the AWS SDK's default region.
	Regions []string
	// AgentURL is where real instances download the agent binary (https or
	// s3://bucket/key, with {os} and {arch} placeholders).
	AgentURL string
	// AllowLocal registers the local provider on a real (non-mock) build.
	// Off by default for workers: a run config with provider "local" would
	// otherwise execute its steps in the worker process, with the worker's
	// credentials. The local command sets it (in-process is the point).
	AllowLocal bool
	// RunnersDir is the directory of runner specs the worker offers; run
	// configs reference them by name.
	RunnersDir string
	// AllowInlineRunners lets run configs carry their own complete runner
	// spec instead of a name. Off by default for workers; the local command
	// sets it.
	AllowInlineRunners bool
	// MockReadyAfter is how long mock EC2 instances stay pending.
	MockReadyAfter time.Duration
	// PollInterval overrides how often the runner polls.
	PollInterval time.Duration

	Logger *slog.Logger
}

// Fakes exposes the in-memory AWS fakes when MockAWS is set, for tests and
// the local command's summary.
type Fakes struct {
	EC2 *ec2.Fake
	S3  *s3export.Fake
}

// Build returns a runner wired according to opts.
func Build(ctx context.Context, opts Options) (*runner.Runner, *Fakes, error) {
	if opts.StateDir == "" {
		opts.StateDir = ".machine-runner"
	}
	stateDir, err := filepath.Abs(opts.StateDir)
	if err != nil {
		return nil, nil, err
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	var (
		providers = provider.Registry{}
		fakes     *Fakes
		exporters runner.ExporterFactory
		agentURL  = opts.AgentURL
	)

	if opts.MockAWS {
		fakes = &Fakes{EC2: ec2.NewFake("mock-region"), S3: s3export.NewFake()}
		fakes.EC2.ReadyAfter = opts.MockReadyAfter
		exporters = exporterFactory(fakes.S3.Factory())
		mockDir := filepath.Join(stateDir, "ec2-mock")
		if err := os.MkdirAll(mockDir, 0o755); err != nil {
			return nil, nil, err
		}
		providers[config.ProviderEC2] = ec2.New(fakes.EC2.Factory(), []string{"mock-region"},
			ec2.WithSSM(fakes.EC2.SSMFactory()),
			ec2.WithBoot(bootInProcess(exporters, opts.Logger, func(inst *provider.Instance) string {
				return filepath.Join(mockDir, inst.ID)
			})),
		)
		if agentURL == "" {
			agentURL = MockAgentURL
		}
	} else {
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("loading AWS configuration: %w", err)
		}
		exporters = exporterFactory(s3Factory(awsCfg))

		regions := opts.Regions
		if len(regions) == 0 && awsCfg.Region != "" {
			regions = []string{awsCfg.Region}
		}
		if len(regions) == 0 {
			// local-only use (no AWS account on this machine) still works;
			// EC2 runners fail with a clear error instead
			opts.Logger.Warn("no AWS region configured (set --regions or AWS_REGION): the ec2 provider is disabled")
		} else {
			providers[config.ProviderEC2] = ec2.New(ec2Factory(awsCfg), regions, ec2.WithSSM(ssmFactory(awsCfg)))
		}
	}

	if opts.MockAWS || opts.AllowLocal {
		localProvider, err := local.New(filepath.Join(stateDir, "local"))
		if err != nil {
			return nil, nil, err
		}
		local.WithBoot(bootInProcess(exporters, opts.Logger, func(inst *provider.Instance) string {
			return localProvider.WorkDir(inst.ID)
		}))(localProvider)
		providers[config.ProviderLocal] = localProvider
	}

	r := runner.New(providers, exporters)
	r.Logger = opts.Logger
	r.AgentURL = agentURL
	r.AllowInlineRunners = opts.AllowInlineRunners
	if opts.RunnersDir != "" {
		specs, err := config.LoadRunnerSpecs(opts.RunnersDir)
		if err != nil {
			return nil, nil, fmt.Errorf("loading runner specs from %s: %w", opts.RunnersDir, err)
		}
		r.RunnerSpecs = specs
	}
	if opts.MockAWS {
		// mock instances never download anything; there is nothing to hash
		r.AgentDigest = func(context.Context, string, string) (string, error) { return "", nil }
	}
	if opts.PollInterval > 0 {
		r.PollInterval = opts.PollInterval
	}
	return r, fakes, nil
}

// bootInProcess returns a boot hook that runs the agent for an instance in
// a goroutine of this process, in the directory workDir names.
func bootInProcess(exporters runner.ExporterFactory, logger *slog.Logger, workDir func(*provider.Instance) string) provider.BootFunc {
	return func(ctx context.Context, inst *provider.Instance, req provider.ProvisionRequest) {
		// the machine outlives the call that created it: the provisioning
		// task's context ends as soon as it returns
		ctx = context.WithoutCancel(ctx)
		go func() {
			exp, err := exporters(ctx, req.Plan.Config.Export)
			if err != nil {
				logger.Error("mock boot: building exporter", "instance", inst.ID, "error", err)
				return
			}
			a := &agent.Agent{
				Plan:     req.Plan,
				Exporter: exp,
				WorkDir:  workDir(inst),
				Logger:   logger.With("agent", inst.ID),
			}
			if _, err := a.Run(ctx); err != nil {
				logger.Warn("mock boot: agent finished with error", "instance", inst.ID, "error", err)
			}
		}()
	}
}

// NewAgentExporter builds the exporter the agent uses on a real instance,
// with the instance's own credentials.
func NewAgentExporter(ctx context.Context, cfg config.ExportConfig) (export.Exporter, error) {
	if cfg.Kind != config.ExportS3 {
		return exporterFactory(nil)(ctx, cfg)
	}
	// an instance has no AWS_REGION in its environment: the plan's export
	// region wins, then the region the instance metadata reports
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithEC2IMDSRegion())
	if err != nil {
		return nil, fmt.Errorf("loading AWS configuration: %w", err)
	}
	return exporterFactory(s3Factory(awsCfg))(ctx, cfg)
}

func ec2Factory(awsCfg aws.Config) ec2.ClientFactory {
	var mu sync.Mutex
	clients := map[string]ec2.API{}
	return func(region string) ec2.API {
		mu.Lock()
		defer mu.Unlock()
		if c, ok := clients[region]; ok {
			return c
		}
		c := awsec2.NewFromConfig(awsCfg, func(o *awsec2.Options) {
			if region != "" {
				o.Region = region
			}
		})
		clients[region] = c
		return c
	}
}

func ssmFactory(awsCfg aws.Config) ec2.SSMClientFactory {
	var mu sync.Mutex
	clients := map[string]ec2.SSMAPI{}
	return func(region string) ec2.SSMAPI {
		mu.Lock()
		defer mu.Unlock()
		if c, ok := clients[region]; ok {
			return c
		}
		c := awsssm.NewFromConfig(awsCfg, func(o *awsssm.Options) {
			if region != "" {
				o.Region = region
			}
		})
		clients[region] = c
		return c
	}
}

func s3Factory(awsCfg aws.Config) s3export.ClientFactory {
	var mu sync.Mutex
	type pair struct {
		api     s3export.API
		presign s3export.PresignAPI
	}
	clients := map[string]pair{}
	return func(region string) (s3export.API, s3export.PresignAPI) {
		mu.Lock()
		defer mu.Unlock()
		if c, ok := clients[region]; ok {
			return c.api, c.presign
		}
		c := awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
			if region != "" {
				o.Region = region
			}
		})
		p := pair{api: c, presign: awss3.NewPresignClient(c)}
		clients[region] = p
		return p.api, p.presign
	}
}

func exporterFactory(s3Clients s3export.ClientFactory) runner.ExporterFactory {
	return func(_ context.Context, cfg config.ExportConfig) (export.Exporter, error) {
		switch cfg.Kind {
		case config.ExportS3:
			if s3Clients == nil {
				return nil, fmt.Errorf("no S3 clients configured")
			}
			api, presign := s3Clients(cfg.S3.Region)
			return s3export.New(api, presign, cfg.S3.Bucket)
		case config.ExportFS:
			dir, err := filepath.Abs(cfg.FS.Dir)
			if err != nil {
				return nil, err
			}
			return export.FS{Dir: dir}, nil
		default:
			return nil, fmt.Errorf("unknown export kind %q", cfg.Kind)
		}
	}
}
