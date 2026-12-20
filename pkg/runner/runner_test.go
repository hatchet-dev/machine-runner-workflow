package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/agent"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export/s3export"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider/ec2"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider/local"
)

// harness wires the runner the way app.Build does in mock mode: fake EC2 +
// SSM + S3, a local provider, and boot hooks that run the agent in-process.
type harness struct {
	runner    *Runner
	ec2       *ec2.Fake
	s3        *s3export.Fake
	exporters ExporterFactory
	// boots counts in-process agent boots; noBoot makes instances inert
	// (the agent never reports)
	noBoot bool
	boots  int

	mu  sync.Mutex
	now time.Time
}

func (h *harness) clock() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.now
}

func (h *harness) advance(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.now = h.now.Add(d)
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		ec2: ec2.NewFake("mock-region"),
		s3:  s3export.NewFake(),
		now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
	}
	h.ec2.Now = h.clock

	h.exporters = func(_ context.Context, cfg config.ExportConfig) (export.Exporter, error) {
		switch cfg.Kind {
		case config.ExportS3:
			api, presign := h.s3.Factory()(cfg.S3.Region)
			return s3export.New(api, presign, cfg.S3.Bucket)
		case config.ExportFS:
			return export.FS{Dir: cfg.FS.Dir}, nil
		default:
			return nil, errors.New("unknown export kind " + cfg.Kind)
		}
	}
	mockDir := t.TempDir()
	boot := func(workDir func(*provider.Instance) string) provider.BootFunc {
		return func(ctx context.Context, inst *provider.Instance, req provider.ProvisionRequest) {
			h.mu.Lock()
			h.boots++
			skip := h.noBoot
			h.mu.Unlock()
			if skip || req.Plan.Config.Export.Kind == "" {
				return
			}
			exp, err := h.exporters(ctx, req.Plan.Config.Export)
			require.NoError(t, err)
			a := &agent.Agent{Plan: req.Plan, Exporter: exp, WorkDir: workDir(inst), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			go func() { _, _ = a.Run(context.Background()) }()
		}
	}

	localProvider, err := local.New(t.TempDir(), local.WithClock(h.clock))
	require.NoError(t, err)
	local.WithBoot(boot(func(inst *provider.Instance) string { return localProvider.WorkDir(inst.ID) }))(localProvider)

	providers := provider.Registry{
		config.ProviderEC2: ec2.New(h.ec2.Factory(), []string{"mock-region"},
			ec2.WithClock(h.clock),
			ec2.WithSSM(h.ec2.SSMFactory()),
			ec2.WithBoot(boot(func(inst *provider.Instance) string { return filepath.Join(mockDir, inst.ID) })),
		),
		config.ProviderLocal: localProvider,
	}
	// the fakes run on h.now so pending -> running and instance ages are
	// deterministic; the runner keeps wall time because its deadlines are
	// real. Cleanup tests put the runner on the fake clock too.
	h.runner = New(providers, h.exporters)
	h.runner.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	h.runner.AgentURL = "https://releases.example/machine-runner-{os}-{arch}"
	h.runner.PollInterval = 10 * time.Millisecond
	// tests hand the runner complete configs; the worker's by-name
	// resolution and the digest download have their own tests below
	h.runner.AllowInlineRunners = true
	h.runner.AgentDigest = func(_ context.Context, os, arch string) (string, error) { return "digest-" + os + "-" + arch, nil }
	return h
}

func (h *harness) useFakeClock() {
	h.runner.Now = h.clock
}

func ec2Config() *config.RunConfig {
	return &config.RunConfig{
		Name: "bench",
		Runner: config.RunnerSpec{
			Name:         "mock-i4i",
			Provider:     config.ProviderEC2,
			Retention:    config.Duration(time.Hour),
			ReadyTimeout: config.Duration(2 * time.Second),
			Labels:       map[string]string{"disk": "nvme"},
			EC2:          &config.EC2Spec{Region: "mock-region", InstanceType: "i4i.metal", IAMInstanceProfile: "machine-runner"},
			Bootstrap:    []config.Step{{Name: "tools", Run: "echo bootstrapping; mkdir -p results"}},
		},
		Steps: []config.Step{
			{Name: "bench", Run: `echo '{"p50":1.5}' > results/report.json; echo bench output`, Env: map[string]string{"RATE": "10"}},
		},
		Artifacts: []string{"results/*"},
		Export:    config.ExportConfig{Kind: config.ExportS3, S3: &config.S3Export{Bucket: "bench-results", Prefix: "runs"}},
		Metadata:  map[string]string{"sha": "abc"},
		// deterministic export keys on every OS (see agent tests)
		Metrics: config.MetricsConfig{Disabled: true},
	}
}

func (h *harness) manifest(t *testing.T, bucket, key string) *agent.Manifest {
	t.Helper()
	o, ok := h.s3.Get(bucket, key)
	require.True(t, ok, "manifest %s missing; have %v", key, h.s3.Keys(bucket))
	var m agent.Manifest
	require.NoError(t, json.Unmarshal(o.Body, &m))
	return &m
}

func TestExecuteSucceeds(t *testing.T) {
	h := newHarness(t)
	cfg := ec2Config()

	m, err := h.runner.Execute(context.Background(), cfg, "run-1")
	require.NoError(t, err)
	assert.Equal(t, agent.StatusSucceeded, m.Status)
	assert.Equal(t, "runs/bench/run-1", m.Export.Prefix)
	assert.Equal(t, "s3://bench-results/runs/bench/run-1", m.Export.Location)
	require.NotNil(t, m.Instance, "the worker adds the instance to the agent's manifest")
	assert.Equal(t, "i4i.metal", m.Instance.Type)
	require.NotNil(t, m.Agent)
	require.Len(t, m.Steps, 2)
	require.Len(t, m.Artifacts, 1)

	keys := h.s3.Keys("bench-results")
	assert.Equal(t, []string{
		"runs/bench/run-1/artifacts/results/report.json",
		"runs/bench/run-1/logs/bootstrap/01-tools.log",
		"runs/bench/run-1/logs/run/01-bench.log",
		"runs/bench/run-1/manifest.json",
		"runs/bench/run-1/plan.json",
	}, keys)

	exported := h.manifest(t, "bench-results", "runs/bench/run-1/manifest.json")
	assert.Equal(t, agent.StatusSucceeded, exported.Status)
	require.NotNil(t, exported.Instance)

	// the plan the instance booted from
	plan, _ := h.s3.Get("bench-results", "runs/bench/run-1/plan.json")
	var p config.Plan
	require.NoError(t, json.Unmarshal(plan.Body, &p))
	assert.Equal(t, "run-1", p.RunID)
	assert.Equal(t, "runs/bench/run-1", p.Prefix)

	// and what the (mock) machine was told to boot with: the agent, plan
	// and boot-log URLs, no credentials of any kind
	ud := h.ec2.UserData(m.Instance.ID)
	assert.Contains(t, ud, "https://bench-results.s3.fake/runs/bench/run-1/logs/boot.log?X-Amz-Signature=fake-put")
	assert.Contains(t, ud, `'https://releases.example/machine-runner-linux-amd64'`, "platform placeholders substituted")
	assert.Contains(t, ud, `echo 'digest-linux-amd64  /usr/local/bin/machine-runner' | sha256sum -c -`, "the agent digest travels in the boot script")
	planSum := sha256.Sum256(plan.Body)
	assert.Contains(t, ud, `echo '`+hex.EncodeToString(planSum[:])+`  plan.json' | sha256sum -c -`, "and so does the plan's")
	assert.Contains(t, ud, "https://bench-results.s3.fake/runs/bench/run-1/plan.json?X-Amz-Signature=fake")
	assert.Contains(t, ud, "machine-runner agent --plan plan.json")
	assert.Contains(t, ud, "shutdown -h now")
	in, _ := h.ec2.Input(m.Instance.ID)
	assert.Nil(t, in.KeyName, "no SSH key pair")
	assert.Empty(t, in.NetworkInterfaces[0].Groups, "no security group of ours; the instance lands in the VPC default group (which only admits traffic from its own members)")
	assert.Equal(t, "machine-runner", *in.IamInstanceProfile.Name)

	assert.Empty(t, h.ec2.Alive(), "the instance is terminated after the run")
}

func TestExecuteWaitsForPendingInstance(t *testing.T) {
	h := newHarness(t)
	h.ec2.ReadyAfter = 50 * time.Millisecond
	go func() {
		time.Sleep(30 * time.Millisecond)
		h.advance(time.Minute)
	}()
	m, err := h.runner.Execute(context.Background(), ec2Config(), "run-2")
	require.NoError(t, err)
	assert.Equal(t, agent.StatusSucceeded, m.Status)
}

func TestExecuteFailingRunIsReported(t *testing.T) {
	h := newHarness(t)
	cfg := ec2Config()
	cfg.Steps = []config.Step{{Name: "boom", Run: "echo going down >&2; exit 7"}}

	m, err := h.runner.Execute(context.Background(), cfg, "run-3")
	require.Error(t, err)
	assert.ErrorContains(t, err, `step "boom" failed`)
	assert.Equal(t, agent.StatusFailed, m.Status)
	require.NotNil(t, m.Instance)
	log, ok := h.s3.Get("bench-results", "runs/bench/run-3/logs/run/01-boom.log")
	require.True(t, ok)
	assert.Equal(t, "going down\n", string(log.Body))
	assert.Equal(t, agent.StatusFailed, h.manifest(t, "bench-results", "runs/bench/run-3/manifest.json").Status)
	assert.Empty(t, h.ec2.Alive())
}

func TestAgentNeverReports(t *testing.T) {
	h := newHarness(t)
	h.noBoot = true
	cfg := ec2Config()
	cfg.Runner.ReadyTimeout = config.Duration(150 * time.Millisecond)

	m, err := h.runner.Execute(context.Background(), cfg, "run-4")
	require.Error(t, err)
	assert.ErrorContains(t, err, "did not report")
	assert.ErrorContains(t, err, "no boot log was uploaded")
	assert.Equal(t, agent.StatusFailed, m.Status)
	assert.Nil(t, m.Agent)
	require.NotNil(t, m.Instance, "the worker-written failure manifest still names the machine")
	assert.Equal(t, agent.StatusFailed, h.manifest(t, "bench-results", "runs/bench/run-4/manifest.json").Status)
	assert.Empty(t, h.ec2.Alive())
}

func TestInstanceDiesMidRun(t *testing.T) {
	h := newHarness(t)
	h.noBoot = true
	cfg := ec2Config()
	run, err := h.runner.NewRun(context.Background(), cfg, "run-5")
	require.NoError(t, err)
	inst, err := h.runner.Provision(context.Background(), run)
	require.NoError(t, err)

	// the agent reported once, then the machine vanished
	a := &agent.Agent{Plan: run.Plan, Exporter: run.Exporter(), WorkDir: t.TempDir()}
	m := a.NewManifest()
	m.Status, m.Agent = agent.StatusRunning, &agent.ManifestAgent{StartedAt: time.Now()}
	require.NoError(t, a.PutManifest(context.Background(), m))
	require.NoError(t, h.ec2.TerminateInstancesForTest(inst.ID))
	// the boot script shipped its log on the way down
	require.NoError(t, run.Exporter().Put(context.Background(), run.Prefix()+"/"+BootLogKey, strings.NewReader("boot\ncurl: (22) 403 on agent download\n"), "text/plain"))

	_, err = h.runner.Watch(context.Background(), run, inst)
	require.Error(t, err)
	assert.ErrorContains(t, err, "never finished")
	assert.ErrorContains(t, err, "curl: (22) 403 on agent download", "the boot log explains why")
}

func TestWatchFailsFastOnExpiredCredentials(t *testing.T) {
	h := newHarness(t)
	h.noBoot = true
	run, err := h.runner.NewRun(context.Background(), ec2Config(), "run-exp")
	require.NoError(t, err)
	inst, err := h.runner.Provision(context.Background(), run)
	require.NoError(t, err)

	h.ec2.DescribeErr = &smithy.GenericAPIError{Code: "RequestExpired", Message: "Request has expired."}
	start := time.Now()
	_, err = h.runner.Watch(context.Background(), run, inst)
	require.Error(t, err)
	assert.Less(t, time.Since(start), 2*time.Second, "no waiting for a deadline that cannot be reached")
	assert.ErrorContains(t, err, "credentials no longer work")
	assert.True(t, IsCredentialError(err))

	h.s3.PutErr = nil
	assert.False(t, IsCredentialError(errors.New("plain")))
	assert.True(t, IsCredentialError(fmt.Errorf("wrapped: %w", &smithy.GenericAPIError{Code: "ExpiredToken"})))
}

func TestWatchGivesUpAfterBeingBlind(t *testing.T) {
	h := newHarness(t)
	h.noBoot = true
	h.useFakeClock()
	cfg := ec2Config()
	cfg.Runner.ReadyTimeout = config.Duration(time.Hour) // the blind window, not the ready timeout, must end this
	run, err := h.runner.NewRun(context.Background(), cfg, "run-blind")
	require.NoError(t, err)
	inst, err := h.runner.Provision(context.Background(), run)
	require.NoError(t, err)

	// the agent reported, then AWS became unreachable for everything
	a := &agent.Agent{Plan: run.Plan, Exporter: run.Exporter(), WorkDir: t.TempDir()}
	m := a.NewManifest()
	m.Status, m.Agent = agent.StatusRunning, &agent.ManifestAgent{StartedAt: time.Now()}
	require.NoError(t, a.PutManifest(context.Background(), m))
	h.ec2.DescribeErr = errors.New("dial tcp: i/o timeout")
	h.s3.GetErr = errors.New("dial tcp: i/o timeout")

	go func() {
		for i := 0; i < 30; i++ {
			time.Sleep(20 * time.Millisecond)
			h.advance(time.Minute)
		}
	}()
	_, err = h.runner.Watch(context.Background(), run, inst)
	require.Error(t, err)
	assert.ErrorContains(t, err, "giving up")
	assert.ErrorContains(t, err, "i/o timeout")
}

func TestProvisionFailureLeavesNothingBehind(t *testing.T) {
	h := newHarness(t)
	h.ec2.RunErr = errors.New("InsufficientInstanceCapacity")
	m, err := h.runner.Execute(context.Background(), ec2Config(), "run-6")
	require.Error(t, err)
	assert.ErrorContains(t, err, "InsufficientInstanceCapacity")
	assert.Equal(t, agent.StatusFailed, m.Status)
	assert.Nil(t, m.Instance)
	assert.NotContains(t, h.ec2.Calls, "TerminateInstances")
	assert.Equal(t, agent.StatusFailed, h.manifest(t, "bench-results", "runs/bench/run-6/manifest.json").Status, "the export location still says what happened")
}

func TestExecuteWithLocalProviderAndFSExport(t *testing.T) {
	h := newHarness(t)
	dir := t.TempDir()
	cfg := &config.RunConfig{
		Name:      "local-bench",
		Runner:    config.RunnerSpec{Name: "laptop", Provider: config.ProviderLocal},
		Steps:     []config.Step{{Name: "write", Run: "mkdir -p out && echo 42 > out/answer.txt"}},
		Artifacts: []string{"out/answer.txt"},
		Export:    config.ExportConfig{Kind: config.ExportFS, FS: &config.FSExport{Dir: dir}},
	}
	m, err := h.runner.Execute(context.Background(), cfg, "run-7")
	require.NoError(t, err)
	assert.Equal(t, agent.StatusSucceeded, m.Status)
	assert.Equal(t, "local-bench/run-7", m.Export.Prefix)
	b, err := export.FS{Dir: dir}.Get(context.Background(), "local-bench/run-7/artifacts/out/answer.txt")
	require.NoError(t, err)
	assert.Equal(t, "42\n", string(b))
	assert.Equal(t, 1, h.boots)

	list, err := h.runner.Providers[config.ProviderLocal].List(context.Background())
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, provider.StateTerminated, list[0].State)
}

func TestInvalidConfigIsRejectedBeforeProvisioning(t *testing.T) {
	h := newHarness(t)
	cfg := ec2Config()
	cfg.Timeout = config.Duration(2 * time.Hour) // exceeds the 1h retention
	_, err := h.runner.Execute(context.Background(), cfg, "run-8")
	require.Error(t, err)
	assert.ErrorContains(t, err, "retention")
	assert.Empty(t, h.ec2.Calls)

	cfg = ec2Config()
	cfg.Export = config.ExportConfig{Kind: config.ExportFS, FS: &config.FSExport{Dir: t.TempDir()}}
	_, err = h.runner.Execute(context.Background(), cfg, "run-9")
	assert.ErrorContains(t, err, "require the s3 exporter")
}

func TestAgentURL(t *testing.T) {
	h := newHarness(t)
	run, err := h.runner.NewRun(context.Background(), ec2Config(), "run-u")
	require.NoError(t, err)

	h.runner.AgentURL = ""
	_, err = h.runner.agentURL(context.Background(), run, time.Hour)
	assert.ErrorContains(t, err, "--agent-url")

	h.runner.AgentURL = "s3://tools/machine-runner-{os}-{arch}"
	f, err := h.runner.agentURL(context.Background(), run, time.Hour)
	require.NoError(t, err)
	u, err := f(context.Background(), "linux", "arm64")
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(u.URL, "https://tools.s3.fake/machine-runner-linux-arm64?"), u.URL)
	assert.Equal(t, "digest-linux-arm64", u.SHA256)

	h.runner.AgentURL = "ftp://nope"
	_, err = h.runner.agentURL(context.Background(), run, time.Hour)
	assert.Error(t, err)

	h.runner.AgentURL = "http://plain.example/agent"
	_, err = h.runner.agentURL(context.Background(), run, time.Hour)
	assert.ErrorContains(t, err, "https", "plain http is refused")
}

func TestAgentDigestIsComputedOnce(t *testing.T) {
	h := newHarness(t)
	h.runner.AgentDigest = nil
	fetches := 0
	fetch := func(context.Context) ([]byte, error) { fetches++; return []byte("agent-bytes"), nil }
	want := sha256.Sum256([]byte("agent-bytes"))
	for i := 0; i < 3; i++ {
		sum, err := h.runner.agentDigest(context.Background(), "linux", "amd64", fetch)
		require.NoError(t, err)
		assert.Equal(t, hex.EncodeToString(want[:]), sum)
	}
	assert.Equal(t, 1, fetches, "one download per platform per process")

	h.runner.MaxAgentBytes = 4
	_, err := h.runner.agentDigest(context.Background(), "linux", "arm64", fetch)
	assert.ErrorContains(t, err, "above the")
}

func TestRunnerSpecsResolvedByName(t *testing.T) {
	h := newHarness(t)
	h.runner.AllowInlineRunners = false
	spec := ec2Config().Runner
	h.runner.RunnerSpecs = map[string]*config.RunnerSpec{spec.Name: &spec}

	// a reference is resolved from the worker's specs
	cfg := ec2Config()
	cfg.Runner = config.RunnerSpec{Name: spec.Name}
	run, err := h.runner.NewRun(context.Background(), cfg, "run-ref")
	require.NoError(t, err)
	assert.Equal(t, config.ProviderEC2, run.Config.Runner.Provider)
	assert.Equal(t, spec.EC2.InstanceType, run.Config.Runner.EC2.InstanceType)

	// an unknown name is refused with the offer listed
	cfg = ec2Config()
	cfg.Runner = config.RunnerSpec{Name: "nope"}
	_, err = h.runner.NewRun(context.Background(), cfg, "run-ref2")
	assert.ErrorContains(t, err, "not one this worker offers")
	assert.ErrorContains(t, err, spec.Name)

	// an inline spec is refused unless allowed
	_, err = h.runner.NewRun(context.Background(), ec2Config(), "run-inline")
	assert.ErrorContains(t, err, "inline runner spec")
	h.runner.AllowInlineRunners = true
	_, err = h.runner.NewRun(context.Background(), ec2Config(), "run-inline")
	assert.NoError(t, err)

	// no specs at all
	h.runner.AllowInlineRunners = false
	h.runner.RunnerSpecs = nil
	cfg = ec2Config()
	cfg.Runner = config.RunnerSpec{Name: spec.Name}
	_, err = h.runner.NewRun(context.Background(), cfg, "run-ref3")
	assert.ErrorContains(t, err, "--runners-dir")
}

func TestManifestForAnotherRunIsRejected(t *testing.T) {
	h := newHarness(t)
	run, err := h.runner.NewRun(context.Background(), ec2Config(), "run-mine")
	require.NoError(t, err)
	forged := &agent.Manifest{RunID: "run-theirs", Status: agent.StatusSucceeded}
	require.NoError(t, h.runner.PutManifest(context.Background(), run, forged))
	_, err = h.runner.ReadManifest(context.Background(), run)
	assert.ErrorContains(t, err, `for run "run-theirs"`)
}

func TestManifestRedactsEnvironment(t *testing.T) {
	h := newHarness(t)
	cfg := ec2Config()
	cfg.Env = map[string]string{"DB_URL": "postgres://u:p@h/db"}
	cfg.Steps[0].Env = map[string]string{"TOKEN": "s3cr3t"}
	m, err := h.runner.Execute(context.Background(), cfg, "run-redact")
	require.NoError(t, err)
	b, _ := json.Marshal(m)
	assert.NotContains(t, string(b), "s3cr3t")
	assert.NotContains(t, string(b), "postgres://u:p@h/db")
	assert.Equal(t, config.RedactedValue, m.Config.Env["DB_URL"])
	assert.Equal(t, config.RedactedValue, m.Config.Steps[0].Env["TOKEN"])

	// the plan the instance reads keeps the real values
	plan, ok := h.s3.Get("bench-results", "runs/bench/run-redact/plan.json")
	require.True(t, ok)
	assert.Contains(t, string(plan.Body), "s3cr3t")
}

func TestFindInstances(t *testing.T) {
	h := newHarness(t)
	h.ec2.Add("i-a", h.now, map[string]string{provider.TagManaged: "true", provider.TagRunID: "run-x"})
	h.ec2.Add("i-b", h.now, map[string]string{provider.TagManaged: "true", provider.TagRunID: "run-y"})
	found, err := h.runner.FindInstances(context.Background(), config.ProviderEC2, "run-x")
	require.NoError(t, err)
	require.Len(t, found, 1)
	assert.Equal(t, "i-a", found[0].ID)
}

func TestInstanceCap(t *testing.T) {
	h := newHarness(t)
	h.mu.Lock()
	h.noBoot = true // the cap is about launching, not running
	h.mu.Unlock()
	h.runner.MaxInstances = 2
	h.ec2.Add("i-a", h.now, map[string]string{provider.TagManaged: "true", provider.TagRunID: "run-x"})
	h.ec2.Add("i-b", h.now, map[string]string{provider.TagManaged: "true", provider.TagRunID: "run-y"})

	run, err := h.runner.NewRun(context.Background(), ec2Config(), "run-cap")
	require.NoError(t, err)
	_, err = h.runner.Provision(context.Background(), run)
	require.ErrorIs(t, err, ErrTooManyInstances)
	assert.Len(t, h.ec2.Alive(), 2, "nothing was launched")

	// raising the cap lets it through; a negative cap disables it
	h.runner.MaxInstances = 3
	inst, err := h.runner.Provision(context.Background(), run)
	require.NoError(t, err)
	assert.NotEmpty(t, inst.ID)
	h.runner.MaxInstances = -1
	_, err = h.runner.Provision(context.Background(), run)
	require.NoError(t, err, "a retried provision of the same run is not a new machine")
}
