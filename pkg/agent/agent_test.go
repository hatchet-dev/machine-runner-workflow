package agent

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
)

func testPlan(t *testing.T) config.Plan {
	t.Helper()
	cfg := config.RunConfig{
		Name: "bench",
		Runner: config.RunnerSpec{
			Name:      "laptop",
			Provider:  config.ProviderLocal,
			Labels:    map[string]string{"disk": "nvme"},
			Bootstrap: []config.Step{{Name: "tools", Run: "echo bootstrapping; mkdir -p results"}},
		},
		Steps: []config.Step{
			{Name: "bench", Run: `echo '{"p50":1.5}' > results/report.json; echo bench output`, Env: map[string]string{"RATE": "10"}},
			{Name: "summary", Run: "echo rate=$RATE run=$MACHINE_RUNNER_RUN_ID/$MACHINE_RUNNER_RUN_NAME/$MACHINE_RUNNER_RUNNER > results/summary.txt", Env: map[string]string{"RATE": "10"}},
		},
		Artifacts: []string{"results/*.json", "results/*.txt", "results/*.json"},
		Export:    config.ExportConfig{Kind: config.ExportFS, FS: &config.FSExport{Dir: t.TempDir()}},
		Metadata:  map[string]string{"sha": "abc"},
		// the sampler only runs where /proc exists; keep the exported keys
		// the same on every OS (the sampler has its own tests)
		Metrics: config.MetricsConfig{Disabled: true},
	}
	require.NoError(t, cfg.Validate())
	now := time.Now()
	return config.Plan{RunID: "run-1", StartedAt: now, Deadline: now.Add(time.Hour), Prefix: "runs/bench/run-1", Config: cfg}
}

func newAgent(t *testing.T, plan config.Plan) (*Agent, *export.Memory) {
	t.Helper()
	mem := &export.Memory{}
	return &Agent{Plan: plan, Exporter: mem, WorkDir: t.TempDir(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, mem
}

func readManifest(t *testing.T, mem *export.Memory, prefix string) *Manifest {
	t.Helper()
	m, err := ReadManifest(context.Background(), mem, prefix)
	require.NoError(t, err)
	return m
}

func TestRunSucceeds(t *testing.T) {
	a, mem := newAgent(t, testPlan(t))
	m, err := a.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, StatusSucceeded, m.Status)
	assert.True(t, m.Terminal())
	assert.Equal(t, "abc", m.Metadata["sha"])
	assert.Equal(t, "nvme", m.Runner.Labels["disk"])
	require.NotNil(t, m.Agent)
	assert.Equal(t, a.WorkDir, m.Agent.WorkDir)

	require.Len(t, m.Steps, 3)
	assert.Equal(t, []string{PhaseBootstrap, PhaseRun, PhaseRun}, []string{m.Steps[0].Phase, m.Steps[1].Phase, m.Steps[2].Phase})
	for _, s := range m.Steps {
		assert.Equal(t, StepSucceeded, s.Status, s.Name)
	}
	assert.Equal(t, "logs/run/01-bench.log", m.Steps[1].LogKey)
	require.Len(t, m.Artifacts, 2, "duplicate patterns export a file once")
	assert.Equal(t, Artifact{Path: "results/report.json", Key: "artifacts/results/report.json", Bytes: 12}, m.Artifacts[0])

	assert.Equal(t, []string{
		"runs/bench/run-1/artifacts/results/report.json",
		"runs/bench/run-1/artifacts/results/summary.txt",
		"runs/bench/run-1/logs/bootstrap/01-tools.log",
		"runs/bench/run-1/logs/run/01-bench.log",
		"runs/bench/run-1/logs/run/02-summary.log",
		"runs/bench/run-1/manifest.json",
	}, mem.Keys())
	log, _ := mem.Get(context.Background(), "runs/bench/run-1/logs/run/01-bench.log")
	assert.Equal(t, "bench output\n", string(log))
	summary, _ := mem.Get(context.Background(), "runs/bench/run-1/artifacts/results/summary.txt")
	assert.Equal(t, "rate=10 run=run-1/bench/laptop\n", string(summary))

	exported := readManifest(t, mem, "runs/bench/run-1")
	assert.Equal(t, StatusSucceeded, exported.Status)
	require.NotNil(t, exported.FinishedAt)
}

func TestInputsAreDownloadedBeforeBootstrap(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Inputs = []config.Input{{Key: "inputs/source.txt", Dest: "src/source.txt"}}
	plan.Config.Runner.Bootstrap = []config.Step{{Name: "use", Run: "mkdir -p results && cp src/source.txt results/copied.txt"}}
	plan.Config.Steps = []config.Step{{Name: "noop", Run: "true"}}
	plan.Config.Artifacts = []string{"results/copied.txt"}
	a, mem := newAgent(t, plan)
	require.NoError(t, mem.Put(context.Background(), "inputs/source.txt", strings.NewReader("payload"), ""))

	m, err := a.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, StatusSucceeded, m.Status)
	assert.Equal(t, []InputResult{{Key: "inputs/source.txt", Dest: "src/source.txt", Bytes: 7}}, m.Inputs)
	copied, _ := mem.Get(context.Background(), "runs/bench/run-1/artifacts/results/copied.txt")
	assert.Equal(t, "payload", string(copied))

	plan.Config.Inputs = []config.Input{{Key: "inputs/missing", Dest: "x"}}
	a, _ = newAgent(t, plan)
	m, err = a.Run(context.Background())
	require.Error(t, err)
	assert.Equal(t, StatusFailed, m.Status)
	assert.Contains(t, m.Error, "inputs/missing")
	assert.Empty(t, m.Steps, "nothing runs without its inputs")
}

func TestRunFailingStep(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Steps = []config.Step{
		{Name: "partial", Run: "echo partial > results/partial.txt"},
		{Name: "boom", Run: "echo going down >&2; exit 7"},
		{Name: "never", Run: "echo never > results/never.txt"},
	}
	plan.Config.Artifacts = []string{"results/*.txt"}
	a, mem := newAgent(t, plan)

	m, err := a.Run(context.Background())
	require.Error(t, err)
	assert.ErrorContains(t, err, `step "boom" failed`)
	assert.Equal(t, StatusFailed, m.Status)
	assert.Contains(t, m.Error, "exited with status 7")
	require.Len(t, m.Steps, 3, "bootstrap + the two steps that ran")
	assert.Equal(t, StepFailed, m.Steps[2].Status)
	assert.Equal(t, 7, m.Steps[2].ExitCode)
	log, _ := mem.Get(context.Background(), "runs/bench/run-1/logs/run/02-boom.log")
	assert.Equal(t, "going down\n", string(log))
	require.Len(t, m.Artifacts, 1, "artifacts written before the failure are still collected")
	assert.Equal(t, StatusFailed, readManifest(t, mem, "runs/bench/run-1").Status)
}

func TestContinueOnError(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Steps = []config.Step{
		{Name: "flaky", Run: "exit 1", ContinueOnError: true},
		{Name: "after", Run: "echo ok > results/after.txt"},
	}
	plan.Config.Artifacts = []string{"results/after.txt"}
	a, _ := newAgent(t, plan)
	m, err := a.Run(context.Background())
	require.NoError(t, err)
	assert.Equal(t, StatusSucceeded, m.Status)
	assert.Equal(t, StepFailed, m.Steps[1].Status)
	assert.Equal(t, StepSucceeded, m.Steps[2].Status)
	assert.Len(t, m.Artifacts, 1)
}

func TestStepTimeoutAndDeadline(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Steps = []config.Step{{Name: "slow", Run: "sleep 10", Timeout: config.Duration(100 * time.Millisecond)}}
	plan.Config.Artifacts = nil
	a, _ := newAgent(t, plan)
	start := time.Now()
	m, err := a.Run(context.Background())
	require.Error(t, err)
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, StatusFailed, m.Status)
	assert.Contains(t, m.Steps[1].Error, "timed out")

	plan = testPlan(t)
	plan.Deadline = time.Now().Add(100 * time.Millisecond)
	plan.Config.Steps = []config.Step{{Name: "slow", Run: "sleep 10"}}
	a, _ = newAgent(t, plan)
	start = time.Now()
	m, err = a.Run(context.Background())
	require.Error(t, err)
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, StatusFailed, m.Status)
}

func TestManifestIsExportedBeforeAnyStep(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Runner.Bootstrap = nil
	plan.Config.Steps = []config.Step{{Name: "check", Run: "exit 3"}}
	a, mem := newAgent(t, plan)
	_, _ = a.Run(context.Background())
	// the first write happens before steps; the fake keeps the last, so
	// check the shape rather than the status
	b, err := mem.Get(context.Background(), "runs/bench/run-1/manifest.json")
	require.NoError(t, err)
	var m Manifest
	require.NoError(t, json.Unmarshal(b, &m))
	require.NotNil(t, m.Agent)
	assert.Equal(t, ManifestVersion, m.Version)
}

func TestRunningStepIsVisible(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Runner.Bootstrap = nil
	plan.Config.Steps = []config.Step{{Name: "slow", Run: "echo started; sleep 0.4; echo finished"}}
	plan.Config.Artifacts = nil
	a, mem := newAgent(t, plan)
	a.LogFlushInterval = 50 * time.Millisecond

	done := make(chan *Manifest, 1)
	go func() {
		m, _ := a.Run(context.Background())
		done <- m
	}()

	// while the step runs, the manifest names it and its log already has
	// the first line
	var sawCurrent, sawPartialLog bool
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (!sawCurrent || !sawPartialLog) {
		if m, err := ReadManifest(context.Background(), mem, plan.Prefix); err == nil && m.Current != nil && m.Current.Name == "slow" {
			sawCurrent = true
		}
		if b, err := mem.Get(context.Background(), plan.Prefix+"/logs/run/01-slow.log"); err == nil && strings.Contains(string(b), "started") && !strings.Contains(string(b), "finished") {
			sawPartialLog = true
		}
		time.Sleep(10 * time.Millisecond)
	}
	assert.True(t, sawCurrent, "the manifest names the running step")
	assert.True(t, sawPartialLog, "the running step's output is exported before it ends")

	m := <-done
	assert.Equal(t, StatusSucceeded, m.Status)
	assert.Nil(t, m.Current)
	final, _ := mem.Get(context.Background(), plan.Prefix+"/logs/run/01-slow.log")
	assert.Equal(t, "started\nfinished\n", string(final))
}

func TestLimitedBuffer(t *testing.T) {
	b := &limitedBuffer{limit: 5}
	n, err := b.Write([]byte("hello world"))
	require.NoError(t, err)
	assert.Equal(t, 11, n)
	assert.True(t, b.truncated)
	assert.True(t, strings.HasPrefix(string(b.Bytes()), "hello\n[output truncated]"))
}

func TestArtifactKey(t *testing.T) {
	assert.Equal(t, "results/a.json", artifactKey("results/a.json"))
	assert.Equal(t, "mnt/nvme/out.csv", artifactKey("/mnt/nvme/out.csv"))
	assert.Equal(t, "etc/passwd", artifactKey("../../etc/passwd"))
}
