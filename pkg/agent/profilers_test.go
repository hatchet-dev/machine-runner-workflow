package agent

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
	_ "github.com/hatchet-dev/machine-runner-workflow/pkg/profiler/pprof"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fakePprofServer(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/goroutine") && r.URL.Query().Get("debug") == "1":
			fmt.Fprintln(w, "goroutine profile: total 7")
		case strings.HasSuffix(r.URL.Path, "/goroutine"):
			fmt.Fprintln(w, "goroutine 1 [running]:")
		default:
			fmt.Fprint(w, "bytes")
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestProfilersRunWholeRunAndPerStep(t *testing.T) {
	srv := fakePprofServer(t)
	plan := testPlan(t)
	plan.Config.Metrics.Disabled = true
	plan.Config.Profilers = []config.ProfilerSpec{
		{Tool: "pprof", Config: map[string]any{"url": srv.URL, "interval": "1h", "profiles": []string{"heap"}}},
		{Tool: "pprof", Steps: []string{"summary"}, Config: map[string]any{"url": srv.URL, "interval": "1h", "profiles": []string{"goroutine"}, "finalGoroutineDump": false}},
		{Tool: "nope"},
	}
	require.NoError(t, plan.Config.Validate())
	a, mem := newAgent(t, plan)

	m, err := a.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, m.Profilers, 3)

	byIdx := map[int]profiler.Summary{}
	for i, s := range m.Profilers {
		byIdx[i] = s
	}
	// the unknown tool is recorded first (at set creation), then the two pprof runs stop
	// in order: the step-scoped one when "summary" ends, the whole-run one at the end
	assert.Equal(t, "nope", m.Profilers[0].Tool)
	assert.Equal(t, profiler.StatusFailed, m.Profilers[0].Status)
	assert.Contains(t, m.Profilers[0].Error, "unknown profiler")

	scoped := m.Profilers[1]
	assert.Equal(t, profiler.StatusOK, scoped.Status, scoped.Error)
	assert.Equal(t, []string{"summary"}, scoped.Details["steps"])
	assert.Equal(t, "profiles/pprof/summary", scoped.Details["prefix"])
	assert.Equal(t, 1, scoped.Samples)
	require.Len(t, scoped.Files, 1)
	assert.True(t, strings.HasPrefix(scoped.Files[0], "profiles/pprof/summary/") && strings.HasSuffix(scoped.Files[0], "-goroutine.pb.gz"), scoped.Files[0])
	// it ran only during the summary step
	var summaryStep StepResult
	for _, st := range m.Steps {
		if st.Name == "summary" {
			summaryStep = st
		}
	}
	assert.False(t, scoped.StartedAt.Before(summaryStep.StartedAt.Add(-time.Second)))
	assert.False(t, scoped.FinishedAt.After(summaryStep.FinishedAt.Add(time.Second)))

	whole := m.Profilers[2]
	assert.Equal(t, profiler.StatusOK, whole.Status, whole.Error)
	assert.Equal(t, 2, whole.Samples, "one scrape at start plus the final goroutine dump")
	assert.Contains(t, whole.Files, "profiles/pprof/goroutines-final.txt")
	for _, f := range whole.Files {
		_, err := mem.Get(context.Background(), plan.Prefix+"/"+f)
		assert.NoError(t, err, f)
	}
	b, err := mem.Get(context.Background(), plan.Prefix+"/profiles/pprof/summary/goroutines.csv")
	require.NoError(t, err)
	assert.Contains(t, string(b), ",run/summary,7\n", "samples carry the step in progress")
	b, err = mem.Get(context.Background(), plan.Prefix+"/profiles/pprof/goroutines.csv")
	require.NoError(t, err)
	// the first sample races the first step, so its step column is "" or run/bench
	assert.Regexp(t, `^ts,step,goroutines\n[^,]+,(run/bench)?,7\n`, string(b))

	// the exported manifest has the summaries too
	exported := readManifest(t, mem, plan.Prefix)
	assert.Len(t, exported.Profilers, 3)
}

func TestProcstatsEntryOverridesMetrics(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Metrics = config.MetricsConfig{Interval: config.Duration(5 * time.Second)}
	plan.Config.Profilers = []config.ProfilerSpec{{Tool: ProcstatsTool, Config: map[string]any{"interval": "2s", "minCpuPercent": 1.5}}}
	require.NoError(t, plan.Config.Validate())
	a, _ := newAgent(t, plan)
	cfg, err := a.metricsConfig()
	require.NoError(t, err)
	assert.Equal(t, 2*time.Second, cfg.Interval.Duration())
	assert.Equal(t, 1.5, cfg.MinCPUPercent)
	assert.Equal(t, int64(16<<20), cfg.MinRSSBytes, "unset keys keep the metrics defaults")

	plan.Config.Profilers[0].Config = map[string]any{"bogus": true}
	require.ErrorContains(t, ValidateProfilers(&plan.Config), "unknown field")
}

func TestValidateProfilersChecksToolConfigs(t *testing.T) {
	cfg := testPlan(t).Config
	cfg.Profilers = []config.ProfilerSpec{{Tool: "pprof", Config: map[string]any{"url": "http://localhost:6060"}}}
	require.NoError(t, cfg.Validate())
	require.NoError(t, ValidateProfilers(&cfg))

	cfg.Profilers = []config.ProfilerSpec{{Tool: "pprof"}}
	require.ErrorContains(t, ValidateProfilers(&cfg), "url is required")

	cfg.Profilers = []config.ProfilerSpec{{Tool: "pprof", Steps: []string{"missing"}, Config: map[string]any{"url": "http://localhost:6060"}}}
	require.ErrorContains(t, cfg.Validate(), `no run step named "missing"`)
}
