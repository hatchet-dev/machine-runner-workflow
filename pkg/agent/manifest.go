package agent

import (
	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

// ManifestVersion is bumped when the manifest layout changes incompatibly.
const ManifestVersion = 1

// Run statuses recorded in the manifest.
const (
	StatusProvisioning = "provisioning"
	StatusRunning      = "running"
	StatusSucceeded    = "succeeded"
	StatusFailed       = "failed"
)

// Phases a step can belong to.
const (
	PhaseReady     = "ready"
	PhaseBootstrap = "bootstrap"
	PhaseRun       = "run"
)

// Step statuses.
const (
	StepSucceeded = "succeeded"
	StepFailed    = "failed"
	StepSkipped   = "skipped"
)

// Manifest is the record of one run, exported as manifest.json next to the
// step logs and artifacts. The agent on the instance rewrites it as the run
// progresses; the worker reads it to follow the run and writes it one last
// time if the instance never finished.
type Manifest struct {
	Version int    `json:"version"`
	RunID   string `json:"runId"`
	Name    string `json:"name"`
	// Status is one of the Status* constants.
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`

	Runner ManifestRunner `json:"runner"`
	// Instance is filled in by the worker, which is the only side that
	// knows it.
	Instance *provider.Instance `json:"instance,omitempty"`
	// Agent is filled in by the agent when it starts on the instance.
	Agent *ManifestAgent `json:"agent,omitempty"`

	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt *time.Time `json:"finishedAt,omitempty"`
	// Deadline is when the run's timeout expires on the instance.
	Deadline time.Time `json:"deadline"`

	Inputs []InputResult `json:"inputs,omitempty"`
	Steps  []StepResult  `json:"steps"`
	// Current is the step running right now, while the run is running.
	Current   *CurrentStep `json:"current,omitempty"`
	Artifacts []Artifact   `json:"artifacts"`
	// Metrics describes the utilization timeseries exported under metrics/.
	Metrics *MetricsSummary `json:"metrics,omitempty"`
	// Profilers is one summary per profiling tool run (a step-scoped tool
	// reports once per step).
	Profilers []profiler.Summary `json:"profilers,omitempty"`

	Metadata map[string]string `json:"metadata,omitempty"`
	Export   ManifestExport    `json:"export"`
	// Config is the run config the run was triggered with, after defaults.
	Config config.RunConfig `json:"config"`
}

// ManifestAgent records the agent's view of the machine.
type ManifestAgent struct {
	StartedAt time.Time `json:"startedAt"`
	WorkDir   string    `json:"workDir"`
	Hostname  string    `json:"hostname,omitempty"`
}

// ManifestRunner summarizes the runner spec.
type ManifestRunner struct {
	Name     string            `json:"name"`
	Provider string            `json:"provider"`
	Labels   map[string]string `json:"labels,omitempty"`
}

// ManifestExport says where the run's objects went.
type ManifestExport struct {
	Kind string `json:"kind"`
	// Prefix is the key prefix every object of the run shares.
	Prefix string `json:"prefix"`
	// Location is the human-readable address of the prefix.
	Location string `json:"location"`
}

// MetricsSummary describes the resource-utilization sampling of a run.
type MetricsSummary struct {
	Enabled bool `json:"enabled"`
	// Reason says why sampling is off (not Linux, disabled by config).
	Reason   string `json:"reason,omitempty"`
	Interval string `json:"interval,omitempty"`
	Samples  int    `json:"samples"`
	// Files are the exported CSV keys, relative to the run prefix.
	Files []string `json:"files,omitempty"`
}

// CurrentStep names the step in progress; its log is re-exported while it
// runs, so LogKey can be read before the step ends.
type CurrentStep struct {
	Phase     string    `json:"phase"`
	Name      string    `json:"name"`
	StartedAt time.Time `json:"startedAt"`
	LogKey    string    `json:"logKey"`
}

// InputResult records one downloaded input.
type InputResult struct {
	Key   string `json:"key"`
	Dest  string `json:"dest"`
	Bytes int64  `json:"bytes"`
}

// StepResult records one executed step.
type StepResult struct {
	Phase      string    `json:"phase"`
	Name       string    `json:"name"`
	Status     string    `json:"status"`
	StartedAt  time.Time `json:"startedAt"`
	FinishedAt time.Time `json:"finishedAt"`
	DurationMS int64     `json:"durationMs"`
	ExitCode   int       `json:"exitCode"`
	Error      string    `json:"error,omitempty"`
	// LogKey is the exported log's key, relative to the run prefix.
	LogKey string `json:"logKey,omitempty"`
	// Truncated is set when the captured log exceeded the size limit.
	Truncated bool `json:"truncated,omitempty"`
}

// Artifact records one exported artifact file.
type Artifact struct {
	// Path is the file's path on the instance, as matched.
	Path string `json:"path"`
	// Key is the exported object's key, relative to the run prefix.
	Key   string `json:"key"`
	Bytes int64  `json:"bytes"`
}

// Terminal reports whether the run has finished, one way or the other.
func (m *Manifest) Terminal() bool {
	return m.Status == StatusSucceeded || m.Status == StatusFailed
}

// Duration is how long the run took so far, or in total once finished.
func (m *Manifest) Duration(now time.Time) time.Duration {
	if m.FinishedAt != nil {
		return m.FinishedAt.Sub(m.StartedAt)
	}
	return now.Sub(m.StartedAt)
}
