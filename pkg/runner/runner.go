// Package runner is the worker side of a benchmark run: it provisions a
// machine that boots straight into the plan, watches the manifest the
// machine's agent exports until the run ends, and terminates the machine.
// It never connects to the instance. The workflows package maps each phase
// here to a Hatchet task; Execute strings them together for local use and
// tests.
package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/agent"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

// PlanKey is the plan's key relative to the run prefix.
const PlanKey = "plan.json"

// BootLogKey is where the instance's boot script uploads its log, relative
// to the run prefix.
const BootLogKey = "logs/boot.log"

// MaxBlind is how long Watch tolerates seeing neither the manifest nor the
// instance (network trouble, throttling) before giving up. Credential
// errors give up at once: nothing recovers from those without a restart.
const MaxBlind = 10 * time.Minute

// ExporterFactory builds the exporter a run config asks for.
type ExporterFactory func(ctx context.Context, cfg config.ExportConfig) (export.Exporter, error)

// Runner holds the providers and exporter factory every run uses.
type Runner struct {
	Providers provider.Registry
	Exporters ExporterFactory
	// AgentURL is where a booting instance downloads the agent binary: an
	// https URL, or s3://bucket/key which is presigned per run. "{os}" and
	// "{arch}" are replaced (linux, amd64 / arm64). Required for cloud
	// providers.
	AgentURL string
	// RunnerSpecs are the operator's runner specs by name. A run config that
	// names its runner (`"runner": {"name": "..."}`) is resolved here; this
	// is how the worker keeps control of which machines a caller can ask
	// for.
	RunnerSpecs map[string]*config.RunnerSpec
	// AllowInlineRunners lets a run config carry a complete runner spec of
	// its own (an ec2 block in the workflow input). Off by default: a caller
	// would otherwise choose the region, instance type, AMI, network and IAM
	// role, and run as root with that role.
	AllowInlineRunners bool
	// AgentDigest overrides how the agent binary's SHA-256 is obtained for
	// a platform (tests, or a deployment that publishes checksums). By
	// default the worker downloads the binary once per platform and hashes
	// it.
	AgentDigest func(ctx context.Context, os, arch string) (string, error)
	// MaxAgentBytes bounds the agent download when computing its digest.
	MaxAgentBytes int64
	// MaxInstances caps how many managed instances may be alive across all
	// providers when a new one is provisioned; 0 means DefaultMaxInstances.
	// It bounds cost and blast radius whatever the callers ask for.
	MaxInstances int
	Logger       *slog.Logger
	// Now is the clock; defaults to time.Now.
	Now func() time.Time
	// PollInterval is how often the instance and the manifest are checked.
	PollInterval time.Duration
	// HeartbeatInterval is how often Watch logs progress when nothing has
	// changed. Defaults to a minute.
	HeartbeatInterval time.Duration

	digestMu sync.Mutex
	digests  map[string]string
}

// DefaultMaxAgentBytes is the default MaxAgentBytes.
const DefaultMaxAgentBytes = 256 << 20

// DefaultMaxInstances is the default MaxInstances.
const DefaultMaxInstances = 10

// ErrTooManyInstances is returned by Provision when the instance cap is
// reached; the workflow's retries turn it into a wait.
var ErrTooManyInstances = errors.New("instance cap reached")

// New returns a runner with defaults filled in.
func New(providers provider.Registry, exporters ExporterFactory) *Runner {
	return &Runner{
		Providers:    providers,
		Exporters:    exporters,
		Logger:       slog.Default(),
		Now:          time.Now,
		PollInterval: 5 * time.Second,
	}
}

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Runner) logger() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}
	return slog.Default()
}

// Run is the per-run context the phases share: the validated config, the
// plan the instance executes, the exporter and the provider.
type Run struct {
	ID     string
	Config *config.RunConfig
	Plan   config.Plan
	// Log, when set, receives one line per notable event in addition to the
	// runner's logger (the Hatchet workflow forwards it to the run's log).
	Log func(msg string)

	exporter export.Exporter
	provider provider.Provider
	logger   *slog.Logger
}

// NewRun validates cfg (filling in defaults), builds the run's exporter and
// its plan, with the run starting now.
func (r *Runner) NewRun(ctx context.Context, cfg *config.RunConfig, runID string) (*Run, error) {
	return r.NewRunAt(ctx, cfg, runID, r.now())
}

// NewRunAt is NewRun for a run that started at startedAt, so a later
// workflow task reconstructs the same plan (prefix, deadline) as the one
// that provisioned.
func (r *Runner) NewRunAt(ctx context.Context, cfg *config.RunConfig, runID string, startedAt time.Time) (*Run, error) {
	if runID == "" {
		return nil, errors.New("run id is required")
	}
	if err := r.resolveRunner(cfg); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid run config: %w", err)
	}
	if err := agent.ValidateProfilers(cfg); err != nil {
		return nil, fmt.Errorf("invalid run config: %w", err)
	}
	p, err := r.Providers.Get(cfg.Runner.Provider)
	if err != nil {
		return nil, err
	}
	if r.Exporters == nil {
		return nil, errors.New("runner has no exporter factory")
	}
	exp, err := r.Exporters(ctx, cfg.Export)
	if err != nil {
		return nil, fmt.Errorf("building exporter: %w", err)
	}
	var prefix string
	if cfg.Export.Kind == config.ExportS3 {
		prefix = export.RunPrefix(cfg.Export.S3.Prefix, cfg.Name, runID)
	} else {
		prefix = export.RunPrefix("", cfg.Name, runID)
	}
	return &Run{
		ID:     runID,
		Config: cfg,
		Plan: config.Plan{
			RunID:     runID,
			StartedAt: startedAt,
			Deadline:  startedAt.Add(cfg.EffectiveTimeout()),
			Prefix:    prefix,
			Config:    *cfg,
		},
		exporter: exp,
		provider: p,
		logger:   r.logger().With("run", runID, "name", cfg.Name),
	}, nil
}

// ResolveRunner replaces a by-name runner reference with the operator's
// spec, and rejects inline specs unless the runner allows them. A config
// whose runner has a provider is inline; one with only a name is a
// reference. NewRun calls it; the workflow's failure handler calls it
// first to learn the provider.
func (r *Runner) ResolveRunner(cfg *config.RunConfig) error {
	return r.resolveRunner(cfg)
}

func (r *Runner) resolveRunner(cfg *config.RunConfig) error {
	name := strings.TrimSpace(cfg.Runner.Name)
	if cfg.Runner.Provider == "" {
		if name == "" {
			return errors.New("invalid run config: runner.name is required")
		}
		spec, ok := r.RunnerSpecs[name]
		if !ok {
			if len(r.RunnerSpecs) == 0 {
				return fmt.Errorf("runner %q: this worker has no runner specs (start it with --runners-dir)", name)
			}
			return fmt.Errorf("runner %q is not one this worker offers (have: %s)", name, strings.Join(specNames(r.RunnerSpecs), ", "))
		}
		copySpec := *spec
		cfg.ApplyRunner(copySpec)
		return nil
	}
	if !r.AllowInlineRunners {
		return fmt.Errorf("run config carries an inline runner spec (%q, provider %s); this worker only accepts runners by name from its own specs (or start it with --allow-inline-runners)", name, cfg.Runner.Provider)
	}
	return nil
}

func specNames(specs map[string]*config.RunnerSpec) []string {
	names := make([]string, 0, len(specs))
	for n := range specs {
		names = append(names, n)
	}
	for i := 1; i < len(names); i++ {
		for j := i; j > 0 && names[j] < names[j-1]; j-- {
			names[j], names[j-1] = names[j-1], names[j]
		}
	}
	return names
}

// Prefix is the key prefix the run's objects are exported under.
func (run *Run) Prefix() string { return run.Plan.Prefix }

// Exporter is the run's exporter.
func (run *Run) Exporter() export.Exporter { return run.exporter }

// Provider is the run's provider.
func (run *Run) Provider() provider.Provider { return run.provider }

// ManifestLocation is the human-readable address of the run's manifest.
func (run *Run) ManifestLocation() string {
	return run.exporter.Location(run.Plan.Prefix + "/" + agent.ManifestKey)
}

func (run *Run) logf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	run.logger.Info(msg)
	if run.Log != nil {
		run.Log(msg)
	}
}

// ReadManifest reads the manifest the agent exported, or ErrNotFound. A
// manifest for another run id under this run's prefix is rejected: the
// worker never acts on a status it cannot attribute to its own run.
func (r *Runner) ReadManifest(ctx context.Context, run *Run) (*agent.Manifest, error) {
	m, err := agent.ReadManifest(ctx, run.exporter, run.Plan.Prefix)
	if err != nil {
		return nil, err
	}
	if m.RunID != run.ID {
		return nil, fmt.Errorf("manifest at %s is for run %q, not %q", run.ManifestLocation(), m.RunID, run.ID)
	}
	return m, nil
}

// PutManifest exports a manifest the worker wrote, for runs whose instance
// never reported or never finished.
func (r *Runner) PutManifest(ctx context.Context, run *Run, m *agent.Manifest) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return run.exporter.Put(ctx, run.Plan.Prefix+"/"+agent.ManifestKey, bytes.NewReader(b), "application/json")
}

// NewManifest starts a worker-side manifest for the run, for the failure
// paths where the agent left none.
func (r *Runner) NewManifest(run *Run) *agent.Manifest {
	a := &agent.Agent{Plan: run.Plan, Exporter: run.exporter}
	return a.NewManifest()
}

// Provision exports the plan, makes it and the agent fetchable by the
// booting machine, and creates the instance. Its expiry is the runner's
// retention from now; the run's own timeout is validated to fit inside it.
func (r *Runner) Provision(ctx context.Context, run *Run) (*provider.Instance, error) {
	if err := r.checkInstanceCap(ctx, run); err != nil {
		return nil, err
	}
	planJSON, err := json.MarshalIndent(run.Plan, "", "  ")
	if err != nil {
		return nil, err
	}
	planKey := run.Plan.Prefix + "/" + PlanKey
	planSum := sha256.Sum256(planJSON)
	if err := run.exporter.Put(ctx, planKey, bytes.NewReader(planJSON), "application/json"); err != nil {
		// an export that does not work is found out now, before paying for
		// a machine
		return nil, fmt.Errorf("exporting plan: %w", err)
	}

	req := provider.ProvisionRequest{
		RunID:      run.ID,
		RunName:    run.Config.Name,
		Runner:     run.Config.Runner,
		ExpiresAt:  r.now().Add(run.Config.Runner.Retention.Duration()),
		Plan:       run.Plan,
		PlanSHA256: hex.EncodeToString(planSum[:]),
	}
	if run.Config.Runner.Provider != config.ProviderLocal {
		// the URLs only have to outlive boot, plus whatever time a retried
		// provision may add
		ttl := run.Config.Runner.ReadyTimeout.Duration() + 30*time.Minute
		if req.PlanURL, err = r.presign(ctx, run.exporter, planKey, ttl); err != nil {
			return nil, fmt.Errorf("plan URL: %w", err)
		}
		if req.AgentURL, err = r.agentURL(ctx, run, ttl); err != nil {
			return nil, err
		}
		// the boot log is uploaded when the machine powers off, which may be
		// at the end of the run
		if ps, ok := run.exporter.(export.Presigner); ok {
			if req.BootLogURL, err = ps.PresignPut(ctx, run.Plan.Prefix+"/"+BootLogKey, run.Config.Runner.Retention.Duration()+30*time.Minute); err != nil {
				return nil, fmt.Errorf("boot log URL: %w", err)
			}
		}
	}

	run.logf("provisioning %s runner %q (expires %s, plan at %s)", run.Config.Runner.Provider, run.Config.Runner.Name, req.ExpiresAt.UTC().Format(time.RFC3339), run.exporter.Location(planKey))
	inst, err := run.provider.Provision(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("provisioning: %w", err)
	}
	run.logf("provisioned instance %s (%s)", inst.ID, inst.State)
	return inst, nil
}

// checkInstanceCap refuses to provision when MaxInstances managed instances
// are already alive. An instance of this very run (a retried provision)
// does not count: the provider returns it instead of launching another.
func (r *Runner) checkInstanceCap(ctx context.Context, run *Run) error {
	max := r.MaxInstances
	if max == 0 {
		max = DefaultMaxInstances
	}
	if max < 0 {
		return nil
	}
	alive := 0
	for _, kind := range r.Providers.Kinds() {
		p, err := r.Providers.Get(kind)
		if err != nil {
			continue
		}
		instances, err := p.List(ctx)
		if err != nil {
			return fmt.Errorf("counting %s instances before provisioning: %w", kind, err)
		}
		for _, inst := range instances {
			if inst.State.Alive() && inst.RunID() != run.ID {
				alive++
			}
		}
	}
	if alive >= max {
		return fmt.Errorf("%w: %d managed instance(s) alive, cap is %d (--max-instances)", ErrTooManyInstances, alive, max)
	}
	return nil
}

func (r *Runner) presign(ctx context.Context, exp export.Exporter, key string, ttl time.Duration) (string, error) {
	ps, ok := exp.(export.Presigner)
	if !ok {
		return "", fmt.Errorf("the %s exporter cannot presign URLs; cloud runners need the s3 exporter", exp.Kind())
	}
	return ps.PresignGet(ctx, key, ttl)
}

// agentURL turns Runner.AgentURL into a per-platform lookup for the run.
// "{os}" and "{arch}" are substituted; an s3:// URL is then presigned
// through an exporter for its bucket (same region as the export bucket).
// The template is checked now so a bad one fails before a machine exists.
func (r *Runner) agentURL(ctx context.Context, run *Run, ttl time.Duration) (provider.AgentURLFunc, error) {
	u := strings.TrimSpace(r.AgentURL)
	switch {
	case u == "":
		return nil, errors.New("no agent URL configured: set --agent-url to where instances download the machine-runner binary")
	case strings.HasPrefix(u, "https://"):
		return func(ctx context.Context, os, arch string) (provider.AgentBinary, error) {
			url := substitutePlatform(u, os, arch)
			sum, err := r.agentDigest(ctx, os, arch, func(ctx context.Context) ([]byte, error) { return r.fetchHTTP(ctx, url) })
			if err != nil {
				return provider.AgentBinary{}, err
			}
			return provider.AgentBinary{URL: url, SHA256: sum}, nil
		}, nil
	case strings.HasPrefix(u, "http://"):
		// a plain-http download is replaceable on the wire; the digest check
		// would still catch it, but there is no reason to allow it
		return nil, fmt.Errorf("agent URL %q: use https:// or s3://", u)
	case strings.HasPrefix(u, "s3://"):
		bucket, key, ok := strings.Cut(strings.TrimPrefix(u, "s3://"), "/")
		if !ok || bucket == "" || key == "" {
			return nil, fmt.Errorf("agent URL %q: want s3://bucket/key", u)
		}
		region := ""
		if run.Config.Export.S3 != nil {
			region = run.Config.Export.S3.Region
		}
		exp, err := r.Exporters(ctx, config.ExportConfig{Kind: config.ExportS3, S3: &config.S3Export{Bucket: bucket, Region: region}})
		if err != nil {
			return nil, fmt.Errorf("agent URL %q: %w", u, err)
		}
		if _, ok := exp.(export.Presigner); !ok {
			return nil, fmt.Errorf("agent URL %q: the exporter cannot presign", u)
		}
		return func(ctx context.Context, os, arch string) (provider.AgentBinary, error) {
			k := substitutePlatform(key, os, arch)
			sum, err := r.agentDigest(ctx, os, arch, func(ctx context.Context) ([]byte, error) { return exp.Get(ctx, k) })
			if err != nil {
				return provider.AgentBinary{}, fmt.Errorf("agent s3://%s/%s: %w", bucket, k, err)
			}
			url, err := r.presign(ctx, exp, k, ttl)
			if err != nil {
				return provider.AgentBinary{}, err
			}
			return provider.AgentBinary{URL: url, SHA256: sum}, nil
		}, nil
	default:
		return nil, fmt.Errorf("agent URL %q: want https://... or s3://bucket/key", u)
	}
}

func substitutePlatform(s, os, arch string) string {
	return strings.NewReplacer("{os}", os, "{arch}", arch).Replace(s)
}

// agentDigest returns the hex SHA-256 of the agent binary for a platform,
// through AgentDigest when set, otherwise by fetching the binary once (per
// process and platform) and hashing it. The digest goes into the boot
// script so the instance refuses a binary that differs from the one the
// worker saw.
func (r *Runner) agentDigest(ctx context.Context, os, arch string, fetch func(context.Context) ([]byte, error)) (string, error) {
	if r.AgentDigest != nil {
		return r.AgentDigest(ctx, os, arch)
	}
	k := os + "/" + arch
	r.digestMu.Lock()
	defer r.digestMu.Unlock()
	if sum, ok := r.digests[k]; ok {
		return sum, nil
	}
	b, err := fetch(ctx)
	if err != nil {
		return "", fmt.Errorf("computing the agent digest for %s: %w", k, err)
	}
	if max := r.maxAgentBytes(); int64(len(b)) > max {
		return "", fmt.Errorf("agent binary for %s is %d bytes, above the %d byte limit", k, len(b), max)
	}
	sum := sha256.Sum256(b)
	if r.digests == nil {
		r.digests = map[string]string{}
	}
	r.digests[k] = hex.EncodeToString(sum[:])
	return r.digests[k], nil
}

func (r *Runner) maxAgentBytes() int64 {
	if r.MaxAgentBytes > 0 {
		return r.MaxAgentBytes
	}
	return DefaultMaxAgentBytes
}

// fetchHTTP downloads url, bounded by MaxAgentBytes.
func (r *Runner) fetchHTTP(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: %s", url, res.Status)
	}
	max := r.maxAgentBytes()
	b, err := io.ReadAll(io.LimitReader(res.Body, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, fmt.Errorf("GET %s: body exceeds %d bytes", url, max)
	}
	return b, nil
}

// Watch follows the run until the agent's manifest reaches a terminal
// status or something goes wrong: the instance disappears first, the agent
// never reports within the runner's readyTimeout, or the plan's deadline
// passes. It returns the last manifest it read, if any, alongside the
// error.
func (r *Runner) Watch(ctx context.Context, run *Run, inst *provider.Instance) (*agent.Manifest, error) {
	interval := r.PollInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	heartbeat := r.HeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = time.Minute
	}
	readyBy := r.now().Add(run.Config.Runner.ReadyTimeout.Duration())
	lastLog := r.now()

	var (
		last       *agent.Manifest
		reported   bool
		lastStatus string
		// blindSince is when the worker last saw either the manifest or
		// the instance; zero while it can see at least one
		blindSince time.Time
		lastErr    error
	)
	run.logf("watching %s for instance %s", run.ManifestLocation(), inst.ID)
	for {
		sawSomething := false
		m, err := r.ReadManifest(ctx, run)
		switch {
		case err == nil:
			sawSomething = true
			last = m
			if m.Agent != nil && !reported {
				reported = true
				run.logf("agent reported from instance %s (work dir %s)", inst.ID, m.Agent.WorkDir)
			}
			progress := fmt.Sprintf("%s/%d", m.Status, len(m.Steps))
			if progress != lastStatus || r.now().Sub(lastLog) >= heartbeat {
				lastStatus = progress
				lastLog = r.now()
				run.logf("run is %s: %s", m.Status, describeProgress(m, r.now()))
			}
			if m.Terminal() {
				return m, nil
			}
		case errors.Is(err, export.ErrNotFound):
			sawSomething = true
		case IsCredentialError(err):
			return last, fmt.Errorf("the worker's AWS credentials no longer work; restart it with fresh ones to resume watching run %s: %w", run.ID, err)
		default:
			lastErr = err
			run.logf("reading manifest: %v", err)
		}

		fresh, err := run.provider.Describe(ctx, inst.ID)
		if err == nil {
			sawSomething = true
			*inst = *fresh
			if !fresh.State.Alive() {
				// the machine powers off right after the agent's last
				// write; give that write a moment to land
				if m, err := r.ReadManifest(ctx, run); err == nil && m.Terminal() {
					return m, nil
				}
				return last, fmt.Errorf("instance %s is %s but the run never finished%s", inst.ID, fresh.State, r.bootLogTail(ctx, run))
			}
		} else if IsCredentialError(err) {
			return last, fmt.Errorf("the worker's AWS credentials no longer work; restart it with fresh ones to resume watching run %s: %w", run.ID, err)
		} else if !errors.Is(err, provider.ErrNotFound) {
			lastErr = err
			run.logf("describing instance %s: %v", inst.ID, err)
		} else {
			sawSomething = true
		}

		now := r.now()
		if sawSomething {
			blindSince = time.Time{}
		} else {
			if blindSince.IsZero() {
				blindSince = now
			}
			if now.Sub(blindSince) >= MaxBlind {
				return last, fmt.Errorf("neither the manifest nor instance %s could be read for %s; giving up: %w", inst.ID, MaxBlind, lastErr)
			}
		}
		if !reported && now.After(readyBy) {
			return last, fmt.Errorf("the agent on instance %s did not report within %s of provisioning%s", inst.ID, run.Config.Runner.ReadyTimeout, r.bootLogTail(ctx, run))
		}
		if now.After(run.Plan.Deadline) {
			return last, fmt.Errorf("run timed out after %s", run.Config.EffectiveTimeout())
		}

		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(interval):
		}
	}
}

// describeProgress summarizes a manifest for a log line.
func describeProgress(m *agent.Manifest, now time.Time) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d step(s) done", len(m.Steps))
	if n := len(m.Steps); n > 0 {
		last := m.Steps[n-1]
		fmt.Fprintf(&b, ", last %q %s in %s", last.Name, last.Status, (time.Duration(last.DurationMS) * time.Millisecond).Round(time.Second))
	}
	if c := m.Current; c != nil {
		fmt.Fprintf(&b, "; %s step %q running for %s (log at %s)", c.Phase, c.Name, now.Sub(c.StartedAt).Round(time.Second), c.LogKey)
	}
	return b.String()
}

// IsCredentialError reports whether err is AWS telling us the worker's
// credentials are expired or invalid. These never clear up on their own.
func IsCredentialError(err error) bool {
	var ae interface{ ErrorCode() string }
	if !errors.As(err, &ae) {
		return false
	}
	switch ae.ErrorCode() {
	case "RequestExpired", "ExpiredToken", "ExpiredTokenException", "InvalidClientTokenId",
		"UnrecognizedClientException", "AuthFailure", "InvalidAccessKeyId", "SignatureDoesNotMatch":
		return true
	}
	return false
}

// bootLogTail returns the last lines of the instance's boot log for an
// error message, or "" when there is none (yet). The upload happens as the
// machine powers off, so it may need a moment to land.
func (r *Runner) bootLogTail(ctx context.Context, run *Run) string {
	var b []byte
	for attempt := 0; attempt < 3; attempt++ {
		var err error
		b, err = run.exporter.Get(ctx, run.Plan.Prefix+"/"+BootLogKey)
		if err == nil {
			break
		}
		if !errors.Is(err, export.ErrNotFound) || ctx.Err() != nil {
			return ""
		}
		select {
		case <-ctx.Done():
			return ""
		case <-time.After(r.PollInterval):
		}
	}
	if len(b) == 0 {
		return " (no boot log was uploaded)"
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > 15 {
		lines = lines[len(lines)-15:]
	}
	return fmt.Sprintf("; boot log (%s) ends with:\n%s", run.exporter.Location(run.Plan.Prefix+"/"+BootLogKey), strings.Join(lines, "\n"))
}

// Terminate destroys the instance. It is safe to call for an instance that
// is already gone.
func (r *Runner) Terminate(ctx context.Context, run *Run, instanceID string) error {
	if instanceID == "" {
		return nil
	}
	run.logf("terminating instance %s", instanceID)
	if err := run.provider.Terminate(ctx, instanceID); err != nil {
		return fmt.Errorf("terminating instance %s: %w", instanceID, err)
	}
	return nil
}

// Finish writes the final manifest: the agent's, completed with the
// instance, or a worker-written failure when the agent left none or never
// finished. It returns the manifest it wrote.
func (r *Runner) Finish(ctx context.Context, run *Run, m *agent.Manifest, inst *provider.Instance, runErr error) (*agent.Manifest, error) {
	if m == nil {
		m = r.NewManifest(run)
	}
	m.Instance = inst
	if !m.Terminal() {
		now := r.now()
		m.FinishedAt = &now
		m.Status = agent.StatusFailed
		if runErr != nil {
			m.Error = runErr.Error()
		} else {
			m.Error = "run ended before the agent finished"
		}
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	if err := r.PutManifest(finishCtx, run, m); err != nil {
		return m, fmt.Errorf("exporting final manifest: %w", err)
	}
	run.logf("run %s: %s", m.Status, run.ManifestLocation())
	return m, nil
}

// FindInstances returns the alive instances tagged with the run id, for a
// failure handler that has to clean up without knowing what provisioning
// returned.
func (r *Runner) FindInstances(ctx context.Context, providerKind, runID string) ([]*provider.Instance, error) {
	p, err := r.Providers.Get(providerKind)
	if err != nil {
		return nil, err
	}
	all, err := p.List(ctx)
	if err != nil {
		return nil, err
	}
	var out []*provider.Instance
	for _, inst := range all {
		if inst.RunID() == runID && inst.State.Alive() {
			out = append(out, inst)
		}
	}
	return out, nil
}

// Execute runs every phase in order and always terminates the instance. It
// is what local mode and tests use; the Hatchet workflow runs the same
// phases as separate tasks.
func (r *Runner) Execute(ctx context.Context, cfg *config.RunConfig, runID string) (*agent.Manifest, error) {
	run, err := r.NewRun(ctx, cfg, runID)
	if err != nil {
		return nil, err
	}

	inst, err := r.Provision(ctx, run)
	if err != nil {
		m, ferr := r.Finish(ctx, run, nil, nil, err)
		return m, errors.Join(err, ferr)
	}

	m, watchErr := r.Watch(ctx, run, inst)

	termCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
	defer cancel()
	termErr := r.Terminate(termCtx, run, inst.ID)

	final, finishErr := r.Finish(ctx, run, m, inst, watchErr)
	err = errors.Join(watchErr, termErr, finishErr)
	if err == nil && final.Status == agent.StatusFailed {
		err = errors.New(final.Error)
	}
	return final, err
}
