// Package provider defines how the machine runner creates, finds and destroys
// instances. That is all a provider does: the worker never connects to an
// instance. The instance boots with a plan, runs it and reports through the
// export location. EC2 is the only cloud provider today; the interface is
// what a second one (Azure, GCP, bare-metal APIs) has to implement.
package provider

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
)

// Tags every managed instance carries, so the cleanup job can find instances
// it owns and decide when they expire without any state of its own.
const (
	TagPrefix    = "machine-runner:"
	TagManaged   = TagPrefix + "managed"
	TagRunID     = TagPrefix + "run-id"
	TagRunName   = TagPrefix + "run-name"
	TagRunner    = TagPrefix + "runner"
	TagCreatedAt = TagPrefix + "created-at"
	TagExpiresAt = TagPrefix + "expires-at"
	// TagName is the provider's conventional display name tag.
	TagName = "Name"
)

// ErrNotFound is returned by Describe for an unknown instance id.
var ErrNotFound = errors.New("instance not found")

// State is a provider-independent instance lifecycle state.
type State string

const (
	StatePending    State = "pending"
	StateRunning    State = "running"
	StateStopping   State = "stopping"
	StateTerminated State = "terminated"
	StateUnknown    State = "unknown"
)

// Alive reports whether the instance still costs money / needs cleanup.
func (s State) Alive() bool {
	switch s {
	case StatePending, StateRunning, StateStopping, StateUnknown:
		return true
	default:
		return false
	}
}

// Instance is a provider-independent view of a machine.
type Instance struct {
	ID       string `json:"id"`
	Provider string `json:"provider"`
	State    State  `json:"state"`
	// Address is how the worker reaches the instance (public IP or DNS). It
	// may be empty while the instance is pending.
	Address string `json:"address,omitempty"`
	// Region / Zone / Type are informational, copied to the manifest.
	Region string `json:"region,omitempty"`
	Zone   string `json:"zone,omitempty"`
	Type   string `json:"type,omitempty"`
	// LaunchedAt is the provider's creation time.
	LaunchedAt time.Time `json:"launchedAt"`
	// ExpiresAt is parsed from TagExpiresAt; zero when the tag is missing.
	ExpiresAt time.Time         `json:"expiresAt,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
}

// RunID is the run that created the instance, from its tags.
func (i *Instance) RunID() string { return i.Tags[TagRunID] }

// RunnerName is the runner spec the instance was created from, from its
// tags.
func (i *Instance) RunnerName() string { return i.Tags[TagRunner] }

// Age is how long the instance has existed at now.
func (i *Instance) Age(now time.Time) time.Duration {
	if i.LaunchedAt.IsZero() {
		return 0
	}
	return now.Sub(i.LaunchedAt)
}

// ProvisionRequest asks a provider for one instance that boots straight
// into the plan.
type ProvisionRequest struct {
	RunID   string
	RunName string
	Runner  config.RunnerSpec
	// ExpiresAt is written to TagExpiresAt. The cleanup job terminates the
	// instance after this time.
	ExpiresAt time.Time
	// Tags are added on top of the managed tags.
	Tags map[string]string
	// Plan is what the instance executes.
	Plan config.Plan
	// PlanURL is where a booting machine fetches the plan without
	// credentials (presigned, short-lived). Cloud providers put it in the
	// boot script; the local provider ignores it.
	PlanURL string
	// PlanSHA256 is the hex SHA-256 of the exported plan. The boot script
	// refuses to run a plan whose digest differs, so a writer to the export
	// bucket cannot swap the commands after provisioning.
	PlanSHA256 string
	// AgentURL returns where a booting machine fetches the agent binary for
	// its OS and architecture ("linux", "amd64" / "arm64"), with the
	// binary's digest; the provider knows the platform once it has resolved
	// the instance type.
	AgentURL AgentURLFunc
	// BootLogURL, when set, is a presigned PUT the boot script uploads its
	// log to before the machine powers off, so a boot that never reaches
	// the agent still leaves a trace.
	BootLogURL string
}

// AgentBinary is where a booting machine downloads the agent and what it
// must hash to.
type AgentBinary struct {
	URL string
	// SHA256 is the hex digest the boot script checks the download against
	// before executing it. Empty only for mock instances, which never
	// download anything.
	SHA256 string
}

// AgentURLFunc resolves the agent download for a platform.
type AgentURLFunc func(ctx context.Context, os, arch string) (AgentBinary, error)

// ManagedTags builds the tag set every provisioned instance carries.
func (r ProvisionRequest) ManagedTags(now time.Time) map[string]string {
	tags := map[string]string{}
	for k, v := range r.Runner.Labels {
		tags[k] = v
	}
	for k, v := range r.Tags {
		tags[k] = v
	}
	tags[TagManaged] = "true"
	tags[TagRunID] = r.RunID
	tags[TagRunName] = r.RunName
	tags[TagRunner] = r.Runner.Name
	tags[TagCreatedAt] = now.UTC().Format(time.RFC3339)
	tags[TagExpiresAt] = r.ExpiresAt.UTC().Format(time.RFC3339)
	if _, ok := tags[TagName]; !ok {
		tags[TagName] = fmt.Sprintf("machine-runner/%s/%s", r.RunName, shortID(r.RunID))
	}
	return tags
}

func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// ParseExpiresAt reads TagExpiresAt from a tag set.
func ParseExpiresAt(tags map[string]string) time.Time {
	v, ok := tags[TagExpiresAt]
	if !ok {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return time.Time{}
	}
	return t
}

// Provider creates and destroys instances for one kind of infrastructure.
type Provider interface {
	// Kind matches config.RunnerSpec.Provider.
	Kind() string
	// Provision creates one instance. It returns as soon as the provider has
	// accepted the request; the instance is usually still pending.
	Provision(ctx context.Context, req ProvisionRequest) (*Instance, error)
	// Describe returns the current view of one instance, or ErrNotFound.
	Describe(ctx context.Context, id string) (*Instance, error)
	// List returns every managed instance (any state) the provider can see.
	List(ctx context.Context) ([]*Instance, error)
	// Terminate destroys an instance. Terminating an already terminated or
	// unknown instance is not an error.
	Terminate(ctx context.Context, id string) error
}

// BootFunc stands in for a machine booting: local and mock providers call
// it after Provision so the worker process runs the agent for the
// "instance". Real providers boot through their own mechanism (cloud-init).
type BootFunc func(ctx context.Context, inst *Instance, req ProvisionRequest)

// Registry maps provider kinds to providers.
type Registry map[string]Provider

// Get returns the provider for kind.
func (r Registry) Get(kind string) (Provider, error) {
	p, ok := r[kind]
	if !ok {
		return nil, fmt.Errorf("no provider registered for kind %q", kind)
	}
	return p, nil
}

// Kinds lists the registered kinds, sorted.
func (r Registry) Kinds() []string {
	kinds := make([]string, 0, len(r))
	for k := range r {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	return kinds
}

// WaitRunning polls Describe until the instance is running (and has an
// address), is terminated (an error), or ctx ends.
func WaitRunning(ctx context.Context, p Provider, id string, interval time.Duration) (*Instance, error) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	for {
		inst, err := p.Describe(ctx, id)
		if err != nil {
			return nil, err
		}
		switch inst.State {
		case StateRunning:
			if inst.Address != "" {
				return inst, nil
			}
		case StateTerminated, StateStopping:
			return inst, fmt.Errorf("instance %s is %s", id, inst.State)
		}
		select {
		case <-ctx.Done():
			return inst, fmt.Errorf("waiting for instance %s to run: %w (state %s)", id, ctx.Err(), inst.State)
		case <-time.After(interval):
		}
	}
}
