// Package local is a provider whose "instances" are directories on the
// worker. It exists so the whole workflow, cleanup included, can run on a
// laptop or in CI with no cloud account: provisioning creates a directory
// and "boots" it by running the agent in the worker process. Instance
// records are JSON files under the state directory, so a separate process
// (the cleanup command) can see what another one created.
package local

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

const recordFile = "instance.json"

// Provider is the local implementation of provider.Provider.
type Provider struct {
	mu   sync.Mutex
	root string
	now  func() time.Time
	boot provider.BootFunc
}

// Option configures the provider.
type Option func(*Provider)

// WithClock overrides the clock, for tests.
func WithClock(now func() time.Time) Option {
	return func(p *Provider) { p.now = now }
}

// WithBoot sets what happens when an instance is provisioned: the worker
// runs the agent for it. Without it instances are inert directories.
func WithBoot(f provider.BootFunc) Option {
	return func(p *Provider) { p.boot = f }
}

// New returns a provider storing instances under root.
func New(root string, opts ...Option) (*Provider, error) {
	if root == "" {
		return nil, errors.New("local provider: root directory is required")
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, err
	}
	p := &Provider{root: root, now: time.Now}
	for _, o := range opts {
		o(p)
	}
	return p, nil
}

// Root is the directory instances live under.
func (p *Provider) Root() string { return p.root }

// Kind implements provider.Provider.
func (p *Provider) Kind() string { return config.ProviderLocal }

// WorkDir is where an instance's steps run.
func (p *Provider) WorkDir(id string) string {
	return filepath.Join(p.root, id, "work")
}

// Provision implements provider.Provider.
func (p *Provider) Provision(ctx context.Context, req provider.ProvisionRequest) (*provider.Instance, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.now()
	id := "local-" + uuid.NewString()[:8]
	dir := filepath.Join(p.root, id)
	if err := os.MkdirAll(filepath.Join(dir, "work"), 0o750); err != nil {
		return nil, err
	}
	inst := &provider.Instance{
		ID:         id,
		Provider:   config.ProviderLocal,
		State:      provider.StateRunning,
		Address:    dir,
		Type:       "local",
		LaunchedAt: now,
		ExpiresAt:  req.ExpiresAt,
		Tags:       req.ManagedTags(now),
	}
	if err := p.write(inst); err != nil {
		return nil, err
	}
	if p.boot != nil {
		p.boot(context.WithoutCancel(ctx), inst, req)
	}
	return inst, nil
}

// Describe implements provider.Provider.
func (p *Provider) Describe(_ context.Context, id string) (*provider.Instance, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.read(id)
}

// List implements provider.Provider.
func (p *Provider) List(_ context.Context) ([]*provider.Instance, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	entries, err := os.ReadDir(p.root)
	if err != nil {
		return nil, err
	}
	var out []*provider.Instance
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		inst, err := p.read(e.Name())
		if err != nil {
			continue
		}
		out = append(out, inst)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// Terminate implements provider.Provider. The work directory is removed; the
// record stays, marked terminated, so List keeps showing it like EC2 does.
func (p *Provider) Terminate(_ context.Context, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	inst, err := p.read(id)
	if errors.Is(err, provider.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(p.root, id, "work")); err != nil {
		return err
	}
	inst.State = provider.StateTerminated
	return p.write(inst)
}

func (p *Provider) read(id string) (*provider.Instance, error) {
	if id == "" || filepath.Base(id) != id {
		return nil, provider.ErrNotFound
	}
	b, err := os.ReadFile(filepath.Join(p.root, id, recordFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, provider.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var inst provider.Instance
	if err := json.Unmarshal(b, &inst); err != nil {
		return nil, fmt.Errorf("reading local instance %s: %w", id, err)
	}
	return &inst, nil
}

func (p *Provider) write(inst *provider.Instance) error {
	b, err := json.MarshalIndent(inst, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(p.root, inst.ID, recordFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
