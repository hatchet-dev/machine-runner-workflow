package local

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

func TestLifecycle(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var booted []string
	p, err := New(root, WithBoot(func(_ context.Context, inst *provider.Instance, req provider.ProvisionRequest) {
		booted = append(booted, inst.ID+" "+req.RunID)
	}))
	require.NoError(t, err)

	spec := config.RunnerSpec{Name: "laptop", Provider: config.ProviderLocal}
	require.NoError(t, spec.Validate())
	inst, err := p.Provision(ctx, provider.ProvisionRequest{RunID: "r1", RunName: "bench", Runner: spec, ExpiresAt: time.Now().Add(time.Hour)})
	require.NoError(t, err)
	assert.Equal(t, provider.StateRunning, inst.State)
	assert.DirExists(t, filepath.Join(root, inst.ID, "work"))
	assert.Equal(t, []string{inst.ID + " r1"}, booted)

	// a second provider over the same root sees the instance: the cleanup
	// command runs in its own process
	p2, err := New(root)
	require.NoError(t, err)
	list, err := p2.List(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, "r1", list[0].RunID())

	assert.Equal(t, filepath.Join(root, inst.ID, "work"), p.WorkDir(inst.ID))
	require.NoError(t, os.WriteFile(filepath.Join(p.WorkDir(inst.ID), "out.txt"), []byte("hi"), 0o644))

	require.NoError(t, p.Terminate(ctx, inst.ID))
	d, err := p.Describe(ctx, inst.ID)
	require.NoError(t, err)
	assert.Equal(t, provider.StateTerminated, d.State)
	_, err = os.Stat(filepath.Join(root, inst.ID, "work"))
	assert.True(t, os.IsNotExist(err))

	require.NoError(t, p.Terminate(ctx, "local-missing"))
	_, err = p.Describe(ctx, "../etc")
	assert.ErrorIs(t, err, provider.ErrNotFound)
}
