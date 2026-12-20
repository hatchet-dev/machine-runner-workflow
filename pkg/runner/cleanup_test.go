package runner

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

func managed(runID string, expiresAt time.Time) map[string]string {
	tags := map[string]string{provider.TagManaged: "true", provider.TagRunID: runID, provider.TagRunName: "bench"}
	if !expiresAt.IsZero() {
		tags[provider.TagExpiresAt] = expiresAt.UTC().Format(time.RFC3339)
	}
	return tags
}

func decisionFor(report *CleanupReport, id string) Decision {
	for _, d := range report.Decisions {
		if d.InstanceID == id {
			return d
		}
	}
	return Decision{}
}

func TestCleanupDecisions(t *testing.T) {
	h := newHarness(t)
	h.useFakeClock()
	now := h.now

	h.ec2.Add("i-fresh", now.Add(-10*time.Minute), managed("r1", now.Add(50*time.Minute)))
	h.ec2.Add("i-expired", now.Add(-3*time.Hour), managed("r2", now.Add(-time.Minute)))
	h.ec2.Add("i-ancient", now.Add(-7*time.Hour), managed("r3", now.Add(time.Hour))) // expiry tag says keep; the hard cap says no
	h.ec2.Add("i-untagged-young", now.Add(-time.Hour), managed("r4", time.Time{}))
	h.ec2.Add("i-untagged-old", now.Add(-6*time.Hour), managed("r5", time.Time{}))
	h.ec2.Add("i-gone", now.Add(-9*time.Hour), managed("r6", now.Add(-8*time.Hour)))
	require.NoError(t, h.ec2.TerminateInstancesForTest("i-gone"))

	// dry run: decisions only
	report, err := h.runner.Cleanup(context.Background(), CleanupOptions{DryRun: true})
	require.NoError(t, err)
	assert.Equal(t, 6, report.Scanned)
	assert.Equal(t, 3, report.Terminated)
	assert.Equal(t, 2, report.Kept)
	assert.Equal(t, ActionKeep, decisionFor(report, "i-fresh").Action)
	assert.Equal(t, ActionTerminate, decisionFor(report, "i-expired").Action)
	assert.Contains(t, decisionFor(report, "i-expired").Reason, "retention expired")
	assert.Equal(t, ActionTerminate, decisionFor(report, "i-ancient").Action)
	assert.Contains(t, decisionFor(report, "i-ancient").Reason, "maximum lifetime")
	assert.Equal(t, ActionKeep, decisionFor(report, "i-untagged-young").Action)
	assert.Equal(t, ActionTerminate, decisionFor(report, "i-untagged-old").Action)
	assert.Equal(t, ActionSkip, decisionFor(report, "i-gone").Action)
	assert.ElementsMatch(t, []string{"i-ancient", "i-expired", "i-fresh", "i-untagged-old", "i-untagged-young"}, h.ec2.Alive(), "dry run terminates nothing")

	// real pass
	report, err = h.runner.Cleanup(context.Background(), CleanupOptions{})
	require.NoError(t, err)
	assert.Equal(t, 3, report.Terminated)
	assert.ElementsMatch(t, []string{"i-fresh", "i-untagged-young"}, h.ec2.Alive())
}

func TestCleanupMaxAgeIsCappedAtSixHours(t *testing.T) {
	assert.Equal(t, config.MaxInstanceLifetime, CleanupOptions{}.EffectiveMaxAge())
	assert.Equal(t, config.MaxInstanceLifetime, CleanupOptions{MaxAge: 24 * time.Hour}.EffectiveMaxAge())
	assert.Equal(t, time.Hour, CleanupOptions{MaxAge: time.Hour}.EffectiveMaxAge())

	h := newHarness(t)
	h.useFakeClock()
	h.ec2.Add("i-two-hours", h.now.Add(-2*time.Hour), managed("r1", h.now.Add(3*time.Hour)))
	report, err := h.runner.Cleanup(context.Background(), CleanupOptions{MaxAge: time.Hour})
	require.NoError(t, err)
	assert.Equal(t, 1, report.Terminated)
	assert.Equal(t, "1h0m0s", report.MaxAge)
}

func TestCleanupCoversEveryProvider(t *testing.T) {
	h := newHarness(t)
	h.useFakeClock()
	ctx := context.Background()

	localProvider := h.runner.Providers[config.ProviderLocal]
	spec := config.RunnerSpec{Name: "laptop", Provider: config.ProviderLocal}
	require.NoError(t, spec.Validate())
	inst, err := localProvider.Provision(ctx, provider.ProvisionRequest{RunID: "r-local", RunName: "bench", Runner: spec, ExpiresAt: h.now.Add(-time.Minute)})
	require.NoError(t, err)
	h.ec2.Add("i-expired", h.now.Add(-3*time.Hour), managed("r-ec2", h.now.Add(-time.Minute)))

	report, err := h.runner.Cleanup(ctx, CleanupOptions{})
	require.NoError(t, err)
	assert.Equal(t, 2, report.Terminated)

	d, err := localProvider.Describe(ctx, inst.ID)
	require.NoError(t, err)
	assert.Equal(t, provider.StateTerminated, d.State)

	// restricting to one provider leaves the other alone
	h.ec2.Add("i-expired-2", h.now.Add(-3*time.Hour), managed("r-ec2-2", h.now.Add(-time.Minute)))
	report, err = h.runner.Cleanup(ctx, CleanupOptions{Providers: []string{config.ProviderLocal}})
	require.NoError(t, err)
	assert.Equal(t, 0, report.Terminated)
	assert.Contains(t, h.ec2.Alive(), "i-expired-2")

	// an unknown provider is reported, not fatal for the others
	report, err = h.runner.Cleanup(ctx, CleanupOptions{Providers: []string{"azure", config.ProviderEC2}})
	require.Error(t, err)
	assert.Equal(t, 1, report.Terminated)
	assert.Len(t, report.Errors, 1)
}
