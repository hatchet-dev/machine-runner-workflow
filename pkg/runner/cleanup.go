package runner

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/provider"
)

// Cleanup actions.
const (
	ActionTerminate = "terminate"
	ActionKeep      = "keep"
	ActionSkip      = "skip"
)

// CleanupOptions configure one cleanup pass.
type CleanupOptions struct {
	// MaxAge is the longest any instance may exist, whatever its expiry tag
	// says. It defaults to, and is capped at, config.MaxInstanceLifetime.
	MaxAge time.Duration `json:"maxAge,omitempty"`
	// DryRun reports what would be terminated without terminating.
	DryRun bool `json:"dryRun,omitempty"`
	// Providers restricts the pass to these provider kinds; empty means all.
	Providers []string `json:"providers,omitempty"`
}

// EffectiveMaxAge applies the default and the hard cap.
func (o CleanupOptions) EffectiveMaxAge() time.Duration {
	if o.MaxAge <= 0 || o.MaxAge > config.MaxInstanceLifetime {
		return config.MaxInstanceLifetime
	}
	return o.MaxAge
}

// Decision is what cleanup decided for one instance.
type Decision struct {
	InstanceID string    `json:"instanceId"`
	Provider   string    `json:"provider"`
	RunID      string    `json:"runId,omitempty"`
	RunName    string    `json:"runName,omitempty"`
	State      string    `json:"state"`
	Age        string    `json:"age"`
	ExpiresAt  time.Time `json:"expiresAt,omitempty"`
	Action     string    `json:"action"`
	Reason     string    `json:"reason"`
	Error      string    `json:"error,omitempty"`
}

// CleanupReport is the result of one pass.
type CleanupReport struct {
	ScannedAt  time.Time  `json:"scannedAt"`
	MaxAge     string     `json:"maxAge"`
	DryRun     bool       `json:"dryRun"`
	Scanned    int        `json:"scanned"`
	Terminated int        `json:"terminated"`
	Kept       int        `json:"kept"`
	Decisions  []Decision `json:"decisions"`
	Errors     []string   `json:"errors,omitempty"`
}

// Cleanup lists every managed instance across the registered providers and
// terminates those past their expiry tag or older than MaxAge. Provider and
// termination errors are collected in the report; the pass continues past
// them.
func (r *Runner) Cleanup(ctx context.Context, opts CleanupOptions) (*CleanupReport, error) {
	now := r.now()
	maxAge := opts.EffectiveMaxAge()
	report := &CleanupReport{ScannedAt: now, MaxAge: maxAge.String(), DryRun: opts.DryRun, Decisions: []Decision{}}

	kinds := opts.Providers
	if len(kinds) == 0 {
		kinds = r.Providers.Kinds()
	}

	for _, kind := range kinds {
		p, err := r.Providers.Get(kind)
		if err != nil {
			report.Errors = append(report.Errors, err.Error())
			continue
		}
		instances, err := p.List(ctx)
		if err != nil {
			report.Errors = append(report.Errors, fmt.Sprintf("%s: listing instances: %v", kind, err))
			// a partial list is still worth acting on
		}
		for _, inst := range instances {
			report.Scanned++
			d := decide(inst, now, maxAge)
			if d.Action == ActionTerminate && !opts.DryRun {
				if err := p.Terminate(ctx, inst.ID); err != nil {
					d.Error = err.Error()
					report.Errors = append(report.Errors, fmt.Sprintf("%s: terminating %s: %v", kind, inst.ID, err))
				}
			}
			switch d.Action {
			case ActionTerminate:
				if d.Error == "" {
					report.Terminated++
				}
				r.logger().Info("cleanup: terminating instance", "provider", kind, "instance", inst.ID, "run", inst.RunID(), "reason", d.Reason, "dryRun", opts.DryRun)
			case ActionKeep:
				report.Kept++
			}
			report.Decisions = append(report.Decisions, d)
		}

	}

	if ctx.Err() != nil {
		return report, ctx.Err()
	}
	if len(report.Errors) > 0 {
		return report, errors.New("cleanup finished with errors: " + report.Errors[0])
	}
	return report, nil
}

func decide(inst *provider.Instance, now time.Time, maxAge time.Duration) Decision {
	age := inst.Age(now)
	d := Decision{
		InstanceID: inst.ID,
		Provider:   inst.Provider,
		RunID:      inst.RunID(),
		RunName:    inst.Tags[provider.TagRunName],
		State:      string(inst.State),
		Age:        age.Round(time.Second).String(),
		ExpiresAt:  inst.ExpiresAt,
	}
	switch {
	case !inst.State.Alive():
		d.Action, d.Reason = ActionSkip, "already "+string(inst.State)
	case inst.State == provider.StateStopping:
		d.Action, d.Reason = ActionSkip, "already shutting down"
	case age >= maxAge:
		d.Action, d.Reason = ActionTerminate, fmt.Sprintf("age %s exceeds the maximum lifetime of %s", d.Age, maxAge)
	case !inst.ExpiresAt.IsZero() && !now.Before(inst.ExpiresAt):
		d.Action, d.Reason = ActionTerminate, "retention expired at "+inst.ExpiresAt.UTC().Format(time.RFC3339)
	case inst.ExpiresAt.IsZero():
		d.Action, d.Reason = ActionKeep, fmt.Sprintf("no expiry tag; terminates when older than %s", maxAge)
	default:
		d.Action, d.Reason = ActionKeep, "expires at "+inst.ExpiresAt.UTC().Format(time.RFC3339)
	}
	return d
}
