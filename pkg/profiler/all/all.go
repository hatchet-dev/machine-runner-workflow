// Package all links every profiling tool into a binary, so the registry knows
// them: import it for its side effects from main packages and from anything
// that validates run configs.
package all

import (
	_ "github.com/hatchet-dev/machine-runner-workflow/pkg/profiler/otel"   // OTLP receiver for traces, metrics, logs
	_ "github.com/hatchet-dev/machine-runner-workflow/pkg/profiler/pgstat" // PostgreSQL statistics snapshots
	_ "github.com/hatchet-dev/machine-runner-workflow/pkg/profiler/pprof"  // pprof scraper
)
