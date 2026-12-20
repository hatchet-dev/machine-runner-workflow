package pgstat

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// TestIntegration takes one real snapshot of the database at
// PGSTAT_TEST_URL, e.g.
//
//	PGSTAT_TEST_URL=postgres://hatchet:hatchet@127.0.0.1:5434/hatchet go test ./pkg/profiler/pgstat -run Integration -v
//
// It is skipped when the variable is not set.
func TestIntegration(t *testing.T) {
	url := os.Getenv("PGSTAT_TEST_URL")
	if url == "" {
		t.Skip("PGSTAT_TEST_URL not set")
	}
	store := newStore()
	p, err := New(map[string]any{"url": url, "interval": "1h", "tables": true, "top": 10})
	require.NoError(t, err)
	env := store.env(time.Now(), "integration")
	env.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	require.NoError(t, p.Start(ctx, env))
	s := p.Stop(ctx)

	t.Logf("summary: %+v", s)
	for _, name := range s.Files {
		lines := strings.SplitN(store.files[name], "\n", 4)
		t.Logf("%s:\n%s", name, strings.Join(lines[:min(len(lines), 3)], "\n"))
	}
	assert.Equal(t, profiler.StatusOK, s.Status, s.Error)
	// the start snapshot; the final one is only a counted sample when it
	// created a file of its own (a statements/tables snapshot in a later
	// second)
	assert.GreaterOrEqual(t, s.Samples, 1)
	assert.Contains(t, s.Files, "database.csv")
	assert.Contains(t, s.Files, "checkpoints.csv")
	assert.Contains(t, s.Files, "activity.csv")
	assert.Contains(t, s.Files, "locks.csv")
	assert.NotEmpty(t, s.Details["serverVersion"])
	assert.Len(t, store.csv(t, "checkpoints.csv"), 3)
	rows := store.csv(t, "database.csv")
	assert.GreaterOrEqual(t, len(rows), 3)
	for _, r := range rows[1:] {
		assert.Len(t, r, len(databaseColumns)+len(databaseExtraColumns)+3)
		assert.NotEmpty(t, r[2], "datname")
	}
	if s.Details["statements"] == true {
		assert.GreaterOrEqual(t, s.Details["snapshots"].(map[string]int)["statements"], 1)
	} else {
		t.Logf("pg_stat_statements unavailable: %v", s.Details["statementsNote"])
	}
}
