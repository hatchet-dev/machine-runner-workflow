package pgstat

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// column sets of the statistics views per major version, as
// information_schema reports them (abridged to what the tool looks at plus
// a few it must ignore)

var pgssPG16 = []string{"userid", "dbid", "toplevel", "queryid", "query", "plans", "total_plan_time", "calls",
	"total_exec_time", "min_exec_time", "max_exec_time", "mean_exec_time", "stddev_exec_time", "rows",
	"shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
	"temp_blks_read", "temp_blks_written", "blk_read_time", "blk_write_time", "wal_records", "wal_fpi", "wal_bytes"}

var pgssPG12 = []string{"userid", "dbid", "queryid", "query", "calls",
	"total_time", "min_time", "max_time", "mean_time", "stddev_time", "rows",
	"shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
	"temp_blks_read", "temp_blks_written", "blk_read_time", "blk_write_time"}

var statDatabasePG12 = []string{"datid", "datname", "numbackends", "xact_commit", "xact_rollback", "blks_read", "blks_hit",
	"tup_returned", "tup_fetched", "tup_inserted", "tup_updated", "tup_deleted", "conflicts", "temp_files", "temp_bytes",
	"deadlocks", "checksum_failures", "blk_read_time", "blk_write_time", "stats_reset"}

var statDatabasePG16 = append(append([]string{}, statDatabasePG12...),
	"session_time", "active_time", "idle_in_transaction_time", "sessions", "sessions_abandoned")

var bgwriterPG16 = []string{"checkpoints_timed", "checkpoints_req", "checkpoint_write_time", "checkpoint_sync_time",
	"buffers_checkpoint", "buffers_clean", "maxwritten_clean", "buffers_backend", "buffers_backend_fsync", "buffers_alloc", "stats_reset"}

var bgwriterPG17 = []string{"buffers_clean", "maxwritten_clean", "buffers_alloc", "stats_reset"}

var statWalPG16 = []string{"wal_records", "wal_fpi", "wal_bytes", "wal_buffers_full", "wal_write", "wal_sync",
	"wal_write_time", "wal_sync_time", "stats_reset"}

var checkpointerPG17 = []string{"num_timed", "num_requested", "restartpoints_timed", "restartpoints_req",
	"restartpoints_done", "write_time", "sync_time", "buffers_written", "stats_reset"}

// fakeDB answers the tool's queries by recognising them. Data rows are
// positional, in the order the tool selects.
type fakeDB struct {
	mu          sync.Mutex
	versionNum  int
	versionText string
	columns     map[string][]string
	// createExtErr fails "create extension"; probeErr fails the first
	// pg_stat_statements query (the extension exists but is not preloaded).
	createExtErr error
	probeErr     error
	// failAll fails every query (a dropped connection).
	failAll error

	statements  [][]string
	databases   [][]string
	checkpoints []string
	activity    [][]string
	locks       string
	tables      [][]string

	queries []string
	closed  int
}

func pg16() *fakeDB {
	return &fakeDB{
		versionNum:  160004,
		versionText: "PostgreSQL 16.4 on aarch64",
		columns: map[string][]string{
			"pg_stat_statements": pgssPG16,
			"pg_stat_database":   statDatabasePG16,
			"pg_stat_bgwriter":   bgwriterPG16,
			"pg_stat_wal":        statWalPG16,
		},
		statements: [][]string{
			{"111", "10", "500.5", "50.05", "1", "100", "2.5", "10", "1", "2", "3", "4", "5", "6", "7", "8", "hatchet", "hatchet", "select  *\n\tfrom   v1_task\n where id = $1"},
			{"222", "1", "10", "10", "10", "10", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "hatchet", "hatchet", strings.Repeat("x", 3000)},
		},
		databases: [][]string{
			{"hatchet", "5", "100", "1", "10", "1000", "500", "400", "30", "20", "10", "0", "0", "0", "0", "1.5", "2.5", "123.4", "5.6", "42", "734003200", "9876543210"},
			{"postgres", "1", "2", "0", "0", "10", "5", "4", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "1", "7340032", "9876543210"},
		},
		checkpoints: []string{"3", "1", "100.5", "2.5", "1000", "200", "50", "4000"},
		activity: [][]string{
			{"active", "", "", "3"},
			{"idle", "Client", "ClientRead", "4"},
			{"active", "LWLock", "WALWrite", "1"},
		},
		locks: "2",
		tables: [][]string{
			{"public", "v1_task", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16", "17", "18", "19", "20", "21"},
		},
	}
}

func pg12() *fakeDB {
	f := pg16()
	f.versionNum = 120019
	f.versionText = "PostgreSQL 12.19"
	f.columns["pg_stat_statements"] = pgssPG12
	f.columns["pg_stat_database"] = statDatabasePG12
	delete(f.columns, "pg_stat_wal")
	// the fake answers positionally, so the NULL columns are "" here
	f.statements = [][]string{
		{"111", "10", "500.5", "50.05", "1", "100", "2.5", "10", "1", "2", "3", "4", "5", "6", "", "", "hatchet", "hatchet", "select 1"},
	}
	f.databases = [][]string{
		{"hatchet", "5", "100", "1", "10", "1000", "500", "400", "30", "20", "10", "0", "0", "0", "0", "1.5", "2.5", "", "", "", "734003200", ""},
	}
	return f
}

func pg17() *fakeDB {
	f := pg16()
	f.versionNum = 170002
	f.versionText = "PostgreSQL 17.2"
	f.columns["pg_stat_bgwriter"] = bgwriterPG17
	f.columns["pg_stat_checkpointer"] = checkpointerPG17
	f.checkpoints = []string{"3", "1", "100.5", "2.5", "1000", "200", "", "4000"}
	return f
}

func (f *fakeDB) Query(_ context.Context, sql string, args ...any) ([]string, [][]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, sql)
	if f.failAll != nil {
		return nil, nil, f.failAll
	}
	s := strings.ToLower(sql)
	switch {
	case strings.Contains(s, "server_version_num"):
		return []string{"current_setting", "version"}, [][]string{{strconv.Itoa(f.versionNum), f.versionText}}, nil
	case strings.Contains(s, "information_schema.columns"):
		var rows [][]string
		for view, cols := range f.columns {
			for _, c := range cols {
				rows = append(rows, []string{view, c})
			}
		}
		return []string{"table_name", "column_name"}, rows, nil
	case strings.Contains(s, "create extension"):
		return nil, nil, f.createExtErr
	case strings.Contains(s, "pg_stat_statements_reset"):
		return []string{"pg_stat_statements_reset"}, [][]string{{""}}, nil
	case strings.Contains(s, "from pg_stat_statements"):
		if strings.Contains(s, "limit 1") {
			return nil, nil, f.probeErr
		}
		if len(args) != 1 {
			return nil, nil, fmt.Errorf("statements: expected a limit arg, got %v", args)
		}
		return nil, f.statements, nil
	case strings.Contains(s, "from pg_stat_database"):
		return nil, f.databases, nil
	case strings.Contains(s, "pg_stat_checkpointer"), strings.Contains(s, "pg_stat_bgwriter"):
		return nil, [][]string{f.checkpoints}, nil
	case strings.Contains(s, "pg_stat_activity"):
		return nil, f.activity, nil
	case strings.Contains(s, "pg_locks"):
		return nil, [][]string{{f.locks}}, nil
	case strings.Contains(s, "pg_stat_user_tables"):
		return nil, f.tables, nil
	case s == "select 1":
		return nil, [][]string{{"1"}}, nil
	}
	return nil, nil, fmt.Errorf("fake: unexpected query %q", sql)
}

func (f *fakeDB) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
}

// queryMatching returns the first recorded query containing frag.
func (f *fakeDB) queryMatching(frag string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, q := range f.queries {
		if strings.Contains(q, frag) {
			return q
		}
	}
	return ""
}

func (f *fakeDB) countQueries(frag string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, q := range f.queries {
		if strings.Contains(q, frag) {
			n++
		}
	}
	return n
}

// fakeStore records what the tool exports.
type fakeStore struct {
	mu    sync.Mutex
	files map[string]string
	types map[string]string
	puts  int
}

func newStore() *fakeStore {
	return &fakeStore{files: map[string]string{}, types: map[string]string{}}
}

func (s *fakeStore) env(now time.Time, step string) profiler.Env {
	return profiler.Env{
		Put: func(_ context.Context, name string, r io.Reader, ct string) error {
			b, err := io.ReadAll(r)
			if err != nil {
				return err
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			s.files[name] = string(b)
			s.types[name] = ct
			s.puts++
			return nil
		},
		Logger: slog.New(slog.DiscardHandler),
		Now:    func() time.Time { return now },
		Step:   func() string { return step },
	}
}

func (s *fakeStore) csv(t *testing.T, name string) [][]string {
	t.Helper()
	s.mu.Lock()
	body, ok := s.files[name]
	s.mu.Unlock()
	require.True(t, ok, "file %s not exported; have %v", name, s.names())
	rows, err := csv.NewReader(strings.NewReader(body)).ReadAll()
	require.NoError(t, err)
	return rows
}

func (s *fakeStore) names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.files))
	for n := range s.files {
		names = append(names, n)
	}
	return names
}

// always is a connector that hands out db.
func always(db *fakeDB) connector {
	return func(context.Context, string) (querier, error) { return db, nil }
}

func mustConfig(t *testing.T, cfg map[string]any) Config {
	t.Helper()
	if cfg == nil {
		cfg = map[string]any{}
	}
	if _, ok := cfg["url"]; !ok {
		cfg["url"] = "postgres://hatchet:secret@127.0.0.1:5434/hatchet"
	}
	c, err := ParseConfig(cfg)
	require.NoError(t, err)
	return c
}

var t0 = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

func TestRegistered(t *testing.T) {
	assert.Contains(t, profiler.Names(), Name)
	p, err := profiler.New(Name, map[string]any{"url": "postgres://u:p@h/db"})
	require.NoError(t, err)
	assert.Equal(t, Name, p.Name())
}

func TestConfigDefaults(t *testing.T) {
	c := mustConfig(t, nil)
	assert.Equal(t, DefaultInterval, c.Interval.Duration())
	assert.Equal(t, DefaultTop, c.Top)
	assert.False(t, c.ResetOnStart)
	assert.True(t, c.Statements)
	assert.True(t, c.Activity)
	assert.True(t, c.Database)
	assert.False(t, c.Tables)
	assert.Equal(t, "", c.Label)

	c = mustConfig(t, map[string]any{
		"interval": "5s", "top": 7, "resetOnStart": true, "statements": false, "activity": false,
		"database": false, "tables": true, "label": "olap",
	})
	assert.Equal(t, 5*time.Second, c.Interval.Duration())
	assert.Equal(t, 7, c.Top)
	assert.True(t, c.ResetOnStart)
	assert.False(t, c.Statements)
	assert.False(t, c.Activity)
	assert.False(t, c.Database)
	assert.True(t, c.Tables)
	assert.Equal(t, "olap", c.Label)
}

func TestConfigErrors(t *testing.T) {
	for name, cfg := range map[string]map[string]any{
		"missing url":   {},
		"not postgres":  {"url": "http://localhost:5432/db"},
		"unknown key":   {"url": "postgres://h/db", "intervall": "5s"},
		"zero interval": {"url": "postgres://h/db", "interval": "0s"},
		"bad interval":  {"url": "postgres://h/db", "interval": "soon"},
		"zero top":      {"url": "postgres://h/db", "top": 0},
		"bad label":     {"url": "postgres://h/db", "label": "main db"},
		"bad url":       {"url": "postgres://h:port/db"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := New(cfg)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "secret")
		})
	}
	_, err := New(map[string]any{"url": "postgres://u:secret@h/db", "intervall": "5s"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "intervall")
}

func TestRedactURL(t *testing.T) {
	assert.Equal(t, "postgres://hatchet:xxxxx@127.0.0.1:5434/hatchet?sslmode=disable",
		redactURL("postgres://hatchet:secret@127.0.0.1:5434/hatchet?sslmode=disable"))
	assert.Equal(t, "postgres://hatchet@127.0.0.1:5434/hatchet",
		redactURL("postgres://hatchet@127.0.0.1:5434/hatchet"))
	assert.Equal(t, "postgres://h/db?password=xxxxx&user=u",
		redactURL("postgres://h/db?user=u&password=secret"))
	assert.Equal(t, "<unparseable url>", redactURL("postgres://h:x/db"))
}

func TestSnapshotPG16(t *testing.T) {
	db := pg16()
	store := newStore()
	tl := newTool(mustConfig(t, map[string]any{"tables": true, "top": 25}), always(db))
	env := store.env(t0, "bench")

	files, err := tl.sample(context.Background(), env)
	require.NoError(t, err)
	epoch := strconv.FormatInt(t0.Unix(), 10)
	assert.ElementsMatch(t, []string{
		epoch + "-statements.csv", "database.csv", "checkpoints.csv", "activity.csv", "locks.csv", epoch + "-tables.csv",
	}, files)
	for _, n := range files {
		assert.Equal(t, "text/csv", store.types[n])
	}

	// statements: PG13+ names, limit from config, joined names, normalised text
	q := db.queryMatching("from pg_stat_statements s")
	assert.Contains(t, q, "s.total_exec_time")
	assert.Contains(t, q, "s.wal_bytes")
	assert.Contains(t, q, "order by 3 desc")
	assert.NotContains(t, q, "NULL as")
	rows := store.csv(t, epoch+"-statements.csv")
	require.Len(t, rows, 3)
	assert.Equal(t, append(append([]string{}, statementColumns...), "datname", "rolname", "query"), rows[0])
	assert.Equal(t, "111", rows[1][0])
	assert.Equal(t, "500.5", rows[1][2])
	assert.Equal(t, "8", rows[1][15])
	assert.Equal(t, "hatchet", rows[1][16])
	assert.Equal(t, "select * from v1_task where id = $1", rows[1][18])
	assert.Len(t, rows[2][18], maxQueryLen)

	// database: one row per database with ts, step, the PG14+ columns, the
	// database size and the cluster's WAL bytes
	rows = store.csv(t, "database.csv")
	require.Len(t, rows, 3)
	assert.Equal(t, append(append([]string{"ts", "step", "datname"}, databaseColumns...), "db_size_bytes", "wal_bytes"), rows[0])
	assert.Equal(t, []string{"2026-12-08T10:00:00Z", "bench", "hatchet", "5"}, rows[1][:4])
	assert.Equal(t, []string{"123.4", "5.6", "42", "734003200", "9876543210"}, rows[1][len(rows[1])-5:])
	assert.Equal(t, []string{"7340032", "9876543210"}, rows[2][len(rows[2])-2:])
	q = db.queryMatching("from pg_stat_database")
	assert.Contains(t, q, "not d.datistemplate")
	assert.Contains(t, q, "pg_database_size(d.datname)")
	assert.Contains(t, q, "(select w.wal_bytes from pg_stat_wal w) as wal_bytes")

	// checkpoints: everything from pg_stat_bgwriter before PG17
	q = db.queryMatching("from pg_stat_bgwriter b")
	assert.NotContains(t, q, "pg_stat_checkpointer")
	assert.Contains(t, q, "b.checkpoints_timed")
	rows = store.csv(t, "checkpoints.csv")
	require.Len(t, rows, 2)
	assert.Equal(t, append([]string{"ts", "step"}, checkpointColumns...), rows[0])
	assert.Equal(t, []string{"2026-12-08T10:00:00Z", "bench", "3", "1", "100.5", "2.5", "1000", "200", "50", "4000"}, rows[1])

	// activity: grouped rows plus the total
	rows = store.csv(t, "activity.csv")
	require.Len(t, rows, 5)
	assert.Equal(t, []string{"ts", "step", "state", "wait_event_type", "wait_event", "count"}, rows[0])
	assert.Equal(t, []string{"2026-12-08T10:00:00Z", "bench", "idle", "Client", "ClientRead", "4"}, rows[2])
	assert.Equal(t, []string{"2026-12-08T10:00:00Z", "bench", "<total>", "", "", "8"}, rows[4])
	assert.Contains(t, db.queryMatching("pg_stat_activity"), "backend_type = 'client backend'")

	rows = store.csv(t, "locks.csv")
	assert.Equal(t, [][]string{{"ts", "step", "locks_waiting"}, {"2026-12-08T10:00:00Z", "bench", "2"}}, rows)

	rows = store.csv(t, epoch+"-tables.csv")
	require.Len(t, rows, 2)
	assert.Equal(t, tableColumns, rows[0])
	assert.Equal(t, "v1_task", rows[1][1])

	// a second sample appends to the cumulative files and names only the
	// new per-epoch files
	env2 := store.env(t0.Add(time.Minute), "")
	files, err = tl.sample(context.Background(), env2)
	require.NoError(t, err)
	epoch2 := strconv.FormatInt(t0.Add(time.Minute).Unix(), 10)
	assert.ElementsMatch(t, []string{epoch2 + "-statements.csv", epoch2 + "-tables.csv"}, files)
	rows = store.csv(t, "database.csv")
	assert.Len(t, rows, 5)
	assert.Equal(t, []string{"2026-12-08T10:01:00Z", ""}, rows[3][:2])
	assert.Len(t, store.csv(t, "checkpoints.csv"), 3)
	assert.Len(t, store.csv(t, "activity.csv"), 9)
	assert.Len(t, store.csv(t, "locks.csv"), 3)

	// connected once, no reset without resetOnStart
	assert.Equal(t, 1, db.countQueries("server_version_num"))
	assert.Equal(t, 1, db.countQueries("create extension"))
	assert.Equal(t, 0, db.countQueries("pg_stat_statements_reset"))
}

func TestSnapshotPG12Fallback(t *testing.T) {
	db := pg12()
	store := newStore()
	tl := newTool(mustConfig(t, nil), always(db))

	_, err := tl.sample(context.Background(), store.env(t0, "bench"))
	require.NoError(t, err)

	q := db.queryMatching("from pg_stat_statements s")
	assert.Contains(t, q, "s.total_time as total_exec_time")
	assert.Contains(t, q, "s.stddev_time as stddev_exec_time")
	assert.Contains(t, q, "NULL as wal_records")
	assert.Contains(t, q, "NULL as wal_bytes")
	rows := store.csv(t, strconv.FormatInt(t0.Unix(), 10)+"-statements.csv")
	require.Len(t, rows, 2)
	assert.Equal(t, "500.5", rows[1][2])
	assert.Equal(t, "", rows[1][14])
	assert.Equal(t, "", rows[1][15])

	q = db.queryMatching("from pg_stat_database")
	assert.Contains(t, q, "NULL as active_time")
	assert.Contains(t, q, "NULL as sessions")
	assert.Contains(t, q, "pg_database_size(d.datname)")
	assert.Contains(t, q, "NULL as wal_bytes", "no pg_stat_wal before PG14")
	assert.NotContains(t, q, "from pg_stat_wal")
	rows = store.csv(t, "database.csv")
	require.Len(t, rows, 2)
	assert.Equal(t, []string{"", "", "", "734003200", ""}, rows[1][len(rows[1])-5:])

	tl.mu.Lock()
	tl.fillDetails()
	tl.mu.Unlock()
	assert.Equal(t, true, tl.details["statements"])
	assert.Equal(t, "PostgreSQL 12.19", tl.details["serverVersion"])
	assert.Equal(t, 120019, tl.details["serverVersionNum"])
}

func TestSnapshotPG17Checkpointer(t *testing.T) {
	db := pg17()
	store := newStore()
	tl := newTool(mustConfig(t, nil), always(db))

	_, err := tl.sample(context.Background(), store.env(t0, "bench"))
	require.NoError(t, err)

	q := db.queryMatching("from pg_stat_checkpointer c")
	assert.Contains(t, q, "c.num_timed as checkpoints_timed")
	assert.Contains(t, q, "c.buffers_written as buffers_checkpoint")
	assert.Contains(t, q, "NULL as buffers_backend")
	assert.Contains(t, q, "b.buffers_alloc")
	rows := store.csv(t, "checkpoints.csv")
	require.Len(t, rows, 2)
	assert.Equal(t, []string{"2026-12-08T10:00:00Z", "bench", "3", "1", "100.5", "2.5", "1000", "200", "", "4000"}, rows[1])
}

func TestExtensionMissing(t *testing.T) {
	for name, db := range map[string]*fakeDB{
		"create fails": func() *fakeDB {
			db := pg16()
			db.createExtErr = errors.New(`ERROR: could not open extension control file "pg_stat_statements.control"`)
			return db
		}(),
		"not preloaded": func() *fakeDB {
			db := pg16()
			db.probeErr = errors.New("ERROR: pg_stat_statements must be loaded via shared_preload_libraries")
			return db
		}(),
		"no view": func() *fakeDB {
			db := pg16()
			delete(db.columns, "pg_stat_statements")
			return db
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			store := newStore()
			tl := newTool(mustConfig(t, map[string]any{"resetOnStart": true}), always(db))
			env := store.env(t0, "bench")
			require.NoError(t, tl.Start(context.Background(), env))
			s := tl.Stop(context.Background())

			assert.Equal(t, profiler.StatusOK, s.Status)
			// the final snapshot appended rows but created no new file, which
			// the Collector does not count as a sample
			assert.Equal(t, 1, s.Samples)
			assert.Len(t, store.csv(t, "database.csv"), 5, "two snapshots of two databases")
			assert.ElementsMatch(t, []string{"database.csv", "checkpoints.csv", "activity.csv", "locks.csv"}, s.Files)
			assert.Equal(t, false, s.Details["statements"])
			assert.NotEmpty(t, s.Details["statementsNote"])
			assert.Equal(t, 0, db.countQueries("pg_stat_statements_reset"), "no reset when unavailable")
			assert.Equal(t, 1, db.closed)
		})
	}
}

func TestLazyConnect(t *testing.T) {
	db := pg16()
	attempts := 0
	connect := func(context.Context, string) (querier, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("dial tcp 127.0.0.1:5434: connection refused")
		}
		return db, nil
	}
	store := newStore()
	tl := newTool(mustConfig(t, map[string]any{"resetOnStart": true, "label": "main"}), connect)
	env := store.env(t0, "up")

	// Start does not fail on an unreachable database; the start sample does
	require.NoError(t, tl.Start(context.Background(), env))
	s := tl.Stop(context.Background())

	assert.Equal(t, profiler.StatusPartial, s.Status)
	assert.Equal(t, 1, s.Samples)
	assert.Equal(t, 1, s.Errors)
	assert.Contains(t, s.Error, "connection refused")
	assert.Contains(t, s.Error, "postgres://hatchet:xxxxx@127.0.0.1:5434/hatchet")
	assert.NotContains(t, s.Error, "secret")
	assert.Equal(t, 2, attempts)
	epoch := strconv.FormatInt(t0.Unix(), 10)
	assert.ElementsMatch(t, []string{
		epoch + "-statements-main.csv", "database-main.csv", "checkpoints-main.csv", "activity-main.csv", "locks-main.csv",
	}, s.Files)
	assert.Equal(t, 1, db.countQueries("pg_stat_statements_reset"))

	assert.Equal(t, "postgres://hatchet:xxxxx@127.0.0.1:5434/hatchet", s.Details["url"])
	assert.Equal(t, "1m0s", s.Details["interval"])
	assert.Equal(t, "main", s.Details["label"])
	assert.Equal(t, "PostgreSQL 16.4 on aarch64", s.Details["serverVersion"])
	assert.Equal(t, true, s.Details["statements"])
	assert.Equal(t, map[string]int{
		"statements": 2, "database-main.csv": 2, "checkpoints-main.csv": 1, "activity-main.csv": 4, "locks-main.csv": 1,
	}, s.Details["rows"])
	assert.Equal(t, map[string]int{"statements": 1}, s.Details["snapshots"])
	assert.Equal(t, t0, s.StartedAt)
	require.NotNil(t, s.FinishedAt)
}

func TestReconnectAfterQueryError(t *testing.T) {
	db := pg16()
	connects := 0
	connect := func(context.Context, string) (querier, error) {
		connects++
		return db, nil
	}
	store := newStore()
	tl := newTool(mustConfig(t, map[string]any{"resetOnStart": true}), connect)
	env := store.env(t0, "bench")

	_, err := tl.sample(context.Background(), env)
	require.NoError(t, err)
	assert.Equal(t, 1, connects)

	// the connection dies: the sample fails, the connection is dropped
	db.failAll = errors.New("FATAL: terminating connection due to administrator command")
	_, err = tl.sample(context.Background(), env)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "database: ")
	assert.Contains(t, err.Error(), "activity: ")
	assert.Equal(t, 1, db.closed)

	// the next sample reconnects and re-prepares, but does not reset again
	db.failAll = nil
	_, err = tl.sample(context.Background(), env)
	require.NoError(t, err)
	assert.Equal(t, 2, connects)
	assert.Equal(t, 2, db.countQueries("server_version_num"))
	assert.Equal(t, 1, db.countQueries("pg_stat_statements_reset"))
	assert.Len(t, store.csv(t, "database.csv"), 5)
}

func TestExportError(t *testing.T) {
	db := pg16()
	store := newStore()
	tl := newTool(mustConfig(t, nil), always(db))
	env := store.env(t0, "bench")
	env.Put = func(_ context.Context, name string, _ io.Reader, _ string) error {
		if name == "locks.csv" {
			return errors.New("s3: access denied")
		}
		return nil
	}
	files, err := tl.sample(context.Background(), env)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "locks: export locks.csv: s3: access denied")
	assert.NotContains(t, files, "locks.csv")
	assert.Contains(t, files, "database.csv")
	// the connection itself is fine and kept
	assert.Equal(t, 0, db.closed)
}

func TestDisabledSnapshots(t *testing.T) {
	db := pg16()
	store := newStore()
	tl := newTool(mustConfig(t, map[string]any{"statements": false, "activity": false}), always(db))
	files, err := tl.sample(context.Background(), store.env(t0, "bench"))
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"database.csv", "checkpoints.csv"}, files)
	assert.Equal(t, 0, db.countQueries("create extension"))
	tl.mu.Lock()
	tl.fillDetails()
	tl.mu.Unlock()
	assert.Equal(t, false, tl.details["statements"])
	assert.Equal(t, "disabled by config", tl.details["statementsNote"])
}

func TestStopWithoutStart(t *testing.T) {
	tl := newTool(mustConfig(t, nil), always(pg16()))
	s := tl.Stop(context.Background())
	assert.Equal(t, profiler.StatusFailed, s.Status)
	assert.Equal(t, 0, s.Samples)
}

func TestFileName(t *testing.T) {
	tl := newTool(mustConfig(t, nil), nil)
	assert.Equal(t, "database.csv", tl.fileName("database", 0))
	assert.Equal(t, "1765188000-statements.csv", tl.fileName("statements", 1765188000))
	tl = newTool(mustConfig(t, map[string]any{"label": "olap"}), nil)
	assert.Equal(t, "database-olap.csv", tl.fileName("database", 0))
	assert.Equal(t, "1765188000-statements-olap.csv", tl.fileName("statements", 1765188000))
}
