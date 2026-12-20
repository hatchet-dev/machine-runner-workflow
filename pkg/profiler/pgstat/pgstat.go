// Package pgstat is the profiler tool that snapshots PostgreSQL statistics
// from the database(s) of the system under test while a benchmark runs. The
// orchestrators the bench compares (Hatchet, Temporal, ...) all bottleneck on
// Postgres sooner or later, and the step logs alone do not say which queries
// were hot or slow, how many backends were waiting on what, or whether the
// checkpointer was thrashing. pgstat records that, as CSV files under
// profiles/pgstat/ in the run's export location, so a run can be studied
// after the fact without having kept the database around:
//
//	<epoch>-statements[-label].csv  top N pg_stat_statements rows by total_exec_time
//	database[-label].csv            pg_stat_database counters, the database size and the
//	                                cluster's pg_stat_wal.wal_bytes, one row per database per sample
//	checkpoints[-label].csv         pg_stat_bgwriter / pg_stat_checkpointer, one row per sample
//	activity[-label].csv            pg_stat_activity backends grouped by state and wait event
//	locks[-label].csv               pg_locks rows not granted
//	<epoch>-tables[-label].csv      pg_stat_user_tables + pg_statio_user_tables (opt-in)
//
// The appended files (database, checkpoints, activity, locks) are kept in
// memory and re-exported whole on every sample so a partial run still has
// a complete file. A run config enables the tool with
//
//	{"tool": "pgstat", "config": {"url": "postgres://user:pw@host:5432/db", "interval": "60s"}}
//
// and the keys documented on Config. Two databases (Hatchet's main and OLAP
// databases, say) are profiled by listing the tool twice with different
// labels.
//
// The database may not be reachable when the tool starts: the stack usually
// comes up in a later step. Start therefore never fails on connectivity; the
// tool connects lazily, retries on every sample and reconnects when a
// query fails. pg_stat_statements is created on the first connection
// (best-effort: without shared_preload_libraries it cannot be queried, in
// which case the statements snapshot is skipped and the Summary says why)
// and optionally reset so the snapshots cover only the run.
package pgstat

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// Name is the registered name of the tool.
const Name = "pgstat"

// DefaultInterval is the sampling interval when the config sets none.
const DefaultInterval = 60 * time.Second

// DefaultTop is how many pg_stat_statements rows a snapshot keeps when the
// config sets no `top`.
const DefaultTop = 100

const (
	connectTimeout = 10 * time.Second
	queryTimeout   = 30 * time.Second
)

func init() {
	profiler.Register(Name, New)
}

// Config is the tool's config map, decoded with profiler.DecodeConfig.
type Config struct {
	// URL is the postgres:// connection URL. Required.
	URL string `json:"url"`
	// Interval is the sampling interval; default 60s.
	Interval profiler.Duration `json:"interval"`
	// Top is how many statements a snapshot keeps, ordered by
	// total_exec_time descending; default 100.
	Top int `json:"top"`
	// ResetOnStart calls pg_stat_statements_reset() on the first successful
	// connection so the snapshots cover only the run. Default false.
	ResetOnStart bool `json:"resetOnStart"`
	// Statements enables the pg_stat_statements snapshot. Default true.
	Statements bool `json:"statements"`
	// Activity enables the pg_stat_activity and pg_locks snapshots. Default
	// true.
	Activity bool `json:"activity"`
	// Database enables the pg_stat_database and checkpointer snapshots.
	// Default true.
	Database bool `json:"database"`
	// Tables enables the pg_stat_user_tables + pg_statio_user_tables
	// snapshot of the connected database (top 50 tables by activity).
	// Default false.
	Tables bool `json:"tables"`
	// Label is appended to every file name ("database-olap.csv") so two
	// pgstat tools in one run do not overwrite each other's files.
	Label string `json:"label"`
}

var labelRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

func defaultConfig() Config {
	return Config{
		Interval:   profiler.Duration(DefaultInterval),
		Top:        DefaultTop,
		Statements: true,
		Activity:   true,
		Database:   true,
	}
}

// ParseConfig decodes and validates a tool config map, applying defaults.
func ParseConfig(cfg map[string]any) (Config, error) {
	c := defaultConfig()
	if err := profiler.DecodeConfig(cfg, &c); err != nil {
		return c, err
	}
	switch {
	case c.URL == "":
		return c, errors.New("config: url is required")
	case !strings.HasPrefix(c.URL, "postgres://") && !strings.HasPrefix(c.URL, "postgresql://"):
		return c, fmt.Errorf("config: url %s must start with postgres:// or postgresql://", redactURL(c.URL))
	case c.Interval <= 0:
		return c, errors.New("config: interval must be positive")
	case c.Top <= 0:
		return c, errors.New("config: top must be positive")
	case c.Label != "" && !labelRe.MatchString(c.Label):
		return c, fmt.Errorf("config: label %q may only contain letters, digits, '_', '.' and '-'", c.Label)
	}
	if _, err := url.Parse(c.URL); err != nil {
		return c, fmt.Errorf("config: url: %w", err)
	}
	return c, nil
}

// New is the tool's profiler.Factory.
func New(cfg map[string]any) (profiler.Profiler, error) {
	c, err := ParseConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", Name, err)
	}
	return newTool(c, connectPgx), nil
}

// querier is the SQL layer the tool runs on: pgx in production, a fake in
// tests. Query returns every value as its text representation ("" for NULL)
// so the CSV writer needs no type knowledge.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (columns []string, rows [][]string, err error)
	Close()
}

// connector opens a querier for a connection URL.
type connector func(ctx context.Context, url string) (querier, error)

// tool is one pgstat instance. The periodic loop and the counters are the
// embedded Collector's; the tool adds the connection, the server facts
// learned on connect and the appended CSV tables.
type tool struct {
	*profiler.Collector
	cfg      Config
	redacted string
	connect  connector
	details  map[string]any

	mu        sync.Mutex
	started   bool
	db        querier
	srv       *server
	resetDone bool
	// statementsNote is why the statements snapshot is skipped ("" when it
	// runs).
	statementsNote string
	// appended are the cumulative CSV tables by file name.
	appended map[string]*csvTable
	// exported are the file names already reported to the Collector.
	exported map[string]bool
	// rows counts exported rows per file (appended files) or per kind
	// (per-epoch snapshots); snapshots counts per-epoch files per kind.
	rows      map[string]int
	snapshots map[string]int
}

func newTool(cfg Config, connect connector) *tool {
	t := &tool{
		cfg:       cfg,
		redacted:  redactURL(cfg.URL),
		connect:   connect,
		details:   map[string]any{},
		appended:  map[string]*csvTable{},
		exported:  map[string]bool{},
		rows:      map[string]int{},
		snapshots: map[string]int{},
	}
	t.Collector = &profiler.Collector{
		ToolName: Name,
		Interval: cfg.Interval.Duration(),
		Sample:   t.sample,
		Final:    t.final,
		Details:  t.details,
		// a baseline right at start, then every interval and once at Stop
		SampleAtStart: true,
	}
	return t
}

// Start implements profiler.Profiler. It only starts the sampling loop: the
// connection is made by the first sample so an unreachable database is a
// counted sample error, not a Start failure.
func (t *tool) Start(ctx context.Context, env profiler.Env) error {
	t.mu.Lock()
	t.started = true
	t.mu.Unlock()
	if err := t.Collector.Start(ctx, env); err != nil {
		return fmt.Errorf("%s: %w", Name, err)
	}
	return nil
}

// Stop implements profiler.Profiler: a last snapshot, the Summary, then the
// connection is closed.
func (t *tool) Stop(ctx context.Context) profiler.Summary {
	t.mu.Lock()
	started := t.started
	t.mu.Unlock()
	if !started {
		return profiler.Summary{Tool: Name, Status: profiler.StatusFailed, Error: "not started", Details: t.details}
	}
	s := t.Collector.Stop(ctx)
	t.mu.Lock()
	t.dropConn()
	t.mu.Unlock()
	return s
}

// sample is the Collector's Sample: connect if needed, then take every
// enabled snapshot. A failing snapshot does not stop the others; the sample
// is still counted as an error.
func (t *tool) sample(ctx context.Context, env profiler.Env) ([]string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	log := logger(env)
	db, err := t.ensureConn(ctx, log)
	if err != nil {
		return nil, err
	}
	now := env.Now().UTC()
	ts := now.Format(time.RFC3339)
	step := env.Step()
	epoch := now.Unix()

	var files []string
	var errs []error
	run := func(kind string, snap func() (string, error)) {
		name, err := snap()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", kind, err))
			return
		}
		if name != "" {
			files = append(files, name)
		}
	}
	if t.cfg.Statements && t.statementsNote == "" {
		run("statements", func() (string, error) { return t.snapshotStatements(ctx, env, db, epoch) })
	}
	if t.cfg.Database {
		run("database", func() (string, error) { return t.snapshotDatabase(ctx, env, db, ts, step) })
		run("checkpoints", func() (string, error) { return t.snapshotCheckpoints(ctx, env, db, ts, step) })
	}
	if t.cfg.Activity {
		run("activity", func() (string, error) { return t.snapshotActivity(ctx, env, db, ts, step) })
		run("locks", func() (string, error) { return t.snapshotLocks(ctx, env, db, ts, step) })
	}
	if t.cfg.Tables {
		run("tables", func() (string, error) { return t.snapshotTables(ctx, env, db, epoch) })
	}
	if len(errs) > 0 {
		// a broken connection is dropped so the next sample reconnects
		if _, _, err := db.Query(ctx, "select 1"); err != nil {
			log.Warn("connection lost, reconnecting on next sample", "error", err)
			t.dropConn()
		}
		return files, errors.Join(errs...)
	}
	return files, nil
}

// final is the Collector's Final: one more snapshot, then the Details.
func (t *tool) final(ctx context.Context, env profiler.Env) ([]string, error) {
	files, err := t.sample(ctx, env)
	t.mu.Lock()
	t.fillDetails()
	t.mu.Unlock()
	return files, err
}

// ensureConn returns the live connection, connecting and preparing the
// server (version, columns, extension) when there is none.
func (t *tool) ensureConn(ctx context.Context, log *slog.Logger) (querier, error) {
	if t.db != nil {
		return t.db, nil
	}
	cctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	db, err := t.connect(cctx, t.cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", t.redacted, err)
	}
	srv, err := t.prepare(ctx, db, log)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("prepare %s: %w", t.redacted, err)
	}
	log.Info("connected", "url", t.redacted, "server", srv.version, "statements", t.statementsNote == "")
	t.db, t.srv = db, srv
	return db, nil
}

// dropConn closes and forgets the connection.
func (t *tool) dropConn() {
	if t.db != nil {
		t.db.Close()
	}
	t.db, t.srv = nil, nil
}

// prepare learns the server version and the columns of the statistics
// views it reads (they change across major versions), and sets up
// pg_stat_statements when the statements snapshot is enabled.
func (t *tool) prepare(ctx context.Context, db querier, log *slog.Logger) (*server, error) {
	// the extension is created before the views are described, so a fresh
	// database (no pg_stat_statements view yet) is described with it
	note := ""
	if t.cfg.Statements {
		if _, _, err := db.Query(ctx, "create extension if not exists pg_stat_statements"); err != nil {
			note = fmt.Sprintf("create extension failed: %v", err)
		}
	}
	srv, err := describeServer(ctx, db)
	if err != nil {
		return nil, err
	}
	if !t.cfg.Statements {
		return srv, nil
	}
	if note != "" {
		// fall through to the note handling below
	} else if _, _, err := db.Query(ctx, "select 1 from pg_stat_statements limit 1"); err != nil {
		// the extension exists but is not in shared_preload_libraries
		note = fmt.Sprintf("pg_stat_statements not queryable: %v", err)
	} else if _, ok := statementsTotalColumn(srv); !ok {
		note = "pg_stat_statements has neither total_exec_time nor total_time; unknown version"
	}
	if note != "" {
		if t.statementsNote == "" {
			log.Warn("pg_stat_statements unavailable, skipping statements snapshots", "reason", note)
		}
		t.statementsNote = note
		return srv, nil
	}
	t.statementsNote = ""
	if t.cfg.ResetOnStart && !t.resetDone {
		if _, _, err := db.Query(ctx, "select pg_stat_statements_reset()"); err != nil {
			// not fatal: the snapshots then include history before the run
			log.Warn("pg_stat_statements_reset failed", "error", err)
			t.details["resetError"] = err.Error()
		}
		// one reset per run, not per reconnect
		t.resetDone = true
	}
	return srv, nil
}

// fillDetails writes the Summary details. It runs under t.mu.
func (t *tool) fillDetails() {
	d := t.details
	d["url"] = t.redacted
	d["interval"] = t.cfg.Interval.Duration().String()
	d["top"] = t.cfg.Top
	d["resetOnStart"] = t.cfg.ResetOnStart
	if t.cfg.Label != "" {
		d["label"] = t.cfg.Label
	}
	if t.srv != nil {
		d["serverVersion"] = t.srv.version
		d["serverVersionNum"] = t.srv.versionNum
	}
	switch {
	case !t.cfg.Statements:
		d["statements"] = false
		d["statementsNote"] = "disabled by config"
	case t.statementsNote != "":
		d["statements"] = false
		d["statementsNote"] = t.statementsNote
	case t.srv == nil:
		d["statements"] = false
		d["statementsNote"] = "never connected"
	default:
		d["statements"] = true
	}
	rows := map[string]int{}
	for k, v := range t.rows {
		rows[k] = v
	}
	d["rows"] = rows
	snaps := map[string]int{}
	for k, v := range t.snapshots {
		snaps[k] = v
	}
	d["snapshots"] = snaps
}

// fileName builds "<epoch>-<kind>[-label].csv", or "<kind>[-label].csv"
// when epoch is 0.
func (t *tool) fileName(kind string, epoch int64) string {
	var b strings.Builder
	if epoch > 0 {
		fmt.Fprintf(&b, "%d-", epoch)
	}
	b.WriteString(kind)
	if t.cfg.Label != "" {
		b.WriteString("-")
		b.WriteString(t.cfg.Label)
	}
	b.WriteString(".csv")
	return b.String()
}

// export writes a table under name. It returns the name the first time the
// name is exported (re-exports of an appended file are not new files) and
// "" afterwards.
func (t *tool) export(ctx context.Context, env profiler.Env, name string, tbl *csvTable) (string, error) {
	b, err := tbl.bytes()
	if err != nil {
		return "", fmt.Errorf("encode %s: %w", name, err)
	}
	if err := env.Put(ctx, name, bytes.NewReader(b), "text/csv"); err != nil {
		return "", fmt.Errorf("export %s: %w", name, err)
	}
	if t.exported[name] {
		return "", nil
	}
	t.exported[name] = true
	return name, nil
}

// redactURL replaces the password of a connection URL (in the userinfo and
// in a password= query parameter) so it can be logged and put in the
// manifest.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<unparseable url>"
	}
	if _, has := u.User.Password(); has {
		u.User = url.UserPassword(u.User.Username(), "xxxxx")
	}
	if q := u.Query(); q.Has("password") {
		q.Set("password", "xxxxx")
		u.RawQuery = q.Encode()
	}
	return u.String()
}

func logger(env profiler.Env) *slog.Logger {
	if env.Logger != nil {
		return env.Logger
	}
	return slog.New(slog.DiscardHandler)
}
