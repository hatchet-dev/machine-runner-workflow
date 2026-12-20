package pgstat

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/profiler"
)

// maxQueryLen is how much of a statement's text a snapshot keeps.
const maxQueryLen = 2000

// tablesTop is how many tables the tables snapshot keeps.
const tablesTop = 50

// statisticsViews are the views whose column sets differ across major
// versions and are therefore read from information_schema on connect.
var statisticsViews = []string{"pg_stat_statements", "pg_stat_database", "pg_stat_bgwriter", "pg_stat_checkpointer", "pg_stat_wal"}

// server is what prepare learns about the connected server.
type server struct {
	// versionNum is server_version_num (160004 for 16.4).
	versionNum int
	// version is version()'s text.
	version string
	// columns are the columns of each statistics view that exists.
	columns map[string]map[string]bool
}

func (s *server) has(view, column string) bool { return s.columns[view][column] }

// describeServer reads the version and the statistics views' columns.
func describeServer(ctx context.Context, db querier) (*server, error) {
	_, rows, err := db.Query(ctx, "select current_setting('server_version_num')::int, version()")
	if err != nil {
		return nil, fmt.Errorf("server version: %w", err)
	}
	if len(rows) != 1 || len(rows[0]) != 2 {
		return nil, fmt.Errorf("server version: expected 1 row of 2 columns, got %d rows", len(rows))
	}
	num, err := strconv.Atoi(rows[0][0])
	if err != nil {
		return nil, fmt.Errorf("server version %q: %w", rows[0][0], err)
	}
	srv := &server{versionNum: num, version: rows[0][1], columns: map[string]map[string]bool{}}
	quoted := make([]string, len(statisticsViews))
	for i, v := range statisticsViews {
		quoted[i] = "'" + v + "'"
	}
	_, rows, err = db.Query(ctx, "select table_name, column_name from information_schema.columns where table_name in ("+strings.Join(quoted, ", ")+")")
	if err != nil {
		return nil, fmt.Errorf("statistics view columns: %w", err)
	}
	for _, r := range rows {
		if len(r) != 2 {
			return nil, fmt.Errorf("statistics view columns: expected 2 columns, got %d", len(r))
		}
		if srv.columns[r[0]] == nil {
			srv.columns[r[0]] = map[string]bool{}
		}
		srv.columns[r[0]][r[1]] = true
	}
	return srv, nil
}

// selectList returns one expression per wanted column, aliased to the
// wanted name so result columns line up with the CSV header: the column
// itself when the view has it, its fallback (an older name for the same
// counter) when that exists, NULL otherwise.
func selectList(srv *server, view, alias string, wanted []string, fallbacks map[string]string) []string {
	exprs := make([]string, len(wanted))
	for i, w := range wanted {
		switch {
		case srv.has(view, w):
			exprs[i] = alias + "." + w
		case fallbacks[w] != "" && srv.has(view, fallbacks[w]):
			exprs[i] = alias + "." + fallbacks[w] + " as " + w
		default:
			exprs[i] = "NULL as " + w
		}
	}
	return exprs
}

// statementColumns are the pg_stat_statements counters a snapshot keeps,
// in output order; datname, rolname and query follow.
var statementColumns = []string{
	"queryid", "calls", "total_exec_time", "mean_exec_time", "min_exec_time", "max_exec_time", "stddev_exec_time",
	"rows", "shared_blks_hit", "shared_blks_read", "shared_blks_dirtied", "shared_blks_written",
	"temp_blks_read", "temp_blks_written", "wal_records", "wal_bytes",
}

// statementFallbacks map the PG13+ names to the pre-13 ones.
var statementFallbacks = map[string]string{
	"total_exec_time":  "total_time",
	"mean_exec_time":   "mean_time",
	"min_exec_time":    "min_time",
	"max_exec_time":    "max_time",
	"stddev_exec_time": "stddev_time",
}

// statementsTotalColumn is the column snapshots are ordered by, in the
// server's naming.
func statementsTotalColumn(srv *server) (string, bool) {
	for _, c := range []string{"total_exec_time", "total_time"} {
		if srv.has("pg_stat_statements", c) {
			return c, true
		}
	}
	return "", false
}

// snapshotStatements writes <epoch>-statements[-label].csv.
func (t *tool) snapshotStatements(ctx context.Context, env profiler.Env, db querier, epoch int64) (string, error) {
	exprs := selectList(t.srv, "pg_stat_statements", "s", statementColumns, statementFallbacks)
	orderBy := slices.Index(statementColumns, "total_exec_time") + 1
	sql := "select " + strings.Join(exprs, ", ") + ", d.datname, r.rolname, s.query" +
		" from pg_stat_statements s" +
		" left join pg_database d on d.oid = s.dbid" +
		" left join pg_roles r on r.oid = s.userid" +
		" order by " + strconv.Itoa(orderBy) + " desc nulls last limit $1"
	_, rows, err := db.Query(ctx, sql, int64(t.cfg.Top))
	if err != nil {
		return "", err
	}
	header := append(slices.Clone(statementColumns), "datname", "rolname", "query")
	tbl := newCSVTable(header)
	for _, r := range rows {
		if len(r) != len(header) {
			return "", fmt.Errorf("expected %d columns, got %d", len(header), len(r))
		}
		r = slices.Clone(r)
		r[len(r)-1] = normalizeQuery(r[len(r)-1])
		tbl.rows = append(tbl.rows, r)
	}
	name := t.fileName("statements", epoch)
	t.rows["statements"] += len(tbl.rows)
	t.snapshots["statements"]++
	return t.export(ctx, env, name, tbl)
}

// normalizeQuery collapses whitespace and truncates to maxQueryLen runes.
func normalizeQuery(q string) string {
	q = strings.Join(strings.Fields(q), " ")
	if r := []rune(q); len(r) > maxQueryLen {
		return string(r[:maxQueryLen])
	}
	return q
}

// databaseColumns are the pg_stat_database counters kept per sample; the
// last three exist from PG14 and are empty before.
var databaseColumns = []string{
	"numbackends", "xact_commit", "xact_rollback", "blks_read", "blks_hit",
	"tup_returned", "tup_fetched", "tup_inserted", "tup_updated", "tup_deleted",
	"conflicts", "temp_files", "temp_bytes", "deadlocks", "blk_read_time", "blk_write_time",
	"active_time", "idle_in_transaction_time", "sessions",
}

// databaseExtraColumns follow the pg_stat_database counters in
// database[-label].csv: db_size_bytes is pg_database_size(datname) (empty
// when the role may not connect to that database); wal_bytes is the
// cluster-wide pg_stat_wal.wal_bytes (PG14+, empty before), the same on
// every row of a sample, so WAL volume over time is available even without
// pg_stat_statements.
var databaseExtraColumns = []string{"db_size_bytes", "wal_bytes"}

// snapshotDatabase appends to database[-label].csv one row per non-template
// database.
func (t *tool) snapshotDatabase(ctx context.Context, env profiler.Env, db querier, ts, step string) (string, error) {
	exprs := selectList(t.srv, "pg_stat_database", "s", databaseColumns, nil)
	exprs = append(exprs, "case when has_database_privilege(d.datname, 'CONNECT') then pg_database_size(d.datname) end as db_size_bytes")
	if t.srv.has("pg_stat_wal", "wal_bytes") {
		exprs = append(exprs, "(select w.wal_bytes from pg_stat_wal w) as wal_bytes")
	} else {
		exprs = append(exprs, "NULL as wal_bytes")
	}
	sql := "select d.datname, " + strings.Join(exprs, ", ") +
		" from pg_stat_database s join pg_database d on d.oid = s.datid" +
		" where not d.datistemplate order by d.datname"
	_, rows, err := db.Query(ctx, sql)
	if err != nil {
		return "", err
	}
	name := t.fileName("database", 0)
	columns := append(slices.Clone(databaseColumns), databaseExtraColumns...)
	tbl := t.appendedTable(name, append([]string{"ts", "step", "datname"}, columns...))
	for _, r := range rows {
		if len(r) != len(columns)+1 {
			return "", fmt.Errorf("expected %d columns, got %d", len(columns)+1, len(r))
		}
		tbl.rows = append(tbl.rows, append([]string{ts, step}, r...))
	}
	t.rows[name] = len(tbl.rows)
	return t.export(ctx, env, name, tbl)
}

// checkpointColumns are the checkpointer / bgwriter counters kept per
// sample, named as pg_stat_bgwriter named them before PG17.
var checkpointColumns = []string{
	"checkpoints_timed", "checkpoints_req", "checkpoint_write_time", "checkpoint_sync_time",
	"buffers_checkpoint", "buffers_clean", "buffers_backend", "buffers_alloc",
}

// checkpointerColumns are the checkpointColumns that moved to
// pg_stat_checkpointer in PG17, with their names there.
var checkpointerColumns = map[string]string{
	"checkpoints_timed":     "num_timed",
	"checkpoints_req":       "num_requested",
	"checkpoint_write_time": "write_time",
	"checkpoint_sync_time":  "sync_time",
	"buffers_checkpoint":    "buffers_written",
}

// snapshotCheckpoints appends one row to checkpoints[-label].csv. Before
// PG17 everything is in pg_stat_bgwriter; from PG17 the checkpoint counters
// are in pg_stat_checkpointer (and buffers_backend is gone).
func (t *tool) snapshotCheckpoints(ctx context.Context, env profiler.Env, db querier, ts, step string) (string, error) {
	var sql string
	if len(t.srv.columns["pg_stat_checkpointer"]) > 0 {
		var fromCheckpointer, fromBgwriter []string
		for _, c := range checkpointColumns {
			if checkpointerColumns[c] != "" {
				fromCheckpointer = append(fromCheckpointer, c)
			} else {
				fromBgwriter = append(fromBgwriter, c)
			}
		}
		exprs := selectList(t.srv, "pg_stat_checkpointer", "c", fromCheckpointer, checkpointerColumns)
		exprs = append(exprs, selectList(t.srv, "pg_stat_bgwriter", "b", fromBgwriter, nil)...)
		sql = "select " + strings.Join(exprs, ", ") + " from pg_stat_checkpointer c, pg_stat_bgwriter b"
	} else {
		exprs := selectList(t.srv, "pg_stat_bgwriter", "b", checkpointColumns, nil)
		sql = "select " + strings.Join(exprs, ", ") + " from pg_stat_bgwriter b"
	}
	_, rows, err := db.Query(ctx, sql)
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0]) != len(checkpointColumns) {
		return "", fmt.Errorf("expected 1 row of %d columns, got %d rows", len(checkpointColumns), len(rows))
	}
	name := t.fileName("checkpoints", 0)
	tbl := t.appendedTable(name, append([]string{"ts", "step"}, checkpointColumns...))
	tbl.rows = append(tbl.rows, append([]string{ts, step}, rows[0]...))
	t.rows[name] = len(tbl.rows)
	return t.export(ctx, env, name, tbl)
}

// snapshotActivity appends to activity[-label].csv the client backends
// grouped by state and wait event, plus a "<total>" row. The tool's own
// connection is left out.
func (t *tool) snapshotActivity(ctx context.Context, env profiler.Env, db querier, ts, step string) (string, error) {
	sql := "select coalesce(state, ''), coalesce(wait_event_type, ''), coalesce(wait_event, ''), count(*)" +
		" from pg_stat_activity where backend_type = 'client backend' and pid <> pg_backend_pid()" +
		" group by 1, 2, 3 order by 4 desc, 1, 2, 3"
	_, rows, err := db.Query(ctx, sql)
	if err != nil {
		return "", err
	}
	name := t.fileName("activity", 0)
	tbl := t.appendedTable(name, []string{"ts", "step", "state", "wait_event_type", "wait_event", "count"})
	total := 0
	for _, r := range rows {
		if len(r) != 4 {
			return "", fmt.Errorf("expected 4 columns, got %d", len(r))
		}
		n, err := strconv.Atoi(r[3])
		if err != nil {
			return "", fmt.Errorf("count %q: %w", r[3], err)
		}
		total += n
		tbl.rows = append(tbl.rows, append([]string{ts, step}, r...))
	}
	tbl.rows = append(tbl.rows, []string{ts, step, "<total>", "", "", strconv.Itoa(total)})
	t.rows[name] = len(tbl.rows)
	return t.export(ctx, env, name, tbl)
}

// snapshotLocks appends to locks[-label].csv the number of pg_locks rows
// not granted.
func (t *tool) snapshotLocks(ctx context.Context, env profiler.Env, db querier, ts, step string) (string, error) {
	_, rows, err := db.Query(ctx, "select count(*) from pg_locks where not granted")
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || len(rows[0]) != 1 {
		return "", fmt.Errorf("expected 1 row of 1 column, got %d rows", len(rows))
	}
	name := t.fileName("locks", 0)
	tbl := t.appendedTable(name, []string{"ts", "step", "locks_waiting"})
	tbl.rows = append(tbl.rows, []string{ts, step, rows[0][0]})
	t.rows[name] = len(tbl.rows)
	return t.export(ctx, env, name, tbl)
}

// tableColumns are the pg_stat_user_tables and pg_statio_user_tables
// counters a tables snapshot keeps.
var tableColumns = []string{
	"schemaname", "relname",
	"seq_scan", "seq_tup_read", "idx_scan", "idx_tup_fetch",
	"n_tup_ins", "n_tup_upd", "n_tup_del", "n_tup_hot_upd", "n_live_tup", "n_dead_tup", "n_mod_since_analyze",
	"vacuum_count", "autovacuum_count", "analyze_count", "autoanalyze_count",
	"heap_blks_read", "heap_blks_hit", "idx_blks_read", "idx_blks_hit", "toast_blks_read", "toast_blks_hit",
}

// snapshotTables writes <epoch>-tables[-label].csv: the connected
// database's busiest tables by writes and scans.
func (t *tool) snapshotTables(ctx context.Context, env profiler.Env, db querier, epoch int64) (string, error) {
	cols := make([]string, len(tableColumns))
	for i, c := range tableColumns {
		alias := "t"
		if strings.HasSuffix(c, "_blks_read") || strings.HasSuffix(c, "_blks_hit") {
			alias = "i"
		}
		cols[i] = alias + "." + c
	}
	sql := "select " + strings.Join(cols, ", ") +
		" from pg_stat_user_tables t join pg_statio_user_tables i on i.relid = t.relid" +
		" order by coalesce(t.n_tup_ins, 0) + coalesce(t.n_tup_upd, 0) + coalesce(t.n_tup_del, 0)" +
		" + coalesce(t.seq_scan, 0) + coalesce(t.idx_scan, 0) desc, t.schemaname, t.relname limit $1"
	_, rows, err := db.Query(ctx, sql, int64(tablesTop))
	if err != nil {
		return "", err
	}
	tbl := newCSVTable(tableColumns)
	for _, r := range rows {
		if len(r) != len(tableColumns) {
			return "", fmt.Errorf("expected %d columns, got %d", len(tableColumns), len(r))
		}
		tbl.rows = append(tbl.rows, r)
	}
	name := t.fileName("tables", epoch)
	t.rows["tables"] += len(tbl.rows)
	t.snapshots["tables"]++
	return t.export(ctx, env, name, tbl)
}

// appendedTable returns the cumulative table for name, creating it.
func (t *tool) appendedTable(name string, header []string) *csvTable {
	tbl := t.appended[name]
	if tbl == nil {
		tbl = newCSVTable(header)
		t.appended[name] = tbl
	}
	return tbl
}

// csvTable is a header and rows, encoded whole on export.
type csvTable struct {
	header []string
	rows   [][]string
}

func newCSVTable(header []string) *csvTable { return &csvTable{header: header} }

func (c *csvTable) bytes() ([]byte, error) {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if err := w.Write(c.header); err != nil {
		return nil, err
	}
	if err := w.WriteAll(c.rows); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
