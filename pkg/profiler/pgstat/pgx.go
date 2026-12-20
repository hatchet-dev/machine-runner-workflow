package pgstat

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// pgxQuerier is the production querier: one pgx connection. A pool is not
// worth it for one query at a time every minute; the tool reconnects when a
// query fails.
type pgxQuerier struct {
	conn *pgx.Conn
}

// connectPgx is the production connector.
func connectPgx(ctx context.Context, url string) (querier, error) {
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse url: %w", err)
	}
	// visible in pg_stat_activity so the tool's own backend can be told apart
	cfg.RuntimeParams["application_name"] = Name
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &pgxQuerier{conn: conn}, nil
}

// Query implements querier. Results are requested in the text format so
// every column (bigint, double precision, numeric, name, text) comes back
// as the string the server prints, without per-type scanning.
func (p *pgxQuerier) Query(ctx context.Context, sql string, args ...any) ([]string, [][]string, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := p.conn.Query(ctx, sql, append([]any{pgx.QueryResultFormats{pgx.TextFormatCode}}, args...)...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var out [][]string
	for rows.Next() {
		raw := rows.RawValues()
		row := make([]string, len(raw))
		for i, v := range raw {
			if v != nil {
				row[i] = string(v)
			}
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	fds := rows.FieldDescriptions()
	cols := make([]string, len(fds))
	for i, fd := range fds {
		cols[i] = fd.Name
	}
	return cols, out, nil
}

// Close implements querier.
func (p *pgxQuerier) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	_ = p.conn.Close(ctx)
}
