package clickhouse

import (
	"context"
	"fmt"
	"strings"
)

// tableFacts is what binwave reads of a table to take it for its writes: whether it is there, its
// comment and UUID, its engine and sort key, and its columns in order. No columns: the table is not there.
type tableFacts struct {
	swapTable
	engineFull, sortingKey string
	columns                []columnDef
}

// readFacts reads the tables of the names of a database in two queries, whatever their number. A name
// that is not in the result has no table.
func (c *Client) readFacts(ctx context.Context, database string, names []string) (map[string]tableFacts, error) {
	in := nameList(names)
	got := make(map[string]tableFacts, len(names))
	rows, err := c.conn.Query(ctx, "SELECT name, comment, toString(uuid), engine_full, sorting_key FROM system.tables WHERE database = "+
		stringLiteral(database)+" AND name IN ("+in+")")
	if err != nil {
		return nil, fmt.Errorf("read the tables of %s: %w", database, err)
	}
	for rows.Next() {
		var name string
		f := tableFacts{swapTable: swapTable{exists: true}}
		if err := rows.Scan(&name, &f.comment, &f.uuid, &f.engineFull, &f.sortingKey); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("read the tables of %s: %w", database, err)
		}
		got[name] = f
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return nil, fmt.Errorf("read the tables of %s: %w", database, err)
	}

	rows, err = c.conn.Query(ctx, "SELECT table, name, type, default_kind, default_expression, comment FROM system.columns WHERE database = "+
		stringLiteral(database)+" AND table IN ("+in+") ORDER BY table, position")
	if err != nil {
		return nil, fmt.Errorf("read the columns of the tables of %s: %w", database, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var table string
		var d columnDef
		if err := rows.Scan(&table, &d.name, &d.typ, &d.kind, &d.expression, &d.comment); err != nil {
			return nil, fmt.Errorf("read the columns of the tables of %s: %w", database, err)
		}
		// A table made between the two queries has columns and no row of system.tables: not taken as there.
		if f, ok := got[table]; ok {
			f.columns = append(f.columns, d)
			got[table] = f
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the columns of the tables of %s: %w", database, err)
	}
	return got, nil
}

// readTable reads one table: readFacts of its name.
func (c *Client) readTable(ctx context.Context, database, table string) (tableFacts, error) {
	got, err := c.readFacts(ctx, database, []string{table})
	return got[table], err
}

func nameList(names []string) string {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = stringLiteral(n)
	}
	return strings.Join(quoted, ", ")
}

// Survey is what ClickHouse held of some tables of a database at one moment, read at once: SwapMarks and
// Ensure answer from it instead of reading each table again (SwapRequest.Known, DDL.Known), so that work
// over thousands of tables (resuming the resyncs of a large initial load) costs a few queries, not a few
// per table. It holds only until a table it covers is changed: what changes a table reads it again.
type Survey struct {
	database string
	asked    map[string]bool
	tables   map[string]tableFacts
}

// Survey reads the tables of the names of a database. The exchanges that run in it are read first, as
// SwapMarks does: one that runs may end while the tables are read, and what was read before its end
// would be taken for the state after it. While one runs, the survey answers for nothing, and every table
// is read when it is needed; one that ends after it was read ended before the tables were.
func (c *Client) Survey(ctx context.Context, database string, names []string) (*Survey, error) {
	s := &Survey{database: database, asked: make(map[string]bool, len(names))}
	if len(names) == 0 {
		return s, nil
	}
	exchanging, err := c.exchanging(ctx, database)
	if err != nil {
		return nil, err
	}
	if exchanging {
		return s, nil
	}
	tables, err := c.readFacts(ctx, database, names)
	if err != nil {
		return nil, err
	}
	s.tables = tables
	for _, n := range names {
		s.asked[n] = true
	}
	return s, nil
}

// exchanging reports whether an exchange of a table of the database runs.
func (c *Client) exchanging(ctx context.Context, database string) (bool, error) {
	var n uint64
	row := c.conn.QueryRow(ctx, "SELECT count() FROM system.processes WHERE startsWith(query_id, "+
		stringLiteral(ExchangeQueryID(database, ""))+")")
	if err := row.Scan(&n); err != nil {
		return false, fmt.Errorf("read the queries that run: %w", err)
	}
	return n > 0, nil
}

// facts is what the survey holds of a table; false when it does not cover it.
func (s *Survey) facts(database, table string) (tableFacts, bool) {
	if s == nil || s.database != database || !s.asked[table] {
		return tableFacts{}, false
	}
	return s.tables[table], true
}

// marks is SwapMarks of the survey; false when it does not cover both tables.
func (s *Survey) marks(req SwapRequest) (SwapMarks, bool) {
	t, okTable := s.facts(req.Database, req.Table)
	sh, okShadow := s.facts(req.Database, req.Shadow)
	if !okTable || !okShadow {
		return SwapMarks{}, false
	}
	return marksOf(req, t.swapTable, sh.swapTable), true
}
