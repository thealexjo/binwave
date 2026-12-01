package clickhouse

import (
	"context"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// TestASurveyAnswersOnlyForWhatItRead: a survey answers for the tables it read in its database, also that
// one of them is not there, and for nothing else.
func TestASurveyAnswersOnlyForWhatItRead(t *testing.T) {
	sv := &Survey{
		database: "replica",
		asked:    map[string]bool{"kv": true, "kv__resync": true, "kv2": true, "kv2__resync": true},
		tables: map[string]tableFacts{
			"kv":         {swapTable: swapTable{exists: true, uuid: "u-table"}},
			"kv__resync": {swapTable: swapTable{exists: true, comment: ResyncMarker("kv"), uuid: "u-shadow"}},
			"kv2":        {swapTable: swapTable{exists: true}},
		},
	}

	if f, ok := sv.facts("replica", "kv2__resync"); !ok || f.exists {
		t.Errorf("a table read and not there = %+v, %v, want known not to be there", f, ok)
	}
	for _, c := range []struct{ database, table string }{{"replica", "other"}, {"warehouse", "kv"}} {
		if _, ok := sv.facts(c.database, c.table); ok {
			t.Errorf("%s.%s: the survey answers for a table it did not read", c.database, c.table)
		}
	}
	if _, ok := (*Survey)(nil).facts("replica", "kv"); ok {
		t.Error("no survey answers")
	}

	req := SwapRequest{Database: "replica", Table: "kv", Shadow: "kv__resync", ShadowUUID: "u-shadow"}
	if got, ok := sv.marks(req); !ok || got != (SwapMarks{Shadow: true, ShadowExists: true}) {
		t.Errorf("marks = %+v, %v, want the shadow table binwave made", got, ok)
	}
	req.Table, req.Shadow = "kv", "other__resync"
	if _, ok := sv.marks(req); ok {
		t.Error("marks of a shadow table the survey did not read: answered by it, want read")
	}
}

// TestASurveyTakenDuringAnExchangeAnswersNothing: an exchange sent before a restart and still running
// when a survey begins may end while the survey reads: the tables read before its end would be taken
// for the state after it (the shadow table not swapped in yet). The survey then answers nothing, and
// every table is read when it is needed, after the exchange.
func TestASurveyTakenDuringAnExchangeAnswersNothing(t *testing.T) {
	conn := &exchangingConn{running: true}
	c := &Client{conn: conn}
	sv, err := c.Survey(context.Background(), "replica", []string{"kv", "kv__resync"})
	if err != nil {
		t.Fatal(err)
	}
	if f, ok := sv.facts("replica", "kv__resync"); ok {
		t.Errorf("the survey answers for the shadow table with %+v, read while an exchange ran", f)
	}
	req := SwapRequest{Database: "replica", Table: "kv", Shadow: "kv__resync", ShadowUUID: "u-shadow"}
	if got, ok := sv.marks(req); ok {
		t.Errorf("the survey answers the marks with %+v, read while an exchange ran", got)
	}
}

// exchangingConn is ClickHouse with an exchange of replica.kv running, which ends when system.tables is
// read: what it answers there is the state before the exchange.
type exchangingConn struct {
	driver.Conn
	running bool
}

func (c *exchangingConn) QueryRow(_ context.Context, query string, _ ...any) driver.Row {
	var n uint64
	if c.running && strings.Contains(query, "system.processes") && strings.Contains(query, ExchangeQueryID("replica", "")) {
		n = 1
	}
	return countRow(n)
}

func (c *exchangingConn) Query(_ context.Context, query string, _ ...any) (driver.Rows, error) {
	switch {
	case strings.Contains(query, "system.tables"):
		c.running = false
		return &fakeRows{rows: [][]string{
			{"kv", "", "u-table", "ReplacingMergeTree", "k"},
			{"kv__resync", ResyncMarker("kv"), "u-shadow", "ReplacingMergeTree", "k"},
		}}, nil
	default:
		return &fakeRows{}, nil
	}
}

// fakeRows are rows of strings, scanned into *string.
type fakeRows struct {
	driver.Rows
	rows [][]string
	at   int
}

func (r *fakeRows) Next() bool { r.at++; return r.at <= len(r.rows) }

func (r *fakeRows) Scan(dest ...any) error {
	for i, d := range dest {
		*d.(*string) = r.rows[r.at-1][i]
	}
	return nil
}

func (r *fakeRows) Err() error   { return nil }
func (r *fakeRows) Close() error { return nil }

// countRow is the row of a count() query.
type countRow uint64

func (r countRow) Scan(dest ...any) error { *dest[0].(*uint64) = uint64(r); return nil }
func (r countRow) Err() error             { return nil }
func (r countRow) ScanStruct(any) error   { return nil }
