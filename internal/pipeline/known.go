package pipeline

import (
	"context"
	"fmt"

	"github.com/thealexjo/binwave/internal/checkpoint"
	"github.com/thealexjo/binwave/internal/schema"
	chsink "github.com/thealexjo/binwave/internal/sink/clickhouse"
)

// knownBatch is how many tables a restart (resuming the saved resyncs) and the first start of an initial
// load (deciding what it covers) read at once, from ClickHouse and from the source: a few queries a batch
// instead of several a table, which on a source of thousands of tables is minutes before the stream is
// read; and a bound on what is held in memory meanwhile.
const knownBatch = 500

// known is what was read at once of the tables of a batch: in ClickHouse by target database, and the
// definitions of the source tables by "database.table".
type known struct {
	surveys  map[string]*chsink.Survey
	defs     map[string]*schema.Table
	problems map[string]error
	// touched are the ClickHouse tables, by "database.table", of the tables of the batch handled so far.
	// A table that shares one with them reads it again: what was read of it may have changed (two source
	// tables into one ClickHouse table is refused by the table checks, TBL401, but those run later).
	touched map[string]bool
}

// knownTable is a source table of a batch, with its ClickHouse table and shadow table.
type knownTable struct {
	source            string
	tdb, table, other string
}

// readKnown reads the tables of a batch. Each read is tried once: what it does not get (ClickHouse or the
// source failed, or a source that cannot describe tables) is read table by table, with the retries and the
// handling of failures that reading one table has.
func (p *Pipeline) readKnown(ctx context.Context, tables []knownTable) (*known, error) {
	k := &known{surveys: map[string]*chsink.Survey{}, defs: map[string]*schema.Table{}, problems: map[string]error{}, touched: map[string]bool{}}
	names, sources := map[string][]string{}, map[string][]string{}
	for _, t := range tables {
		names[t.tdb] = append(names[t.tdb], t.table, t.other)
		db, table, _ := cutQualified(t.source)
		sources[db] = append(sources[db], table)
	}
	for tdb, list := range names {
		var sv *chsink.Survey
		err := p.attempt(ctx, p.retry.AttemptTimeout, func(actx context.Context) error {
			var err error
			sv, err = p.d.Sink.Survey(actx, tdb, list)
			return err
		})
		if ctx.Err() != nil {
			return nil, fmt.Errorf("read the tables of %s: %w", tdb, ctx.Err())
		}
		if err != nil {
			p.log.Warn("tables not read at once, reading them one by one", "database", tdb, "error", err)
			continue
		}
		k.surveys[tdb] = sv
	}
	if p.d.Snapshot == nil {
		return k, nil
	}
	for db, list := range sources {
		var defs map[string]*schema.Table
		var problems map[string]error
		err := p.attempt(ctx, p.retry.AttemptTimeout, func(actx context.Context) error {
			var err error
			defs, problems, err = p.d.Snapshot.TableDefinitions(actx, db, list)
			return err
		})
		if ctx.Err() != nil {
			return nil, fmt.Errorf("describe the tables of %s: %w", db, ctx.Err())
		}
		if err != nil {
			p.log.Warn("source tables not described at once, describing them one by one", "database", db, "error", err)
			continue
		}
		for name, def := range defs {
			k.defs[db+"."+name] = def
		}
		for name, problem := range problems {
			k.problems[db+"."+name] = problem
		}
	}
	return k, nil
}

// survey is the survey of the ClickHouse tables of a source table, nil when another table of the batch
// handled before shares one of them, or nothing was read.
func (k *known) survey(t knownTable) *chsink.Survey {
	if k == nil || k.touched[t.tdb+"."+t.table] || k.touched[t.tdb+"."+t.other] {
		return nil
	}
	return k.surveys[t.tdb]
}

// handled records that a source table was handled: its ClickHouse tables may have changed since they were read.
func (k *known) handled(t knownTable) {
	if k != nil {
		k.touched[t.tdb+"."+t.table], k.touched[t.tdb+"."+t.other] = true, true
	}
}

// definition is the definition of a source table as it was read, or what it was refused for; read is
// false when it was not read.
func (k *known) definition(source string) (def *schema.Table, read bool, problem error) {
	if k == nil {
		return nil, false, nil
	}
	if problem, ok := k.problems[source]; ok {
		return nil, true, problem
	}
	def, read = k.defs[source]
	return def, read, nil
}

// resyncTable is the source table of a saved resync with its ClickHouse tables.
func (p *Pipeline) resyncTable(st checkpoint.Resync) knownTable {
	db, name, _ := cutQualified(st.Table)
	tdb, ttable := chsink.TargetName(p.cfg, db, name)
	return knownTable{source: st.Table, tdb: tdb, table: ttable, other: st.Shadow}
}

// describe is the definition of a source table: as the batch read it, or read now.
func (p *Pipeline) describe(ctx context.Context, k *known, source string) (*schema.Table, error) {
	if def, read, problem := k.definition(source); read {
		return def, problem
	}
	db, name, _ := cutQualified(source)
	return p.tableDefinition(ctx, db, name)
}
