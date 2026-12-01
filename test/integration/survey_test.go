//go:build integration

package integration

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/thealexjo/binwave/internal/event"
	chsink "github.com/thealexjo/binwave/internal/sink/clickhouse"
	"github.com/thealexjo/binwave/test/testenv"
)

// TestASurveyAnswersAsAReadOfTheTablesWould: SwapMarks and Ensure given a survey answer what they answer
// reading the tables themselves, for every state a restart finds a resync in, and the answer comes from the
// survey: a table dropped after it was made is still there to them.
func TestASurveyAnswersAsAReadOfTheTablesWould(t *testing.T) {
	t.Parallel()
	ch := testenv.StartClickHouse(t)
	sink := openSink(t, ch)
	ctx := context.Background()
	const mine, other = "0a000000-0000-4000-8000-00000000001a", "0b000000-0000-4000-8000-00000000001b"

	// kv: the table and its shadow table of the UUID mine. kv2: only the table. kv3: a shadow table made by
	// hand, without the marker. kv4: a table that does not match the source, nothing else.
	table := resolveTable(t, kvTable(), nil)
	if err := sink.Ensure(ctx, table, additive); err != nil {
		t.Fatal(err)
	}
	insertKV(t, sink, table, kvRows(event.Insert, nil, []any{int32(1), "old"}), 10)
	shadow := resolveTable(t, kvTable(), nil)
	shadow.Name, shadow.Comment, shadow.UUID = "kv__resync", chsink.ResyncMarker("kv"), mine
	if err := sink.Ensure(ctx, shadow, additive); err != nil {
		t.Fatal(err)
	}
	only := resolveTable(t, kvTable(), nil)
	only.Name = "kv2"
	if err := sink.Ensure(ctx, only, additive); err != nil {
		t.Fatal(err)
	}
	execCH(t, ch,
		"CREATE TABLE replica.kv3__resync (k Int32) ENGINE = MergeTree ORDER BY k",
		"CREATE TABLE replica.kv4 (k String) ENGINE = MergeTree ORDER BY k")

	names := []string{"kv", "kv__resync", "kv2", "kv2__resync", "kv3", "kv3__resync", "kv4", "kv4__resync"}
	sv, err := sink.Survey(ctx, "replica", names)
	if err != nil {
		t.Fatal(err)
	}

	requests := []chsink.SwapRequest{
		{Source: "shop.kv", Database: "replica", Table: "kv", Shadow: "kv__resync", ShadowUUID: mine},
		{Source: "shop.kv", Database: "replica", Table: "kv", Shadow: "kv__resync", ShadowUUID: other},
		{Source: "shop.kv", Database: "replica", Table: "kv", Shadow: "kv__resync"},
		{Source: "shop.kv2", Database: "replica", Table: "kv2", Shadow: "kv2__resync", ShadowUUID: mine},
		{Source: "shop.kv3", Database: "replica", Table: "kv3", Shadow: "kv3__resync", ShadowUUID: mine},
	}
	for _, req := range requests {
		read, err := sink.SwapMarks(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		req.Known = sv
		if got, err := sink.SwapMarks(ctx, req); err != nil || got != read {
			t.Errorf("%s with %s: SwapMarks() from the survey = %+v, %v, want %+v as read", req.Shadow, req.ShadowUUID, got, err, read)
		}
	}

	theirs := *shadow
	theirs.UUID = other
	mismatched := resolveTable(t, kvTable(), nil)
	mismatched.Name = "kv4"
	missing := resolveTable(t, kvTable(), nil)
	missing.Name = "kv5"
	existing := chsink.DDL{Mode: additive.Mode, Existing: true}
	for _, c := range []struct {
		name  string
		table *chsink.Table
		ddl   chsink.DDL
	}{
		{"the table", table, additive},
		{"the shadow table", shadow, additive},
		{"the shadow table of another UUID", &theirs, additive},
		{"a table that does not match", mismatched, additive},
		{"a table that is gone", missing, existing},
	} {
		read := sink.Ensure(ctx, c.table, c.ddl)
		known := c.ddl
		known.Known = sv
		if c.table == missing {
			known.Known, _ = sink.Survey(ctx, "replica", []string{"kv5"})
		}
		got := sink.Ensure(ctx, c.table, known)
		if !sameError(got, read) {
			t.Errorf("%s: Ensure() from the survey = %v, want %v as read", c.name, got, read)
		}
	}

	// The survey is what was there when it was made: the answer is not read again.
	execCH(t, ch, "DROP TABLE replica.kv__resync SYNC")
	req := requests[0]
	req.Known = sv
	if got, err := sink.SwapMarks(ctx, req); err != nil || !got.ShadowExists {
		t.Errorf("SwapMarks() from the survey after the shadow table was dropped = %+v, %v, want it there as surveyed", got, err)
	}
	if err := sink.Ensure(ctx, shadow, chsink.DDL{Mode: additive.Mode, Existing: true, Known: sv}); err != nil {
		t.Errorf("Ensure() from the survey after the shadow table was dropped = %v, want it there as surveyed", err)
	}
	if err := sink.Ensure(ctx, shadow, existing); err == nil {
		t.Error("Ensure() read again after the shadow table was dropped = nil, want it gone")
	}

	// A survey answers only for its database and the names it read.
	req.Database = "warehouse"
	if _, err := sink.SwapMarks(ctx, req); err != nil {
		t.Errorf("SwapMarks() of a database the survey does not cover = %v, want it read", err)
	}
}

// sameError reports whether two errors are the same kind of answer: none, a conflict, a mismatch with the
// same problems, a missing table, or the same text.
func sameError(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if chsink.IsConflict(a) || chsink.IsConflict(b) {
		return chsink.IsConflict(a) && chsink.IsConflict(b)
	}
	var ma, mb *chsink.SchemaMismatchError
	if errors.As(a, &ma) || errors.As(b, &mb) {
		return errors.As(a, &ma) && errors.As(b, &mb) && reflect.DeepEqual(ma.Problems, mb.Problems)
	}
	return a.Error() == b.Error()
}
