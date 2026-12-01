package pipeline

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/thealexjo/binwave/internal/checkpoint"
	"github.com/thealexjo/binwave/internal/schema"
	chsink "github.com/thealexjo/binwave/internal/sink/clickhouse"
)

// loadEntries is a saved initial load of n tables of shop, none read yet.
func loadEntries(n int) []checkpoint.Resync {
	entries := make([]checkpoint.Resync, n)
	for i := range entries {
		entries[i] = checkpoint.Resync{
			Table: fmt.Sprintf("shop.t%d", i), Shadow: fmt.Sprintf("t%d__resync", i), ShadowUUID: fmt.Sprintf("uuid-%d", i),
			Since: fence(0), InitialLoad: true,
		}
	}
	return entries
}

// calls counts the entries of the fake sink's known log with the prefix, and those of them that came with
// a survey to answer from.
func calls(log []string, prefix string) (all, known int) {
	for _, c := range log {
		if strings.HasPrefix(c, prefix) {
			all++
			if strings.HasSuffix(c, " known") {
				known++
			}
		}
	}
	return all, known
}

// TestResumingThousandsOfResyncsReadsTheirTablesInBatches: a restart with a saved initial load of
// thousands of tables reads what ClickHouse holds of them, and their definitions in the source, a batch at
// a time, and every table is taken from what its batch read: not several queries per table, which on a
// source of thousands of tables kept the stream from starting for longer than the service was given to
// start in, so every restart began the walk again.
func TestResumingThousandsOfResyncsReadsTheirTablesInBatches(t *testing.T) {
	const total = 2*knownBatch + 200
	h := newHarness(t)
	snap := &fakeSnapshot{}
	h.snapshot = snap
	p := h.pipeline(t)

	pos := checkpoint.Position{GTIDSet: fence(0), Resync: checkpoint.EncodeResyncs(loadEntries(total))}
	if err := p.resumeResyncs(context.Background(), pos); err != nil {
		t.Fatalf("resumeResyncs() = %v", err)
	}

	wantSurveys := []string{fmt.Sprintf("shop:%d", 2*knownBatch), fmt.Sprintf("shop:%d", 2*knownBatch), "shop:400"}
	if !reflect.DeepEqual(h.sink.surveys, wantSurveys) {
		t.Errorf("surveys of ClickHouse = %v, want one a batch, %v", h.sink.surveys, wantSurveys)
	}
	wantDescribed := []string{fmt.Sprintf("shop:%d", knownBatch), fmt.Sprintf("shop:%d", knownBatch), "shop:200"}
	if !reflect.DeepEqual(snap.described, wantDescribed) {
		t.Errorf("tables described at once = %v, want one a batch, %v", snap.described, wantDescribed)
	}
	if snap.defs != 0 {
		t.Errorf("%d tables described one by one, want none: their batch described them", snap.defs)
	}
	for _, prefix := range []string{"marks ", "ensure "} {
		if all, known := calls(h.sink.known, prefix); all != total || known != total {
			t.Errorf("%q: %d calls, %d of them with the survey of the batch; want %d, every one with it", prefix, all, known, total)
		}
	}
}

// TestAShadowTableDroppedOnResumeIsReadAgain: a shadow table of the old structure is dropped and made
// again on resume; what the batch read of it is gone with it, and the table made again is read, not taken
// from the batch (which still has the dropped one, and would refuse the new one as a mismatch).
func TestAShadowTableDroppedOnResumeIsReadAgain(t *testing.T) {
	h := newHarness(t)
	snap := &fakeSnapshot{}
	h.snapshot = snap
	h.sink.shapes = map[string]chsink.TableShape{"shop.items__resync": {Exists: true}}
	h.sink.uuids = map[string]string{"shop.items__resync": "uuid-old"}
	first := true
	h.sink.beforeEnsure = func(*chsink.Table, chsink.DDL) error {
		if first {
			first = false
			return &chsink.SchemaMismatchError{Table: "shop.items__resync", Problems: []string{"column name is missing"}}
		}
		return nil
	}
	p := h.pipeline(t)

	entry := checkpoint.Resync{
		Table: "shop.items", Shadow: "items__resync", ShadowUUID: "uuid-old", Since: fence(0), Rows: 10,
	}
	pos := checkpoint.Position{GTIDSet: fence(0), Resync: checkpoint.EncodeResyncs([]checkpoint.Resync{entry})}
	if err := p.resumeResyncs(context.Background(), pos); err != nil {
		t.Fatalf("resumeResyncs() = %v", err)
	}

	var ensures []string
	for _, c := range h.sink.known {
		if strings.HasPrefix(c, "ensure ") {
			ensures = append(ensures, c)
		}
	}
	want := []string{"ensure shop.items__resync known", "ensure shop.items__resync"}
	if !reflect.DeepEqual(ensures, want) {
		t.Errorf("ensures = %q, want the first from the batch and the one after the drop read again: %q", ensures, want)
	}
}

// TestTwoResyncsOfOneClickHouseTableReadItEachTime: two source tables replicated into one ClickHouse table
// (a mistake the table checks report later, TBL401) are not both taken from what the batch read: the
// first may have changed the tables of the second.
func TestTwoResyncsOfOneClickHouseTableReadItEachTime(t *testing.T) {
	h := newHarness(t)
	h.cfg.Tables.TargetDatabase = "replica"
	snap := &fakeSnapshot{}
	h.snapshot = snap
	p := h.pipeline(t)

	entries := []checkpoint.Resync{
		{Table: "shop.items", Shadow: "items__resync", ShadowUUID: "uuid-1", Since: fence(0), InitialLoad: true},
		{Table: "warehouse.items", Shadow: "items__resync", ShadowUUID: "uuid-2", Since: fence(0), InitialLoad: true},
	}
	pos := checkpoint.Position{GTIDSet: fence(0), Resync: checkpoint.EncodeResyncs(entries)}
	_ = p.resumeResyncs(context.Background(), pos) // the second finds the shadow table of the first: not what is tested here

	var marks []string
	for _, c := range h.sink.known {
		if strings.HasPrefix(c, "marks ") {
			marks = append(marks, c)
		}
	}
	want := []string{"marks replica.items known", "marks replica.items"}
	if !reflect.DeepEqual(marks, want) {
		t.Errorf("marks = %q, want the second table read again: %q", marks, want)
	}
}

// TestResumeReadsTableByTableWhenABatchCannotBeRead: a batch that ClickHouse or the source does not
// answer is read table by table, as before, with the retries reading one table has.
func TestResumeReadsTableByTableWhenABatchCannotBeRead(t *testing.T) {
	h := newHarness(t)
	snap := &fakeSnapshot{defErr: errors.New("describe failed"), failDefs: 1}
	h.snapshot = snap
	h.sink.surveyErr = errors.New("survey failed")
	h.sourceTransient = func(err error) bool { return err.Error() == "describe failed" }
	p := h.pipeline(t)

	pos := checkpoint.Position{GTIDSet: fence(0), Resync: checkpoint.EncodeResyncs(loadEntries(3))}
	if err := p.resumeResyncs(context.Background(), pos); err != nil {
		t.Fatalf("resumeResyncs() = %v", err)
	}
	if all, known := calls(h.sink.known, "marks "); all != 3 || known != 0 {
		t.Errorf("marks: %d calls, %d with a survey; want 3, none with one", all, known)
	}
	if got := snap.defs; got != 4 {
		t.Errorf("%d tables described one by one, want the 3, and the first again after the source failed", got)
	}
	if got := len(p.resyncs); got != 3 {
		t.Errorf("%d resyncs resumed, want 3", got)
	}
}

// TestTheInitialLoadDecidesWhatItCoversInBatches: at the first start, the tables of the initial load are
// described, and their ClickHouse tables read, a batch at a time.
func TestTheInitialLoadDecidesWhatItCoversInBatches(t *testing.T) {
	const total = knownBatch + 10
	catalog := make([]schema.CatalogTable, total)
	for i := range catalog {
		catalog[i] = schema.CatalogTable{Database: "shop", Name: fmt.Sprintf("t%d", i)}
	}
	h := newHarness(t)
	snap := &fakeSnapshot{catalog: catalog}
	h.snapshot = snap
	p := h.pipeline(t)

	entries, err := p.tablesToLoad(context.Background(), fence(0))
	if err != nil {
		t.Fatalf("tablesToLoad() = %v", err)
	}
	if len(entries) != total {
		t.Fatalf("the load covers %d tables, want %d", len(entries), total)
	}
	if want := []string{fmt.Sprintf("shop:%d", knownBatch), "shop:10"}; !reflect.DeepEqual(snap.described, want) {
		t.Errorf("tables described at once = %v, want %v", snap.described, want)
	}
	if snap.defs != 0 {
		t.Errorf("%d tables described one by one, want none", snap.defs)
	}
	if want := []string{fmt.Sprintf("shop:%d", 2*knownBatch), "shop:20"}; !reflect.DeepEqual(h.sink.surveys, want) {
		t.Errorf("surveys of ClickHouse = %v, want %v", h.sink.surveys, want)
	}
	if all, known := calls(h.sink.known, "marks "); all != total || known != total {
		t.Errorf("marks: %d calls, %d with the survey of the batch; want %d, every one with it", all, known, total)
	}
}
