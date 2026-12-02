package main

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thealexjo/binwave/internal/checkpoint"
	"github.com/thealexjo/binwave/internal/control"
	"github.com/thealexjo/binwave/internal/errcode"
	failinfo "github.com/thealexjo/binwave/internal/failure"
	"github.com/thealexjo/binwave/internal/observability"
)

// issuesConfig is the configuration issues runs with, and what a hint repeats of it.
var issuesConfig string

// assertHintsReachTheSameInstance checks that every command out suggests carries the --config of the
// call: without it the command would reach the instance of the default configuration.
func assertHintsReachTheSameInstance(t *testing.T, out string) {
	t.Helper()
	want := "--config " + shellQuote(issuesConfig)
	rest, hints := out, 0
	for {
		_, after, found := strings.Cut(rest, "binwave ")
		if !found {
			break
		}
		end := strings.IndexAny(after, "`,\n")
		if end < 0 {
			end = len(after)
		}
		if hints++; !strings.Contains(after[:end], want) {
			t.Errorf("the hint %q does not carry %s", "binwave "+after[:end], want)
		}
		rest = after[end:]
	}
	if hints == 0 {
		t.Errorf("no hint in:\n%s", out)
	}
}

// issues runs `binwave replica issues` against f.
func issues(t *testing.T, f *fakeControl) (string, int) {
	t.Helper()
	issuesConfig = writeConfig(t, controlConfig)
	var stdout, stderr bytes.Buffer
	code := runWith(context.Background(), []string{"replica", "issues", "--config", issuesConfig}, &stdout, &stderr, controlDeps(f))
	if stderr.Len() > 0 {
		t.Logf("stderr: %s", stderr.String())
	}
	return stdout.String(), code
}

// TestReplicaIssuesOfAHealthyServiceSaysSoInEverySection: no section is left empty, so that nothing
// unknown reads as no problem.
func TestReplicaIssuesOfAHealthyServiceSaysSoInEverySection(t *testing.T) {
	out, code := issues(t, &fakeControl{status: observability.Status{State: observability.StateReady}})

	want := "=== replication ===\n" +
		"state:       running\n" +
		"source:      OK\n" +
		"clickhouse:  OK\n" +
		"\n" +
		"=== quarantined tables ===\n" +
		"none\n"
	if code != exitOK || out != want {
		t.Errorf("exit %d, stdout:\n%s\nwant:\n%s", code, out, want)
	}
}

// TestReplicaIssuesOfAFailureNamesTheTransactionTheCodeAndTheNextCommand, and never a value of the row:
// those are personal data, shown by replica status alone.
func TestReplicaIssuesOfAFailureNamesTheTransactionTheCodeAndTheNextCommand(t *testing.T) {
	const gtid = "6d4d8f60-1111-2222-3333-444455556666:6"
	for _, tt := range []struct {
		failure  failinfo.Failure
		want     []string
		wantNext string
	}{
		{
			failure: failinfo.Failure{
				GTID: gtid, Kind: failinfo.KindRows, Code: "CONV101", Table: "shop.orders", Op: "insert", Rows: 3,
				Key: "PRIMARY KEY (id)", KeyValues: []string{"key-value-7"}, Message: "the value cannot be converted", Detail: "value: row-value-9",
			},
			want:     []string{"transaction: " + gtid + "\n", "error:       CONV101 the value cannot be converted (shop.orders)\n"},
			wantNext: "next:        binwave replica status%[1]s, then binwave replica start%[1]s [--skip-transactions 1]\n",
		},
		{
			failure:  failinfo.Failure{Kind: failinfo.KindWrite, Table: "shop.orders", Message: "too many parts"},
			want:     []string{"transaction: none: the failure is at the write of buffered rows\n", "error:       too many parts (shop.orders)\n"},
			wantNext: "next:        binwave replica status%[1]s, then binwave replica start%[1]s\n",
		},
	} {
		at := time.Now().Add(-time.Minute)
		tt.failure.Time = at
		out, code := issues(t, &fakeControl{status: observability.Status{State: observability.StateFailed, Failure: &tt.failure}})

		if code != exitOK {
			t.Fatalf("exit code = %d", code)
		}
		next := fmt.Sprintf(tt.wantNext, " --config "+shellQuote(issuesConfig))
		for _, want := range append(tt.want, "state:       failed since "+at.UTC().Format("2006-01-02 15:04")+" UTC", next,
			"source:      not read while replication is stopped\n", "clickhouse:  OK\n") {
			assertContains(t, "stdout", out, want)
		}
		if strings.Contains(out, "key-value-7") || strings.Contains(out, "row-value-9") {
			t.Errorf("the values of the row are shown:\n%s", out)
		}
		assertHintsReachTheSameInstance(t, out)
	}
}

// TestReplicaIssuesTellsAStopFromAProblem: replication stopped by replica stop is not an error.
func TestReplicaIssuesTellsAStopFromAProblem(t *testing.T) {
	since := time.Now().Add(-5 * time.Minute)
	out, _ := issues(t, &fakeControl{status: observability.Status{State: observability.StatePaused, PausedSince: &since}})

	for _, want := range []string{"state:       stopped since " + since.UTC().Format("2006-01-02 15:04") + " UTC", "source:      not read while replication is stopped\n", "clickhouse:  OK\n"} {
		assertContains(t, "stdout", out, want)
	}
	if strings.Contains(out, "ERROR") || strings.Contains(out, "next:") {
		t.Errorf("a stop reads as a problem:\n%s", out)
	}
}

// TestReplicaIssuesShowsWhatTheServiceKnowsOfTheDatabases: an error of ClickHouse that is still
// happening, and one that keeps the service from starting.
func TestReplicaIssuesShowsWhatTheServiceKnowsOfTheDatabases(t *testing.T) {
	failing := time.Now().Add(-2 * time.Minute)
	out, _ := issues(t, &fakeControl{status: observability.Status{
		State:     observability.StateDegraded,
		LastError: &observability.LastError{Kind: "clickhouse", Message: "connection refused", Ongoing: true, Since: failing, Attempts: 4},
	}})
	for _, want := range []string{"state:       degraded\n", "source:      OK\n", "clickhouse:  ERROR connection refused (failing for 2m0s, 4 attempts)\n"} {
		assertContains(t, "degraded stdout", out, want)
	}

	// The report is printed, and the command fails: what a script retries until the list is known.
	out, code := issues(t, &fakeControl{
		status: observability.Status{
			State:     observability.StateStarting,
			LastError: &observability.LastError{Kind: "startup", Message: "dial tcp: connection refused", Ongoing: true, Since: failing, Attempts: 3},
		},
		quarantinedErr: control.ErrStarting,
	})
	if code != exitError {
		t.Errorf("starting: exit code = %d, want %d", code, exitError)
	}
	for _, want := range []string{
		"state:       starting\n", "error:       dial tcp: connection refused (failing for 2m0s, 3 attempts)\n",
		"source:      not checked yet\n", "clickhouse:  not checked yet\n",
		"=== quarantined tables ===\nnot known yet: the service is starting; run the command again in a moment\n",
	} {
		assertContains(t, "starting stdout", out, want)
	}

	// An error that passed is history: replica status shows it, the databases are fine.
	resolved := time.Now()
	out, _ = issues(t, &fakeControl{status: observability.Status{
		State:     observability.StateReady,
		LastError: &observability.LastError{Kind: "clickhouse", Message: "connection refused", ResolvedAt: &resolved},
	}})
	assertContains(t, "resolved stdout", out, "clickhouse:  OK\n")
}

// TestReplicaIssuesListsTheQuarantinedTablesWithWhatToDo: a total by code first, which is the picture
// when thousands of tables are listed, then a line a table, its detail last. A released table is not
// quarantined (the metric and /status do not count it): it is counted apart and listed last.
func TestReplicaIssuesListsTheQuarantinedTablesWithWhatToDo(t *testing.T) {
	at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	out, _ := issues(t, &fakeControl{
		status: observability.Status{State: observability.StateReady},
		entries: []checkpoint.Quarantined{
			{Table: "shop.events", Code: "TBL106", Reason: "key column FLOAT", At: at},
			{Table: "shop.items", Code: "REPL101", Reason: "a conflict", At: at, Recoverable: true},
			{Table: "shop.lines", Code: "TBL106", Reason: "no primary key\nand no unique key", At: at},
			{Table: "shop.old", Reason: "an entry saved without a code"},
			{Table: "shop.prices", Code: "CONV101", Reason: "column price", At: at},
			{Table: "shop.returns", Code: "TBL101", Reason: "no key", At: at, Until: "u:1-9"},
			{Table: "shop.stock", Code: "SYNC105", Reason: "renamed from shop.items during its resync", At: at},
		},
	})

	_, section, _ := strings.Cut(out, "=== quarantined tables ===\n")
	lines := strings.Split(section, "\n")
	for i, want := range []string{
		"total: 6 (TBL106: 2, -: 1, CONV101: 1, REPL101: 1, SYNC105: 1)",
		"released: 1 (not in the total: each replicates again once the stream passes its fence)",
	} {
		if lines[i] != want {
			t.Errorf("line %d = %q, want %q", i, lines[i], want)
		}
	}
	header := []string{"TABLE", "SINCE (UTC)", "CODE", "FIX", "DETAIL"}
	rows := [][]string{
		{"shop.events", "2030-01-02 03:04", "TBL106", "exclude it, or give it a key to read by", "key column FLOAT"},
		{"shop.items", "2030-01-02 03:04", "REPL101", "snapshot resync, if autoresync does not run it", "a conflict"},
		{"shop.lines", "2030-01-02 03:04", "TBL106", "exclude it, or give it a key to read by", "no primary key and no unique key"},
		{"shop.old", "-", "-", "see the code reference", "an entry saved without a code"},
		{"shop.prices", "2030-01-02 03:04", "CONV101", "override the type of the column", "column price"},
		{"shop.stock", "2030-01-02 03:04", "SYNC105", "snapshot resync", "renamed from shop.items during its resync"},
		{"shop.returns", "2030-01-02 03:04", "TBL101", "nothing: released, replicates after its fence", "no key"},
	}
	// Every cell starts where the title of its column does, after at least two spaces.
	var starts []int
	for _, title := range header {
		starts = append(starts, strings.Index(lines[2], title))
	}
	for i, cells := range append([][]string{header}, rows...) {
		line := lines[2+i]
		for c, cell := range cells {
			at := starts[c]
			if at < 0 || len(line) < at+len(cell) || line[at:at+len(cell)] != cell || (c > 0 && line[at-2:at] != "  ") {
				t.Errorf("line %q: want %q at column %d", line, cell, at)
			}
		}
		if strings.TrimRight(line, " ") != line {
			t.Errorf("line %q ends in spaces", line)
		}
	}
	assertContains(t, "stdout", lines[2+len(rows)+1], "Once the cause is fixed, `binwave snapshot resync --config "+shellQuote(issuesConfig)+" <table>` reads a table again and takes it out of quarantine.")
	assertHintsReachTheSameInstance(t, out)
}

// TestReplicaIssuesWithOnlyReleasedTablesSaysNone: none is quarantined, and the released ones are shown.
func TestReplicaIssuesWithOnlyReleasedTablesSaysNone(t *testing.T) {
	out, _ := issues(t, &fakeControl{
		status:  observability.Status{State: observability.StateReady},
		entries: []checkpoint.Quarantined{{Table: "shop.returns", Code: "TBL101", Reason: "no key", Until: "u:1-9"}},
	})

	assertContains(t, "stdout", out, "=== quarantined tables ===\nnone\nreleased: 1 (not in the total: each replicates again once the stream passes its fence)\nTABLE")
	assertContains(t, "stdout", out, "shop.returns")
	if strings.Contains(out, "\ntotal:") || strings.Contains(out, "Once the cause is fixed") {
		t.Errorf("a released table reads as quarantined:\n%s", out)
	}
}

// TestTheFixOfAQuarantinedTableIsNeverNothingToDo: only a released table needs nothing more. A resync
// that autoresync could do is off by default, and gives up after its attempts.
func TestTheFixOfAQuarantinedTableIsNeverNothingToDo(t *testing.T) {
	for _, code := range append(slices.Clone(errcode.All), "") {
		for _, recoverable := range []bool{false, true} {
			if fix := fixOf(checkpoint.Quarantined{Table: "shop.orders", Code: string(code), Recoverable: recoverable}); strings.HasPrefix(fix, "nothing") {
				t.Errorf("%s, recoverable %v: the fix is %q", code, recoverable, fix)
			}
		}
	}
}

// TestReplicaIssuesWithoutAServiceReadsTheQuarantineFromTheSavedState, and says so. It does not say the
// service is not running: one runs without the control channel when it cannot make the socket.
func TestReplicaIssuesWithoutAServiceReadsTheQuarantineFromTheSavedState(t *testing.T) {
	admin := &fakeAdmin{entries: []checkpoint.Quarantined{{Table: "shop.orders", Code: "TBL101", Reason: "no key"}}}
	var stdout, stderr bytes.Buffer

	code := runWith(context.Background(), []string{"replica", "issues", "--config", writeConfig(t, validConfig)}, &stdout, &stderr, tablesDeps(admin))

	if code != exitOK {
		t.Fatalf("exit code = %d\n%s", code, stderr.String())
	}
	for _, want := range []string{
		"=== replication ===\nstate:       unknown: no service answers on the control socket (/run/binwave/binwave.sock)\n\n",
		"=== quarantined tables (saved state) ===\ntotal: 1 (TBL101: 1)\n", "shop.orders",
	} {
		assertContains(t, "stdout", stdout.String(), want)
	}
	if strings.Contains(stdout.String(), "not running") {
		t.Errorf("the service is said to be stopped:\n%s", stdout.String())
	}
}

// TestReplicaIssuesThatCannotReadTheSavedStateSaysSo: the section is not left as none, and the command
// fails as a configuration error, as the configuration holds what reading needs.
func TestReplicaIssuesThatCannotReadTheSavedStateSaysSo(t *testing.T) {
	cfg := writeConfig(t, strings.Replace(validConfig, "password: top-secret", `password: "${BINWAVE_TEST_UNSET_PASSWORD}"`, 1))
	var stdout, stderr bytes.Buffer

	code := runWith(context.Background(), []string{"replica", "issues", "--config", cfg}, &stdout, &stderr, tablesDeps(&fakeAdmin{}))

	if code != exitConfig {
		t.Errorf("exit code = %d, want %d", code, exitConfig)
	}
	assertContains(t, "stdout", stdout.String(), "=== quarantined tables (saved state) ===\nnot known: the saved state cannot be read\n")
	assertContains(t, "stderr", stderr.String(), "BINWAVE_TEST_UNSET_PASSWORD is not set")
	if strings.Contains(stdout.String(), "none") {
		t.Errorf("a section that is not known reads as none:\n%s", stdout.String())
	}
}

// TestReplicaIssuesReportsWhatTheServiceDoesNotAnswer: a failed call is an error of the command, not an
// empty section.
func TestReplicaIssuesReportsWhatTheServiceDoesNotAnswer(t *testing.T) {
	var stdout, stderr bytes.Buffer
	f := &fakeControl{status: observability.Status{State: observability.StateReady}, quarantinedErr: fmt.Errorf("read the list: broken pipe")}
	code := runWith(context.Background(), []string{"replica", "issues", "--config", writeConfig(t, controlConfig)}, &stdout, &stderr, controlDeps(f))

	if code != exitError {
		t.Errorf("exit code = %d, want %d", code, exitError)
	}
	assertContains(t, "stdout", stdout.String(), "=== quarantined tables ===\nnot known: the service did not answer\n")
	assertContains(t, "stderr", stderr.String(), "broken pipe")
}
