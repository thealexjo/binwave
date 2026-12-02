package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/thealexjo/binwave/internal/checkpoint"
	"github.com/thealexjo/binwave/internal/config"
	"github.com/thealexjo/binwave/internal/control"
	failinfo "github.com/thealexjo/binwave/internal/failure"
	"github.com/thealexjo/binwave/internal/observability"
	"github.com/thealexjo/binwave/internal/termstyle"
)

// runIssues implements `binwave replica issues`: what needs a person, replication first, then the
// quarantined tables. Every section says OK or none, or that it is not known: an empty one would read as
// no problem. Row values are not shown: they are personal data, which replica status alone shows.
func runIssues(ctx context.Context, c controlClient, name, configPath, again string, stdout, stderr io.Writer, deps runDeps) int {
	ts := termstyle.For(stdout)
	st, err := c.Status(ctx)
	running := !errors.Is(err, control.ErrNotRunning)
	if running && err != nil {
		return controlFailure(stderr, name, err)
	}

	fmt.Fprintln(stdout, "=== replication ===")
	if running {
		printReplicationIssues(stdout, ts, st, again)
	} else {
		// A service without the control channel (it could not make the socket) answers nothing either.
		issueLine(stdout, "state", "unknown: "+err.Error())
	}
	fmt.Fprintln(stdout)

	if !running {
		fmt.Fprintln(stdout, "=== quarantined tables (saved state) ===")
		admin, code := openSavedState(name, configPath, err, stderr, deps)
		if admin == nil {
			fmt.Fprintln(stdout, "not known: the saved state cannot be read")
			return code
		}
		entries, err := admin.Quarantined(ctx)
		if err != nil {
			fmt.Fprintln(stdout, "not known: the saved state cannot be read")
			fmt.Fprintf(stderr, "%s: %v\n", name, err)
			return exitError
		}
		printQuarantine(stdout, entries, again)
		return exitOK
	}

	fmt.Fprintln(stdout, "=== quarantined tables ===")
	entries, err := c.Quarantined(ctx)
	switch {
	case errors.Is(err, control.ErrStarting):
		// A failure, so that a script tries again until the list is known.
		fmt.Fprintln(stdout, "not known yet: the service is starting; run the command again in a moment")
		return controlFailure(stderr, name, err)
	case err != nil:
		fmt.Fprintln(stdout, "not known: the service did not answer")
		fmt.Fprintf(stderr, "%s: %v\n", name, err)
		return exitError
	default:
		printQuarantine(stdout, entries, again)
	}
	return exitOK
}

// openSavedState opens the saved state for a command that found no service on the socket (notRunning
// says so). It needs the whole configuration, secrets included. nil ends the command with the code.
func openSavedState(name, configPath string, notRunning error, stderr io.Writer, deps runDeps) (tablesAdmin, int) {
	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v, and the saved state cannot be read: %v\n", name, notRunning, err)
		return nil, exitConfig
	}
	log, err := observability.NewLogger(stderr, config.Observability{LogLevel: "warn", LogFormat: config.LogText})
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", name, err)
		return nil, exitError
	}
	admin, err := deps.newTables(cfg, log)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", name, err)
		return nil, exitError
	}
	return admin, exitOK
}

// issueLine is one line of the replication section, its value lined up under the others.
func issueLine(w io.Writer, label, value string) {
	fmt.Fprintf(w, "%-13s%s\n", label+":", value)
}

// printReplicationIssues is the state of replication, and the sources as far as the service knows them.
func printReplicationIssues(w io.Writer, ts termstyle.Style, st observability.Status, again string) {
	switch st.State {
	case observability.StateReady:
		issueLine(w, "state", "running")
	case observability.StatePaused:
		// Stopped by replica stop, or not started (replication.autostart: false): not a problem.
		state := "stopped"
		if st.PausedSince != nil {
			state += " since " + at(*st.PausedSince)
		}
		issueLine(w, "state", state)
	case observability.StateFailed:
		state := ts.Failed("failed")
		if f := st.Failure; f != nil {
			state += " since " + at(f.Time)
		}
		issueLine(w, "state", state)
		if f := st.Failure; f != nil {
			printFailureIssue(w, ts, f.Redacted(), again)
		}
	case observability.StateDegraded:
		issueLine(w, "state", ts.Pending("degraded"))
	default:
		issueLine(w, "state", string(st.State))
	}
	failing := func(kind string) *observability.LastError {
		if e := st.LastError; e != nil && e.Ongoing && e.Kind == kind {
			return e
		}
		return nil
	}
	if e := failing("startup"); e != nil && st.State == observability.StateStarting {
		issueLine(w, "error", e.Message+failingFor(e))
	}

	var source, clickhouse string
	switch st.State {
	case observability.StateStarting:
		source, clickhouse = "not checked yet", "not checked yet"
	case observability.StatePaused, observability.StateFailed:
		source, clickhouse = "not read while replication is stopped", "OK"
	case observability.StateStopping:
		source, clickhouse = "not read while the service stops", "OK"
	default:
		source, clickhouse = "OK", "OK"
	}
	if e := failing("clickhouse"); e != nil && st.State != observability.StateStarting {
		clickhouse = ts.Failed("ERROR") + " " + e.Message + failingFor(e)
	}
	issueLine(w, "source", source)
	issueLine(w, "clickhouse", clickhouse)
}

// printFailureIssue is the failure that stopped replication, without the values of the row.
func printFailureIssue(w io.Writer, ts termstyle.Style, f failinfo.Failure, again string) {
	switch {
	case f.GTID != "":
		issueLine(w, "transaction", f.GTID)
	case f.Kind == failinfo.KindResync:
		issueLine(w, "transaction", "none: the failure is in a resync")
	default:
		issueLine(w, "transaction", "none: the failure is at the write of buffered rows")
	}
	text := f.Message
	if f.Code != "" {
		text = ts.Failed(f.Code) + " " + text
	}
	if f.Table != "" {
		text += " (" + f.Table + ")"
	}
	issueLine(w, "error", text)
	next := "binwave replica status" + again + ", then binwave replica start" + again
	if f.Skippable() {
		next += " [--skip-transactions 1]"
	}
	issueLine(w, "next", next)
}

// failingFor says how long an error has been happening.
func failingFor(e *observability.LastError) string {
	return fmt.Sprintf(" (failing for %s, %d attempts)", time.Since(e.Since).Round(time.Second), e.Attempts)
}

// at is a moment of the state, to the minute.
func at(t time.Time) string { return t.UTC().Format("2006-01-02 15:04") + " UTC" }

// printQuarantine is the quarantined tables: a total by code first, which is the picture when there are
// thousands, then a line a table, its detail last because it is the longest. A released table is not
// quarantined, as for the metric and /status: it is counted apart and listed last. again is what the
// command it suggests needs to reach the same instance (repeatFlags).
func printQuarantine(w io.Writer, entries []checkpoint.Quarantined, again string) {
	if len(entries) == 0 {
		fmt.Fprintln(w, "none")
		return
	}
	var quarantined, released []checkpoint.Quarantined
	for _, q := range entries {
		if q.Released() {
			released = append(released, q)
		} else {
			quarantined = append(quarantined, q)
		}
	}
	codeOf := func(q checkpoint.Quarantined) string { return cmp.Or(q.Code, "-") }
	if len(quarantined) == 0 {
		fmt.Fprintln(w, "none")
	} else {
		counts := map[string]int{}
		for _, q := range quarantined {
			counts[codeOf(q)]++
		}
		codes := make([]string, 0, len(counts))
		for code := range counts {
			codes = append(codes, code)
		}
		slices.SortFunc(codes, func(a, b string) int { return cmp.Or(cmp.Compare(counts[b], counts[a]), cmp.Compare(a, b)) })
		total := make([]string, len(codes))
		for i, code := range codes {
			total[i] = fmt.Sprintf("%s: %d", code, counts[code])
		}
		fmt.Fprintf(w, "total: %d (%s)\n", len(quarantined), strings.Join(total, ", "))
	}
	if len(released) > 0 {
		fmt.Fprintf(w, "released: %d (not in the total: each replicates again once the stream passes its fence)\n", len(released))
	}

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "TABLE\tSINCE (UTC)\tCODE\tFIX\tDETAIL")
	for _, q := range slices.Concat(quarantined, released) {
		since := "-"
		if !q.At.IsZero() {
			since = q.At.UTC().Format("2006-01-02 15:04")
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", q.Table, since, codeOf(q), fixOf(q), strings.Join(strings.Fields(q.Reason), " "))
	}
	_ = tw.Flush()
	if len(quarantined) > 0 {
		fmt.Fprintf(w, "Once the cause is fixed, `binwave snapshot resync%s <table>` reads a table again and takes it out of quarantine. "+
			"The codes: docs/reference/error-codes.md.\n", again)
	}
}

// fixOf is what to do about a quarantined table, from the kind of its reason; the code reference has the
// whole of it. Only a released table needs nothing more.
func fixOf(q checkpoint.Quarantined) string {
	switch {
	case q.Released():
		return "nothing: released, replicates after its fence"
	case q.Recoverable:
		// tables.autoresync is off by default, and gives a table up after its attempts.
		return "snapshot resync, if autoresync does not run it"
	}
	switch q.Code {
	case "TBL101":
		return "set order_by, or give it a key"
	case "TBL102":
		return "keep the column, or fix order_by"
	case "TBL103", "TBL104":
		return "fix order_by"
	case "TBL105", "TBL106":
		return "exclude it, or give it a key to read by"
	case "TBL201":
		return "rename or exclude the column"
	case "TBL202":
		return "exclude the column"
	case "TBL203", "TBL204", "TBL401":
		return "fix the configuration"
	case "TBL301":
		return "remove the cascade, or foreign_key_cascades: warn"
	case "TBL501":
		return "upgrade the source, or exclude the column"
	case "CONV101":
		return "override the type of the column"
	case "REPL102":
		return "fix the table in ClickHouse"
	case "REPL103":
		return "create what is missing in ClickHouse"
	case "SYNC101":
		return "fix what the detail says"
	case "SYNC104":
		return "free the name of the shadow table"
	case "SYNC105":
		return "snapshot resync"
	default:
		return "see the code reference"
	}
}
