package main

import (
	"bytes"
	"cmp"
	"context"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thealexjo/binwave/internal/checkpoint"
	"github.com/thealexjo/binwave/internal/control"
	"github.com/thealexjo/binwave/internal/observability"
)

// TestTheOldFormsOfTheCommandsDoWhatTheNewOnesDo: every old form makes the same calls of the service, and
// prints the same output with the same exit code, as the form that replaced it; it only adds a warning
// naming that form.
func TestTheOldFormsOfTheCommandsDoWhatTheNewOnesDo(t *testing.T) {
	cfg := writeConfig(t, controlConfig)
	quarantined := []checkpoint.Quarantined{{Table: "shop.orders", Code: "TBL101", Reason: "no key"}}
	tests := []struct {
		old, new []string
		err      error
		wantCode int
		entries  []checkpoint.Quarantined
		saved    *fakeAdmin // no service answers, and this is the saved state
		// quarantinedErr is what the service answers when asked for the quarantined tables.
		quarantinedErr error
	}{
		{old: []string{"replication", "pause"}, new: []string{"replica", "stop"}},
		{old: []string{"replication", "pause"}, new: []string{"replica", "stop"}, err: control.ErrNotRunning, wantCode: exitError},
		{old: []string{"replication", "resume"}, new: []string{"replica", "start"}},
		{
			old: []string{"replication", "resume", "--skip-transactions", "2", "--gtid-next", "u:7"},
			new: []string{"replica", "start", "--skip-transactions", "2", "--gtid-next", "u:7"},
		},
		{old: []string{"replication", "status"}, new: []string{"replica", "status"}},
		{old: []string{"replication", "snapshot-rate", "5000"}, new: []string{"snapshot", "rate", "5000"}},
		{old: []string{"replication", "snapshot-rate", "unlimited"}, new: []string{"snapshot", "rate", "unlimited"}},
		{old: []string{"replication", "snapshot-rate", "garbage"}, new: []string{"snapshot", "rate", "garbage"}, wantCode: exitUsage},
		{old: []string{"replication", "chunk-size", "100"}, new: []string{"snapshot", "chunk-size", "100"}},
		{old: []string{"replication", "chunk-size", "adaptive"}, new: []string{"snapshot", "chunk-size", "adaptive"}},
		{old: []string{"tables", "resync", "shop.orders", "shop.nope"}, new: []string{"snapshot", "resync", "shop.orders", "shop.nope"}, wantCode: exitError},
		// tables took --force and --accept-data-gap for all of its commands; they changed nothing in resync.
		{old: []string{"tables", "resync", "shop.orders", "--force", "--accept-data-gap"}, new: []string{"snapshot", "resync", "shop.orders"}},
		{old: []string{"tables", "resync", "-force=false", "-accept-data-gap=true", "shop.orders"}, new: []string{"snapshot", "resync", "shop.orders"}},
		{old: []string{"tables", "resync", "--force=maybe", "shop.orders"}, new: []string{"snapshot", "resync", "--force=maybe", "shop.orders"}, wantCode: exitUsage},
		{old: []string{"tables", "resync", "--", "shop.orders", "--force"}, new: []string{"snapshot", "resync", "--", "shop.orders", "--force"}},
		{old: []string{"tables", "resync", "shop.orders", "--config", "--force"}, new: []string{"snapshot", "resync", "shop.orders", "--config", "--force"}, wantCode: exitConfig},
		{old: []string{"tables", "list"}, new: []string{"replica", "issues"}, entries: quarantined},
		{old: []string{"tables", "list"}, new: []string{"replica", "issues"}},
		{old: []string{"tables", "list", "--force", "--accept-data-gap"}, new: []string{"replica", "issues"}, entries: quarantined},
		{old: []string{"tables", "list"}, new: []string{"replica", "issues"}, saved: &fakeAdmin{entries: quarantined}},
		// The service answers but does not know the list yet: tables list failed, and is retried.
		{old: []string{"tables", "list"}, new: []string{"replica", "issues"}, quarantinedErr: control.ErrStarting, wantCode: exitError},
		{old: []string{"tables", "list", "shop.orders"}, new: []string{"replica", "issues", "shop.orders"}, wantCode: exitUsage},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.old, " "), func(t *testing.T) {
			type outcome struct {
				code           int
				calls          []string
				socket         string
				stdout, stderr string
			}
			do := func(args []string) outcome {
				f := &fakeControl{err: tt.err, entries: tt.entries, quarantinedErr: tt.quarantinedErr, status: observability.Status{State: observability.StateReady, Position: "u:1-5", Tables: 4}}
				deps := controlDeps(f)
				if tt.saved != nil {
					deps = tablesDeps(tt.saved)
				}
				var stdout, stderr bytes.Buffer
				code := runWith(context.Background(), slices.Concat(args[:2], []string{"--config", cfg}, args[2:]), &stdout, &stderr, deps)
				return outcome{code, f.calls, f.socket, stdout.String(), stderr.String()}
			}
			old, current := do(tt.old), do(tt.new)

			if current.code != tt.wantCode {
				t.Fatalf("%v: exit code = %d, want %d\n%s", tt.new, current.code, tt.wantCode, current.stderr)
			}
			if old.code != current.code || !slices.Equal(old.calls, current.calls) || old.socket != current.socket || old.stdout != current.stdout {
				t.Errorf("old form: exit %d, calls %v, socket %q, stdout %q\nnew form: exit %d, calls %v, socket %q, stdout %q",
					old.code, old.calls, old.socket, old.stdout, current.code, current.calls, current.socket, current.stdout)
			}
			warning := `warning: "binwave ` + strings.Join(tt.old[:2], " ") + `" is deprecated, use "binwave ` + strings.Join(tt.new[:2], " ") + `"` + "\n"
			if rest, ok := strings.CutPrefix(old.stderr, warning); !ok || rest != current.stderr {
				t.Errorf("old form stderr = %q, want %q and then the stderr of the new form, %q", old.stderr, warning, current.stderr)
			}
			if strings.Contains(current.stderr, "deprecated") {
				t.Errorf("new form stderr = %q, want no warning", current.stderr)
			}
		})
	}
}

// TestTheOldReplicationCommandNamesTheNewOnes: `binwave replication` without one of its old commands is a
// usage error that says where its commands went.
func TestTheOldReplicationCommandNamesTheNewOnes(t *testing.T) {
	for _, args := range [][]string{{"replication"}, {"replication", "stop"}, {"replication", "-h"}} {
		var stdout, stderr bytes.Buffer
		if code := runWith(context.Background(), args, &stdout, &stderr, controlDeps(&fakeControl{})); code != exitUsage {
			t.Errorf("%v: exit code = %d, want %d", args, code, exitUsage)
		}
		for _, want := range []string{`"binwave replica" (status, start, stop)`, `"binwave snapshot" (rate, chunk-size)`} {
			assertContains(t, strings.Join(args, " ")+" stderr", stderr.String(), want)
		}
	}
}

// TestTheHelpShowsOnlyTheNewForms: the help of binwave and of its sections lists the commands as they are
// now; the old forms are not shown anywhere.
func TestTheHelpShowsOnlyTheNewForms(t *testing.T) {
	var stdout, stderr bytes.Buffer
	runWith(context.Background(), []string{"help"}, &stdout, &stderr, depsWith(nil, nil))
	_, list, _ := strings.Cut(stdout.String(), "Commands:\n")
	list, _, _ = strings.Cut(list, "\n\n")
	var names []string
	for _, line := range strings.Split(list, "\n") {
		names = append(names, strings.Fields(line)[0])
	}
	if want := []string{"run", "check", "replica", "snapshot", "tables", "version", "help"}; !slices.Equal(names, want) {
		t.Errorf("commands = %v, want %v", names, want)
	}

	help := stdout.String()
	for _, section := range []string{"replica", "snapshot", "tables"} {
		var out, usage bytes.Buffer
		runWith(context.Background(), []string{section}, &out, &usage, depsWith(nil, nil))
		help += usage.String()
	}
	for _, old := range []string{"replication pause", "replication resume", "replication status", "snapshot-rate", "tables resync", "tables list", "(list)", "binwave replication", "pause|", "|resume"} {
		if strings.Contains(help, old) {
			t.Errorf("the help shows the old form %q:\n%s", old, help)
		}
	}
}

// lastReleaseOfTheOldForms is the last release that has only the old forms of the commands.
const lastReleaseOfTheOldForms = "0.1.1"

// TestTheDeploymentGuideSpellsTheCommandsOfTheReleaseItInstalls: the guide installs a pinned release, and
// suggests commands of that release. Up to lastReleaseOfTheOldForms only the old forms exist (later
// releases run them too); once it installs a later release, it shows only the new forms.
func TestTheDeploymentGuideSpellsTheCommandsOfTheReleaseItInstalls(t *testing.T) {
	guide, err := os.ReadFile("../../docs/deployment.md")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^VERSION=(\S+)$`).FindSubmatch(guide)
	if m == nil {
		t.Fatal("docs/deployment.md pins no VERSION=")
	}
	installsOld := compareVersions(string(m[1]), lastReleaseOfTheOldForms) <= 0
	for old, next := range oldForms {
		oldText, newText := old[0]+" "+old[1], strings.Join(next.form, " ")
		if installsOld && bytes.Contains(guide, []byte(newText)) {
			t.Errorf("the guide installs %s, which has no %q: write %q", m[1], newText, oldText)
		}
		if !installsOld && bytes.Contains(guide, []byte(oldText)) {
			t.Errorf("the guide installs %s: write %q, not the old %q", m[1], newText, oldText)
		}
	}
}

// compareVersions compares two versions of dot-separated numbers.
func compareVersions(a, b string) int {
	as, bs := strings.Split(a, "."), strings.Split(b, ".")
	for i := range max(len(as), len(bs)) {
		var x, y int
		if i < len(as) {
			x, _ = strconv.Atoi(as[i])
		}
		if i < len(bs) {
			y, _ = strconv.Atoi(bs[i])
		}
		if x != y {
			return cmp.Compare(x, y)
		}
	}
	return 0
}
