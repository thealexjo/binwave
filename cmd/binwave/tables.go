package main

import (
	"context"
	"fmt"
	"io"
	"strings"
)

// runTables answers `binwave tables`: the section is gone. Its list and resync run through the old
// forms (deprecated.go); release was removed, as a quarantined table does not go back to replication
// without its history.
func runTables(_ context.Context, args []string, _, stderr io.Writer, _ runDeps) int {
	if len(args) > 0 && args[0] == "release" {
		fmt.Fprint(stderr, releaseRemoved(args[1:]))
		return exitUsage
	}
	fmt.Fprint(stderr, `"binwave tables" is gone: "binwave tables list" is "binwave replica issues", `+
		`"binwave tables resync" is "binwave snapshot resync".`+"\n"+releaseRemoved(nil))
	return exitUsage
}

// releaseRemoved says what is left in place of `binwave tables release`, with the --config of its
// arguments in the commands it names. The arguments are read only for that: nothing is done.
func releaseRemoved(args []string) string {
	again := ""
	if path := configArg(args); path != "" && path != defaultConfigPath {
		again = " --config " + shellQuote(path)
	}
	return "binwave tables release was removed: a quarantined table does not go back to replication without its history. Instead:\n" +
		"  binwave snapshot resync" + again + " <db.table>\n" +
		"      once the cause is fixed, reads the table again with its history and takes it out of quarantine\n" +
		"      (the service must be running, with ddl.dry_run off)\n" +
		"  tables.exclude in the configuration\n" +
		"      stops replicating the table, from the restart of the service on\n" +
		"  binwave replica start --skip-transactions 1" + again + "\n" +
		"  binwave replica start --gtid-next <gtid>" + again + "\n" +
		"      after replication failed on a transaction, skip it\n" +
		"binwave replica issues" + again + " lists the quarantined tables and what to do about each.\n"
}

// configArg finds the value of --config in args, whatever other flags are there.
func configArg(args []string) string {
	var path string
	for i := 0; i < len(args) && args[i] != "--"; i++ {
		name := strings.TrimPrefix(strings.TrimPrefix(args[i], "-"), "-")
		if v, ok := strings.CutPrefix(name, "config="); ok && name != args[i] {
			path = v
		} else if name == "config" && name != args[i] && i+1 < len(args) {
			path = args[i+1]
			i++
		}
	}
	return path
}
