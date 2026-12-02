package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/thealexjo/binwave/internal/control"
)

const tablesUsage = `Usage: binwave tables release --accept-data-gap [--config FILE] [--force] <db.table>...

  --config defaults to /etc/binwave/config.yaml.

  release --accept-data-gap <db.table>...
                           Replicate the tables again from now on. The changes made while a table was
                           quarantined are NOT in ClickHouse: releasing does not bring them, and the
                           flag says you know. Fix the cause of the quarantine first.

With a running service the command goes through its control socket: control.socket of the
configuration, /run/binwave/binwave.sock by default; nothing else of the configuration is read, so
the secrets the service is started with are not needed. Without one, it works on the saved state,
with the whole configuration and its secrets, and refuses while something answers on
observability.listen, because a service would save its own state over the change (--force skips
that check). "binwave replica issues" lists the quarantined tables.
`

// runTables implements `binwave tables`.
func runTables(ctx context.Context, args []string, stdout, stderr io.Writer, deps runDeps) int {
	if len(args) == 0 || args[0] != "release" {
		fmt.Fprint(stderr, tablesUsage)
		return exitUsage
	}
	name := "binwave tables release"

	var force, acceptGap bool
	fs, configPath, positional, code := parseControlFlags(name, args[1:], stderr, func(fs *flag.FlagSet) {
		fs.BoolVar(&force, "force", false, "release even if the service seems to be running")
		fs.BoolVar(&acceptGap, "accept-data-gap", false, "acknowledge that the changes made while the tables were quarantined stay missing in ClickHouse")
	})
	if fs == nil {
		return code
	}
	if len(positional) == 0 {
		fmt.Fprintf(stderr, "%s: name the tables, as database.table\n", name)
		return exitUsage
	}
	if !acceptGap {
		fmt.Fprintln(stderr, name+": releasing a table does not bring back the changes made while it was quarantined; "+
			"they stay missing in ClickHouse until the table is resynchronized. Fix the cause of the quarantine, then repeat the command with --accept-data-gap")
		return exitUsage
	}
	c, code := dialControl(name, configPath, stderr, deps)
	if c == nil {
		return code
	}

	released, unknown, err := c.Release(ctx, positional)
	if errors.Is(err, control.ErrNotRunning) {
		admin, code := openSavedState(name, configPath, err, stderr, deps)
		if admin == nil {
			return code
		}
		released, unknown, err = admin.Release(ctx, positional, force)
	}
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", name, err)
		return exitError
	}
	for _, name := range released {
		fmt.Fprintf(stdout, "released %s: its changes after this moment are replicated. Its changes made while it was quarantined are not in ClickHouse.\n", name)
	}
	for _, name := range unknown {
		fmt.Fprintf(stderr, "%s is not quarantined\n", name)
	}
	if len(unknown) > 0 {
		return exitError
	}
	return exitOK
}
