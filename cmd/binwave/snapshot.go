package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/thealexjo/binwave/internal/control"
)

const snapshotUsage = `Usage: binwave snapshot <resync|rate|chunk-size> [--config FILE] [argument...]

  --config defaults to /etc/binwave/config.yaml.

  resync <db.table>...
            Read the tables again from the source, into a shadow table next to each one, while
            replication goes on, and replace the table with the copy when it is complete. The old
            table is dropped by the swap. A quarantined table leaves quarantine when its resync
            begins; "binwave replica status" shows how far each resync is.
  rate N|unlimited
            Change the combined speed limit of the initial load while it runs (rows/s across every
            table it is reading at once); it does not affect "snapshot resync". Takes effect at once
            and is not saved: after a restart the limit is replication.snapshot.max_rows_per_second
            again. No effect once the initial load has finished.
  chunk-size N|adaptive
            Change how many rows one chunk of a snapshot read asks for: N rows in every chunk, or
            adaptive to size each chunk from how long the ones before it took. Unlike rate this
            applies to every snapshot read, a "snapshot resync" included, and it overrides
            replication.snapshot.chunk_size and adaptive_chunks. The bound on the weight of a chunk
            (replication.snapshot.chunk_max_bytes) still holds, so a table with very wide rows can
            still get smaller chunks than asked. Takes effect on the next chunk of every table being
            read and is not saved: after a restart the configuration decides again.

A snapshot is read by the service: the commands talk to it over its Unix socket, control.socket of
the configuration, /run/binwave/binwave.sock by default. Nothing else of the configuration is read,
so the secrets the service is started with are not needed.
`

// snapshotSubcommands are the commands `binwave snapshot` takes.
var snapshotSubcommands = map[string]bool{"resync": true, "rate": true, "chunk-size": true}

// runSnapshot implements `binwave snapshot`.
func runSnapshot(ctx context.Context, args []string, stdout, stderr io.Writer, deps runDeps) int {
	if len(args) == 0 || !snapshotSubcommands[args[0]] {
		fmt.Fprint(stderr, snapshotUsage)
		return exitUsage
	}
	sub := args[0]
	name := "binwave snapshot " + sub

	fs, configPath, positional, code := parseControlFlags(name, args[1:], stderr, nil)
	if fs == nil {
		return code
	}
	// For rate 0 is no limit, for chunk-size adaptive sizing: a chunk is at least one row.
	var n int
	switch sub {
	case "resync":
		if len(positional) == 0 {
			fmt.Fprintf(stderr, "%s: name the tables, as database.table\n", name)
			return exitUsage
		}
	case "rate":
		if len(positional) != 1 {
			fmt.Fprintf(stderr, "%s: takes exactly one argument, N or unlimited\n", name)
			return exitUsage
		}
		if arg := positional[0]; arg != "unlimited" {
			v, err := strconv.Atoi(arg)
			if err != nil || v < 0 {
				fmt.Fprintf(stderr, "%s: %q must be a non-negative number of rows per second, or unlimited\n", name, arg)
				return exitUsage
			}
			n = v
		}
	default:
		if len(positional) != 1 {
			fmt.Fprintf(stderr, "%s: takes exactly one argument, N or adaptive\n", name)
			return exitUsage
		}
		if arg := positional[0]; arg != "adaptive" {
			v, err := strconv.Atoi(arg)
			if err != nil || v < 1 {
				fmt.Fprintf(stderr, "%s: %q must be a number of rows of at least 1, or adaptive\n", name, arg)
				return exitUsage
			}
			n = v
		}
	}
	c, code := dialControl(name, configPath, stderr, deps)
	if c == nil {
		return code
	}

	switch sub {
	case "resync":
		return resyncTables(ctx, c, name, positional, repeatFlags(fs, "config"), stdout, stderr)
	case "rate":
		if err := c.SnapshotRate(ctx, n); err != nil {
			return controlFailure(stderr, name, err)
		}
		if n == 0 {
			fmt.Fprintln(stdout, "the initial load's rate limit is removed.")
		} else {
			fmt.Fprintf(stdout, "the initial load's combined rate limit is now %d rows/s.\n", n)
		}
	default:
		if err := c.ChunkSize(ctx, n); err != nil {
			return controlFailure(stderr, name, err)
		}
		if n == 0 {
			fmt.Fprintln(stdout, "the size of the chunks of snapshot reads follows how long they take again.")
		} else {
			fmt.Fprintf(stdout, "every chunk of a snapshot read now asks for %d rows (the bound on its weight still holds).\n", n)
		}
	}
	return exitOK
}

// resyncTables asks for the resyncs and reports which began.
func resyncTables(ctx context.Context, c controlClient, name string, tables []string, again string, stdout, stderr io.Writer) int {
	results, err := c.Resync(ctx, tables)
	if errors.Is(err, control.ErrNotRunning) {
		fmt.Fprintf(stderr, "%s: %v: a resync is run by the service, start it first\n", name, err)
		return exitError
	}
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", name, err)
		return exitError
	}
	code := exitOK
	for _, r := range results {
		if r.Error != "" {
			fmt.Fprintf(stderr, "%s: not resynchronized: %s\n", r.Table, r.Error)
			code = exitError
			continue
		}
		fmt.Fprintf(stdout, "%s: resync begun. It goes on in the service; `binwave replica status%s` shows how far it is\n", r.Table, again)
	}
	return code
}
