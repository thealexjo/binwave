package main

import (
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

// oldForms are the forms of the commands before the replica and snapshot sections, and the forms that
// replaced them. An old form runs the new one, and says so on stderr.
var oldForms = map[[2]string]newForm{
	{"replication", "pause"}:         {form: []string{"replica", "stop"}},
	{"replication", "resume"}:        {form: []string{"replica", "start"}},
	{"replication", "status"}:        {form: []string{"replica", "status"}},
	{"replication", "snapshot-rate"}: {form: []string{"snapshot", "rate"}},
	{"replication", "chunk-size"}:    {form: []string{"snapshot", "chunk-size"}},
	// tables took --force and --accept-data-gap for all of its commands; they changed nothing in these.
	{"tables", "resync"}: {form: []string{"snapshot", "resync"}, dropped: []string{"force", "accept-data-gap"}},
	{"tables", "list"}:   {form: []string{"replica", "issues"}, dropped: []string{"force", "accept-data-gap"}},
}

// newForm is the form of a command that replaced an old one.
type newForm struct {
	form []string
	// dropped are the boolean flags the old form took and the new one does not, which changed nothing.
	dropped []string
}

// inNewForm returns args in the form that replaced their old one, after a warning on stderr, and any
// other args as they are.
func inNewForm(args []string, stderr io.Writer) []string {
	if len(args) < 2 {
		return args
	}
	next, ok := oldForms[[2]string{args[0], args[1]}]
	if !ok {
		return args
	}
	fmt.Fprintf(stderr, "warning: \"binwave %s %s\" is deprecated, use \"binwave %s\"\n", args[0], args[1], strings.Join(next.form, " "))
	return slices.Concat(next.form, withoutFlags(args[2:], next.dropped))
}

// withoutFlags returns args without the boolean flags named, read as the flag package reads them: -name
// or --name, alone or with =value, before "--", and not as the value of --config. A value that is not a
// boolean is kept, for the parser to refuse as it did.
func withoutFlags(args, names []string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			return append(out, args[i:]...)
		case a == "-config" || a == "--config":
			out = append(out, args[i:min(i+2, len(args))]...)
			i++
		case !isFlag(a, names):
			out = append(out, a)
		}
	}
	return out
}

// isFlag reports whether arg sets one of the boolean flags named.
func isFlag(arg string, names []string) bool {
	name, ok := strings.CutPrefix(arg, "--")
	if !ok {
		name, ok = strings.CutPrefix(arg, "-")
	}
	if !ok {
		return false
	}
	name, value, hasValue := strings.Cut(name, "=")
	if !slices.Contains(names, name) {
		return false
	}
	if _, err := strconv.ParseBool(value); hasValue && err != nil {
		return false
	}
	return true
}

// oldReplicationUsage answers `binwave replication` without one of its old commands.
const oldReplicationUsage = `"binwave replication" is deprecated: its commands are "binwave replica" (status, start, stop) and
"binwave snapshot" (rate, chunk-size).
`
