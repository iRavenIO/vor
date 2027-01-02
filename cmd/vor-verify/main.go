// Command vor-verify checks what Vör gave out, with nothing but the files and the ids of the keys. It needs no Odin and
// no network.
//
// Licensed under the Apache License, Version 2.0.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/iRavenIO/vor/internal/verify"
)

const usage = `vor-verify checks the files of Vör without Odin and without a network.

  vor-verify run    <run>.jsonl <run>.vor.jsonl --sender-key <id> ... --vor-key <id> ... [--who <file>]
  vor-verify ledger <directory of blocks> --vor-key <id> ... [--who <file>]
  vor-verify heads  <file with a signed header> <another> [--headers <file>]

The ids of the keys must come from somewhere else than the files. Without them the answer says only that the files
fit together. The last line of the answer is the verdict.

Exit codes: 0 proven, 1 not proven, 2 a file cannot be read, 3 a restore gave the block up, or the records are proven
and their time of receipt needs the full ledger.

Licensed under the Apache License, Version 2.0.
`

// The exit codes beside those of a report.
const unreadable = 2

// options are what a command line said.
type options struct {
	files  []string
	values map[string][]string
}

// parse reads the arguments of a command. allowed names the options that the command has.
func parse(args []string, allowed ...string) (options, error) {
	o := options{values: map[string][]string{}}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "--") {
			o.files = append(o.files, arg)
			continue
		}
		name, value, has := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		ok := false
		for _, a := range allowed {
			ok = ok || a == name
		}
		if !ok {
			return o, fmt.Errorf("the option --%s is not known here", name)
		}
		if !has {
			if i+1 >= len(args) {
				return o, fmt.Errorf("the option --%s needs a value", name)
			}
			i++
			value = args[i]
		}
		o.values[name] = append(o.values[name], value)
	}
	return o, nil
}

// one gives the only value of an option, or "".
func (o options) one(name string) (string, error) {
	switch v := o.values[name]; len(v) {
	case 0:
		return "", nil
	case 1:
		return v[0], nil
	}
	return "", fmt.Errorf("the option --%s is given once", name)
}

// who reads the file of openings, when one was named.
func (o options) who() (verify.Who, error) {
	path, err := o.one("who")
	if err != nil || path == "" {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return verify.ReadWho(data)
}

var blockName = regexp.MustCompile(`^[0-9]{12}\.jsonl$`)

// blocksOf reads the blocks of a directory in the order of their numbers.
func blocksOf(dir string) ([][]byte, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && blockName.MatchString(e.Name()) {
			names = append(names, e.Name())
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("%s holds no block: a block is a file of twelve digits and .jsonl", dir)
	}
	sort.Strings(names)
	out := make([][]byte, len(names))
	for i, name := range names {
		if out[i], err = os.ReadFile(filepath.Join(dir, name)); err != nil {
			return nil, err
		}
	}
	return out, nil
}

var errUsage = errors.New("usage")

// check does what the command line asks.
func check(args []string) (verify.Report, error) {
	if len(args) == 0 {
		return verify.Report{}, errUsage
	}
	switch args[0] {
	case "run":
		o, err := parse(args[1:], "sender-key", "vor-key", "who")
		if err != nil || len(o.files) != 2 {
			return verify.Report{}, errors.Join(errUsage, err)
		}
		in := verify.RunFiles{SenderKeys: o.values["sender-key"], VorKeys: o.values["vor-key"]}
		if in.Run, err = os.ReadFile(o.files[0]); err != nil {
			return verify.Report{}, err
		}
		if in.Evidence, err = os.ReadFile(o.files[1]); err != nil {
			return verify.Report{}, err
		}
		if in.Who, err = o.who(); err != nil {
			return verify.Report{}, err
		}
		return verify.CheckRun(in)
	case "ledger":
		o, err := parse(args[1:], "vor-key", "who")
		if err != nil || len(o.files) != 1 {
			return verify.Report{}, errors.Join(errUsage, err)
		}
		blocks, err := blocksOf(o.files[0])
		if err != nil {
			return verify.Report{}, err
		}
		who, err := o.who()
		if err != nil {
			return verify.Report{}, err
		}
		return verify.CheckLedger(blocks, o.values["vor-key"], who)
	case "heads":
		o, err := parse(args[1:], "headers")
		if err != nil || len(o.files) != 2 {
			return verify.Report{}, errors.Join(errUsage, err)
		}
		a, err := os.ReadFile(o.files[0])
		if err != nil {
			return verify.Report{}, err
		}
		b, err := os.ReadFile(o.files[1])
		if err != nil {
			return verify.Report{}, err
		}
		var between []byte
		path, err := o.one("headers")
		if err != nil {
			return verify.Report{}, errors.Join(errUsage, err)
		}
		if path != "" {
			if between, err = os.ReadFile(path); err != nil {
				return verify.Report{}, err
			}
		}
		return verify.CheckHeads(a, b, between)
	}
	return verify.Report{}, errUsage
}

// run is the program: it writes the answer and gives the exit code.
func run(args []string, out, errs io.Writer) int {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "help" || args[0] == "--version") {
		fmt.Fprint(out, usage)
		return 0
	}
	report, err := check(args)
	if errors.Is(err, errUsage) {
		if rest := strings.TrimPrefix(err.Error(), "usage"); strings.TrimSpace(rest) != "" {
			fmt.Fprintln(errs, "vor-verify:", strings.TrimSpace(rest))
		}
		fmt.Fprint(errs, usage)
		return unreadable
	}
	if err != nil {
		fmt.Fprintln(errs, "vor-verify:", err)
		return unreadable
	}
	for _, line := range report.Said {
		fmt.Fprintln(out, line)
	}
	fmt.Fprintln(out, report.Verdict())
	return report.Exit()
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
