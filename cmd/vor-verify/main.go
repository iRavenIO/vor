// Command vor-verify checks what Vör gave out, with nothing but the files and the ids of the keys. It needs no Odin and
// no network.
//
// Licensed under the Apache License, Version 2.0.
package main

import (
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/iRavenIO/vor/internal/stamp"
	"github.com/iRavenIO/vor/internal/verify"
)

const usage = `vor-verify checks the files of Vör without Odin and without a network.

  vor-verify run    <run>.jsonl <run>.vor.jsonl --sender-key <id> ... --vor-key <id> ... [--who <file>] [--tsa-cert <file>] ...
                    [--journal <file> [--of <run>] [--part <number>]]
  vor-verify ledger <directory of blocks> --vor-key <id> ... [--who <file>] [--tsa-cert <file>] ...
  vor-verify stamp  <directory of blocks> <number of a block>
  vor-verify heads  <file with a signed header> <another> [--headers <file>]

The ids of the keys must come from somewhere else than the files. Without them the answer says only that the files
fit together. The last line of the answer is the verdict.

--journal names the account that a run kept of itself. It is held against the digest that the place wrote down when the run
ended (the event run.ended, in the log of the place).

--tsa-cert names a file with certificates (PEM) of an authority for time stamps. Without it no time of an authority is
claimed. The certificates, too, must come from somewhere else than the files. stamp writes the time stamp over a block
and the hash that it is over into the current directory, so that another program can check them.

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

// authorities reads the certificates of the files that were named.
func (o options) authorities() (out []*x509.Certificate, err error) {
	for _, path := range o.values["tsa-cert"] {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		certs, err := stamp.Certificates(string(data))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		out = append(out, certs...)
	}
	return out, nil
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

// journal reads the account of a run, when one was named, and of which run it is.
func (o options) journal(in *verify.RunFiles) error {
	path, err := o.one("journal")
	if err != nil {
		return errors.Join(errUsage, err)
	}
	part, err := o.one("part")
	if err != nil {
		return errors.Join(errUsage, err)
	}
	if in.Of, err = o.one("of"); err != nil {
		return errors.Join(errUsage, err)
	}
	if path == "" {
		if part != "" || in.Of != "" {
			return errors.Join(errUsage, errors.New("--of and --part go with --journal"))
		}
		return nil
	}
	if part != "" {
		if in.Part, err = strconv.ParseInt(part, 10, 64); err != nil || in.Part < 1 {
			return errors.Join(errUsage, errors.New("--part is a number from 1"))
		}
	}
	if in.Journal, err = os.ReadFile(path); err == nil && in.Journal == nil {
		in.Journal = []byte{}
	}
	return err
}

// check does what the command line asks.
func check(args []string) (verify.Report, error) {
	if len(args) == 0 {
		return verify.Report{}, errUsage
	}
	switch args[0] {
	case "run":
		o, err := parse(args[1:], "sender-key", "vor-key", "who", "tsa-cert", "journal", "of", "part")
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
		if in.Authorities, err = o.authorities(); err != nil {
			return verify.Report{}, err
		}
		if err := o.journal(&in); err != nil {
			return verify.Report{}, err
		}
		return verify.CheckRun(in)
	case "ledger":
		o, err := parse(args[1:], "vor-key", "who", "tsa-cert")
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
		authorities, err := o.authorities()
		if err != nil {
			return verify.Report{}, err
		}
		return verify.CheckLedger(blocks, o.values["vor-key"], who, authorities...)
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

// stampOf writes the time stamp over a block of a copy, and the hash that it is over, into the current directory.
func stampOf(args []string, out io.Writer) error {
	o, err := parse(args)
	if err != nil || len(o.files) != 2 {
		return errors.Join(errUsage, err)
	}
	n, err := strconv.ParseInt(o.files[1], 10, 64)
	if err != nil || n < 1 {
		return errors.Join(errUsage, fmt.Errorf("%q is no number of a block", o.files[1]))
	}
	blocks, err := blocksOf(o.files[0])
	if err != nil {
		return err
	}
	token, over, err := verify.Stamp(blocks, n)
	if err != nil {
		return err
	}
	name := fmt.Sprintf("%012d", n)
	for _, file := range []struct {
		name string
		data []byte
	}{{name + ".tst", token}, {name + ".sha384", []byte(hex.EncodeToString(over[:]) + "\n")}} {
		// A file that is there already is not written over.
		f, err := os.OpenFile(file.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return err
		}
		_, err = f.Write(file.data)
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
		fmt.Fprintln(out, file.name)
	}
	fmt.Fprintln(out, "written, not checked")
	return nil
}

// run is the program: it writes the answer and gives the exit code.
func run(args []string, out, errs io.Writer) int {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "help" || args[0] == "--version") {
		fmt.Fprint(out, usage)
		return 0
	}
	var report verify.Report
	var err error
	writes := len(args) > 0 && args[0] == "stamp"
	if writes {
		err = stampOf(args[1:], out)
	} else {
		report, err = check(args)
	}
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
	if writes {
		return 0
	}
	for _, line := range report.Said {
		fmt.Fprintln(out, line)
	}
	fmt.Fprintln(out, report.Verdict())
	return report.Exit()
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
