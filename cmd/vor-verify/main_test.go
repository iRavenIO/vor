package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// vectors is the folder of the fixed files.
const vectors = "../../testdata/format"

type fixed struct {
	SenderKeys []string `json:"sender_keys"`
	VorKeys    []string `json:"vor_keys"`
}

func keys(t *testing.T) (out []string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(vectors, "keys.json"))
	require.NoError(t, err)
	var f fixed
	require.NoError(t, json.Unmarshal(data, &f))
	for _, id := range f.SenderKeys {
		out = append(out, "--sender-key", id)
	}
	for _, id := range f.VorKeys {
		out = append(out, "--vor-key="+id)
	}
	return out
}

// call runs the program and gives its exit code, the lines of its answer and what it said of errors.
func call(args ...string) (int, []string, string) {
	var out, errs bytes.Buffer
	code := run(args, &out, &errs)
	return code, strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n"), errs.String()
}

func last(lines []string) string { return lines[len(lines)-1] }

func file(name string) string { return filepath.Join(vectors, name) }

// copyOf copies the fixed files to a folder of the test, so that it can change them.
func copyOf(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS(vectors)))
	return dir
}

func TestRun(t *testing.T) {
	code, out, errs := call(append([]string{"run", file("run.jsonl"), file("run.vor.jsonl")}, keys(t)...)...)
	require.Equal(t, 0, code, errs)
	require.Equal(t, "proven", last(out))

	code, out, _ = call("run", file("run.jsonl"), file("run.vor.jsonl"))
	require.Equal(t, 1, code)
	require.Equal(t, "fits together, keys not compared", last(out))

	// One byte of a record is another one.
	dir := copyOf(t)
	data, err := os.ReadFile(filepath.Join(dir, "run.jsonl"))
	require.NoError(t, err)
	at := bytes.Index(data, []byte(`"seq":3`))
	require.Positive(t, at)
	data[at+6] = '4'
	require.NoError(t, os.WriteFile(filepath.Join(dir, "run.jsonl"), data, 0o644))
	code, out, _ = call(append([]string{"run", filepath.Join(dir, "run.jsonl"), filepath.Join(dir, "run.vor.jsonl")}, keys(t)...)...)
	require.Equal(t, 1, code)
	require.True(t, strings.HasPrefix(last(out), "fault: "), last(out))
}

func TestLedger(t *testing.T) {
	vor := keys(t)[4:]
	code, out, errs := call(append([]string{"ledger", file("ledger"), "--who", file("who.jsonl")}, vor...)...)
	require.Equal(t, 0, code, errs)
	require.Equal(t, "proven", last(out))
	require.Contains(t, strings.Join(out, "\n"), `by person "Anna Example"`)

	code, out, _ = call("ledger", file("ledger"))
	require.Equal(t, 1, code)
	require.Equal(t, "fits together, keys not compared", last(out))

	// One byte of an entry is another one.
	dir := copyOf(t)
	name := filepath.Join(dir, "ledger", "000000000006.jsonl")
	data, err := os.ReadFile(name)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(name, bytes.Replace(data, []byte(`"kind":"idle"`), []byte(`"kind":"idlf"`), 1), 0o644))
	code, out, _ = call(append([]string{"ledger", filepath.Join(dir, "ledger")}, vor...)...)
	require.Equal(t, 1, code)
	require.Equal(t, "fault: entries, block 6: the entries are not those that the header names", last(out))
}

// header writes the signed header of a block of the fixed ledger into a file of its own.
func header(t *testing.T, dir string, numbers ...int) string {
	t.Helper()
	var out []byte
	for _, n := range numbers {
		data, err := os.ReadFile(file(filepath.Join("ledger", "00000000000"+strconv.Itoa(n)+".jsonl")))
		require.NoError(t, err)
		line, _, _ := bytes.Cut(data, []byte{'\n'})
		out = append(append(out, line...), '\n')
	}
	name := filepath.Join(dir, "headers-"+strconv.Itoa(numbers[0])+"-"+strconv.Itoa(len(numbers)))
	require.NoError(t, os.WriteFile(name, out, 0o644))
	return name
}

func TestHeads(t *testing.T) {
	code, out, errs := call("heads", file("split/a.txt"), file("split/b.txt"))
	require.Equal(t, 1, code, errs)
	require.True(t, strings.HasPrefix(last(out), "fault: split, block 3: "), last(out))
	for _, name := range []string{"split/a.txt", "split/b.txt"} {
		data, err := os.ReadFile(file(name))
		require.NoError(t, err)
		require.Contains(t, out, strings.TrimSpace(string(data)))
	}

	dir := t.TempDir()
	code, out, errs = call("heads", header(t, dir, 2), header(t, dir, 6), "--headers", header(t, dir, 3, 4, 5))
	require.Equal(t, 0, code, errs)
	require.Equal(t, "one chain, signatures not checked", last(out))
	code, out, _ = call("heads", header(t, dir, 2), header(t, dir, 6))
	require.Equal(t, 1, code)
	require.True(t, strings.HasPrefix(last(out), "fault: chain, block 3: "), last(out))
}

func TestWhatCannotBeRead(t *testing.T) {
	long := filepath.Join(t.TempDir(), "long")
	require.NoError(t, os.WriteFile(long, make([]byte, 16<<20+1), 0o644))
	for name, args := range map[string][]string{
		"nothing":             nil,
		"no such command":     {"prove"},
		"one file too few":    {"run", file("run.jsonl")},
		"no such file":        {"run", file("run.jsonl"), file("none")},
		"no such folder":      {"ledger", file("none")},
		"a folder of nothing": {"ledger", file("split")},
		"no such option":      {"ledger", file("ledger"), "--key", "x"},
		"an option alone":     {"ledger", file("ledger"), "--vor-key"},
		"openings twice":      {"ledger", file("ledger"), "--who", file("who.jsonl"), "--who", file("who.jsonl")},
		"no openings":         {"ledger", file("ledger"), "--who", file("keys.json")},
		"a line too long":     {"run", long, file("run.vor.jsonl")},
		"no header":           {"heads", file("keys.json"), file("split/a.txt")},
	} {
		code, _, errs := call(args...)
		require.Equal(t, 2, code, name)
		require.NotEmpty(t, errs, name)
	}
	code, out, _ := call("--help")
	require.Equal(t, 0, code)
	require.Contains(t, strings.Join(out, "\n"), "Apache License, Version 2.0")
}

// The program must run where there is no Odin: it takes the standard library, the log's own package and the checks.
func TestImports_NothingOfOdin(t *testing.T) {
	allowed := []string{"github.com/iRavenIO/aviary/go/record", "github.com/iRavenIO/vor/internal/verify"}
	direct := exec.Command("go", "list", "-f", `{{join .Imports "\n"}}`, ".", "../../internal/verify")
	direct.Env = append(os.Environ(), "GOWORK=off")
	named, err := direct.CombinedOutput()
	require.NoError(t, err, string(named))
	require.Contains(t, string(named), "github.com/iRavenIO/aviary/go/record")
	for _, path := range strings.Fields(string(named)) {
		if first, _, _ := strings.Cut(path, "/"); strings.Contains(first, ".") {
			require.Contains(t, allowed, path)
		}
	}
	// And nothing of Odin comes in behind them.
	list := exec.Command("go", "list", "-deps", ".")
	list.Env = append(os.Environ(), "GOWORK=off")
	out, err := list.CombinedOutput()
	require.NoError(t, err, string(out))
	require.Contains(t, string(out), "github.com/iRavenIO/vor/internal/verify")
	for _, path := range strings.Fields(string(out)) {
		require.False(t, strings.HasPrefix(path, "github.com/iRavenIO/odin"), path)
	}
}
